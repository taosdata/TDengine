/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL"), as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

#ifdef LINUX
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#endif

#include <bench.h>
#include "benchLog.h"
#include <benchCsv.h>
#include <toolsdef.h>

SArguments*    g_arguments;
SQueryMetaInfo g_queryInfo;
STmqMetaInfo   g_tmqInfo;
bool           g_fail = false;
volatile sig_atomic_t g_stopping = 0;
volatile sig_atomic_t g_forceStopping = 0;
uint64_t       g_memoryUsage = 0;
tools_cJSON*   root;
extern char    g_configDir[MAX_PATH_LEN];

#define CLIENT_INFO_LEN   20
static char     g_client_info[CLIENT_INFO_LEN] = {0};

int32_t         g_majorVersionOfClient = 0;
// set flag if command passed, see ARG_OPT_ ???
uint64_t        g_argFlag = 0;

#ifdef LINUX
enum {
    BENCH_CANCEL_GRACE_MS = 5 * 1000,
    BENCH_CANCEL_POLL_MS = 50,
    BENCH_CANCEL_FLUSH_RETRY_MS = 5,
};

// Only the FILE lock wait is bounded. The flush itself can block, so this must
// only run on the output thread, independently of the cancellation deadline.
static bool benchFlushFile(FILE* file, int32_t maxWaitMs) {
    if (file == NULL) {
        return false;
    }

    int32_t waited = 0;
    while (ftrylockfile(file) != 0) {
        if (waited >= maxWaitMs) {
            return false;
        }
        toolsMsleep(BENCH_CANCEL_FLUSH_RETRY_MS);
        waited += BENCH_CANCEL_FLUSH_RETRY_MS;
    }
    (void)fflush(file);
    funlockfile(file);
    return true;
}

static bool benchWriteAll(int fd, const char* msg, size_t len) {
    const char* cursor = msg;
    while (len > 0) {
        ssize_t written = write(fd, cursor, len);
        if (written > 0) {
            cursor += written;
            len -= (size_t)written;
        } else if (written < 0 && errno == EINTR) {
            continue;
        } else {
            return false;
        }
    }
    return true;
}

// Print cancellation output without taking the benchmark log mutex. The
// message must contain its own trailing newline.
static void benchCancelPrint(const char* msg) {
    size_t len = strlen(msg);
    if (!benchWriteAll(STDOUT_FILENO, msg, len)) {
        (void)benchWriteAll(STDERR_FILENO, msg, len);
    }
}

static void benchIgnoreSigpipe(void) {
    struct sigaction action;
    memset(&action, 0, sizeof(action));
    action.sa_handler = SIG_IGN;
    if (sigemptyset(&action.sa_mask) == 0) {
        (void)sigaction(SIGPIPE, &action, NULL);
    }
}

// async-signal-safe: no fprintf/mutex-locking/exit() here, only sig_atomic_t
// writes and sem_post. Logging and process termination happen on
// benchCancelHandler's own thread instead, since a worker thread interrupted
// while it holds the stdout log mutex would otherwise self-deadlock if the
// handler tried to take that same mutex via infoPrint().
void benchQueryInterruptHandler(int32_t signum, void* sigingo, void* context) {
    if (g_stopping) {
        g_forceStopping = 1;
        return;
    }

    g_stopping = 1;
    if (sem_post(&g_arguments->cancelSem) != 0) {
        const char* msg = "sem_post failed in signal handler\n";
        write(STDERR_FILENO, msg, strlen(msg));
    }
}

static void* benchCancelDeadline(void* arg) {
    (void)arg;
    // Keep the cancellation deadline independent of output and cleanup work.
    for (int32_t waited = 0;
         waited < BENCH_CANCEL_GRACE_MS;
         waited += BENCH_CANCEL_POLL_MS) {
        toolsMsleep(BENCH_CANCEL_POLL_MS);
    }
    // No output, stdio locks or client cleanup may delay this deadline.
    _exit(1);
}

void* benchCancelHandler(void* arg) {
    (void)arg;
    static const char notice[] =
        "Receive SIGINT or other signal, quit benchmark\n";
    static const char forced[] = "Benchmark process forced exit!\n";

    // A semaphore error or spurious wakeup must not turn a normal benchmark
    // completion into a forced failure.
    while (!g_stopping) {
        if (bsem_wait(&g_arguments->cancelSem) != 0) {
            toolsMsleep(10);
        }
    }

    // A closed stdout pipe can signal any thread. Ignore SIGPIPE for the short
    // teardown window so writes return EPIPE and stderr can still get the
    // notice while an independent deadline guarantees process exit.
    benchIgnoreSigpipe();
    sigset_t blocked;
    if (sigemptyset(&blocked) == 0 &&
        sigaddset(&blocked, SIGPIPE) == 0) {
        (void)pthread_sigmask(SIG_BLOCK, &blocked, NULL);
    }

    // Defer main's teardown cancellation until the notice has been written.
    // Arm the independent deadline before publishing terminate: neither stdio
    // flushes nor direct writes are bounded when an output pipe is full.
    int cancelState = PTHREAD_CANCEL_ENABLE;
    (void)pthread_setcancelstate(PTHREAD_CANCEL_DISABLE, &cancelState);
    pthread_t deadlineThread;
    if (pthread_create(&deadlineThread, NULL, benchCancelDeadline, NULL) != 0) {
        _exit(1);
    }
    g_arguments->terminate = true;

    // Best-effort flush of buffered stdio data. The FILE lock does not protect
    // the benchmark's separate LOG_STDOUT/LOG_STDERR mutexes, so this can
    // preserve a partial record from a worker interrupted mid-write.
    // fpOfInsertResult is intentionally not flushed: postFreeResource() may
    // close it concurrently, and flushing a closed FILE* is undefined.
    // Process liveness takes priority over persisting result-file buffers.
    benchFlushFile(stdout, 0);
    benchFlushFile(stderr, 0);
    benchCancelPrint(notice);
    (void)pthread_setcancelstate(cancelState, NULL);

    for (int32_t waited = 0; waited < BENCH_CANCEL_GRACE_MS;
         waited += BENCH_CANCEL_POLL_MS) {
        if (g_forceStopping) {
            benchCancelPrint(forced);
            break;
        }
        toolsMsleep(BENCH_CANCEL_POLL_MS);
    }

    benchFlushFile(stdout, 0);
    benchFlushFile(stderr, 0);

    // _exit() instead of exit(): exit() runs atexit handlers, including the
    // client library's taos_cleanup(), which drains in-flight request and
    // connection ref pools and joins worker threads. With the main or consumer
    // threads still blocked inside a synchronous taos_query()/TMQ call, that
    // teardown can hang past the cancellation deadline, leaving the process
    // alive until the caller sends SIGTERM.
    _exit(1);
}

#endif

int checkArgumentValid() {
     // check prepared_rand valid
    if(g_arguments->prepared_rand < g_arguments->reqPerReq) {
        infoPrint("prepared_rand(%"PRIu64") < num_of_records_per_req(%d), so set num_of_records_per_req = prepared_rand\n",
                   g_arguments->prepared_rand, g_arguments->reqPerReq);
        g_arguments->reqPerReq = g_arguments->prepared_rand;
    }

    if (isRest(g_arguments->iface)) {
        if (0 != convertServAddr(g_arguments->iface,
                                 false,
                                 1)) {
            errorPrint("%s", "Failed to convert server address\n");
            return -1;
        }
        encodeAuthBase64();
        g_arguments->rest_server_ver_major =
            getServerVersionRest(g_arguments->port);
    }

    // check batch query
    if (g_arguments->test_mode == QUERY_TEST) {
        if (g_queryInfo.specifiedQueryInfo.batchQuery) {
            // batch_query = yes
            if (!g_queryInfo.specifiedQueryInfo.mixed_query) {
                // mixed_query = no
                errorPrint("%s\n", "batch_query = yes require mixed_query is yes");
                return -1;
            }
        }
    }

    if (isRest(g_arguments->iface) && g_arguments->bind_vgroup) {
        errorPrint("rest interface does not support bind vgroup, please use native or websocket mode\n");
        return -1;
    }
    return 0;
}

// apply cfg
int32_t applyConfigDir(char * cfgDir){
    // set engine config dir
    int32_t code;
#ifdef LINUX
    wordexp_t full_path;
    if (wordexp(cfgDir, &full_path, 0) != 0) {
        errorPrint("Invalid path %s\n", cfgDir);
        exit(EXIT_FAILURE);
    }
    code = taos_options(TSDB_OPTION_CONFIGDIR, full_path.we_wordv[0]);
    wordfree(&full_path);
#else
    code = taos_options(TSDB_OPTION_CONFIGDIR, cfgDir);
#endif
    // show error
    if (code) {
        engineError("applyConfigDir", "taos_options(TSDB_OPTION_CONFIGDIR, ...)", code);
    }

    return code;
 }

int main(int argc, char* argv[]) {
    int ret = 0;

    // log
    initLog();
    initArgument();
    srand(time(NULL)%1000000);

    // majorVersion
    (void)snprintf(g_client_info, CLIENT_INFO_LEN, "%s", taos_get_client_info());
    g_majorVersionOfClient = atoi(g_client_info);
    debugPrint("Client info: %s, major version: %d\n",
            g_client_info,
            g_majorVersionOfClient);

    // read command line
    if (benchParseArgs(argc, argv)) {
        exitLog();
        return -1;
    }

    // check valid
    if(g_arguments->connMode == CONN_MODE_NATIVE && g_arguments->dsn) {
        errorPrint("%s", DSN_NATIVE_CONFLICT);
        exitLog();
        return -1;
    }

    // read evn
    if (g_arguments->dsn == NULL) {
        char * dsn = getenv("TDENGINE_CLOUD_DSN");
        if (dsn != NULL && strlen(dsn) > 0) {
            g_arguments->dsn = dsn;
            infoPrint("Get dsn from getenv TDENGINE_CLOUD_DSN=%s\n", g_arguments->dsn);
        }
    }

    // read json config
    if (g_arguments->metaFile) {
        g_arguments->totalChildTables = 0;
        if (readJsonConfig(g_arguments->metaFile)) {
            errorPrint("failed to readJsonConfig %s\n", g_arguments->metaFile);
            exitLog();
            return -1;
        }
    } else {
        modifyArgument();
    }

    // open result file
    if(g_arguments->output_file[0] == 0) {
        infoPrint("%s","result_file is empty, ignore output.");
        g_arguments->fpOfInsertResult = NULL;
    } else {
        g_arguments->fpOfInsertResult = fopen(g_arguments->output_file, "a");
        if (NULL == g_arguments->fpOfInsertResult) {
            errorPrint("failed to open %s for save result\n",
                    g_arguments->output_file);
        }
    }

    // check argument
    infoPrint("client version: %s\n", taos_get_client_info());
    if (checkArgumentValid()) {
        exitLog();
        return -1;
    }

    // conn mode
    if (setConnMode(g_arguments->connMode, g_arguments->dsn, true) != 0) {
        exitLog();
        return -1;
    }

    // check condition for set config dir
    if (strlen(g_configDir)) {
        // apply
        if(applyConfigDir(g_configDir) != TSDB_CODE_SUCCESS) {
            exitLog();
            return -1;
        }
        infoPrint("Set engine cfgdir successfully, dir:%s\n", g_configDir);
    }

    // cancel thread
#ifdef LINUX
    if (sem_init(&g_arguments->cancelSem, 0, 0) != 0) {
        errorPrint("%s", "failed to create cancel semaphore\n");
        exit(EXIT_FAILURE);
    }
    pthread_t spid = {0};
    pthread_create(&spid, NULL, benchCancelHandler, NULL);
    benchSetSignal(SIGINT, benchQueryInterruptHandler);
#endif

    // running
    if (g_arguments->test_mode == INSERT_TEST) {
        if (insertTestProcess()) {
            errorPrint("%s", "insert test process failed\n");
            ret = -1;
        }
    } else if (g_arguments->test_mode == CSVFILE_TEST) {
        if (csvTestProcess()) {
            errorPrint("%s", "generate csv process failed\n");
            ret = -1;
        }
    } else if (g_arguments->test_mode == QUERY_TEST) {
        if (queryTestProcess()) {
            errorPrint("%s", "query test process failed\n");
            ret = -1;
        }
    } else if (g_arguments->test_mode == SUBSCRIBE_TEST) {
        if (subscribeTestProcess()) {
            errorPrint("%s", "sub test process failed\n");
            ret = -1;
        }
    }

    if ((ret == 0) && g_arguments->aggr_func) {
        queryAggrFunc();
    }

    // free and exit
    postFreeResource();

#ifdef LINUX
    pthread_cancel(spid);
    pthread_join(spid, NULL);
#endif

    exitLog();
    /* With stdout redirected it is fully buffered; flush every stream here so a
     * caller that captures the run always sees the banner and the summary even
     * if the process is torn down by whoever started it. */
    fflush(NULL);
    return ret;
}

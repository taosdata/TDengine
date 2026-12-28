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

#define ALLOW_FORBID_FUNC
#include "uv.h"
#include "os.h"
#include "tglobal.h"
#include "txnode.h"
#include "tmqtt.h"
#include "txnodeInt.h"

// Exercise the real management code and real libuv handles. Only selected API
// boundaries are wrapped, to inject failures and observe ownership/order.
static const char *testFault;
static const char *testChildPath;
static char        testDirectory[PATH_MAX];
static char        testInvalidPath[PATH_MAX];
static uv_thread_t testStarter;
static bool        testIsXnode;
static uv_sem_t    testWorkerGate;
static int         testLoopInitCalls;
static int         testLoopCloseCalls;
static int         testLoopCloseResult;
static int         testBarrierInitCalls;
static int         testBarrierDestroyCalls;
static int         testThreadCreateCalls;
static int         testThreadJoinCalls;
static int         testThreadJoinAttempts;
static int         testAsyncSendCalls;
static int32_t     testStartDuringCreateResult;
static int         testSpawnCalls;
static int         testExitCalls;
static uv_sem_t    testExitGate;
static uv_exit_cb  testOriginalExit;
static uv_mutex_t testSpawnLock;
static uv_sem_t   testSpawnAttemptGate;
static uv_sem_t   testSpawnPidGate;
static bool       testFailNextSpawn;
static bool       testSignalSpawnAttempts;
static bool       testSignalSpawnPid;
static bool       testPublishedPidValid;
static int32_t    testPublishedPid;
static char       testLaunchId[33];

static int32_t startCompanion(bool xnode);

#define REQUIRE(condition)                                                                            \
  do {                                                                                                \
    if (!(condition)) {                                                                               \
      fprintf(stderr, "%s:%d: %s (fault=%s)\n", __FILE__, __LINE__, #condition, testFault);               \
      exit(1);                                                                                        \
    }                                                                                                 \
  } while (0)

static bool faultIs(const char *name) { return strcmp(testFault, name) == 0; }

static void joinTestPath(char *path, size_t size, const char *directory, const char *suffix) {
  size_t length = strlen(directory);
  size_t suffixLength = strlen(suffix);
  REQUIRE(length + suffixLength < size);
  memcpy(path, directory, length);
  memcpy(path + length, suffix, suffixLength + 1);
}

static int testLoopInit(uv_loop_t *loop) {
  ++testLoopInitCalls;
  if (faultIs("loop")) return UV_ENOMEM;
  return uv_loop_init(loop);
}

static void *testMemoryCalloc(size_t count, size_t size) {
  if (faultIs("td-error")) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return NULL;
  }
  return taosMemoryCalloc(count, size);
}

static int testAsyncInit(uv_loop_t *loop, uv_async_t *async, uv_async_cb cb) {
  return faultIs("async") ? UV_ENOMEM : uv_async_init(loop, async, cb);
}

static int testPipeInit(uv_loop_t *loop, uv_pipe_t *pipe, int ipc) {
  return faultIs("pipe") ? UV_ENOMEM : uv_pipe_init(loop, pipe, ipc);
}

static int testLoopClose(uv_loop_t *loop) {
  ++testLoopCloseCalls;
  testLoopCloseResult = uv_loop_close(loop);
  // Handoff assertions wait until the worker has drained and closed the loop.
  if (strncmp(testFault, "handoff-", 8) == 0) uv_sem_post(&testExitGate);
  return testLoopCloseResult;
}

static void testChildExit(uv_process_t *process, int64_t status, int signal) {
  ++testExitCalls;
  REQUIRE(status == XNODED_PRIVATE_KEY_CONFIG_EXIT_CODE);
  REQUIRE(signal == 0);
  testOriginalExit(process, status, signal);
}

static int testBarrierInit(uv_barrier_t *barrier, unsigned int count) {
  ++testBarrierInitCalls;
  return faultIs("barrier") ? UV_ENOMEM : uv_barrier_init(barrier, count);
}

static int testBarrierWait(uv_barrier_t *barrier) {
  int         result = uv_barrier_wait(barrier);
  uv_thread_t self = uv_thread_self();
  if (!uv_thread_equal(&self, &testStarter) && faultIs("join")) {
    uv_sem_wait(&testWorkerGate);
  } else if (!uv_thread_equal(&self, &testStarter) && !faultIs("none")) {
    // Force the starter to observe spawnErr before the worker can do anything
    // after the barrier.
    uv_sleep(250);
  }
  return result;
}

static void testBarrierDestroy(uv_barrier_t *barrier) {
  REQUIRE(testThreadCreateCalls == 0 || faultIs("thread") || testThreadJoinCalls == 1);
  ++testBarrierDestroyCalls;
  uv_barrier_destroy(barrier);
}

static int testThreadCreate(uv_thread_t *thread, uv_thread_cb cb, void *arg) {
  ++testThreadCreateCalls;
  // Reenter after the started flag is set, before the worker can clear a stale
  // error from the preceding attempt. No concurrent access to plain flags.
  testStartDuringCreateResult = startCompanion(testIsXnode);
  return faultIs("thread") ? UV_EAGAIN : uv_thread_create(thread, cb, arg);
}

static int testThreadJoin(uv_thread_t *thread) {
  ++testThreadJoinAttempts;
  if (faultIs("join")) return UV_EBUSY;
  int result = uv_thread_join(thread);
  REQUIRE(result == 0);
  ++testThreadJoinCalls;
  return result;
}

static int testAsyncSend(uv_async_t *async) {
  ++testAsyncSendCalls;
  return uv_async_send(async);
}

static int32_t testLocateCompanionExec(const char *name, char *path, size_t size) {
  (void)name;

  uv_mutex_lock(&testSpawnLock);
  bool failNextSpawn = testFailNextSpawn;
  testFailNextSpawn = false;
  uv_mutex_unlock(&testSpawnLock);

  if (failNextSpawn) {
    snprintf(path, size, "%s", testInvalidPath);
    return 0;
  }

  if (faultIs("missing") || faultIs("join")) return TSDB_CODE_FAILED;
  snprintf(path, size, "%s", faultIs("invalid") ? testInvalidPath : testChildPath);
  return 0;
}

static void checkControlSession(char *const *environment) {
  const char  key[] = "XNODED_CONTROL_SESSION=";
  const char *session = NULL;
  for (int32_t index = 0; environment[index] != NULL; ++index) {
    if (strncmp(environment[index], key, sizeof(key) - 1) == 0) {
      REQUIRE(session == NULL);
      session = environment[index] + sizeof(key) - 1;
    }
  }
  REQUIRE(session != NULL);
  REQUIRE(strncmp(session, "7:", 2) == 0);
  REQUIRE(strlen(session + 2) == 32);
  REQUIRE(strspn(session + 2, "0123456789abcdef") == 32);
  REQUIRE(strcmp(session + 2, testLaunchId) != 0);
  REQUIRE(!xnodeMgmtMatchesSession(1, 7, testLaunchId));
  memcpy(testLaunchId, session + 2, sizeof(testLaunchId));
  REQUIRE(!xnodeMgmtMatchesSession(1, 7, testLaunchId));
}

static int testUvSpawn(uv_loop_t *loop, uv_process_t *process, const uv_process_options_t *options) {
  ++testSpawnCalls;
  if (testIsXnode) {
    REQUIRE(options->args[1] != NULL && strcmp(options->args[1], "--xnode-control-v2") == 0);
    checkControlSession(options->env);
  }
  uv_process_options_t observed = *options;
  if (strncmp(testFault, "handoff-", 8) == 0) {
    testOriginalExit = observed.exit_cb;
    observed.exit_cb = testChildExit;
  }

  // Publish the PID from the spawn wrapper so tests never hold the pid file
  // open (Windows does not share delete) or read the loop-owned process handle.
  int result = uv_spawn(loop, process, &observed);

  uv_mutex_lock(&testSpawnLock);
  bool signalAttempt = testSignalSpawnAttempts;
  bool signalPid = result == 0 && testSignalSpawnPid;
  if (result == 0) {
    testPublishedPid = process->pid;
    testPublishedPidValid = true;
  }
  uv_mutex_unlock(&testSpawnLock);

  if (signalAttempt) {
    uv_sem_post(&testSpawnAttemptGate);
  }
  if (signalPid) {
    uv_sem_post(&testSpawnPidGate);
  }
  return result;
}

#define uv_loop_init testLoopInit
#define uv_async_init testAsyncInit
#define uv_pipe_init testPipeInit
#define uv_loop_close testLoopClose
#define uv_barrier_init testBarrierInit
#define uv_barrier_wait testBarrierWait
#define uv_barrier_destroy testBarrierDestroy
#define uv_thread_create testThreadCreate
#define uv_thread_join testThreadJoin
#define uv_async_send testAsyncSend
#define uv_spawn testUvSpawn
#define taosLocateCompanionExec testLocateCompanionExec
#undef taosMemoryCalloc
#define taosMemoryCalloc testMemoryCalloc
#include "../src/txnodeMgmt.c"
#include "../../tmqtt/mgmt/src/tmqttMgmt.c"
#undef uv_loop_init
#undef uv_async_init
#undef uv_pipe_init
#undef uv_loop_close
#undef uv_barrier_init
#undef uv_barrier_wait
#undef uv_barrier_destroy
#undef uv_thread_create
#undef uv_thread_join
#undef uv_async_send
#undef uv_spawn
#undef taosLocateCompanionExec
#undef taosMemoryCalloc

// Keep pid files and socket removal inside the test's private directory.
void getXnodedPipeName(char *path, int32_t size) { joinTestPath(path, size, testDirectory, "/unused.sock"); }

static void resetObservations(const char *fault) {
  testFault = fault;
  testLoopInitCalls = 0;
  testLoopCloseCalls = 0;
  testLoopCloseResult = 0;
  testBarrierInitCalls = 0;
  testBarrierDestroyCalls = 0;
  testThreadCreateCalls = 0;
  testThreadJoinCalls = 0;
  testThreadJoinAttempts = 0;
  testAsyncSendCalls = 0;
  testStartDuringCreateResult = TSDB_CODE_FAILED;
  testSpawnCalls = 0;
  testExitCalls = 0;
}

static void checkHandoff(const char *fault) {
  char directory[PATH_MAX];
  char child[PATH_MAX];
  char key[PATH_MAX];
  joinTestPath(directory, sizeof(directory), testDirectory, "/keys with space \xe5\xaf\x86\xe9\x92\xa5");
  uv_fs_t request = {0};
  REQUIRE(uv_fs_mkdir(NULL, &request, directory, 0700, NULL) == 0);
  uv_fs_req_cleanup(&request);
  joinTestPath(child, sizeof(child), directory, "/xnoded.exe");
  REQUIRE(uv_fs_copyfile(NULL, &request, testChildPath, child, 0, NULL) == 0);
  uv_fs_req_cleanup(&request);
  joinTestPath(key, sizeof(key), directory, "/private key.pem");
  int descriptor = uv_fs_open(NULL, &request, key, O_CREAT | O_WRONLY | O_EXCL, 0600, NULL);
  uv_fs_req_cleanup(&request);
  REQUIRE(descriptor >= 0);
  uv_buf_t content = uv_buf_init("handoff-private-key", 19);
  REQUIRE(uv_fs_write(NULL, &request, descriptor, &content, 1, 0, NULL) == 19);
  uv_fs_req_cleanup(&request);
  REQUIRE(uv_fs_close(NULL, &request, descriptor, NULL) == 0);
  uv_fs_req_cleanup(&request);

  REQUIRE(uv_os_setenv("TXNODE_TEST_EXPECTED_KEY", key) == 0);
  const char *inheritedName = "XNODED_XNODE_DSN_PRIVATE_KEY_FILE";
#ifdef WINDOWS
  inheritedName = "xnoded_xnode_dsn_private_key_file";
#endif
  bool inherit = strcmp(fault, "handoff-inherit") == 0;
  REQUIRE(uv_os_setenv(inheritedName, inherit ? key : "must-be-overridden") == 0);
  snprintf(tsXnodedDsnPrivateKeyFile, PATH_MAX, "%s", inherit ? "" : key);
  const char *originalChild = testChildPath;
  testChildPath = child;
  resetObservations(fault);
  REQUIRE(uv_sem_init(&testExitGate, 0) == 0);
  REQUIRE(startCompanion(true) == 0);
  uv_sem_wait(&testExitGate);
  REQUIRE(uv_thread_join(&xnodedGlobal.thread) == 0);
  REQUIRE(testSpawnCalls == 1);
  REQUIRE(testExitCalls == 1);
  REQUIRE(testAsyncSendCalls == 0);
  REQUIRE(testLoopCloseCalls == 1);
  REQUIRE(testLoopCloseResult == 0);
  uv_barrier_destroy(&xnodedGlobal.barrier);
  if (xnodedGlobal.lifecycleLockInitialized) {
    uv_mutex_destroy(&xnodedGlobal.lifecycleLock);
    xnodedGlobal.lifecycleLockInitialized = false;
  }
  uv_sem_destroy(&testExitGate);
  xnodedGlobal.isStarted = false;
  xnodedGlobal.needCleanUp = false;
  testChildPath = originalChild;
  tsXnodedDsnPrivateKeyFile[0] = '\0';
  REQUIRE(uv_os_unsetenv(inheritedName) == 0);
  REQUIRE(uv_os_unsetenv("TXNODE_TEST_EXPECTED_KEY") == 0);
  REQUIRE(uv_fs_unlink(NULL, &request, key, NULL) == 0);
  uv_fs_req_cleanup(&request);
  REQUIRE(uv_fs_unlink(NULL, &request, child, NULL) == 0);
  uv_fs_req_cleanup(&request);
  REQUIRE(uv_fs_rmdir(NULL, &request, directory, NULL) == 0);
  uv_fs_req_cleanup(&request);
}

static int32_t startCompanion(bool xnode) {
  if (!xnode) return mqttMgmtStartMqttd(1);
  SXnode node = {0};
  node.dnodeId = 1;
  node.clusterId = 1;
  node.leaderTerm = 7;
  return xnodeMgmtStartXnoded(&node);
}

// Real txnodeMgmt.c path: an out-of-range credential length must be rejected
// before any lifecycle state or worker resources are touched.
static void checkXnodedRejectsInvalidCredentialLength(void) {
  resetObservations("none");
  SXnode node = {0};
  node.dnodeId = 1;
  node.clusterId = 1;
  node.leaderTerm = 7;
  int32_t invalidLengths[] = {-1, -100, XNODE_USER_PASS_LEN, XNODE_USER_PASS_LEN + 64};
  for (size_t index = 0; index < sizeof(invalidLengths) / sizeof(invalidLengths[0]); ++index) {
    node.upLen = invalidLengths[index];
    REQUIRE(xnodeMgmtStartXnoded(&node) == TSDB_CODE_INVALID_MSG);
    REQUIRE(!xnodedGlobal.isStarted);
    REQUIRE(testLoopInitCalls == 0);
    REQUIRE(testBarrierInitCalls == 0);
    REQUIRE(testThreadCreateCalls == 0);
  }
}

static void stopCompanion(bool xnode) {
  if (xnode) {
    xnodeMgmtStopXnoded();
  } else {
    mqttMgmtStopMqttd();
  }
}

static void checkStopped(bool xnode) {
  REQUIRE(xnode ? !xnodedGlobal.isStarted : !mqttdGlobal.startCalled);
  REQUIRE(xnode ? !xnodedGlobal.needCleanUp : !mqttdGlobal.needCleanUp);
}

static void checkFailedStart(bool xnode, const char *fault) {
  resetObservations(fault);
  int32_t expected = xnode ? TSDB_CODE_XNODE_UV_EXEC_FAILURE : TSDB_CODE_BNODE_UV_EXEC_FAILURE;
  if (faultIs("td-error")) expected = TSDB_CODE_OUT_OF_MEMORY;
  REQUIRE(startCompanion(xnode) == expected);
  checkStopped(xnode);
  REQUIRE(testAsyncSendCalls == 0);
  REQUIRE(testLoopCloseResult == 0);
  REQUIRE(testBarrierInitCalls == 1);
  REQUIRE(testBarrierDestroyCalls == (faultIs("barrier") ? 0 : 1));
  if (!faultIs("barrier")) REQUIRE(testStartDuringCreateResult == 0);
  if (faultIs("barrier") || faultIs("thread")) {
    REQUIRE(testLoopInitCalls == 0);
    REQUIRE(testThreadJoinCalls == 0);
  } else {
    REQUIRE(testLoopInitCalls == 1);
    REQUIRE(testThreadJoinCalls == 1);
  }
  bool loopCreated = !faultIs("barrier") && !faultIs("thread") && !faultIs("loop");
  REQUIRE(testLoopCloseCalls == (loopCreated ? 1 : 0));
  stopCompanion(xnode);
  REQUIRE(testAsyncSendCalls == 0);
}

static void checkSuccessfulStart(bool xnode) {
  resetObservations("none");
  REQUIRE(startCompanion(xnode) == 0);
  if (xnode) {
    REQUIRE(xnodeMgmtMatchesSession(1, 7, testLaunchId));
    char captured[XNODED_LAUNCH_ID_LEN + 1] = {0};
    REQUIRE(xnodeMgmtCaptureSession(1, 7, captured));
    REQUIRE(strcmp(captured, testLaunchId) == 0);
    REQUIRE(!xnodeMgmtCaptureSession(1, 8, captured));
    REQUIRE(captured[0] == '\0');
    REQUIRE(!xnodeMgmtMatchesSession(2, 7, testLaunchId));
    REQUIRE(!xnodeMgmtMatchesSession(1, 8, testLaunchId));
    REQUIRE(!xnodeMgmtMatchesSession(1, 7, ""));
    REQUIRE(!xnodeMgmtMatchesSession(1, 7, NULL));
    REQUIRE(!xnodeMgmtConfirmationFresh(1, 7, 1000));
    xnodeMgmtRecordConfirmation(1, 7, testLaunchId, 1000);
    xnodeMgmtRecordConfirmation(1, 7, testLaunchId, 500);
    REQUIRE(xnodeMgmtConfirmationFresh(1, 7, 15999));
    REQUIRE(!xnodeMgmtConfirmationFresh(1, 7, 16000));
    REQUIRE(!xnodeMgmtConfirmationFresh(1, 7, 999));
    REQUIRE(!xnodeMgmtConfirmationFresh(2, 7, 1001));
    REQUIRE(!xnodeMgmtConfirmationFresh(1, 8, 1001));
  }
  REQUIRE(xnode ? xnodedGlobal.isStarted : mqttdGlobal.startCalled);
  REQUIRE(xnode ? xnodedGlobal.needCleanUp : mqttdGlobal.needCleanUp);
  REQUIRE(startCompanion(xnode) == 0);
  REQUIRE(testThreadCreateCalls == 1);
  REQUIRE(testStartDuringCreateResult == 0);
  stopCompanion(xnode);
  if (xnode) {
    REQUIRE(!xnodeMgmtMatchesSession(1, 7, testLaunchId));
    REQUIRE(!xnodeMgmtConfirmationFresh(1, 7, 1001));
  }
  checkStopped(xnode);
  REQUIRE(testThreadJoinCalls == 1);
  REQUIRE(testBarrierDestroyCalls == 1);
  REQUIRE(testLoopCloseCalls == 1);
  REQUIRE(testLoopCloseResult == 0);
  REQUIRE(testAsyncSendCalls == 1);
  stopCompanion(xnode);
  REQUIRE(testThreadJoinCalls == 1);
}

static void checkFailedJoin(bool xnode) {
  resetObservations("join");
  REQUIRE(uv_sem_init(&testWorkerGate, 0) == 0);
  int32_t expected = xnode ? TSDB_CODE_XNODE_UV_EXEC_FAILURE : TSDB_CODE_BNODE_UV_EXEC_FAILURE;
  REQUIRE(startCompanion(xnode) == expected);
  REQUIRE(testThreadJoinAttempts == 1);
  REQUIRE(testThreadJoinCalls == 0);
  REQUIRE(testBarrierDestroyCalls == 0);
  REQUIRE(testLoopCloseCalls == 0);
  REQUIRE(testAsyncSendCalls == 0);
  REQUIRE(xnode ? xnodedGlobal.isStarted : mqttdGlobal.startCalled);
  REQUIRE(xnode ? !xnodedGlobal.needCleanUp : !mqttdGlobal.needCleanUp);
  REQUIRE(startCompanion(xnode) == expected);
  REQUIRE(testThreadCreateCalls == 1);
  stopCompanion(xnode);
  REQUIRE(testAsyncSendCalls == 0);

  // Recover only in the harness: the injected join did not wait for the worker.
  // Release it and really join before destroying or resetting shared resources.
  uv_sem_post(&testWorkerGate);
  REQUIRE(uv_thread_join(xnode ? &xnodedGlobal.thread : &mqttdGlobal.thread) == 0);
  REQUIRE(testLoopCloseCalls == 1);
  REQUIRE(testLoopCloseResult == 0);
  REQUIRE(testBarrierDestroyCalls == 0);
  uv_barrier_destroy(xnode ? &xnodedGlobal.barrier : &mqttdGlobal.barrier);
  uv_sem_destroy(&testWorkerGate);
  if (xnode) {
    if (xnodedGlobal.lifecycleLockInitialized) {
      uv_mutex_destroy(&xnodedGlobal.lifecycleLock);
      xnodedGlobal.lifecycleLockInitialized = false;
    }
    xnodedGlobal.isStarted = false;
  } else {
    mqttdGlobal.startCalled = false;
  }
}

static int32_t publishedXnodedPid(void) {
  uv_mutex_lock(&testSpawnLock);
  bool valid = testPublishedPidValid;
  int32_t pid = testPublishedPid;
  uv_mutex_unlock(&testSpawnLock);
  REQUIRE(valid);
  return pid;
}

static void armXnodedSpawnPid(void) {
  uv_mutex_lock(&testSpawnLock);
  testSignalSpawnPid = true;
  uv_mutex_unlock(&testSpawnLock);
}

static int32_t waitXnodedSpawnPid(void) {
  uv_sem_wait(&testSpawnPidGate);

  uv_mutex_lock(&testSpawnLock);
  bool valid = testPublishedPidValid;
  int32_t pid = testPublishedPid;
  testSignalSpawnPid = false;
  uv_mutex_unlock(&testSpawnLock);

  REQUIRE(valid);
  return pid;
}

static int32_t killXnodedChildForRestart(void) {
  int32_t pid = publishedXnodedPid();
  REQUIRE(pid > 1);
  REQUIRE(uv_kill((uv_pid_t)pid, SIGKILL) == 0);
  return pid;
}

static void checkXnodedStopDuringBackoff(void) {
  resetObservations("none");
  REQUIRE(startCompanion(true) == 0);

  uv_mutex_lock(&testSpawnLock);
  testFailNextSpawn = true;
  testSignalSpawnAttempts = true;
  uv_mutex_unlock(&testSpawnLock);

  int32_t pid = killXnodedChildForRestart();
  REQUIRE(pid > 1);
  // The timer must actually attempt the next spawn and fail before stop.
  uv_sem_wait(&testSpawnAttemptGate);

  uv_mutex_lock(&testSpawnLock);
  testSignalSpawnAttempts = false;
  REQUIRE(!testFailNextSpawn);
  uv_mutex_unlock(&testSpawnLock);

  stopCompanion(true);
  checkStopped(true);
}

static void checkXnodedRepeatedRestartStop(void) {
  resetObservations("none");
  REQUIRE(startCompanion(true) == 0);
  char firstLaunch[sizeof(testLaunchId)] = {0};
  memcpy(firstLaunch, testLaunchId, sizeof(firstLaunch));
  REQUIRE(xnodeMgmtMatchesSession(1, 7, firstLaunch));
  xnodeMgmtRecordConfirmation(1, 7, firstLaunch, 1000);
  REQUIRE(xnodeMgmtConfirmationFresh(1, 7, 1001));

  armXnodedSpawnPid();
  killXnodedChildForRestart();
  waitXnodedSpawnPid();
  REQUIRE(!xnodeMgmtMatchesSession(1, 7, firstLaunch));
  xnodeMgmtRecordConfirmation(1, 7, firstLaunch, 1002);
  REQUIRE(!xnodeMgmtConfirmationFresh(1, 7, 1003));

  armXnodedSpawnPid();
  killXnodedChildForRestart();
  waitXnodedSpawnPid();

  stopCompanion(true);
  REQUIRE(!xnodeMgmtMatchesSession(1, 7, testLaunchId));
  checkStopped(true);
}

static void checkErrorMapping(void) {
  int32_t modules[] = {TSDB_CODE_XNODE_UV_EXEC_FAILURE, TSDB_CODE_BNODE_UV_EXEC_FAILURE, TSDB_CODE_UDF_UV_EXEC_FAILURE};
  for (size_t index = 0; index < sizeof(modules) / sizeof(modules[0]); ++index) {
    REQUIRE(tsdbMapUvErr(0, modules[index]) == modules[index]);
    REQUIRE(tsdbMapUvErr(UV_ENOENT, modules[index]) == modules[index]);
    REQUIRE(tsdbMapUvErr(UV_UNKNOWN, modules[index]) == modules[index]);
    REQUIRE(tsdbMapUvErr(TSDB_CODE_OUT_OF_MEMORY, modules[index]) == TSDB_CODE_OUT_OF_MEMORY);
    REQUIRE(tsdbMapUvErr(TSDB_UV_ERRNO_MIN, modules[index]) == TSDB_UV_ERRNO_MIN);
  }
}

int main(int argc, char **argv) {
  testFault = "setup";
  REQUIRE(argc == 4);
  bool xnode = strcmp(argv[1], "xnode") == 0;
  testIsXnode = xnode;
  if (xnode) REQUIRE(uv_os_setenv("XNODED_CONTROL_SESSION", "stale") == 0);
  checkErrorMapping();
  testChildPath = argv[3];
  testStarter = uv_thread_self();
  if (xnode) checkXnodedRejectsInvalidCredentialLength();
  char   temp[PATH_MAX];
  size_t tempSize = sizeof(temp);
  REQUIRE(uv_os_tmpdir(temp, &tempSize) == 0);
  char templatePath[PATH_MAX];
  joinTestPath(templatePath, sizeof(templatePath), temp, "/companion-lifecycle-XXXXXX");
  uv_fs_t req = {0};
  REQUIRE(uv_fs_mkdtemp(NULL, &req, templatePath, NULL) == 0);
  snprintf(testDirectory, sizeof(testDirectory), "%s", req.path);
  uv_fs_req_cleanup(&req);
  snprintf(tsDataDir, PATH_MAX, "%s", testDirectory);
  joinTestPath(testInvalidPath, sizeof(testInvalidPath), testDirectory, "/invalid.exe");
  FILE *invalid = fopen(testInvalidPath, "wb");
  REQUIRE(invalid != NULL);
  REQUIRE(fputs("not an executable\n", invalid) >= 0);
  REQUIRE(fclose(invalid) == 0);
#ifdef WINDOWS
  REQUIRE(uv_fs_chmod(NULL, &req, testInvalidPath, 0700, NULL) == 0);
#else
  // execvp may run an invalid executable as a shell script. Deny execution on
  // Unix so uv_spawn itself reliably fails, before any child exit callback.
  REQUIRE(uv_fs_chmod(NULL, &req, testInvalidPath, 0600, NULL) == 0);
#endif
  uv_fs_req_cleanup(&req);

  REQUIRE(uv_mutex_init(&testSpawnLock) == 0);
  REQUIRE(uv_sem_init(&testSpawnAttemptGate, 0) == 0);
  REQUIRE(uv_sem_init(&testSpawnPidGate, 0) == 0);

  if (strncmp(argv[2], "handoff-", 8) == 0) {
    REQUIRE(xnode);
    checkHandoff(argv[2]);
  } else {
    // Reuse the same global state without resetting it between starts.
    for (int attempt = 0; attempt < 3; ++attempt) {
      if (strcmp(argv[2], "join") == 0) {
        checkFailedJoin(xnode);
      } else {
        checkFailedStart(xnode, argv[2]);
      }
    }
    checkSuccessfulStart(xnode);
    checkSuccessfulStart(xnode);
    if (xnode) {
      checkXnodedStopDuringBackoff();
      checkXnodedRepeatedRestartStop();
    }
  }

  uv_sem_destroy(&testSpawnPidGate);
  uv_sem_destroy(&testSpawnAttemptGate);
  uv_mutex_destroy(&testSpawnLock);

  REQUIRE(remove(testInvalidPath) == 0);
  REQUIRE(uv_fs_rmdir(NULL, &req, testDirectory, NULL) == 0);
  uv_fs_req_cleanup(&req);
  printf("PASS %s %s\n", argv[1], argv[2]);
  return 0;
}

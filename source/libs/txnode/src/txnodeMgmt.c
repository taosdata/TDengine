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

// clang-format off
#include "uv.h"
#include "os.h"
#include "tarray.h"
#include "tglobal.h"
#include "tlockfree.h"
#include "tutil.h"
#include "txnode.h"
#include "txnodeInt.h"
#include "osString.h"

// clang-format on

#define XNODED_DEFAULT_EXEC_NAME "xnoded"

#define XNODED_XNODED_PID_NAME ".xnoded.pid"

#define XNODED_RESTART_BASE_DELAY_MS  500
#define XNODED_RESTART_MAX_DELAY_MS   30000
#define XNODED_STABLE_RUN_MS          60000
// Keep the SHOW freshness bound aligned with ha_core::HEARTBEAT_WINDOW.

typedef struct {
  bool         isStarted;
  bool         needCleanUp;
  uv_loop_t    loop;
  uv_thread_t  thread;
  uv_barrier_t barrier;
  uv_process_t *process;
  int32_t      spawnErr;
  uv_pipe_t   *ctrlPipe;
  uv_async_t   stopAsync;
  uv_timer_t   restartTimer;
  bool         restartTimerInitialized;
  int64_t      restartDelayMs;
  int64_t      lastSpawnMs;
  uv_mutex_t   lifecycleLock;
  bool         lifecycleLockInitialized;
  bool         loopAcceptingStop;
  int32_t      isStopped;
  int32_t      dnodeId;
  int64_t      clusterId;
  int64_t      leaderTerm;
  SRWLatch     sessionLatch;
  int64_t      lastConfirmationMs;
  char         launchId[XNODED_LAUNCH_ID_LEN + 1];
  char         userPass[XNODE_USER_PASS_LEN];
  char         token[TSDB_TOKEN_LEN + 1];
  SEp          leaderEp;
} SXnodedData;

SXnodedData xnodedGlobal = {0};

bool xnodeMgmtCaptureSession(int64_t clusterId, int64_t leaderTerm, char launchId[XNODED_LAUNCH_ID_LEN + 1]) {
  SXnodedData *pData = &xnodedGlobal;
  if (launchId == NULL) return false;
  taosRLockLatch(&pData->sessionLatch);
  bool active = pData->clusterId == clusterId && pData->leaderTerm == leaderTerm && pData->launchId[0] != '\0' &&
                !atomic_load_32(&pData->isStopped);
  if (active) {
    memcpy(launchId, pData->launchId, sizeof(pData->launchId));
  } else {
    launchId[0] = '\0';
  }
  taosRUnLockLatch(&pData->sessionLatch);
  return active;
}

bool xnodeMgmtMatchesSession(int64_t clusterId, int64_t leaderTerm, const char *launchId) {
  SXnodedData *pData = &xnodedGlobal;
  if (launchId == NULL || launchId[0] == '\0') return false;

  taosRLockLatch(&pData->sessionLatch);
  bool matches = pData->clusterId == clusterId && pData->leaderTerm == leaderTerm && !atomic_load_32(&pData->isStopped) &&
                 strcmp(pData->launchId, launchId) == 0;
  taosRUnLockLatch(&pData->sessionLatch);
  return matches;
}

void xnodeMgmtRecordConfirmation(int64_t clusterId, int64_t leaderTerm, const char *launchId, int64_t startedMs) {
  SXnodedData *pData = &xnodedGlobal;
  if (launchId == NULL || launchId[0] == '\0') return;
  taosWLockLatch(&pData->sessionLatch);
  if (pData->clusterId == clusterId && pData->leaderTerm == leaderTerm && !atomic_load_32(&pData->isStopped) &&
      strcmp(pData->launchId, launchId) == 0 && startedMs > pData->lastConfirmationMs) {
    pData->lastConfirmationMs = startedMs;
  }
  taosWUnLockLatch(&pData->sessionLatch);
}

bool xnodeMgmtConfirmationFresh(int64_t clusterId, int64_t leaderTerm, int64_t nowMs) {
  SXnodedData *pData = &xnodedGlobal;
  taosRLockLatch(&pData->sessionLatch);
  int64_t start = pData->lastConfirmationMs;
  bool fresh = pData->clusterId == clusterId && pData->leaderTerm == leaderTerm && !atomic_load_32(&pData->isStopped) &&
               start > 0 && nowMs >= start && nowMs - start < XNODED_SHOW_WINDOW_MS;
  taosRUnLockLatch(&pData->sessionLatch);
  return fresh;
}

static void xnodeMgmtSetLaunchId(SXnodedData *pData, const char *launchId) {
  taosWLockLatch(&pData->sessionLatch);
  pData->lastConfirmationMs = 0;
  if (launchId != NULL && !atomic_load_32(&pData->isStopped)) {
    memcpy(pData->launchId, launchId, sizeof(pData->launchId));
  } else {
    pData->launchId[0] = '\0';
  }
  taosWUnLockLatch(&pData->sessionLatch);
}

static int32_t xnodeMgmtNewLaunchId(char *launchId, size_t size) {
  uint64_t nonce[2] = {0};
  int32_t  code = uv_random(NULL, NULL, nonce, sizeof(nonce), 0, NULL);
  if (code != 0) return code;
  int32_t len = snprintf(launchId, size, "%016" PRIx64 "%016" PRIx64, nonce[0], nonce[1]);
  return len == XNODED_LAUNCH_ID_LEN ? 0 : TSDB_CODE_XNODE_UV_EXEC_FAILURE;
}

static int32_t xnodeMgmtSpawnXnoded(SXnodedData *pData);
static void    xnodeMgmtScheduleRestart(SXnodedData *pData);
static void    xnodeMgmtRestartTimerCb(uv_timer_t *timer);
static void    xnodeMgmtCloseCtrlPipe(SXnodedData *pData);
static void    xnodeMgmtCloseProcess(uv_process_t *process);
static void    xnodeMgmtCleanupFiles(void);
static void    xnodeMgmtSetLoopAcceptingStop(SXnodedData *pData, bool accepting);

bool txnodeShouldRestartXnoded(int64_t exitStatus, int32_t termSignal, bool isStopped) {
  if (isStopped || (exitStatus == XNODED_PRIVATE_KEY_CONFIG_EXIT_CODE && termSignal == 0)) {
    return false;
  }
  return !(exitStatus == 0 && (termSignal == 0 || termSignal == SIGINT || termSignal == SIGTERM));
}

static bool txnodeEnvironmentNameEquals(const char *left, size_t left_len, const char *right, size_t right_len) {
  if (left_len != right_len) {
    return false;
  }
#ifdef WINDOWS
  return strncasecmp(left, right, left_len) == 0;
#else
  return strncmp(left, right, left_len) == 0;
#endif
}

static bool txnodeEnvironmentOverridesName(const char *name, size_t name_len, const char *const *overrides,
                                           int32_t override_count) {
  for (int32_t index = 0; index < override_count; ++index) {
    const char *override = overrides[index];
    if (override == NULL || override[0] == '\0') {
      continue;
    }
    const char *separator = strchr(override, '=');
    if (separator == NULL) {
      continue;
    }
    size_t override_name_len = (size_t)(separator - override);
    if (txnodeEnvironmentNameEquals(name, name_len, override, override_name_len)) {
      return true;
    }
  }
  return false;
}

void txnodeFreeEnvironment(char **environment) {
  if (environment == NULL) {
    return;
  }
  for (int32_t index = 0; environment[index] != NULL; ++index) {
    taosMemoryFree(environment[index]);
  }
  taosMemoryFree(environment);
}

int32_t txnodeBuildXnodedEnvironment(const char *const *inherited, int32_t inherited_count,
                                     const char *const *overrides, int32_t override_count, char ***environment) {
  if (inherited_count < 0 || override_count < 0 || overrides == NULL || environment == NULL ||
      (inherited_count > 0 && inherited == NULL) || *environment != NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  uint64_t environment_slots = (uint64_t)inherited_count + (uint64_t)override_count + 1;
  if (environment_slots > SIZE_MAX / sizeof(char *)) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  char **result = taosMemoryCalloc((size_t)environment_slots, sizeof(char *));
  if (result == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  int32_t output_index = 0;
  for (int32_t index = 0; index < inherited_count; ++index) {
    const char *entry = inherited[index];
    if (entry == NULL || entry[0] == '\0') {
      continue;
    }
    const char *separator = strchr(entry, '=');
    if (separator == NULL) {
      continue;
    }
    size_t name_len = (size_t)(separator - entry);
    if (txnodeEnvironmentOverridesName(entry, name_len, overrides, override_count)) {
      continue;
    }
    size_t length = strlen(entry) + 1;
    result[output_index] = taosMemoryCalloc(length, 1);
    if (result[output_index] == NULL) {
      txnodeFreeEnvironment(result);
      return TSDB_CODE_OUT_OF_MEMORY;
    }
    tstrncpy(result[output_index], entry, length);
    ++output_index;
  }

  for (int32_t index = 0; index < override_count; ++index) {
    if (overrides[index] == NULL || overrides[index][0] == '\0') {
      continue;
    }
    size_t length = strlen(overrides[index]) + 1;
    result[output_index] = taosMemoryCalloc(length, 1);
    if (result[output_index] == NULL) {
      txnodeFreeEnvironment(result);
      return TSDB_CODE_OUT_OF_MEMORY;
    }
    tstrncpy(result[output_index], overrides[index], length);
    ++output_index;
  }

  result[output_index] = NULL;
  *environment = result;
  return TSDB_CODE_SUCCESS;
}

static int32_t txnodeInheritProcessEnvironment(char ***environment, int32_t *environment_count) {
  *environment = NULL;
  *environment_count = 0;

  uv_env_item_t *items = NULL;
  int            item_count = 0;
  int            uv_error = uv_os_environ(&items, &item_count);
  if (uv_error != 0) {
    if (items != NULL) {
      uv_os_free_environ(items, item_count);
    }
    xndError("failed to read process environment for xnoded: %s", uv_strerror(uv_error));
    return TSDB_CODE_XNODE_UV_EXEC_FAILURE;
  }

  char **result = taosMemoryCalloc((size_t)item_count + 1, sizeof(char *));
  if (result == NULL) {
    uv_os_free_environ(items, item_count);
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  int32_t output_index = 0;
  for (int32_t index = 0; index < item_count; ++index) {
    const char *name = items[index].name;
    const char *value = items[index].value;
    if (name == NULL || value == NULL) {
      continue;
    }
    size_t name_len = strlen(name);
    size_t value_len = strlen(value);
    if (name_len > SIZE_MAX - value_len - 2) {
      txnodeFreeEnvironment(result);
      uv_os_free_environ(items, item_count);
      return TSDB_CODE_OUT_OF_RANGE;
    }
    size_t length = name_len + value_len + 2;
    result[output_index] = taosMemoryCalloc(length, 1);
    if (result[output_index] == NULL) {
      txnodeFreeEnvironment(result);
      uv_os_free_environ(items, item_count);
      return TSDB_CODE_OUT_OF_MEMORY;
    }
    (void)snprintf(result[output_index], length, "%s=%s", name, value);
    ++output_index;
  }

  uv_os_free_environ(items, item_count);
  *environment = result;
  *environment_count = output_index;
  return TSDB_CODE_SUCCESS;
}

static void getXnodedPidPath(char *pipeName, int32_t size) {
  int32_t len = strlen(tsDataDir);

  if (len > 0 && (tsDataDir[len - 1] != '/' && tsDataDir[len - 1] != '\\')) {
  #ifdef _WIN32
    snprintf(pipeName, size, "%s\\%s", tsDataDir, XNODED_XNODED_PID_NAME);
  #else
    snprintf(pipeName, size, "%s/%s", tsDataDir, XNODED_XNODED_PID_NAME);
  #endif
  } else {
    snprintf(pipeName, size, "%s%s", tsDataDir, XNODED_XNODED_PID_NAME);
  }
  xndDebug("xnode get xnoded pid path:%s", pipeName);
}

static void xnodeMgmtCtrlPipeCloseCb(uv_handle_t *handle) {
  taosMemoryFree(handle);
}

static void xnodeMgmtCloseCtrlPipe(SXnodedData *pData) {
  if (pData == NULL || pData->ctrlPipe == NULL) {
    return;
  }
  uv_pipe_t *pipe = pData->ctrlPipe;
  xnodeMgmtSetLaunchId(pData, NULL);
  pData->ctrlPipe = NULL;
  if (!uv_is_closing((uv_handle_t *)pipe)) {
    uv_close((uv_handle_t *)pipe, xnodeMgmtCtrlPipeCloseCb);
  }
}

static void xnodeMgmtCleanupFiles(void) {
  char xnodedPipeSocket[PATH_MAX] = {0};
  getXnodedPipeName(xnodedPipeSocket, PATH_MAX);
  if (0 != unlink(xnodedPipeSocket)) {
    xndWarn("txnode failed to unlink, socket: %s, err:%s", xnodedPipeSocket, terrstr());
  }

  char pidPath[PATH_MAX] = {0};
  getXnodedPidPath(pidPath, PATH_MAX);
  (void)taosRemoveFile(pidPath);
}

static void xnodeMgmtSetLoopAcceptingStop(SXnodedData *pData, bool accepting) {
  if (pData == NULL || !pData->lifecycleLockInitialized) {
    return;
  }
  uv_mutex_lock(&pData->lifecycleLock);
  pData->loopAcceptingStop = accepting;
  uv_mutex_unlock(&pData->lifecycleLock);
}

static void xnodeMgmtProcessCloseCb(uv_handle_t *handle) {
  taosMemoryFree(handle);
}

static void xnodeMgmtCloseProcess(uv_process_t *process) {
  if (process == NULL || uv_is_closing((uv_handle_t *)process)) {
    return;
  }
  uv_close((uv_handle_t *)process, xnodeMgmtProcessCloseCb);
}

static void xnodeMgmtRestartTimerCb(uv_timer_t *timer) {
  SXnodedData *pData = timer->data;
  if (pData == NULL) {
    return;
  }
  if (atomic_load_32(&pData->isStopped)) {
    xnodeMgmtCleanupFiles();
    uv_stop(&pData->loop);
    return;
  }

  int32_t code = xnodeMgmtSpawnXnoded(pData);
  if (code != TSDB_CODE_SUCCESS) {
    xndError("xnoded restart failed with code:%d", code);
    xnodeMgmtScheduleRestart(pData);
  }
}

static void xnodeMgmtScheduleRestart(SXnodedData *pData) {
  if (pData == NULL || atomic_load_32(&pData->isStopped)) {
    return;
  }

  // A process that ran for a while is a fresh failure, not part of the current crash loop.
  int64_t now = taosGetTimestampMs();
  if (pData->lastSpawnMs > 0 && now - pData->lastSpawnMs >= XNODED_STABLE_RUN_MS) {
    pData->restartDelayMs = XNODED_RESTART_BASE_DELAY_MS;
  }

  int64_t delayMs = pData->restartDelayMs;
  if (delayMs < XNODED_RESTART_BASE_DELAY_MS) {
    delayMs = XNODED_RESTART_BASE_DELAY_MS;
  }
  if (delayMs > XNODED_RESTART_MAX_DELAY_MS) {
    delayMs = XNODED_RESTART_MAX_DELAY_MS;
  }
  xndInfo("restart xnoded in %" PRId64 " ms", delayMs);
  if (uv_timer_start(&pData->restartTimer, xnodeMgmtRestartTimerCb, (uint64_t)delayMs, 0) != 0) {
    xndError("failed to schedule xnoded restart");
    xnodeMgmtCleanupFiles();
    uv_stop(&pData->loop);
    return;
  }

  pData->restartDelayMs =
      delayMs > XNODED_RESTART_MAX_DELAY_MS / 2 ? XNODED_RESTART_MAX_DELAY_MS : delayMs * 2;
}

static void    xnodeMgmtXnodedExit(uv_process_t *process, int64_t exitStatus, int32_t termSignal) {
  TAOS_XNODED_MGMT_CHECK_PTR_RVOID(process);
  SXnodedData *pData = process->data;
  if (pData == NULL) {
    xndError("xnoded process data is NULL");
    xnodeMgmtCloseProcess(process);
    return;
  }

  xndDebug("process xnoded exit with status %" PRId64 ", signal %d, isStopped:%d", exitStatus, termSignal,
           atomic_load_32(&pData->isStopped));

  bool restart = txnodeShouldRestartXnoded(exitStatus, termSignal, atomic_load_32(&pData->isStopped));

  // Clear the current process before closing it. The loop thread is the only owner
  // of this pointer; a stop request can no longer observe a closing handle.
  if (pData->process == process) {
    pData->process = NULL;
  }
  // The parent side of the child stdio pipe must be closed before a restart, otherwise
  // every failed spawn leaks its socketpair in taosd.
  xnodeMgmtCloseCtrlPipe(pData);
  xnodeMgmtCloseProcess(process);

  if (!restart) {
    xnodeMgmtCleanupFiles();
    if (exitStatus == XNODED_PRIVATE_KEY_CONFIG_EXIT_CODE && termSignal == 0) {
      xndError("xnoded exited due to invalid private key configuration; restart disabled");
    } else {
      xndInfo("xnoded process exit success");
    }
    uv_stop(&pData->loop);
  } else {
    xndDebug("xnoded process restart, exit status %" PRId64 ", signal %d", exitStatus, termSignal);
    xnodeMgmtScheduleRestart(pData);
  }
}
int32_t txnodeParseXnodedPid(const char *buf, int64_t len, int32_t *pid) {
  if (buf == NULL || pid == NULL || len <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  int64_t value = 0;
  int64_t index = 0;
  for (; index < len && buf[index] >= '0' && buf[index] <= '9'; ++index) {
    value = value * 10 + (buf[index] - '0');
    if (value > INT32_MAX) {
      return TSDB_CODE_INVALID_DATA_FMT;
    }
  }
  if (index == 0) {
    return TSDB_CODE_INVALID_DATA_FMT;
  }
  for (; index < len; ++index) {
    if (buf[index] != '\n' && buf[index] != '\r' && buf[index] != ' ') {
      return TSDB_CODE_INVALID_DATA_FMT;
    }
  }
  // 0 and negative values address process groups (or every process) in kill(2); 1 is init.
  if (value <= 1) {
    return TSDB_CODE_INVALID_DATA_FMT;
  }
  *pid = (int32_t)value;
  return TSDB_CODE_SUCCESS;
}

int32_t txnodeReadXnodedPidFile(const char *path, int32_t *pid) {
  if (path == NULL || pid == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  TdFilePtr pFile = taosOpenPrivateFile(path, TD_FILE_READ);
  if (pFile == NULL) {
    return terrno;
  }
  char    buf[32] = {0};
  int64_t readSize = taosReadFile(pFile, buf, sizeof(buf));
  int32_t code = TSDB_CODE_SUCCESS;
  if (readSize < 0) {
    code = terrno;
  } else if (readSize >= (int64_t)sizeof(buf)) {
    code = TSDB_CODE_INVALID_DATA_FMT;
  } else {
    code = txnodeParseXnodedPid(buf, readSize, pid);
  }
  (void)taosCloseFile(&pFile);
  return code;
}

int32_t txnodeWriteXnodedPidFile(const char *path, int32_t pid) {
  if (path == NULL || pid <= 1) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (taosRemoveFile(path) != 0 && !lastErrorIsFileNotExist()) {
    return terrno;
  }
  TdFilePtr pFile = taosOpenPrivateFile(path, TD_FILE_CREATE | TD_FILE_EXCL | TD_FILE_WRITE);
  if (pFile == NULL) {
    return terrno;
  }
  char    buf[32] = {0};
  int32_t len = snprintf(buf, sizeof(buf), "%d", pid);
  int32_t code = TSDB_CODE_SUCCESS;
  if (taosWriteFile(pFile, buf, len) != len) {
    code = terrno != 0 ? terrno : TSDB_CODE_FAILED;
  }
  (void)taosCloseFile(&pFile);
  if (code != TSDB_CODE_SUCCESS) {
    (void)taosRemoveFile(path);
  }
  return code;
}

bool txnodeIsXnodedProcess(int32_t pid) {
  if (pid <= 1) {
    return false;
  }
#ifdef __linux__
  char    procPath[64] = {0};
  uv_fs_t req = {0};
  (void)snprintf(procPath, sizeof(procPath), "/proc/%d", pid);
  bool owned = uv_fs_stat(NULL, &req, procPath, NULL) == 0 && req.statbuf.st_uid == geteuid();
  uv_fs_req_cleanup(&req);
  if (!owned) {
    return false;
  }

  (void)snprintf(procPath, sizeof(procPath), "/proc/%d/exe", pid);
  bool matched = false;
  if (uv_fs_readlink(NULL, &req, procPath, NULL) == 0 && req.ptr != NULL) {
    const char *exe = (const char *)req.ptr;
    const char *name = strrchr(exe, '/');
    name = (name == NULL) ? exe : name + 1;
    size_t       nameLen = strlen(name);
    const char   deletedSuffix[] = " (deleted)";
    const size_t deletedLen = sizeof(deletedSuffix) - 1;
    if (nameLen > deletedLen && strcmp(name + nameLen - deletedLen, deletedSuffix) == 0) {
      nameLen -= deletedLen;
    }
    matched = nameLen == strlen(XNODED_DEFAULT_EXEC_NAME) && strncmp(name, XNODED_DEFAULT_EXEC_NAME, nameLen) == 0;
  }
  uv_fs_req_cleanup(&req);
  return matched;
#else
  return true;
#endif
}

void killPreXnoded() {
  char path[PATH_MAX] = {0};
  getXnodedPidPath(path, sizeof(path));

  int32_t pid = 0;
  int32_t code = txnodeReadXnodedPidFile(path, &pid);
  if (code != TSDB_CODE_SUCCESS) {
    if (errorIsFileNotExist(code)) {
      xndDebug("xnode no previous xnoded pid file:%s", path);
    } else {
      xndWarn("xnode ignore untrusted xnoded pid file:%s since %s", path, tstrerror(code));
    }
    return;
  }

  if (!txnodeIsXnodedProcess(pid)) {
    xndWarn("xnode skip killing pid %d from %s, it is not an xnoded process owned by current user", pid, path);
    return;
  }

  int result = uv_kill((uv_pid_t)pid, SIGTERM);
  if (result != 0) {
    if (result != UV_ESRCH) {
      xndError("xnode failed to kill process %d: %s", pid, uv_strerror(result));
    }
    return;
  }
}

void saveXnodedPid(int32_t pid) {
  char path[PATH_MAX] = {0};
  getXnodedPidPath(path, sizeof(path));
  int32_t code = txnodeWriteXnodedPidFile(path, pid);
  if (code != TSDB_CODE_SUCCESS) {
    xndError("xnode failed to save xnoded pid %d to %s since %s", pid, path, tstrerror(code));
  }
}

static int32_t xnodeMgmtSpawnXnoded(SXnodedData *pData) {
  xndDebug("start to init xnoded");
  TAOS_XNODED_MGMT_CHECK_PTR_RCODE(pData);

  int32_t              err = 0;
  uv_process_options_t options = {0};
  bool                 firstSpawn = pData->lastSpawnMs == 0;

  char path[PATH_MAX] = {0};
  if (taosLocateCompanionExec(XNODED_DEFAULT_EXEC_NAME, path, sizeof(path)) != 0) {
    xndError("cannot find xnoded exec file in taosd directory or install directories");
    return TSDB_CODE_XNODE_UV_EXEC_FAILURE;
  }

  if (firstSpawn) {
    xndInfo("xnode mgmt spawn xnoded path: %s", path);
  } else {
    xndDebug("xnode mgmt spawn xnoded path: %s", path);
  }
  // Older children would ignore a new environment variable and resume
  // unversioned work. Require an argument they reject before initialization.
  char *argsXnoded[] = {path, "--xnode-control-v2", NULL};
  options.args = argsXnoded;
  options.file = path;

  options.exit_cb = xnodeMgmtXnodedExit;

  // The watchdog can spawn again without a new mnode term or a new endpoint.
  char launchId[XNODED_LAUNCH_ID_LEN + 1] = {0};
  err = xnodeMgmtNewLaunchId(launchId, sizeof(launchId));
  if (err != 0) return err;

  killPreXnoded();

  char xnodedPipeSocket[PATH_MAX] = {0};
  getXnodedPipeName(xnodedPipeSocket, PATH_MAX);
  if (0 != unlink(xnodedPipeSocket)) {
    xndWarn("txnode failed to unlink, ignore if first time, socket: %s, detail:%s", xnodedPipeSocket, terrstr());
  }

  // This pipe only detects parent shutdown through EOF. Enabling libuv IPC
  // triggers a child-process handshake that is unsupported by xnoded on Windows.
  // Allocate a pipe per spawn so a failed child cannot leak the previous socketpair.
  xnodeMgmtCloseCtrlPipe(pData);
  uv_pipe_t *ctrlPipe = taosMemoryCalloc(1, sizeof(uv_pipe_t));
  if (ctrlPipe == NULL) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  err = uv_pipe_init(&pData->loop, ctrlPipe, 0);
  if (err != 0) {
    taosMemoryFree(ctrlPipe);
    return err;
  }
  pData->ctrlPipe = ctrlPipe;

  uv_stdio_container_t child_stdio[3];
  child_stdio[0].flags = UV_CREATE_PIPE | UV_READABLE_PIPE;
  child_stdio[0].data.stream = (uv_stream_t *)ctrlPipe;
  child_stdio[1].flags = UV_IGNORE;
  child_stdio[2].flags = UV_INHERIT_FD;
  child_stdio[2].data.fd = 2;
  options.stdio_count = 3;
  options.stdio = child_stdio;

  options.flags = UV_PROCESS_DETACHED;

  char xnodedCfgDir[PATH_MAX + 32] = {0};
  snprintf(xnodedCfgDir, PATH_MAX + 32, "%s=%s", "XNODED_CFG_DIR", configDir);
  char xnodedLogDir[PATH_MAX + 32] = {0};
  snprintf(xnodedLogDir, PATH_MAX + 32, "%s=%s", "XNODED_LOG_DIR", tsLogDir);
  char dnodeIdEnvItem[128] = {0};
  snprintf(dnodeIdEnvItem, 128, "%s=%s:%d", "XNODED_LEADER_EP", pData->leaderEp.fqdn, pData->leaderEp.port);
  char xnodedUserPass[XNODE_USER_PASS_LEN + 32] = {0};
  if (pData->userPass[0] != '\0') {
    snprintf(xnodedUserPass, XNODE_USER_PASS_LEN + 32, "%s=%s", "XNODED_USER_PASS", pData->userPass);
  }
  char xnodedToken[TSDB_TOKEN_LEN + 32] = {0};
  if (pData->token[0] != '\0') {
    snprintf(xnodedToken, TSDB_TOKEN_LEN + 32, "%s=%s", "XNODED_TOKEN", pData->token);
  }
  char xnodeClusterId[64] = {0};
  snprintf(xnodeClusterId, 64, "%s=%" PRIu64, "XNODED_CLUSTER_ID", pData->clusterId);
  char controlSession[96] = {0};
  snprintf(controlSession, sizeof(controlSession), "XNODED_CONTROL_SESSION=%" PRId64 ":%s",
           pData->leaderTerm, launchId);
  char xnodePipeSocket[PATH_MAX + 32] = {0};
#ifdef WINDOWS
  snprintf(xnodePipeSocket, sizeof(xnodePipeSocket), "%s=%s", "XNODED_LISTEN", "127.0.0.1:6051");
#else
  snprintf(xnodePipeSocket, PATH_MAX + 32, "%s=%s", "XNODED_LISTEN", xnodedPipeSocket);
#endif
  char xnodedDsnPrivateKeyFile[PATH_MAX + 64] = {0};
  if (tsXnodedDsnPrivateKeyFile[0] != '\0') {
    snprintf(xnodedDsnPrivateKeyFile, sizeof(xnodedDsnPrivateKeyFile), "%s=%s",
             XNODED_XNODE_DSN_PRIVATE_KEY_FILE, tsXnodedDsnPrivateKeyFile);
  }

  char xnodedLogLevel[32] = {0};
  if (xndDebugFlag & DEBUG_INFO) {
    snprintf(xnodedLogLevel, 32, "%s=%s", "XNODED_LOG_LEVEL", "info");
  }
  if (xndDebugFlag & DEBUG_DEBUG) {
    snprintf(xnodedLogLevel, 32, "%s=%s", "XNODED_LOG_LEVEL", "debug");
  }
  if (xndDebugFlag & DEBUG_TRACE) {
    snprintf(xnodedLogLevel, 32, "%s=%s", "XNODED_LOG_LEVEL", "trace");
  }

  xndDebug("txnode env: leader ep: %s, pipe socket:%s, log level:%s, cluster_id: %s", dnodeIdEnvItem, xnodePipeSocket,
           xnodedLogLevel, xnodeClusterId);

  const char *envXnoded[] = {xnodedCfgDir,           xnodedLogDir,   dnodeIdEnvItem,
                             xnodedUserPass,         xnodedToken,    xnodeClusterId,
                             xnodePipeSocket,        xnodedLogLevel, xnodedDsnPrivateKeyFile,
                             controlSession,         NULL};

  char **envXnodedWithPEnv = NULL;
  char **inheritedEnvironment = NULL;
  int32_t inheritedEnvironmentCount = 0;
  err = txnodeInheritProcessEnvironment(&inheritedEnvironment, &inheritedEnvironmentCount);
  if (err != TSDB_CODE_SUCCESS) {
    goto _OVER;
  }
  err = txnodeBuildXnodedEnvironment((const char *const *)inheritedEnvironment, inheritedEnvironmentCount, envXnoded,
                                     ARRAY_SIZE(envXnoded) - 1, &envXnodedWithPEnv);
  txnodeFreeEnvironment(inheritedEnvironment);
  inheritedEnvironment = NULL;
  if (err != TSDB_CODE_SUCCESS) {
    goto _OVER;
  }
  options.env = envXnodedWithPEnv;

  // Allocate one process handle per spawn. libuv keeps an initialized handle in
  // loop->handle_queue until uv_close(), so reusing a single embedded handle
  // corrupts the queue on every restart.
  uv_process_t *process = taosMemoryCalloc(1, sizeof(*process));
  if (process == NULL) {
    err = TSDB_CODE_OUT_OF_MEMORY;
    terrno = err;
    goto _OVER;
  }
  process->data = (void *)pData;

  err = uv_spawn(&pData->loop, process, &options);
  if (err != 0) {
    xndError("cannot spawn xnoded. path: %s, error: %s", path, uv_strerror(err));
    // uv_spawn() can fail after the child has started when opening stdio fails.
    // Stop that child before closing its handle; detached children are not reaped
    // by closing the process handle.
    if (uv_is_active((uv_handle_t *)process)) {
      int32_t killErr = uv_process_kill(process, SIGTERM);
      if (killErr != 0 && killErr != UV_ESRCH) {
        xndWarn("failed to stop partially spawned xnoded, code:%d, reason:%s", killErr, uv_strerror(killErr));
      }
    }
    xnodeMgmtCloseProcess(process);
    process = NULL;
  } else {
    pData->process = process;
    xnodeMgmtSetLaunchId(pData, launchId);
    pData->lastSpawnMs = taosGetTimestampMs();
    if (firstSpawn) {
      xndInfo("xnoded is initialized, xnoded pid: %d", process->pid);
    } else {
      xndDebug("xnoded is initialized, xnoded pid: %d", process->pid);
    }
    saveXnodedPid(process->pid);
  }

_OVER:
  if (err != 0) {
    xnodeMgmtCloseCtrlPipe(pData);
  }
  txnodeFreeEnvironment(envXnodedWithPEnv);

  return err;
}

static void xnodeMgmtXnodedCloseWalkCb(uv_handle_t *handle, void *arg) {
  TAOS_XNODED_MGMT_CHECK_PTR_RVOID(handle);
  if (!uv_is_closing(handle)) {
    xndDebug("xnoded closing handle type:%d, ptr:%p", handle->type, handle);
    uv_close(handle, NULL);
  }
}

static void xnodeMgmtXnodedStopAsyncCb(uv_async_t *async) {
  TAOS_XNODED_MGMT_CHECK_PTR_RVOID(async);
  SXnodedData *pData = async->data;
  if (pData->restartTimerInitialized) {
    uv_timer_stop(&pData->restartTimer);
  }
  if (pData->process != NULL) {
    // Closing the parent side of the child stdin pipe signals parent shutdown
    // through EOF. The exit callback closes the process handle and stops the loop.
    xnodeMgmtCloseCtrlPipe(pData);
    int32_t err = uv_process_kill(pData->process, SIGTERM);
    if (err != 0 && err != UV_ESRCH) {
      xndError("stop xnoded: failed to kill process, code:%d, reason:%s", err, uv_strerror(err));
    }
  } else {
    xnodeMgmtCloseCtrlPipe(pData);
    xnodeMgmtCleanupFiles();
    uv_stop(&pData->loop);
  }
}

static void xnodeMgmtXnodedDrainLoop(SXnodedData *pData) {
  if (pData->restartTimerInitialized) {
    uv_timer_stop(&pData->restartTimer);
    pData->restartTimerInitialized = false;
  }
  xnodeMgmtCloseCtrlPipe(pData);
  // Use the process close callback so the per-spawn allocation is freed even if
  // the loop is draining while a child was still active.
  uv_process_t *process = pData->process;
  pData->process = NULL;
  xnodeMgmtCloseProcess(process);
  uv_walk(&pData->loop, xnodeMgmtXnodedCloseWalkCb, NULL);
  int32_t num = uv_run(&pData->loop, UV_RUN_DEFAULT);
  xndInfo("xnoded loop exit with %d active handles, line:%d", num, __LINE__);
  if (uv_loop_close(&pData->loop) != 0) {
    xndError("xnoded loop close failed, lino:%d", __LINE__);
  }
}

static void xnodeMgmtWatchXnoded(void *args) {
  TAOS_XNODED_MGMT_CHECK_PTR_RVOID(args);
  SXnodedData *pData = args;
  bool loopInitialized = false;
  TAOS_UV_CHECK_ERRNO(uv_loop_init(&pData->loop));
  loopInitialized = true;
  TAOS_UV_CHECK_ERRNO(uv_async_init(&pData->loop, &pData->stopAsync, xnodeMgmtXnodedStopAsyncCb));
  pData->stopAsync.data = pData;
  TAOS_UV_CHECK_ERRNO(uv_timer_init(&pData->loop, &pData->restartTimer));
  pData->restartTimer.data = pData;
  pData->restartTimerInitialized = true;
  xnodeMgmtSetLoopAcceptingStop(pData, true);
  TAOS_UV_CHECK_ERRNO(xnodeMgmtSpawnXnoded(pData));
  atomic_store_32(&pData->spawnErr, 0);
  (void)uv_barrier_wait(&pData->barrier);
  int32_t num = uv_run(&pData->loop, UV_RUN_DEFAULT);
  xndInfo("xnoded loop exit with %d active handles, line:%d", num, __LINE__);

  // From this point the loop no longer accepts a stop notification; a later
  // stop only needs to join the worker after it has drained the loop.
  xnodeMgmtSetLoopAcceptingStop(pData, false);
  xnodeMgmtXnodedDrainLoop(pData);
  return;

_exit:
  {
    int32_t failCode = terrno;
    // Failure-only exit: success returns above. Always release the starter.
    // Publish the result before the starter can read it after the barrier.
    atomic_store_32(&pData->spawnErr, tsdbMapUvErr(failCode, TSDB_CODE_XNODE_UV_EXEC_FAILURE));
    (void)uv_barrier_wait(&pData->barrier);
    xnodeMgmtSetLoopAcceptingStop(pData, false);
    // The starter only joins on failure. This thread owns all handle cleanup,
    // including stopAsync and ctrlPipe from a partially completed spawn.
    if (loopInitialized) {
      xnodeMgmtXnodedDrainLoop(pData);
    }

    const char *reason = (failCode < 0 && failCode > TSDB_UV_ERRNO_MIN) ? uv_strerror(failCode) : tstrerror(failCode);
    xndError("xnoded thread start failed with code:%d, reason:%s", failCode, reason);
    terrno = TSDB_CODE_XNODE_UV_EXEC_FAILURE;
  }
}

/**
 * start xnoded that serves xnode function invocation under dnode startDnodeId
 * @param startDnodeId
 * @return
 */
int32_t xnodeMgmtStartXnoded(SXnode *pXnode) {
  int32_t code = 0, lino = 0;
  bool    barrierInitialized = false;
  bool    canRetry = true;

  SXnodedData *pData = &xnodedGlobal;
  if (pData->isStarted) {
    xndInfo("dnode start xnoded already called");
    return atomic_load_32(&pData->spawnErr);
  }
  if (pXnode->upLen < 0 || pXnode->upLen >= (int32_t)sizeof(pData->userPass)) {
    xndError("start xnoded: invalid user pass length:%d", pXnode->upLen);
    return TSDB_CODE_INVALID_MSG;
  }
  atomic_store_32(&pData->spawnErr, 0);
  atomic_store_32(&pData->isStopped, 0);
  pData->leaderEp = pXnode->ep;
  pData->isStarted = true;
  pData->process = NULL;
  pData->ctrlPipe = NULL;
  pData->restartTimerInitialized = false;
  pData->restartDelayMs = XNODED_RESTART_BASE_DELAY_MS;
  pData->lastSpawnMs = 0;
  pData->lifecycleLockInitialized = false;
  pData->loopAcceptingStop = false;
  char dnodeId[8] = {0};
  snprintf(dnodeId, sizeof(dnodeId), "%d", pXnode->dnodeId);
  TAOS_CHECK_GOTO(uv_os_setenv("DNODE_ID", dnodeId), &lino, _exit);
  pData->dnodeId = pXnode->dnodeId;
  taosWLockLatch(&pData->sessionLatch);
  pData->clusterId = pXnode->clusterId;
  pData->leaderTerm = pXnode->leaderTerm;
  pData->launchId[0] = '\0';
  taosWUnLockLatch(&pData->sessionLatch);
  memset(pData->userPass, 0, sizeof(pData->userPass));
  memcpy(pData->userPass, pXnode->userPass, pXnode->upLen);
  memset(pData->token, 0, sizeof(pData->token));
  memcpy(pData->token, pXnode->token, TSDB_TOKEN_LEN);

  int32_t mutexErr = uv_mutex_init(&pData->lifecycleLock);
  if (mutexErr != 0) {
    code = mutexErr;
    lino = __LINE__;
    goto _exit;
  }
  pData->lifecycleLockInitialized = true;

  TAOS_CHECK_GOTO(uv_barrier_init(&pData->barrier, 2), &lino, _exit);
  barrierInitialized = true;
  TAOS_CHECK_GOTO(uv_thread_create(&pData->thread, xnodeMgmtWatchXnoded, pData), &lino, _exit);
  (void)uv_barrier_wait(&pData->barrier);
  int32_t err = atomic_load_32(&pData->spawnErr);
  if (err != 0) {
    // stopAsync may already be closing. The worker needs no stop notification.
    int32_t joinErr = uv_thread_join(&pData->thread);
    if (joinErr != 0) {
      // Keep the barrier and started flag while the worker may still use them.
      xndError("start xnoded: failed to join xnoded thread, code:%d", joinErr);
      barrierInitialized = false;
      canRetry = false;
    } else {
      xndInfo("xnoded is cleaned up after spawn err");
    }
    TAOS_CHECK_GOTO(err, &lino, _exit);
  } else {
    pData->needCleanUp = true;
  }

  return 0;

_exit:
  if (code != 0) {
    if (barrierInitialized) {
      uv_barrier_destroy(&pData->barrier);
    }
    if (canRetry) {
      pData->isStarted = false;
      pData->needCleanUp = false;
      if (pData->lifecycleLockInitialized) {
        uv_mutex_destroy(&pData->lifecycleLock);
        pData->lifecycleLockInitialized = false;
      }
    }
    // uv_strerror allocates and never frees a string for codes outside the libuv
    // range, which LeakSanitizer reports. TSDB_CODE_* values take that path.
    const char *reason = (code > TSDB_UV_ERRNO_MIN && code < 0) ? uv_strerror(code) : tstrerror(code);
    xndError("xnoded start failed with lino:%d, code:%d, error: %s", lino, code, reason);
    code = tsdbMapUvErr(code, TSDB_CODE_XNODE_UV_EXEC_FAILURE);
  }
  return code;
}
/**
 * stop xnoded
 * @return
 */
void xnodeMgmtStopXnoded(void) {
  SXnodedData *pData = &xnodedGlobal;
  xndInfo("stopping xnoded, need cleanup:%d, spawn err:%d, isStopped:%d", pData->needCleanUp, pData->spawnErr, atomic_load_32(&pData->isStopped));
  if (!pData->needCleanUp || atomic_load_32(&pData->isStopped)) {
    return;
  }
  atomic_store_32(&pData->isStopped, 1);
  xnodeMgmtSetLaunchId(pData, NULL);
  pData->needCleanUp = false;

  // The loop thread owns the process handle. Only wake it here; it either
  // terminates a running child or stops an already-pending restart timer.
  if (pData->lifecycleLockInitialized) {
    uv_mutex_lock(&pData->lifecycleLock);
    if (pData->loopAcceptingStop) {
      if (uv_async_send(&pData->stopAsync) != 0) {
        xndError("stop xnoded: failed to send stop async");
      }
    }
    uv_mutex_unlock(&pData->lifecycleLock);
  }

  xndInfo("xnoded waiting to clean up");
  if (uv_thread_join(&pData->thread) != 0) {
    xndError("stop xnoded: failed to join xnoded thread");
    return;
  }
  uv_barrier_destroy(&pData->barrier);
  if (pData->lifecycleLockInitialized) {
    uv_mutex_destroy(&pData->lifecycleLock);
    pData->lifecycleLockInitialized = false;
  }
  xndInfo("xnoded is cleaned up");

  pData->isStarted = false;
  pData->process = NULL;
  pData->ctrlPipe = NULL;
  pData->restartTimerInitialized = false;
  pData->loopAcceptingStop = false;

  return;
}

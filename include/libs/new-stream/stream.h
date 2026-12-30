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

#ifndef TDENGINE_STREAM_H
#define TDENGINE_STREAM_H

#ifdef __cplusplus
extern "C" {
#endif

#include "streamMsg.h"
#include "tlist.h"
#include "tlog.h"
#include "executor.h"

#define STREAM_HB_INTERVAL_MS 600

#define STREAM_MAX_GROUP_NUM  5
#define STREAM_MAX_THREAD_NUM 5
#define STREAM_RETURN_ROWS_NUM  4096
#define STREAM_RETURN_BLOCK_NUM 4096
// #define STREAM_RETURN_ROWS_NUM_NEW 1000000

#define STREAM_ACT_MIN_DELAY_MSEC (STREAM_MAX_GROUP_NUM * STREAM_HB_INTERVAL_MS)
#define STREAM_PULL_TASK_NOT_EXIST_RETRY_LIMIT 10
// MNode detects a stale Reader after one 30-second isolation window and may need
// a second vgroup health-check slot before it can redeploy the Reader.  Forty
// pull retries cover two health-check cycles and leave deployment time to spare.
#define STREAM_PULL_READER_RECOVERY_RETRY_LIMIT 40

#define STREAM_FLAG_TRIGGER_READER  (1 << 0)
#define STREAM_FLAG_TOP_RUNNER      (1 << 1)
#define STREAM_FLAG_REDEPLOY_RUNNER (1 << 2)
#define STREAM_FLAG_REF_EXT_SOURCE  (1 << 3)  // stream references at least one external source
#define STREAM_FLAG_REMOTE_READER_DEPLOY (1 << 4)  // Heartbeat action flag for a replayable remote Reader.
#define STREAM_FLAG_EXTEND_ARCHIVE_BUDGET (1 << 5)  // Reader may combine archive pages across the 4 MiB boundary.
#define STREAM_FLAG_RELOAD_FROZEN (1 << 6)  // Heartbeat only. The Trigger is retained for handoff cleanup.
// Stored on SStreamObj.flags only (never on task status): while a START / STOP STREAM is pending in a
// transaction, the stream is in META_TXN_PRE_ALTER and this bit holds the target state, set = "stopped".
// It is meaningful only in that state. The bit is persisted with the stream object, so keep its value.
#define STREAM_FLAG_TXN_TARGET_STOPPED (1ULL << 8)

#define STREAM_IS_TRIGGER_READER(_flags) ((_flags) & STREAM_FLAG_TRIGGER_READER)
#define STREAM_IS_TOP_RUNNER(_flags) ((_flags) & STREAM_FLAG_TOP_RUNNER)
#define STREAM_IS_REDEPLOY_RUNNER(_flags) ((_flags) & STREAM_FLAG_REDEPLOY_RUNNER)
#define STREAM_IS_REF_EXT_SOURCE(_flags) ((_flags) & STREAM_FLAG_REF_EXT_SOURCE)
#define STREAM_IS_TXN_TARGET_STOPPED(_flags) (((_flags) & STREAM_FLAG_TXN_TARGET_STOPPED) != 0)

#define STREAM_CLR_FLAG(st, f) (st) &= (~f)

typedef enum EStreamExtBindingKind {
  STRIGGER_EXT_BINDING_TRIGGER = 0,
  STRIGGER_EXT_BINDING_CALC = 1,
} EStreamExtBindingKind;

typedef struct SStreamTaskStats SStreamTaskStats;

typedef struct SStreamReaderTask {
  SStreamTask       task;
  SStreamTaskStats *pStats;
  int8_t            triggerReader;
  bool              snodeOwned;
  void             *info;
} SStreamReaderTask;

typedef struct SStreamReaderResponseStats {
  int64_t  requestStartMonoUs;
  uint64_t dataRows;
  uint64_t dataBlocks;
  int64_t  lastReturnedWalVer;
  int64_t  activeScanContexts;
  int64_t  tableCount;
  bool     lastReturnedWalVerValid;
  bool     activeScanContextsValid;
  bool     tableCountValid;
} SStreamReaderResponseStats;

int64_t streamTaskGetMonotonicUs(void);
int32_t stmMaybeRotateTaskStats(SStreamTask *pTask, SStreamTaskStats *pStats, int64_t nowMonoUs, bool debugEnabled);
void    stReaderResponseStatsSetWalData(SStreamReaderResponseStats *pResponse, const SSTriggerWalNewRsp *pWalResponse);
void stReaderTaskRecordPullResult(SStreamReaderTask *pTask, const SStreamReaderResponseStats *pResponse, int32_t code,
                                  int64_t nowMonoUs, int64_t nowWallMs);

typedef enum {
  STRIGGER_AHANDLE_PARAM_PULL_REQUEST = 0,
  STRIGGER_AHANDLE_PARAM_NESTED_INPUT_ROUTE,
  STRIGGER_AHANDLE_PARAM_NESTED_RECOVERY,
  STRIGGER_AHANDLE_PARAM_NESTED_RECOVERY_PSEUDO,
  STRIGGER_AHANDLE_PARAM_PERIOD_INPUT,
  STRIGGER_AHANDLE_PARAM_TIME_ALIGN_BOUND,
  STRIGGER_AHANDLE_PARAM_TIME_ALIGN_CLOSE,
  STRIGGER_AHANDLE_PARAM_TIME_ALIGN_SEED,
  STRIGGER_AHANDLE_PARAM_TIME_ALIGN_BODY,
  STRIGGER_AHANDLE_PARAM_TIME_ALIGN_VALIDATE,
  STRIGGER_AHANDLE_PARAM_RESULT_VALIDATE,
  STRIGGER_AHANDLE_PARAM_TIME_ALIGN_WAL_CHECK,
  STRIGGER_AHANDLE_PARAM_TIME_ALIGN_WAL_RANGE,
} ESTriggerAHandleParamType;

typedef struct SSTriggerAHandle {
  int64_t streamId;
  int64_t taskId;
  int64_t sessionId;
  int32_t requestType;
  int64_t requestGeneration;
  int64_t requestGid;
  int8_t  paramType; /* ESTriggerAHandleParamType */
  void   *param;
  SSDataBlock                **timeAlignBlock; /* synchronous history continuation only */
  bool                         timeAlignDone;
  uint64_t                     timeAlignRound;
  void   *pullOwner; /* borrowed owner for pull requests that require terminal cleanup */
  uint64_t progressStepId;
  uint64_t progressRequestToken;
  SStreamManualRecalcAttemptId manualAttempt;
} SSTriggerAHandle;

typedef enum {
  STREAM_NESTED_INPUT_REALTIME = 0,
  STREAM_NESTED_INPUT_HISTORY,
  STREAM_NESTED_INPUT_RECOVERY,
} EStreamNestedInputOwner;

typedef enum {
  STREAM_NESTED_CURSOR_NONE = 0,
  STREAM_NESTED_CURSOR_ROSTER,
  STREAM_NESTED_CURSOR_SOURCE_DATA,
} EStreamNestedCursorFamily;

typedef struct {
  EStreamNestedInputOwner   owner;
  ESTriggerPullType         pullType;
  int64_t                   sessionId;
  int64_t                   ownerId;
  uint64_t                  generation;
  int64_t                   readerTaskId;
  EStreamNestedCursorFamily cursorFamily;
  uint64_t                  rosterId;
  uint64_t                  cursorId;
  uint64_t                  snapshotLeaseId;
  uint32_t                  pageSeq;
  int32_t                   rosterIndex;
  int32_t                   sourceIndex;
  int32_t                   subSourceIndex;
} SStreamNestedInputRoute;

typedef enum sinkHandleInitState {
  SINK_HANDLE_UNINITIALIZED = 0,
  SINK_HANDLE_INITIALIZING = 1,
  SINK_HANDLE_INITIALIZED = 2
} sinkHandleInitState;

typedef struct SStreamRunnerGroupedContinuation SStreamRunnerGroupedContinuation;
typedef struct SStreamRunnerResultState         SStreamRunnerResultState;

typedef struct SStreamRunnerFetchAbort {
  int64_t streamId;
  int64_t taskId;
  int64_t seriousId;
  int32_t execId;
  bool    queued;  // Linked in the runner pending-abort queue.
  TD_DLIST_NODE(SStreamRunnerFetchAbort);
} SStreamRunnerFetchAbort;

// Owned by one local calculation. The snode serializes execution and timer wakes until completion.
typedef struct SStreamResultWait {
  void   *runnerState;
  void   *sinkState;
  int32_t delayMs;
  bool    cancelled;
} SStreamResultWait;

typedef struct SStreamRunnerTaskExecution {
  const char        *pPlan;
  void              *pExecutor;
  struct SStreamNotifyPersistRound *pNotifyRound;
  void              *pQueryPlan;
  SStreamRuntimeInfo runtimeInfo;
  char               tbname[TSDB_TABLE_NAME_LEN];
  void              *pSinkHandle;
  SSDataBlock       *pOutBlock;
  int32_t            sinkHandleInited;  // 0: Uninitialized, 1: initializing, 2: initialized

  SStreamRunnerGroupedContinuation *pGroupedContinuation;
  SStreamRunnerResultState         *pResultState;
  int64_t            outputMemoryBytes;
  int64_t            executorMemoryBytes;
  // Guarded by execMgr.lock (the recycle path also holds stateLock). Both
  // fields must be zero/false in the slot template: a newly appended slot must
  // not be mistaken for an idle, previously built executor.
  int64_t            idleSinceMonoUs;  // 0 while running/never built; set when returned to the free list
  bool               everBuilt;        // executor was built before, so the next build is a post-recycle rebuild
  bool               resetFailed;      // failed recursive reset; destroy before returning to the free pool
  int64_t            memorySnapshotAtMonoUs;
  bool               outputMemoryValid;
  bool               executorMemoryValid;
  bool               memorySnapshotPublished;
  bool               fetchAbortPending;  // Guarded by execMgr.lock while the slot is live.
  SStreamRunnerFetchAbort fetchAbort;
  SStreamResultAdmission            resultAdmission;
} SStreamRunnerTaskExecution;

typedef struct SStreamRunnerTaskOutput {
  char                outDbFName[TSDB_DB_FNAME_LEN];
  char                outSTbName[TSDB_TABLE_NAME_LEN];
  int8_t              outTblType;
  SArray             *outCols;         // array of SFieldWithOptions
  SArray             *outStbFullCols;     // full out stb columns when outStbExists
  SArray             *outStbFullColCids;  // colIds for outStbFullCols
  SArray             *outTags;            // array of SFieldWithOptions
  uint64_t            outStbUid;
  int32_t             outStbVersion;
  SNodeList          *pTagValExprs;
  SArray             *colCids;
  SArray             *tagCids;
} SStreamRunnerTaskOutput;

typedef struct SStreamRunnerTaskNotification {
  int8_t calcNotifyOnly;
  // notify options
  SArray* pNotifyAddrUrls;
} SStreamRunnerTaskNotification;

typedef struct SStreamRunnerTaskExecMgr {
  SList*        pFreeExecs;
  SList*        pRunningExecs;
  TdThreadMutex lock;
  bool          lockInited;
  TdThreadMutex stateLock;
  bool          stateLockInited;
  int32_t       execBuildNum;
} SStreamRunnerTaskExecMgr;

typedef struct SStreamTagInfo {
  SStreamGroupValue val;
  char tagName[TSDB_COL_NAME_LEN];
} SStreamTagInfo;

typedef struct SStreamRunnerTask {
  SStreamTask                   task;
  SStreamTaskStats             *pStats;
  SStreamRunnerTaskExecMgr      execMgr;
  SStreamRunnerTaskOutput       output;
  SStreamRunnerTaskNotification notification;
  const char                   *pPlan;
  int32_t                       parallelExecutionNun;
  SMsgCb                        msgCb;
  void                         *pMsgCb;
  void                         *pWorkerCb;
  void                         *pSubTableExpr;
  SArray                       *forceOutCols;  // array of SStreamOutCol, only available when forceOutput is true
  bool                          topTask;
  bool                          lowLatencyCalc;
  int8_t                        vtableDeployGot;
  char                         *streamName;
  int32_t                       addOptions;
  int64_t                       mgmtReqId;
  struct SStreamDerivativeLogState* pDerivativeLogState;
} SStreamRunnerTask;

typedef struct SStreamCacheReadInfo {
  SStreamTask  taskInfo;
  int64_t      gid;
  TSKEY        start;
  TSKEY        end;
  const char  *eventConditionPath;
  const SStreamContextPolicy   *pContextPolicy;
  const SStreamAncestorContext *pAncestorContext;
  const SStreamRuntimeFuncInfo *pRuntime;
  SStreamCacheScope             cacheScope;
  int32_t                       readInfoIndex;
  bool                          hasCacheScope;
  bool                          reset;
  SSDataBlock *pBlock;
} SStreamCacheReadInfo;

int32_t stBindStreamCacheReadScope(const SStreamRuntimeFuncInfo *pRuntime, SStreamCacheReadInfo *pReadInfo);
void    stClearStreamCacheReadScope(SStreamCacheReadInfo *pReadInfo);

#define STRIGGER_RECALC_RANGE_MAX_HOURS 24

#define STM_CHK_SET_ERROR(CMD)        \
    do {                              \
      code = (CMD);                   \
      if (code < TSDB_CODE_SUCCESS) { \
        atomic_store_32(&((SStreamTask *)pTask)->errorCode, code);  \
        atomic_store_32((int32_t*)&((SStreamTask *)pTask)->status, STREAM_STATUS_FAILED);         \
        ST_TASK_ELOG("task failed in %s at line %d", __FUNCTION__, __LINE__);       \
      }                               \
    } while (0)


#define STM_CHK_SET_ERROR_EXIT(CMD)        \
    do {                              \
      code = (CMD);                   \
      if (code < TSDB_CODE_SUCCESS) { \
        lino = __LINE__;              \
        atomic_store_32(&((SStreamTask *)pTask)->errorCode, code);  \
        atomic_store_32((int32_t*)&((SStreamTask *)pTask)->status, STREAM_STATUS_FAILED);         \
        ST_TASK_ELOG("task failed in %s at line %d", __FUNCTION__, __LINE__);       \
        goto _exit;                   \
      }                               \
    } while (0)

#define STREAM_GID(_streamId) ((uint64_t)(_streamId) % STREAM_MAX_GROUP_NUM)

#define STREAM_CHECK_RET_GOTO(CMD) \
  code = (CMD);                    \
  if (code != TSDB_CODE_SUCCESS) { \
    lino = __LINE__;               \
    goto end;                      \
  }

#define STREAM_CHECK_NULL_GOTO(CMD, ret) \
  if ((CMD) == NULL) {                   \
    code = ret;                          \
    lino = __LINE__;                     \
    goto end;                            \
  }

#define STREAM_CHECK_CONDITION_GOTO(CMD, ret) \
  if (CMD) {                                  \
    code = ret;                               \
    lino = __LINE__;                          \
    goto end;                                 \
  }

#define STREAM_PRINT_LOG_END(code, lino)                                       \
  if (code != 0) {                                                             \
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code)); \
  } else {                                                                     \
    stDebug("%s done success", __func__);                                      \
  }

#define STREAM_PRINT_LOG_END_WITHID(code, lino)                                     \
  if (code == TSDB_CODE_STREAM_NO_CONTEXT) {                                        \
    ST_TASK_WLOG("%s warn at line %d since %s", __func__, lino, tstrerror(code)); \
  } else if (code != 0) {                                                           \
    ST_TASK_ELOG("%s failed at line %d since %s", __func__, lino, tstrerror(code)); \
  } else {                                                                          \
    ST_TASK_DLOG("%s done success", __func__);                                      \
  }

// clang-format off
#define stFatal(...) do { if (stDebugFlag & DEBUG_FATAL) { taosPrintLog("STM FATAL ", DEBUG_FATAL, 255,         __VA_ARGS__); }} while(0)
#define stError(...) do { if (stDebugFlag & DEBUG_ERROR) { taosPrintLog("STM ERROR ", DEBUG_ERROR, 255,         __VA_ARGS__); }} while(0)
#define stWarn(...)  do { if (stDebugFlag & DEBUG_WARN)  { taosPrintLog("STM WARN  ", DEBUG_WARN,  255,         __VA_ARGS__); }} while(0)
#define stInfo(...)  do { if (stDebugFlag & DEBUG_INFO)  { taosPrintLog("STM INFO  ", DEBUG_INFO,  255,         __VA_ARGS__); }} while(0)
#define stDebug(...) do { if (stDebugFlag & DEBUG_DEBUG) { taosPrintLog("STM DEBUG ", DEBUG_DEBUG, stDebugFlag, __VA_ARGS__); }} while(0)
#define stDebugL(...) do { if (stDebugFlag & DEBUG_DEBUG) { taosPrintLongString("STM DEBUG ", DEBUG_DEBUG, stDebugFlag, __VA_ARGS__); }} while(0)
#define stTrace(...) do { if (stDebugFlag & DEBUG_TRACE) { taosPrintLog("STM TRACE ", DEBUG_TRACE, stDebugFlag, __VA_ARGS__); }} while(0)
// clang-format on

#define ST_TASK_FLOG(param, ...)                                                                               \
  stFatal("TYPE: %s, NODE:%d, STREAM:%" PRIx64 ", TASK:%" PRIx64 ",SID:%" PRId64 ", SESSION:%" PRId64 " " param,               \
          gStreamTaskTypeStr[((SStreamTask *)pTask)->type], ((SStreamTask *)pTask)->nodeId,                    \
          ((SStreamTask *)pTask)->streamId, ((SStreamTask *)pTask)->taskId, ((SStreamTask *)pTask)->seriousId, ((SStreamTask *)pTask)->sessionId, \
          __VA_ARGS__)
#define ST_TASK_ELOG(param, ...)                                                                               \
  stError("TYPE: %s, NODE:%d, STREAM:%" PRIx64 ", TASK:%" PRIx64 ",SID:%" PRId64 ", SESSION:%" PRId64 " " param,               \
          gStreamTaskTypeStr[((SStreamTask *)pTask)->type], ((SStreamTask *)pTask)->nodeId,                    \
          ((SStreamTask *)pTask)->streamId, ((SStreamTask *)pTask)->taskId, ((SStreamTask *)pTask)->seriousId, ((SStreamTask *)pTask)->sessionId, \
          __VA_ARGS__)
#define ST_TASK_WLOG(param, ...)                                                                              \
  stWarn("TYPE: %s, NODE:%d, STREAM:%" PRIx64 ", TASK:%" PRIx64 ",SID:%" PRId64 ", SESSION:%" PRId64 " " param,               \
         gStreamTaskTypeStr[((SStreamTask *)pTask)->type], ((SStreamTask *)pTask)->nodeId,                    \
         ((SStreamTask *)pTask)->streamId, ((SStreamTask *)pTask)->taskId, ((SStreamTask *)pTask)->seriousId, ((SStreamTask *)pTask)->sessionId, \
         __VA_ARGS__)
#define ST_TASK_ILOG(param, ...)                                                                              \
  stInfo("TYPE: %s, NODE:%d, STREAM:%" PRIx64 ", TASK:%" PRIx64 ",SID:%" PRId64 ", SESSION:%" PRId64 " " param,               \
         gStreamTaskTypeStr[((SStreamTask *)pTask)->type], ((SStreamTask *)pTask)->nodeId,                    \
         ((SStreamTask *)pTask)->streamId, ((SStreamTask *)pTask)->taskId, ((SStreamTask *)pTask)->seriousId, ((SStreamTask *)pTask)->sessionId, \
         __VA_ARGS__)
#define ST_TASK_DLOG(param, ...)                                                                               \
  stDebug("TYPE: %s, NODE:%d, STREAM:%" PRIx64 ", TASK:%" PRIx64 ",SID:%" PRId64 ", SESSION:%" PRId64 " " param,               \
          gStreamTaskTypeStr[((SStreamTask *)pTask)->type], ((SStreamTask *)pTask)->nodeId,                    \
          ((SStreamTask *)pTask)->streamId, ((SStreamTask *)pTask)->taskId, ((SStreamTask *)pTask)->seriousId, ((SStreamTask *)pTask)->sessionId, \
          __VA_ARGS__)
#define ST_TASK_DLOGL(param, ...)                                                                               \
    stDebugL("TYPE: %s, NODE:%d, STREAM:%" PRIx64 ", TASK:%" PRIx64 ",SID:%" PRId64 ", SESSION:%" PRId64 " " param,               \
            gStreamTaskTypeStr[((SStreamTask *)pTask)->type], ((SStreamTask *)pTask)->nodeId,                    \
            ((SStreamTask *)pTask)->streamId, ((SStreamTask *)pTask)->taskId, ((SStreamTask *)pTask)->seriousId, ((SStreamTask *)pTask)->sessionId, \
            __VA_ARGS__)
#define ST_TASK_TLOG(param, ...)                                                                               \
  stTrace("TYPE: %s, NODE:%d, STREAM:%" PRIx64 ", TASK:%" PRIx64 ",SID:%" PRId64 ", SESSION:%" PRId64 " " param,               \
          gStreamTaskTypeStr[((SStreamTask *)pTask)->type], ((SStreamTask *)pTask)->nodeId,                    \
          ((SStreamTask *)pTask)->streamId, ((SStreamTask *)pTask)->taskId, ((SStreamTask *)pTask)->seriousId, ((SStreamTask *)pTask)->sessionId, \
          __VA_ARGS__)

#define stsFatal(param, ...) stFatal("%" PRIx64 " " param, streamId, __VA_ARGS__)
#define stsError(param, ...) stError("%" PRIx64 " " param, streamId, __VA_ARGS__)
#define stsWarn(param, ...)  stWarn("%" PRIx64 " " param, streamId, __VA_ARGS__)
#define stsInfo(param, ...)  stInfo("%" PRIx64 " " param, streamId, __VA_ARGS__)
#define stsDebug(param, ...) stDebug("%" PRIx64 " " param, streamId, __VA_ARGS__)
#define stsDebugL(param, ...) stDebugL("%" PRIx64 " " param, streamId, __VA_ARGS__)
#define stsTrace(param, ...) stTrace("%" PRIx64 " " param, streamId, __VA_ARGS__)

int32_t streamGetThreadIdx(int32_t threadNum, int64_t streamGId);
void    streamRemoveVnodeLeader(int32_t vgId);
void    streamAddVnodeLeader(int32_t vgId);
void    streamSetSnodeEnabled(  SMsgCb* msgCb);
void    streamSetSnodeDisabled(bool cleanup);
int32_t streamHbProcessRspMsg(SMStreamHbRspMsg *pRsp);
int32_t streamHbHandleRspErr(int32_t errCode, int64_t currTs);
// Initialization contract for the stream subsystem.
//
// streamInit()/streamCleanup() run unconditionally, including when the server config
// `disableStream` is enabled. An online dnode always allocates the stream mgmt state so that
// streams created before the config was turned on can still be stopped and dropped. As a
// result `disableStream` only prevents task (re)deployment; it no longer reduces the stream
// subsystem's resident footprint (async notify worker threads, pending-item pool, mnode stream
// mgmt thread contexts). The single remaining `disableStream` early-return lives in
// streamHbInit(): without the heartbeat timer nothing is ever (re)deployed.
int32_t streamInit(void *pDnode, getDnodeId_f getDnode, getMnodeEpset_f getMnode, getSynEpset_f getSynEpset);
void    streamGetMnodeEpset(SEpSet *pEpSet);
void    streamCleanup(void);

// Returns true once streamInit() has allocated the global stream mgmt state.
// Offline one-shot tools (e.g. -fMnode/mndDump.c) drive a mini-mnode without ever calling
// streamInit(), so callers that touch gStreamMgmt must check this first.
bool    streamMgmtInited(void);
int32_t streamAcquireTask(int64_t streamId, int64_t taskId, SStreamTask** ppTask, void** ppAddr);
bool    streamTaskExists(int64_t streamId, int64_t taskId);
void    streamReleaseTask(void* taskAddr);
int32_t streamAcquireTriggerTask(int64_t streamId, SStreamTask** ppTask, void** ppAddr);
void    streamHandleTaskError(int64_t streamId, int64_t taskId, int32_t errCode);
void smUndeploySnodeTasks(bool cleanup);

typedef enum {
  // Final verification allows two RPC intervals per checkpoint peer and one for validation and reply.
  STREAM_RELOAD_VERIFY_INTERVALS = 2 * 2 + 1,
  // Detached validation initializes the draft, reads the checkpoint and decodes its state.
  STREAM_RELOAD_VALIDATE_INTERVALS = 3,
  // ARM also authorizes the probe, generates the local checkpoint and reads it back before final verification.
  STREAM_RELOAD_ARM_INTERVALS = 1 + 2 + STREAM_RELOAD_VERIFY_INTERVALS,
} EStreamReloadWait;

static inline int32_t streamReloadWaitMs(int32_t rpcTimeoutMs, EStreamReloadWait intervals) {
  int64_t waitMs = (int64_t)rpcTimeoutMs * intervals;
  return waitMs > INT32_MAX ? INT32_MAX : (int32_t)waitMs;
}

int32_t streamProbeReloadTrigger(const SStreamReloadProbe *probe, int32_t *version);
int32_t streamProbeReloadTriggerWithStatus(const SStreamReloadProbe *probe, int32_t *version, int32_t *wait,
                                           int32_t *taskError);
int32_t streamPrepareReloadTrigger(SStmTaskDeploy *deployment, const SStreamReloadProbe *probe);
// TDMT_STREAM_RELOAD_CHECKPOINT envelope: zero, command, streamId, operation, version, checkpoint bytes.
#define STREAM_RELOAD_STAGE_CHECKPOINT     (-2)
#define STREAM_RELOAD_PROMOTE_CHECKPOINT   (-3)
#define STREAM_RELOAD_REPAIR_CHECKPOINT    (-4)
#define STREAM_RELOAD_CANCEL_CHECKPOINT    (-5)
#define STREAM_RELOAD_CHECKPOINT_HEADER_SIZE (3 * INT_BYTES + 2 * LONG_BYTES)
int32_t streamMigrateCheckpointFiles(void);
int32_t streamProcessReloadCheckpoint(const void* request, int32_t size);
int32_t streamMergePeerCheckpoint(int64_t streamId, void* data, int32_t size, void** newer, int64_t* newerSize);
int32_t streamWriteCheckPoint(int64_t streamId, void* data, int64_t dataLen);
int32_t streamReadCheckPoint(int64_t streamId, void** data, int64_t* dataLen);
void    streamDeleteCheckPoint(int64_t streamId);
int32_t streamSyncWriteCheckpoint(int64_t streamId, SEpSet* epSet, void* data, int64_t dataLen);
int32_t streamSyncDeleteCheckpoint(int64_t streamId, SEpSet* epSet);
bool    streamCheckpointPeerUnavailable(int32_t code);
int32_t streamApplyCheckpointSyncResponse(int64_t streamId, int64_t requestId, int32_t result, void* data, int32_t len);
// int32_t streamCheckpointSetNotReady(int64_t streamId);
// bool    streamCheckpointIsReady(int64_t streamId);
int32_t streamSyncAllCheckpoints(SEpSet* epSet);
void    streamDeleteAllCheckpoints();
void    smUndeploySnodeTasks(bool cleanup);
int32_t stTriggerTaskValidateResult(SStreamTask *task, const SStreamResultAdmission *claim,
                                    const SRpcHandleInfo *reply);
int32_t stTriggerTaskProcessRsp(SStreamTask *pTask, SRpcMsg *pRsp, int64_t *pErrTaskId);
int32_t stTriggerTaskGetStatus(SStreamTask *pTask, SSTriggerRuntimeStatus *pStatus);
int32_t stTriggerTaskGetDelay(SStreamTask *pTask, int64_t *pDelay, bool *pFillHisFinished);
int32_t stStreamExtRegistryEntryId(int8_t sourceType, const SStreamExtSourceIdentityReq *pIdentity,
                                   int64_t *pRegistryEntryId);
int64_t stStreamExtBindingId(int64_t registryEntryId, int64_t virtualUid, int64_t virtualGid,
                             EStreamExtBindingKind kind, int32_t virtualSlot, const char *pExternalColumn);

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_STREAM_H

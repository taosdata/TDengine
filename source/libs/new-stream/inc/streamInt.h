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

#ifndef TDENGINE_STREAM_INT_H
#define TDENGINE_STREAM_INT_H

#include "executor.h"
#include "streamNotifyPersist.h"
#include "query.h"
#include "stream.h"
#include "streamRunner.h"
#include "streamTriggerTask.h"
#include "tlist.h"
#include "tobjpool.h"
#include "tref.h"
#include "trpc.h"
#include "ttimer.h"

#ifdef __cplusplus
extern "C" {
#endif

#define STREAM_GRP_STREAM_NUM             20
#define STREAM_HB_ERR_HANDLE_MAX_DELAY    300000

typedef struct {
  int64_t    period;
  SSHashObj* polls;    // opaque heartbeat token -> poll serial
  SSHashObj* retired;  // (stream, task, seriousId) -> last poll issued before retirement
} SReaderPollWindow;

typedef struct SStreamHbInfo {
  int32_t      lastErrCode;
  int64_t      lastErrTs;
  tmr_h        hbTmr;
  SStreamHbMsg hbMsg;
  SStreamReaderRuntime readerRuntime;
  SRWLatch     readerDeployLock;  // Serializes guarded task-map claims with Reader retirement.
  int64_t              readerPollSerial;
  SReaderPollWindow    readerPollWindows[2];
  SSHashObj*           readerInstalls;  // (stream, task, seriousId) -> claiming heartbeat token
} SStreamHbInfo;

typedef struct SStreamInfo {
  SRWLatch            lock;
  int32_t             taskNum;
  int8_t              destroyed;
  
  SList*              readerList;        // SStreamReaderTask
  int64_t             triggerTaskId;
  SList*              triggerList;       // SStreamTriggerTask
  SList*              runnerList;        // SStreamRunnerTask

  SRWLatch            undeployLock;

  SArray*             undeployReaders;        // SArray<SStreamTask*>, owned by readerList
  SArray*             undeployTriggers;       // SArray<taskId+seriousId>
  SArray*             undeployRunners;        // SArray<taskId+seriousId>
} SStreamInfo;

typedef struct SStreamVgReaderTasks {
  SRWLatch lock;
  int8_t   inactive;
  int64_t  streamVer;
  SArray*  taskList;       // SArray<SStreamTask*>
} SStreamVgReaderTasks;

// Pending notify item allocated from the global paramPool (see notifyWorkerPool).
typedef struct SStreamNotifyPendingItem {
  SSTriggerCalcParam param;
  int64_t            groupId;
  char*              tableName;
  char*              triggerTableName;  // owned; NULL represents an empty name
  int32_t            nextUrl;  // successful URL prefix; retained across worker reschedules
  int32_t            sendFailures;
} SStreamNotifyPendingItem;

// Per-stream notify queue (lazy-created on first async notify).
typedef struct SStreamNotifyQueue {
  int64_t streamId;
  char*   streamName;
  char*   tableName;
  int8_t  precision;
  int32_t triggerType;
  int32_t addOptions;
  SArray* pUrls;
  bool     inGlobalList;   // true while linked into notifyWorkerPool.globalQueueList
  bool     consuming;      // true while a worker owns this queue (suppress re-schedule)
  bool     pendingDestroy; // stream dropped or pool shutting down; destroy once refCount reaches 0
  int32_t  refCount;       // active worker references; unregister defers destroy while > 0
  SObjList paramList;     // pending params (FIFO), backed by notifyWorkerPool.paramPool
  size_t   pendingBytes;  // sum of enqueued param payload estimates
  TD_DLIST_NODE(SStreamNotifyQueue) queueNode;
  TdThreadMutex lock;
} SStreamNotifyQueue;

// Background worker: all workers compete for the shared globalQueueList (FIFO).
typedef struct SStreamNotifyWorker {
  TdThreadMutex  lock;
  TdThreadCond   cond;
  TdThread       thread;
  volatile bool  running;
  volatile bool  pendingWork;
  bool           inited;
  int32_t        id;
} SStreamNotifyWorker;

typedef struct SStreamNotifyWorkerPool {
  SStreamNotifyWorker* workers;
  int32_t              numWorkers;
  SObjPool             paramPool;                // shared SStreamNotifyPendingItem storage for all stream queues
  SHashObj*            queueMap;                 // streamId => SStreamNotifyQueue* (active producers)
  TD_DLIST(SStreamNotifyQueue) globalQueueList;  // FIFO of queues waiting for workers
  TdThreadMutex        mapLock;                  // protects queueMap + globalQueueList
  TdThreadMutex        poolLock;                 // protects paramPool alloc/free across queues
  volatile bool        shuttingDown;             // set during pool destroy to unblock workers
  bool                 inited;
} SStreamNotifyWorkerPool;

int32_t streamAcquireTaskForReload(int64_t streamId, int64_t taskId, SStreamTask** ppTask, void** ppAddr);

typedef struct SStreamMgmtInfo {
  void*                  timer;
  void*                  dnode;
  int8_t                 snodeEnabled;
  SRWLatch               snodeLock;
  SNodeEpSet             snodeLeaders[2];
  SNodeEpSet             snodeReplica;
  SMsgCb                 msgCb;
  
//  SStorageAPI*           api;
  getMnodeEpset_f         getMnode;
  getDnodeId_f            getDnode;
  getSynEpset_f           getSynEpset;
  SStreamHbInfo           hb;

  bool                   hbReported;
  
  SRWLatch               vgLeadersLock;
  SArray*                vgLeaders;

  int8_t                 stmGrpIdx;
  SHashObj*              stmGrp[STREAM_MAX_GROUP_NUM];    // streamId => SStreamInfo
  SRWLatch               reloadReceiptLock[64];
  SHashObj*              reloadReceipts;  // In-process freeze decisions, including an unconfirmed disk write.
  SHashObj*              taskMap;                         // streamId + taskId => SStreamTask*
  SHashObj*              vgroupMap;                       // vgId => SStreamVgReaderTasks

  SArray*                snodeTasks;                      // SArray<SStreamTask*>

  SStreamNotifyWorkerPool notifyWorkerPool;  // async notification sender pool
  // Cleanup gating for stream timer callbacks.
  //   tmrStopped:  set to 1 by streamCleanup before tearing down shared state.
  //                streamTmrStart() checks this flag and refuses to (re-)arm
  //                any stream timer once cleanup has been signaled, so timer
  //                callbacks can no longer be scheduled.
  //   tmrInflight: bumped on entry of every stream timer callback (via the
  //                STREAM_TMR_CB_ENTER / STREAM_TMR_CB_LEAVE macros below)
  //                and decremented at exit; streamTmrWaitAllCallbacks()
  //                spins until it observes zero so that streamCleanup never
  //                frees state a callback is still dereferencing.  The
  //                increment MUST happen before the tmrStopped load
  //                (publish-before-check) to close the TOCTOU window with
  //                the cleaner; the macros below encode that order, do not
  //                hand-roll it at the call site.
  volatile int8_t        tmrStopped;
  volatile int32_t       tmrInflight;
} SStreamMgmtInfo;

extern SStreamMgmtInfo gStreamMgmt;

static inline SRWLatch* streamReloadReceiptLock(int64_t streamId) {
  return &gStreamMgmt.reloadReceiptLock[(uint64_t)streamId % tListLen(gStreamMgmt.reloadReceiptLock)];
}

int32_t streamTimerInit(void** ppTimer);
int32_t streamHbInit(SStreamHbInfo* pHb);
int32_t streamHbIssueReaderPoll(SStreamHbInfo* hb, int64_t now, SStreamHbMsg* msg);
void    streamHbResetReaderRole(SStreamHbInfo* hb, bool enabled);
void    streamHbRenewReaderRuntime(SStreamHbInfo* hb);
int32_t smDeployTasks(SStmStreamDeploy* pDeploy);
int32_t smUndeployTasks(SStreamUndeployActions* actions);
int32_t smHandleMgmtRsp(SStreamMgmtRsps* rsps);
int32_t smStartTasks(SStreamStartActions* actions);
void smUndeployAllTasks(void);
void streamTmrStart(TAOS_TMR_CALLBACK fp, int32_t mseconds, void* pParam, void* pHandle, tmr_h* pTmrId, const char* pMsg);
int32_t stmBuildHbStreamsStatusReq(SStreamHbMsg* pMsg);
int32_t stmAddFetchStreamGid(void);

int32_t stTriggerTaskEnvInit();
void    stTriggerTaskEnvCleanup();

int32_t stReaderTaskDeploy(SStreamReaderTask* pTask, const SStreamReaderDeployMsg* pMsg);
void    stReaderTaskDiscardInstall(SStreamReaderTask* pTask);
int32_t stReaderTaskUndeploy(SStreamReaderTask** ppTask, bool force);
int32_t stReaderTaskExecute(SStreamReaderTask* pTask, SStreamMsg* pMsg);

void smHandleRemovedTask(SStreamInfo* pStream, int64_t streamId, int32_t gid, EStreamTaskType type, SArray* pUndeployList, SList* pTaskList);
void smUndeployVgTasks(int32_t vgId, bool cleanup);
int32_t smDeployStreams(SStreamDeployActions* actions, int64_t readerDeployEpoch);
void stmDestroySStreamInfo(void* param);
int32_t streamBuildMultiStateNotifyContent(ESTriggerEventType eventType, const SArray* pStateCols,
                                           const SArray* pFromStates, const bool* pFromDefined, const SArray* pToStates,
                                           const bool* pToDefined, char** ppContent);
int32_t streamBuildIdleNotifyContent(ESTriggerEventType eventType, int64_t idleDurationMs, char** ppContent);
int32_t streamBuildEventNotifyContent(const SSDataBlock* pInputBlock, const SNodeList* pCondCols, int32_t rowIdx,
                                      const char* conditionPath, const SArray* parentTriggerIds, int64_t groupId,
                                      int64_t windowStart, char** ppContent);
int32_t streamBuildNotifyTriggerId(int64_t groupId, int64_t windowStart, const char* conditionPath, char* triggerId);
int32_t streamBuildBlockResultNotifyContent(const SStreamRunnerTask* pTask, const SSDataBlock* pBlock, char** ppContent,
                                            const SArray* pFields, const int32_t startRow, const int32_t endRow,
                                            uint64_t rowOffset, bool finished, bool* pHasNotifyRows);
// Copy a counted tbname group value; absent or ineligible names produce an empty string.
int32_t streamGetNotifyTriggerTableName(bool partByTbname, const SArray* pValues, char* pName, int32_t nameSize);
int32_t streamSendNotifyContent(SStreamTask* pTask, const char* streamName, const char* tableName,
                                const char* triggerTableName, int32_t triggerType, int64_t groupId, int8_t precision,
                                const SArray* pNotifyAddrUrls, int32_t addOptions, const SSTriggerCalcParam* pParams,
                                int32_t nParam);
int32_t streamSendNotifyContentWithResult(SStreamTask* pTask, const char* streamName, const char* tableName,
                                          const char* triggerTableName, int32_t triggerType, int64_t groupId,
                                          int8_t precision, const SArray* pNotifyAddrUrls, int32_t addOptions,
                                          const SSTriggerCalcParam* pParams, int32_t nParam, bool* pAttempted,
                                          bool* pAccepted);
int32_t streamSendNotifyContentInRound(SStreamTask* pTask, SStreamNotifyPersistRound** ppRound,
                                       const char* streamName, const char* tableName, const char* triggerTableName,
                                       int32_t triggerType, int64_t groupId, int8_t precision,
                                       const SArray* pNotifyAddrUrls, int32_t addOptions,
                                       const SSTriggerCalcParam* pParams, int32_t nParam, bool* pAttempted,
                                       bool* pAccepted);
uint64_t streamFinishNotifyRound(const SStreamTask* pTask, SStreamNotifyPersistRound** ppRound);
// Opens the fixed-target notification sink of a deployed task from the identity mnode assigned to
// its deploy record. A NULL or disabled target leaves the task without a sink and succeeds; a target
// that cannot be opened fails the deploy, because a stream that promises persistence must not run
// without it. Close with smCloseTaskNotifyPersist.
void    streamRecordNotifyRunnerOutput(void* pParam, uint64_t rows);
int32_t smOpenTaskNotifyPersist(SStreamTask* pTask, const SStreamNotifyPersistTarget* pTarget,
                                const char* streamName);
// Stops the sink before the task goes. dropCommitted discards still buffered rows; otherwise they
// are drained to the sink first. Safe to call twice and on a task that never opened a sink.
int32_t smCloseTaskNotifyPersist(SStreamTask* pTask, bool dropCommitted);
int32_t stTriggerTaskCloseNotifyPersist(SStreamTriggerTask* pTask, bool dropCommitted);

int32_t streamNotifyWorkerPoolInit(SStreamNotifyWorkerPool* pPool, int32_t numWorkers);
void    streamNotifyWorkerPoolDestroy(SStreamNotifyWorkerPool* pPool);
void    streamNotifyQueueUnregister(int64_t streamId);
bool    streamHasNotifyDestination(const SArray* pNotifyAddrUrls);

int32_t streamBuildNotifyEventJson(int32_t triggerType, int64_t groupId, const SSTriggerCalcParam* pParam,
                                   const char* tableName, const char* triggerTableName, int8_t precision,
                                   int32_t maxBytes, char** ppEventJson, int32_t* pEventBytes);

int32_t streamSendNestedResultNotifyInRound(SStreamTask* pTask, SStreamNotifyPersistRound** ppSharedRound,
                                            const char* pStreamName, const char* pTableName,
                                            const char* triggerTableName, int32_t triggerType, int64_t gid,
                                            const SArray* pNotifyAddrUrls, int32_t addOptions,
                                            const SSTriggerCalcParam* pParams, const char* const* pTriggerIds,
                                            int32_t nParam, bool* pAttempted, bool* pAccepted);
int32_t streamSendNestedResultNotifyContent(SStreamTask* pTask, const char* pStreamName, const char* pTableName,
                                            const char* triggerTableName, int32_t triggerType, int64_t gid,
                                            const SArray* pNotifyAddrUrls, int32_t addOptions,
                                            const SSTriggerCalcParam* pParams, const char* const* pTriggerIds,
                                            int32_t nParam, bool* pAttempted, bool* pAccepted);
const char* streamNotifyNameWithoutAccount(const char* streamName);

int32_t stBuildNestedTriggerId(int64_t gid, const SWindowLineage* pLineage, TSKEY leafStart, int32_t windowIndex,
                               char triggerId[STREAM_NESTED_TRIGGER_ID_LEN]);
int32_t stResolveNestedLeafWindowIndex(int32_t runtimeTriggerType, const SLeafInstanceId* pLeafIdentity,
                                       int32_t notifyType, const char* pExtraNotifyContent, int32_t* pWindowIndex);

// Collects one execution's notifications into the task's persist context as a single round, before any
// destination is contacted. A no-op when the task has no persist context, and never fatal to the
// execution that produced the notifications.
int32_t streamNotifyPersistCollectRound(SStreamTask* pTask, const char* tableName, const char* triggerTableName,
                                        int32_t triggerType, int64_t groupId, int8_t precision,
                                        const SSTriggerCalcParam* pParams, int32_t nParam,
                                        SStreamNotifyPersistStats* pStats);

int32_t stTriggerNoticeBatchCreate(SStreamTriggerNoticeBatch** ppBatch);
int32_t stTriggerNoticeBatchStageWindow(SStreamTriggerNoticeBatch* pBatch, const SStreamTriggerTask* pTask,
                                        const char* pTableName, const char* triggerTableName, int64_t gid,
                                        int32_t triggerType, const SStreamNestedPendingCalcEvent* pEvent);
bool    stTriggerNoticeBatchHasItems(const SStreamTriggerNoticeBatch* pBatch);
void    stTriggerNoticeBatchSend(SStreamTriggerNoticeBatch** ppBatch);
void    stTriggerNoticeBatchAbort(SStreamTriggerNoticeBatch** ppBatch);

int32_t streamBuildNestedTriggerWindowNotice(const SStreamTriggerTask* pTask, const char* pTableName,
                                             const char* triggerTableName, int64_t gid, int32_t triggerType,
                                             const SStreamNestedPendingCalcEvent* pEvent, char** ppPayload,
                                             int32_t* pPayloadLen);
int32_t streamSendNotifyPayloadOnce(const char* pUrl, const char* pPayload, int32_t payloadLen);
int32_t streamSendNotifyPayloadCached(const char* pUrl, const char* pPayload, int32_t payloadLen);
int32_t streamEnqueueNotifyPayload(const char* pUrl, const char* pPayload, int32_t payloadLen);
int32_t streamNoticeQueueInit(void);
void    streamNoticeQueueCleanup(void);

int32_t streamSaveReloadReceipt(const SStreamReloadProbe* probe);
int32_t streamReadReloadReceipt(int64_t streamId, SStreamReloadProbe* receipt);
int32_t stVerifyReloadRecovery(SStreamTriggerTask *task);
int32_t stVerifyReloadStart(const SStreamTriggerTask* task);

int32_t readStreamDataCache(SStreamCacheReadInfo* pInfo, bool* finished);
int32_t stCreateCalcDataCacheIterMap(SHashObj** ppMap);
int32_t stCleanupCalcDataCacheItersForRequest(SStreamTriggerTask* pTask, const SSTriggerCalcRequest* pReq);
int32_t stBindStreamCacheReadScopeForTask(const SStreamRuntimeFuncInfo* pRuntime, bool nested, int32_t expectedNodeId,
                                          SStreamCacheReadInfo* pReadInfo);
void streamTimerCleanUp();
void streamTmrWaitAllCallbacks(void);
void smRemoveTaskPostCheck(int64_t streamId, SStreamInfo* pStream, bool* isLastTask);
void streamTmrStop(tmr_h tmrId);
void smEnableVgDeploy(int32_t vgId);
void smUndeployStreamTriggerTasks(SStreamInfo* pStream, int64_t streamId);

// Stream timer callback entry/leave protocol.
// MUST be used by every callback installed via streamTmrStart so that
// streamCleanup can drain in-flight callbacks before freeing shared state.
// See SStreamMgmtInfo.tmrStopped / tmrInflight for the protocol overview.
//
// Ordering is publish-before-check (inflight++ then load tmrStopped) to
// close the TOCTOU window with streamTmrWaitAllCallbacks().  Do NOT hand
// roll this protocol at the call site; adding a new stream timer callback
// just means wrapping its body in the two macros below.
//
// Usage:
//   static void myCallback(void *param, void *tmrId) {
//     STREAM_TMR_CB_ENTER("my-cb");   // returns early if cleanup started
//     ... callback body, may self re-arm via streamTmrStart ...
//     STREAM_TMR_CB_LEAVE();           // MUST be the last statement
//   }
#define STREAM_TMR_CB_ENTER(_name)                                  \
  do {                                                              \
    atomic_add_fetch_32(&gStreamMgmt.tmrInflight, 1);               \
    if (atomic_load_8(&gStreamMgmt.tmrStopped)) {                   \
      atomic_sub_fetch_32(&gStreamMgmt.tmrInflight, 1);             \
      stTrace("%s skipped: timer stopped", (_name));                \
      return;                                                       \
    }                                                               \
  } while (0)

#define STREAM_TMR_CB_LEAVE() \
  (void)atomic_sub_fetch_32(&gStreamMgmt.tmrInflight, 1)

#if defined(BUILD_TEST)
/* Test seam for streamTriggerTaskTest: drives the runner-side task mgmt request builder. */
int32_t stRunnerTestBuildTaskMgmtReq(SStreamRunnerTask *pTask);
#endif

#ifdef __cplusplus
}
#endif
#endif

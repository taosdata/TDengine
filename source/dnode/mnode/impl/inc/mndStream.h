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

#ifndef _TD_MND_STREAM_H_
#define _TD_MND_STREAM_H_
#include "stream.h"
#include "mndInt.h"
#include "mndTrans.h"

#ifdef __cplusplus
extern "C" {
#endif

bool mstEventPassIsolation(int32_t num, int32_t event);
bool mstEventHandledChkSet(int32_t event);

typedef enum {
  STM_ERR_TASK_NOT_EXISTS = 1,
  STM_ERR_STREAM_STOPPED,
  STM_ERR_PROCESSING_ERR,
} EStmErrType;

typedef enum {
  MST_RUNNER_SNAPSHOT_CLAIM_KNOWN = 0,
  MST_RUNNER_SNAPSHOT_CLAIM_ACQUIRED,
  MST_RUNNER_SNAPSHOT_CLAIM_ALREADY_PENDING,
} EStmRunnerSnapshotClaim;

typedef enum {
  STM_EVENT_ACTIVE_BEGIN = 0,
  STM_EVENT_NORMAL_BEGIN,
  STM_EVENT_CREATE_STREAM,
  STM_EVENT_DROP_STREAM,
  STM_EVENT_STOP_STREAM,
  STM_EVENT_START_STREAM,
  STM_EVENT_CREATE_SNODE,
  STM_EVENT_DROP_SNODE,
  STM_EVENT_LOOP_SDB,
  STM_EVENT_LOOP_MAP,
  STM_EVENT_LOOP_SNODE,
  STM_EVENT_STM_TERR,
  STM_EVENT_MAX_VALUE
} SStmLastEvent;

static const char* gMndStreamEvent[] = {"ACTIVE_BEGIN", "NORMAL_BEGIN", "CREATE_STREAM", "DROP_STREAM", "STOP_STREAM", "START_STREAM",
    "CREATE_SNODE", "DROP_SNODE", "LOOP_SDB", "LOOP_MAP", "LOOP_SNODE", "STREAM_TERR", "MAX_VALUE"};

#define MND_STM_STATE_WATCH   1
#define MND_STM_STATE_NORMAL  2

static const char* gMndStreamState[] = {"X", "W", "N"};

#define MND_STREAM_RUNNER_DEPLOY_NUM       64
#define MND_STREAM_RUNNER_REPLICA_UNKNOWN  0
#define MND_STREAM_ISOLATION_PERIOD_NUM    10
#define MND_STREAM_REPORT_PERIOD           (STREAM_HB_INTERVAL_MS * STREAM_MAX_GROUP_NUM)
#define MST_SHORT_ISOLATION_DURATION       (MND_STREAM_REPORT_PERIOD * MND_STREAM_ISOLATION_PERIOD_NUM / 3)
#define MST_ISOLATION_DURATION             (MND_STREAM_REPORT_PERIOD * MND_STREAM_ISOLATION_PERIOD_NUM)
#define MND_STREAM_HEALTH_CHECK_PERIOD_SEC (MND_STREAM_REPORT_PERIOD / 1000)
#define MST_MAX_RETRY_DURATION (MST_ISOLATION_DURATION * 20)
#define MST_ORIGINAL_READER_LIST_SIZE 32

#define MST_PASS_ISOLATION(_ts, _n) (((_ts) + (_n) * MST_ISOLATION_DURATION) <= mStreamMgmt.hCtx.currentTs)
#define MST_PASS_SHORT_ISOLATION(_ts, _n) (((_ts) + (_n) * MST_SHORT_ISOLATION_DURATION) <= mStreamMgmt.hCtx.currentTs)

#define MST_STM_STATIC_PASS_SHORT_ISOLATION(_s) (MST_PASS_SHORT_ISOLATION((_s)->updateTime, 1))

#define MST_STM_STATIC_PASS_ISOLATION(_s) (MST_PASS_ISOLATION((_s)->updateTime, 1))
#define MST_STM_PROC_PASS_ISOLATION(_d) (MST_PASS_ISOLATION((_d)->lastActionTs, 1))
#define MST_STM_PASS_ISOLATION(_s, _d) (MST_STM_STATIC_PASS_ISOLATION(_s) && MST_STM_PROC_PASS_ISOLATION(_d))

#define MST_EVENT_HANDLED_CHECK_SET(_ev) (0 == atomic_val_compare_exchange_8((int8_t*)&mStreamMgmt.lastTs[(_ev)].handled, 0, 1))
#define MST_NORMAL_STATUS_NEED_HANDLE() (mstEventPassIsolation(1, STM_EVENT_NORMAL_BEGIN) && mstEventHandledChkSet(STM_EVENT_NORMAL_BEGIN))
/* Drop/Stop: 5 periods (~50s) isolation */
#define MST_USER_OP_NEED_HANDLE(_op) (mstEventPassIsolation(5, (_op)) && mstEventHandledChkSet(_op))
/* Create/Start: 1 period (~10s) isolation, no need to wait 50s */
#define MST_CREATE_START_OP_NEED_HANDLE(_op) (mstEventPassIsolation(1, (_op)) && mstEventHandledChkSet(_op))
#define MST_CREATE_START_STM_NEED_HANDLE() \
  (MST_CREATE_START_OP_NEED_HANDLE(STM_EVENT_CREATE_STREAM) || MST_CREATE_START_OP_NEED_HANDLE(STM_EVENT_START_STREAM))
#define MST_DROP_STOP_STM_NEED_HANDLE() (MST_USER_OP_NEED_HANDLE(STM_EVENT_DROP_STREAM) || MST_USER_OP_NEED_HANDLE(STM_EVENT_STOP_STREAM))
#define MST_OP_TIMEOUT_NEED_HANDLE(_op) (mstEventPassIsolation(100, (_op)) && mstEventHandledChkSet(_op))
#define MST_STREAM_ERROR_NEED_HANDLE() (mstEventPassIsolation(1, STM_EVENT_STM_TERR) && mstEventHandledChkSet(STM_EVENT_STM_TERR))
#define MST_READY_FOR_SDB_LOOP() (MST_NORMAL_STATUS_NEED_HANDLE() || MST_CREATE_START_STM_NEED_HANDLE() || MST_DROP_STOP_STM_NEED_HANDLE() || MST_OP_TIMEOUT_NEED_HANDLE(STM_EVENT_LOOP_SDB))
#define MST_READY_FOR_MAP_LOOP() (MST_STREAM_ERROR_NEED_HANDLE() || MST_DROP_STOP_STM_NEED_HANDLE() || MST_OP_TIMEOUT_NEED_HANDLE(STM_EVENT_LOOP_MAP))
#define MST_READY_FOR_SNODE_LOOP() (MST_USER_OP_NEED_HANDLE(STM_EVENT_DROP_SNODE) || MST_OP_TIMEOUT_NEED_HANDLE(STM_EVENT_LOOP_SNODE))

#define STREAM_RUNNER_MAX_DEPLOYS 
#define STREAM_RUNNER_MAX_REPLICA 

#define STREAM_ACT_DEPLOY     (1 << 0)
#define STREAM_ACT_UNDEPLOY   (1 << 1)
#define STREAM_ACT_START      (1 << 2)
#define STREAM_ACT_UPDATE_TRIGGER (1 << 3)
#define STREAM_ACT_RECALC     (1 << 4)
#define STREAM_ACT_DEPLOY_IF_MISSING (1 << 5)

#define MND_STREAM_RESERVE_SIZE      64
#define MND_STREAM_VER_NUMBER        8
#define MND_STREAM_TRIGGER_NAME_SIZE 20
#define MND_STREAM_DEFAULT_NUM       100
#define MND_STREAM_DEFAULT_TASK_NUM  200

#define MND_SET_RUNNER_TASKIDX(_level, _idx) (((_level) << 16) & (_idx))

#define MND_STREAM_CREATE_NAME       "stream-create"
#define MND_STREAM_START_NAME        "stream-start"
#define MND_STREAM_DROP_NAME         "stream-drop"
#define MND_STREAM_STOP_NAME         "stream-stop"
#define MND_STREAM_RECALC_NAME        "stream-recalc"
#define MND_STREAM_RECALC_MESSAGE_LEN 256

typedef enum EStreamRawUpdateKind {
  MND_STREAM_RAW_UPDATE_FULL = 0,
  MND_STREAM_RAW_UPDATE_RECALC_PATCH = 1,
  MND_STREAM_RAW_UPDATE_PLAN = 2,
  MND_STREAM_RAW_HANDOFF_LIFECYCLE = 3,
  MND_STREAM_RAW_HANDOFF_ROLLBACK = 4,
  MND_STREAM_RAW_UPDATE_SNODE = 5,
  // Old stream rows have no trailing update kind and carry the sNode owner.
  MND_STREAM_RAW_LEGACY_FULL = 6,
  MND_STREAM_RAW_UPDATE_LIFECYCLE = 7,
} EStreamRawUpdateKind;

typedef struct SStreamSnodeReassign {
  char    name[TSDB_STREAM_FNAME_LEN];
  int64_t streamId;
} SStreamSnodeReassign;

#define GOT_SNODE(_snodeId) ((_snodeId) != 0)
#define STREAM_IS_RUNNING(_ss) ((_ss)->triggerTask && STREAM_STATUS_RUNNING == (_ss)->triggerTask->status)
#define STREAM_IS_VIRTUAL_TABLE(_type, _flags) (TSDB_VIRTUAL_CHILD_TABLE == (_type) || TSDB_VIRTUAL_NORMAL_TABLE == (_type) || (TSDB_SUPER_TABLE == (_type) && BIT_FLAG_TEST_MASK((_flags), CREATE_STREAM_FLAG_TRIGGER_VIRTUAL_STB)))
#define MST_IS_RUNNER_GETTING_READY(_t) (STREAM_STATUS_INIT == (_t)->status && STREAM_RUNNER_TASK == (_t)->type)

#define MST_COPY_STR(_p) ((_p) ? (taosStrdup(_p)) : NULL)

#define MST_LIST_SIZE(_l) ((_l) ? TD_DLIST_NELES(_l) : 0)

// clang-format off
#define mstFatal(...) do { if (stDebugFlag & DEBUG_FATAL) { taosPrintLog("MST FATAL ", DEBUG_FATAL, 255,         __VA_ARGS__); }} while(0)
#define mstError(...) do { if (stDebugFlag & DEBUG_ERROR) { taosPrintLog("MST ERROR ", DEBUG_ERROR, 255,         __VA_ARGS__); }} while(0)
#define mstWarn(...)  do { if (stDebugFlag & DEBUG_WARN)  { taosPrintLog("MST WARN  ", DEBUG_WARN,  255,         __VA_ARGS__); }} while(0)
#define mstInfo(...)  do { if (stDebugFlag & DEBUG_INFO)  { taosPrintLog("MST INFO  ", DEBUG_INFO,  255,         __VA_ARGS__); }} while(0)
#define mstDebug(...) do { if (stDebugFlag & DEBUG_DEBUG) { taosPrintLog("MST DEBUG ", DEBUG_DEBUG, stDebugFlag, __VA_ARGS__); }} while(0)
#define mstDebugL(...) do { if (stDebugFlag & DEBUG_DEBUG) { taosPrintLongString("MST DEBUG ", DEBUG_DEBUG, stDebugFlag, __VA_ARGS__); }} while(0)
#define mstTrace(...) do { if (stDebugFlag & DEBUG_TRACE) { taosPrintLog("MST TRACE ", DEBUG_TRACE, stDebugFlag, __VA_ARGS__); }} while(0)
// clang-format on

#define msttFatal(param, ...)                                                                               \
  mstFatal("%s NODE:%d %" PRIx64 " %s TASK:%" PRIx64 " SID:%" PRId64 " " param, gMndStreamState[mStreamMgmt.state],\
          ((SStreamTask *)pTask)->nodeId, ((SStreamTask *)pTask)->streamId, mndStreamTaskTypeStr(((SStreamTask *)pTask)->type),   \
           ((SStreamTask *)pTask)->taskId, ((SStreamTask *)pTask)->seriousId, __VA_ARGS__)
#define msttError(param, ...)                                                                               \
  mstError("%s NODE:%d %" PRIx64 " %s TASK:%" PRIx64 " SID:%" PRId64 " " param, gMndStreamState[mStreamMgmt.state],\
          ((SStreamTask *)pTask)->nodeId, ((SStreamTask *)pTask)->streamId, mndStreamTaskTypeStr(((SStreamTask *)pTask)->type),   \
           ((SStreamTask *)pTask)->taskId, ((SStreamTask *)pTask)->seriousId, __VA_ARGS__)
#define msttWarn(param, ...)                                                                              \
  mstWarn("%s NODE:%d %" PRIx64 " %s TASK:%" PRIx64 " SID:%" PRId64 " " param, gMndStreamState[mStreamMgmt.state],\
          ((SStreamTask *)pTask)->nodeId, ((SStreamTask *)pTask)->streamId, mndStreamTaskTypeStr(((SStreamTask *)pTask)->type),   \
           ((SStreamTask *)pTask)->taskId, ((SStreamTask *)pTask)->seriousId, __VA_ARGS__)
#define msttInfo(param, ...)                                                                              \
  mstInfo("%s NODE:%d %" PRIx64 " %s TASK:%" PRIx64 " SID:%" PRId64 " " param, gMndStreamState[mStreamMgmt.state],\
          ((SStreamTask *)pTask)->nodeId, ((SStreamTask *)pTask)->streamId, mndStreamTaskTypeStr(((SStreamTask *)pTask)->type),   \
           ((SStreamTask *)pTask)->taskId, ((SStreamTask *)pTask)->seriousId, __VA_ARGS__)
#define msttDebug(param, ...)                                                                               \
  mstDebug("%s NODE:%d %" PRIx64 " %s TASK:%" PRIx64 " SID:%" PRId64 " " param, gMndStreamState[mStreamMgmt.state],\
          ((SStreamTask *)pTask)->nodeId, ((SStreamTask *)pTask)->streamId, mndStreamTaskTypeStr(((SStreamTask *)pTask)->type),   \
           ((SStreamTask *)pTask)->taskId, ((SStreamTask *)pTask)->seriousId, __VA_ARGS__)
#define msttDebugL(param, ...)                                                                               \
  mstDebugL("%s NODE:%d %" PRIx64 " %s TASK:%" PRIx64 " SID:%" PRId64 " " param, gMndStreamState[mStreamMgmt.state],\
          ((SStreamTask *)pTask)->nodeId, ((SStreamTask *)pTask)->streamId, mndStreamTaskTypeStr(((SStreamTask *)pTask)->type),   \
           ((SStreamTask *)pTask)->taskId, ((SStreamTask *)pTask)->seriousId, __VA_ARGS__)
#define msttTrace(param, ...)                                                                               \
  mstTrace("%s NODE:%d %" PRIx64 " %s TASK:%" PRIx64 " SID:%" PRId64 " " param, gMndStreamState[mStreamMgmt.state],\
          ((SStreamTask *)pTask)->nodeId, ((SStreamTask *)pTask)->streamId, mndStreamTaskTypeStr(((SStreamTask *)pTask)->type),   \
           ((SStreamTask *)pTask)->taskId, ((SStreamTask *)pTask)->seriousId, __VA_ARGS__)

#define mstsFatal(param, ...) mstFatal("%s %" PRIx64 " " param, gMndStreamState[mStreamMgmt.state], streamId, __VA_ARGS__)
#define mstsError(param, ...) mstError("%s %" PRIx64 " " param, gMndStreamState[mStreamMgmt.state], streamId, __VA_ARGS__)
#define mstsWarn(param, ...)  mstWarn("%s %" PRIx64 " " param, gMndStreamState[mStreamMgmt.state], streamId, __VA_ARGS__)
#define mstsInfo(param, ...)  mstInfo("%s %" PRIx64 " " param, gMndStreamState[mStreamMgmt.state], streamId, __VA_ARGS__)
#define mstsDebug(param, ...) mstDebug("%s %" PRIx64 " " param, gMndStreamState[mStreamMgmt.state], streamId, __VA_ARGS__)
#define mstsDebugL(param, ...) mstDebugL("%s %" PRIx64 " " param, gMndStreamState[mStreamMgmt.state], streamId, __VA_ARGS__)
#define mstsTrace(param, ...) mstTrace("%s %" PRIx64 " " param, gMndStreamState[mStreamMgmt.state], streamId, __VA_ARGS__)


typedef struct SStmStreamAction {
  int64_t              streamId;
  char                 streamName[TSDB_STREAM_FNAME_LEN];
  int64_t              retryVersion;
  int64_t              deferredTaskId;  // Unpublished trigger identifying a deferred build.
  int8_t               retryStopped;
  bool                 firstDeploy;
  bool                 userAction;
  bool                 runnerSnapshotRedeployOwner;  // runtime-only ownership of the claimed latch
  void*                actionParam;
} SStmStreamAction;


typedef struct SStmTaskId {
  int64_t taskId;      // KEEP IT FIRST
  int32_t deployId;    // only for runner task
  int64_t seriousId;
  int32_t nodeId;
  int32_t taskIdx;
  int64_t uid;
} SStmTaskId;


typedef struct SStmTaskStatus {
  SStmTaskId      id;
  void*           pStream;
  EStreamTaskType type;
  int64_t         flags;
  EStreamStatus   status;
  SRWLatch        detailStatusLock;
  void*           detailStatus;     // SSTriggerRuntimeStatus*, only for trigger task now
  bool                       metricsValid;
  SStreamTaskMetricsSnapshot metrics;
  int32_t         errCode;
  char*           extraErrMsg;
  int64_t         runningStartTs;
  int64_t         lastUpTs;
  int64_t                    readerRepairRetryTs;  // INT64_MAX from timeout claim until heartbeat dispatch.
  // External original table reader whose cleanup already executed. Its registry id and task address are
  // kept so a heartbeat retry of the same cleanup request can replay the result instead of failing,
  // and a new CREATE can reuse the slot without moving registered peers.
  int8_t          extReaderCleaned;
#ifdef TD_ENTERPRISE
  int64_t
      remoteSchemaConfirmation;   // Runtime that confirmed this Reader, or MST_READER_INSTALL_FAILED after uninstall.
  int64_t lostSchemaReqId;            // Repeat a terminal loss without keeping the batch or reapplying its request.
  int64_t legacySchemaResultId;   // Last remote result issued to a trigger without explicit ACKs.
  int64_t ackedSchemaReqId;  // Trigger instance that consumed this management request.
#endif
} SStmTaskStatus;


typedef struct SStmTaskAction {
  // KEEP IT TOGETHER
  int64_t    streamId; 
  SStmTaskId id;
  // KEEP IT TOGETHER

  int64_t generation;  // Trigger task ID of the published task set.

  // for snode runner redeploy
  int32_t         deployNum;
  int32_t         deployId[MND_STREAM_RUNNER_DEPLOY_NUM];
  //SStmTaskStatus* triggerStatus;
  
  EStreamTaskType type;
  bool            multiRunner;
  
  int64_t         flag;
} SStmTaskAction;

typedef union {
  SStmStreamAction stream;
  SStmTaskAction   task;
} SStmQAction;

typedef struct SStmQNode {
  int32_t              type;
  bool                 streamAct;
  SStmQAction          action;
  void*                next;
} SStmQNode;

typedef struct SStmActionQ {
  int8_t        draining;
  bool          stopQueue;
  SRWLatch      lock;
  SStmQNode*    head;
  SStmQNode*    tail;
  uint64_t      qRemainNum;
  SHashObj*     queuedCreates;  // Stream IDs with a first deployment in this runtime queue.
} SStmActionQ;

typedef struct SStmTaskSrcAddr {
  bool    isFromCache;
  bool    isExt;    /* P4-E2: true when the source is an EXT (federated) reader */
  int64_t taskId;
  int32_t vgId;
  int32_t groupId;
  SEpSet  epset;
} SStmTaskSrcAddr;

typedef struct SStmStat {
  int32_t lastError;
  
} SStmStat;

// Hidden terminal records are retention tombstones. Recalc IDs are
// UUID-derived and never reused.
typedef struct SStmRecalcRecord {
  SStreamRecalcSnapshot snapshot;
  SStreamRecalcSnapshot terminalCandidate;
  int64_t               requestTimeMs;  // > 0 marks mnode coordinator ownership; task metrics leave it 0
  int64_t               terminalObservedAtMs;
  int64_t               triggerTaskId;
  int64_t               triggerSeriousId;
  int32_t               retryOrdinal;
  int32_t               errorCode;
  char                  errorText[MND_STREAM_RECALC_MESSAGE_LEN];
  bool                  notifyHistory;
  bool                  typedStatusKnown;
  bool                  hidden;
  bool                  visible;
  bool                  dispatchConfirmed;
  bool                  terminalPersisting;
  bool                  terminalCandidateValid;
} SStmRecalcRecord;

typedef struct {
  int32_t             refs;
  SCMCreateStreamReq* create;
  char*               name;
} SStmDeployInput;

typedef struct SStmStatus {
  // static part
  char*               streamName;
  SCMCreateStreamReq* pCreate;

  SStmDeployInput*  deployInput;
  SHashObj*         registrations;  // Keys owned in taskMap and per-node status/deploy maps.
  int64_t           buildVersion;
  int64_t           deferredTaskId;
  bool              retryQueued;
  int32_t           trigReaderNum;
  int32_t           calcReaderNum;
  int32_t           runnerNum;        // task num for one deploy
  int32_t           runnerDeploys;
  int32_t           runnerReplica;                  // 0 only while Replica is unknown after WATCH
  int8_t            runnerSnapshotRedeployPending;  // atomic one-shot latch

  int8_t            stopped;         // 1:runtime error stopped, 2:user stopped, 3:user dropped, 4:grant expired

  int64_t           deployTimes;
  int64_t           lastActionTs;
  int32_t           fatalError;
  int32_t           lastReaderError;
  char*             extraErrMsg;
  // Remote-side detail of the last external-reader schema failure.  The stop
  // path publishes it as extraErrMsg so information_schema shows the external
  // source's own diagnostics next to the TDengine error code.
  char              schemaErrMsg[TSDB_EXT_ERR_MSG_LEN];
  int64_t           fatalRetryDuration;
  int64_t           fatalRetryTs;
  int64_t           fatalRetryTimes;

  SRWLatch          resetLock;
  SArray*           trigReaders;        // SArray<SStmTaskStatus>
  SArray*           trigOReaders;       // SArray<SStmTaskStatus>*, virtable table only
  SList*            calcReaders;        // SList<SStmTaskStatus>
  struct SNodeList* calcSubqueryEndpoints;  // Ordered Runner endpoints owned by this deployment generation.
  SStmTaskStatus*   triggerTask;
  SArray*           runners[MND_STREAM_RUNNER_DEPLOY_NUM];  // SArray<SStmTaskStatus>

  int8_t            triggerNeedUpdate;

  SRWLatch          userRecalcLock;
  uint64_t          recalcRestoreVersion;  // Record membership and persistence state under userRecalcLock.
  SArray*           recalcRecords;  // SArray<SStmRecalcRecord>
  SList             recalcPersistOps;
  bool              recalcPersistOpsInitialized;
  bool              recalcTransActive;

  int64_t           lastTrigMgmtReqId;
#ifdef TD_ENTERPRISE
  struct SStmSchemaBatch* pendingSchema;
  SHashObj*               retiredExtReaders;  // taskId -> detached slot in trigOReaders.
#endif

  SStmStat          stat;
} SStmStatus;

typedef struct SStreamMetricView {
  bool    realtimeLagValid;
  int64_t realtimeLagMs;
  bool    inputRateValid;
  double  inputRowsPerSec1m;
  bool    outputRateValid;
  double  outputRowsPerSec1m;
  bool    resultLatencyValid;
  double  resultLatencyAvg1mMs;
  bool    historyProgressValid;
  int32_t historyProgressPct;
} SStreamMetricView;

#define MST_IS_USER_STOPPED(_s) (2 == (_s) || 3 == (_s))
#define MST_IS_ERROR_STOPPED(_s) (1 == (_s))
#define MST_IS_GRANT_STOPPED(_s) (4 == (_s))

typedef struct SStmTaskStatusExt{
  int64_t         streamId;
  SStmTaskStatus* status;
} SStmTaskStatusExt;

typedef struct SStmSnodeStreamStatus {
  SStmTaskStatus*  trigger;       
  SArray*          runners[MND_STREAM_RUNNER_DEPLOY_NUM];       // SArray<SStmTaskStatus*>
} SStmSnodeStreamStatus;

typedef struct SStmSnodeStatus {
#ifdef TD_ENTERPRISE
  SRWLatch             readerRuntimeLock;
  SStreamReaderRuntime readerRuntime;
  int64_t              legacyReaderEpoch;
  int64_t              lastReaderRuntimeTs;
#endif
  int32_t  runnerThreadNum; // runner thread num in snode
  int64_t  lastUpTs;
  SHashObj* streamTasks;   // streamId => SStmSnodeStreamStatus
} SStmSnodeStatus;

typedef struct SStmVgStreamStatus {
  SArray*  trigReaders;       // SArray<SStmTaskStatus*>
  SArray*  calcReaders;       // SArray<SStmTaskStatus*>
} SStmVgStreamStatus;

typedef struct SStmVgroupStatus {
  int64_t   lastUpTs;
  SHashObj* streamTasks;   // streamId => SStmVgStreamStatus
} SStmVgroupStatus;

typedef struct SStmTaskToDeployExt {
  volatile bool   deployed;
  bool            payloadDisowned;  // true after ownership transfers to the live queue
  bool            ownsExtSpec;
#ifdef TD_ENTERPRISE
  struct SStmExtSchema* remoteSchema;  // Pins the immutable retry spec while queued.
#endif
  int32_t         deployId;     // only for runner task
  SStmTaskDeploy  deploy;
} SStmTaskToDeployExt;

typedef struct SStmVgTasksToDeploy {
  SRWLatch lock;
  int64_t  streamVer;
  int32_t  deployed;
  SArray*  taskList;       // SArray<SStmTaskToDeployExt>
} SStmVgTasksToDeploy;

typedef struct SStmSnodeTasksDeploy {
  SRWLatch lock;
  int32_t  triggerDeployed;
  int32_t  runnerDeployed;
  int32_t  calcReaderDeployed;  // EXT-source calc reader tasks deployed count
  SArray*  triggerList;         // SArray<SStmTaskToDeployExt>
  SArray*  runnerList;          // SArray<SStmTaskToDeployExt>
  SArray*  calcReaderList;      // SArray<SStmTaskToDeployExt>: EXT calc scan tasks on snode
} SStmSnodeTasksDeploy;

typedef struct SStmStreamUndeploy{
  SArray*     taskList;      // SArray<SStreamTask*>
  int8_t      doCheckpoint;
  int8_t      doCleanup;
} SStmStreamUndeploy;

typedef struct SStmStreamStart {
  SStmTaskId      triggerId;
} SStmStreamStart;

typedef struct SStmStreamRecalc {
  SArray*     recalcList;     // SArray<SStreamRecalcReq>
} SStmStreamRecalc;


typedef struct SStmAction {
  int32_t            actions;
  SStmStreamStart    start;
  SStmStreamDeploy   deploy;
  SStmStreamUndeploy undeploy;
  SStmStreamRecalc   recalc;
} SStmAction;

typedef struct SStmGrpCtx {
  SMnode*           pMnode;
  int64_t           currTs; 
  SStreamHbMsg*     pReq;
  SMStreamHbRspMsg* pRsp;

  int32_t           tidx;
  bool              runtimeExpired;  // A reader request resumed in another leadership epoch.
  SArray**          ppRecalcRestoreLogs;  // Owned by the heartbeat handler.

  // status update
  int32_t          taskNum;

  struct SStmDeployDraft* draft;
  int64_t                 actionsBeforeDeferred;
#ifdef TD_ENTERPRISE
  bool deferReaderDeploy;
  bool unindexedReaderPoll;  // A target queue published after the pre-scan must wait for its next poll.
  int64_t                 readerConfirmation;  // Runtime authenticated by this heartbeat.
  struct SStmExtSchema*   extSchema;
  SArray*                 schemaReplies;  // Batches lending reply data until heartbeat encoding finishes.
  SHashObj*               reportedSchemaReaders;  // Exact Reader instances and health in this snode heartbeat.
#endif

  // reserved for trigger task deploy
  int64_t          triggerTaskId;
  int32_t          triggerNodeId;
  
  SHashObj*        deployStm;
  SHashObj*        actionStm;
  SArray*          deferredNotifyTargets;  // Released only after heartbeat response encoding.
} SStmGrpCtx;

typedef struct SStmThreadCtx {
  SHashObj*        deployStm[STREAM_MAX_GROUP_NUM];    // streamId => SStmStreamDeploy
  SHashObj*        actionStm[STREAM_MAX_GROUP_NUM];    // streamId => SStmAction
} SStmThreadCtx;

typedef struct SStmHealthCheckCtx {
  int32_t   slotIdx;
  int64_t   currentTs;
} SStmHealthCheckCtx;

typedef struct SStmRuntimeStat {
  int64_t  activeTimes;
  int64_t  inactiveTimes;
  
} SStmRuntimeStat;

typedef struct SStmWatchCtx {
  int8_t   ending;
  int8_t   taskRemains;
  int32_t  processing;
  SHashObj* deferredStreams;  // Stream IDs deferred to normal deployment; guarded by actionQLock.
} SStmWatchCtx;

typedef struct SStmCheckStatusCtx {
  int32_t code;
  int32_t handledNum;
  int32_t checkedNum;
} SStmCheckStatusCtx;

typedef struct SStmLastTs {
  int64_t ts;
  bool    handled;
} SStmLastTs;

typedef enum EStreamLifecycleAction {
  MND_STREAM_LIFECYCLE_START = 1,
  MND_STREAM_LIFECYCLE_STOP = 2,
  MND_STREAM_LIFECYCLE_DROP = 3,
  MND_STREAM_LIFECYCLE_CREATE = 4,
} EStreamLifecycleAction;

// Streams whose task deployment must outlive the drop decision: their runtime teardown runs only
// after the transaction commits, so a rollback leaves a stream that is still running.
typedef struct SStreamDropBatchEntry {
  int64_t streamId;
  char    streamName[TSDB_STREAM_FNAME_LEN];
} SStreamDropBatchEntry;

typedef struct SStreamDropBatchTransParam {
  int32_t              numOfStreams;
  SStreamDropBatchEntry entries[];  // heap; owned by the transaction
} SStreamDropBatchTransParam;

typedef struct SStreamLifecycleTransParam {
  int64_t streamId;
  int8_t  action;
  int8_t  expectedUserStopped;
  char    streamName[TSDB_STREAM_FNAME_LEN];
} SStreamLifecycleTransParam;

#define MND_STREAM_SET_LAST_TS(_op, _ts) do {        \
  mStreamMgmt.lastTs[(_op)].ts = (_ts);         \
  mStreamMgmt.lastTs[(_op)].handled = false;    \
  mstDebug("update event %s lastTs to %" PRId64, gMndStreamEvent[(_op)], (_ts));   \
} while (0)

#define MND_STREAM_GET_LAST_TS(_op) mStreamMgmt.lastTs[(_op)].ts
#define MND_STREAM_CLR_LAST_TS(_op) mStreamMgmt.lastTs[(_op)].handled = true


typedef struct SStmRuntime {
  int8_t           active;
  int8_t           grantExpired;
  int8_t           recalcPullupPending;
  int8_t           recalcPullupCursorValid;
  int64_t          recalcPullupCursor;
  int32_t          recalcPullupRoundRemaining;
  SRWLatch         heartbeatLock;  // Health checks drain heartbeats here before taking runtimeLock.
  SRWLatch         runtimeLock;

  SStmLastTs       lastTs[STM_EVENT_MAX_VALUE];
  int8_t           state;
  int64_t          lastTaskId;
  int64_t          deployingStreamId;  // Only one action drainer owns a full build per runtime.

  SRWLatch         actionQLock;
  SStmActionQ*     actionQ;
  
  int32_t           threadNum;
  SStmThreadCtx*    tCtx;

  // ST
  SHashObj*        reloadHolds;  // streamId => frozen task generation during online reload
  SHashObj*        streamMap;  // streamId => SStmStatus
  SHashObj*        taskMap;    // streamId + taskId => SStmTaskStatus*
  SHashObj*        vgroupMap;  // vgId => SStmVgroupStatus (only reader tasks)
  SHashObj*        snodeMap;   // snodeId => SStmSnodeStatus (only trigger and runner tasks)
  SHashObj*        dnodeMap;   // dnodeId => lastUpTs

  // TD
  int32_t          toDeployVgTaskNum;
  SHashObj*        toDeployVgMap;        // vgId => SStmVgTasksToDeploy (only reader tasks)
  int32_t          toDeploySnodeTaskNum;
  SHashObj*        toDeploySnodeMap;     // snodeId => SStmSnodeTasksDeploy (only trigger and runner tasks)

  // UP
  int32_t          toUpdateScanNum;
  // (streamId, packed(groupId, subplanId)) => SArray<SStmTaskSrcAddr>*, NULL means no surviving address.
  SHashObj*        toUpdateScanMap;

  // HEALTH
  SStmHealthCheckCtx hCtx;

  SStmWatchCtx       watch;
  SStmRuntimeStat    stat;
} SStmRuntime;

extern SStmRuntime         mStreamMgmt;
void                       mstReleaseDeployInput(SStmDeployInput* input);

int32_t mndInitStream(SMnode *pMnode);
void    mndCleanupStream(SMnode *pMnode);
int32_t mndAcquireStream(SMnode *pMnode, char *streamName, SStreamObj **pStream);
int32_t mndAcquireStreamById(SMnode *pMnode, int64_t streamId, SStreamObj **pStream);
void    mndReleaseStream(SMnode *pMnode, SStreamObj *pStream);
int32_t mndDropStreamByDb(SMnode *pMnode, STrans *pTrans, SDbObj *pDb);

int32_t  mstGetStreamsNumInDb(SMnode *pMnode, char *dbName, int32_t *pNumOfStreams);
int32_t  setTransAction(STrans *pTrans, void *pCont, int32_t contLen, int32_t msgType, const SEpSet *pEpset,
                        int32_t retryCode, int32_t acceptCode);
int32_t  doCreateTrans(SMnode *pMnode, SStreamObj *pStream, SRpcMsg *pReq, ETrnConflct conflict, const char *name,
                       const char *pMsg, STrans **pTrans1);
int32_t  mndPersistTransLog(SStreamObj *pStream, STrans *pTrans, int32_t status);
SSdbRaw *mndStreamActionEncode(SStreamObj *pStream);
SSdbRaw *mndStreamEncodeTxnMarker(const SStreamObj *snapshot);
int32_t mndStreamTransAppendTxnMarker(const SStreamObj *snapshot, STrans *trans);
int32_t  mndValidateStreamTimeConfig(const SCMCreateStreamReq* pCreate);

int32_t mndGetStreamObj(SMnode *pMnode, int64_t streamId, SStreamObj **pStream);
int32_t mndCheckForSnode(SMnode *pMnode, SDbObj *pSrcDb);

int32_t mndProcessStreamHb(SRpcMsg *pReq);
int32_t mndStreamSetDropAction(SMnode *pMnode, STrans *pTrans, SStreamObj *pStream);
int32_t mndStreamSetDropActionFromList(SMnode *pMnode, STrans *pTrans, SArray *pList);
int32_t mndStreamSetStopStreamTasksActions(SMnode* pMnode, STrans *pTrans, uint64_t dbUid);

int32_t msmInitRuntimeInfo(SMnode *pMnode);
int32_t mndStreamTransAppend(SStreamObj *pStream, STrans *pTrans, int32_t status);
int32_t mndStreamTransAppendSnodeUpdate(SStreamObj *pStream, int32_t snodeId, STrans *pTrans);
int32_t mndProcessStreamHandoff(SRpcMsg* rpc);
void mndFormatReloadAction(const STrans *trans, char *buf, size_t capacity);
void mndCancelReloadBatchChild(SMnode *mnode, STrans *parent);
int32_t mndVerifyReloadProbe(SRpcMsg* rpc);
int32_t mndGetReloadStepFailure(STrans* trans, bool* rollbackPending);
int32_t mndBuildReloadStepFailure(int32_t error, bool rollbackPending, bool safeStopped, SRpcMsg* rsp);
bool mndCanStopReloadRecovery(const STrans* trans);
int32_t mndCheckReloadRecoveryStop(SMnode* mnode, const STrans* trans);
int32_t mndApplyReloadRecoveryStop(SMnode* mnode, const STrans* trans);
int32_t mndWriteReloadRecoveryStopped(SSdb* db, SStreamObj* stream);
int32_t mndAppendStreamHandoffRow(SStreamObj* row, SCMCreateStreamReq* plan, uint64_t revision, int64_t operation,
                                  int32_t floor, bool stop, int8_t kind, ETrnStage stage, STrans* trans);
int32_t mndStreamTransAppendPlan(SStreamObj* stream, SCMCreateStreamReq* plan, int64_t operation, int32_t checkpointVersion, STrans* trans);
int32_t mndStreamValidateDefinition(SMnode* mnode, SRpcMsg* rpc, SCMCreateStreamReq* plan);
int32_t mndStreamGetExtTriggerSpec(const SCMCreateStreamReq* create, const SStreamExtTriggerSpec** trigger);
int32_t mndStreamValidateReloadPlan(const SCMCreateStreamReq* old, const SCMCreateStreamReq* plan, char* message,
                                    size_t capacity);
int32_t mndStreamCheckReloadCheckpoint(SMnode* mnode, SStreamObj* stream, int32_t* version);
int32_t mndAppendReloadTriggerPreparation(SMnode* mnode, const SStmTaskDeploy* task, STrans *trans);
int32_t mndStreamCheckReloadDeployment(SMnode* mnode, SStreamObj* stream, SCMCreateStreamReq* plan, STrans *trans);
int32_t mndProcessReloadStream(SRpcMsg* rpc);
int32_t mndProcessReloadStreamStep(SRpcMsg* rpc);
bool    mndReloadStepNeedsReceipt(SMnode *mnode, const STrans *child);
void    mndLogReloadBatchSummary(const STrans* trans, int32_t accounted);
void    mndLogReloadStepResult(const STrans* trans, const STransAction* action);
int32_t mndStreamTransAppendLifecycleUpdate(SStreamObj* pStream, int8_t userStopped, int64_t updateTime,
                                            STrans* pTrans);
int32_t mndStreamTransAppendRecalcUpdate(SStreamObj* pStream, uint64_t revision, SArray* pRequests, STrans* pTrans,
                                         int32_t status);
int32_t mndStreamCreateTrans(SMnode *pMnode, SStreamObj *pStream, SRpcMsg *pReq, ETrnConflct conflict, const char *name, STrans **ppTrans);
void    mndStreamLifecycleTransStopped(SMnode* pMnode, void* param, int32_t paramLen);
void    mndStreamDropBatchTransStopped(SMnode* pMnode, void* param, int32_t paramLen);
void    mndStreamCreateMarkerStopped(SMnode* pMnode, void* param, int32_t paramLen);
// viewerTxnId: the requesting connection's txn (0 = none). Used to report pending_create /
// pending_drop to the owning txn only; other connections see the real runtime status.
int32_t mstSetStreamAttrResBlock(SMnode *pMnode, SStreamObj *pStream, SSDataBlock *pBlock, int32_t numOfRows,
                                 int64_t viewerTxnId);
int32_t mstSetStreamAttrResBlockEx(SMnode *pMnode, SStreamObj *pStream, SSDataBlock *pBlock, int32_t numOfRows,
                                   int64_t viewerTxnId, SShowObj *pShow);
int32_t mstGetNumOfStreamTasks(SStmStatus* pStatus);
int32_t mstSetStreamTasksResBlock(SStreamObj* pStream, SSDataBlock* pBlock, int32_t* numOfRows, int32_t rowsCapacity);
int32_t mstSetStreamTasksResBlockEx(SStreamObj* pStream, SSDataBlock* pBlock, int32_t* numOfRows,
                                    int32_t rowsCapacity, const SShowObj* pShow);
int32_t mstSetStreamRecalculatesResBlock(SStreamObj* pStream, SSDataBlock* pBlock, int32_t* numOfRows,
                                         int32_t rowsCapacity, const SShowObj* pShow);
/**
 * Build a stream metrics view from the current task topology.
 *
 * The caller must hold mStreamMgmt.runtimeLock and pStatus->resetLock. Task
 * metric snapshots are copied under each task's detailStatusLock.
 */
int32_t mstBuildStreamMetricView(const SStmStatus* pStatus, SStreamMetricView* pView);
int32_t mstGetScanUidFromSubplan(int64_t streamId, const SSubplan* plan, int64_t* uid);
int32_t mstGetScanUidFromPlan(int64_t streamId, void* scanPlan, int64_t* uid);
void    mstConvertRecalcRangePrecision(STimeWindow* pRange, int32_t fromPrecision, int32_t toPrecision);
int32_t mstPruneRecalcRecordsLocked(SArray* pRecords, int64_t nowMs);
int32_t mstCheckSnodeExists(SMnode *pMnode);
int32_t mstSetTaskStatusFromMsg(SStmGrpCtx* pCtx, SStmTaskStatus* pTask, SStmTaskStatusMsg* pMsg);
int32_t mstSetExtraErrMsg(char** ppMsg, const char* msg);
void    mstInvalidateTaskMetrics(SStmTaskStatus* pStatus);
int32_t mstCopyTaskMetrics(SStmTaskStatus* pStatus, const SStreamTaskMetricsSnapshot* pMetrics);
int32_t mstApplyTaskMetrics(SStmTaskStatus* pStatus, int32_t expectedIndex, int64_t expectedStreamId,
                            const SStreamTaskMetricsEntry* pEntry);
void    mstClearTaskMetrics(SStmTaskStatus* pStatus);
int64_t mstBumpTaskSeriousId(SStmTaskStatus* pStatus);
int32_t mstCopyTriggerRuntimeStatus(SStmTaskStatus* pStatus, const SSTriggerRuntimeStatus* pTrigger);
void    mstDestroySStmTaskStatus(void* param);
void msmClearStreamToDeployMaps(SStreamHbMsg* pHb, SArray* deferredNotifyTargets);
void msmCleanStreamGrpCtx(SStreamHbMsg* pHb);
int32_t msmHandleStreamHbMsg(SMnode* pMnode, int64_t currTs, SStreamHbMsg* pHb, SRpcMsg *pReq, SRpcMsg* pRspMsg);
void msmEncodeStreamHbRsp(int32_t code, SRpcHandleInfo *pRpcInfo, SMStreamHbRspMsg* pRsp, SRpcMsg* pMsg);
int32_t msmHandleGrantExpired(SMnode *pMnode, int32_t errCode);
bool mndStreamActionDequeue(SStmActionQ* pQueue, SStmQNode **param);
int32_t mstEnqueueAction(SStmActionQ* queue, const SStmQNode* action);
void msmHandleBecomeLeader(SMnode *pMnode);
void msmHandleBecomeNotLeader(SMnode *pMnode);
typedef enum {
  MST_RELOAD_RETAIN,
  MST_RELOAD_REATTACH,
  MST_RELOAD_RELEASE
} EStmReloadAction;

bool mndStreamReloadInProgress(SMnode* mnode, int64_t streamId);
bool mndStreamOwnsFirstReloadFreeze(SMnode* mnode, const SStmTaskStatusMsg* task);
int32_t msmSwitchReloadTasks(SMnode* mnode, SStreamObj* stream, const SStreamReloadProbe* probe,
                             EStmReloadAction action);
bool msmRetireReloadDeployment(SMnode* pMnode, int64_t streamId, const SStmTaskId* expected);
void msmUndeployStream(SMnode* pMnode, int64_t streamId, char* streamName);
int32_t msmRecalcStream(SMnode* pMnode, SStreamObj* pStream, const STimeWindow* pRange, bool notifyHistory,
                         const SRpcMsg* pReq);
int32_t mstIsStreamDropped(SMnode *pMnode, int64_t streamId, bool* dropped);
bool mstWaitLock(SRWLatch* pLock, bool readLock);
#ifdef TD_ENTERPRISE
int32_t msmInitSchemaWorker(SMnode* mnode);
void    msmCleanupSchemaWorker(SMnode* mnode);
void    msmCancelSchemaBatch(struct SStmSchemaBatch* batch);
void    msmReleaseQueuedSchema(struct SStmExtSchema* schema);
void    msmReleaseSchemaBatch(struct SStmSchemaBatch* batch);
#endif
int32_t msmInitDeployWorker(SMnode* pMnode);
void    msmCleanupDeployWorker(SMnode* pMnode);
void msmHealthCheck(SMnode *pMnode);
int32_t mstPostStreamRetry(SStmActionQ* queue, int64_t id, SStmStatus* status, int8_t stopped);
int32_t mstPostStreamAction(SStmActionQ* actionQ, int64_t streamId, char* streamName, void* param, bool userAction,
                            int32_t action);
int32_t mstPostTaskAction(SStmActionQ* actionQ, SStmTaskAction* pAction, int32_t action);
int32_t mstPostStreamCreate(int64_t streamId, char* streamName);
int32_t msmAssignRandomSnodeId(SMnode* pMnode, int64_t streamId);
int32_t msmCheckSnodeReassign(SMnode *pMnode, SSnodeObj* pSnode, SArray** ppRes);
void mstLogSStreamObj(char* tips, SStreamObj* p);
void mstLogSStmStatus(char* tips, int64_t streamId, SStmStatus* p);
void mstDestroySStmVgStreamStatus(void* p);
void mstDestroyVgroupStatus(SStmVgroupStatus* pVgStatus);
void mstDestroySStmSnodeStreamStatus(void* p);
int32_t mstBuildDBVgroupsMap(SMnode* pMnode, SSHashObj** ppRes);
int32_t mstGetTableVgId(SSHashObj* pDbVgroups, char* dbFName, char *tbName, int32_t* vgId);
void mstDestroyDbVgroupsHash(SSHashObj *pDbVgs);
void mndStreamUpdateTagsRefFlag(SMnode *pMnode, int64_t suid, SSchema* pTags, int32_t tagNum);
bool mndStreamTagReferencedByDuration(SMnode *pMnode, int64_t suid, col_id_t colId);
void mstCheckDbInUse(SMnode *pMnode, char *dbFName, bool *dbStream, bool *vtableStream, bool ignoreCurrDb);
void mstDestroySStmSnodeTasksDeploy(void* param);
int32_t mstRestoreRunnerDeploy(SStmStatus* pStatus, int32_t deployId);
bool    mstRunnerSnapshotUnknown(const SStmStatus* pStatus);
bool    mstTaskDeployNeedsRunnerSnapshot(const SStmStatus* pStatus, const SStmTaskAction* pAction);
EStmRunnerSnapshotClaim mstClaimRunnerSnapshotRedeploy(SStmStatus* pStatus);
int32_t                 mstPostRunnerSnapshotRedeploy(SStmActionQ* actionQ, int64_t streamId, SStmStatus* pStatus);
int32_t msmBuildReaderDeployInfo(SStmTaskDeploy* pDeploy, void* calcScanPlan, SStmStatus* pInfo, bool triggerReader);
int32_t msmBuildTriggerRunnerTargets(SMnode* pMnode, SStmStatus* pInfo, int64_t streamId, SArray** ppRes);
int32_t msmBuildRunnerDeployInfo(SStmTaskDeploy* pDeploy, SSubplan* plan, SStreamObj* pStream, SStmStatus* pInfo,
                                 bool topPlan);
void mstResetSStmStatus(SStmStatus* pStatus);
void mstDestroySStmStatus(void* param);
void mstDestroySStmAction(void* param);
void mstClearSStmStreamDeploy(SStmStreamDeploy* pDeploy);
void mstDestroySStmVgroupStatus(void* param);
void mstDestroySStmSnodeStatus(void* param);
void mstDestroySStmVgTasksToDeploy(void* param);
void mstDestroySStmTaskToDeployExt(void* param);
void mstDestroyScanAddrList(void* param);
int32_t msmGetTriggerTaskAddr(SMnode *pMnode, int64_t streamId, SStreamTaskAddr* pAddr);
void msmDestroyRuntimeInfo(SMnode *pMnode);
typedef struct {
  size_t block;
  size_t offset;
} SStmOrigReaderIter;

int32_t         msmGetTrigOReaderSize(SArray* pOReaders);
SStmTaskStatus* msmNextTrigOReader(SArray* blocks, SStmOrigReaderIter* iter);

// Stream notification object persistence (DS 6.5, FS 4). The notify super
// table and child tables have one fixed identity and schema; create, write and
// drop all derive it from these helpers.
int32_t mndStreamNotifyCtbName(int64_t streamId, char* buf, int32_t bufLen);
void    mndStreamNotifyBuildStbSchema(SSchema* pCols, SSchema* pTags);
bool    mndStreamNotifySchemaCompatible(const SSchema* pCols, int32_t numOfCols, const SSchema* pTags,
                                        int32_t numOfTags);
int32_t mndStreamNotifyEnsureStb(SMnode* pMnode, STrans* pTrans, SDbObj* pDb, txn_id_t txnId, int64_t* pStbUid,
                                int32_t* pTagVer, int32_t* pColVer, bool outputStbPending, bool* pStbCreated);
int32_t mndStreamNotifyPrepareObjects(SMnode* pMnode, STrans* pTrans, SCMCreateStreamReq* pCreate, txn_id_t txnId,
                                     bool outputStbPending, bool* pStbCreated);
// Deploy-time sink identity of pStream: the super table/child table identity assigned at create
// time plus the fixed row layout. *ppTarget is NULL when the feature is off; the caller frees it.
int32_t mndStreamNotifyBuildDeployTarget(SStreamObj* pStream, SStreamNotifyPersistTarget** ppTarget);
// Requires a current notification capability from every registered dnode.
int32_t msmResolveNotifyDeployVgroup(SMnode* mnode, const SStreamNotifyPersistTarget* target, int64_t streamId,
                                    int32_t* resolvedVgId);
// Task teardown for one dropped stream. A stream that persists notifications must not be undeployed
// before the drop commits, because a rollback cannot bring its tasks back; it is collected here and
// terminated by the transaction stop callback instead.
int32_t mndStreamDeferDropUndeploy(SMnode* pMnode, SStreamObj* pStream, SArray** ppBatch);
int32_t mndStreamFlushDropUndeploy(STrans* pTrans, SArray** ppBatch);

#ifdef __cplusplus
}
#endif

#endif /*_TD_MND_STREAM_H_*/

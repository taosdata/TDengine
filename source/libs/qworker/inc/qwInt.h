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

#ifndef _TD_QWORKER_INT_H_
#define _TD_QWORKER_INT_H_

#ifdef __cplusplus
extern "C" {
#endif

#include "executor.h"
#include "osDef.h"
#include "plannodes.h"
#include "qworker.h"
#include "subqcache.h"
#include "tlockfree.h"
#include "tref.h"
#include "trpc.h"
#include "ttimer.h"
#include "theap.h"

#define QW_DEFAULT_SCHEDULER_NUMBER 100
#define QW_DEFAULT_TASK_NUMBER      10000
#define QW_DEFAULT_SCH_TASK_NUMBER  500
#define QW_DEFAULT_SHORT_RUN_TIMES  2
#define QW_DEFAULT_HEARTBEAT_MSEC   5000
#define QW_SCH_TIMEOUT_MSEC         180000
#define QW_MIN_RES_ROWS             4096
/* Row budget of one whole-result fetch response on the classic serial path (no parallel contract
 * and no block handoff). It keeps the pre-parallel value so the node-to-node fetch round trips
 * keep their historical count; parallel and handed-over fetches use the smaller QW_MIN_RES_ROWS. */
#define QW_SERIAL_MIN_RES_ROWS      16384
/* Handed-over blocks travel as tiny per-block frame units; a fetch response packs a batch of
 * them under the same row budget as encoded blocks, capped here so a stream of tiny blocks
 * cannot grow one response without bound. */
#define QW_HANDOFF_BATCH_BLOCKS     64

#define QW_THREAD_MAX_SCHED_TASK_NUM     10

#define QW_QUERY_MEM_POOL_NAME         "Query"
#define QW_MAX_RETIRE_JOB_NUM          10000

#define QW_DEFAULT_THREAD_TASK_NUM     3

#define QW_RETIRE_JOB_BATCH_NUM        5

#define QW_DEFAULT_TIMEOUT_INTERVAL_SECS 600

enum {
  QW_CONC_TASK_LEVEL_LOW = 1,
  QW_CONC_TASK_LEVEL_MIDDLE,
  QW_CONC_TASK_LEVEL_HIGH,
  QW_CONC_TASK_LEVEL_FULL
};

enum {
  QW_PHASE_PRE_QUERY = 1,
  QW_PHASE_POST_QUERY,
  QW_PHASE_PRE_FETCH,
  QW_PHASE_POST_FETCH,
  QW_PHASE_PRE_CQUERY,
  QW_PHASE_POST_CQUERY,
};

enum {
  QW_EVENT_CANCEL = 1,
  QW_EVENT_READY,
  QW_EVENT_FETCH,
  QW_EVENT_DROP,
  QW_EVENT_CQUERY,

  QW_EVENT_MAX,
};

enum {
  QW_EVENT_NOT_RECEIVED = 0,
  QW_EVENT_RECEIVED,
  QW_EVENT_PROCESSED,
};

enum {
  QW_READ = 1,
  QW_WRITE,
};

enum {
  QW_NOT_EXIST_RET_ERR = 1,
  QW_NOT_EXIST_ADD,
};

typedef struct SQWDebug {
  bool lockEnable;
  bool statusEnable;
  bool dumpEnable;
  bool forceStop;
  bool sleepSimulate;
  bool deadSimulate;
  bool redirectSimulate;
} SQWDebug;

extern SQWDebug gQWDebug;

typedef struct SQWHbParam {
  bool    inUse;
  int32_t qwrId;
  int64_t refId;
} SQWHbParam;

typedef struct SQWHbInfo {
  SSchedulerHbRsp rsp;
  SRpcHandleInfo  connInfo;
} SQWHbInfo;

typedef struct SQWPhaseInput {
  int32_t code;
  int32_t msgType;
} SQWPhaseInput;

typedef struct SQWPhaseOutput {
  bool queryStopped;  // PRE_CQUERY rejected a continuation for an ended task.
} SQWPhaseOutput;

typedef struct SQWTaskStatus {
  int64_t refId;  // job's refId
  int32_t code;
  int8_t  status;
} SQWTaskStatus;

typedef struct SQWSessionInfo {
  void     *mgmt;
  uint64_t  sId;
  uint64_t  qId;
  uint64_t  cId;
  uint64_t  tId;
  int64_t   rId;
  int32_t   eId;
  void     *sessionMp;
} SQWSessionInfo;

typedef struct SQWJobInfo {
  int8_t              retired;
  int32_t             errCode;
  SMemPoolJob*        memInfo;

  SRWLatch            lock;
  int8_t              destroyed;
  SHashObj*           pSessions;
} SQWJobInfo;

typedef struct SQWRspItem {
  void*   rsp;
  int32_t dataLen;
} SQWRspItem;

typedef struct SQWWaitItem {
  uint64_t       srcTaskId;
  uint64_t       blockIdx;
  int32_t        reqMsgType;
  SRpcHandleInfo connInfo;
} SQWWaitItem;

typedef struct SQWSubQRes {
  // common
  int32_t code;
  int8_t  fetchDone;

  // for scalar subQ
  SQWRspItem scalarRsp;

  // for non-scalar subQ
  SRWLatch lock;
  bool     fetchPending;  // One live fetch for the next uncached block.
  SArray*  rspList;  // SArray<SQWRspItem>
  SArray*  waitList;  // SArray<SQWWaitItem>
} SQWSubQRes;

typedef enum EQWCqFetchAction {
  QW_CQ_FETCH_EXECUTE = 0,
  QW_CQ_FETCH_REPLAY,
  QW_CQ_FETCH_PENDING,
} EQWCqFetchAction;

typedef enum {
  QW_TASK_ACTIVATING = 0,
  QW_TASK_ACTIVE,
  QW_TASK_RETIRING,
  QW_TASK_RETIRED,
} EQWTaskActivation;

typedef enum {
  QW_PARA_NEW = 0,
  QW_PARA_QUEUED,
  QW_PARA_RUNNING,
  QW_PARA_BLOCKED,
  QW_PARA_FINISHED,
  QW_PARA_FAILED,
  QW_PARA_DROPPED,
} EQWParaPhase;

typedef enum {
  QW_RSP_WAIT_OUTPUT = 0,
  QW_RSP_SENDING,
  QW_RSP_SENT,
  QW_RSP_ERROR_SENT,
} EQWQueryRspState;

typedef struct SQWParaCtx {
  SRWLatch              lock;
  int32_t               paraId;
  uint64_t              generation;
  SQueryParaReq         inputShard;
  EQWParaPhase          phase;
  bool                  queryInQueue;
  bool                  queryContinue;
  bool                  queryEnd;
  bool                  outputReady;
  /* A new-child parameter arrived while this shard's executor was still unwinding; the stream
   * must be reset and the shard restarted as soon as that execution ends. */
  bool                  restartAfterExec;
  /* A deferred new-child parameter is waiting on the task, and the output stream still belongs
   * to the child before it. The next execution resets the stream before consuming the parameter,
   * whichever entry point (queued CQUERY or local fetch) runs it. */
  bool                  streamResetPending;
  /* The current virtual-scan child has already published its output stream end. A continuation
   * fetch for that stream must only drain the remaining blocks/end; restarting the executor there
   * would reopen the same child from scratch and append duplicate rows. */
  bool                  streamEnded;
  /* Deferrals taken but not yet restarted or found unnecessary. It stays set across the gap
   * between qwSettleParaExec clearing restartAfterExec and the shard being queued again, so a
   * fetch walk cannot mistake the previous child's end for the stream's final end there. */
  int32_t               restartPending;
  bool                  producerEnded;
  bool                  retired;
  int32_t               messageRefs;
  int32_t               executionRefs;
  int32_t               errCode;
  void*                 taskHandle;
  SHashObj*             pScanSlices;
  void*                 operatorState;
  void*                 producer;
} SQWParaCtx;

/* A fetch waiting for a specific output shard.  The connection is retained
 * until that shard produces a response or the task is dropped. */
typedef struct SQWPendingShardFetch {
  int32_t        outputShardId;
  uint64_t       exchangeId;
  uint64_t       outputShardVersion;
  int32_t        fetchMsgType;
  SRpcHandleInfo connInfo;
  /* In-process delivery, used by a consumer in this process so the block travels as a pointer
   * and never touches a connection. When localDeliver is set the entry is answered through it
   * instead of connInfo, and localFreeParam releases localDeliverParam when the request is
   * dropped (the task ends) instead of delivered. */
  void (*localDeliver)(void *param, void *pData, int32_t len, int32_t code);
  void *localDeliverParam;
  void (*localFreeParam)(void *param);
} SQWPendingShardFetch;

/*
 * A client fetch that arrived while the task still owned an unanswered one.  The connection is
 * retained until a response is produced or the task ends; the queue is FIFO because a client
 * fetches one stream and expects the responses in request order.  The window exists so the
 * server can prepare the next block while the client is still consuming the previous one; its
 * depth is bounded by the client's request and TSDB_FETCH_WINDOW_MAX.
 */
typedef struct SQWPendingClientFetch {
  int32_t        outputShardId;
  uint64_t       outputShardVersion;
  uint64_t       exchangeId;
  int32_t        fetchMsgType;
  SRpcHandleInfo connInfo;
} SQWPendingClientFetch;


/*
 * A private task-local para-set update.  The input arrays are borrowed for
 * the duration of qwApplyParaSetUpdate(): pNewInputShards stores
 * SQueryParaReq and pRetireParaIds stores int32_t para ids.
 */
typedef struct {
  uint64_t      version;
  const SArray* pNewInputShards;
  const SArray* pRetireParaIds;
} SQWParaSetUpdate;

typedef struct {
  int32_t  paraId;
  uint64_t generation;
  bool     retired;
  bool     terminal;
} SQWExplainParaIdentity;

typedef struct {
  uint64_t      version;
  const SArray* pIdentities;  // SArray<SQWExplainParaIdentity>
} SQWExplainParaSetUpdate;

typedef struct SQWTaskCtx {
  SRWLatch      lock;
  /* Serialises "a block is being given back into this task's pool" against "this task is being torn
   * down". A returner holds it for read while it resolves the task handle and puts the block; every
   * path that clears a task handle holds it for write, so a return either finishes before the clear
   * or finds nothing and releases the block itself.
   *
   * It is a latch of its own rather than ctx->lock on purpose: ctx->lock is already held by several
   * paths that reach task destruction, and an SRWLatch that is taken twice for write spins forever
   * instead of failing loudly. */
  SRWLatch      blockReturnLock;
  EQWTaskActivation activation;
  uint64_t       generation;
  /* Monotonic identity generation for dynamically added para contexts. */
  uint64_t       nextParaGeneration;
  /* Number of CQUERY handlers that may still access task-owned resources. */
  int32_t        refCount;
  /* A retire that found query handlers still running defers the parallel resource teardown to
   * the last handler that leaves. */
  bool           paraTeardownPending;
  int32_t        paraTeardownCode;
  int8_t        phase;
  int8_t        inFetch;
  int8_t        inQuickFetch;
  int8_t        taskType;
  int8_t        explain;
  int8_t        needFetch;
  int8_t        localExec;
  int8_t        dynamicTask;
  volatile int8_t noQuickFree;          // vtable two-pass: phase-1 EOF keeps task/sink/reader alive
  volatile int8_t phase2RescanPending;  // set on phase-2 fetch msg; triggers qwStartTwoPassRescanExec
  int8_t        subQuery;
  ESubQueryType subQType;
  bool          paraOutputShardsCapable;
  /* Subquery result pre-reducer. Created before the first execution of a task whose result a
   * consumer reduces, and owned (destroyed) by this context until the execution completes. */
  struct SQWSubQPreproc* pSubQPreproc;
  int32_t       queryMsgType;
  int32_t       fetchMsgType;
  /* Serialises the sink-read + response-send critical section of this stream. Several qworker
   * handlers (one per client FETCH) can otherwise read the same sink and send their responses at
   * once: the loser sees the handoff entry owned by the winner, decides the stream is empty, and
   * sends the end marker ahead of a block that is still being copied out. The lock keeps the
   * responses in block order no matter how many fetches the client keeps in flight. */
  TdThreadMutex *fetchSvcLock;
  int32_t       level;
  int32_t       dynExecId;
  /* Frozen identity used by the runtime shard-growth callback. The handle is the context
   * itself, so the callback needs the ids to create further executor tasks and messages. */
  struct SQWorker* pGrowMgmt;
  uint64_t      growSId;
  uint64_t      growQId;
  uint64_t      growCId;
  uint64_t      growTId;
  int64_t       growRId;
  int32_t       growEId;
  int32_t       activeParaId;
  int32_t       admissionLeases;
  uint64_t      admissionQueryId;
  /* The stable-join tag producer's split was decided before the executor task was created: the
   * plan carries the bucket marker and this task owns the executor leases for it. */
  bool          stbTagSplitApproved;
  void*         localMergeHeader;
  void*         nodeLocalMergeHeader;
  SLocalMergeMemberIdentity nodeLocalMergeMember;
  bool          nodeLocalMergeProducer;
  bool          nodeLocalMergeRegistered;
  bool          nodeLocalMergeTerminal;
  uint64_t      sId;
  SCorrelationExecution correlation;
  SCorrelationTaskSession* pCorrelationSession;
  SSubQQueryScope*         pSubQScope;

  bool    queryGotData;
  bool    queryRsped;
  bool    queryEnd;
  bool    queryContinue;
  bool    queryExecDone;
  bool    delayFreeTask;
  bool    queryInQueue;
  bool    explainRsped;
  bool    explainSending;
  bool    sinkWithMemPool;
  /* The sink copies a handoff put's rows into its own batches; the put caller keeps the input
   * block and gives it back to the pool after a successful put. */
  bool    sinkCopiesInput;
  volatile int8_t localFetchWaiting;
  /* Stale parallel-message diagnostics: a stuck query can generate one per retry round, so the log
   * is throttled and the sink state is dumped once, on the first stale message. */
  bool    staleDumpDone;
  int64_t staleMsgCount;
  tsem_t *pLocalFetchReady;  // Wakes a local fetch when a parallel producer makes progress.
  /* Number of parked in-process shard fetches. Read without the ctx lock on the put fast path:
   * a producer that produces nothing the consumers want must not serialize on the task lock. */
  volatile int32_t pendingShardFetchCount;
  /* Bumped at the start and end of every pending-shard-fetch walk. A fetch that parks itself
   * reads it before and after the registration to learn whether a walk could have passed the
   * list in between; only then is the registration guaranteed to be seen by a later walk. */
  volatile int64_t shardFetchWalkSeq;
  /* Number of walks currently inside qwProcessPendingShardFetchesPass. A fetch that registers
   * while one runs may be missed by the list that walk already copied; its re-read must not
   * park the request before that walk finishes. */
  volatile int32_t shardFetchWalking;
  // The plan's decision, not the sink's type: this task's root operator hands its result blocks over
  // instead of copying them. qworker needs it for two reasons that have nothing to do with what the
  // blocks contain -- a handed-over block outlives the producing call, so it must not come from the
  // task's mempool session, and the fetch response that carries one is that block's payload rather
  // than a framed result set.
  bool    blockTransfer;
  // True when this task actually runs a parallel split, so its sink publishes output shards.
  // A parallel plan can still fall back to the single pre-created task (e.g. a vnode with no
  // data files), and that serial task must not advertise shards it does not produce.
  bool    paraSplitActive;
  // The plan's local-exchange decision (plan->localBlockExchange), as opposed to blockTransfer
  // which also covers the merge handoff. This is the one that makes the task a subquery result
  // reducer: its rows go to a local dispatcher, so a supported subquery type can be reduced here.
  bool    localBlockSink;
  // Set when the subquery pre-reducer reached a decisive row: stop producing.
  bool    subQEarlyStop;
  // A non-subquery child executed over RPC for a local-exchange plan: rows are produced serially
  // but may still be reduced by this task before they are handed back.
  bool    preprocExchangeChild;
  int32_t rspCode;
  int64_t affectedRows;  // for insert ...select stmt

  SRpcHandleInfo ctrlConnInfo;
  SRpcHandleInfo dataConnInfo;
  SArray        *pPendingShardFetches;  // SArray<SQWPendingShardFetch>
  /* In-process handoff latency accounting, logged when the task is freed under
   * TSDB_TRACE_TASK_TIME. The fetch fields are consumer-side; sinkPut and serve are
   * producer-side. */
  int64_t        dbgFetchCalls;
  int64_t        dbgFetchFindUs;
  int64_t        dbgFetchAcquireUs;
  int64_t        dbgFetchCodeUs;
  int64_t        dbgFetchReadUs;
  int64_t        dbgFetchDeliverUs;
  int64_t        dbgSinkPutUs;
  int64_t        dbgReturnUs;

  int64_t        dbgServeUs;
  int64_t        dbgFetchSync;
  int64_t        dbgFetchDeferred;
  /* Extra client fetches queued behind the one in dataConnInfo. fetchWindow is the depth the
   * client asked for; 0/1 keeps the historical single-outstanding-fetch behaviour. */
  SArray        *pPendingClientFetches;  // SArray<SQWPendingClientFetch>
  int32_t        fetchWindow;

  int8_t events[QW_EVENT_MAX];

  SArray    *explainRes;
  void      *taskHandle;
  void      *sinkHandle;
  SParaExecDesc paraDesc;
  SParaPreprocessSnapshot snapshot;
  SHashObj   *pParas;  // key: paraId, value: SQWParaCtx*
  SArray     *pParaOrder;
  SArray     *pExplainParaSet;  // SArray<SQWExplainParaIdentity>, immutable identities for the current version
  SArray     *pExplainCompletionSet;  // frozen terminal/retired set used by the response bound to completion version
  SArray     *pStagedParaMsgs;  // SArray<SRpcMsg>, owns messages before activation publishes them
  SHashObj   *pReadyParas;  // key: paraId, value: uint8_t
  SArray     *pOutputShards;
  SSubplan   *pPreprocessedPlan;  // decoded during opted-in preprocess, transferred to query processing
  /* Immutable inputs retained for dynamic creation of a new para executor. */
  char       *pParaPlanMsg;
  struct SSubplan* pDynamicPlan;  // decoded template for runtime shard growth (owned)
  int32_t     paraPlanMsgLen;
  SReadHandle paraReadHandle;
  /* Subquery endpoints of the query message (SArray<SDownstreamSourceNode*>), retained because
   * every runtime-created execution shard needs its own copy: task creation takes the array. */
  SArray     *paraSubEndPoints;
  void       *pParaTableList;
  /* Batch EXTERNAL_WINDOW: the subquery's window rows, fetched once while the task that owns
   * the subquery context still exists and reused to cut the scan into window-run shards. */
  STimeWindow *pExtWinWindows;
  int32_t      extWinWindowNum;
  int64_t     paraScanNodeId;
  SParaTimeRange paraTimeRange;
  int8_t      paraCompressMsg;
  uint64_t   paraSetVersion;
  uint64_t   runtimeParaSetVersion;
  uint64_t   explainCompletionVersion;
  EQWQueryRspState rspState;
  int32_t    expectedParas;
  int32_t    outputReadyParas;
  int32_t    finishedParas;
  int32_t    firstErrCode;
  int32_t    firstErrParaId;
  SArray    *tbInfo; // STbVerInfo
  char       extErrMsg[TSDB_EXT_ERR_MSG_LEN];  // survives taskHandle destruction on executor error
  SRWLatch   extErrLock;      // guards extErrMsg only; NEVER nested inside ctx->lock

  int64_t    lastAckTs;

  int8_t          cqMode;
  int8_t          cqVersion;
  int8_t          cqFetchRole;
  int8_t          cqHasSequence;
  int8_t          cqInFlight;
  int8_t          cqInQuickFetch;
  int64_t         cqStartupId;
  uint64_t        cqExpectedSeq;
  uint64_t        cqLastAcceptedSeq;
  uint64_t        cqInFlightSeq;
  uint64_t        cqCachedSeq;
  void           *cqCachedRsp;
  int32_t         cqCachedLen;
  int8_t          cqCachedComplete;
  SRpcHandleInfo  cqReplyConnInfo;

  void      *memPoolSession;
  SQWJobInfo *pJobInfo;
  SQWSubQRes  subQRes;
} SQWTaskCtx;

// Task must outlive a phase boundary: dynamic tasks re-exec per fetch msg; vtable two-pass
// origin tasks (noQuickFree) keep task/sink/reader alive past phase-1 EOF for the phase-2
// rescan. The quick-free / status-SUCC gates on the completion and fetch-finish paths in
// qworker.c must consult this predicate -- freeing on a task that only looks "done" would
// yank the reader mid-two-pass.
//
// Scope: ctx->delayFreeTask (plan->delayFreeTask, 3.0) is deliberately NOT part of this
// predicate. It gates only the task-handle free in qwHandleTaskComplete
// (`!qwKeepTaskAlive(ctx) && !ctx->delayFreeTask`), which matches the 3.0 baseline
// (`!dynamicTask && !delayFreeTask`); the sink-free and JOB_TASK_STATUS_SUCC gates were
// never delayFreeTask-gated on 3.0, so folding it in here would change their semantics.
//
// The two-pass rescan rollback in qwStartTwoPassRescanExec deliberately bypasses this
// predicate (stores noQuickFree=false and queryExecDone=true directly): it only runs
// after the rescan cquery failed to queue, when the fetch is being answered with an
// error and the query is being torn down -- there is no phase boundary left to protect.
// dynamicTask and noQuickFree are mutually exclusive by plan construction (dynamicTask
// is set for DynQueryCtrl-rooted subplans, noQuickFree only for twoPassRescanSource
// TableScan roots, and the VtableTwoPass rule rejects non-SCAN roots), so clearing
// noQuickFree there can never leave a dynamicTask still relying on it.
//
// Note: takes a mutable ctx on purpose -- atomic_load_8 expects `int8_t volatile*`, and
// a const pointer would force a qualifier-discarding cast at every load site.
static FORCE_INLINE bool qwKeepTaskAlive(SQWTaskCtx* ctx) {
  return ctx->dynamicTask || atomic_load_8(&ctx->noQuickFree);
}

typedef struct SQWSchStatus {
  int64_t        hbBrokenTs;  // timestamp in msecond
  SRWLatch       hbConnLock;
  SRpcHandleInfo hbConnInfo;
  SQueryNodeEpId hbEpId;
  SRWLatch       tasksLock;
  SHashObj      *tasksHash;  // key:queryId+taskId, value: SQWTaskStatus
} SQWSchStatus;

typedef struct SQWTimeInQ {
  uint64_t num;
  uint64_t total;
} SQWTimeInQ;

typedef struct SQWMsgStat {
  SQWTimeInQ waitTime[2];
  uint64_t   queryProcessed;
  uint64_t   cqueryProcessed;
  uint64_t   fetchProcessed;
  uint64_t   rspProcessed;
  uint64_t   cancelProcessed;
  uint64_t   dropProcessed;
  uint64_t   notifyProcessed;
  uint64_t   hbProcessed;
  uint64_t   deleteProcessed;
  uint64_t   paraFirstOutputReady;
  uint64_t   paraCqueryWakeups;
  uint64_t   paraSinkBackpressure;
} SQWMsgStat;

typedef struct SQWRTStat {
  uint64_t startTaskNum;
  uint64_t stopTaskNum;
} SQWRTStat;

typedef struct SQWStat {
  SQWMsgStat msgStat;
  SQWRTStat  rtStat;
} SQWStat;

// Qnode/Vnode level task management
/*
 * The first and last data-bearing file window of one vnode, used to anchor the aligned
 * time-window split. The file-set walk only reads metadata; a short-lived cache keeps later
 * queries on the same vnode from repeating it.
 */
typedef struct SQWFileSetExtentCache {
  int32_t firstFid;
  int32_t lastFid;
  int64_t expireMs;
} SQWFileSetExtentCache;

#define QW_FILE_SET_EXTENT_TTL_MS (10 * 60 * 1000LL)

typedef struct SQWorker {
  int64_t     refId;
  SQWorkerCfg cfg;
  int8_t      nodeType;
  int32_t     nodeId;
  int64_t     cqStartupId;
  void       *timer;
  tmr_h       hbTimer;
  SRWLatch    schLock;
  // SRWLatch ctxLock;
  SHashObj *schHash;  // key: schedulerId,    value: SQWSchStatus
  SHashObj *ctxHash;  // key: queryId+taskId, value: SQWTaskCtx
  TdThreadMutex paraAdmissionLock;
  SHashObj      *paraQueryLeases;  // key: queryId, value: active para count
  int32_t       activeParaLeases;
  TdThreadMutex fileSetExtentLock;
  SHashObj      *fileSetExtentCache;  // key: vgId, value: SQWFileSetExtentCache
  SMsgCb    msgCb;
  SQWStat   stat;
  int32_t  *destroyed;

  int8_t    nodeStopped;
  int32_t   lastChkTs;
} SQWorker;

typedef struct SQWorkerMgmt {
  SRWLatch   lock;
  int32_t    qwRef;
  int32_t    qwNum;
  /* Global index of every task context keyed by its QTID, mapping to the owning worker's ref id.
   * Without it every local fetch and every handed-off block return had to walk the whole worker
   * ref set, taking two spin-lock operations per candidate. */
  SHashObj  *ctxReg;
  SQWHbParam param[1024];
  int32_t    paramIdx;
} SQWorkerMgmt;


typedef struct SQWRetireCtx {
  BoundedQueue* pJobQueue;
} SQWRetireCtx;

typedef struct SQueryExecStat {
  int64_t taskInitNum;
  int64_t taskRunNum;
  int64_t taskExecDestroyNum;
  int64_t taskSinkDestroyNum;
  int64_t taskDestroyNum;
} SQueryExecStat;

typedef struct SQueryMgmt {
  SRWLatch       taskMgmtLock;
  int32_t        concTaskLevel;
  SHashObj*      pJobInfo;
  SQueryExecStat stat;      
} SQueryMgmt;

#define QW_CTX_NOT_EXISTS_ERR_CODE(mgmt) (atomic_load_8(&(mgmt)->nodeStopped) ? TSDB_CODE_VND_STOPPED : TSDB_CODE_QRY_TASK_CTX_NOT_EXIST)

#define QW_FPARAMS_DEF SQWorker *mgmt, uint64_t sId, uint64_t qId, uint64_t cId, uint64_t tId, int64_t rId, int32_t eId
#define QW_IDS()       sId, qId, cId, tId, rId, eId
#define QW_FPARAMS()   mgmt, QW_IDS()

extern SQueryMgmt gQueryMgmt;

static FORCE_INLINE bool qwTaskSupportsShardFetch(const SQWTaskCtx* ctx) {
  /* A subplan that was planned with a parallel-output contract is the only kind whose sink can be
   * asked about output shards: it either publishes a shard catalogue (the routed sink) or answers
   * through the compatibility dispatcher. Whether the sink is one or the other is the sink's own
   * business, so nothing about the sink type is recorded here. */
  return ctx != NULL && ctx->paraDesc.enabled;
}

#define QW_SINK_ENABLE_MEMPOOL(_ctx)                                              \
  do {                                                                            \
    if ((_ctx)->sinkWithMemPool) {                                                \
      taosEnableMemPoolUsage((_ctx)->memPoolSession);        \
    }                                                                             \
  } while (0)

#define QW_SINK_DISABLE_MEMPOOL(_ctx)                                             \
  do {                                                                            \
    if ((_ctx)->sinkWithMemPool) {                                                \
      taosDisableMemPoolUsage();                                                  \
    }                                                                             \
  } while (0)

#define QW_STAT_INC(_item, _n) (void)atomic_add_fetch_64(&(_item), _n)
#define QW_STAT_DEC(_item, _n) (void)atomic_sub_fetch_64(&(_item), _n)
#define QW_STAT_GET(_item)     atomic_load_64(&(_item))

#define QW_GET_EVENT(ctx, event)           atomic_load_8(&(ctx)->events[event])
#define QW_EVENT_RECEIVED(ctx, event)      (QW_GET_EVENT(ctx, event) == QW_EVENT_RECEIVED)
#define QW_EVENT_PROCESSED(ctx, event)     (QW_GET_EVENT(ctx, event) == QW_EVENT_PROCESSED)
#define QW_SET_EVENT_RECEIVED(ctx, event)  atomic_store_8(&(ctx)->events[event], QW_EVENT_RECEIVED)
#define QW_SET_EVENT_PROCESSED(ctx, event) atomic_store_8(&(ctx)->events[event], QW_EVENT_PROCESSED)

#define QW_GET_PHASE(ctx) atomic_load_8(&(ctx)->phase)
#define QW_SET_PHASE(ctx, _value)              \
  do {                                         \
    switch (_value) {                          \
      case QW_PHASE_PRE_FETCH:                 \
        ctx->inFetch = 1;                      \
        break;                                 \
      case QW_PHASE_POST_FETCH:                \
        ctx->inFetch = 0;                      \
        break;                                 \
      case QW_PHASE_PRE_QUERY:                 \
      case QW_PHASE_POST_QUERY:                \
      case QW_PHASE_PRE_CQUERY:                \
      case QW_PHASE_POST_CQUERY:               \
      default:                                 \
        atomic_store_8(&(ctx)->phase, _value); \
        break;                                 \
    }                                          \
  } while (0)

#define QW_SET_RSP_CODE(ctx, code)    atomic_store_32(&(ctx)->rspCode, code)
#define QW_UPDATE_RSP_CODE(ctx, code) (void)atomic_val_compare_exchange_32(&(ctx)->rspCode, 0, code)

#define QW_IS_SUBQ(_ctx) ((_ctx) && (_ctx)->subQuery)
#define QW_IS_SCALAR_SUBQ(_ctx) (QW_IS_SUBQ(_ctx) && E_SUB_QUERY_SCALAR == (_ctx)->subQType)

#define QW_QUERY_RUNNING(ctx)     (QW_GET_PHASE(ctx) == QW_PHASE_PRE_QUERY || QW_GET_PHASE(ctx) == QW_PHASE_PRE_CQUERY)
#define QW_FETCH_RUNNING(ctx)     ((ctx)->inFetch)
#define QW_QUICK_FETCH_RUNNING(ctx) atomic_load_8(&(ctx)->inQuickFetch)
#define QW_QUERY_NOT_STARTED(ctx) (QW_GET_PHASE(ctx) == -1)

#define QW_SET_QCID(id, qId, cId)                                                 \
  do {                                                                            \
    *(uint64_t *)(id) = (qId);                                                    \
    *(uint64_t *)((char *)(id) + sizeof(qId)) = (cId);                            \
  } while (0)

#define QW_GET_QCID(id, qId, cId)                                                 \
  do {                                                                            \
    (qId) = *(uint64_t *)(id);                                                    \
    (cId) = *(uint64_t *)((char *)(id) + sizeof(qId));                            \
  } while (0)


#define QW_SET_QTID(id, qId, cId, tId, eId)                                       \
  do {                                                                            \
    *(uint64_t *)(id) = (qId);                                                    \
    *(uint64_t *)((char *)(id) + sizeof(qId)) = (cId);                            \
    *(uint64_t *)((char *)(id) + sizeof(qId) + sizeof(cId)) = (tId);              \
    *(int32_t *)((char *)(id) + sizeof(qId) + sizeof(cId) + sizeof(tId)) = (eId); \
  } while (0)

#define QW_GET_QTID(id, qId, cId, tId, eId)                                       \
  do {                                                                            \
    (qId) = *(uint64_t *)(id);                                                    \
    (cId) = *(uint64_t *)((char *)(id) + sizeof(qId));                            \
    (tId) = *(uint64_t *)((char *)(id) + sizeof(qId) + sizeof(cId));              \
    (eId) = *(int32_t *)((char *)(id) + sizeof(qId) + sizeof(cId) + sizeof(tId)); \
  } while (0)

#define QW_SET_TEID(id, tId, eId)                              \
    do {                                                              \
      *(uint64_t *)(id) = (tId);                                      \
      *(uint32_t *)((char *)(id) + sizeof(tId)) = (eId);              \
    } while (0)
  
#define QW_GET_TEID(id, tId, eId)                              \
    do {                                                              \
      (tId) = *(uint64_t *)(id);                                      \
      (eId) = *(uint32_t *)((char *)(id) + sizeof(tId));              \
    } while (0)

#define QW_ERR_RET(c)                 \
  do {                                \
    int32_t _code = (c);              \
    if (_code != TSDB_CODE_SUCCESS) { \
      terrno = _code;                 \
      return _code;                   \
    }                                 \
  } while (0)
#define QW_RET(c)                     \
  do {                                \
    int32_t _code = (c);              \
    if (_code != TSDB_CODE_SUCCESS) { \
      terrno = _code;                 \
    }                                 \
    return _code;                     \
  } while (0)
#define QW_ERR_JRET(c)               \
  do {                               \
    code = (c);                      \
    if (code != TSDB_CODE_SUCCESS) { \
      terrno = code;                 \
      goto _return;                  \
    }                                \
  } while (0)

#define QW_ELOG(_param, ...) qError("QW:%p " _param, mgmt, __VA_ARGS__)
#define QW_DLOG(_param, ...) qDebug("QW:%p " _param, mgmt, __VA_ARGS__)
#define QW_TLOG(_param, ...) qTrace("QW:%p " _param, mgmt, __VA_ARGS__)

#define QW_DUMP(_param, ...)                      \
  do {                                            \
    if (gQWDebug.dumpEnable) {                    \
      qDebug("QW:%p " _param, mgmt, __VA_ARGS__); \
    }                                             \
  } while (0)

#define QW_SCH_ELOG(param, ...) qError("QW:%p clientId:%" PRIx64 " " param, mgmt, clientId, __VA_ARGS__)
#define QW_SCH_DLOG(param, ...) qDebug("QW:%p clientId:%" PRIx64 " " param, mgmt, clientId, __VA_ARGS__)

#define QW_TASK_ELOG(param, ...) \
  qError("QID:0x%" PRIx64 ", SID:%" PRId64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d " param, qId, sId, cId, tId, eId, __VA_ARGS__)
#define QW_TASK_WLOG(param, ...) \
  qWarn("QID:0x%" PRIx64 ", SID:%" PRId64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d " param, qId, sId, cId, tId, eId, __VA_ARGS__)
#define QW_TASK_DLOG(param, ...) \
  qDebug("QID:0x%" PRIx64 ", SID:%" PRId64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d " param, qId, sId, cId, tId, eId, __VA_ARGS__)
#define QW_TASK_DLOGL(param, ...) \
  qDebugL("QID:0x%" PRIx64 ", SID:%" PRId64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d " param, qId, sId, cId, tId, eId, __VA_ARGS__)

#define QW_TASK_ELOG_E(param) \
  qError("QID:0x%" PRIx64 ", SID:%" PRId64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d " param, qId, sId, cId, tId, eId)
#define QW_TASK_WLOG_E(param) \
  qWarn("QID:0x%" PRIx64 ", SID:%" PRId64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d " param, qId, sId, cId, tId, eId)
#define QW_TASK_DLOG_E(param) \
  qDebug("QID:0x%" PRIx64 ", SID:%" PRId64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d " param, qId, sId, cId, tId, eId)

#define QW_SCH_TASK_ELOG(param, ...)                                                                               \
  qError("QW:%p, SID:%" PRId64 ", QID:0x%" PRIx64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d " param, mgmt, sId, \
         qId, cId, tId, eId, __VA_ARGS__)
#define QW_SCH_TASK_WLOG(param, ...)                                                                                   \
  qWarn("QW:%p, SID:%" PRId64 ", QID:0x%" PRIx64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d " param, mgmt, sId, qId, \
        cId, tId, eId, __VA_ARGS__)
#define QW_SCH_TASK_DLOG(param, ...)                                                                               \
  qDebug("QW:%p, SID:%" PRId64 ", QID:0x%" PRIx64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d " param, mgmt, sId, \
         qId, cId, tId, eId, __VA_ARGS__)

#define QW_LOCK_DEBUG(...)     \
  do {                         \
    if (gQWDebug.lockEnable) { \
      qDebug(__VA_ARGS__);     \
    }                          \
  } while (0)

#define TD_RWLATCH_WRITE_FLAG_COPY 0x40000000

#define QW_LOCK(type, _lock)                                                                       \
  do {                                                                                             \
    if (QW_READ == (type)) {                                                                       \
      if (atomic_load_32((_lock)) < 0) {                                                           \
        qError("invalid lock value before read lock");                                             \
        break;                                                                                     \
      }                                                                                            \
      QW_LOCK_DEBUG("QW RLOCK%p:%d, %s:%d B", (_lock), atomic_load_32(_lock), __FILE__, __LINE__); \
      taosRLockLatch(_lock);                                                                       \
      QW_LOCK_DEBUG("QW RLOCK%p:%d, %s:%d E", (_lock), atomic_load_32(_lock), __FILE__, __LINE__); \
      if (atomic_load_32((_lock)) <= 0) {                                                          \
        qError("invalid lock value after read lock");                                              \
        break;                                                                                     \
      }                                                                                            \
    } else {                                                                                       \
      if (atomic_load_32((_lock)) < 0) {                                                           \
        qError("invalid lock value before write lock");                                            \
        break;                                                                                     \
      }                                                                                            \
      QW_LOCK_DEBUG("QW WLOCK%p:%d, %s:%d B", (_lock), atomic_load_32(_lock), __FILE__, __LINE__); \
      taosWLockLatch(_lock);                                                                       \
      QW_LOCK_DEBUG("QW WLOCK%p:%d, %s:%d E", (_lock), atomic_load_32(_lock), __FILE__, __LINE__); \
      if (atomic_load_32((_lock)) != TD_RWLATCH_WRITE_FLAG_COPY) {                                 \
        qError("invalid lock value after write lock");                                             \
        break;                                                                                     \
      }                                                                                            \
    }                                                                                              \
  } while (0)


#if 0
#define QW_UNLOCK(type, _lock)                                                                      \
  do {                                                                                              \
    if (QW_READ == (type)) {                                                                        \
      if (atomic_load_32((_lock)) <= 0) {                                                           \
        qError("invalid lock value before read unlock");                                            \
        break;                                                                                      \
      }                                                                                             \
      QW_LOCK_DEBUG("QW RULOCK%p:%d, %s:%d B", (_lock), atomic_load_32(_lock), __FILE__, __LINE__); \
      taosRUnLockLatch(_lock);                                                                      \
      QW_LOCK_DEBUG("QW RULOCK%p:%d, %s:%d E", (_lock), atomic_load_32(_lock), __FILE__, __LINE__); \
      if (atomic_load_32((_lock)) < 0) {                                                            \
        qError("invalid lock value after read unlock");                                             \
        break;                                                                                      \
      }                                                                                             \
    } else {                                                                                        \
      if (atomic_load_32((_lock)) != TD_RWLATCH_WRITE_FLAG_COPY) {                                  \
        qError("invalid lock value before write unlock");                                           \
        break;                                                                                      \
      }                                                                                             \
      QW_LOCK_DEBUG("QW WULOCK%p:%d, %s:%d B", (_lock), atomic_load_32(_lock), __FILE__, __LINE__); \
      taosWUnLockLatch(_lock);                                                                      \
      QW_LOCK_DEBUG("QW WULOCK%p:%d, %s:%d E", (_lock), atomic_load_32(_lock), __FILE__, __LINE__); \
      if (atomic_load_32((_lock)) < 0) {                                                            \
        qError("invalid lock value after write unlock");                                            \
        break;                                                                                      \
      }                                                                                             \
    }                                                                                               \
  } while (0)
#else 
#define QW_UNLOCK(type, _lock)                                                                      \
  do {                                                                                              \
    if (QW_READ == (type)) {                                                                        \
      taosRUnLockLatch(_lock);                                                                      \
    } else {                                                                                        \
      taosWUnLockLatch(_lock);                                                                      \
    }                                                                                               \
  } while (0)
#endif

extern SQWorkerMgmt gQwMgmt;

static FORCE_INLINE SQWorker *qwAcquire(int64_t refId) {
  return (SQWorker *)taosAcquireRef(atomic_load_32(&gQwMgmt.qwRef), refId);
}
static FORCE_INLINE int32_t qwRelease(int64_t refId) { return taosReleaseRef(gQwMgmt.qwRef, refId); }

int32_t qwCtxRegPut(const void *id, int32_t len, int64_t refId);
void    qwCtxRegRemove(const void *id, int32_t len);
int32_t qwCtxRegGet(const void *id, int32_t len, int64_t *pRefId);

char   *qwPhaseStr(int32_t phase);
char   *qwBufStatusStr(int32_t bufStatus);
int32_t qwAcquireAddScheduler(SQWorker *mgmt, uint64_t clientId, int32_t rwType, SQWSchStatus **sch);
void    qwReleaseScheduler(int32_t rwType, SQWorker *mgmt);
int32_t qwAddTaskStatus(QW_FPARAMS_DEF, int32_t status);
int32_t qwAcquireTaskCtx(QW_FPARAMS_DEF, SQWTaskCtx **ctx);
int32_t qwGetTaskCtx(QW_FPARAMS_DEF, SQWTaskCtx **ctx);
int32_t qwAddAcquireTaskCtx(QW_FPARAMS_DEF, SQWTaskCtx **ctx);
void    qwReleaseTaskCtx(SQWorker *mgmt, void *ctx);
void    qwCloseTaskCorrelation(SQWorker *mgmt, SQWTaskCtx *ctx, int32_t code);
int32_t qwKillTaskHandle(SQWorker *mgmt, SQWTaskCtx *ctx, int32_t rspCode);
int32_t qwUpdateTaskStatus(QW_FPARAMS_DEF, int8_t status, bool dynamicTask);
int32_t qwDropTask(QW_FPARAMS_DEF);
int32_t qwSaveTbVersionInfo(qTaskInfo_t pTaskInfo, SQWTaskCtx *ctx);
int32_t qwOpenRef(void);
void    qwSetHbParam(int64_t refId, SQWHbParam **pParam);
int32_t qwUpdateTimeInQueue(SQWorker *mgmt, int64_t ts, EQueueType type);
int64_t qwGetTimeInQueue(SQWorker *mgmt, EQueueType type);
void    qwClearExpiredSch(SQWorker *mgmt, SArray *pExpiredSch);
int32_t qwAcquireScheduler(SQWorker *mgmt, uint64_t clientId, int32_t rwType, SQWSchStatus **sch);
void    qwFreeTaskCtx(QW_FPARAMS_DEF, SQWTaskCtx *ctx);
int32_t qwRegisterPendingShardFetch(SQWTaskCtx *ctx, const SQWPendingShardFetch *fetch, bool *duplicate);
int32_t qwGetPendingShardFetches(SQWTaskCtx *ctx, SArray **fetches);
int32_t qwRemovePendingShardFetch(SQWTaskCtx *ctx, int32_t outputShardId, uint64_t exchangeId,
                                  uint64_t outputShardVersion, SQWPendingShardFetch *fetch);
int32_t qwFailPendingShardFetches(QW_FPARAMS_DEF, SQWTaskCtx *ctx, int32_t code);
/*
 * The client fetch window: fetches beyond the one already owned by the task context wait here in
 * arrival order. Registration fails with TSDB_CODE_QRY_DUPLICATED_OPERATION when the window is
 * full, which the caller answers with that code instead of parking the fetch.
 */
int32_t qwRegisterPendingClientFetch(SQWTaskCtx *ctx, const SQWPendingClientFetch *fetch);
int32_t qwPopPendingClientFetch(SQWTaskCtx *ctx, SQWPendingClientFetch *fetch);
int32_t qwPendingClientFetchCount(SQWTaskCtx *ctx);
/* Answer every queued client fetch: `queryEnd` sends a completed empty response (the stream is
 * over), otherwise `code` reports why the fetch will never be served. */
int32_t qwFailPendingClientFetches(QW_FPARAMS_DEF, SQWTaskCtx *ctx, int32_t code, bool queryEnd);
int32_t qwHandleTaskComplete(QW_FPARAMS_DEF, SQWTaskCtx *ctx);
int32_t qwCompleteNodeLocalMergeMember(SQWTaskCtx *ctx);
void    qwFailNodeLocalMergeMember(SQWTaskCtx *ctx, int32_t code);
/*
 * Preprocess one block produced by a block-transferring execution and put what survives into the
 * sink. `direct` says the executor handed the block over (transfer path); false means the block is
 * still in the executor's result list and is detached before the put (legacy callers/tests).
 * `*more` is false when the sink asked to stop or the pre-reducer reached a decisive row.
 */
int32_t qwProcessLocalBlock(SQWTaskCtx* ctx, SSDataBlock* input, bool direct, bool* more);
int32_t qwExecTask(QW_FPARAMS_DEF, SQWTaskCtx *ctx, bool *queryStop, bool processOneBlock);
int32_t qwExecParaTask(QW_FPARAMS_DEF, SQWTaskCtx *ctx, int32_t paraId, bool *queryStop, bool processOneBlock);
/* Allocate a unique generation for a newly added para context. */
uint64_t qwAllocateParaGeneration(SQWTaskCtx* ctx);
int32_t qwPrepareInitialParaQueries(QW_FPARAMS_DEF, SQWTaskCtx *ctx, SRpcHandleInfo *pConn);
int32_t qwPublishInitialParaQueries(QW_FPARAMS_DEF, SQWTaskCtx *ctx);
int32_t qwApplyParaSetUpdate(QW_FPARAMS_DEF, SQWTaskCtx* ctx, const SQWParaSetUpdate* pUpdate);
int32_t qwAdjustUnstartedParas(QW_FPARAMS_DEF, SQWTaskCtx* ctx, const SArray* pNewInputShards);
int32_t qwAcquirePreprocessSnapshot(SQWorker* mgmt, SQWTaskCtx* ctx, const void* pTableList);
int32_t qwValidatePreprocessSnapshot(const SQWorker* mgmt, const SQWTaskCtx* ctx);
/**
 * Consume a queued CQUERY for a retired para. The caller must hold pPara->lock.
 * The message is discarded in FIFO order because its queue may be worker-owned.
 */
void    qwDiscardRetiredParaCQueryLocked(SQWParaCtx *pPara);
void    qwReleaseParaLeases(SQWorker* mgmt, uint64_t queryId, int32_t leaseCount);
int32_t qwReserveParaAdmission(SQWorker* mgmt, uint64_t queryId, int32_t requested, bool force, int32_t* pGranted);
void    qwReleaseParaAdmission(SQWorker* mgmt, uint64_t queryId, int32_t leaseCount);
int32_t qwResizeParaAdmission(SQWorker* mgmt, uint64_t queryId, int32_t oldCount, int32_t newCount, bool force,
                              int32_t* pGranted);
int32_t qwBuildTimeRangeShards(const SParaTimeRange* pRange, int32_t paraCount, SArray** ppShards);
/* Contiguous closed hash intervals over [0, UINT64_MAX], one SQueryParaReq per shard. */
int32_t qwBuildBlockHashShards(int32_t paraCount, uint64_t tableListVersion, SArray** ppShards);
int32_t qwApplyExplainParaSetUpdate(SQWTaskCtx* ctx, const SQWExplainParaSetUpdate* pUpdate);
int32_t qwRetireExplainPara(SQWTaskCtx* ctx, int32_t paraId, uint64_t generation);

void    qwDbgDumpJobsInfo(void);
void    qwDbgDumpMgmtInfo(SQWorker *mgmt);
int32_t qwDbgValidateStatus(QW_FPARAMS_DEF, int8_t oriStatus, int8_t newStatus, bool *ignore, bool dynamicTask);
int32_t qwDbgBuildAndSendRedirectRsp(int32_t rspType, SRpcHandleInfo *pConn, int32_t code, SEpSet *pEpSet);
int32_t qwAddTaskCtx(QW_FPARAMS_DEF);
void    qwDbgSimulateRedirect(SQWMsg *qwMsg, SQWTaskCtx *ctx, bool *rsped);
void    qwDbgSimulateSleep(void);
void    qwDbgSimulateDead(QW_FPARAMS_DEF, SQWTaskCtx *ctx, bool *rsped);
int32_t qwSendExplainResponse(QW_FPARAMS_DEF, SQWTaskCtx *ctx);
int32_t qwInitQueryPool(void);
void    qwDestroyJobInfo(void* job);
bool    qwStopTask(QW_FPARAMS_DEF, SQWTaskCtx    *ctx, bool forceStop, int32_t errCode);
/* Caller holds ctx->lock and refCount is zero: release what a deferred retire left behind. */
void    qwFinishDeferredParaTeardown(QW_FPARAMS_DEF, SQWTaskCtx *ctx);
void    qwStopAllTasks(SQWorker *mgmt);
void    qwChkDropTimeoutQuery(SQWorker *mgmt, int32_t currTs);
bool    qwRetireJob(SQWJobInfo* pJob);
void    qwDestroySession(QW_FPARAMS_DEF, SQWJobInfo *pJobInfo, void* session, bool needRemoveHashKey);
int32_t qwInitSession(QW_FPARAMS_DEF, SQWTaskCtx *ctx, void** ppSession);
void    qwFreeTaskHandle(SQWTaskCtx *ctx);
/* Same, for a caller that already holds ctx->blockReturnLock for write. */
void    qwFreeTaskHandleLocked(SQWTaskCtx *ctx);
void    qwFreeSinkHandle(SQWTaskCtx *ctx);
int32_t qwChkSaveSubQFetchRsp(QW_FPARAMS_DEF, SQWTaskCtx *ctx, void* rsp, int32_t dataLen, int32_t code, bool queryEnd);
int32_t qwCloneSubQRsp(QW_FPARAMS_DEF, SQWTaskCtx *ctx, void** ppRes, int32_t* dataLen, bool* toFetch, SQWRspItem* pItem);
int32_t qwCqFetchBegin(SQWTaskCtx *ctx, const SResFetchReq *req, const SRpcHandleInfo *conn,
                       EQWCqFetchAction *action, void **ppRsp, int32_t *pDataLen);
int32_t qwCqFetchComplete(SQWTaskCtx *ctx, uint64_t seq, void *rsp, int32_t dataLen, bool complete,
                          void **ppRsp, int32_t *pDataLen, SRpcHandleInfo *pReplyConn);
int32_t qwCqFetchAbort(SQWTaskCtx *ctx, uint64_t seq, SRpcHandleInfo *pReplyConn);
void    qwCqFetchClearCache(SQWTaskCtx *ctx);
int32_t qwHandleCqFetchError(SQWTaskCtx *ctx, SQWMsg *qwMsg, int32_t code, uint64_t seq);
int32_t grantCheckQuery(uint32_t tsGrantVal, const SSubplan *pSubplan);

#ifdef __cplusplus
}
#endif

#endif /*_TD_QWORKER_INT_H_*/

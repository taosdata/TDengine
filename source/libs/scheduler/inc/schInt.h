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

#ifndef _TD_SCHEDULER_INT_H_
#define _TD_SCHEDULER_INT_H_

#ifdef __cplusplus
extern "C" {
#endif

#include "command.h"
#include "os.h"
#include "planner.h"
#include "scheduler.h"
#include "schPhase.h"
#include "tarray.h"
#include "thash.h"
#include "trpc.h"
#include "ttimer.h"

enum {
  SCH_READ = 1,
  SCH_WRITE,
};

enum {
  SCH_EXEC_CB = 1,
  SCH_FETCH_CB,
};

typedef enum {
  SCH_OP_NULL = 0,
  SCH_OP_EXEC,
  SCH_OP_FETCH,
  SCH_OP_GET_STATUS,
} SCH_OP_TYPE;

typedef enum {
  SCH_LOAD_SEQ = 1,
  SCH_RANDOM,
  SCH_ALL,
} SCH_POLICY;

#define SCHEDULE_DEFAULT_MAX_JOB_NUM  1000
#define SCHEDULE_DEFAULT_MAX_TASK_NUM 1000
#define SCHEDULE_DEFAULT_POLICY       SCH_LOAD_SEQ
#define SCHEDULE_DEFAULT_MAX_NODE_NUM 20

#define SCH_DEFAULT_TASK_TIMEOUT_USEC 30000000
#define SCH_MAX_TASK_TIMEOUT_USEC     300000000
#define SCH_MIN_AYSNC_EXEC_NUM        3
#define SCH_DEFAULT_RETRY_TOTAL_ROUND 3
#define SCH_DEFAULT_TASK_CAPACITY_NUM 1000

typedef struct SSchDebug {
  bool lockEnable;
  bool apiEnable;
} SSchDebug;

typedef struct SSchTrans {
  void   *pTrans;
  void   *pHandle;
  int64_t pHandleId;
} SSchTrans;

typedef struct SSchHbTrans {
  SRWLatch  lock;
  int64_t   taskNum;
  SRpcCtx   rpcCtx;
  SSchTrans trans;
} SSchHbTrans;

typedef struct SSchApiStat {
#if defined(WINDOWS) || defined(_TD_DARWIN_64)
  size_t avoidCompilationErrors;
#endif

} SSchApiStat;

typedef struct SSchRuntimeStat {
#if defined(WINDOWS) || defined(_TD_DARWIN_64)
  size_t avoidCompilationErrors;
#endif
  int64_t hbConnNotFound;
} SSchRuntimeStat;

typedef struct SSchJobStat {
#if defined(WINDOWS) || defined(_TD_DARWIN_64)
  size_t avoidCompilationErrors;
#endif

} SSchJobStat;

typedef struct SSchStat {
  SSchApiStat     api;
  SSchRuntimeStat runtime;
  SSchJobStat     job;
} SSchStat;

typedef struct SSchResInfo {
  SExecResult     *execRes;
  void           **fetchRes;
  schedulerExecFp  execFp;
  schedulerFetchFp fetchFp;
  void            *cbParam;
  void            *pRequest;  // Add pointer to request object for phase tracking
} SSchResInfo;

typedef struct SQWFetchWait {
  schedulerFetchFp fetchFp;
  void*            cbParam;
  void**           pFetchRes;
  /* Identity of the request this wait was sent for; 0 until the transport returned it. */
  int64_t          reqId;
  /* Position of the fetch source the request was sent to, -1 when the job has a single stream.
   * The answer names its stream through this, so a source's end marker is not mistaken for the
   * end of the whole result. */
  int32_t          sourceIdx;
  /* Response parked here until every earlier wait has been delivered, so blocks keep their
   * stream order no matter which connection or thread produced the response. */
  void*            rsp;
  int32_t          rspCode;
  int8_t           rspRpcOwned;
  /* The request has an answer, successful or not. A failed answer carries no rsp, so readiness
   * cannot be judged from rsp alone -- without this a request the transport failed would leave
   * the delivery waiting on it forever. */
  bool             resolved;
} SQWFetchWait;

typedef struct SSchOpEvent {
  SCH_OP_TYPE    type;
  bool           begin;
  SSchedulerReq *pReq;
} SSchOpEvent;

typedef int32_t (*schStatusEnterFp)(void *pHandle, void *pParam);
typedef int32_t (*schStatusLeaveFp)(void *pHandle, void *pParam);
typedef int32_t (*schStatusEventFp)(void *pHandle, void *pParam, void *pEvent);

typedef struct SSchStatusFps {
  EJobTaskType     status;
  schStatusEnterFp enterFp;
  schStatusLeaveFp leaveFp;
  schStatusEventFp eventFp;
} SSchStatusFps;

typedef struct SSchedulerCfg {
  uint32_t   maxJobNum;
  int64_t    maxNodeTableNum;
  SCH_POLICY schPolicy;
  bool       enableReSchedule;
} SSchedulerCfg;

typedef struct SSchedulerMgmt {
  uint64_t      clientId;  // unique clientId
  uint64_t      taskId;    // sequential taksId
  uint64_t      seriesId; // sequential seriesId
  SSchedulerCfg cfg;
  bool          exit;
  int32_t       jobRef;
  int32_t       jobNum;
  void         *timer;
  SRWLatch      hbLock;
  SHashObj     *hbConnections;
  void         *queryMgmt;
  SSchStat      stat;
} SSchedulerMgmt;

typedef struct SSchCallbackParamHeader {
  bool isHbParam;
} SSchCallbackParamHeader;

typedef struct SSchTaskCallbackParam {
  SSchCallbackParamHeader head;
  uint64_t                queryId;
  uint64_t                seriesId;
  int64_t                 refId;
  uint64_t                clientId;
  uint64_t                taskId;
  int32_t                 subJobId;
  int32_t                 execId;
  int32_t                 notifyType;
  uint64_t                fenceGeneration;
  void                   *pTrans;
} SSchTaskCallbackParam;

/* Borrowed only for synchronous task-notify serialization. */
typedef struct {
  ETaskNotifyType type;
  uint64_t        paraSetVersion;
  const SArray   *pNewInputShards;  // SArray<SQueryParaReq>
  const SArray   *pRetireParaIds;   // SArray<int32_t>
} SSchTaskNotifyParam;

typedef struct SSchHbCallbackParam {
  SSchCallbackParamHeader head;
  SQueryNodeEpId          nodeEpId;
  void                   *pTrans;
} SSchHbCallbackParam;

typedef struct SSchFlowControl {
  SRWLatch lock;
  bool     sorted;
  int64_t  tableNumSum;
  uint32_t execTaskNum;
  SArray  *taskList;  // Element is SSchFlowTask.
} SSchFlowControl;

typedef struct SSchFlowTask {
  int32_t subJobId;  // -1 denotes the main job.
  struct SSchTask* pTask;
  uint64_t seriesId;
  int32_t execId;
  uint64_t launchSequence;
} SSchFlowTask;

typedef struct SSchNodeInfo {
  SQueryNodeAddr addr;
  void          *handle;
  bool           dropSent;
} SSchNodeInfo;

typedef struct SSchLevel {
  int32_t  level;
  int8_t   status;
  SRWLatch lock;
  int32_t  taskFailed;
  int32_t  taskSucceed;
  int32_t  taskNum;
  int32_t  taskLaunchedNum;
  int32_t  taskExecDoneNum;
  SArray  *subTasks;  // Element is SSchTask
} SSchLevel;

typedef struct SSchTaskProfile {
  int64_t startTs;
  SArray *execTime;
  int64_t waitTime;
  int64_t endTs;
} SSchTaskProfile;

typedef struct SSchRedirectCtx {
  int32_t redirectDelayMs;
  bool    inRedirect;
  int64_t startTs;
} SSchRedirectCtx;

typedef struct SSchTimerParam {
  int8_t   exit;
  int64_t  rId;
  uint64_t queryId;
  uint64_t taskId;
  int32_t  subJobId;
} SSchTimerParam;

typedef struct SSchPlanBodyCache {
  char    *body;
  int32_t  len;
} SSchPlanBodyCache;

typedef struct SSchTask {
  uint64_t        clientId;        // current client id
  uint64_t        taskId;          // task id
  uint64_t        seriesId;
  uint64_t        failedSeriesId;
  SRWLatch        lock;            // task reentrant lock
  int32_t         maxExecTimes;    // task max exec times
  int32_t         maxRetryTimes;   // task max retry times
  int32_t         retryTimes;      // task retry times
  int32_t         delayExecMs;     // task execution delay time
  tmr_h           delayTimer;      // task delay execution timer
  SSchRedirectCtx redirectCtx;     // task redirect context
  bool            waitRetry;       // wait for retry
  int8_t          outputPublished;  // This attempt's output is visible to a parent task or to FETCH.
  bool            waitingSubquery;  // Protected by the parent subJobLock.
  int32_t         nextSubqueryDep;   // Next input to check when the current producer finishes.
  int8_t          flowQueued;
  int8_t          flowQuotaHeld;
  SEp             flowEp;
  int32_t         flowTableNum;
  uint64_t        launchSequence;
  int32_t         execId;          // task current execute index
  int32_t         failedExecId;    // last failed task execute index
  SSchLevel      *level;           // level
  SRWLatch        planLock;        // task update plan lock
  const SSubplanTarget *target;   // Borrowed from plan for the lifetime of the job.
  SSchPlanBodyCache *cachedBody;  // Stable job-owned slot shared by sibling tasks.
  SSubplan       *localPlan;
  SSubplan       *plan;            // subplan
  SArray         *pOutputShards;  // runtime output shard descriptors
  uint64_t        outputShardVersion;
  bool            queryRspAccepted;
  int32_t         pendingNotifyType;
  uint64_t        pendingNotifyGeneration;
  uint64_t        runtimeParaSetVersion;
  int32_t         runtimeParaSetExecId;
  char           *msg;             // operator tree
  int32_t         msgLen;          // msg length
  int8_t          status;          // task status
  int32_t         lastMsgType;     // last sent msg type
  int64_t         timeoutUsec;     // task timeout useconds before reschedule
  SQueryNodeAddr  succeedAddr;     // task executed success node address
  int32_t         candidateIdx;    // current try condidation index
  SArray         *candidateAddrs;  // condidate node addresses, element is SQueryNodeAddr
  SHashObj       *execNodes;       // all tried node for current task, element is SSchNodeInfo
  SSchTaskProfile profile;         // task execution profile
  int32_t         childReady;      // child task ready number
  SArray         *children;        // the datasource tasks,from which to fetch the result, element is SQueryTask*
  SArray         *parents;         // the data destination tasks, get data from current task, element is SQueryTask*
  void           *handle;          // task send handle
  bool            registerdHb;     // registered in hb
  int64_t         cqStartupId;     // Target qworker startup identity for CQ dispatch.
  uint64_t        cqFetchSeq;      // Monotonic CQ result fetch sequence.
  SSchTimerParam  delayLaunchPar; 
} SSchTask;

/* One level-0 task whose result the client fetches. A plan with a single root task (the merge
 * exchange the planner keeps) has one source and behaves exactly like the single-stream fetch;
 * a stable scan fetched from every vgroup has one source per vgroup task and the client's
 * requests are spread over the open ones. */
typedef struct SQWFetchSource {
  SSchTask* pTask;
  int32_t   outputShardId;       /* >= 0 when this source fetches one published output shard */
  uint64_t  outputShardVersion;
  int32_t   inFlight;            /* outstanding fetch requests sent to this source */
  bool      hasShard;
  bool      open;  /* the task has not returned its stream end yet */
} SQWFetchSource;

static inline int32_t schTaskGetSubplanId(const SSchTask *task) {
  return task->target ? task->target->subplanId : task->plan->id.subplanId;
}

static inline const SQueryNodeAddr *schTaskGetExecNode(const SSchTask *task) {
  return task->target ? &task->target->execNode : &task->plan->execNode;
}

static inline int32_t schTaskGetTableNum(const SSchTask *task) {
  return task->target ? task->target->execNodeStat.tableNum : task->plan->execNodeStat.tableNum;
}


typedef enum {
  JOB_TYPE_INSERT = 0x01,
  JOB_TYPE_QUERY  = 0x02,
  JOB_TYPE_HQUERY = 0x04,  // high-priority query is also a query.
} EJobType;

typedef struct SSchJobAttr {
  EExplainMode explainMode;
  EJobType     type;  // job type
  /* The plan runs parallel execution (auto-enable or an effective PARA_CONTROL hint). The
   * windowed, pipelined fetch machinery is a parallel-execution feature; a serial plan keeps
   * the legacy one-fetch-at-a-time pipeline regardless of what the client requested. */
  bool         paraExecution;
  bool         needFetch;
  /* The unit's answer depends on the order of the result stream (ORDER BY or an absorbed sort):
   * fetch requests stay on their stream's connection and answers are delivered in wait order. */
  bool         keepResultOrder;
  bool         needFlowCtrl;
  bool         localExec;
  bool         inlineTaskLaunch;
} SSchJobAttr;

typedef struct {
  int32_t  op;
  SRWLatch lock;
  bool     syncReq;
} SSchOpStatus;

typedef struct SSchMainResult {
  SSchTask* task;
  uint64_t  seriesId;
  int32_t   execId;
} SSchMainResult;

typedef struct SSchJob {
  SHashObj        *planBodyCache;
  SRWLatch         planBodyCacheLock;
  int64_t          refId;
  uint64_t         queryId;
  uint64_t         seriesId;
  SSchJobAttr      attr;
  int8_t          execDispatched;
  void*            parent;
  int32_t          subJobId;
  int32_t          subJobExecIdx;
  int32_t          subJobDoneNum;
  bool             concurrentSubJobs;
  bool             earlyMainTasks;
  SSchMainResult   pendingMainResult;
  uint64_t         invalidatedMainSeries;  // Protected by subJobLock.
  SArray*          waitingMainTasks;  // SSchFlowTask snapshots awaiting this producer.
  SRWLatch         subJobLock;
  int32_t          pendingDependencies;
  SArray*          dependentJobs;  // Owned int32_t child job indices.
  bool             subJobStarted;
  bool             resultReady;
  bool             subJobRestarting;
  uint64_t         launchedSeriesId;
  int8_t           stopScheduled;
  SRWLatch         flowLock;
  int32_t          levelNum;
  int32_t          taskNum;
  SRequestConnInfo conn;
  SArray          *subJobs;
  SArray          *nodeList;  // qnode/vnode list, SArray<SQueryNodeLoad>
  SArray          *levels;    // starting from 0. SArray<SSchLevel>
  SQueryPlan      *pDag;
  int64_t          allocatorRefId;

  SArray   *dataSrcTasks;  // SArray<SQueryTask*>
  int32_t   levelIdx;
  SEpSet    dataSrcEps;
  SHashObj *taskList;
  SHashObj *execTasks;  // executing and executed tasks, key:taskid, value:SQueryTask*
  struct SSchTaskCtx *inlineFlowTasks;  // Protected by flowLock.
  SHashObj *flowCtrl;   // key is ep, element is SSchFlowControl

  SExplainCtx         *explainCtx;
  int8_t               status;
  int8_t               inRetry;
  SRWLatch             localMergeFenceLock;
  SRWLatch             localMergeContractLock;
  tsem_t               localMergeFenceSem;
  int32_t              localMergeFencePending;
  int32_t              localMergeFenceCode;
  int32_t              localMergeFenceFunctionId;
  uint64_t             localMergeFenceGeneration;
  uint64_t             localMergeFencePreparedSeries;
  int32_t              localMergeFencePreparedFunctionId;
  bool                 localMergeFenceActive;
  bool                 localMergeFenceSemInit;
  SQueryNodeAddr       resNode;
  tsem_t               rspSem;
  SSchOpStatus         opStatus;
  schedulerChkKillFp   chkKillFp;
  void                *chkKillParam;
  SSchTask            *fetchTask;
  int32_t              errCode;
  int32_t              redirectCode;
  SRWLatch             resLock;
  SExecResult          execRes;
  void                *fetchRes;  // TODO free it or not
  bool                 fetched;
  int8_t               cqFetchInvalidated;
  int64_t              cqAcceptedSeq;
  int64_t              cqDeliveredSeq;
  // A transient failure of one batch is reported to the caller without stopping the job, so the
  // next poll retries the same fetch sequence. The value is consumed by schDumpJobFetchRes().
  int32_t              cqFetchRetryCode;
  int8_t               cqCompletedAccepted;
  bool                 noMoreRetry;
  int64_t              resNumOfRows;  // from int32_t to int64_t
  // Objects touched by a bulk DDL, accumulated across per-vgroup responses. Surfaced via
  // SExecResult::numTouchedObjects for the client's per-object txn DDL accounting.
  int32_t              resNumTouchedObjects;
  SSchResInfo          userRes;
  SArray              *pFetchWaits;
  int8_t               fetchResRpcOwned;
  int32_t              fetchWindow;
  /* Multi-root fetch state. pFetchSources is NULL for every job whose result is one task and
   * then none of it is used; a job whose level 0 carries several result tasks registers each one
   * here as it succeeds and spreads the client's requests over the open sources. */
  SArray              *pFetchSources;      // SQWFetchSource
  int32_t              fetchSourceTotal;   /* level-0 tasks that will each end one stream */
  int32_t              fetchSourceClosed;
  int32_t              fetchSourceCursor;
  int32_t              fetchPendingSourceIdx; /* source named by the next request, -1 if none */
  int32_t              fetchLegacySourceIdx;  /* source of a synchronous/legacy fetch, -1 if none */
  SRWLatch             fetchSrcLock;
  /* Set when the stream-end answer has been handed to the consumer. From then on a newly issued
   * fetch cannot be answered with data any more (all data responses precede the end in the wait
   * order); it is answered with a completed marker directly so no request is left unanswered and
   * no data can be appended behind the end. */
  bool                 fetchEndDelivered;
  /* Serialises "append the wait, send its request, tag the wait with the request identity" so
   * the wait order and the send order can never disagree. */
  TdThreadMutex        fetchBeginLock;
  /* Serialises ordered delivery of parked responses across response threads. The delivering
   * thread releases this mutex before invoking a user callback; fetchDeliverDepth/owner keep a
   * single deliverer serialised without holding the mutex across the callback (which may drop
   * the job and thus re-enter the scheduler). */
  TdThreadMutex        fetchDeliverLock;
  TdThreadCond         fetchDeliverCond;
  int32_t              fetchDeliverDepth;
  int32_t              fetchDeliverWaiters;
  int64_t              fetchDeliverOwner;
  void (*cbParamFreeFp)(void*);
  char                *sql;
  SQueryProfileSummary summary;
  int8_t               source;
  int8_t               secureDelete;
  void                *pWorkerCb;
  // Query phase pair and its seqlock guard. These four fields describe one
  // logical snapshot: (execPhase, phaseStartTime) is published under
  // phaseWriteLock, while phaseSeq is odd when a writer updates the pair and
  // even when it is stable. Readers use schReadJobPhase() so show queries
  // never pair a new phase with the previous stage's start time.
  //
  // Do NOT write execPhase/phaseStartTime directly. Every update must go
  // through schPublishJobPhase(), schPublishJobPhaseIfChanged() or
  // schCasJobPhase() in schJob.c, otherwise the seqlock snapshot is broken.
  // Plain int32_t is intentional (same as the other atomic lock words in this
  // codebase, e.g. gConvLock): the atomic API takes int32_t volatile *, and
  // qualifier addition on the way in is a valid conversion, so no cast or
  // volatile field is needed.
  int32_t              execPhase;      // Add phase tracking for query execution
  int64_t              phaseStartTime; // When current phase started (ms)
  int32_t              phaseWriteLock;
  int32_t              phaseSeq;       // odd while a phase writer updates the pair
  int64_t              txnId;          // batch meta txn ID for same-txn visibility
  int8_t               firstDayOfWeek; /* 0-6, resolved by client before dispatch */
  int8_t               cqMode;
  int8_t               cqVersion;
  SCorrelationExecution correlation;
  SArray              *pCorrelationParamDefs;
  SArray              *pCorrelationParamValues;
  char                *pCorrelationTemplates;
  uint32_t             correlationTemplatesLen;
  char                *pCorrelationTimeInit;
  uint32_t             correlationTimeInitLen;
  SArray              *pExternalSubquerySources;  // Owned SDownstreamSourceNode* entries on the parent job.
} SSchJob;

typedef struct SSchTaskCtx {
  int64_t   jobRid;
  int32_t   subJobId;
  SSchTask *pTask;
  bool      lockTask;
  struct SSchTaskCtx *nextInline;
  SSchJob*  pParent;  // Owns a job reference until launch returns.
  uint64_t  seriesId;
  int32_t   execId;
  uint64_t  launchSequence;
} SSchTaskCtx;

extern SSchedulerMgmt schMgmt;

#define SCH_GET_TASK_CAPACITY(_n) ((_n) > SCH_DEFAULT_TASK_CAPACITY_NUM ? SCH_DEFAULT_TASK_CAPACITY_NUM : (_n))

// Job phase tracking. All writers publish the (phase, startTime) pair through
// these helpers, which serialize on phaseWriteLock and use a seqlock sequence
// so readers never observe a torn pair. A phase transition is a few atomics,
// so the bounded read retry is normally not consumed.
#define SCH_PHASE_READ_RETRY_TIMES 16
// Writer-lock waits beyond this many attempts are reported and back off from
// 1ms to 10ms sleeps: the critical section only performs atomics, so a longer
// wait means the holder was preempted rather than blocked.
#define SCH_PHASE_LOCK_SPIN_TIMES 1000
// Resampled CAS attempts when promoting a parent out of its subjob execution
// phase. The sample and the CAS are not atomic, so a concurrent move inside
// the execute main phase is retried instead of leaving the parent stuck on an
// intermediate execute sub-phase.
#define SCH_PHASE_PROMOTE_RETRY_TIMES 4

void schPublishJobPhase(SSchJob *pJob, int32_t phase);
void schPublishJobPhaseIfChanged(SSchJob *pJob, int32_t newPhase, bool keepTime);
bool schCasJobPhase(SSchJob *pJob, int32_t expected, int32_t newPhase, bool keepTime);
void schReadJobPhase(SSchJob *pJob, int32_t *pPhase, int64_t *pStartTime);

#define SCH_SET_JOB_PHASE(_job, _phase) schPublishJobPhase((_job), (_phase))
#define SCH_UPDATE_JOB_PHASE_IF_CHANGED(_job, _newPhase) \
  schPublishJobPhaseIfChanged((_job), (_newPhase), false)

#define SCH_GET_JOB_PHASE(_job) atomic_load_32(&(_job)->execPhase)
#define SCH_GET_JOB_PHASE_START_TIME(_job) atomic_load_64(&(_job)->phaseStartTime)

#define SCH_TASK_TIMEOUT(_task) \
  ((taosGetTimestampUs() - *(int64_t *)taosArrayGet((_task)->profile.execTime, (_task)->execId)) > (_task)->timeoutUsec)

#define SCH_TASK_READY_FOR_LAUNCH(readyNum, task) ((readyNum) >= taosArrayGetSize((task)->children))

#define SCH_LOCK_TASK(_task)   SCH_LOCK(SCH_WRITE, &(_task)->lock)
#define SCH_UNLOCK_TASK(_task) SCH_UNLOCK(SCH_WRITE, &(_task)->lock)

#define SCH_CLIENT_ID(_task) ((_task) ? (_task)->clientId : -1)
#define SCH_TASK_ID(_task)   ((_task) ? (_task)->taskId : -1)
#define SCH_TASK_EID(_task)  ((_task) ? (_task)->execId : -1)

#define SCH_IS_DATA_BIND_QRY_TASK(task) ((task)->plan->subplanType == SUBPLAN_TYPE_SCAN)
#define SCH_IS_DATA_BIND_PLAN(_plan) \
  (((_plan)->subplanType == SUBPLAN_TYPE_SCAN) || ((_plan)->subplanType == SUBPLAN_TYPE_MODIFY))
#define SCH_IS_DATA_BIND_TASK(task)   SCH_IS_DATA_BIND_PLAN((task)->plan)
#define SCH_IS_LEAF_TASK(_job, _task) (((_task)->level->level + 1) == (_job)->levelNum)
#define SCH_IS_DATA_MERGE_TASK(task)  (!SCH_IS_DATA_BIND_TASK(task))
#define SCH_IS_LOCAL_EXEC_TASK(_job, _task)                                          \
  ((_job)->attr.localExec && SCH_IS_QUERY_JOB(_job) && (!SCH_IS_INSERT_JOB(_job)) && \
   (!SCH_IS_DATA_BIND_QRY_TASK(_task)))
#define SCH_IS_ROOT_TASK(_task) (0 == (_task)->level->level)   

#define SCH_IS_PARENT_JOB(job) (NULL == (job)->parent) 
#define SCH_IS_SUBQ_JOB(job) ((job)->subJobId >= 0) 
#define SCH_JOB_GOT_SUB_JOBS(job) (NULL != (job)->subJobs && taosArrayGetSize((job)->subJobs) > 0)
#define SCH_SUB_JOBS_EXEC_FINISHED(job, dn) ((dn) == (job)->subJobs->size)

#define SCH_UPDATE_REDIRECT_CODE(job, _code) (void)atomic_val_compare_exchange_32(&((job)->redirectCode), 0, _code)
#define SCH_GET_REDIRECT_CODE(job, _code) \
  (((!NO_RET_REDIRECT_ERROR(_code)) || (job)->redirectCode == 0) ? (_code) : (job)->redirectCode)

#define SCH_SET_TASK_STATUS(task, st) atomic_store_8(&(task)->status, st)
#define SCH_GET_TASK_STATUS(task)     atomic_load_8(&(task)->status)
#define SCH_GET_TASK_STATUS_STR(task) jobTaskStatusStr(SCH_GET_TASK_STATUS(task))

#define SCH_TASK_ALREADY_LAUNCHED(task) (SCH_GET_TASK_STATUS(task) >= JOB_TASK_STATUS_EXEC)
#define SCH_TASK_EXEC_DONE(task)        (SCH_GET_TASK_STATUS(task) >= JOB_TASK_STATUS_PART_SUCC)

#define SCH_GET_TASK_HANDLE(_task)          ((_task) ? (_task)->handle : NULL)
#define SCH_SET_TASK_HANDLE(_task, _handle) ((_task)->handle = (_handle))

#define SCH_SET_JOB_STATUS(job, st) atomic_store_8(&(job)->status, st)
#define SCH_GET_JOB_STATUS(job)     atomic_load_8(&(job)->status)
#define SCH_GET_JOB_STATUS_STR(job) jobTaskStatusStr(SCH_GET_JOB_STATUS(job))

#define SCH_JOB_EXPLAIN_CTX(job) ((job)->parent ? ((SSchJob*)(job)->parent)->explainCtx : (job)->explainCtx)
static inline ESubQueryType schExchangeChildPreprocType(const SSchJob* job, const SSchTask* task) {
  if (SCH_IS_PARENT_JOB(job) || SCH_IS_ROOT_TASK(task) || !task->plan->localBlockExchange) return E_SUB_QUERY_NOT_SET;
  return task->plan->localPreprocSubQType;
}

#define SCH_PARENT_JOB(job) (SCH_IS_PARENT_JOB(job) ? (job) : (SSchJob*)job->parent)

#define SCH_JOB_IN_SYNC_OP(job) ((job)->opStatus.op && (job)->opStatus.syncReq)
#define SCH_JOB_IN_ASYNC_EXEC_OP(job)                                                                \
  ((SCH_OP_EXEC == atomic_val_compare_exchange_32(&(job)->opStatus.op, SCH_OP_EXEC, SCH_OP_NULL)) && \
   (!(job)->opStatus.syncReq))
#define SCH_JOB_IN_ASYNC_FETCH_OP(job)                                                                 \
  ((SCH_OP_FETCH == atomic_val_compare_exchange_32(&(job)->opStatus.op, SCH_OP_FETCH, SCH_OP_NULL)) && \
   (!(job)->opStatus.syncReq))

#define SCH_SET_JOB_NEED_FLOW_CTRL(_job) (_job)->attr.needFlowCtrl = true
#define SCH_JOB_NEED_FLOW_CTRL(_job)     ((_job)->attr.needFlowCtrl)
#define SCH_TASK_NEED_FLOW_CTRL(_job, _task) \
  (SCH_IS_DATA_BIND_QRY_TASK(_task) && SCH_JOB_NEED_FLOW_CTRL(_job) && SCH_IS_LEVEL_UNFINISHED((_task)->level))
#define SCH_FETCH_TYPE(_pSrcTask)      (SCH_IS_DATA_BIND_QRY_TASK(_pSrcTask) ? TDMT_SCH_FETCH : TDMT_SCH_MERGE_FETCH)
#define SCH_FETCH_MSG_TYPE(_pJob, _pSrcTask) \
  ((_pJob)->cqMode == CQ_QUERY_MODE_DISPATCH ? TDMT_SCH_CQ_FETCH : SCH_FETCH_TYPE(_pSrcTask))
#define SCH_TASK_NEED_FETCH(_task)     ((_task)->plan->subplanType != SUBPLAN_TYPE_MODIFY)
#define SCH_MULTI_LEVEL_LAUNCHED(_job) ((_job)->levelIdx != ((_job)->levelNum - 1))

void schSetJobType(SSchJob* pJob, ESubplanType type);

#define SCH_IS_QUERY_JOB(_job)   (((_job)->attr.type & JOB_TYPE_QUERY) != 0 || (((_job)->attr.type & JOB_TYPE_HQUERY) != 0))
#define SCH_IS_INSERT_JOB(_job)  (((_job)->attr.type & JOB_TYPE_INSERT) != 0)
#define SCH_JOB_NEED_FETCH(_job) ((_job)->attr.needFetch)
#define SCH_JOB_NEED_WAIT(_job)  (!SCH_IS_QUERY_JOB(_job))
#define SCH_JOB_NEED_DROP(_job)  (SCH_IS_QUERY_JOB(_job))
#define SCH_IS_EXPLAIN_JOB(_job) (EXPLAIN_MODE_ANALYZE == (_job)->attr.explainMode)
#define SCH_NETWORK_ERR(_code)                                                         \
  ((_code) == TSDB_CODE_RPC_BROKEN_LINK || (_code) == TSDB_CODE_RPC_NETWORK_UNAVAIL || \
   (_code) == TSDB_CODE_RPC_SOMENODE_NOT_CONNECTED)
#define SCH_REDIRECT_MSGTYPE(_msgType)                                                                         \
  ((_msgType) == TDMT_SCH_LINK_BROKEN || (_msgType) == TDMT_SCH_QUERY || (_msgType) == TDMT_SCH_MERGE_QUERY || \
   (_msgType) == TDMT_SCH_FETCH || (_msgType) == TDMT_SCH_MERGE_FETCH)
#define SCH_LOW_LEVEL_NETWORK_ERR(_job, _task, _code) \
  (SCH_NETWORK_ERR(_code) && ((_task)->level->level == (_job)->levelIdx))
#define SCH_TOP_LEVEL_NETWORK_ERR(_job, _task, _code) \
  (SCH_NETWORK_ERR(_code) && ((_task)->level->level > (_job)->levelIdx))
#define SCH_TASK_RETRY_NETWORK_ERR(_task, _code) (SCH_NETWORK_ERR(_code) && (_task)->redirectCtx.inRedirect)
#define SCH_PREPROCESS_SNAPSHOT_RETRY_ERROR(_code) ((_code) == TSDB_CODE_CTG_VG_META_MISMATCH)

#if 0
#define SCH_JOB_NEED_RETRY(_job, _task, _msgType, _code) \
  (SCH_REDIRECT_MSGTYPE(_msgType) && SCH_TOP_LEVEL_NETWORK_ERR(_job, _task, _code))
#else 
#define SCH_JOB_NEED_RETRY(_job, _task, _msgType, _code) \
  (SCH_REDIRECT_MSGTYPE(_msgType) && (NEED_SCHEDULER_REDIRECT_ERROR(_code) || SCH_NETWORK_ERR(_code)))
#endif
#define SCH_TASKSET_NEED_RETRY(_job, _task, _msgType, _code)                                       \
  (SCH_REDIRECT_MSGTYPE(_msgType) &&                                                               \
   (NEED_SCHEDULER_REDIRECT_ERROR(_code) || SCH_LOW_LEVEL_NETWORK_ERR((_job), (_task), (_code)) || \
    SCH_TASK_RETRY_NETWORK_ERR((_task), (_code))))

#define SCH_TASK_NEED_RETRY(_msgType, _code) \
  ((SCH_REDIRECT_MSGTYPE(_msgType) && (SCH_NETWORK_ERR(_code) || NEED_SCHEDULER_REDIRECT_ERROR(_code) || \
                                       SCH_PREPROCESS_SNAPSHOT_RETRY_ERROR(_code))) || (_code) == TSDB_CODE_SCH_TIMEOUT_ERROR)

#define SCH_DATA_BIND_TASK_NEED_RETRY(_job, _task, _msgType, _code) \
  ((SCH_REDIRECT_MSGTYPE(_msgType) && SCH_IS_DATA_BIND_TASK(_task) && \
    (SCH_NETWORK_ERR(_code) || NEED_SCHEDULER_REDIRECT_ERROR(_code) || SCH_PREPROCESS_SNAPSHOT_RETRY_ERROR(_code))) || \
   (_code) == TSDB_CODE_SCH_TIMEOUT_ERROR)
   
#define SCH_IS_LEVEL_UNFINISHED(_level) ((_level)->taskLaunchedNum < (_level)->taskNum)
#define SCH_GET_CUR_EP(_addr)           (&(_addr)->epSet.eps[(_addr)->epSet.inUse])
#define SCH_SWITCH_EPSET(_addr)         ((_addr)->epSet.inUse = ((_addr)->epSet.inUse + 1) % (_addr)->epSet.numOfEps)
#define SCH_TASK_NUM_OF_EPS(_addr)      ((_addr)->epSet.numOfEps)

#define SCH_LOG_TASK_START_TS(_task)                                             \
  do {                                                                           \
    int64_t us = taosGetTimestampUs();                                           \
    if (NULL == taosArrayPush((_task)->profile.execTime, &us)) {                 \
      qError("taosArrayPush task execTime failed, error:%s", tstrerror(terrno)); \
    }                                                                            \
    if (0 == (_task)->execId) {                                                  \
      (_task)->profile.startTs = us;                                             \
    }                                                                            \
  } while (0)

#define SCH_LOG_TASK_WAIT_TS(_task)                                                         \
  do {                                                                                      \
    int64_t  us = taosGetTimestampUs();                                                     \
    int64_t *startus = (int64_t *)taosArrayGet((_task)->profile.execTime, (_task)->execId); \
    if (NULL != startus) {                                                                  \
      (_task)->profile.waitTime += us - *startus;                                           \
    }                                                                                       \
  } while (0)

#define SCH_LOG_TASK_END_TS(_task)                                               \
  do {                                                                           \
    int64_t  us = taosGetTimestampUs();                                          \
    int32_t  idx = (_task)->execId % (_task)->maxExecTimes;                      \
    int64_t *startts = taosArrayGet((_task)->profile.execTime, (_task)->execId); \
    if (NULL != startts) {                                                       \
      *startts = us - *startts;                                                  \
    }                                                                            \
    (_task)->profile.endTs = us;                                                 \
  } while (0)

#define SCH_JOB_ELOG(param, ...) qError("QID:0x%" PRIx64 ", SUBID:%d, SID:%" PRId64 ", " param, pJob->queryId, pJob->subJobId, pJob->seriesId, __VA_ARGS__)
#define SCH_JOB_DLOG(param, ...) qDebug("QID:0x%" PRIx64 ", SUBID:%d, SID:%" PRId64 ", " param, pJob->queryId, pJob->subJobId, pJob->seriesId, __VA_ARGS__)
void    schPostJobRes(SSchJob *pJob, SCH_OP_TYPE op);
#define SCH_JOB_TLOG(param, ...) qTrace("QID:0x%" PRIx64 ", SUBID:%d, SID:%" PRId64 ", " param, pJob->queryId, pJob->subJobId, pJob->seriesId, __VA_ARGS__)

#define SCH_TASK_ELOG(param, ...)                                                                                    \
  qError("QID:0x%" PRIx64 ", SUBID:%d, SID:%" PRId64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d, " param, pJob->queryId, pJob->subJobId, pJob->seriesId, SCH_CLIENT_ID(pTask), \
         SCH_TASK_ID(pTask), SCH_TASK_EID(pTask), __VA_ARGS__)
#define SCH_TASK_DLOG(param, ...)                                                                                    \
  qDebug("QID:0x%" PRIx64 ", SUBID:%d, SID:%" PRId64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d, " param, pJob->queryId, pJob->subJobId, pJob->seriesId, SCH_CLIENT_ID(pTask), \
         SCH_TASK_ID(pTask), SCH_TASK_EID(pTask), __VA_ARGS__)
#define SCH_TASK_TLOG(param, ...)                                                                                    \
  qTrace("QID:0x%" PRIx64 ", SUBID:%d, SID:%" PRId64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d, " param, pJob->queryId, pJob->subJobId, pJob->seriesId, SCH_CLIENT_ID(pTask), \
         SCH_TASK_ID(pTask), SCH_TASK_EID(pTask), __VA_ARGS__)
#define SCH_TASK_DLOGL(param, ...)                                                                                    \
  qDebugL("QID:0x%" PRIx64 ", SUBID:%d, SID:%" PRId64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d, " param, pJob->queryId, pJob->subJobId, pJob->seriesId, SCH_CLIENT_ID(pTask), \
          SCH_TASK_ID(pTask), SCH_TASK_EID(pTask), __VA_ARGS__)
#define SCH_TASK_WLOG(param, ...)                                                                                   \
  qWarn("QID:0x%" PRIx64 ", SUBID:%d, SID:%" PRId64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d, " param, pJob->queryId, pJob->subJobId, pJob->seriesId, SCH_CLIENT_ID(pTask), \
        SCH_TASK_ID(pTask), SCH_TASK_EID(pTask), __VA_ARGS__)
#define SCH_TASK_ILOG(param, ...)                                                                                   \
  qInfo("QID:0x%" PRIx64 ", SUBID:%d, SID:%" PRId64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d, " param, pJob->queryId, pJob->subJobId, pJob->seriesId, SCH_CLIENT_ID(pTask), \
          SCH_TASK_ID(pTask), SCH_TASK_EID(pTask), __VA_ARGS__)

#define SCH_SET_ERRNO(_err)                     \
  do {                                          \
    if (TSDB_CODE_SCH_IGNORE_ERROR != (_err)) { \
      terrno = (_err);                          \
    }                                           \
  } while (0)
#define SCH_ERR_RET(c)                \
  do {                                \
    int32_t _code = c;                \
    if (_code != TSDB_CODE_SUCCESS) { \
      SCH_SET_ERRNO(_code);           \
      return _code;                   \
    }                                 \
  } while (0)
#define SCH_RET(c)                    \
  do {                                \
    int32_t _code = c;                \
    if (_code != TSDB_CODE_SUCCESS) { \
      SCH_SET_ERRNO(_code);           \
    }                                 \
    return _code;                     \
  } while (0)
#define SCH_ERR_JRET(c)              \
  do {                               \
    code = c;                        \
    if (code != TSDB_CODE_SUCCESS) { \
      SCH_SET_ERRNO(code);           \
      goto _return;                  \
    }                                \
  } while (0)

#define SCH_LOCK_DEBUG(...)     \
  do {                          \
    if (gSCHDebug.lockEnable) { \
      qDebug(__VA_ARGS__);      \
    }                           \
  } while (0)

#define TD_RWLATCH_WRITE_FLAG_COPY 0x40000000

#define SCH_LOCK(type, _lock)                                                                        \
  do {                                                                                               \
    if (SCH_READ == (type)) {                                                                        \
      if (atomic_load_32((_lock)) < 0) {                                                             \
        qError("invalid lock value before read lock");                                               \
        break;                                                                                       \
      }                                                                                              \
      SCH_LOCK_DEBUG("SCH RLOCK%p:%d, %s:%d B", (_lock), atomic_load_32(_lock), __FILE__, __LINE__); \
      taosRLockLatch(_lock);                                                                         \
      SCH_LOCK_DEBUG("SCH RLOCK%p:%d, %s:%d E", (_lock), atomic_load_32(_lock), __FILE__, __LINE__); \
      if (atomic_load_32((_lock)) <= 0) {                                                            \
        qError("invalid lock value after read lock");                                                \
        break;                                                                                       \
      }                                                                                              \
    } else {                                                                                         \
      if (atomic_load_32((_lock)) < 0) {                                                             \
        qError("invalid lock value before write lock");                                              \
        break;                                                                                       \
      }                                                                                              \
      SCH_LOCK_DEBUG("SCH WLOCK%p:%d, %s:%d B", (_lock), atomic_load_32(_lock), __FILE__, __LINE__); \
      taosWLockLatch(_lock);                                                                         \
      SCH_LOCK_DEBUG("SCH WLOCK%p:%d, %s:%d E", (_lock), atomic_load_32(_lock), __FILE__, __LINE__); \
      if (atomic_load_32((_lock)) != TD_RWLATCH_WRITE_FLAG_COPY) {                                   \
        qError("invalid lock value after write lock");                                               \
        break;                                                                                       \
      }                                                                                              \
    }                                                                                                \
  } while (0)

#define SCH_UNLOCK(type, _lock)                                                                       \
  do {                                                                                                \
    if (SCH_READ == (type)) {                                                                         \
      if (atomic_load_32((_lock)) <= 0) {                                                             \
        qError("invalid lock value before read unlock");                                              \
        break;                                                                                        \
      }                                                                                               \
      SCH_LOCK_DEBUG("SCH RULOCK%p:%d, %s:%d B", (_lock), atomic_load_32(_lock), __FILE__, __LINE__); \
      taosRUnLockLatch(_lock);                                                                        \
      SCH_LOCK_DEBUG("SCH RULOCK%p:%d, %s:%d E", (_lock), atomic_load_32(_lock), __FILE__, __LINE__); \
      if (atomic_load_32((_lock)) < 0) {                                                              \
        qError("invalid lock value after read unlock");                                               \
        break;                                                                                        \
      }                                                                                               \
    } else {                                                                                          \
      if (atomic_load_32((_lock)) != TD_RWLATCH_WRITE_FLAG_COPY) {                                    \
        qError("invalid lock value before write unlock");                                             \
        break;                                                                                        \
      }                                                                                               \
      SCH_LOCK_DEBUG("SCH WULOCK%p:%d, %s:%d B", (_lock), atomic_load_32(_lock), __FILE__, __LINE__); \
      taosWUnLockLatch(_lock);                                                                        \
      SCH_LOCK_DEBUG("SCH WULOCK%p:%d, %s:%d E", (_lock), atomic_load_32(_lock), __FILE__, __LINE__); \
      if (atomic_load_32((_lock)) < 0) {                                                              \
        qError("invalid lock value after write unlock");                                              \
        break;                                                                                        \
      }                                                                                               \
    }                                                                                                 \
  } while (0)

#define SCH_RESET_JOB_LEVEL_IDX(_job)                                                       \
  do {                                                                                      \
    (_job)->levelIdx = (_job)->levelNum - 1;                                                \
    qTrace("QID:0x%" PRIx64 ", job levelIdx set to %d", (_job)->queryId, (_job)->levelIdx); \
  } while (0)

void     schDeregisterTaskHb(SSchJob *pJob, SSchTask *pTask);
void     schCleanClusterHb(void *pTrans);
int32_t  schLaunchTask(SSchJob *job, SSchTask *task);
int32_t  schPrepareLocalTaskPlan(SSchJob *pJob, SSchTask *pTask);
int32_t  schDelayLaunchTask(SSchJob *pJob, SSchTask *pTask);
int32_t  schBuildAndSendMsg(SSchJob *job, SSchTask *task, SQueryNodeAddr *addr, int32_t msgType, void *param);
int32_t  schProbeCqCapability(SSchJob *pJob, SSchTask *pTask, SQueryNodeAddr *addr,
                              SCqWorkerCapabilityRsp *response);
bool     schCqJobMayRetry(SSchJob *pJob);
int32_t  schBuildSubJobEndpoints(SSchTask *task, SArray** ppRes, SSchJob* target);
int32_t  schAcquireJob(int64_t refId, SSchJob **ppJob);
int32_t  schReleaseJob(int64_t refId);
int32_t  schReleaseJobEx(int64_t refId, int32_t *released);
void     schFreeFlowCtrl(SSchJob *pJob);
int32_t  schChkJobNeedFlowCtrl(SSchJob *pJob, SSchLevel *pLevel);
int32_t  schInitJobFlowCtrl(SSchJob *pJob);
int32_t  schInitJobDependencies(SSchJob *pJob);
int32_t  schLaunchReadySubJobs(SSchJob *pJob);
void     schStopQueryTasks(SSchJob *pJob);
void     schDropJobAllTasks(SSchJob *pJob);
int32_t  schDecTaskFlowQuota(SSchJob *pJob, SSchTask *pTask);
int32_t  schCheckIncTaskFlowQuota(SSchJob *pJob, SSchTask *pTask, bool *enough);
int32_t  schLaunchTasksInFlowCtrlList(SSchJob *pJob, SSchTask *pTask);
int32_t  schAsyncLaunchTaskImpl(SSchJob *pJob, SSchTask *pTask);
void     schPromoteParentForSubJobs(SSchJob *pParent);
void     schEnterFetchPhase(SSchJob *pJob);
void     schDrainInlineFlowTasks(SSchJob *pJob);
int32_t  schSetTaskCandidateAddrs(SSchJob *pJob, SSchTask *pTask);
// randFp must be non-NULL; per-call injection avoids replacing the process RNG.
int32_t  schSetTaskCandidateAddrsImpl(SSchJob *pJob, SSchTask *pTask, uint32_t (*randFp)(void));
int32_t  schAsyncLaunchFlowTask(SSchJob *pJob, const SSchFlowTask *pEntry);
int32_t  schLaunchFetchTask(SSchJob *pJob);
int32_t  schProcessOnTaskFailure(SSchJob *pJob, SSchTask *pTask, int32_t errCode);
int32_t  schBuildAndSendHbMsg(SQueryNodeEpId *nodeEpId, SArray *taskAction);
int32_t  schCloneSMsgSendInfo(void *src, void **dst);
int32_t  schValidateAndBuildJob(SQueryPlan *pDag, SSchJob *pJob);
void     schFreeJobImpl(void *job);
int32_t  schMakeHbRpcCtx(SSchJob *pJob, SSchTask *pTask, SRpcCtx *pCtx);
int32_t  schEnsureHbConnection(SSchJob *pJob, SSchTask *pTask);
int32_t  schUpdateHbConnection(SQueryNodeEpId *epId, SSchTrans *trans);
int32_t  schHandleHbCallback(void *param, SDataBuf *pMsg, int32_t code);
void     schFreeRpcCtx(SRpcCtx *pCtx);
int32_t  schGetCallbackFp(int32_t msgType, __async_send_cb_fn_t *fp);
bool     schJobNeedToStop(SSchJob *pJob, int8_t *pStatus);
int32_t  schProcessOnTaskSuccess(SSchJob *pJob, SSchTask *pTask);
int32_t  schSaveJobExecRes(SSchJob *pJob, SQueryTableRsp *rsp);
int32_t  schProcessOnExplainDone(SSchJob *pJob, SSchTask *pTask, SRetrieveTableRsp *pRsp);
void     schProcessOnDataFetched(SSchJob *job);
int32_t  schGetTaskInJob(SSchJob *pJob, uint64_t taskId, SSchTask **pTask);
void     schFreeRpcCtxVal(const void *arg);
int32_t  schMakeBrokenLinkVal(SSchJob *pJob, SSchTask *pTask, SRpcBrokenlinkVal *brokenVal, bool isHb);
int32_t  schAllocTaskExecNode(SSchJob *pJob, SSchTask *pTask, SQueryNodeAddr *addr);
int32_t  schExecStaticExplainJob(SSchedulerReq *pReq, int64_t *job, bool sync);
int32_t  schUpdateJobStatus(SSchJob *pJob, int8_t newStatus);
int32_t  schCancelJob(SSchJob *pJob);
int32_t  schProcessOnJobDropped(SSchJob *pJob, int32_t errCode);
uint64_t schGenTaskId(void);
void     schCloseJobRef(void);
int32_t  schAsyncExecJob(SSchedulerReq *pReq, int64_t *pJob);
int32_t  schJobFetchRows(SSchJob *pJob);
int32_t  schJobFetchRowsA(SSchJob *pJob);
int32_t  schUpdateTaskHandle(SSchJob *pJob, SSchTask *pTask, bool dropExecNode, void *handle, uint64_t seriesId, int32_t execId);
int32_t  schProcessOnTaskStatusRsp(SQueryNodeEpId *pEpId, SArray *pStatusList);
int32_t  schDumpEpSet(SEpSet *pEpSet, char **ppRes);
char    *schGetOpStr(SCH_OP_TYPE type);
int32_t  schBeginOperation(SSchJob *pJob, SCH_OP_TYPE type, bool sync);
int32_t  schInitJob(int64_t *pJobId, SSchedulerReq *pReq);
int32_t  schExecJob(SSchJob *pJob, SSchedulerReq *pReq);
void     schDumpJobExecRes(SSchJob *pJob, SExecResult *pRes);
int32_t  schUpdateTaskCandidateAddr(SSchJob *pJob, SSchTask *pTask, SEpSet *pEpSet);
int32_t  schHandleTaskSetRetry(SSchJob *pJob, SSchTask *pTask, SDataBuf *pData, int32_t rspCode);
void     schProcessOnOpEnd(SSchJob *pJob, SCH_OP_TYPE type, SSchedulerReq *pReq, int32_t errCode);
int32_t  schProcessOnOpBegin(SSchJob *pJob, SCH_OP_TYPE type, SSchedulerReq *pReq);
/* Windowed fetch: append/tag waits under the begin lock, match responses by request identity and
 * deliver them strictly in wait order. */
void     schLockFetchBegin(SSchJob *pJob);
void     schUnlockFetchBegin(SSchJob *pJob);
int32_t  schAppendFetchWait(SSchJob *pJob, SSchedulerReq *pReq);
void     schAssignFetchReqId(SSchJob *pJob, int64_t reqId);
/* Multi-root fetch: register a level-0 result task, pick the source of the next request, and
 * hold back a source's end marker until every source has ended. */
int32_t  schRegisterFetchSource(SSchJob *pJob, SSchTask *pTask);
int32_t  schRegisterOutputShardFetchSources(SSchJob *pJob, SSchTask *pTask);
SSchTask *schPickFetchSource(SSchJob *pJob, int32_t *pSourceIdx);
SSchTask *schPickFetchSourceEx(SSchJob *pJob, int32_t *pSourceIdx, bool *pAllBusy);
int32_t  schFetchSourceIndex(SSchJob *pJob, const SSchTask *pTask);
bool     schFetchSourceShard(SSchJob *pJob, int32_t sourceIdx, int32_t *pShardId, uint64_t *pVersion);
void     schFetchSourceReleaseInFlight(SSchJob *pJob, int32_t sourceIdx);
int32_t  schPumpQueuedFetches(SSchJob *pJob);
bool     schIsSerialFetchWakeup(const SSchJob *pJob, const SRetrieveTableRsp *rsp, int32_t rspCode);
bool     schIsFetchSource(SSchJob *pJob, const SSchTask *pTask);
void     schAdjustFetchRspEnd(SSchJob *pJob, int32_t sourceIdx, SRetrieveTableRsp *rsp);
int32_t  schHandleWindowedFetchRsp(SSchJob *pJob, SSchTask *pTask, SRetrieveTableRsp *rsp, int32_t rspCode,
                                   int64_t reqId, int8_t rpcOwned);
void     schProcessOnCbEnd(SSchJob *pJob, SSchTask *pTask, int32_t errCode);
int32_t  schProcessOnCbBegin(SSchJob **job, SSchTask **task, uint64_t qId, int64_t rId, int32_t sjId, uint64_t tId);
void     schDropTaskOnExecNode(SSchJob *pJob, SSchTask *pTask);
bool     schJobDone(SSchJob *pJob);
int32_t  schRemoveTaskFromExecList(SSchJob *pJob, SSchTask *pTask);
int32_t  schLaunchJobLowerLevel(SSchJob *pJob, SSchTask *pTask);
int32_t  schSwitchJobStatus(SSchJob *pJob, int32_t status, void *param);
int32_t  schHandleOpBeginEvent(int64_t jobId, SSchJob **job, SCH_OP_TYPE type, SSchedulerReq *pReq);
int32_t  schHandleOpEndEvent(SSchJob *pJob, SCH_OP_TYPE type, SSchedulerReq *pReq, int32_t errCode);
int32_t  schHandleTaskRetry(SSchJob *pJob, SSchTask *pTask);
void     schUpdateJobErrCode(SSchJob *pJob, int32_t errCode);
int32_t  schTaskCheckSetRetry(SSchJob *pJob, SSchTask *pTask, int32_t errCode, bool *needRetry);
int32_t  schProcessOnJobFailure(SSchJob *pJob, int32_t errCode);
int32_t  schProcessOnJobPartialSuccess(SSchJob *pJob);
void     schFreeTask(SSchJob *pJob, SSchTask *pTask);
/* Stores a task's first query response; caller must hold pTask->lock. */
int32_t  schStoreTaskOutputShards(SSchTask *pTask, const SQueryTableRsp *pRsp);
int32_t  schFillExchangeOutputShards(SSchTask *pSrcTask, SSchTask *pDstTask, bool localExec);
// Replaces one producer route and resets an executing consumer before the caller launches its new attempt.
// Caller must hold pSrcTask->lock.
int32_t  schFillExchangeOutputShardsForJob(SSchJob *pJob, SSchTask *pSrcTask, SSchTask *pDstTask, bool localExec,
                                           bool *pConsumerRestarted);
// Installs one immutable node-scope local-merge contract on a consumer and all of its producer tasks.
int32_t  schInstallLocalMergeRuntimeContracts(SSchJob *pJob, SSchTask *pConsumerTask);
// Pins a consumer task to the process that runs one of its producers. Returns
// TSDB_CODE_SCH_INTERNAL_ERROR when the consumer is already pinned somewhere else.
int32_t  schBindParentToChildNode(SSchJob *pJob, SSchTask *pParent, const SQueryNodeAddr *pChildAddr);
// Same pinning, but a failure is reported as TSDB_CODE_QRY_BLOCK_HANDOFF_LOCALITY_LOST: a plan
// that carries an in-process block exchange cannot be honoured anywhere else. Caller must hold
// pConsumer->planLock.
int32_t  schPinConsumerToProducer(SSchJob *pJob, SSchTask *pConsumer, const SQueryNodeAddr *pProducerAddr);
void     schDropTaskInHashList(SSchJob *pJob, SHashObj *list);
int32_t  schNotifyTaskInHashList(SSchJob *pJob, SHashObj *list, ETaskNotifyType type, SSchTask *pTask);
int32_t  schNotifyTaskParaSetUpdate(SSchJob *pJob, SSchTask *pTask, const SArray *pNewInputShards,
                                    const SArray *pRetireParaIds);
int32_t  schFenceLocalMergeTask(SSchJob *pJob, SSchTask *pTask);
int32_t  schFenceLocalMergeJob(SSchJob *pJob);
void     schRecordLocalMergeFenceAck(SSchJob *pJob, uint64_t generation, int32_t code);
int32_t  schLaunchLevelTasks(SSchJob *pJob, SSchLevel *level);
void     schGetTaskFromList(SHashObj *pTaskList, uint64_t taskId, SSchTask **pTask);
void     schStopTaskDelayTimer(SSchJob *pJob, SSchTask* pTask, bool syncOp);
int32_t  schValidateSubplan(SSchJob *pJob, SSubplan *pSubplan, int32_t level, int32_t idx, int32_t taskNum);
int32_t  schInitTask(SSchJob *pJob, SSchTask *pTask, SSubplan *pPlan, SSchLevel *pLevel);
int32_t  schSwitchTaskCandidateAddr(SSchJob *pJob, SSchTask *pTask);
void     schDirectPostJobRes(SSchedulerReq *pReq, int32_t errCode);
int32_t  schHandleJobFailure(SSchJob *pJob, int32_t errCode);
int32_t  schHandleJobDrop(SSchJob *pJob, int32_t errCode);
bool     schChkCurrentOp(SSchJob *pJob, int32_t op, int8_t sync);
int32_t  schProcessFetchRsp(SSchJob *pJob, SSchTask *pTask, char *msg, int32_t rspCode, int64_t reqId,
                            int8_t rpcOwned);
int32_t  schProcessExplainRsp(SSchJob *pJob, SSchTask *pTask, SExplainRsp *rsp);
int32_t  schHandleJobRetry(SSchJob *pJob, SSchTask *pTask, SDataBuf *pMsg, int32_t rspCode);
int32_t  schChkResetJobRetry(SSchJob *pJob, int32_t rspCode);
int32_t  schResetTaskForRetry(SSchJob *pJob, SSchTask *pTask);
int32_t  schChkUpdateRedirectCtx(SSchJob *pJob, SSchTask *pTask, bool resetRetry);
int32_t  schNotifyJobAllTasks(SSchJob *pJob, SSchTask *pTask, ETaskNotifyType type);
int32_t  schFailedTaskNeedRetry(SSchTask *pTask, SSchJob *pJob, int32_t rspCode);
int32_t  schGetTaskCurrentNodeAddr(SSchTask *pTask, SSchJob *pJob, SQueryNodeAddr **ppAddr);
// Returns true only for a pure VNode scan that may run on a follower replica.
bool     schTaskAllowFollowerRead(const SSchJob *pJob, const SSchTask *pTask);
int32_t  schLaunchJobImpl(SSchJob *pJob);
int32_t  schLaunchJob(SSchJob *pJob);
int32_t  schProcessOnSubJobSuccess(SSchJob *pJob);

extern SSchDebug gSCHDebug;

#ifdef __cplusplus
}
#endif

#endif /*_TD_SCHEDULER_INT_H_*/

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

#include "query.h"
#include "qworker.h"
#include "schInt.h"
#include "tmsg.h"
#include "tref.h"
#include "tglobal.h"

SSchedulerMgmt schMgmt = {
    .jobRef = -1,
};

int32_t schedulerInit() {
  if (schMgmt.jobRef >= 0) {
    qError("scheduler already initialized");
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  schMgmt.cfg.maxJobNum = SCHEDULE_DEFAULT_MAX_JOB_NUM;
  schMgmt.cfg.maxNodeTableNum = tsQueryMaxConcurrentTables;
  schMgmt.cfg.schPolicy = SCHEDULE_DEFAULT_POLICY;
  schMgmt.cfg.enableReSchedule = false;

  qInfo("scheduler init, policy: %d, maxNodeTableNum: %" PRId64", reSchedule:%d",
    schMgmt.cfg.schPolicy, schMgmt.cfg.maxNodeTableNum, schMgmt.cfg.enableReSchedule);

  schMgmt.jobRef = taosOpenRef(schMgmt.cfg.maxJobNum, schFreeJobImpl);
  if (schMgmt.jobRef < 0) {
    qError("init scheduler jobRef failed, num:%u", schMgmt.cfg.maxJobNum);
    SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
  }

  schMgmt.hbConnections = taosHashInit(100, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
  if (NULL == schMgmt.hbConnections) {
    qError("taosHashInit hb connections failed");
    SCH_ERR_RET(terrno);
  }

  schMgmt.timer = taosTmrInit(0, 0, 0, "scheduler");
  if (NULL == schMgmt.timer) {
    qError("init timer failed, error:%s", tstrerror(terrno));
    SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
  }

  qInfo("scheduler initialized, maxJob:%u, clientId:0x%" PRIx64, schMgmt.cfg.maxJobNum, getClientId());

  return TSDB_CODE_SUCCESS;
}

int32_t schedulerExecJob(SSchedulerReq *pReq, int64_t *pJobId) {
  qDebug("QID:0x%" PRIx64 ", scheduler job will start, exec:%s", pReq->pConn->requestId, pReq->syncReq ? "SYNC" : "ASYNC");

  int32_t  code = 0;
  SSchJob *pJob = NULL;

  SCH_ERR_JRET(schInitJob(pJobId, pReq));

  SCH_ERR_JRET(schHandleOpBeginEvent(*pJobId, &pJob, SCH_OP_EXEC, pReq));

  SCH_UPDATE_JOB_PHASE_IF_CHANGED(pJob, QUERY_PHASE_SCHEDULE_ANALYSIS);

  SCH_ERR_JRET(schSwitchJobStatus(pJob, JOB_TASK_STATUS_INIT, pReq));

  SCH_UPDATE_JOB_PHASE_IF_CHANGED(pJob, QUERY_PHASE_SCHEDULE_PLANNING);

  SCH_ERR_JRET(schSwitchJobStatus(pJob, JOB_TASK_STATUS_EXEC, pReq));

_return:

  SCH_RET(schHandleOpEndEvent(pJob, SCH_OP_EXEC, pReq, code));
}

int32_t schedulerFetchRows(int64_t jobId, SSchedulerReq *pReq) {
  qDebug("scheduler %s fetch rows start", pReq->syncReq ? "SYNC" : "ASYNC");

  int32_t  code = 0;
  SSchJob *pJob = NULL;
  bool     fetchBeginHeld = false;

  int32_t beginCode = schHandleOpBeginEvent(jobId, &pJob, SCH_OP_FETCH, pReq);
  if (TSDB_CODE_SUCCESS != beginCode) {
    /* The request was rejected before any wait was recorded -- the job already succeeded, failed,
     * or is in another operation. Nothing else will ever answer this fetch, and the client keeps
     * one in-flight slot per request: leave it unanswered and a fetch issued right at the end of
     * the stream strands that slot forever, with the consumer waiting on it. Release the job
     * reference the begin took and answer the caller here instead. */
    bool ended = false;
    if (pJob != NULL) {
      SCH_LOCK(SCH_WRITE, &pJob->opStatus.lock);
      ended = pJob->fetchEndDelivered;
      SCH_UNLOCK(SCH_WRITE, &pJob->opStatus.lock);
    }
    if (pJob != NULL) {
      (void)schReleaseJob(pJob->refId);
    }
    if (TSDB_CODE_SCH_IGNORE_ERROR == beginCode && ended && !pReq->syncReq && NULL != pReq->fetchFp) {
      /* A prefetch was beginning while the consumer closed the already-finished result: the
       * job stopped between the status and stop checks. Every row and the end marker have
       * been delivered, so this request can only be answered with another end marker. Posting
       * the internal "ignore" code instead would turn a successful query into a failure. */
      SRetrieveTableRsp *pEnd = (SRetrieveTableRsp *)rpcMallocCont(sizeof(SRetrieveTableRsp));
      if (pEnd != NULL) {
        memset(pEnd, 0, sizeof(*pEnd));
        pEnd->completed = 1;
      }
      pReq->fetchFp(pEnd, pReq->cbParam, pEnd != NULL ? TSDB_CODE_SUCCESS : TSDB_CODE_OUT_OF_MEMORY, 1);
      SCH_RET(TSDB_CODE_SUCCESS);
    }
    schDirectPostJobRes(pReq, beginCode);
    SCH_RET(beginCode);
  }

  if (pJob != NULL && !pReq->syncReq) {
    /* From here to the send the job accepts no other fetch begin: the wait that is appended now
     * is exactly the one the request that goes out below will answer, and it is tagged with the
     * request identity the transport returns. */
    schLockFetchBegin(pJob);
    fetchBeginHeld = true;
    int32_t appendCode = schAppendFetchWait(pJob, pReq);
    if (appendCode != TSDB_CODE_SUCCESS) {
      bool ended = false;
      SCH_LOCK(SCH_WRITE, &pJob->opStatus.lock);
      ended = pJob->fetchEndDelivered;
      SCH_UNLOCK(SCH_WRITE, &pJob->opStatus.lock);
      if (ended) {
        /* The stream is over: every data answer precedes the end, so this request can only be
         * answered with an end marker. Answering it here (rather than failing it) keeps the
         * client's window draining without an error. */
        SRetrieveTableRsp *pEnd = (SRetrieveTableRsp *)rpcMallocCont(sizeof(SRetrieveTableRsp));
        if (pEnd != NULL) {
          memset(pEnd, 0, sizeof(*pEnd));
          pEnd->completed = 1;
        }
        if (pReq->fetchFp != NULL) {
          pReq->fetchFp(pEnd, pReq->cbParam, pEnd != NULL ? TSDB_CODE_SUCCESS : TSDB_CODE_OUT_OF_MEMORY, 1);
        }
        code = TSDB_CODE_SUCCESS;
        goto _return;
      }
      /* No wait was recorded, so the scheduler's response path will never answer this request.
       * Answer it here instead of leaving the client waiting for a callback. */
      code = appendCode;
      schDirectPostJobRes(pReq, appendCode);
      goto _return;
    }
  }

  if (fetchBeginHeld) {
    /*
     * The wait is appended and the request is sent while fetchBeginLock is held. Do not route a
     * failure through schSwitchJobStatus() here: its failure cleanup waits for the delivery
     * token, while a response thread holding that token may be waiting for fetchBeginLock.
     * Return the error to the common exit so schHandleOpEndEvent() runs the failure cleanup
     * after fetchBeginLock is released.
     */
    int32_t fetchCode = schUpdateJobStatus(pJob, JOB_TASK_STATUS_FETCH);
    if (TSDB_CODE_SUCCESS == fetchCode) {
      fetchCode = schJobFetchRows(pJob);
    }
    if (TSDB_CODE_SUCCESS != fetchCode) {
      code = fetchCode;
      goto _return;
    }
  } else {
    SCH_ERR_JRET(schSwitchJobStatus(pJob, JOB_TASK_STATUS_FETCH, pReq));
  }

  // Enter the fetch stage only after the status switch succeeded. If the job
  // was killed or dropped the switch fails, and stamping the phase first would
  // leave show queries reporting a fetch that never started.
  schEnterFetchPhase(pJob);

_return:

  if (fetchBeginHeld) {
    schUnlockFetchBegin(pJob);
  }
  SCH_RET(schHandleOpEndEvent(pJob, SCH_OP_FETCH, pReq, code));
}

static int32_t schAppendTaskStatus(SSchJob* pJob, SSchTask* pTask, SArray* pSub) {
  SQuerySubDesc subDesc = {0};
  subDesc.tid = pTask->taskId;
  subDesc.startTs = pTask->profile.startTs;

  const char *typePrefix = "task";
  if (pTask->plan) {
    switch (pTask->plan->subplanType) {
      case SUBPLAN_TYPE_SCAN:
      case SUBPLAN_TYPE_HSYSSCAN:
        typePrefix = "scan";
        break;
      case SUBPLAN_TYPE_MERGE:
        typePrefix = "merge";
        break;
      case SUBPLAN_TYPE_MODIFY:
        typePrefix = "modify";
        break;
      case SUBPLAN_TYPE_COMPUTE:
        typePrefix = "compute";
        break;
      case SUBPLAN_TYPE_PARTIAL:
        typePrefix = "partial";
        break;
      default:
        break;
    }
  }

  char jobType[TSDB_JOB_STATUS_LEN] = {0};
  if (SCH_JOB_GOT_SUB_JOBS(SCH_PARENT_JOB(pJob))) {
    if (SCH_IS_SUBQ_JOB(pJob)) {
      tsnprintf(jobType, sizeof(jobType), "j%d/%s", pJob->subJobId, typePrefix);
    } else {
      tsnprintf(jobType, sizeof(jobType), "main/%s", typePrefix);
    }
    typePrefix = jobType;
  }

  int8_t taskStatus = SCH_GET_TASK_STATUS(pTask);
  switch (taskStatus) {
    case JOB_TASK_STATUS_EXEC:
    case JOB_TASK_STATUS_INIT: {
      if (atomic_load_8(&pTask->flowQueued)) {
        tsnprintf(subDesc.status, sizeof(subDesc.status), "%s/waiting_flow", typePrefix);
        break;
      }
      if (taskStatus == JOB_TASK_STATUS_EXEC) {
        if (pTask->execId > 0) {
          tsnprintf(subDesc.status, sizeof(subDesc.status), "%s/retry(%d)", typePrefix, pTask->execId);
        } else {
          tsnprintf(subDesc.status, sizeof(subDesc.status), "%s/executing", typePrefix);
        }
        break;
      }

      SSchJob* pParent = SCH_PARENT_JOB(pJob);
      SCH_LOCK(SCH_READ, &pParent->subJobLock);
      bool waiting = pParent->concurrentSubJobs &&
          (SCH_IS_SUBQ_JOB(pJob) ? !pJob->subJobStarted :
           (pParent->earlyMainTasks ? pTask->waitingSubquery :
            pParent->subJobDoneNum < taosArrayGetSize(pParent->subJobs)));
      SCH_UNLOCK(SCH_READ, &pParent->subJobLock);
      if (waiting) {
        tsnprintf(subDesc.status, sizeof(subDesc.status), "%s/wait_dep", typePrefix);
      } else if (pTask->waitRetry) {
        tsnprintf(subDesc.status, sizeof(subDesc.status), "%s/wait_retry", typePrefix);
      } else {
        tsnprintf(subDesc.status, sizeof(subDesc.status), "%s/init", typePrefix);
      }
      break;
    }
    case JOB_TASK_STATUS_PART_SUCC:
      tsnprintf(subDesc.status, sizeof(subDesc.status), "%s/ready", typePrefix);
      break;
    case JOB_TASK_STATUS_FETCH:
      tsnprintf(subDesc.status, sizeof(subDesc.status), "%s/fetching", typePrefix);
      break;
    case JOB_TASK_STATUS_SUCC:
      tsnprintf(subDesc.status, sizeof(subDesc.status), "%s/succeed", typePrefix);
      break;
    case JOB_TASK_STATUS_FAIL:
      tsnprintf(subDesc.status, sizeof(subDesc.status), "%s/failed", typePrefix);
      break;
    case JOB_TASK_STATUS_DROP:
      tsnprintf(subDesc.status, sizeof(subDesc.status), "%s/dropping", typePrefix);
      break;
    default:
      tsnprintf(subDesc.status, sizeof(subDesc.status), "%s/unknown", typePrefix);
      break;
  }
  return NULL != taosArrayPush(pSub, &subDesc) ? TSDB_CODE_SUCCESS : terrno;
}

typedef struct SSchStatusCursor {
  SSchJob* pJob;
  int32_t level;
  int32_t task;
} SSchStatusCursor;

int32_t schedulerGetTasksStatus(int64_t jobId, SArray* pSub) {
  int32_t code = TSDB_CODE_SUCCESS;
  SSchJob* pJob = NULL;
  SArray* cursors = NULL;
  SCH_ERR_JRET(schHandleOpBeginEvent(jobId, &pJob, SCH_OP_GET_STATUS, NULL));
  int32_t children = taosArrayGetSize(pJob->subJobs);
  cursors = taosArrayInit(children + 1, sizeof(SSchStatusCursor));
  if (NULL == cursors) SCH_ERR_JRET(terrno);
  for (int32_t i = -1; i < children; ++i) {
    SSchJob* pCurrent = i < 0 ? pJob : taosArrayGetP(pJob->subJobs, i);
    SSchStatusCursor cursor = {.pJob = pCurrent, .level = pCurrent->levelNum - 1};
    if (NULL == taosArrayPush(cursors, &cursor)) SCH_ERR_JRET(terrno);
  }
  // Interleave jobs so a large first job cannot hide every sibling in the
  // bounded SHOW QUERIES status column. The heartbeat wire format is stable.
  int32_t active = taosArrayGetSize(cursors);
  while (active > 0) {
    int32_t remaining = 0;
    for (int32_t i = 0; i < active; ++i) {
      SSchStatusCursor* cursor = taosArrayGet(cursors, i);
      while (cursor->level >= 0) {
        SSchLevel* level = taosArrayGet(cursor->pJob->levels, cursor->level);
        if (cursor->task >= level->taskNum) {
          --cursor->level;
          cursor->task = 0;
          continue;
        }
        SSchTask* task = taosArrayGet(level->subTasks, cursor->task++);
        SCH_ERR_JRET(schAppendTaskStatus(cursor->pJob, task, pSub));
        // Compact survivors in place, preserving their round-robin order.
        if (remaining != i) {
          SSchStatusCursor* next = taosArrayGet(cursors, remaining);
          *next = *cursor;
        }
        ++remaining;
        break;
      }
    }
    active = remaining;
  }
_return:
  taosArrayDestroy(cursors);
  return schHandleOpEndEvent(pJob, SCH_OP_GET_STATUS, NULL, code);
}

int32_t schedulerGetJobPhase(int64_t jobId, int32_t *pPhase, int64_t *pPhaseStartTime) {
  SSchJob *pJob = NULL;
  int32_t  code = 0;

  SCH_ERR_RET(schAcquireJob(jobId, &pJob));
  if (NULL == pJob) {
    qDebug("jobId:0x%" PRIx64 ", acquire sch job failed for phase query", jobId);
    SCH_ERR_RET(TSDB_CODE_SCH_JOB_NOT_EXISTS);
  }

  // Writers publish (phase, startTime) as one seqlock-guarded snapshot; the
  // reader retries while a writer is updating, so show queries never pairs a
  // new phase with the previous stage's start time.
  schReadJobPhase(pJob, pPhase, pPhaseStartTime);

  (void)schReleaseJob(pJob->refId);

  qDebug("jobId:0x%" PRIx64 ", retrieved phase:%d, startTime:%" PRId64, jobId, *pPhase, *pPhaseStartTime);
  return TSDB_CODE_SUCCESS;
}

void schedulerStopQueryHb(void *pTrans) {
  if (NULL == pTrans) {
    return;
  }

  schCleanClusterHb(pTrans);
}

int32_t schedulerUpdatePolicy(int32_t policy) {
  switch (policy) {
    case SCH_LOAD_SEQ:
    case SCH_RANDOM:
    case SCH_ALL:
      schMgmt.cfg.schPolicy = policy;
      qDebug("schedule policy updated to %d", schMgmt.cfg.schPolicy);
      break;
    default:
      qError("invalid schedule policy %d", policy);
      SCH_RET(TSDB_CODE_TSC_INVALID_INPUT);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schedulerEnableReSchedule(bool enableResche) {
  schMgmt.cfg.enableReSchedule = enableResche;
  return TSDB_CODE_SUCCESS;
}

void schedulerFreeJob(int64_t *jobId, int32_t errCode) {
  if (0 == *jobId) {
    return;
  }

  SSchJob *pJob = NULL, *pParent = NULL;
  (void)schAcquireJob(*jobId, &pJob);
  if (NULL == pJob) {
    qTrace("jobId:0x%" PRIx64 ", acquire sch job failed, may be dropped", *jobId);
    return;
  }

  pParent = pJob;

  if (SCH_JOB_GOT_SUB_JOBS(pParent)) {
    int32_t subJobNum = taosArrayGetSize(pParent->subJobs);
    for (int32_t i = 0; i < subJobNum; ++i) {
      pJob = taosArrayGetP(pParent->subJobs, i);
      if (NULL == pJob) {
        qDebug("subJobId %d not found in subJobs, totalSubJobNum:%d", i, subJobNum);
        continue;
      }

      SCH_JOB_TLOG("jobId:0x%" PRIx64 ", start to free, code:%s", *jobId, tstrerror(errCode));
      (void)schHandleJobDrop(pJob, errCode); // ignore any error      
    }
  }

  pJob = pParent;

  SCH_JOB_TLOG("jobId:0x%" PRIx64 ", start to free, code:%s", *jobId, tstrerror(errCode));
  (void)schHandleJobDrop(pJob, errCode); // ignore any error

  int32_t released = false;
  (void)schReleaseJobEx(*jobId, &released);  // ignore error
  if (released) {
    *jobId = 0;
  }
}

void schedulerDestroy(void) {
  int32_t code = 0;
  atomic_store_8((int8_t *)&schMgmt.exit, 1);

  if (schMgmt.jobRef >= 0) {
    SSchJob *pJob = taosIterateRef(schMgmt.jobRef, 0);
    int64_t  refId = 0;

    while (pJob) {
      refId = pJob->refId;
      if (refId == 0) {
        break;
      }
      code = taosRemoveRef(schMgmt.jobRef, pJob->refId);
      if (code) {
        qWarn("taosRemoveRef job refId:%" PRId64 " failed, error:%s", pJob->refId, tstrerror(code));
      }

      pJob = taosIterateRef(schMgmt.jobRef, refId);
    }
  }

  SCH_LOCK(SCH_WRITE, &schMgmt.hbLock);
  if (schMgmt.hbConnections) {
    void *pIter = taosHashIterate(schMgmt.hbConnections, NULL);
    while (pIter != NULL) {
      SSchHbTrans *hb = pIter;
      schFreeRpcCtx(&hb->rpcCtx);
      pIter = taosHashIterate(schMgmt.hbConnections, pIter);
    }
    taosHashCleanup(schMgmt.hbConnections);
    schMgmt.hbConnections = NULL;
    qInfo("hbConnections cleanup");
  }
  SCH_UNLOCK(SCH_WRITE, &schMgmt.hbLock);

  qWorkerDestroy(&schMgmt.queryMgmt);
  schMgmt.queryMgmt = NULL;
}

int32_t schedulerValidatePlan(SQueryPlan* pPlan) {
  int32_t code = TSDB_CODE_SUCCESS;
  SSchJob *pJob = taosMemoryCalloc(1, sizeof(SSchJob));
  if (NULL == pJob) {
    qError("QID:0x%" PRIx64 ", calloc %d failed", pPlan->queryId, (int32_t)sizeof(SSchJob));
    SCH_ERR_RET(terrno);
  }

  pJob->taskList = taosHashInit(100, taosGetDefaultHashFunction(TSDB_DATA_TYPE_UBIGINT), false,
                                HASH_ENTRY_LOCK);
  if (NULL == pJob->taskList) {
    SCH_JOB_ELOG("taosHashInit %d taskList failed", 100);
    SCH_ERR_JRET(terrno);
  }

  SCH_ERR_JRET(schValidateAndBuildJob(pPlan, pJob));

  if (SCH_IS_EXPLAIN_JOB(pJob)) {
    SCH_ERR_JRET(qExecExplainBegin(pPlan, &pJob->explainCtx, 0));
  }

_return:  

  schFreeJobImpl(pJob);
  
  return code;
}

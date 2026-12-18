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
#include "taoserror.h"
#include "tglobal.h"
#include "tmsg.h"
#include "trpc.h"
#include "tmisce.h"

static int32_t schUpdateCurrentEpset(SSchTask *pTask, SSchJob* pJob);

bool schTaskAllowFollowerRead(const SSchJob *pJob, const SSchTask *pTask) {
  return tsEnableFollowerRead && NULL != pJob && NULL != pTask && NULL != pTask->plan &&
         pJob->attr.type == JOB_TYPE_QUERY;
}

void schFreeTask(SSchJob *pJob, SSchTask *pTask) {
  schDeregisterTaskHb(pJob, pTask);

  if (pTask->candidateAddrs) {
    taosArrayDestroy(pTask->candidateAddrs);
  }

  nodesDestroyNode((SNode *)pTask->localPlan);
  taosMemoryFreeClear(pTask->msg);

  if (pTask->children) {
    taosArrayDestroy(pTask->children);
  }

  if (pTask->parents) {
    taosArrayDestroy(pTask->parents);
  }

  if (pTask->execNodes) {
    taosHashCleanup(pTask->execNodes);
  }

  taosArrayDestroy(pTask->profile.execTime);
}

void schInitTaskRetryInfo(SSchJob *pJob, SSchTask *pTask, SSchLevel *pLevel) {
  pTask->redirectCtx.redirectDelayMs = 2000;  // 2s by default

  // 3 is the maximum replica factor in tsdb, so here multiply 3 to increase the retry chance
  int32_t REPLICA_FACTOR = 3;

  if (SCH_IS_DATA_BIND_TASK(pTask) || (!SCH_IS_QUERY_JOB(pJob)) || (SCH_ALL != schMgmt.cfg.schPolicy)) {
    int32_t retryNum = ceil((tsMaxRetryWaitTime * 1.0) / pTask->redirectCtx.redirectDelayMs);
    pTask->maxRetryTimes = TMAX(retryNum, tsMaxRetryTimes * REPLICA_FACTOR);
  } else {
    int32_t nodeNum = taosArrayGetSize(pJob->nodeList);
    pTask->maxRetryTimes = TMAX(nodeNum, tsMaxRetryTimes * REPLICA_FACTOR);
  }

  pTask->maxExecTimes = pTask->maxRetryTimes * (pLevel->level + 1);
}

int32_t schInitTask(SSchJob *pJob, SSchTask *pTask, SSubplan *pPlan, SSchLevel *pLevel) {
  int32_t code = 0;

  pTask->plan = pPlan;
  pTask->level = pLevel;
  pTask->seriesId = pJob->seriesId;
  pTask->execId = -1;
  pTask->failedExecId = -2;
  pTask->failedSeriesId = 0;
  pTask->timeoutUsec = SCH_DEFAULT_TASK_TIMEOUT_USEC;
  pTask->clientId = getClientId();
  pTask->taskId = schGenTaskId();

  schInitTaskRetryInfo(pJob, pTask, pLevel);

  pTask->execNodes =
      taosHashInit(pTask->maxExecTimes, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), true, HASH_NO_LOCK);
  pTask->profile.execTime = taosArrayInit(pTask->maxExecTimes, sizeof(int64_t));
  if (NULL == pTask->execNodes || NULL == pTask->profile.execTime) {
    SCH_ERR_JRET(terrno);
  }

  SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_INIT);
  pTask->profile.startTs = taosGetTimestampUs();

  SCH_TASK_DLOG("task initialized, max retry(exec):%d(%d), max retry duration:%.2fs", pTask->maxRetryTimes,
                pTask->maxExecTimes, (pTask->redirectCtx.redirectDelayMs * pTask->maxRetryTimes) / 1000.0);

  return TSDB_CODE_SUCCESS;

_return:

  taosArrayDestroy(pTask->profile.execTime);
  taosHashCleanup(pTask->execNodes);

  SCH_RET(code);
}

int32_t schRecordTaskSucceedNode(SSchJob *pJob, SSchTask *pTask) {
  char            buf[256] = {0};
  SQueryNodeAddr *pAddr = NULL;

  if (SCH_IS_LOCAL_EXEC_TASK(pJob, pTask)) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = schGetTaskCurrentNodeAddr(pTask, pJob, &pAddr);
  if (code != TSDB_CODE_SUCCESS) {
    SCH_ERR_RET(code);
  }

  pTask->succeedAddr = *pAddr;
  code = epsetToStr(&pAddr->epSet, buf, tListLen(buf));
  if (code == TSDB_CODE_SUCCESS) {
    SCH_TASK_DLOG("recode the success addr:%s", buf);
  } else {
    SCH_TASK_ELOG("failed to print epset due to convert to string failed, code:%s, ignore and continue",
                  tstrerror(code));
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t schBindParentToChildNode(SSchJob* pJob, SSchTask* pParent, const SQueryNodeAddr* pChildAddr) {
  SSchTask* pTask = pParent;

  if (NULL == pParent || NULL == pChildAddr) {
    return TSDB_CODE_SCH_INTERNAL_ERROR;
  }

  if (pParent->plan->execNode.epSet.numOfEps > 0 &&
      (pParent->plan->execNode.nodeId != pChildAddr->nodeId ||
       !isEpsetEqual(&pParent->plan->execNode.epSet, &pChildAddr->epSet))) {
    SCH_TASK_ELOG("parent task has conflicting child execution nodes, parent:0x%" PRIx64 ", child node:%d",
                  pParent->taskId, pChildAddr->nodeId);
    return TSDB_CODE_SCH_INTERNAL_ERROR;
  }

  pParent->plan->execNode = *pChildAddr;
  if (NULL != pParent->candidateAddrs) {
    taosArrayClear(pParent->candidateAddrs);
    if (NULL == taosArrayPush(pParent->candidateAddrs, pChildAddr)) {
      SCH_TASK_ELOG("set parent task child execution node failed, parent:0x%" PRIx64 ", node:%d, code:%x - %s",
                    pParent->taskId, pChildAddr->nodeId, terrno, tstrerror(terrno));
      return terrno;
    }
    pParent->candidateIdx = 0;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schAllocTaskExecNode(SSchJob *pJob, SSchTask *pTask, SQueryNodeAddr *addr) {
  int32_t execId = pTask->execId;
  SSchNodeInfo nodeInfo = {.addr = *addr};

  if (taosHashPut(pTask->execNodes, &execId, sizeof(execId), &nodeInfo, sizeof(nodeInfo))) {
    SCH_TASK_ELOG("taosHashPut nodeInfo to execNodes failed, errno:%d", ERRNO);
    SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
  }

  // Allocate the persistent handle only after this attempt has a cleanup slot.
  SSchNodeInfo *pNode = taosHashGet(pTask->execNodes, &execId, sizeof(execId));
  if (NULL == pNode) return TSDB_CODE_SCH_INTERNAL_ERROR;
  int64_t refId = 0;
  SCH_ERR_RET(rpcAllocHandle(&refId));
  pNode->handle = (void *)refId;
  SCH_SET_TASK_HANDLE(pTask, pNode->handle);
  SCH_TASK_DLOG("task execNode added, execId:%d, handle:%p", execId, pNode->handle);

  return TSDB_CODE_SUCCESS;
}

int32_t schDropTaskExecNode(SSchJob *pJob, SSchTask *pTask, void *handle, int32_t execId) {
  if (NULL == pTask->execNodes) {
    return TSDB_CODE_SUCCESS;
  }

  if (taosHashRemove(pTask->execNodes, &execId, sizeof(execId))) {
    SCH_TASK_DLOG("execId %d already not in execNodeList", execId);
    SCH_ERR_RET(TSDB_CODE_SCH_IGNORE_ERROR);
  } else {
    SCH_TASK_DLOG("execId %d removed from execNodeList", execId);
  }

  if ((execId != pTask->execId) || pTask->waitRetry) {  // ignore it
    SCH_TASK_DLOG("execId %d is already not current execId %d, waitRetry %d", execId, pTask->execId, pTask->waitRetry);
    SCH_ERR_RET(TSDB_CODE_SCH_IGNORE_ERROR);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schUpdateTaskExecNode(SSchJob *pJob, SSchTask *pTask, void *handle, int32_t execId) {
  if (taosHashGetSize(pTask->execNodes) <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  SSchNodeInfo *nodeInfo = taosHashGet(pTask->execNodes, &execId, sizeof(execId));
  if (NULL == nodeInfo) {  // ignore it
    SCH_TASK_DLOG("handle not updated since execId %d no longer exists, current execId %d, waitRetry %d", execId,
                  pTask->execId, pTask->waitRetry);
    return TSDB_CODE_SUCCESS;
  }

  nodeInfo->handle = handle;

  SCH_TASK_DLOG("handle updated to %p for execId %d", handle, execId);

  return TSDB_CODE_SUCCESS;
}

int32_t schUpdateTaskHandle(SSchJob *pJob, SSchTask *pTask, bool dropExecNode, void *handle, uint64_t seriesId, int32_t execId) {
  if (seriesId != pTask->seriesId || seriesId <= pTask->failedSeriesId) {
    SCH_TASK_DLOG("handle not updated since seriesId:0x%" PRIx64 " is not current seriesId:0x%" PRIx64,
                  seriesId, pTask->seriesId);
    SCH_ERR_RET(TSDB_CODE_SCH_IGNORE_ERROR);
  }

  if (dropExecNode) {
    SCH_RET(schDropTaskExecNode(pJob, pTask, handle, execId));
  }

  SCH_ERR_RET(schUpdateTaskExecNode(pJob, pTask, handle, execId));

  if (execId != pTask->execId || execId <= pTask->failedExecId || pTask->waitRetry) {  // ignore it
    SCH_TASK_DLOG("handle not updated since execId:%d is not latest, current execId:%d, failedExecId:%d, waitRetry:%d",
                  execId, pTask->execId, pTask->failedExecId, pTask->waitRetry);
    SCH_ERR_RET(TSDB_CODE_SCH_IGNORE_ERROR);
  }

  SCH_SET_TASK_HANDLE(pTask, handle);

  return TSDB_CODE_SUCCESS;
}

int32_t schProcessOnTaskFailure(SSchJob *pJob, SSchTask *pTask, int32_t errCode) {
  bool    needRetry = false;
  bool    moved = false;
  int32_t taskDone = 0;
  int8_t  jobStatus = 0;

  if (TSDB_CODE_SCH_IGNORE_ERROR == errCode) {
    return TSDB_CODE_SCH_IGNORE_ERROR;
  }

  // Published output can only be retried with its job. Propagate any remaining failure to the caller.
  if (pJob->earlyMainTasks && atomic_load_8(&pTask->outputPublished)) return errCode;

  pTask->failedExecId = pTask->execId;
  if (schJobNeedToStop(pJob, &jobStatus)) {
    SCH_TASK_DLOG("no more task failure processing cause of job status %s", jobTaskStatusStr(jobStatus));
    SCH_ERR_RET(TSDB_CODE_SCH_IGNORE_ERROR);
  }

  SSchJob* pParentJob = SCH_PARENT_JOB(pJob);
  if (pParentJob->concurrentSubJobs && SCH_IS_SUBQ_JOB(pJob)) {
    SCH_LOCK(SCH_READ, &pParentJob->subJobLock);
    bool published = pJob->resultReady;
    SCH_UNLOCK(SCH_READ, &pParentJob->subJobLock);
    if (published) return errCode;
  }

  int8_t taskStatus = SCH_GET_TASK_STATUS(pTask);
  if (taskStatus == JOB_TASK_STATUS_FAIL || taskStatus == JOB_TASK_STATUS_SUCC) {
    SCH_TASK_ELOG("task already done, status:%s", jobTaskStatusStr(taskStatus));
    SCH_ERR_RET(TSDB_CODE_SCH_STATUS_ERROR);
  }

  if (errCode == TSDB_CODE_SCH_TIMEOUT_ERROR) {
    SCH_LOG_TASK_WAIT_TS(pTask);
  } else {
    SCH_LOG_TASK_END_TS(pTask);
  }

  SCH_TASK_DLOG("taskOnFailure, code:%s", tstrerror(errCode));

  SCH_ERR_RET(schTaskCheckSetRetry(pJob, pTask, errCode, &needRetry));

  if (!needRetry) {
    SCH_TASK_ELOG("task failed and no more retry, code:%s", tstrerror(errCode));
    SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_FAIL);

    if (SCH_JOB_NEED_WAIT(pJob)) {
      SCH_LOCK(SCH_WRITE, &pTask->level->lock);
      pTask->level->taskFailed++;
      taskDone = pTask->level->taskSucceed + pTask->level->taskFailed;
      SCH_UNLOCK(SCH_WRITE, &pTask->level->lock);

      schUpdateJobErrCode(pJob, errCode);

      if (taskDone < pTask->level->taskNum) {
        SCH_TASK_DLOG("need to wait other tasks, doneNum:%d, allNum:%d", taskDone, pTask->level->taskNum);
        SCH_RET(TSDB_CODE_SCH_IGNORE_ERROR);
      }

      SCH_RET(atomic_load_32(&pJob->errCode));
    }
  } else {
    SCH_ERR_RET(schHandleTaskRetry(pJob, pTask));
    return TSDB_CODE_SUCCESS;
  }

  SCH_RET(errCode);
}

// Resume on the worker pool: producer callbacks already hold a task lock.
typedef struct SSchMainTaskWake {
  SSchJob* parent;
  SArray* tasks;
  SSchMainResult result;
} SSchMainTaskWake;

// Called with the root task locked. Claim the status transition under the same
// lock as retry invalidation, then deliver the result outside that lock.
static int32_t schPublishMainResult(SSchJob* job, SSchMainResult result) {
  SSchTask* root = result.task;
  int32_t code = TSDB_CODE_SUCCESS;
  SCH_LOCK(SCH_WRITE, &job->subJobLock);
  bool current = result.seriesId == job->seriesId && result.seriesId != job->invalidatedMainSeries &&
      result.execId == root->execId && result.execId > root->failedExecId &&
      SCH_GET_TASK_STATUS(root) == JOB_TASK_STATUS_PART_SUCC && SCH_GET_JOB_STATUS(job) == JOB_TASK_STATUS_EXEC;
  if (current) {
    code = schUpdateJobStatus(job, JOB_TASK_STATUS_PART_SUCC);
    if (code == TSDB_CODE_SUCCESS) atomic_store_8(&root->outputPublished, 1);
  }
  SCH_UNLOCK(SCH_WRITE, &job->subJobLock);
  if (!current) return TSDB_CODE_SUCCESS;
  if (!code) code = schProcessOnJobPartialSuccess(job);
  return code ? schProcessOnJobFailure(job, code) : TSDB_CODE_SUCCESS;
}

static int32_t schResumeMainTasks(void* param) {
  SSchMainTaskWake* wake = param;
  SSchJob* parent = wake->parent;
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < taosArrayGetSize(wake->tasks); ++i) {
    SSchFlowTask* entry = taosArrayGet(wake->tasks, i);
    SSchTask* task = entry->pTask;
    SCH_LOCK_TASK(task);
    SCH_LOCK(SCH_WRITE, &parent->subJobLock);
    bool resume = task->waitingSubquery && entry->seriesId == parent->seriesId &&
        entry->seriesId == task->seriesId && entry->execId == task->execId &&
        entry->launchSequence == atomic_load_64(&task->launchSequence);
    if (resume) task->waitingSubquery = false;
    SCH_UNLOCK(SCH_WRITE, &parent->subJobLock);
    if (resume && !schJobNeedToStop(parent, NULL)) code = schDelayLaunchTask(parent, task);
    SCH_UNLOCK_TASK(task);
    if (code) {
      (void)schHandleJobFailure(parent, code);
      break;
    }
  }
  // The root lock also serializes completion with the start of a main-job retry.
  if (!code && wake->result.task) {
    SCH_LOCK_TASK(wake->result.task);
    if (!schJobNeedToStop(parent, NULL)) code = schPublishMainResult(parent, wake->result);
    SCH_UNLOCK_TASK(wake->result.task);
  }
  taosArrayDestroy(wake->tasks);
  (void)schReleaseJob(parent->refId);
  taosMemoryFree(wake);
  return code;
}

static int32_t schWakeMainTasks(SSchJob* parent, SArray* tasks, SSchMainResult result) {
  if (!tasks && !result.task) return TSDB_CODE_SUCCESS;
  SSchMainTaskWake* wake = taosMemoryCalloc(1, sizeof(*wake));
  int32_t code = wake ? schAcquireJob(parent->refId, &wake->parent) : terrno;
  if (TSDB_CODE_SUCCESS == code) {
    wake->tasks = tasks;
    wake->result = result;
    code = taosAsyncExec(schResumeMainTasks, wake, NULL);
    if (TSDB_CODE_SUCCESS == code) return code;
    (void)schReleaseJob(parent->refId);
  }
  taosArrayDestroy(tasks);
  taosMemoryFree(wake);
  return code;
}

int32_t schProcessOnSubJobSuccess(SSchJob *pJob) {
  SSchJob* pParent = pJob->parent;
  if (pParent->concurrentSubJobs) {
    SCH_LOCK(SCH_WRITE, &pParent->subJobLock);
    if (pJob->resultReady || pJob->subJobRestarting ||
        NULL == pJob->fetchTask || pJob->fetchTask->seriesId != pJob->seriesId ||
        schJobNeedToStop(pParent, NULL)) {
      SCH_UNLOCK(SCH_WRITE, &pParent->subJobLock);
      return TSDB_CODE_SCH_IGNORE_ERROR;
    }
    pJob->resultReady = true;
    int32_t doneNum = atomic_add_fetch_32(&pParent->subJobDoneNum, 1);
    bool ready = doneNum == taosArrayGetSize(pParent->subJobs);
    SCH_JOB_DLOG("subquery result is ready, taskId:0x%" PRIx64 ", execId:%d, readySubJobs:%d",
                 pJob->fetchTask->taskId, pJob->fetchTask->execId, doneNum);
    for (int32_t i = 0; i < taosArrayGetSize(pJob->dependentJobs); ++i) {
      int32_t consumer = *(int32_t*)taosArrayGet(pJob->dependentJobs, i);
      SSchJob* pConsumer = taosArrayGetP(pParent->subJobs, consumer);
      if (--pConsumer->pendingDependencies == 0) ready = true;
    }
    SArray* waiting = pJob->waitingMainTasks;
    pJob->waitingMainTasks = NULL;
    SSchMainResult result = {0};
    if (doneNum == taosArrayGetSize(pParent->subJobs)) {
      result = pParent->pendingMainResult;
      pParent->pendingMainResult.task = NULL;
    }
    SCH_UNLOCK(SCH_WRITE, &pParent->subJobLock);
    SCH_ERR_RET(schWakeMainTasks(pParent, waiting, result));
    if (result.task) return TSDB_CODE_SUCCESS;
    return ready ? schLaunchReadySubJobs(pJob) : TSDB_CODE_SUCCESS;
  }
  int64_t doneNum = atomic_add_fetch_32(&pParent->subJobDoneNum, 1);

  if (pParent->subJobExecIdx < pParent->subJobs->size) {
    SCH_RET(schLaunchJobImpl(taosArrayGetP(pParent->subJobs, pParent->subJobExecIdx++)));
  }
  
  if (SCH_SUB_JOBS_EXEC_FINISHED(pParent, doneNum)) {
    return schLaunchJobImpl(pParent);
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t schRegisterExchangeInput(SSchJob* pJob, SSchTask* pTask, SSchTask* pParent) {
  int32_t code = TSDB_CODE_SUCCESS;
  // Reset holds the receiving task's lock while clearing its plan and childReady.
  if (pJob->earlyMainTasks && pTask->seriesId != atomic_load_64(&pJob->seriesId)) {
    return TSDB_CODE_SCH_IGNORE_ERROR;
  }
  SCH_LOCK(SCH_WRITE, &pParent->planLock);
  if (pParent->plan->execOnChildNode) {
    code = schBindParentToChildNode(pJob, pParent, &pTask->succeedAddr);
    if (TSDB_CODE_SUCCESS != code) {
      SCH_TASK_ELOG("bind parent task to child execution node failed, child:0x%" PRIx64 ", parent:0x%" PRIx64,
                    pTask->taskId, pParent->taskId);
    }
  }
  SDownstreamSourceNode source = {
      .type = QUERY_NODE_DOWNSTREAM_SOURCE,
      .clientId = pTask->clientId,
      .taskId = pTask->taskId,
      .sId = pTask->seriesId,
      .execId = pTask->execId,
      .addr = pTask->succeedAddr,
      .fetchMsgType = SCH_FETCH_TYPE(pTask),
      .localExec = SCH_IS_LOCAL_EXEC_TASK(pJob, pTask),
      .producerQueryId = pJob->queryId,
      .allowFollowerRead = schTaskAllowFollowerRead(pJob, pTask),
  };

  if (TSDB_CODE_SUCCESS == code) {
    code = qSetSubplanExecutionNode(pParent->plan, pTask->plan->id.groupId, &source);
  }
  if (TSDB_CODE_SUCCESS != code) {
    SCH_TASK_ELOG("qSetSubplanExecutionNode failed, groupId: %d", pTask->plan->id.groupId);
  }

  SCH_UNLOCK(SCH_WRITE, &pParent->planLock);
  SCH_ERR_RET(code);

  int32_t readyNum = atomic_add_fetch_32(&pParent->childReady, 1);

  if (SCH_TASK_READY_FOR_LAUNCH(readyNum, pParent)) {
    // this is a redirect process for parent task, since the original pParent task has already failed before.
    // TODO refactor optimize: update the candidate address
    // set the address from the pTask->succeedAddr, the vnode that successfully executed subquery already
    if (pParent->redirectCtx.inRedirect && (!SCH_IS_DATA_BIND_TASK(pParent))) {
      code = schSwitchTaskCandidateAddr(pJob, pParent);

      // if all vnodes are tried, let's switch the epset for each vnode for the next round
      if (pParent->retryTimes > taosArrayGetSize(pParent->candidateAddrs)) {
        SCH_ERR_RET(schUpdateCurrentEpset(pParent, pJob));
      }
    }

    SCH_TASK_DLOG("all %d children task done, start to launch parent task, TID:0x%" PRIx64, readyNum, pParent->taskId);

    pParent->seriesId = pJob->earlyMainTasks ? pTask->seriesId : pJob->seriesId;

    SCH_ERR_RET(schDelayLaunchTask(pJob, pParent));
  }
  return TSDB_CODE_SUCCESS;
}

int32_t schProcessOnTaskSuccess(SSchJob *pJob, SSchTask *pTask) {
  int32_t code = 0;
  if (pJob->earlyMainTasks && atomic_load_8(&pTask->outputPublished)) return TSDB_CODE_SCH_IGNORE_ERROR;

  SCH_TASK_TLOG("taskOnSuccess, status:%s", SCH_GET_TASK_STATUS_STR(pTask));

  SCH_LOG_TASK_END_TS(pTask);

  int32_t taskDone = atomic_add_fetch_32(&pTask->level->taskExecDoneNum, 1);

  SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_PART_SUCC);

  SCH_ERR_RET(schRecordTaskSucceedNode(pJob, pTask));
  SCH_ERR_RET(schLaunchTasksInFlowCtrlList(pJob, pTask));

  int32_t parentNum = pTask->parents ? (int32_t)taosArrayGetSize(pTask->parents) : 0;
  if (parentNum > 0) {
    if (pJob->earlyMainTasks) atomic_store_8(&pTask->outputPublished, 1);
    int32_t curPhase = SCH_GET_JOB_PHASE(pJob);
    if (curPhase == QUERY_PHASE_EXEC_DATA_QUERY) {
      (void)schCasJobPhase(pJob, curPhase, QUERY_PHASE_EXEC_WAITING_CHILDREN, false);
    }
  }
  if (parentNum == 0) {
    int32_t taskDone = 0;
    if (SCH_JOB_NEED_WAIT(pJob)) {
      SCH_LOCK(SCH_WRITE, &pTask->level->lock);
      pTask->level->taskSucceed++;
      taskDone = pTask->level->taskSucceed + pTask->level->taskFailed;
      SCH_UNLOCK(SCH_WRITE, &pTask->level->lock);

      if (taskDone < pTask->level->taskNum) {
        SCH_TASK_DLOG("wait all tasks, done:%d, all:%d", taskDone, pTask->level->taskNum);
        return TSDB_CODE_SUCCESS;
      }
      
      SCH_TASK_TLOG("taskDone number reach level task number, done:%d, total:%d", taskDone, pTask->level->taskNum);

      if (pTask->level->taskFailed > 0) {
        SCH_RET(schHandleJobFailure(pJob, pJob->errCode));
      }

      SCH_RET(schSwitchJobStatus(pJob, JOB_TASK_STATUS_PART_SUCC, NULL));
    }
    
    pJob->resNode = pTask->succeedAddr;
    pJob->fetchTask = pTask;

    if (SCH_IS_PARENT_JOB(pJob)) {
      if (pJob->earlyMainTasks) {
        SCH_LOCK(SCH_WRITE, &pJob->subJobLock);
        bool pending = pJob->subJobDoneNum < taosArrayGetSize(pJob->subJobs);
        SSchMainResult result = {.task = pTask, .seriesId = pTask->seriesId, .execId = pTask->execId};
        if (pending && result.seriesId == pJob->seriesId && result.seriesId != pJob->invalidatedMainSeries) {
          pJob->pendingMainResult = result;
          int32_t phase = SCH_GET_JOB_PHASE(pJob);
          if (phase == QUERY_PHASE_EXEC_DATA_QUERY || phase == QUERY_PHASE_EXEC_MERGE_QUERY) {
            (void)schCasJobPhase(pJob, phase, QUERY_PHASE_EXEC_WAITING_CHILDREN, false);
          }
        }
        SCH_UNLOCK(SCH_WRITE, &pJob->subJobLock);
        return pending ? TSDB_CODE_SUCCESS : schPublishMainResult(pJob, result);
      }
      SCH_RET(schSwitchJobStatus(pJob, JOB_TASK_STATUS_PART_SUCC, NULL));
    } else {
      SCH_RET(schProcessOnSubJobSuccess(pJob));
    }
  }

  for (int32_t i = 0; i < parentNum; ++i) {
    SSchTask *pParent = *(SSchTask **)taosArrayGet(pTask->parents, i);
    if (NULL == pParent) {
      SCH_TASK_ELOG("fail to get task %d pParent, parentNum:%d", i, parentNum);
      SCH_ERR_RET(TSDB_CODE_SCH_INTERNAL_ERROR);
    }

    if (pJob->earlyMainTasks) SCH_LOCK_TASK(pParent);
    code = schRegisterExchangeInput(pJob, pTask, pParent);
    if (pJob->earlyMainTasks) SCH_UNLOCK_TASK(pParent);
    SCH_ERR_RET(code);
  }

  if (!pJob->earlyMainTasks && taskDone == pTask->level->taskNum) {
    SCH_ERR_RET(schLaunchJobLowerLevel(pJob, pTask));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schRescheduleTask(SSchJob *pJob, SSchTask *pTask) {
  if (!schMgmt.cfg.enableReSchedule) {
    return TSDB_CODE_SUCCESS;
  }

  if (SCH_IS_DATA_BIND_TASK(pTask)) {
    return TSDB_CODE_SUCCESS;
  }

  if (SCH_TASK_TIMEOUT(pTask) && JOB_TASK_STATUS_EXEC == pTask->status && pJob->fetchTask != pTask &&
      taosArrayGetSize(pTask->candidateAddrs) > 1) {
    SCH_TASK_DLOG("task execId %d will be rescheduled now", pTask->execId);
    schDropTaskOnExecNode(pJob, pTask);
    taosHashClear(pTask->execNodes);

    SCH_ERR_RET(schProcessOnTaskFailure(pJob, pTask, TSDB_CODE_SCH_TIMEOUT_ERROR));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schChkUpdateRedirectCtx(SSchJob *pJob, SSchTask *pTask, bool resetRetry) {
  SSchRedirectCtx *pCtx = &pTask->redirectCtx;

  pCtx->inRedirect = true;

  if (resetRetry) {
    pCtx->startTs = taosGetTimestampMs();  //always reset startTs & retryTimes for succ task
    pTask->retryTimes = 0;

    SCH_TASK_DLOG("reset succ task retryInfo, start %d/%d redirect retry, delayExec:%.2fs, startTs:%" PRId64,
                  pTask->retryTimes, pTask->maxRetryTimes, pTask->delayExecMs / 1000.0, pCtx->startTs);
  } else {
    double elapsed = 0;
    if (pCtx->startTs <= 0) {
      pCtx->startTs = taosGetTimestampMs();
    } else {
      elapsed = (taosGetTimestampMs() - pCtx->startTs) / 1000.0;
    }

    SCH_TASK_DLOG("update failed task redirectCtx, current %d/%d redirect retry, delayExec:%.2fs, startTs:%" PRId64
                  " ,elapsed:%.2fs",
                  pTask->retryTimes, pTask->maxRetryTimes, pTask->delayExecMs / 1000.0, pCtx->startTs, elapsed);
  }

  return TSDB_CODE_SUCCESS;
}

void schResetTaskForRetry(SSchJob *pJob, SSchTask *pTask) {
  if (pJob->earlyMainTasks) {
    SCH_LOCK(SCH_WRITE, &pJob->subJobLock);
    pTask->waitingSubquery = false;
    pTask->nextSubqueryDep = 0;
    atomic_store_8(&pTask->outputPublished, 0);
    SCH_UNLOCK(SCH_WRITE, &pJob->subJobLock);
  }
  (void)atomic_add_fetch_64(&pTask->launchSequence, 1);
  int32_t flowCode = schLaunchTasksInFlowCtrlList(pJob, pTask);
  if (TSDB_CODE_SUCCESS != flowCode) {
    (void)schHandleJobFailure(pJob, flowCode);
  }
  pTask->waitRetry = true;

  if (pTask->delayTimer) {
    UNUSED(taosTmrStop(pTask->delayTimer));
  }

  schDropTaskOnExecNode(pJob, pTask);
  taosHashClear(pTask->execNodes);
  (void)schRemoveTaskFromExecList(pJob, pTask);  // ignore error
  // Relaunch must reinsert an unfinished task for result-release cleanup.
  SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_INIT);
  schDeregisterTaskHb(pJob, pTask);
  if (!pTask->target) {
    taosMemoryFreeClear(pTask->msg);
    pTask->msgLen = 0;
  }
  pTask->lastMsgType = 0;
  pTask->childReady = 0;
  TAOS_MEMSET(&pTask->succeedAddr, 0, sizeof(pTask->succeedAddr));
}

#if 0

int32_t schDoTaskRedirect(SSchJob *pJob, SSchTask *pTask, SDataBuf *pData, int32_t rspCode) {
  int32_t code = 0;

  SCH_TASK_DLOG("task will be redirected now, status:%s, code:%s", SCH_GET_TASK_STATUS_STR(pTask), tstrerror(rspCode));

  if (!NO_RET_REDIRECT_ERROR(rspCode)) {
    SCH_UPDATE_REDIRECT_CODE(pJob, rspCode);
  }

  SCH_ERR_JRET(schChkUpdateRedirectCtx(pJob, pTask, pData ? pData->pEpSet : NULL, rspCode));

  schResetTaskForRetry(pJob, pTask);

  if (SCH_IS_DATA_BIND_TASK(pTask)) {
    if (pData && pData->pEpSet) {
      SCH_ERR_JRET(schUpdateTaskCandidateAddr(pJob, pTask, pData->pEpSet));
    } else if (SYNC_SELF_LEADER_REDIRECT_ERROR(rspCode)) {
      SQueryNodeAddr *addr = taosArrayGet(pTask->candidateAddrs, pTask->candidateIdx);
      if (NULL == addr) {
        SCH_TASK_ELOG("fail to get the %dth condidateAddr, totalNum:%d", pTask->candidateIdx,
                      (int32_t)taosArrayGetSize(pTask->candidateAddrs));
        SCH_ERR_JRET(TSDB_CODE_SCH_INTERNAL_ERROR);
      }

      SEp *pEp = &addr->epSet.eps[addr->epSet.inUse];
      SCH_TASK_DLOG("task retry node %d current ep, idx:%d/%d,%s:%d, code:%s", addr->nodeId, addr->epSet.inUse,
                    addr->epSet.numOfEps, pEp->fqdn, pEp->port, tstrerror(rspCode));
    } else {
      SQueryNodeAddr *addr = taosArrayGet(pTask->candidateAddrs, pTask->candidateIdx);
      if (NULL == addr) {
        SCH_TASK_ELOG("fail to get the %dth condidateAddr, totalNum:%d", pTask->candidateIdx,
                      (int32_t)taosArrayGetSize(pTask->candidateAddrs));
        SCH_ERR_JRET(TSDB_CODE_SCH_INTERNAL_ERROR);
      }

      SCH_SWITCH_EPSET(addr);
      SCH_TASK_DLOG("switch task target node %d epset to %d/%d", addr->nodeId, addr->epSet.inUse, addr->epSet.numOfEps);
    }

    SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_INIT);

    SCH_ERR_JRET(schDelayLaunchTask(pJob, pTask));

    return TSDB_CODE_SUCCESS;
  }

  // merge plan

  pTask->childReady = 0;

  qClearSubplanExecutionNode(pTask->plan);

  // Note: current error task and upper level merge task
  if ((pData && 0 == pData->len) || NULL == pData) {
    SCH_ERR_JRET(schSwitchTaskCandidateAddr(pJob, pTask));
  }

  SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_INIT);

  int32_t childrenNum = taosArrayGetSize(pTask->children);
  for (int32_t i = 0; i < childrenNum; ++i) {
    SSchTask *pChild = taosArrayGetP(pTask->children, i);
    SCH_LOCK_TASK(pChild);
    (void)schDoTaskRedirect(pJob, pChild, NULL, rspCode);  // error handled internal
    SCH_UNLOCK_TASK(pChild);
  }

  return TSDB_CODE_SUCCESS;

_return:

  SCH_RET(schProcessOnTaskFailure(pJob, pTask, code));
}

int32_t schResetTaskSetLevelInfo(SSchJob *pJob, SSchTask *pTask) {
  SSchLevel *pLevel = pTask->level;

  SCH_TASK_DLOG("start to reset level for current task set, execDone:%d, launched:%d",
                atomic_load_32(&pLevel->taskExecDoneNum), atomic_load_32(&pLevel->taskLaunchedNum));

  if (SCH_GET_TASK_STATUS(pTask) >= JOB_TASK_STATUS_PART_SUCC) {
    (void)atomic_sub_fetch_32(&pLevel->taskExecDoneNum, 1);
  }

  (void)atomic_sub_fetch_32(&pLevel->taskLaunchedNum, 1);

  int32_t childrenNum = taosArrayGetSize(pTask->children);
  for (int32_t i = 0; i < childrenNum; ++i) {
    SSchTask *pChild = taosArrayGetP(pTask->children, i);
    if (NULL == pChild) {
      SCH_TASK_ELOG("fail to get the %dth child, childrenNum:%d", i, childrenNum);
      SCH_ERR_RET(TSDB_CODE_SCH_INTERNAL_ERROR);
    }

    SCH_LOCK_TASK(pChild);
    pLevel = pChild->level;
    (void)atomic_sub_fetch_32(&pLevel->taskExecDoneNum, 1);
    (void)atomic_sub_fetch_32(&pLevel->taskLaunchedNum, 1);
    SCH_UNLOCK_TASK(pChild);
  }

  SCH_TASK_DLOG("end to reset level for current task set, execDone:%d, launched:%d",
                atomic_load_32(&pLevel->taskExecDoneNum), atomic_load_32(&pLevel->taskLaunchedNum));

  return TSDB_CODE_SUCCESS;
}

int32_t schHandleTaskSetRetry(SSchJob *pJob, SSchTask *pTask, SDataBuf *pData, int32_t rspCode) {
  int32_t code = 0;

  SCH_ERR_JRET(schChkResetJobRetry(pJob, rspCode));

  if (SYNC_OTHER_LEADER_REDIRECT_ERROR(rspCode)) {
    if (NULL == pData->pEpSet) {
      SCH_TASK_ELOG("epset updating excepted, error:%s", tstrerror(rspCode));
      code = TSDB_CODE_INVALID_MSG;
      goto _return;
    }
  }

  SCH_TASK_DLOG("start to redirect current task set cause of error: %s", tstrerror(rspCode));

  SCH_ERR_JRET(schResetTaskSetLevelInfo(pJob, pTask));

  SCH_RESET_JOB_LEVEL_IDX(pJob);
  atomic_add_fetch_64(&pJob->seriesId, 1);

  code = schDoTaskRedirect(pJob, pTask, pData, rspCode);

  taosMemoryFreeClear(pData->pData);
  taosMemoryFreeClear(pData->pEpSet);

  SCH_RET(code);

_return:

  taosMemoryFreeClear(pData->pData);
  taosMemoryFreeClear(pData->pEpSet);

  SCH_RET(schProcessOnTaskFailure(pJob, pTask, code));
}
#endif

int32_t schPushTaskToExecList(SSchJob *pJob, SSchTask *pTask) {
  int32_t code = taosHashPut(pJob->execTasks, &pTask->taskId, sizeof(pTask->taskId), &pTask, POINTER_BYTES);
  if (0 != code) {
    if (HASH_NODE_EXIST(code)) {
      SCH_TASK_DLOG("task already in execTask list, code:0x%x", code);
      return TSDB_CODE_SUCCESS;
    }

    SCH_TASK_ELOG("taosHashPut task to execTask list failed, code:0x%x", code);
    SCH_ERR_RET(code);
  }

  SCH_TASK_TLOG("task added to execTask list, numOfTasks:%d", taosHashGetSize(pJob->execTasks));

  return TSDB_CODE_SUCCESS;
}

/*
int32_t schMoveTaskToSuccList(SSchJob *pJob, SSchTask *pTask, bool *moved) {
  if (0 != taosHashRemove(pJob->execTasks, &pTask->taskId, sizeof(pTask->taskId))) {
    SCH_TASK_WLOG("remove task from execTask list failed, may not exist, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
  } else {
    SCH_TASK_DLOG("task removed from execTask list, numOfTasks:%d", taosHashGetSize(pJob->execTasks));
  }

  int32_t code = taosHashPut(pJob->succTasks, &pTask->taskId, sizeof(pTask->taskId), &pTask, POINTER_BYTES);
  if (0 != code) {
    if (HASH_NODE_EXIST(code)) {
      *moved = true;
      SCH_TASK_ELOG("task already in succTask list, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
      SCH_ERR_RET(TSDB_CODE_SCH_STATUS_ERROR);
    }

    SCH_TASK_ELOG("taosHashPut task to succTask list failed, errno:%d", ERRNO);
    SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
  }

  *moved = true;

  SCH_TASK_DLOG("task moved to succTask list, numOfTasks:%d", taosHashGetSize(pJob->succTasks));

  return TSDB_CODE_SUCCESS;
}

int32_t schMoveTaskToFailList(SSchJob *pJob, SSchTask *pTask, bool *moved) {
  *moved = false;

  if (0 != taosHashRemove(pJob->execTasks, &pTask->taskId, sizeof(pTask->taskId))) {
    SCH_TASK_WLOG("remove task from execTask list failed, may not exist, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
  }

  int32_t code = taosHashPut(pJob->failTasks, &pTask->taskId, sizeof(pTask->taskId), &pTask, POINTER_BYTES);
  if (0 != code) {
    if (HASH_NODE_EXIST(code)) {
      *moved = true;

      SCH_TASK_WLOG("task already in failTask list, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
      SCH_ERR_RET(TSDB_CODE_SCH_STATUS_ERROR);
    }

    SCH_TASK_ELOG("taosHashPut task to failTask list failed, errno:%d", ERRNO);
    SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
  }

  *moved = true;

  SCH_TASK_DLOG("task moved to failTask list, numOfTasks:%d", taosHashGetSize(pJob->failTasks));

  return TSDB_CODE_SUCCESS;
}

int32_t schMoveTaskToExecList(SSchJob *pJob, SSchTask *pTask, bool *moved) {
  if (0 != taosHashRemove(pJob->succTasks, &pTask->taskId, sizeof(pTask->taskId))) {
    SCH_TASK_WLOG("remove task from succTask list failed, may not exist, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
  }

  int32_t code = taosHashPut(pJob->execTasks, &pTask->taskId, sizeof(pTask->taskId), &pTask, POINTER_BYTES);
  if (0 != code) {
    if (HASH_NODE_EXIST(code)) {
      *moved = true;

      SCH_TASK_ELOG("task already in execTask list, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
      SCH_ERR_RET(TSDB_CODE_SCH_STATUS_ERROR);
    }

    SCH_TASK_ELOG("taosHashPut task to execTask list failed, errno:%d", ERRNO);
    SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
  }

  *moved = true;

  SCH_TASK_DLOG("task moved to execTask list, numOfTasks:%d", taosHashGetSize(pJob->execTasks));

  return TSDB_CODE_SUCCESS;
}
*/

int32_t schTaskCheckSetRetry(SSchJob *pJob, SSchTask *pTask, int32_t errCode, bool *needRetry) {
  int64_t now = taosGetTimestampMs();
  double  el = 0.0;
  if (pTask->redirectCtx.startTs != 0) {
    el = (now - pTask->redirectCtx.startTs) / 1000.0;
  }

  if (pJob->noMoreRetry) {
    *needRetry = false;
    SCH_TASK_DLOG("task no more retry since job no more retry, retryTimes:%d/%d", pTask->retryTimes,
                  pTask->maxRetryTimes);
    return TSDB_CODE_SUCCESS;
  }

  // handle transport time out issue
  if (TSDB_CODE_SCH_TIMEOUT_ERROR == errCode) {
    pTask->maxExecTimes++;
    pTask->maxRetryTimes++;
    if (pTask->timeoutUsec < SCH_MAX_TASK_TIMEOUT_USEC) {
      pTask->timeoutUsec *= 2;
      if (pTask->timeoutUsec > SCH_MAX_TASK_TIMEOUT_USEC) {
        pTask->timeoutUsec = SCH_MAX_TASK_TIMEOUT_USEC;
      }
    }
  }

  int32_t code = schFailedTaskNeedRetry(pTask, pJob, errCode);
  if (code != TSDB_CODE_SUCCESS) {
    *needRetry = false;
    return TSDB_CODE_SUCCESS;
  }

  if (!SCH_TASK_NEED_RETRY(pTask->lastMsgType, errCode)) {
    *needRetry = false;
    SCH_TASK_DLOG("task no more retry cause of errCode, errCode:0x%x - %s", errCode, tstrerror(errCode));
    return TSDB_CODE_SUCCESS;
  }

  *needRetry = true;

  SCH_TASK_DLOG("task need the %d/%d retry, elapsedTime:%.2fs, errCode:0x%x - %s", pTask->execId + 1,
                pTask->maxRetryTimes, el, errCode, tstrerror(errCode));
  return TSDB_CODE_SUCCESS;
}

int32_t schHandleTaskRetry(SSchJob *pJob, SSchTask *pTask) {
  (void)atomic_sub_fetch_32(&pTask->level->taskLaunchedNum, 1);

  if (pTask->delayTimer) {
    UNUSED(taosTmrStop(pTask->delayTimer));
  }

  (void)schRemoveTaskFromExecList(pJob, pTask);  // ignore error
  SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_INIT);

  if (SCH_TASK_NEED_FLOW_CTRL(pJob, pTask)) {
    SCH_ERR_RET(schLaunchTasksInFlowCtrlList(pJob, pTask));
  }

  schDeregisterTaskHb(pJob, pTask);

  if (SCH_IS_DATA_BIND_TASK(pTask)) {
    pTask->delayExecMs = pTask->redirectCtx.redirectDelayMs;
    if (pTask->redirectCtx.startTs == 0) {
      pTask->redirectCtx.startTs = taosGetTimestampMs();
    }

    SCH_ERR_RET(schUpdateCurrentEpset(pTask, pJob));
  } else {
    SCH_ERR_RET(schSwitchTaskCandidateAddr(pJob, pTask));
  }

  SCH_ERR_RET(schDelayLaunchTask(pJob, pTask));
  return TSDB_CODE_SUCCESS;
}

static int32_t schSetAddrsFromNodeListImpl(SSchJob *pJob, SSchTask *pTask, uint32_t (*randFp)(void)) {
  int32_t addNum = 0;
  int32_t nodeNum = 0;

  if (pJob->nodeList) {
    nodeNum = taosArrayGetSize(pJob->nodeList);

    for (int32_t i = 0; i < nodeNum; ++i) {
      SQueryNodeLoad *nload = taosArrayGet(pJob->nodeList, i);
      SQueryNodeAddr *naddr = &nload->addr;

      if (NULL == taosArrayPush(pTask->candidateAddrs, naddr)) {
        SCH_TASK_ELOG("taosArrayPush execNode to candidate addrs failed, addNum:%d, errno:%d", addNum, ERRNO);
        SCH_ERR_RET(terrno);
      }

      SQueryNodeAddr *pAddr = taosArrayGet(pTask->candidateAddrs, addNum);
      if (NULL == pAddr) {
        SCH_TASK_ELOG("failed to get copied execNode for follower read selection, candidateAddrs:%p, addNum:%d",
                      pTask->candidateAddrs, addNum);
        SCH_ERR_RET(TSDB_CODE_SCH_INTERNAL_ERROR);
      }

      if (schTaskAllowFollowerRead(pJob, pTask) && pAddr->epSet.numOfEps > 1) {
        pAddr->epSet.inUse = randFp() % pAddr->epSet.numOfEps;
        SCH_TASK_DLOG("randomly selected replica endpoint:%d/%d for follower read", pAddr->epSet.inUse,
                      pAddr->epSet.numOfEps);
      }

      SCH_TASK_TLOG("set %dth candidate addr, id %d, inUse:%d/%d, fqdn:%s, port:%d", i, pAddr->nodeId,
                    pAddr->epSet.inUse, pAddr->epSet.numOfEps, SCH_GET_CUR_EP(pAddr)->fqdn,
                    SCH_GET_CUR_EP(pAddr)->port);

      ++addNum;
    }
  }

  if (addNum <= 0) {
    SCH_TASK_ELOG("no available execNode as candidates, nodeNum:%d", nodeNum);
    SCH_ERR_RET(TSDB_CODE_TSC_NO_EXEC_NODE);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schSetAddrsFromNodeList(SSchJob *pJob, SSchTask *pTask) {
  return schSetAddrsFromNodeListImpl(pJob, pTask, taosRand);
}

int32_t schSetTaskCandidateAddrsImpl(SSchJob *pJob, SSchTask *pTask, uint32_t (*randFp)(void)) {
  if (NULL != pTask->candidateAddrs) {
    return TSDB_CODE_SUCCESS;
  }

  pTask->candidateAddrs = taosArrayInit(SCHEDULE_DEFAULT_MAX_NODE_NUM, sizeof(SQueryNodeAddr));
  if (NULL == pTask->candidateAddrs) {
    SCH_TASK_ELOG("taosArrayInit %d candidate addrs failed", SCHEDULE_DEFAULT_MAX_NODE_NUM);
    SCH_ERR_RET(terrno);
  }

  const SQueryNodeAddr *pExecNode = schTaskGetExecNode(pTask);
  if (pExecNode->epSet.numOfEps > 0) {
    if (NULL == taosArrayPush(pTask->candidateAddrs, pExecNode)) {
      SCH_TASK_ELOG("taosArrayPush execNode to candidate addrs failed, errno:%d", ERRNO);
      SCH_ERR_RET(terrno);
    }

    SCH_TASK_TLOG("use execNode in plan as candidate addr, numOfEps:%d", pExecNode->epSet.numOfEps);

    SQueryNodeAddr *pAddr = taosArrayGet(pTask->candidateAddrs, 0);
    if (NULL == pAddr) {
      SCH_TASK_ELOG("failed to get copied execNode for follower read selection, candidateAddrs:%p", pTask->candidateAddrs);
      SCH_ERR_RET(TSDB_CODE_SCH_INTERNAL_ERROR);
    }
    if (schTaskAllowFollowerRead(pJob, pTask) && pAddr->epSet.numOfEps > 1) {
      pAddr->epSet.inUse = randFp() % pAddr->epSet.numOfEps;
      SCH_TASK_DLOG("randomly selected replica endpoint:%d/%d for follower read", pAddr->epSet.inUse,
                    pAddr->epSet.numOfEps);
    }

    return TSDB_CODE_SUCCESS;
  }

  if (SCH_IS_DATA_BIND_TASK(pTask)) {
    SCH_TASK_ELOG("no execNode specified for data src task, numOfEps:%d", pExecNode->epSet.numOfEps);
    SCH_ERR_RET(TSDB_CODE_SCH_INTERNAL_ERROR);
  }

  SCH_ERR_RET(schSetAddrsFromNodeListImpl(pJob, pTask, randFp));

  pTask->candidateIdx = randFp() % taosArrayGetSize(pTask->candidateAddrs);
  return TSDB_CODE_SUCCESS;
}

int32_t schSetTaskCandidateAddrs(SSchJob *pJob, SSchTask *pTask) {
  return schSetTaskCandidateAddrsImpl(pJob, pTask, taosRand);
}

#if 0
int32_t schUpdateTaskCandidateAddr(SSchJob *pJob, SSchTask *pTask, SEpSet *pEpSet) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (NULL == pTask->candidateAddrs || 1 != taosArrayGetSize(pTask->candidateAddrs)) {
    SCH_TASK_ELOG("not able to update cndidate addr, addr num %d",
                  (int32_t)(pTask->candidateAddrs ? taosArrayGetSize(pTask->candidateAddrs) : 0));
    SCH_ERR_RET(TSDB_CODE_APP_ERROR);
  }

  SQueryNodeAddr *pAddr = taosArrayGet(pTask->candidateAddrs, 0);
  if (NULL == pAddr) {
    SCH_TASK_ELOG("fail to get task 0th condidataAddr, totalNum:%d", (int32_t)taosArrayGetSize(pTask->candidateAddrs));
    SCH_ERR_RET(TSDB_CODE_SCH_INTERNAL_ERROR);
  }

  char *origEpset = NULL;
  char *newEpset = NULL;

  SCH_ERR_RET(schDumpEpSet(&pAddr->epSet, &origEpset));
  SCH_ERR_JRET(schDumpEpSet(pEpSet, &newEpset));

  SCH_TASK_DLOG("update task target node %d epset from %s to %s", pAddr->nodeId, origEpset, newEpset);

  TAOS_MEMCPY(&pAddr->epSet, pEpSet, sizeof(pAddr->epSet));

_return:

  taosMemoryFree(origEpset);
  taosMemoryFree(newEpset);

  return code;
}
#endif

int32_t schSwitchTaskCandidateAddr(SSchJob *pJob, SSchTask *pTask) {
  SQueryNodeAddr *pAddr = NULL;
  int32_t         code = 0;

  int32_t candidateNum = taosArrayGetSize(pTask->candidateAddrs);
  if (candidateNum <= 1) {
    goto _return;
  }

  switch (schMgmt.cfg.schPolicy) {
    case SCH_LOAD_SEQ:
    case SCH_ALL:
    default:
      if (++pTask->candidateIdx >= candidateNum) {
        pTask->candidateIdx = 0;
      }
      break;
    case SCH_RANDOM: {
      int32_t lastIdx = pTask->candidateIdx;
      while (lastIdx == pTask->candidateIdx) {
        pTask->candidateIdx = taosRand() % candidateNum;
      }
      break;
    }
  }

_return:
  code = schGetTaskCurrentNodeAddr(pTask, pJob, &pAddr);
  if (code == TSDB_CODE_SUCCESS) {
    SCH_TASK_DLOG("switch task exec on candidateIdx:%d/%d, vgId:%d", pTask->candidateIdx, candidateNum, pAddr->nodeId);
  }
  return code;
}

int32_t schRemoveTaskFromExecList(SSchJob *pJob, SSchTask *pTask) {
  int32_t code = taosHashRemove(pJob->execTasks, &pTask->taskId, sizeof(pTask->taskId));
  if (code) {
    SCH_TASK_WLOG("task already not in execTask list, code:0x%x", code);
  }

  return TSDB_CODE_SUCCESS;
}

void schDropTaskOnExecNode(SSchJob *pJob, SSchTask *pTask) {
  if (NULL == pTask->execNodes) {
    SCH_TASK_DLOG("no exec address, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
    return;
  }

  int32_t size = (int32_t)taosHashGetSize(pTask->execNodes);
  if (size <= 0) {
    SCH_TASK_DLOG("task has no execNodes, no need to drop it, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
    return;
  }

  int32_t       i = 0;
  SSchNodeInfo *nodeInfo = taosHashIterate(pTask->execNodes, NULL);
  while (nodeInfo) {
    if (nodeInfo->handle && !nodeInfo->dropSent) {
      SCH_SET_TASK_HANDLE(pTask, nodeInfo->handle);
      void *pExecId = taosHashGetKey(nodeInfo, NULL);
      if (TSDB_CODE_SUCCESS == schBuildAndSendMsg(pJob, pTask, &nodeInfo->addr, TDMT_SCH_DROP_TASK, pExecId)) {
        nodeInfo->dropSent = true;
        SCH_TASK_DLOG("start to drop task's %dth execNode", i);
      }
    } else {
      SCH_TASK_DLOG("no need to drop task %dth execNode", i);
    }

    ++i;
    nodeInfo = taosHashIterate(pTask->execNodes, nodeInfo);
  }

  SCH_TASK_DLOG("task has been dropped on %d exec nodes", size);
}

int32_t schNotifyTaskOnExecNode(SSchJob *pJob, SSchTask *pTask, ETaskNotifyType type) {
  int32_t size = (int32_t)taosHashGetSize(pTask->execNodes);
  if (size <= 0) {
    SCH_TASK_DLOG("task no exec address to notify, status:%s", SCH_GET_TASK_STATUS_STR(pTask));
    return TSDB_CODE_SUCCESS;
  }

  int32_t       i = 0;
  SSchNodeInfo *nodeInfo = taosHashIterate(pTask->execNodes, NULL);
  while (nodeInfo) {
    if (nodeInfo->handle && !nodeInfo->dropSent) {
      SCH_SET_TASK_HANDLE(pTask, nodeInfo->handle);
      SCH_ERR_RET(schBuildAndSendMsg(pJob, pTask, &nodeInfo->addr, TDMT_SCH_TASK_NOTIFY, &type));
      SCH_TASK_DLOG("start to notify %d to task's %dth execNode", type, i);
    } else {
      SCH_TASK_DLOG("no need to notify %d to task %dth execNode", type, i);
    }

    ++i;
    nodeInfo = taosHashIterate(pTask->execNodes, nodeInfo);
  }

  SCH_TASK_DLOG("task has been notified %d on %d exec nodes", type, size);
  return TSDB_CODE_SUCCESS;
}

int32_t schProcessOnTaskStatusRsp(SQueryNodeEpId *pEpId, SArray *pStatusList) {
  int32_t   taskNum = (int32_t)taosArrayGetSize(pStatusList);
  SSchTask *pTask = NULL;
  SSchJob  *pJob = NULL;

  qDebug("%d task status in hb rsp from nodeId:%d, fqdn:%s, port:%d", taskNum, pEpId->nodeId, pEpId->ep.fqdn,
         pEpId->ep.port);

  for (int32_t i = 0; i < taskNum; ++i) {
    STaskStatus *pStatus = taosArrayGet(pStatusList, i);
    if (NULL == pStatus) {
      qError("fail to get the %dth task status in hb rsp, taskNum:%d", i, taskNum);
      continue;
    }

    int32_t code = 0;

    qDebug("QID:0x%" PRIx64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", EID:%d task status in server: %s", pStatus->queryId,
           pStatus->clientId, pStatus->taskId, pStatus->execId, jobTaskStatusStr(pStatus->status));

    if (schProcessOnCbBegin(&pJob, &pTask, pStatus->queryId, pStatus->refId, pStatus->subJobId, pStatus->taskId)) {
      continue;
    }

    if (pStatus->execId != pTask->execId) {
      // TODO
      SCH_TASK_DLOG("execId %d mismatch current execId %d", pStatus->execId, pTask->execId);
      schProcessOnCbEnd(pJob, pTask, 0);
      continue;
    }

    if (pStatus->status == JOB_TASK_STATUS_FAIL) {
      // RECORD AND HANDLE ERROR!!!!
      schProcessOnCbEnd(pJob, pTask, 0);
      continue;
    }

    if (pStatus->status == JOB_TASK_STATUS_INIT) {
      code = schRescheduleTask(pJob, pTask);
    }

    schProcessOnCbEnd(pJob, pTask, code);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t schHandleExplainRes(SArray *pExplainRes) {
  int32_t code = 0;
  int32_t resNum = taosArrayGetSize(pExplainRes);
  if (resNum <= 0) {
    goto _return;
  }

  SSchTask *pTask = NULL;
  SSchJob  *pJob = NULL;

  for (int32_t i = 0; i < resNum; ++i) {
    SExplainLocalRsp *localRsp = taosArrayGet(pExplainRes, i);
    if (NULL == localRsp) {
      qError("fail to get the %dth LOCAL explain rsp msg, total:%d", i, resNum);
      continue;
    }

    qDebug("QID:0x%" PRIx64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", begin to handle LOCAL explain rsp msg",
           localRsp->qId, localRsp->cId, localRsp->tId);

    pJob = NULL;
    (void)schAcquireJob(localRsp->rId, &pJob);
    if (NULL == pJob) {
      qWarn("QID:0x%" PRIx64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 " job no exist, may be dropped, refId:0x%" PRIx64,
            localRsp->qId, localRsp->cId, localRsp->tId, localRsp->rId);
      SCH_ERR_JRET(TSDB_CODE_QRY_JOB_NOT_EXIST);
    }

    int8_t status = 0;
    if (schJobNeedToStop(pJob, &status)) {
      SCH_TASK_DLOG("will not do further processing cause of job status %s", jobTaskStatusStr(status));
      (void)schReleaseJob(pJob->refId);
      SCH_ERR_JRET(TSDB_CODE_SCH_IGNORE_ERROR);
    }

    code = schGetTaskInJob(pJob, localRsp->tId, &pTask);

    if (TSDB_CODE_SUCCESS == code) {
      code = schProcessExplainRsp(pJob, pTask, &localRsp->rsp);
    }

    (void)schReleaseJob(pJob->refId);

    qDebug("QID:0x%" PRIx64 ", CID:0x%" PRIx64 ", TID:0x%" PRIx64 ", end to handle LOCAL explain rsp msg, code:%x",
           localRsp->qId, localRsp->cId, localRsp->tId, code);

    SCH_ERR_JRET(code);

    localRsp->rsp.numOfPlans = 0;
    localRsp->rsp.subplanInfo = NULL;
    pTask = NULL;
  }

_return:

  for (int32_t i = 0; i < resNum; ++i) {
    SExplainLocalRsp *localRsp = taosArrayGet(pExplainRes, i);
    if (NULL == localRsp) {
      qError("in _return fail to get the %dth LOCAL explain rsp msg, total:%d", i, resNum);
      continue;
    }

    tFreeSExplainRsp(&localRsp->rsp);
  }

  taosArrayDestroy(pExplainRes);

  SCH_RET(code);
}

static int32_t schEncodeTemplateTask(SSchJob *pJob, SSchTask *pTask, char **msg, int32_t *len) {
  SSchPlanBodyCache *cache = pTask->cachedBody;
  char *body = atomic_load_ptr(&cache->body);
  if (!body) {
    int32_t code = TSDB_CODE_SUCCESS;
    SCH_LOCK(SCH_WRITE, &pJob->planBodyCacheLock);
    body = atomic_load_ptr(&cache->body);
    if (!body) {
      code = qSubPlanBuildInvariantBody(pTask->plan, &body, &cache->len);
      if (code == TSDB_CODE_SUCCESS) atomic_store_ptr(&cache->body, body);
    }
    SCH_UNLOCK(SCH_WRITE, &pJob->planBodyCacheLock);
    SCH_ERR_RET(code);
  }
  return qSubPlanAssembleMsg(pTask->plan, body, cache->len, pTask->target, msg, len);
}

int32_t schPrepareLocalTaskPlan(SSchJob *pJob, SSchTask *pTask) {
  if (!pTask->target || pTask->localPlan) return TSDB_CODE_SUCCESS;
  char *msg = NULL;
  int32_t len = 0;
  SCH_ERR_RET(schEncodeTemplateTask(pJob, pTask, &msg, &len));
  int32_t code = qMsgToSubplan(msg, len, &pTask->localPlan);
  taosMemoryFree(msg);
  return code;
}

static int32_t schTaskPlanToString(SSchTask *pTask, char **msg, int32_t *len) {
  if (!pTask->target) return qSubPlanToString(pTask->plan, msg, len);
  SSubplan instance = *pTask->plan;
  instance.id.subplanId = pTask->target->subplanId;
  instance.execNode = pTask->target->execNode;
  instance.execNodeStat = pTask->target->execNodeStat;
  return qSubPlanToString(&instance, msg, len);
}

int32_t schLaunchRemoteTask(SSchJob *pJob, SSchTask *pTask) {
  SSubplan *plan = pTask->plan;
  int32_t   code = 0;

  if (NULL == pTask->msg) {  // TODO add more detailed reason for failure
    SCH_LOCK(SCH_WRITE, &pTask->planLock);
    code = pTask->target ? schEncodeTemplateTask(pJob, pTask, &pTask->msg, &pTask->msgLen)
                         : qSubPlanToMsg(plan, &pTask->msg, &pTask->msgLen);
    if (TSDB_CODE_SUCCESS == code && tsQueryPlannerTrace) {
      if (SUBPLAN_TYPE_MODIFY == plan->subplanType && !plan->pNode) {
        SDataInserterNode *insert = (SDataInserterNode *)plan->pDataSink;
        SCH_TASK_DLOG("MODIFY plan, tables:%d, payload size:%u", insert ? insert->numOfTables : 0,
                      insert ? insert->size : 0);
      } else {
        char   *msg = NULL;
        int32_t msgLen = 0;
        int32_t traceCode = schTaskPlanToString(pTask, &msg, &msgLen);
        if (TSDB_CODE_SUCCESS == traceCode) {
          SCH_TASK_DLOGL("physical plan len:%d, %s", msgLen, msg);
          taosMemoryFree(msg);
        } else {
          SCH_TASK_WLOG("plan trace failed, code:%s", tstrerror(traceCode));
        }
      }
    }
    SCH_UNLOCK(SCH_WRITE, &pTask->planLock);

    if (TSDB_CODE_SUCCESS != code) {
      SCH_TASK_ELOG("failed to create physical plan, code:%s, msg:%p, len:%d", tstrerror(code), pTask->msg,
                    pTask->msgLen);
      SCH_ERR_RET(code);
    }
  }

  SCH_ERR_RET(schSetTaskCandidateAddrs(pJob, pTask));

  if (SCH_IS_QUERY_JOB(pJob)) {
    SCH_ERR_RET(schEnsureHbConnection(pJob, pTask));
  }

  SCH_RET(schBuildAndSendMsg(pJob, pTask, NULL, plan->msgType, NULL));
}

int32_t schLaunchLocalTask(SSchJob *pJob, SSchTask *pTask) {
  // SCH_ERR_JRET(schSetTaskCandidateAddrs(pJob, pTask));
  if (NULL == schMgmt.queryMgmt) {
    void* p = NULL;
    SCH_ERR_RET(qWorkerInit(NODE_TYPE_CLIENT, CLIENT_HANDLE, &p, NULL));
    if (atomic_val_compare_exchange_ptr(&schMgmt.queryMgmt, NULL, p)) {
      qWorkerDestroy(&p);
    }
  }

  SArray *explainRes = NULL;
  int32_t code = 0;
  SQWMsg  qwMsg = {0};
  qwMsg.msgInfo.taskType = (pJob->attr.type == JOB_TYPE_HQUERY)? TASK_TYPE_HQUERY:TASK_TYPE_QUERY;
  qwMsg.msgInfo.explain = SCH_IS_EXPLAIN_JOB(pJob);
  qwMsg.msgInfo.needFetch = SCH_TASK_NEED_FETCH(pTask);
  SCH_ERR_RET(schPrepareLocalTaskPlan(pJob, pTask));
  qwMsg.msg = pTask->localPlan ? pTask->localPlan : pTask->plan;
  qwMsg.subQType = schExchangeChildPreprocType(pJob, pTask);
  qwMsg.msgType = pTask->plan->msgType;
  qwMsg.connInfo.handle = pJob->conn.pTrans;
  qwMsg.pWorkerCb = pJob->pWorkerCb;

  if (SCH_IS_EXPLAIN_JOB(pJob)) {
    explainRes = taosArrayInit(pJob->taskNum, sizeof(SExplainLocalRsp));
    if (NULL == explainRes) {
      SCH_ERR_RET(terrno);
    }
  }

  atomic_store_8(&pJob->execDispatched, 1);
  SCH_ERR_JRET(qWorkerProcessLocalQuery(schMgmt.queryMgmt, pJob->seriesId, pJob->queryId, pTask->clientId, pTask->taskId,
                                        pJob->refId, pTask->execId, &qwMsg, explainRes));

  if (SCH_IS_EXPLAIN_JOB(pJob)) {
    SCH_ERR_RET(schHandleExplainRes(explainRes));
    explainRes = NULL;
  }

  SCH_ERR_RET(schProcessOnTaskSuccess(pJob, pTask));

_return:

  taosArrayDestroy(explainRes);

  SCH_RET(code);
}

int32_t schLaunchTaskImpl(void *param) {
  SSchTaskCtx *pCtx = (SSchTaskCtx *)param;
  SSchJob     *pJob = NULL, *pParent = NULL;

  pParent = pCtx->pParent;
  if (NULL == pParent) {
    (void)schAcquireJob(pCtx->jobRid, &pParent);
  }
  if (NULL == pParent) {
    qDebug("job refId 0x%" PRIx64 " no longer exists", pCtx->jobRid);
    taosMemoryFree(param);
    SCH_RET(TSDB_CODE_SCH_JOB_IS_DROPPING);
  }

  if (pCtx->subJobId >= 0) {
    pJob = taosArrayGetP(pParent->subJobs, pCtx->subJobId);
    if (NULL == pJob) {
      qDebug("subJobId %d not found in subJobs, totalSubJobNum:%d", pCtx->subJobId, (int32_t)taosArrayGetSize(pParent->subJobs));
      (void)schReleaseJob(pParent->refId);

      taosMemoryFree(param);
      SCH_RET(TSDB_CODE_SCH_INTERNAL_ERROR);
    }
  } else {
    pJob = pParent;
  }

  SSchTask *pTask = pCtx->pTask;

  if (pCtx->lockTask) {
    SCH_LOCK_TASK(pTask);
  }

  int8_t  status = 0;
  int32_t code = 0;

  if (NULL != pCtx->pParent &&
      (pCtx->seriesId != pTask->seriesId || pCtx->execId != pTask->execId ||
       pCtx->launchSequence != atomic_load_64(&pTask->launchSequence))) {
    goto _return;
  }

  if (atomic_load_64(&pTask->seriesId) < atomic_load_64(&pJob->seriesId)) {
    SCH_TASK_DLOG("task seriesId:0x%" PRIx64 " is smaller than job seriesId:0x%" PRIx64 ", skip launch",
                  pTask->seriesId, pJob->seriesId);
    goto _return;
  }

  pTask->execId++;
  pTask->retryTimes++;
  pTask->waitRetry = false;

  (void)atomic_add_fetch_32(&pTask->level->taskLaunchedNum, 1);

  SCH_TASK_TLOG("start to launch %s task, execId %d, retry %d",
                SCH_IS_LOCAL_EXEC_TASK(pJob, pTask) ? "LOCAL" : "REMOTE", pTask->execId, pTask->retryTimes);

  SCH_LOG_TASK_START_TS(pTask);

  if (schJobNeedToStop(pJob, &status)) {
    SCH_TASK_DLOG("no need to launch task cause of job status %s", jobTaskStatusStr(status));
    SCH_ERR_JRET(TSDB_CODE_SCH_IGNORE_ERROR);
  }

  if (SCH_GET_TASK_STATUS(pTask) != JOB_TASK_STATUS_EXEC) {
    SCH_ERR_JRET(schPushTaskToExecList(pJob, pTask));
    SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_EXEC);
  }

  if (SCH_IS_LOCAL_EXEC_TASK(pJob, pTask)) {
    SCH_ERR_JRET(schLaunchLocalTask(pJob, pTask));
  } else {
    SCH_ERR_JRET(schLaunchRemoteTask(pJob, pTask));
  }

#if 0
  if (SCH_IS_QUERY_JOB(pJob)) {
    SCH_ERR_JRET(schEnsureHbConnection(pJob, pTask));
  }
#endif

_return:

  if (SCH_PARENT_JOB(pJob)->concurrentSubJobs && schJobNeedToStop(pJob, NULL)) {
    schDropTaskOnExecNode(pJob, pTask);
  }

  if (pJob && (pCtx->lockTask || pJob->taskNum >= SCH_MIN_AYSNC_EXEC_NUM)) {
    if (code) {
      int32_t flowCode = schLaunchTasksInFlowCtrlList(pJob, pTask);
      if (TSDB_CODE_SUCCESS != flowCode) {
        SCH_TASK_ELOG("release failed task quota failed, code:%s", tstrerror(flowCode));
      }
      code = schProcessOnTaskFailure(pJob, pTask, code);
    }
    if (code) {
      code = schHandleJobFailure(pJob, code);
    }
  }

  if (pCtx->lockTask) {
    SCH_UNLOCK_TASK(pTask);
  }

  (void)schReleaseJob(pParent->refId);

  taosMemoryFree(param);

  SCH_RET(code);
}

static int32_t schQueueTaskLaunch(SSchJob *pJob, SSchTask *pTask, const SSchFlowTask* pExpected) {
  if (!mayCreateAsyncWork()) {
    SCH_ERR_RET(TSDB_CODE_APP_IS_STOPPING);
  }

  SSchTaskCtx *param = taosMemoryCalloc(1, sizeof(SSchTaskCtx));
  if (NULL == param) {
    SCH_ERR_RET(terrno);
  }

  param->jobRid = pJob->refId;
  param->subJobId = pJob->subJobId;
  param->pTask = pTask;
  int32_t code = schAcquireJob(pJob->refId, &param->pParent);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(param);
    return code;
  }
  param->seriesId = pExpected ? pExpected->seriesId : pTask->seriesId;
  param->execId = pExpected ? pExpected->execId : pTask->execId;
  param->launchSequence = pExpected ? pExpected->launchSequence : atomic_load_64(&pTask->launchSequence);

  if (NULL != pExpected || SCH_PARENT_JOB(pJob)->concurrentSubJobs ||
      (pJob->taskNum >= SCH_MIN_AYSNC_EXEC_NUM && !pJob->attr.inlineTaskLaunch)) {
    param->lockTask = true;
    if (pJob->attr.inlineTaskLaunch) {
      // A flow wakeup can run under another task's lock. The caller drains
      // these launches on this runtime after leaving the callback or job startup.
      SSchJob *pParent = param->pParent;
      SCH_LOCK(SCH_WRITE, &pParent->flowLock);
      param->nextInline = pParent->inlineFlowTasks;
      pParent->inlineFlowTasks = param;
      SCH_UNLOCK(SCH_WRITE, &pParent->flowLock);
      return TSDB_CODE_SUCCESS;
    }
    code = taosAsyncExec(schLaunchTaskImpl, param, NULL);
    if (TSDB_CODE_SUCCESS != code) {
      (void)schReleaseJob(pJob->refId);
      taosMemoryFree(param);
    }
    return code;
  } else {
    SCH_ERR_RET(schLaunchTaskImpl(param));
  }

  return TSDB_CODE_SUCCESS;
}

void schDrainInlineFlowTasks(SSchJob *pJob) {
  if (!pJob->attr.inlineTaskLaunch) return;

  SSchJob *pParent = SCH_PARENT_JOB(pJob);
  for (;;) {
    SCH_LOCK(SCH_WRITE, &pParent->flowLock);
    SSchTaskCtx *pCtx = pParent->inlineFlowTasks;
    if (pCtx) pParent->inlineFlowTasks = pCtx->nextInline;
    SCH_UNLOCK(SCH_WRITE, &pParent->flowLock);
    if (NULL == pCtx) break;
    (void)schLaunchTaskImpl(pCtx);  // Handles task and job errors before returning.
  }
}

int32_t schAsyncLaunchTaskImpl(SSchJob* pJob, SSchTask* pTask) {
  return schQueueTaskLaunch(pJob, pTask, NULL);
}

int32_t schAsyncLaunchFlowTask(SSchJob* pJob, const SSchFlowTask* pEntry) {
  return schQueueTaskLaunch(pJob, pEntry->pTask, pEntry);
}

// Note: no more error processing, handled in function internal
int32_t schLaunchTask(SSchJob *pJob, SSchTask *pTask) {
  bool    enough = false;
  int32_t code = 0;

  SCH_SET_TASK_HANDLE(pTask, NULL);

  if (SCH_TASK_NEED_FLOW_CTRL(pJob, pTask)) {
    SCH_ERR_JRET(schCheckIncTaskFlowQuota(pJob, pTask, &enough));

    if (enough) {
      SCH_ERR_JRET(schAsyncLaunchTaskImpl(pJob, pTask));
    }
  } else {
    SCH_ERR_JRET(schAsyncLaunchTaskImpl(pJob, pTask));
  }

  return TSDB_CODE_SUCCESS;

_return:
  SCH_RET(schProcessOnTaskFailure(pJob, pTask, code));
}

void schHandleTimerEvent(void *param, void *tmrId) {
  SSchTimerParam *pTimerParam = (SSchTimerParam *)param;
  SSchTask       *pTask = NULL;
  SSchJob        *pJob = NULL;
  int32_t         code = 0;

  qDebug("delayTimer:%" PRIuPTR " is launched", (uintptr_t)tmrId);

  int64_t  rId = pTimerParam->rId;
  uint64_t queryId = pTimerParam->queryId;
  uint64_t taskId = pTimerParam->taskId;
  int32_t subJobId = pTimerParam->subJobId;

  if (schProcessOnCbBegin(&pJob, &pTask, queryId, rId, subJobId, taskId)) {
    return;
  }

  if (0 == atomic_load_8(&pTask->delayLaunchPar.exit)) {
    code = schLaunchTask(pJob, pTask);
  } else {
    SCH_TASK_DLOG("task will not be launched since query job exiting, status: %d", pTask->status);
  }

  schProcessOnCbEnd(pJob, pTask, code);
}

// Called only after the task's ordinary exchange inputs are ready. Register on
// the first missing source under the same lock that publishes resultReady.
static int32_t schWaitForTaskSubqueries(SSchJob* job, SSchTask* task, bool* waiting) {
  int32_t code = TSDB_CODE_SUCCESS;
  SArray* deps = task->plan->subqueryDepsKnown ? task->plan->pSubqueryDeps : job->pDag->pSubqueryDeps;
  SCH_LOCK(SCH_WRITE, &job->subJobLock);
  if (!task->waitingSubquery) {
    for (; task->nextSubqueryDep < taosArrayGetSize(deps); ++task->nextSubqueryDep) {
      int32_t idx = *(int32_t*)taosArrayGet(deps, task->nextSubqueryDep);
      SSchJob* producer = taosArrayGetP(job->subJobs, idx);
      if (producer->resultReady) continue;
      if (!producer->waitingMainTasks) producer->waitingMainTasks = taosArrayInit(4, sizeof(SSchFlowTask));
      SSchFlowTask entry = {.pTask = task, .seriesId = task->seriesId, .execId = task->execId,
                            .launchSequence = atomic_load_64(&task->launchSequence)};
      if (!producer->waitingMainTasks || !taosArrayPush(producer->waitingMainTasks, &entry)) {
        code = terrno;
      } else {
        task->waitingSubquery = true;
      }
      break;
    }
  }
  *waiting = task->waitingSubquery;
  SCH_UNLOCK(SCH_WRITE, &job->subJobLock);
  return code;
}

int32_t schDelayLaunchTask(SSchJob *pJob, SSchTask *pTask) {
  if (pJob->earlyMainTasks) {
    bool waiting = false;
    SCH_ERR_RET(schWaitForTaskSubqueries(pJob, pTask, &waiting));
    if (waiting) return TSDB_CODE_SUCCESS;
  }
  if (pTask->delayExecMs > 0) {
    pTask->delayLaunchPar.rId = pJob->refId;
    pTask->delayLaunchPar.queryId = pJob->queryId;
    pTask->delayLaunchPar.taskId = pTask->taskId;
    pTask->delayLaunchPar.subJobId = pJob->subJobId;

    SCH_ERR_RET(schPushTaskToExecList(pJob, pTask));
    SCH_SET_TASK_STATUS(pTask, JOB_TASK_STATUS_EXEC);

    if (NULL == pTask->delayTimer) {
      pTask->delayTimer = taosTmrStart(schHandleTimerEvent, pTask->delayExecMs, (void *)&pTask->delayLaunchPar, schMgmt.timer);
      if (NULL == pTask->delayTimer) {
        SCH_TASK_ELOG("start delay timer failed, handle:%p", schMgmt.timer);
        SCH_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
      }

      SCH_TASK_DLOG("task delayTimer:%" PRIuPTR " is started to launch task after:%.2fs", (uintptr_t)pTask->delayTimer,
                    pTask->delayExecMs/1000.0);
      return TSDB_CODE_SUCCESS;
    }

    if (taosTmrReset(schHandleTimerEvent, pTask->delayExecMs, (void *)&pTask->delayLaunchPar, schMgmt.timer,
                     &pTask->delayTimer)) {
      SCH_TASK_ELOG("taosTmrReset delayExec timer failed, handle:%p, tmr:%" PRIuPTR, schMgmt.timer,
                    (uintptr_t)pTask->delayTimer);
    } else {
      SCH_TASK_DLOG("task start in %.2fs later by handler:%p, tmr:%" PRIuPTR, pTask->delayExecMs / 1000.0,
                    schMgmt.timer, (uintptr_t)pTask->delayTimer);
    }

    return TSDB_CODE_SUCCESS;
  }

  SCH_RET(schLaunchTask(pJob, pTask));
}

int32_t schLaunchLevelTasks(SSchJob *pJob, SSchLevel *level) {
  SCH_ERR_RET(schChkJobNeedFlowCtrl(pJob, level));

  for (int32_t i = 0; i < level->taskNum; ++i) {
    SSchTask *pTask = taosArrayGet(level->subTasks, i);
    pTask->failedSeriesId = pJob->seriesId - 1;
    pTask->seriesId = pJob->seriesId;
    
    SCH_TASK_TLOG("task sId is set:%" PRIx64, pTask->seriesId);
    SCH_ERR_RET(schDelayLaunchTask(pJob, pTask));
  }

  return TSDB_CODE_SUCCESS;
}

void schDropTaskInHashList(SSchJob *pJob, SHashObj *list) {
  if (!SCH_JOB_NEED_DROP(pJob)) {
    return;
  }

  void *pIter = taosHashIterate(list, NULL);
  while (pIter) {
    SSchTask *pTask = *(SSchTask **)pIter;

    if (pTask->delayTimer) {
      schStopTaskDelayTimer(pJob, pTask, true);
    }

    SCH_LOCK_TASK(pTask);
    schDropTaskOnExecNode(pJob, pTask);
    SCH_UNLOCK_TASK(pTask);

    pIter = taosHashIterate(list, pIter);
  }
}

int32_t schNotifyTaskInHashList(SSchJob *pJob, SHashObj *list, ETaskNotifyType type, SSchTask *pCurrTask) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (NULL != pCurrTask) {
    SCH_ERR_RET(schNotifyTaskOnExecNode(pJob, pCurrTask, type));
  }
  
  void *pIter = taosHashIterate(list, NULL);
  while (pIter) {
    SSchTask *pTask = *(SSchTask **)pIter;
    if (pTask != pCurrTask) {
      SCH_LOCK_TASK(pTask);
      code = schNotifyTaskOnExecNode(pJob, pTask, type);
      SCH_UNLOCK_TASK(pTask);

      if (TSDB_CODE_SUCCESS != code) {
        break;
      }
    }

    pIter = taosHashIterate(list, pIter);
  }

  SCH_RET(code);
}

int32_t schExecRemoteFetch(SSchJob *pJob, SSchTask *pTask) {
  SCH_RET(schBuildAndSendMsg(pJob, pJob->fetchTask, &pJob->resNode, SCH_FETCH_TYPE(pJob->fetchTask), NULL));
}

int32_t schExecLocalFetch(SSchJob *pJob, SSchTask *pTask) {
  void   *pRsp = NULL;
  int32_t code = 0;
  SArray *explainRes = NULL;

  if (SCH_IS_EXPLAIN_JOB(pJob)) {
    explainRes = taosArrayInit(pJob->taskNum, sizeof(SExplainLocalRsp));
    if (NULL == explainRes) {
      SCH_ERR_RET(terrno);
    }
  }

  SCH_ERR_JRET(qWorkerProcessLocalFetch(schMgmt.queryMgmt, pJob->seriesId, pJob->queryId, pTask->clientId, pTask->taskId,
                                        pJob->refId, pTask->execId, &pRsp, explainRes));

  if (SCH_IS_EXPLAIN_JOB(pJob)) {
    SCH_ERR_RET(schHandleExplainRes(explainRes));
    explainRes = NULL;
  }

  SCH_ERR_RET(schProcessFetchRsp(pJob, pTask, pRsp, TSDB_CODE_SUCCESS));

_return:

  taosArrayDestroy(explainRes);

  SCH_RET(code);
}

// Note: no more error processing, handled in function internal
int32_t schLaunchFetchTask(SSchJob *pJob) {
  int32_t code = 0;

  void *fetchRes = atomic_load_ptr(&pJob->fetchRes);
  if (fetchRes) {
    SCH_JOB_DLOG("res already fetched, res:%p", fetchRes);
    return TSDB_CODE_SUCCESS;
  }

  // Common funnel for every fetch launch, including the retry recovery path
  // that resumes fetching from schProcessOnJobPartialSuccess() without a new
  // fetch request. Stamp the fetch phase here so a resumed fetch is reported as
  // fetch and not as the re-executed query.
  schEnterFetchPhase(pJob);

  SCH_SET_TASK_STATUS(pJob->fetchTask, JOB_TASK_STATUS_FETCH);

  if (SCH_IS_LOCAL_EXEC_TASK(pJob, pJob->fetchTask)) {
    SCH_ERR_JRET(schExecLocalFetch(pJob, pJob->fetchTask));
  } else {
    SCH_ERR_JRET(schExecRemoteFetch(pJob, pJob->fetchTask));
  }

  return TSDB_CODE_SUCCESS;

_return:

  SCH_RET(schProcessOnTaskFailure(pJob, pJob->fetchTask, code));
}

int32_t schUpdateCurrentEpset(SSchTask *pTask, SSchJob *pJob) {
  char            buf[256] = {0};
  SQueryNodeAddr *pAddr = NULL;
  int32_t         code = schGetTaskCurrentNodeAddr(pTask, pJob, &pAddr);
  if (code != TSDB_CODE_SUCCESS) {
    SCH_ERR_RET(code);
  }

  // switch to the next ep in the epset
  SCH_SWITCH_EPSET(pAddr);

  int32_t ret = epsetToStr(&pAddr->epSet, buf, tListLen(buf));
  if (ret != 0) {  // print error and continue
    SCH_TASK_ELOG("failed to print vgId:%d epset, code:%s", pAddr->nodeId, tstrerror(ret));
  }

  // Wait for a while since the vnode leader/follower switch may cost from several seconds
  // to serveral minitues to complete.
  SCH_TASK_DLOG("vgId:%d switch to next ep:%s to start task delay:%.2fs, startTs:%" PRId64, pAddr->nodeId, buf,
                pTask->delayExecMs / 1000.0, pTask->redirectCtx.startTs);

  return TSDB_CODE_SUCCESS;
}

int32_t schFailedTaskNeedRetry(SSchTask *pTask, SSchJob *pJob, int32_t rspCode) {
  double el = (pTask->redirectCtx.startTs > 0) ? (taosGetTimestampMs() - pTask->redirectCtx.startTs) / 1000.0 : 0.0;

  // check if the failed task may cause the query job to quit retrying
  if (pTask->retryTimes >= pTask->maxRetryTimes) {
    pJob->noMoreRetry = true;
    SCH_TASK_DLOG("task no more retry since reach max retry times, retryTimes:%d/%d, elapsedTime:%.2fs",
                  pTask->retryTimes, pTask->maxRetryTimes, el);
    return rspCode;
  }

  if ((pTask->execId + 1) >= pTask->maxExecTimes) {
    pJob->noMoreRetry = true;
    SCH_TASK_DLOG("task no more retry since reach max exec times, execId:%d/%d, elapsedTime:%.2fs", pTask->execId,
                  pTask->maxExecTimes, el);
    return rspCode;
  }

  return TSDB_CODE_SUCCESS;
}

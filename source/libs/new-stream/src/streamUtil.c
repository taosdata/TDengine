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

#include "cJSON.h"
#include "cmdnodes.h"
#include "dataSink.h"
#include "decimal.h"
#include "osMemPool.h"
#include "streamInt.h"
#include "tconv.h"
#include "tcurl.h"
#include "tdatablock.h"
#include "tglobal.h"
#include "tmd5.h"
#include "tobjpool.h"
#include "tstrbuild.h"
#include "ttime.h"
#include "tworker.h"

const char* streamNotifyNameWithoutAccount(const char* streamName) {
  if (streamName == NULL) {
    return NULL;
  }
  const char* first = strchr(streamName, TS_PATH_DELIMITER[0]);
  return first == NULL ? streamName : first + 1;
}

int32_t streamGetThreadIdx(int32_t threadNum, int64_t streamGId) { return threadNum ? (streamGId % threadNum) : 0; }

int64_t streamTaskGetMonotonicUs(void) {
  struct timespec now = {0};
  (void)taosClockGetTime(CLOCK_MONOTONIC, &now);
  return (int64_t)now.tv_sec * 1000000LL + (int64_t)now.tv_nsec / 1000;
}

uint64_t streamTaskMetricMask(const SStreamTask* pTask) {
  if (pTask == NULL) return 0;

  switch (pTask->type) {
    case STREAM_READER_TASK:
      return STREAM_METRIC_PHYSICAL_INPUT;
    case STREAM_TRIGGER_TASK:
      return STREAM_METRIC_LOGICAL_INPUT | STREAM_METRIC_REALTIME_LAG | STREAM_METRIC_HISTORY_PROGRESS |
             STREAM_METRIC_RECALCULATES;
    case STREAM_RUNNER_TASK:
      return ((const SStreamRunnerTask*)pTask)->topTask ? STREAM_METRIC_DELIVERED_OUTPUT | STREAM_METRIC_RESULT_LATENCY
                                                        : 0;
  }
  return 0;
}

SStreamTaskStats** streamTaskGetStatsSlot(SStreamTask* pTask) {
  if (pTask == NULL) return NULL;

  switch (pTask->type) {
    case STREAM_READER_TASK:
      return &((SStreamReaderTask*)pTask)->pStats;
    case STREAM_TRIGGER_TASK:
      return &((SStreamTriggerTask*)pTask)->pStats;
    case STREAM_RUNNER_TASK:
      return &((SStreamRunnerTask*)pTask)->pStats;
  }
  return NULL;
}

SStreamTaskStats* streamTaskGetStats(SStreamTask* pTask) {
  SStreamTaskStats** ppStats = streamTaskGetStatsSlot(pTask);
  return ppStats == NULL ? NULL : *ppStats;
}

int32_t streamTaskStatsInit(SStreamTask* pTask, SStreamTaskStats** ppStats) {
  if (pTask == NULL || ppStats == NULL || *ppStats != NULL) return TSDB_CODE_INVALID_PARA;

  return stTaskStatsCreate(pTask->type, streamTaskMetricMask(pTask), streamTaskGetMonotonicUs(), taosGetTimestampMs(),
                           ppStats);
}

void streamTaskStatsHandleLifecycle(SStreamTaskStats** ppStats, EStreamTaskStatsLifecycle event) {
  switch (event) {
    case STREAM_TASK_STATS_UNDEPLOYED:
      return;
    case STREAM_TASK_STATS_DEPLOY_FAILED:
    case STREAM_TASK_STATS_REMOVED:
    case STREAM_TASK_STATS_OWNER_DESTROYED:
      stTaskStatsDestroy(ppStats);
      return;
  }
}

int32_t stmAddFetchStreamGid(void) {
  if (++gStreamMgmt.stmGrpIdx >= STREAM_MAX_GROUP_NUM) {
    gStreamMgmt.stmGrpIdx = 0;
  }

  return gStreamMgmt.stmGrpIdx;
}

int32_t stmAddMgmtReq(int64_t streamId, SArray** ppReq, int32_t idx) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  if (NULL == *ppReq) {
    *ppReq = taosArrayInit(5, sizeof(int32_t));
    TSDB_CHECK_NULL(*ppReq, code, lino, _exit, terrno);
  }

  TSDB_CHECK_NULL(taosArrayPush(*ppReq, &idx), code, lino, _exit, terrno);

  stsDebug("task with mgmtReq added, idx:%d", idx);

_exit:

  return code;
}

static int32_t stmCloneTaskExtraErrMsg(SStreamTask* pTask, SStmTaskStatusMsg* pStatus) {
  pStatus->extraErrMsg = NULL;
  if (pTask->extraErrMsg == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  pStatus->extraErrMsg = taosStrdup(pTask->extraErrMsg);
  return pStatus->extraErrMsg == NULL ? terrno : TSDB_CODE_SUCCESS;
}

static int32_t stmInitTaskMetrics(SStreamHbMsg* pMsg, int32_t capacity) {
  if (pMsg == NULL || capacity < 0) return TSDB_CODE_INVALID_PARA;

  pMsg->observabilityVersion = STREAM_HB_OBSERVABILITY_VERSION_V1;
  if (pMsg->pTaskMetrics != NULL) return TSDB_CODE_SUCCESS;

  pMsg->pTaskMetrics = taosArrayInit(capacity, sizeof(SStreamTaskMetricsEntry));
  return pMsg->pTaskMetrics == NULL ? terrno : TSDB_CODE_SUCCESS;
}

static void stmDestroyRecalcDetail(void* param) {
  SStreamRecalcDetail* pDetail = param;
  taosMemoryFreeClear(pDetail->errorText);
}

static int32_t stmAppendTaskMetrics(SStreamHbMsg* pMsg, SStreamTask* pTask, SStreamTaskStats* pStats,
                                    int32_t taskStatusIndex) {
  int32_t                 code = TSDB_CODE_SUCCESS;
  SStreamTaskMetricsEntry entry = {
      .taskStatusIndex = taskStatusIndex,
      .streamId = pTask->streamId,
      .taskId = pTask->taskId,
      .seriousId = pTask->seriousId,
      .decodeCode = TSDB_CODE_SUCCESS,
  };

  code = stmInitTaskMetrics(pMsg, taosArrayGetSize(pMsg->pStreamStatus));
  if (code != TSDB_CODE_SUCCESS) return code;

  if (pStats != NULL) {
    if (pTask->type == STREAM_TRIGGER_TASK) {
      code = stTriggerTaskGetMetrics((SStreamTriggerTask*)pTask, &entry.snapshot);
    } else {
      code = stTaskStatsSnapshot1m(pStats, streamTaskGetMonotonicUs(), &entry.snapshot);
    }
    if (code != TSDB_CODE_SUCCESS) goto _exit;
  }

  if (taosArrayPush(pMsg->pTaskMetrics, &entry) == NULL) {
    code = terrno;
    goto _exit;
  }
  entry.snapshot.pRecalculates = NULL;
  entry.snapshot.pRecalcDetails = NULL;

_exit:
  taosArrayDestroy(entry.snapshot.pRecalculates);
  taosArrayDestroyEx(entry.snapshot.pRecalcDetails, stmDestroyRecalcDetail);
  return code;
}

static int32_t streamTaskLogPeriod(SStreamTask* pTask, const SStreamTaskPeriodSnapshot* pSnapshot) {
  switch (pTask->type) {
    case STREAM_READER_TASK:
      return stReaderTaskLogStats(pTask, pSnapshot);
    case STREAM_TRIGGER_TASK:
      return stTriggerTaskLogStats((SStreamTriggerTask*)pTask, pSnapshot);
    case STREAM_RUNNER_TASK:
      return stRunnerTaskLogStats((SStreamRunnerTask*)pTask, pSnapshot);
  }
  return TSDB_CODE_INVALID_PARA;
}

int32_t stmMaybeRotateTaskStats(SStreamTask* pTask, SStreamTaskStats* pStats, int64_t nowMonoUs, bool debugEnabled) {
  if (pTask == NULL) return TSDB_CODE_INVALID_PARA;
  if (pStats == NULL) return TSDB_CODE_SUCCESS;

  SStreamTaskPeriodSnapshot snapshot = {0};
  bool                      rotated = false;
  int32_t                   code = stTaskStatsRotatePeriod(pStats, nowMonoUs, &snapshot, &rotated);
  if (code != TSDB_CODE_SUCCESS || !debugEnabled) return code;
  if (pTask->type == STREAM_TRIGGER_TASK) {
    return streamTaskLogPeriod(pTask, rotated ? &snapshot : NULL);
  }
  if (!rotated) return TSDB_CODE_SUCCESS;

  return streamTaskLogPeriod(pTask, &snapshot);
}

static int32_t stmPushTaskStatus(SStreamHbMsg* pMsg, SStreamTask* pTask, SStreamTaskStats* pStats) {
  int32_t code = TSDB_CODE_SUCCESS;

  int32_t statsCode =
      stmMaybeRotateTaskStats(pTask, pStats, streamTaskGetMonotonicUs(), (stDebugFlag & DEBUG_DEBUG) != 0);
  if (statsCode != TSDB_CODE_SUCCESS) {
    ST_TASK_ELOG("failed to rotate or log task statistics: %s", tstrerror(statsCode));
  }

  SStmTaskStatusMsg* pStatus = NULL;
  if (pTask->type == STREAM_TRIGGER_TASK) {
    pStatus = taosArrayReserve(pMsg->pStreamStatus, 1);
    if (!pStatus) return terrno;
    // stmHbAddTaskStatus snapshots the request and its acknowledgment together under mgmtReqLock.
    memcpy(pStatus, pTask, offsetof(SStreamTask, pMgmtReq));
  } else {
    pStatus = taosArrayPush(pMsg->pStreamStatus, pTask);
    if (!pStatus) return terrno;
  }
  code = stmCloneTaskExtraErrMsg(pTask, pStatus);
  if (code != TSDB_CODE_SUCCESS) {
    TARRAY_SIZE(pMsg->pStreamStatus)--;
    return code;
  }

  int32_t metricCode = stmAppendTaskMetrics(pMsg, pTask, pStats, taosArrayGetSize(pMsg->pStreamStatus) - 1);
  if (metricCode != TSDB_CODE_SUCCESS) {
    ST_TASK_ELOG("failed to append task metrics to heartbeat: %s", tstrerror(metricCode));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t stmAddPeriodReport(int64_t streamId, SArray** ppReport, SStreamTriggerTask* triggerTask) {
  int32_t                code = TSDB_CODE_SUCCESS;
  int32_t                lino = 0;
  SSTriggerRuntimeStatus status = {0};

  if (NULL == *ppReport) {
    *ppReport = taosArrayInit(5, sizeof(SSTriggerRuntimeStatus));
    TSDB_CHECK_NULL(*ppReport, code, lino, _exit, terrno);
  }

  TAOS_CHECK_EXIT(stTriggerTaskGetStatus((SStreamTask*)triggerTask, &status));

  TSDB_CHECK_NULL(taosArrayPush(*ppReport, &status), code, lino, _exit, terrno);
  status.userRecalcs = NULL;

  stsDebug("trigger task period report added, recalcNum:%d", (int32_t)taosArrayGetSize(status.userRecalcs));

_exit:

  taosArrayDestroy(status.userRecalcs);

  if (code) {
    stsError("%s failed at line %d since %s", __FUNCTION__, lino, tstrerror(code));
  }

  return code;
}

void stmHandleStreamRemovedTasks(SStreamInfo* pStream, int64_t streamId, int32_t gid) {
  if (taosArrayGetSize(pStream->undeployReaders) > 0) {
    smHandleRemovedTask(pStream, streamId, gid, STREAM_READER_TASK, pStream->undeployReaders, pStream->readerList);
  }

  if (taosArrayGetSize(pStream->undeployTriggers) > 0) {
    smHandleRemovedTask(pStream, streamId, gid, STREAM_TRIGGER_TASK, pStream->undeployTriggers, pStream->triggerList);
  }

  if (taosArrayGetSize(pStream->undeployRunners) > 0) {
    smHandleRemovedTask(pStream, streamId, gid, STREAM_RUNNER_TASK, pStream->undeployRunners, pStream->runnerList);
  }
}

int32_t stmHbAddTaskStatus(int64_t streamId, SStreamHbMsg* pMsg, SStreamTask* pTask, SStreamTaskStats* pStats) {
  int32_t code = 0, lino = 0;

  size_t metricCount = taosArrayGetSize(pMsg->pTaskMetrics);
  // Period logging may release the last task reference and complete undeploy.
  TAOS_CHECK_GOTO(stmPushTaskStatus(pMsg, pTask, pStats), &lino, _end);
  SStmTaskStatusMsg* pStatus = taosArrayGetLast(pMsg->pStreamStatus);
  pStatus->pMgmtReq = NULL;

  taosWLockLatch(&pTask->mgmtReqLock);
  pStatus->ackedSchemaReqId = pTask->ackedSchemaReqId;
  SStreamMgmtReq* pMgmtReq = pTask->pMgmtReq;
  if (pMgmtReq) {
    if (pMgmtReq->type == STREAM_MGMT_REQ_TRIGGER_MIXED_ORIGTBL_READER && !pStatus->ackedSchemaReqId)
      pStatus->ackedSchemaReqId = -1;  // Advertise explicit ACK and versioned PATCH support.
    TAOS_CHECK_EXIT(tCloneSStreamMgmtReq(pMgmtReq, &pStatus->pMgmtReq));
    TAOS_CHECK_EXIT(stmAddMgmtReq(streamId, &pMsg->pStreamReq, taosArrayGetSize(pMsg->pStreamStatus) - 1));
  }

_exit:

  taosWUnLockLatch(&pTask->mgmtReqLock);
  if (code) {
    // A status without its request index can be interpreted as an acknowledgment.
    tFreeSStreamMgmtReq(pStatus->pMgmtReq);
    taosMemoryFree(pStatus->pMgmtReq);
    taosMemoryFree(pStatus->extraErrMsg);
    TAOS_UNUSED(taosArrayPop(pMsg->pStreamStatus));
    if (taosArrayGetSize(pMsg->pTaskMetrics) > metricCount) {
      SStreamTaskMetricsEntry* entry = taosArrayPop(pMsg->pTaskMetrics);
      taosArrayDestroy(entry->snapshot.pRecalculates);
      taosArrayDestroyEx(entry->snapshot.pRecalcDetails, stmDestroyRecalcDetail);
    }
  }

_end:
  if (code) {
    stError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  }

  return code;
}

// The heartbeat walks stream-owned task lists under pStream->lock, which keeps the list nodes
// alive, but an undeploy runs on another thread without that lock and may free the task internals
// (recalc tracker, stats, mgmt requests) before the next heartbeat removes the node. Pin the task
// through the task map: an undeploy that removes the map entry first makes this fail (the caller
// skips the task), while an undeploy that already force-locked entryLock waits for the last reader,
// so streamReleaseTask() completes it only after the snapshot is no longer using the task.
static void* stmHbPinTask(SStreamTask* pTask) {
  if (gStreamMgmt.taskMap == NULL) return NULL;

  SStreamTask* pOwner = NULL;
  void*        taskAddr = NULL;
  // A frozen Trigger still needs read-only heartbeat reporting so mnode can
  // retire its original deployment after the handoff.
  if (streamAcquireTaskForReload(pTask->streamId, pTask->taskId, &pOwner, &taskAddr) != TSDB_CODE_SUCCESS) {
    return NULL;
  }
  if (pOwner != pTask) {
    streamReleaseTask(taskAddr);
    return NULL;
  }
  return taskAddr;
}

int32_t stmHbAddStreamStatus(SStreamHbMsg* pMsg, SStreamInfo* pStream, int64_t streamId, bool reportPeriod,
                             int32_t* pollError) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SListIter    iter = {0};
  SListNode*   listNode = NULL;
  SStreamTask* pTask = NULL;

  if (pollError) *pollError = TSDB_CODE_SUCCESS;
  // Deployment may wait for external connections; keep heartbeats for other streams moving.
  if (taosWTryLockLatch(&pStream->lock) != 0) {
    return TSDB_CODE_SUCCESS;
  }

  stmHandleStreamRemovedTasks(pStream, streamId, pMsg->streamGId);

  if (pStream->taskNum <= 0) {
    stsDebug("ignore stream status update since stream taskNum %d is invalid", pStream->taskNum);
    goto _exit;
  }

  if (NULL == pMsg->pStreamStatus) {
    pMsg->pStreamStatus = taosArrayInit(pStream->taskNum, sizeof(SStmTaskStatusMsg));
    TSDB_CHECK_NULL(pMsg->pStreamStatus, code, lino, _exit, terrno);
    // The first report commits this group to sending. Bind the poll to the role
    // and retirement order before taking any task observations.
    code = streamHbIssueReaderPoll(&gStreamMgmt.hb, taosGetMonoTimestampMs(), pMsg);
    if (pollError) *pollError = code;
    TAOS_CHECK_EXIT(code);
  }

  int32_t origTaskNum = taosArrayGetSize(pMsg->pStreamStatus);

  if (pStream->readerList) {
    tdListInitIter(pStream->readerList, &iter, TD_LIST_FORWARD);
    while ((listNode = tdListNext(&iter)) != NULL) {
      SStreamReaderTask* pReader = (SStreamReaderTask*)listNode->data;
      pTask = (SStreamTask*)pReader;
      if (pReader->snodeOwned && atomic_load_8(&pTask->deployed)) continue;

      void* taskAddr = stmHbPinTask(pTask);
      if (taskAddr == NULL) {
        stsDebug("skip reader task status since the task is undeploying, tidx:%d", pTask->taskIdx);
        continue;
      }
      code = stmPushTaskStatus(pMsg, &pReader->task, pReader->pStats);
      //if (pReader->task.pMgmtReq) {
      //  TAOS_CHECK_EXIT(stmAddMgmtReq(streamId, &pMsg->pStreamReq, taosArrayGetSize(pMsg->pStreamStatus) - 1));
      //}
      ST_TASK_DLOG("task status added to hb %s mgmtReq", pReader->task.pMgmtReq ? "with" : "without");
      streamReleaseTask(taskAddr);
      TAOS_CHECK_EXIT(code);
    }

    stsDebug("%d reader tasks status added to hb", TD_DLIST_NELES(pStream->readerList));
  }

  // A retained Trigger must keep reporting its identity after takeover so the next
  // heartbeat can retire it. Only the head owns the current generation's detail report.
  for (listNode = pStream->triggerList ? TD_DLIST_HEAD(pStream->triggerList) : NULL; listNode;
       listNode = TD_DLIST_NODE_NEXT(listNode)) {
    pTask = (SStreamTask*)listNode->data;

    void* taskAddr = stmHbPinTask(pTask);
    if (taskAddr == NULL) {
      pTask->detailStatus = -1;
      stsDebug("skip trigger task status since the task is undeploying, tidx:%d", pTask->taskIdx);
      continue;
    }

    // Snapshot only the heartbeat copy. Do not block the heartbeat on checkpoint I/O under reloadAdmission.
    bool frozen = atomic_load_64(&((SStreamTriggerTask*)pTask)->reloadHandoffOperation) != 0;
    if (listNode != TD_DLIST_HEAD(pStream->triggerList)) {
      pTask->detailStatus = -1;
      code = stmPushTaskStatus(pMsg, pTask, NULL);
      streamReleaseTask(taskAddr);
      TAOS_CHECK_EXIT(code);
    } else {
      if (reportPeriod) {
        code = stmAddPeriodReport(streamId, &pMsg->pTriggerStatus, (SStreamTriggerTask*)pTask);
        if (code != TSDB_CODE_SUCCESS) {
          streamReleaseTask(taskAddr);
          TAOS_CHECK_EXIT(code);
        }
        pTask->detailStatus = taosArrayGetSize(pMsg->pTriggerStatus) - 1;
      } else {
        pTask->detailStatus = -1;
      }

      SStreamTriggerTask* pTrigger = (SStreamTriggerTask*)pTask;
      code = stmHbAddTaskStatus(streamId, pMsg, pTask, pTrigger->pStats);
      if (code && reportPeriod) {
        SSTriggerRuntimeStatus* status = taosArrayPop(pMsg->pTriggerStatus);
        taosArrayDestroy(status->userRecalcs);
      }
      ST_TASK_DLOG("task status added to hb %s mgmtReq", pTask->pMgmtReq ? "with" : "without");
      streamReleaseTask(taskAddr);
      TAOS_CHECK_EXIT(code);

      stsDebug("%d trigger tasks status added to hb", 1);
    }
    if (frozen) {
      SStmTaskStatusMsg* report = taosArrayGetLast(pMsg->pStreamStatus);
      report->flags |= STREAM_FLAG_RELOAD_FROZEN;
    }
  }

  if (pStream->runnerList) {
    memset(&iter, 0, sizeof(iter));

    tdListInitIter(pStream->runnerList, &iter, TD_LIST_FORWARD);
    while ((listNode = tdListNext(&iter)) != NULL) {
      SStreamRunnerTask* pRunner = (SStreamRunnerTask*)listNode->data;
      pTask = (SStreamTask*)pRunner;

      void* taskAddr = stmHbPinTask(pTask);
      if (taskAddr == NULL) {
        stsDebug("skip runner task status since the task is undeploying, tidx:%d", pTask->taskIdx);
        continue;
      }
      code = TSDB_CODE_SUCCESS;
      if (atomic_val_compare_exchange_8(&pRunner->vtableDeployGot, 1, 0)) {
        code = stRunnerBuildTaskMgmtReq(pRunner);
        if (code == TSDB_CODE_SUCCESS) {
          code = stmHbAddTaskStatus(streamId, pMsg, pTask, pRunner->pStats);
        }
      } else {
        code = stmPushTaskStatus(pMsg, &pRunner->task, pRunner->pStats);
      }
      ST_TASK_DLOG("task status added to hb %s mgmtReq", pRunner->task.pMgmtReq ? "with" : "without");
      streamReleaseTask(taskAddr);
      TAOS_CHECK_EXIT(code);
    }

    stsDebug("%d runner tasks status added to hb", TD_DLIST_NELES(pStream->runnerList));
  }

  stsDebug("total %d:%d tasks status added to hb", (int32_t)taosArrayGetSize(pMsg->pStreamStatus) - origTaskNum,
           pStream->taskNum);

_exit:

  taosWUnLockLatch(&pStream->lock);

  if (code) {
    stError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  }

  return code;
}

int32_t stmBuildHbStreamsStatusReq(SStreamHbMsg* pMsg) {
  static bool reportPeriod = true;

  int32_t metricCode = stmInitTaskMetrics(pMsg, 0);
  if (metricCode != TSDB_CODE_SUCCESS) {
    stError("failed to initialize task metrics in heartbeat: %s", tstrerror(metricCode));
  }

  if (0 == pMsg->streamGId) {
    reportPeriod = !reportPeriod;
  }

  stDebug("start to build hb status req, gid:%d", pMsg->streamGId);

  SHashObj* pHash = atomic_load_ptr(&gStreamMgmt.stmGrp[pMsg->streamGId]);
  if (NULL == pHash) {
    return TSDB_CODE_SUCCESS;
  }

  void* pIter = NULL;
  while (true) {
    pIter = taosHashIterate(pHash, pIter);
    if (NULL == pIter) {
      break;
    }

    SStreamInfo* pStream = (SStreamInfo*)pIter;
    int64_t*     streamId = taosHashGetKey(pIter, NULL);

    int32_t pollError = TSDB_CODE_SUCCESS;
    (void)stmHbAddStreamStatus(pMsg, pStream, *streamId, reportPeriod, &pollError);
    if (pollError) {
      // A failed poll registration cannot authorize a deployment reply for this group.
      taosHashCancelIterate(pHash, pIter);
      return pollError;
    }
  }

  return TSDB_CODE_SUCCESS;
}

static void stmClearTaskExtraErrMsg(SStreamTask* pTask) {
  if (pTask != NULL) {
    taosMemoryFreeClear(pTask->extraErrMsg);
  }
}

void stmDestroySStreamInfo(void* param) {
  if (NULL == param) {
    return;
  }

  stDebug("start to destroy stream info");

  SStreamInfo* p = (SStreamInfo*)param;

  SListIter  iter = {0};
  SListNode* listNode = NULL;
  tdListInitIter(p->readerList, &iter, TD_LIST_FORWARD);
  while ((listNode = tdListNext(&iter)) != NULL) {
    SStreamTask* pTask = (SStreamTask*)listNode->data;
    streamTaskStatsHandleLifecycle(streamTaskGetStatsSlot(pTask), STREAM_TASK_STATS_OWNER_DESTROYED);
    stmClearTaskExtraErrMsg(pTask);
    SListNode* tmp = tdListPopNode(p->readerList, listNode);
    ST_TASK_DLOG("task removed from stream readerList, remain:%d, listNode:%p", TD_DLIST_NELES(p->readerList), tmp);
    taosMemoryFreeClear(tmp);
  }
  p->readerList = tdListFree(p->readerList);

  memset(&iter, 0, sizeof(iter));
  tdListInitIter(p->triggerList, &iter, TD_LIST_FORWARD);
  while ((listNode = tdListNext(&iter)) != NULL) {
    SStreamTask* pTask = (SStreamTask*)listNode->data;
    streamTaskStatsHandleLifecycle(streamTaskGetStatsSlot(pTask), STREAM_TASK_STATS_OWNER_DESTROYED);
    stmClearTaskExtraErrMsg(pTask);
    SListNode* tmp = tdListPopNode(p->triggerList, listNode);
    ST_TASK_DLOG("task removed from stream triggerList, remain:%d", TD_DLIST_NELES(p->triggerList));
    taosMemoryFreeClear(tmp);
  }
  p->triggerList = tdListFree(p->triggerList);

  memset(&iter, 0, sizeof(iter));
  tdListInitIter(p->runnerList, &iter, TD_LIST_FORWARD);
  while ((listNode = tdListNext(&iter)) != NULL) {
    SStreamTask* pTask = (SStreamTask*)listNode->data;
    streamTaskStatsHandleLifecycle(streamTaskGetStatsSlot(pTask), STREAM_TASK_STATS_OWNER_DESTROYED);
    stmClearTaskExtraErrMsg(pTask);
    SListNode* tmp = tdListPopNode(p->runnerList, listNode);
    ST_TASK_DLOG("task removed from stream runnerList, remain:%d", TD_DLIST_NELES(p->runnerList));
    taosMemoryFreeClear(tmp);
  }
  p->runnerList = tdListFree(p->runnerList);

  taosArrayDestroy(p->undeployReaders);
  p->undeployReaders = NULL;
  taosArrayDestroy(p->undeployTriggers);
  p->undeployTriggers = NULL;
  taosArrayDestroy(p->undeployRunners);
  p->undeployRunners = NULL;
}

/*
 * JSON_CHECK_ADD_ITEM      - on failure, caller must free item in _end cleanup.
 * JSON_CHECK_ADD_ITEM_SAFE - on failure, frees and NULLs itemVar inside macro.
 */
#define JSON_CHECK_ADD_ITEM(obj, str, item) \
  QUERY_CHECK_CONDITION(cJSON_AddItemToObjectCS(obj, str, item), code, lino, _end, TSDB_CODE_OUT_OF_MEMORY)

#define JSON_CHECK_ADD_ITEM_SAFE(obj, str, itemVar)          \
  do {                                                       \
    if (!cJSON_AddItemToObjectCS((obj), (str), (itemVar))) { \
      cJSON_Delete(itemVar);                                 \
      (itemVar) = NULL;                                      \
      code = TSDB_CODE_OUT_OF_MEMORY;                        \
      lino = __LINE__;                                       \
      goto _end;                                             \
    }                                                        \
  } while (0)

#define JSON_CHECK_ADD_ARRAY_ITEM(arr, itemVar)    \
  do {                                             \
    if (!cJSON_AddItemToArray((arr), (itemVar))) { \
      cJSON_Delete(itemVar);                       \
      (itemVar) = NULL;                            \
      code = TSDB_CODE_OUT_OF_MEMORY;              \
      lino = __LINE__;                             \
      goto _end;                                   \
    }                                              \
  } while (0)

static int32_t jsonCreateColumnValue(const SColumnInfo* colInfo, bool isNull, const char* pData, cJSON** ppItem) {
  int8_t  type = colInfo->type;
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  char*   temp = NULL;

  *ppItem = NULL;
  QUERY_CHECK_CONDITION(isNull || (pData != NULL), code, lino, _end, TSDB_CODE_INVALID_PARA);

  if (isNull) {
    *ppItem = cJSON_CreateNull();
    QUERY_CHECK_NULL(*ppItem, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
    goto _end;
  }

  switch (type) {
    case TSDB_DATA_TYPE_BOOL: {
      bool val = *(const bool*)pData;
      *ppItem = cJSON_CreateBool(val);
      QUERY_CHECK_NULL(*ppItem, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
      break;
    }

    case TSDB_DATA_TYPE_TINYINT: {
      int8_t val = *(const int8_t*)pData;
      *ppItem = cJSON_CreateNumber(val);
      QUERY_CHECK_NULL(*ppItem, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
      break;
    }

    case TSDB_DATA_TYPE_SMALLINT: {
      int16_t val = *(const int16_t*)pData;
      *ppItem = cJSON_CreateNumber(val);
      QUERY_CHECK_NULL(*ppItem, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
      break;
    }

    case TSDB_DATA_TYPE_INT: {
      int32_t val = *(const int32_t*)pData;
      *ppItem = cJSON_CreateNumber(val);
      QUERY_CHECK_NULL(*ppItem, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
      break;
    }

    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP: {
      int64_t val = *(const int64_t*)pData;
      *ppItem = cJSON_CreateNumber(val);
      QUERY_CHECK_NULL(*ppItem, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
      break;
    }

    case TSDB_DATA_TYPE_FLOAT: {
      float val = *(const float*)pData;
      *ppItem = cJSON_CreateNumber(val);
      QUERY_CHECK_NULL(*ppItem, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
      break;
    }

    case TSDB_DATA_TYPE_DOUBLE: {
      double val = *(const double*)pData;
      *ppItem = cJSON_CreateNumber(val);
      QUERY_CHECK_NULL(*ppItem, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
      break;
    }

    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_NCHAR: {
      // cJSON requires null-terminated strings, but this data is not null-terminated,
      // so we need to manually copy the string and add null termination.
      const char* src = varDataVal(pData);
      int32_t     len = varDataLen(pData);
      temp = cJSON_malloc(len + 1);
      QUERY_CHECK_NULL(temp, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
      if (type == TSDB_DATA_TYPE_NCHAR) {
        // Notification JSON uses UTF-8 independently of the server/client charset.
        void* utf8 = taosConvInit("UTF-8");
        QUERY_CHECK_NULL(utf8, code, lino, _end, terrno);
        len = taosUcs4ToMbs((TdUcs4*)src, len, temp, utf8);
        QUERY_CHECK_CONDITION(len >= 0, code, lino, _end, len);
      } else {
        memcpy(temp, src, len);
      }
      temp[len] = '\0';

      *ppItem = cJSON_CreateStringReference(temp);
      QUERY_CHECK_NULL(*ppItem, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);

      // let the cjson object to free memory later
      (*ppItem)->type &= ~cJSON_IsReference;
      temp = NULL;
      break;
    }

    case TSDB_DATA_TYPE_UTINYINT: {
      uint8_t val = *(const uint8_t*)pData;
      *ppItem = cJSON_CreateNumber(val);
      QUERY_CHECK_NULL(*ppItem, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
      break;
    }

    case TSDB_DATA_TYPE_USMALLINT: {
      uint16_t val = *(const uint16_t*)pData;
      *ppItem = cJSON_CreateNumber(val);
      QUERY_CHECK_NULL(*ppItem, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
      break;
    }

    case TSDB_DATA_TYPE_UINT: {
      uint32_t val = *(const uint32_t*)pData;
      *ppItem = cJSON_CreateNumber(val);
      QUERY_CHECK_NULL(*ppItem, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
      break;
    }

    case TSDB_DATA_TYPE_UBIGINT: {
      uint64_t val = *(const uint64_t*)pData;
      *ppItem = cJSON_CreateNumber(val);
      QUERY_CHECK_NULL(*ppItem, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
      break;
    }

    case TSDB_DATA_TYPE_DECIMAL64:
    case TSDB_DATA_TYPE_DECIMAL: {
      Decimal128* pIn = (Decimal128*)pData;
      uint8_t     inputPrec = colInfo->precision;
      uint8_t     inputScale = colInfo->scale;

      const int32_t len = 64;
      temp = cJSON_malloc(len + 1);
      QUERY_CHECK_NULL(temp, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
      QUERY_CHECK_CODE(decimalToStr(pData, colInfo->type, inputPrec, inputScale, temp, len), lino, _end);
      temp[len] = '\0';

      *ppItem = cJSON_CreateStringReference(temp);
      QUERY_CHECK_NULL(*ppItem, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);

      // let the cjson object to free memory later
      (*ppItem)->type &= ~cJSON_IsReference;
      temp = NULL;
      break;
    }

    default: {
      *ppItem = cJSON_CreateStringReference("<Unable to display this data type>");
      QUERY_CHECK_NULL(*ppItem, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
      break;
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  if (temp) {
    cJSON_free(temp);
  }
  return code;
}

static int32_t jsonAddColumnField(const char* colName, const SColumnInfo* colInfo, bool isNull, const char* pData,
                                  cJSON* obj) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  cJSON*  item = NULL;

  QUERY_CHECK_NULL(colName, code, lino, _end, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_NULL(obj, code, lino, _end, TSDB_CODE_INVALID_PARA);

  code = jsonCreateColumnValue(colInfo, isNull, pData, &item);
  QUERY_CHECK_CODE(code, lino, _end);
  JSON_CHECK_ADD_ITEM(obj, colName, item);
  item = NULL;

_end:
  if (item != NULL) {
    cJSON_Delete(item);
  }
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t jsonAddNullField(const char* fieldName, cJSON* obj) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  cJSON*  item = NULL;

  QUERY_CHECK_NULL(fieldName, code, lino, _end, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_NULL(obj, code, lino, _end, TSDB_CODE_INVALID_PARA);

  item = cJSON_CreateNull();
  QUERY_CHECK_NULL(item, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  JSON_CHECK_ADD_ITEM(obj, fieldName, item);
  item = NULL;

_end:
  if (item != NULL) {
    cJSON_Delete(item);
  }
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t jsonAddStateArrayField(const char* fieldName, int32_t numKeys, const SArray* pStateCols,
                                      const SArray* pStateVals, const bool* pDefined, cJSON* obj) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  cJSON*  arr = NULL;

  QUERY_CHECK_NULL(fieldName, code, lino, _end, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_NULL(obj, code, lino, _end, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_CONDITION(pStateVals == NULL || taosArrayGetSize(pStateVals) == numKeys, code, lino, _end,
                        TSDB_CODE_INVALID_PARA);

  arr = cJSON_CreateArray();
  QUERY_CHECK_NULL(arr, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  JSON_CHECK_ADD_ITEM_SAFE(obj, fieldName, arr);

  for (int32_t i = 0; i < numKeys; ++i) {
    cJSON*        item = NULL;
    const SValue* pVal = pStateVals ? taosArrayGet(pStateVals, i) : NULL;
    SColumnInfo   info = {.type = pVal ? pVal->type : TSDB_DATA_TYPE_NULL};
    if (pStateCols != NULL) {
      const SColumnInfoData* pCol = *(SColumnInfoData**)taosArrayGet(pStateCols, i);
      QUERY_CHECK_NULL(pCol, code, lino, _end, TSDB_CODE_INVALID_PARA);
      info = pCol->info;
    }
    bool isNull = pVal == NULL || (pDefined ? !pDefined[i] : pVal->type == TSDB_DATA_TYPE_NULL);
    code = jsonCreateColumnValue(&info, isNull, isNull ? NULL : VALUE_GET_DATUM(pVal, pVal->type), &item);
    QUERY_CHECK_CODE(code, lino, _end);
    JSON_CHECK_ADD_ARRAY_ITEM(arr, item);
  }

_end:
  if (code != TSDB_CODE_SUCCESS && arr != NULL) {
    cJSON_DeleteItemFromObjectCaseSensitive(obj, fieldName);
  }
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

/* Build JSON notify content for multi-column state transitions. */
int32_t streamBuildMultiStateNotifyContent(ESTriggerEventType eventType, const SArray* pStateCols,
                                           const SArray* pFromStates, const bool* pFromDefined, const SArray* pToStates,
                                           const bool* pToDefined, char** ppContent) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  cJSON*  obj = NULL;

  const int32_t numKeys = taosArrayGetSize(pStateCols ? pStateCols : pFromStates);
  *ppContent = NULL;

  obj = cJSON_CreateObject();
  QUERY_CHECK_NULL(obj, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  if (eventType == STRIGGER_EVENT_WINDOW_OPEN) {
    if (pFromStates == NULL) {
      code = jsonAddNullField("prevState", obj);
    } else {
      code = jsonAddStateArrayField("prevState", numKeys, pStateCols, pFromStates, pFromDefined, obj);
    }
    QUERY_CHECK_CODE(code, lino, _end);
    code = jsonAddStateArrayField("curState", numKeys, pStateCols, pToStates, pToDefined, obj);
    QUERY_CHECK_CODE(code, lino, _end);
  } else if (eventType == STRIGGER_EVENT_WINDOW_CLOSE) {
    code = jsonAddStateArrayField("curState", numKeys, pStateCols, pFromStates, pFromDefined, obj);
    QUERY_CHECK_CODE(code, lino, _end);
    code = jsonAddStateArrayField("nextState", numKeys, pStateCols, pToStates, pToDefined, obj);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  *ppContent = cJSON_PrintUnformatted(obj);
  QUERY_CHECK_NULL(*ppContent, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);

_end:
  if (obj != NULL) {
    cJSON_Delete(obj);
  }
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t streamBuildIdleNotifyContent(ESTriggerEventType eventType, int64_t idleDurationMs, char** ppContent) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  cJSON*  obj = NULL;

  *ppContent = NULL;

  QUERY_CHECK_CONDITION(eventType == STRIGGER_EVENT_IDLE || eventType == STRIGGER_EVENT_RESUME, code, lino, _end,
                        TSDB_CODE_INVALID_PARA);

  obj = cJSON_CreateObject();
  QUERY_CHECK_NULL(obj, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  QUERY_CHECK_NULL(cJSON_AddNumberToObject(obj, "idleDurationMs", idleDurationMs), code, lino, _end,
                   TSDB_CODE_OUT_OF_MEMORY);

  *ppContent = cJSON_PrintUnformatted(obj);
  QUERY_CHECK_NULL(*ppContent, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);

_end:
  if (obj != NULL) {
    cJSON_Delete(obj);
  }
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t streamBuildEventNotifyContent(const SSDataBlock* pInputBlock, const SNodeList* pCondCols, int32_t rowIdx,
                                      const char* conditionPath, const SArray* parentTriggerIds, int64_t groupId,
                                      int64_t windowStart, char** ppContent) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  const SNode* pNode = NULL;
  cJSON*       obj = NULL;
  cJSON*       cond = NULL;
  cJSON*       fields = NULL;
  cJSON*       parents = NULL;

  *ppContent = NULL;

  fields = cJSON_CreateObject();
  QUERY_CHECK_NULL(fields, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  FOREACH(pNode, pCondCols) {
    const SColumnNode*     pColDef = (const SColumnNode*)pNode;
    const SColumnInfoData* pColData = taosArrayGet(pInputBlock->pDataBlock, pColDef->slotId);
    code = jsonAddColumnField(pColDef->colName, &pColData->info, colDataIsNull_s(pColData, rowIdx),
                              colDataGetData(pColData, rowIdx), fields);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  cond = cJSON_CreateObject();
  QUERY_CHECK_NULL(cond, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  JSON_CHECK_ADD_ITEM(cond, "conditionPath", cJSON_CreateString(conditionPath != NULL ? conditionPath : ""));
  JSON_CHECK_ADD_ITEM(cond, "fieldValues", fields);
  fields = NULL;

  obj = cJSON_CreateObject();
  QUERY_CHECK_NULL(obj, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  char triggerId[32];
  code = streamBuildNotifyTriggerId(groupId, windowStart, conditionPath, triggerId);
  QUERY_CHECK_CODE(code, lino, _end);
  JSON_CHECK_ADD_ITEM(obj, "triggerId", cJSON_CreateString(triggerId));
  JSON_CHECK_ADD_ITEM(obj, "triggerCondition", cond);
  parents = cJSON_CreateArray();
  QUERY_CHECK_NULL(parents, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  int32_t parentNum = (parentTriggerIds != NULL) ? taosArrayGetSize(parentTriggerIds) : 0;
  for (int32_t i = 0; i < parentNum; ++i) {
    const char* parentId = (const char*)taosArrayGet(parentTriggerIds, i);
    cJSON*      parent = cJSON_CreateString(parentId);
    QUERY_CHECK_NULL(parent, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
    JSON_CHECK_ADD_ARRAY_ITEM(parents, parent);
  }
  JSON_CHECK_ADD_ITEM(obj, "parentTriggerId", parents);
  parents = NULL;
  cond = NULL;

  *ppContent = cJSON_PrintUnformatted(obj);
  QUERY_CHECK_NULL(*ppContent, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);

_end:
  if (fields != NULL) {
    cJSON_Delete(fields);
  }
  if (cond != NULL) {
    cJSON_Delete(cond);
  }
  if (parents != NULL) {
    cJSON_Delete(parents);
  }
  if (obj != NULL) {
    cJSON_Delete(obj);
  }
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static size_t notifyJsonCharBytes(uint32_t ch) {
  if (ch == '"' || ch == '\\' || ch == '\b' || ch == '\f' || ch == '\n' || ch == '\r' || ch == '\t') return 2;
  if (ch < 32) return 6;
  if (ch < 0x80) return 1;
  if (ch < 0x800) return 2;
  if (ch < 0x10000) return 3;
  return 4;
}

static size_t notifyJsonStringBytes(const char* pValue, size_t len, bool nchar, size_t limit) {
  size_t bytes = 2;
  size_t stride = nchar ? sizeof(TdUcs4) : 1;
  for (size_t offset = 0; offset + stride <= len && bytes <= limit; offset += stride) {
    uint32_t ch = (uint8_t)pValue[offset];
    if (nchar) memcpy(&ch, pValue + offset, sizeof(TdUcs4));
    if (ch == 0) break;
    bytes += !nchar && ch >= 0x80 ? 1 : notifyJsonCharBytes(ch);
  }
  return bytes;
}

int32_t streamBuildBlockResultNotifyContent(const SStreamRunnerTask* pTask, const SSDataBlock* pBlock, char** ppContent,
                                            const SArray* pFields, const int32_t startRow, const int32_t endRow,
                                            uint64_t rowOffset, bool finished, bool* pHasNotifyRows) {
  int32_t code = 0, lino = 0;
  cJSON*  pContent = NULL;
  cJSON*  pResult = NULL;
  cJSON*  pRow = NULL;
  bool    hasNotifyFilter = (pTask->addOptions & NOTIFY_HAS_FILTER) != 0;
  int32_t filteredRows = 0;
  int32_t curSize = endRow - startRow + 1;
  bool persistOnly = pTask->task.persistNotify != NULL &&
                     !streamHasNotifyDestination(pTask->notification.pNotifyAddrUrls);
  size_t resultBytes = 0;

  if (pHasNotifyRows != NULL) {
    *pHasNotifyRows = !hasNotifyFilter;
  }

  pResult = cJSON_CreateObject();
  QUERY_CHECK_NULL(pResult, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);

  cJSON* pArr = cJSON_AddArrayToObject(pResult, "data");
  QUERY_CHECK_NULL(pArr, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);

  if (pBlock && pBlock->info.rows > 0) {
    int32_t          realCols = taosArrayGetSize(pBlock->pDataBlock);
    SColumnInfoData* pFilterCol = NULL;
    if (hasNotifyFilter) {
      realCols -= 1;
      pFilterCol = taosArrayGet(pBlock->pDataBlock, realCols);
      if (pFilterCol->info.type != TSDB_DATA_TYPE_BOOL) {
        stError("invalid filter column type: %d", pFilterCol->info.type);
        code = TSDB_CODE_INVALID_PARA;
        goto _end;
      }
    }

    for (int32_t rowIdx = startRow; rowIdx <= endRow && rowIdx < pBlock->info.rows; ++rowIdx) {
      if (pFilterCol != NULL) {
        if (colDataIsNull_s(pFilterCol, rowIdx)) {
          continue;
        }
        bool filter = *(bool*)colDataGetData(pFilterCol, rowIdx);
        if (!filter) {
          continue;
        }
      }
      pRow = cJSON_CreateObject();
      QUERY_CHECK_NULL(pRow, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
      resultBytes += 2 + (filteredRows > 0);

      for (int32_t colIdx = 0; colIdx < realCols; ++colIdx) {
        const SColumnInfoData*   pCol = taosArrayGet(pBlock->pDataBlock, colIdx);
        const SFieldWithOptions* pField = taosArrayGet(pFields, colIdx);
        const char*              colName = "unknown";
        if (!pField) {
          stError("failed to get field name for notification, colIdx: %d, fields arr size: %" PRId64, colIdx,
                  (int64_t)taosArrayGetSize(pFields));
          continue;
        }
        colName = pField->name;
        bool isNull = colDataIsNull_s(pCol, rowIdx);
        const char* pValue = isNull ? NULL : colDataGetData(pCol, rowIdx);
        bool nchar = pCol->info.type == TSDB_DATA_TYPE_NCHAR;
        bool textColumn = !isNull && (nchar || pCol->info.type == TSDB_DATA_TYPE_VARCHAR);
        if (persistOnly) {
          resultBytes += notifyJsonStringBytes(colName, strlen(colName), false, STREAM_NOTIFY_PERSIST_ROW_MAX_BYTES) +
                         1 + (pRow->child != NULL);
          if (resultBytes > STREAM_NOTIFY_PERSIST_ROW_MAX_BYTES) goto _oversize;
          if (textColumn) {
            resultBytes += notifyJsonStringBytes(varDataVal(pValue), varDataLen(pValue), nchar,
                                                 STREAM_NOTIFY_PERSIST_ROW_MAX_BYTES - resultBytes);
            if (resultBytes > STREAM_NOTIFY_PERSIST_ROW_MAX_BYTES) goto _oversize;
          }
        }
        code = jsonAddColumnField(colName, &pCol->info, isNull, pValue, pRow);
        QUERY_CHECK_CODE(code, lino, _end);
        if (persistOnly && !textColumn) {
          char* encoded = cJSON_PrintUnformatted(pRow->child->prev);
          QUERY_CHECK_NULL(encoded, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
          resultBytes += strlen(encoded);
          cJSON_free(encoded);
          if (resultBytes > STREAM_NOTIFY_PERSIST_ROW_MAX_BYTES) goto _oversize;
        }
      }

      if (persistOnly && resultBytes > STREAM_NOTIFY_PERSIST_ROW_MAX_BYTES) goto _oversize;
      TSDB_CHECK_CONDITION(cJSON_AddItemToArray(pArr, pRow), code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
      filteredRows++;
      pRow = NULL;
    }
  }

  if (hasNotifyFilter) {
    curSize = filteredRows;
    if (pHasNotifyRows != NULL) {
      *pHasNotifyRows = (filteredRows > 0);
    }
  }

  cJSON* size = cJSON_CreateNumber(curSize);
  QUERY_CHECK_NULL(size, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  JSON_CHECK_ADD_ITEM_SAFE(pResult, "curSize", size);

  cJSON* offset = cJSON_CreateNumber(rowOffset);
  QUERY_CHECK_NULL(offset, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  JSON_CHECK_ADD_ITEM_SAFE(pResult, "curOffset", offset);

  cJSON* finish = cJSON_CreateBool(finished);
  QUERY_CHECK_NULL(finish, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  JSON_CHECK_ADD_ITEM_SAFE(pResult, "finish", finish);

  pContent = cJSON_CreateObject();
  QUERY_CHECK_NULL(pContent, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  JSON_CHECK_ADD_ITEM(pContent, "result", pResult);
  pResult = NULL;
  *ppContent = cJSON_PrintUnformatted(pContent);
  QUERY_CHECK_NULL(*ppContent, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  goto _end;

_oversize:
  code = TSDB_CODE_STREAM_INVALID_NOTIFY;
  stError("streamId:%" PRIx64 " notify event too large to persist, result bytes:%zu",
          pTask->task.streamId, resultBytes);
_end:
  if (pRow) cJSON_Delete(pRow);
  if (pResult) cJSON_Delete(pResult);
  if (pContent) cJSON_Delete(pContent);
  if (code) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t streamAppendNotifyHeader(const char* streamName, SStringBuilder* pBuilder) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  cJSON*  stream = NULL;
  cJSON*  streams = NULL;
  cJSON*  obj = NULL;
  char*   temp = NULL;

  char msgId[37];
  code = taosGetSystemUUIDLimit36(msgId, sizeof(msgId));
  QUERY_CHECK_CODE(code, lino, _end);

  stream = cJSON_CreateObject();
  QUERY_CHECK_NULL(stream, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  JSON_CHECK_ADD_ITEM(stream, "streamName", cJSON_CreateStringReference(streamName));
  JSON_CHECK_ADD_ITEM(stream, "events", cJSON_CreateArray());

  streams = cJSON_CreateArray();
  QUERY_CHECK_NULL(streams, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  TSDB_CHECK_CONDITION(cJSON_AddItemToArray(streams, stream), code, lino, _end, TSDB_CODE_OUT_OF_MEMORY)
  stream = NULL;

  obj = cJSON_CreateObject();
  QUERY_CHECK_NULL(obj, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  JSON_CHECK_ADD_ITEM(obj, "messageId", cJSON_CreateStringReference(msgId));
  JSON_CHECK_ADD_ITEM(obj, "timestamp", cJSON_CreateNumber(taosGetTimestampMs()));
  JSON_CHECK_ADD_ITEM(obj, "streams", streams);
  streams = NULL;

  temp = cJSON_PrintUnformatted(obj);
  QUERY_CHECK_NULL(temp, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  size_t tempLen = strlen(temp);
  size_t required = pBuilder->pos + tempLen;
  if (required > pBuilder->size) {
    size_t capacity = required * 2;
    char*  pBuf = taosMemoryRealloc(pBuilder->buf, capacity);
    QUERY_CHECK_NULL(pBuf, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
    pBuilder->buf = pBuf;
    pBuilder->size = capacity;
  }
  (void)memcpy(pBuilder->buf + pBuilder->pos, temp, tempLen);
  pBuilder->pos = required;

_end:
  if (temp != NULL) {
    cJSON_free(temp);
  }
  if (obj != NULL) {
    cJSON_Delete(obj);
  }
  if (streams != NULL) {
    cJSON_Delete(streams);
  }
  if (stream != NULL) {
    cJSON_Delete(stream);
  }
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t streamBuildNotifyTriggerId(int64_t groupId, int64_t windowStart, const char* conditionPath, char* triggerId) {
  size_t pathLen = (conditionPath != NULL) ? strlen(conditionPath) : 0;
  size_t bufLen = sizeof(uint64_t) + sizeof(uint64_t) + pathLen;
  char*  buf = taosMemoryMalloc(bufLen);
  if (buf == NULL) {
    return terrno;
  }
  size_t   pos = 0;
  uint64_t group = (uint64_t)groupId;
  uint64_t start = (uint64_t)windowStart;
  TAOS_MEMCPY(buf + pos, &group, sizeof(group));
  pos += sizeof(group);
  TAOS_MEMCPY(buf + pos, &start, sizeof(start));
  pos += sizeof(start);
  if (pathLen > 0) {
    TAOS_MEMCPY(buf + pos, conditionPath, pathLen);
    pos += pathLen;
  }
  uint64_t hash = MurmurHash3_64(buf, (uint32_t)pos);
  taosMemoryFree(buf);
  (void)u64toaFastLut(hash, triggerId);
  return TSDB_CODE_SUCCESS;
}

static int64_t streamNotifyTsToMs(int64_t ts, int8_t precision) {
  if (precision == TSDB_TIME_PRECISION_MILLI) {
    return ts;
  }
  return convertTimePrecision(ts, precision, TSDB_TIME_PRECISION_MILLI);
}

static int64_t streamNotifyWallNsToMs(int64_t wallNs) { return wallNs / 1000000LL; }

static void stNestedTriggerIdUpdateI32(T_MD5_CTX* pContext, int32_t value) {
  uint32_t encoded = (uint32_t)value;
  uint8_t  bytes[sizeof(encoded)] = {
      (uint8_t)(encoded >> 24),
      (uint8_t)(encoded >> 16),
      (uint8_t)(encoded >> 8),
      (uint8_t)encoded,
  };
  tMD5Update(pContext, bytes, sizeof(bytes));
}

static void stNestedTriggerIdUpdateI64(T_MD5_CTX* pContext, int64_t value) {
  uint64_t encoded = (uint64_t)value;
  uint8_t  bytes[sizeof(encoded)] = {
      (uint8_t)(encoded >> 56), (uint8_t)(encoded >> 48), (uint8_t)(encoded >> 40), (uint8_t)(encoded >> 32),
      (uint8_t)(encoded >> 24), (uint8_t)(encoded >> 16), (uint8_t)(encoded >> 8),  (uint8_t)encoded,
  };
  tMD5Update(pContext, bytes, sizeof(bytes));
}

int32_t stBuildNestedTriggerId(int64_t gid, const SWindowLineage* pLineage, TSKEY leafStart, int32_t windowIndex,
                               char triggerId[STREAM_NESTED_TRIGGER_ID_LEN]) {
  if (pLineage == NULL || pLineage->pScopes == NULL || triggerId == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  triggerId[0] = '\0';
  int32_t scopeCount = taosArrayGetSize(pLineage->pScopes);
  if (scopeCount <= 0 || scopeCount >= STREAM_WINDOW_MAX_LAYERS ||
      pLineage->pScopes->elemSize != sizeof(SScopeInstanceId)) {
    return TSDB_CODE_INVALID_PARA;
  }

  T_MD5_CTX context = {0};
  tMD5Init(&context);
  uint8_t version = 1;
  tMD5Update(&context, &version, sizeof(version));
  stNestedTriggerIdUpdateI64(&context, gid);
  uint8_t lineageDepth = (uint8_t)scopeCount;
  tMD5Update(&context, &lineageDepth, sizeof(lineageDepth));
  for (int32_t i = 0; i < scopeCount; ++i) {
    const SScopeInstanceId* pScope = taosArrayGet(pLineage->pScopes, i);
    if (pScope == NULL || pScope->layerIndex != i) {
      return TSDB_CODE_INVALID_PARA;
    }
    stNestedTriggerIdUpdateI64(&context, pScope->openingTs);
  }
  stNestedTriggerIdUpdateI64(&context, leafStart);
  if (windowIndex >= 0) stNestedTriggerIdUpdateI32(&context, windowIndex);
  tMD5Final(&context);

  int32_t len = snprintf(
      triggerId, STREAM_NESTED_TRIGGER_ID_LEN, "%02x%02x%02x%02x%02x%02x%02x%02x%02x%02x%02x%02x%02x%02x%02x%02x",
      context.digest[0], context.digest[1], context.digest[2], context.digest[3], context.digest[4], context.digest[5],
      context.digest[6], context.digest[7], context.digest[8], context.digest[9], context.digest[10],
      context.digest[11], context.digest[12], context.digest[13], context.digest[14], context.digest[15]);
  return len == STREAM_NESTED_TRIGGER_ID_LEN - 1 ? TSDB_CODE_SUCCESS : TSDB_CODE_FAILED;
}

typedef struct {
  char*    pEventJson;
  int32_t  eventJsonBytes;
  char*    pPayload;
  int32_t  payloadLen;
  bool     persistEvent;
} SStreamTriggerNoticeItem;

typedef struct {
  int32_t urlLen;
  int32_t payloadLen;
  char    data[];
} SStreamQueuedNotice;

#define STREAM_NOTICE_QUEUE_CAPACITY     4096
#define STREAM_NOTICE_QUEUE_MEMORY_BYTES (64LL * 1024 * 1024)

static SSingleWorker gStreamNoticeWorker = {0};
static bool          gStreamNoticeWorkerReady = false;

struct SStreamTriggerNoticeBatch {
  const SArray*                 pNotifyAddrUrls;
  SList                         staged;
  SStreamNotifyPersistContext*  pPersist;
  const char*                   pStreamName;
  size_t                        stagedPersistBytes;
  int64_t                       streamId;
  int64_t                       taskId;
};

static void stTriggerNoticeItemDestroy(SStreamTriggerNoticeItem* pItem) {
  if (pItem == NULL) {
    return;
  }
  cJSON_free(pItem->pEventJson);
  taosMemoryFreeClear(pItem->pPayload);
}

static void streamLogNotifyPersistStats(int64_t streamId, int64_t taskId, int32_t code,
                                        const SStreamNotifyPersistStats* pStats) {
  if (code == TSDB_CODE_SUCCESS) code = pStats->code;
  if (code != TSDB_CODE_SUCCESS || pStats->numOfRejected > 0 || pStats->numOfFailed > 0 ||
      pStats->numOfUnconfirmed > 0) {
    stError("streamId:%" PRIx64 " taskId:%" PRIx64 " notify persist failed, oversize:%d, rejected:%d, "
           "failed:%d, unconfirmed:%d, code:%s", streamId, taskId, pStats->numOfOversize, pStats->numOfRejected,
           pStats->numOfFailed, pStats->numOfUnconfirmed, tstrerror(code));
  }
  if (pStats->numOfOversize > 0) {
    stError("streamId:%" PRIx64 " taskId:%" PRIx64 " notify event too large to persist, events:%d",
            streamId, taskId, pStats->numOfOversize);
  }
}

static void stTriggerNoticeListClear(SList* pList) {
  if (pList == NULL) {
    return;
  }

  SListNode* pNode = NULL;
  while ((pNode = tdListPopHead(pList)) != NULL) {
    stTriggerNoticeItemDestroy((SStreamTriggerNoticeItem*)pNode->data);
    taosMemoryFree(pNode);
  }
}

int32_t stTriggerNoticeBatchCreate(SStreamTriggerNoticeBatch** ppBatch) {
  if (ppBatch == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  *ppBatch = NULL;
  SStreamTriggerNoticeBatch* pBatch = taosMemoryCalloc(1, sizeof(*pBatch));
  if (pBatch == NULL) {
    return terrno;
  }
  tdListInit(&pBatch->staged, sizeof(SStreamTriggerNoticeItem));
  *ppBatch = pBatch;
  return TSDB_CODE_SUCCESS;
}

static int32_t streamNestedNotifyEventType(int32_t notifyType, const char** ppEventType) {
  if (ppEventType == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  switch (notifyType) {
    case STRIGGER_EVENT_WINDOW_OPEN:
      *ppEventType = "WINDOW_OPEN";
      return TSDB_CODE_SUCCESS;
    case STRIGGER_EVENT_WINDOW_CLOSE:
      *ppEventType = "WINDOW_CLOSE";
      return TSDB_CODE_SUCCESS;
    case STRIGGER_EVENT_IDLE:
      *ppEventType = "IDLE";
      return TSDB_CODE_SUCCESS;
    case STRIGGER_EVENT_RESUME:
      *ppEventType = "RESUME";
      return TSDB_CODE_SUCCESS;
    case STRIGGER_EVENT_ON_TIME:
      *ppEventType = "ON_TIME";
      return TSDB_CODE_SUCCESS;
    default:
      *ppEventType = NULL;
      return TSDB_CODE_INVALID_PARA;
  }
}

static bool streamNestedNotifyUsesLeafIdentity(int32_t notifyType) {
  return notifyType == STRIGGER_EVENT_WINDOW_OPEN || notifyType == STRIGGER_EVENT_WINDOW_CLOSE ||
         notifyType == STRIGGER_EVENT_ON_TIME;
}

static int32_t streamNestedNotifyTriggerType(int32_t triggerType, int32_t notifyType, const char** ppTriggerType) {
  if (ppTriggerType == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  switch (triggerType) {
    case STREAM_TRIGGER_PERIOD:
      *ppTriggerType = "Period";
      return TSDB_CODE_SUCCESS;
    case STREAM_TRIGGER_SLIDING:
      *ppTriggerType = notifyType == STRIGGER_EVENT_ON_TIME ? "Sliding" : "Interval";
      return TSDB_CODE_SUCCESS;
    case STREAM_TRIGGER_SESSION:
      *ppTriggerType = "Session";
      return TSDB_CODE_SUCCESS;
    case STREAM_TRIGGER_COUNT:
      *ppTriggerType = "Count";
      return TSDB_CODE_SUCCESS;
    case STREAM_TRIGGER_STATE:
      *ppTriggerType = "State";
      return TSDB_CODE_SUCCESS;
    case STREAM_TRIGGER_EVENT:
      *ppTriggerType = "Event";
      return TSDB_CODE_SUCCESS;
    default:
      *ppTriggerType = NULL;
      return TSDB_CODE_INVALID_PARA;
  }
}

static int32_t streamMergeNestedNotifyContent(cJSON* pTarget, const char* pContent) {
  if (pContent == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  cJSON* pSource = cJSON_Parse(pContent);
  if (!cJSON_IsObject(pSource)) {
    cJSON_Delete(pSource);
    return TSDB_CODE_INVALID_PARA;
  }

  cJSON* pItem = pSource->child;
  while (pItem != NULL) {
    cJSON* pNext = pItem->next;
    cJSON* pDetached = cJSON_DetachItemViaPointer(pSource, pItem);
    if (pDetached == NULL) {
      cJSON_Delete(pSource);
      return TSDB_CODE_OUT_OF_MEMORY;
    }
    if (pDetached->string != NULL &&
        (strcmp(pDetached->string, "triggerId") == 0 || strcmp(pDetached->string, "parentTriggerId") == 0)) {
      cJSON_Delete(pDetached);
      pItem = pNext;
      continue;
    }

    bool   added = false;
    cJSON* pExisting = pDetached->string == NULL ? NULL : cJSON_GetObjectItemCaseSensitive(pTarget, pDetached->string);
    if (pExisting != NULL) {
      added = cJSON_ReplaceItemViaPointer(pTarget, pExisting, pDetached);
    } else if (pDetached->string != NULL) {
      added = cJSON_AddItemToObject(pTarget, pDetached->string, pDetached);
    }
    if (!added) {
      cJSON_Delete(pDetached);
      cJSON_Delete(pSource);
      return TSDB_CODE_OUT_OF_MEMORY;
    }
    pItem = pNext;
  }

  cJSON_Delete(pSource);
  return TSDB_CODE_SUCCESS;
}

static bool streamIsCanonicalNestedTriggerId(const char* pTriggerId) {
  if (pTriggerId == NULL || strnlen(pTriggerId, STREAM_NESTED_TRIGGER_ID_LEN) != STREAM_NESTED_TRIGGER_ID_LEN - 1) {
    return false;
  }
  for (int32_t i = 0; i < STREAM_NESTED_TRIGGER_ID_LEN - 1; ++i) {
    const char c = pTriggerId[i];
    if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
      return false;
    }
  }
  return true;
}

typedef struct {
  bool    hasWindowIndex;
  int32_t windowIndex;
  bool    hasParentTriggerId;
  char    parentTriggerId[STREAM_NESTED_TRIGGER_ID_LEN];
} SStreamNestedEventIdentityMetadata;

static int32_t streamReadNestedEventIdentityMetadata(const char* pContent, int32_t triggerType, int32_t notifyType,
                                                     SStreamNestedEventIdentityMetadata* pMetadata) {
  *pMetadata = (SStreamNestedEventIdentityMetadata){0};
  const bool eventIdentity = triggerType == STREAM_TRIGGER_EVENT &&
                             (notifyType == STRIGGER_EVENT_WINDOW_OPEN || notifyType == STRIGGER_EVENT_WINDOW_CLOSE);
  if (pContent == NULL) return eventIdentity ? TSDB_CODE_INVALID_PARA : TSDB_CODE_SUCCESS;

  cJSON* pObject = cJSON_Parse(pContent);
  if (!cJSON_IsObject(pObject)) {
    cJSON_Delete(pObject);
    return TSDB_CODE_INVALID_PARA;
  }

  const cJSON* pWindowIndex = NULL;
  const cJSON* pParentTriggerId = NULL;
  int32_t      windowIndexCount = 0;
  int32_t      parentTriggerIdCount = 0;
  for (const cJSON* pItem = pObject->child; pItem != NULL; pItem = pItem->next) {
    if (pItem->string == NULL) continue;
    if (strcmp(pItem->string, "windowIndex") == 0) {
      pWindowIndex = pItem;
      ++windowIndexCount;
    } else if (strcmp(pItem->string, "parentTriggerId") == 0) {
      pParentTriggerId = pItem;
      ++parentTriggerIdCount;
    }
  }

  if (!eventIdentity) {
    cJSON_Delete(pObject);
    return windowIndexCount == 0 ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_PARA;
  }

  if (windowIndexCount != 1 || parentTriggerIdCount > 1) {
    cJSON_Delete(pObject);
    return TSDB_CODE_INVALID_PARA;
  }
  if (pWindowIndex != NULL) {
    if (!cJSON_IsNumber(pWindowIndex)) {
      cJSON_Delete(pObject);
      return TSDB_CODE_INVALID_PARA;
    }
    const double value = cJSON_GetNumberValue(pWindowIndex);
    if (!(value >= INT32_MIN && value <= INT32_MAX)) {
      cJSON_Delete(pObject);
      return TSDB_CODE_INVALID_PARA;
    }
    const int32_t index = (int32_t)value;
    if ((double)index != value || index < -1) {
      cJSON_Delete(pObject);
      return TSDB_CODE_INVALID_PARA;
    }
    pMetadata->hasWindowIndex = true;
    pMetadata->windowIndex = index;
  }

  if (pParentTriggerId != NULL && !pMetadata->hasWindowIndex) {
    cJSON_Delete(pObject);
    return TSDB_CODE_INVALID_PARA;
  }
  if (pMetadata->hasWindowIndex && pMetadata->windowIndex >= 0) {
    if (pParentTriggerId == NULL || !cJSON_IsString(pParentTriggerId) ||
        !streamIsCanonicalNestedTriggerId(cJSON_GetStringValue(pParentTriggerId))) {
      cJSON_Delete(pObject);
      return TSDB_CODE_INVALID_PARA;
    }
    pMetadata->hasParentTriggerId = true;
    memcpy(pMetadata->parentTriggerId, cJSON_GetStringValue(pParentTriggerId), STREAM_NESTED_TRIGGER_ID_LEN);
  } else if (pParentTriggerId != NULL) {
    cJSON_Delete(pObject);
    return TSDB_CODE_INVALID_PARA;
  }
  cJSON_Delete(pObject);
  return TSDB_CODE_SUCCESS;
}

static int32_t streamNestedLeafRuntimeTriggerType(int8_t leafTriggerType) {
  switch (leafTriggerType) {
    case WINDOW_TYPE_INTERVAL:
      return STREAM_TRIGGER_SLIDING;
    case WINDOW_TYPE_SESSION:
      return STREAM_TRIGGER_SESSION;
    case WINDOW_TYPE_STATE:
      return STREAM_TRIGGER_STATE;
    case WINDOW_TYPE_EVENT:
      return STREAM_TRIGGER_EVENT;
    case WINDOW_TYPE_COUNT:
      return STREAM_TRIGGER_COUNT;
    default:
      return -1;
  }
}

int32_t stResolveNestedLeafWindowIndex(int32_t runtimeTriggerType, const SLeafInstanceId* pLeafIdentity,
                                       int32_t notifyType, const char* pExtraNotifyContent, int32_t* pWindowIndex) {
  if (pLeafIdentity == NULL || pWindowIndex == NULL || !streamNestedNotifyUsesLeafIdentity(notifyType) ||
      streamNestedLeafRuntimeTriggerType(pLeafIdentity->triggerType) != runtimeTriggerType) {
    return TSDB_CODE_INVALID_PARA;
  }

  *pWindowIndex = -1;
  SStreamNestedEventIdentityMetadata metadata = {0};
  int32_t code = streamReadNestedEventIdentityMetadata(pExtraNotifyContent, runtimeTriggerType, notifyType, &metadata);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (pLeafIdentity->triggerType != WINDOW_TYPE_EVENT) return TSDB_CODE_SUCCESS;
  if (!metadata.hasWindowIndex || pLeafIdentity->nativeDiscriminator < -1 ||
      pLeafIdentity->nativeDiscriminator > INT32_MAX || pLeafIdentity->nativeDiscriminator != metadata.windowIndex) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pWindowIndex = metadata.windowIndex;
  return TSDB_CODE_SUCCESS;
}

static int32_t streamAddNotifyCommonFields(cJSON* pObject, const char* pEventType, const char* pTriggerType,
                                           int64_t gid) {
  if (pObject == NULL || pEventType == NULL || pTriggerType == NULL) return TSDB_CODE_INVALID_PARA;

  char gidBuf[32] = {0};
  snprintf(gidBuf, sizeof(gidBuf), "%" PRId64, gid);
  if (cJSON_AddStringToObject(pObject, "eventType", pEventType) == NULL ||
      cJSON_AddNumberToObject(pObject, "eventTime", taosGetTimestampMs()) == NULL ||
      cJSON_AddStringToObject(pObject, "triggerType", pTriggerType) == NULL ||
      cJSON_AddStringToObject(pObject, "groupId", gidBuf) == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t streamBuildNestedNotifyContent(const char* pTableName, const char* triggerTableName, int64_t gid,
                                              int32_t triggerType, const SSTriggerCalcParam* pParam,
                                              const char* pTriggerId, char** ppContent) {
  if (pParam == NULL || ppContent == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  char        groupTriggerId[32] = {0};
  const char* pEffectiveTriggerId = pTriggerId;
  if (streamNestedNotifyUsesLeafIdentity(pParam->notifyType)) {
    if (!streamIsCanonicalNestedTriggerId(pTriggerId)) return TSDB_CODE_INVALID_PARA;
  } else if (pParam->notifyType == STRIGGER_EVENT_IDLE || pParam->notifyType == STRIGGER_EVENT_RESUME) {
    streamBuildNotifyTriggerId(gid, pParam->wstart, "", groupTriggerId);
    pEffectiveTriggerId = groupTriggerId;
  } else {
    return TSDB_CODE_INVALID_PARA;
  }

  *ppContent = NULL;
  int32_t                            code = TSDB_CODE_SUCCESS;
  const char*                        pEventType = NULL;
  const char*                        pTriggerType = NULL;
  SStreamNestedEventIdentityMetadata eventIdentity = {0};
  code = streamNestedNotifyEventType(pParam->notifyType, &pEventType);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  code = streamNestedNotifyTriggerType(triggerType, pParam->notifyType, &pTriggerType);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  code = streamReadNestedEventIdentityMetadata(pParam->extraNotifyContent, triggerType, pParam->notifyType,
                                               &eventIdentity);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  cJSON* pObject = cJSON_CreateObject();
  if (pObject == NULL) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  code = streamAddNotifyCommonFields(pObject, pEventType, pTriggerType, gid);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  if (cJSON_AddStringToObject(pObject, "triggerTableName", triggerTableName != NULL ? triggerTableName : "") == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }
  if (pTableName != NULL && cJSON_AddStringToObject(pObject, "tableName", pTableName) == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }

  if (pParam->notifyType == STRIGGER_EVENT_IDLE || pParam->notifyType == STRIGGER_EVENT_RESUME) {
    if (cJSON_AddNumberToObject(pObject, "idleStart", pParam->idlestart) == NULL ||
        cJSON_AddNumberToObject(pObject, "idleEnd", pParam->idleend) == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _exit;
    }
  } else if (pParam->notifyType != STRIGGER_EVENT_ON_TIME) {
    if (cJSON_AddNumberToObject(pObject, "windowStart", pParam->wstart) == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _exit;
    }
    if (pParam->notifyType == STRIGGER_EVENT_WINDOW_CLOSE &&
        cJSON_AddNumberToObject(pObject, "windowEnd", pParam->wend) == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _exit;
    }
  } else if (triggerType == STREAM_TRIGGER_PERIOD) {
    if (cJSON_AddNumberToObject(pObject, "windowStart", pParam->triggerTime) == NULL ||
        cJSON_AddNumberToObject(pObject, "windowEnd", pParam->triggerTime) == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _exit;
    }
  } else if (triggerType == STREAM_TRIGGER_SLIDING) {
    if (cJSON_AddNumberToObject(pObject, "windowStart", pParam->prevTs) == NULL ||
        cJSON_AddNumberToObject(pObject, "windowEnd", pParam->currentTs) == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _exit;
    }
  }

  code = streamMergeNestedNotifyContent(pObject, pParam->extraNotifyContent);
  if (code != TSDB_CODE_SUCCESS) {
    goto _exit;
  }
  code = streamMergeNestedNotifyContent(pObject, pParam->resultNotifyContent);
  if (code != TSDB_CODE_SUCCESS) {
    goto _exit;
  }
  cJSON_DeleteItemFromObjectCaseSensitive(pObject, "triggerId");
  cJSON_DeleteItemFromObjectCaseSensitive(pObject, "parentTriggerId");
  if (eventIdentity.hasWindowIndex) {
    cJSON* pWindowIndex = cJSON_CreateNumber(eventIdentity.windowIndex);
    if (pWindowIndex == NULL) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _exit;
    }
    cJSON* pExisting = cJSON_GetObjectItemCaseSensitive(pObject, "windowIndex");
    bool   added = pExisting == NULL ? cJSON_AddItemToObject(pObject, "windowIndex", pWindowIndex)
                                     : cJSON_ReplaceItemInObjectCaseSensitive(pObject, "windowIndex", pWindowIndex);
    if (!added) {
      cJSON_Delete(pWindowIndex);
      code = TSDB_CODE_OUT_OF_MEMORY;
      goto _exit;
    }
  }
  if (cJSON_AddStringToObject(pObject, "triggerId", pEffectiveTriggerId) == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }
  if (eventIdentity.hasParentTriggerId &&
      cJSON_AddStringToObject(pObject, "parentTriggerId", eventIdentity.parentTriggerId) == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }

  *ppContent = cJSON_PrintUnformatted(pObject);
  if (*ppContent == NULL) {
    code = TSDB_CODE_OUT_OF_MEMORY;
  }

_exit:
  cJSON_Delete(pObject);
  return code;
}

// Serializes one nested leaf event into an event object, using the leaf identity to derive the trigger
// id. On success *ppContent is heap owned (cJSON_free).
static int32_t streamBuildNestedEventContent(const char* pTableName, const char* triggerTableName, int64_t gid,
                                             int32_t triggerType, const SStreamNestedPendingCalcEvent* pEvent,
                                             char** ppContent) {
  if (pEvent == NULL || ppContent == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  *ppContent = NULL;
  if (gid != pEvent->leafIdentity.gid) {
    return TSDB_CODE_INVALID_PARA;
  }

  char    triggerId[STREAM_NESTED_TRIGGER_ID_LEN] = {0};
  int32_t windowIndex = -1;
  int32_t code = stResolveNestedLeafWindowIndex(triggerType, &pEvent->leafIdentity, pEvent->calcParam.notifyType,
                                                pEvent->calcParam.extraNotifyContent, &windowIndex);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  code = stBuildNestedTriggerId(pEvent->leafIdentity.gid, &pEvent->leafIdentity.lineage, pEvent->leafIdentity.openingTs,
                                windowIndex, triggerId);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  return streamBuildNestedNotifyContent(pTableName, triggerTableName, gid, triggerType, &pEvent->calcParam, triggerId,
                                        ppContent);
}

static int32_t streamWrapNestedTriggerNotice(const char* streamName, const char* pContent,
                                             char** ppPayload, int32_t* pPayloadLen) {
  if (streamName == NULL || pContent == NULL || ppPayload == NULL || pPayloadLen == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  *ppPayload = NULL;
  *pPayloadLen = 0;
  int32_t        code = TSDB_CODE_SUCCESS;
  SStringBuilder builder = {0};
  if (taosStringBuilderSetJmp(&builder) != 0) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }

  const char* pStreamName = streamNotifyNameWithoutAccount(streamName);
  code = streamAppendNotifyHeader(pStreamName, &builder);
  if (code != TSDB_CODE_SUCCESS) {
    goto _exit;
  }

  const char* pTail = "]}]}";
  size_t      tailLen = strlen(pTail);
  if (builder.pos < tailLen) {
    code = TSDB_CODE_INTERNAL_ERROR;
    goto _exit;
  }
  builder.pos -= tailLen;
  taosStringBuilderAppendString(&builder, pContent);
  taosStringBuilderAppendStringLen(&builder, pTail, tailLen);

  size_t payloadLen = 0;
  char*  pPayload = taosStringBuilderGetResult(&builder, &payloadLen);
  if (payloadLen > INT32_MAX) {
    code = TSDB_CODE_INVALID_PARA;
    goto _exit;
  }
  *ppPayload = pPayload;
  *pPayloadLen = (int32_t)payloadLen;
  builder.buf = NULL;
  builder.pos = 0;
  builder.size = 0;

_exit:
  taosStringBuilderDestroy(&builder);
  return code;
}

int32_t streamBuildNestedTriggerWindowNotice(const SStreamTriggerTask* pTask, const char* pTableName,
                                             const char* triggerTableName, int64_t gid, int32_t triggerType,
                                             const SStreamNestedPendingCalcEvent* pEvent, char** ppPayload,
                                             int32_t* pPayloadLen) {
  if (pTask == NULL || pTask->streamName == NULL || pEvent == NULL || ppPayload == NULL || pPayloadLen == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppPayload = NULL;
  *pPayloadLen = 0;
  char* pContent = NULL;
  int32_t code = streamBuildNestedEventContent(pTableName, triggerTableName, gid, triggerType, pEvent, &pContent);
  if (code == TSDB_CODE_SUCCESS) {
    code = streamWrapNestedTriggerNotice(pTask->streamName, pContent, ppPayload, pPayloadLen);
  }
  cJSON_free(pContent);
  return code;
}

bool streamHasNotifyDestination(const SArray* pNotifyAddrUrls) {
  for (int32_t i = 0; i < taosArrayGetSize(pNotifyAddrUrls); ++i) {
    const char* const* ppUrl = taosArrayGet(pNotifyAddrUrls, i);
    if (ppUrl != NULL && *ppUrl != NULL && (*ppUrl)[0] != '\0') {
      return true;
    }
  }
  return false;
}

int32_t stTriggerNoticeBatchStageWindow(SStreamTriggerNoticeBatch* pBatch, const SStreamTriggerTask* pTask,
                                        const char* pTableName, const char* triggerTableName, int64_t gid,
                                        int32_t triggerType, const SStreamNestedPendingCalcEvent* pEvent) {
  if (pBatch == NULL || pTask == NULL || pEvent == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pEvent->calcParam.notifyType == STRIGGER_EVENT_WINDOW_NONE ||
      (pTask->notifyEventType & pEvent->calcParam.notifyType) == 0) {
    return TSDB_CODE_SUCCESS;
  }
  const bool hasValidDestination = streamHasNotifyDestination(pTask->pNotifyAddrUrls);
  // Without a destination there is nothing to build, unless the task persists its notifications:
  // persistence has a target of its own and must not depend on a websocket being configured.
  if (!hasValidDestination && pTask->task.persistNotify == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  if (pBatch->pNotifyAddrUrls != NULL && pBatch->pNotifyAddrUrls != pTask->pNotifyAddrUrls) {
    return TSDB_CODE_INVALID_PARA;
  }
  pBatch->pNotifyAddrUrls = pTask->pNotifyAddrUrls;
  pBatch->pPersist = pTask->task.persistNotify;
  pBatch->streamId = pTask->task.streamId;
  pBatch->taskId = pTask->task.taskId;

  pBatch->pStreamName = pTask->streamName;
  char* pEventJson = NULL;
  char* pPayload = NULL;
  int32_t payloadLen = 0;
  int32_t code = pBatch->pPersist == NULL
                     ? streamBuildNestedTriggerWindowNotice(pTask, pTableName, triggerTableName, gid, triggerType,
                                                            pEvent, &pPayload, &payloadLen)
                     : streamBuildNestedEventContent(pTableName, triggerTableName, gid, triggerType, pEvent,
                                                     &pEventJson);
  if (code != TSDB_CODE_SUCCESS) {
    stError("streamId:%" PRIx64 " taskId:%" PRIx64 " cannot serialize nested notification: %s",
            pBatch->streamId, pBatch->taskId, tstrerror(code));
    return hasValidDestination ? code : TSDB_CODE_SUCCESS;
  }
  size_t eventBytes = pEventJson == NULL ? 0 : strlen(pEventJson);
  if (eventBytes > INT32_MAX) {
    stError("streamId:%" PRIx64 " taskId:%" PRIx64 " nested notification is too large, bytes:%zu",
            pBatch->streamId, pBatch->taskId, eventBytes);
    cJSON_free(pEventJson);
    return TSDB_CODE_SUCCESS;
  }
  size_t persistBytes = eventBytes + 1 + sizeof(SListNode) + sizeof(SStreamTriggerNoticeItem);
  bool persistEvent = pBatch->pPersist != NULL;
  if (persistEvent && persistBytes > STREAM_NOTIFY_PERSIST_BUDGET_BYTES - pBatch->stagedPersistBytes) {
    stError("streamId:%" PRIx64 " taskId:%" PRIx64 " notify persist failed, nested staging limit exceeded, "
            "event bytes:%zu, staged bytes:%zu, push:%d",
            pBatch->streamId, pBatch->taskId, eventBytes, pBatch->stagedPersistBytes, hasValidDestination);
    if (!hasValidDestination) {
      cJSON_free(pEventJson);
      return TSDB_CODE_SUCCESS;
    }
    persistEvent = false;
  }

  SListNode* pNode = taosMemoryCalloc(1, sizeof(SListNode) + sizeof(SStreamTriggerNoticeItem));
  if (pNode == NULL) {
    code = terrno;
    cJSON_free(pEventJson);
    taosMemoryFree(pPayload);
    stError("streamId:%" PRIx64 " taskId:%" PRIx64 " cannot stage nested notification: %s",
            pBatch->streamId, pBatch->taskId, tstrerror(code));
    return hasValidDestination ? code : TSDB_CODE_SUCCESS;
  }
  SStreamTriggerNoticeItem* pItem = (SStreamTriggerNoticeItem*)pNode->data;
  pItem->pEventJson = pEventJson;
  pItem->eventJsonBytes = (int32_t)eventBytes;
  pItem->pPayload = pPayload;
  pItem->payloadLen = payloadLen;
  pItem->persistEvent = persistEvent;
  if (persistEvent) pBatch->stagedPersistBytes += persistBytes;
  tdListAppendNode(&pBatch->staged, pNode);

  return TSDB_CODE_SUCCESS;
}

bool stTriggerNoticeBatchHasItems(const SStreamTriggerNoticeBatch* pBatch) {
  return pBatch != NULL && listHead(&pBatch->staged) != NULL;
}

int32_t streamSendNotifyPayloadCached(const char* pUrl, const char* pPayload, int32_t payloadLen) {
  if (pUrl == NULL || pUrl[0] == '\0' || pPayload == NULL || payloadLen <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  SCURL*  pConnection = NULL;
  int32_t code = tcurlGetConnection(pUrl, &pConnection);
  if (code != TSDB_CODE_SUCCESS || pConnection == NULL || pConnection->pConn == NULL) {
    closeThreadNotificationConn();
    return code == TSDB_CODE_SUCCESS ? TSDB_CODE_RPC_NETWORK_UNAVAIL : code;
  }

  size_t totalLen = (size_t)payloadLen;
  size_t sentLen = 0;
  int64_t sendStartMonoMs = taosGetMonoTimestampMs();
  while (sentLen < totalLen) {
    size_t nbytes = 0;
    code = tcurlSend(pConnection, pPayload + sentLen, totalLen - sentLen, &nbytes,
                     sentLen == 0 ? (curl_off_t)totalLen : 0, CURLWS_TEXT | CURLWS_OFFSET, sendStartMonoMs);
    if (code != TSDB_CODE_SUCCESS || nbytes == 0 || nbytes > totalLen - sentLen) {
      closeThreadNotificationConn();
      return TSDB_CODE_RPC_NETWORK_UNAVAIL;
    }
    sentLen += nbytes;
  }
  return TSDB_CODE_SUCCESS;
}

static void streamNoticeQueueProcess(SQueueInfo* pInfo, void* pItem) {
  TAOS_UNUSED(pInfo);
  SStreamQueuedNotice* pNotice = pItem;
  const char*          pUrl = pNotice->data;
  const char*          pPayload = pNotice->data + pNotice->urlLen + 1;
  int32_t              code = streamSendNotifyPayloadCached(pUrl, pPayload, pNotice->payloadLen);
  if (code != TSDB_CODE_SUCCESS) {
    stWarn("failed to send nested window notice to %s since %s", pUrl, tstrerror(code));
  }
  taosFreeQitem(pItem);
}

int32_t streamNoticeQueueInit(void) {
  if (gStreamNoticeWorkerReady) return TSDB_CODE_SUCCESS;
  SSingleWorkerCfg cfg = {
      .name = "stream-notice",
      .min = 1,
      .max = 1,
      .fp = streamNoticeQueueProcess,
      .poolType = QUERY_AUTO_QWORKER_POOL,
      .stopNoWaitQueue = true,
      .threadCategory = -1,
  };
  int32_t code = tSingleWorkerInit(&gStreamNoticeWorker, &cfg);
  if (code != TSDB_CODE_SUCCESS) return code;
  taosSetQueueCapacity(gStreamNoticeWorker.queue, STREAM_NOTICE_QUEUE_CAPACITY);
  taosSetQueueMemoryCapacity(gStreamNoticeWorker.queue, STREAM_NOTICE_QUEUE_MEMORY_BYTES);
  gStreamNoticeWorkerReady = true;
  return TSDB_CODE_SUCCESS;
}

void streamNoticeQueueCleanup(void) {
  if (!gStreamNoticeWorkerReady) return;
  gStreamNoticeWorkerReady = false;
  tSingleWorkerCleanup(&gStreamNoticeWorker);
  memset(&gStreamNoticeWorker, 0, sizeof(gStreamNoticeWorker));
}

int32_t streamEnqueueNotifyPayload(const char* pUrl, const char* pPayload, int32_t payloadLen) {
  if (pUrl == NULL || pUrl[0] == '\0' || pPayload == NULL || payloadLen <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (!gStreamNoticeWorkerReady) {
    return streamSendNotifyPayloadOnce(pUrl, pPayload, payloadLen);
  }

  size_t urlLen = strlen(pUrl);
  if (urlLen > INT32_MAX || urlLen + 1 + (size_t)payloadLen > INT32_MAX - sizeof(SStreamQueuedNotice)) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t              itemSize = sizeof(SStreamQueuedNotice) + (int32_t)urlLen + 1 + payloadLen;
  SStreamQueuedNotice* pNotice = NULL;
  int32_t              code = taosAllocateQitem(itemSize, DEF_QITEM, 0, (void**)&pNotice);
  if (code != TSDB_CODE_SUCCESS) return code;
  pNotice->urlLen = (int32_t)urlLen;
  pNotice->payloadLen = payloadLen;
  memcpy(pNotice->data, pUrl, urlLen + 1);
  memcpy(pNotice->data + urlLen + 1, pPayload, payloadLen);
  code = taosWriteQitem(gStreamNoticeWorker.queue, pNotice);
  if (code != TSDB_CODE_SUCCESS) taosFreeQitem(pNotice);
  return code;
}

void stTriggerNoticeBatchSend(SStreamTriggerNoticeBatch** ppBatch) {
  if (ppBatch == NULL || *ppBatch == NULL) {
    return;
  }

  SStreamTriggerNoticeBatch* pBatch = *ppBatch;
  SStreamNotifyPersistRound* pRound = NULL;
  if (pBatch->stagedPersistBytes > 0) {
    int32_t code = streamNotifyPersistBeginRound(pBatch->pPersist, &pRound);
    if (code != TSDB_CODE_SUCCESS) {
      stWarn("streamId:%" PRIx64 " taskId:%" PRIx64 " cannot start nested notification round: %s",
             pBatch->streamId, pBatch->taskId, tstrerror(code));
    }
  }

  int32_t persistCode = TSDB_CODE_SUCCESS;
  SListNode* pNode = NULL;
  while ((pNode = tdListPopHead(&pBatch->staged)) != NULL) {
    SStreamTriggerNoticeItem* pItem = (SStreamTriggerNoticeItem*)pNode->data;
    if (pRound != NULL && pItem->persistEvent) {
      int32_t appendCode = streamNotifyPersistAppend(pRound, pItem->pEventJson, pItem->eventJsonBytes);
      if (persistCode == TSDB_CODE_SUCCESS) persistCode = appendCode;
    }
    char* pPayload = pItem->pPayload;
    int32_t payloadLen = pItem->payloadLen;
    if (pPayload == NULL && streamHasNotifyDestination(pBatch->pNotifyAddrUrls)) {
      int32_t code = streamWrapNestedTriggerNotice(pBatch->pStreamName, pItem->pEventJson, &pPayload, &payloadLen);
      if (code != TSDB_CODE_SUCCESS) {
        stError("failed to encode staged nested notification: %s", tstrerror(code));
      }
    }
    for (int32_t i = 0; pPayload != NULL && i < taosArrayGetSize(pBatch->pNotifyAddrUrls); ++i) {
      char** ppUrl = taosArrayGet(pBatch->pNotifyAddrUrls, i);
      if (ppUrl == NULL || *ppUrl == NULL || (*ppUrl)[0] == '\0') continue;
      int32_t code = streamEnqueueNotifyPayload(*ppUrl, pPayload, payloadLen);
      if (code != TSDB_CODE_SUCCESS) {
        stWarn("failed to enqueue nested window notice to %s since %s", *ppUrl, tstrerror(code));
      }
    }
    if (pPayload != pItem->pPayload) taosMemoryFree(pPayload);
    stTriggerNoticeItemDestroy(pItem);
    taosMemoryFree(pNode);
  }
  if (pRound != NULL) {
    SStreamNotifyPersistStats stats = {0};
    int32_t code = streamNotifyPersistEndRound(&pRound, &stats);
    streamLogNotifyPersistStats(pBatch->streamId, pBatch->taskId, persistCode != TSDB_CODE_SUCCESS ? persistCode : code,
                                &stats);
  }
  taosMemoryFree(pBatch);
  *ppBatch = NULL;
}

void stTriggerNoticeBatchAbort(SStreamTriggerNoticeBatch** ppBatch) {
  if (ppBatch == NULL || *ppBatch == NULL) {
    return;
  }

  SStreamTriggerNoticeBatch* pBatch = *ppBatch;
  stTriggerNoticeListClear(&pBatch->staged);
  taosMemoryFree(pBatch);
  *ppBatch = NULL;
}

int32_t streamSendNotifyPayloadOnce(const char* pUrl, const char* pPayload, int32_t payloadLen) {
  if (pUrl == NULL || pUrl[0] == '\0' || pPayload == NULL || payloadLen <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  SCURL   connection = {0};
  connection.url = taosStrdup(pUrl);
  if (connection.url == NULL) {
    return terrno;
  }

  code = tcurlConnect(&connection.pConn, pUrl);
  if (code != TSDB_CODE_SUCCESS || connection.pConn == NULL) {
    if (code == TSDB_CODE_SUCCESS) {
      code = TSDB_CODE_FAILED;
    }
    goto _exit;
  }

  size_t totalLen = (size_t)payloadLen;
  size_t sentLen = 0;
  while (sentLen < totalLen) {
    size_t   nbytes = 0;
    CURLcode result = curl_ws_send(connection.pConn, pPayload + sentLen, totalLen - sentLen, &nbytes,
                                   sentLen == 0 ? (curl_off_t)totalLen : 0, CURLWS_TEXT | CURLWS_OFFSET);
    if (result != CURLE_OK || nbytes == 0 || nbytes > totalLen - sentLen) {
      code = TSDB_CODE_RPC_NETWORK_UNAVAIL;
      goto _exit;
    }
    sentLen += nbytes;
  }

_exit:
  tcurlClose(&connection);
  return code;
}

#define STREAM_EVENT_NOTIFY_RETRY_MS 50  // 50 ms

static bool streamPersistNestedResultNotices(SStreamTask* pTask, SStreamNotifyPersistRound** ppSharedRound,
                                             const char* pTableName, const char* triggerTableName,
                                             int32_t triggerType, int64_t gid, const SSTriggerCalcParam* pParams,
                                             const char* const* pTriggerIds, int32_t nParam, bool* pAttempted) {
  if (pTask->persistNotify == NULL || nParam <= 0) {
    return false;
  }

  SStreamNotifyPersistRound* pRound = ppSharedRound == NULL ? NULL : *ppSharedRound;
  int32_t                    firstError = TSDB_CODE_SUCCESS;
  int32_t                    numOfNotices = 0;
  for (int32_t i = 0; i < nParam; ++i) {
    if (pParams[i].notifyType == STRIGGER_EVENT_WINDOW_NONE) {
      continue;
    }
    if (pAttempted != NULL) *pAttempted = true;
    if (pRound == NULL) {
      int32_t code = streamNotifyPersistBeginRound(pTask->persistNotify, &pRound);
      if (code != TSDB_CODE_SUCCESS) {
        ST_TASK_WLOG("failed to begin nested notification round, error:%s", tstrerror(code));
        return false;
      }
    }

    ++numOfNotices;
    char*    pContent = NULL;
    int32_t code = streamBuildNestedNotifyContent(pTableName, triggerTableName, gid, triggerType, &pParams[i],
                                                 pTriggerIds[i], &pContent);
    if (code == TSDB_CODE_SUCCESS) {
      size_t contentLen = strlen(pContent);
      if (contentLen > INT32_MAX) {
        code = TSDB_CODE_STREAM_INVALID_NOTIFY;
        streamNotifyPersistRejectEvent(pRound, code, true);
      } else {
        code = streamNotifyPersistAppendResult(pRound, pContent, (int32_t)contentLen, pParams[i].notifyResultRows);
      }
    } else {
      streamNotifyPersistRejectEvent(pRound, code, false);
    }
    cJSON_free(pContent);
    if (code != TSDB_CODE_SUCCESS && firstError == TSDB_CODE_SUCCESS) {
      firstError = code;
    }
  }

  if (pRound == NULL) {
    return false;
  }
  if (ppSharedRound != NULL) {
    *ppSharedRound = pRound;
    return firstError == TSDB_CODE_SUCCESS;
  }
  SStreamNotifyPersistStats stats = {0};
  int32_t                   code = streamNotifyPersistEndRound(&pRound, &stats);
  if (code == TSDB_CODE_SUCCESS) code = firstError != TSDB_CODE_SUCCESS ? firstError : stats.code;
  streamLogNotifyPersistStats(pTask->streamId, pTask->taskId, code, &stats);
  bool confirmed = code == TSDB_CODE_SUCCESS && stats.numOfEvents == numOfNotices &&
                   stats.numOfRows == stats.numOfSubmitted + stats.numOfSkipped && stats.numOfRows > 0;
  if (confirmed) {
    ST_TASK_DLOG("persisted %d nested notifications in %d rows", stats.numOfEvents, stats.numOfSubmitted);
  }
  return confirmed;
}

int32_t streamSendNestedResultNotifyInRound(SStreamTask* pTask, SStreamNotifyPersistRound** ppSharedRound,
                                            const char* pStreamName, const char* pTableName,
                                            const char* triggerTableName, int32_t triggerType, int64_t gid,
                                            const SArray* pNotifyAddrUrls, int32_t addOptions,
                                            const SSTriggerCalcParam* pParams, const char* const* pTriggerIds,
                                            int32_t nParam, bool* pAttempted, bool* pAccepted) {
  if (pAttempted != NULL) *pAttempted = false;
  if (pAccepted != NULL) *pAccepted = false;
  if (pTask == NULL || pStreamName == NULL || (nParam > 0 && (pParams == NULL || pTriggerIds == NULL))) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (!streamHasNotifyDestination(pNotifyAddrUrls)) {
    bool accepted = streamPersistNestedResultNotices(pTask, ppSharedRound, pTableName, triggerTableName, triggerType, gid,
                                                     pParams, pTriggerIds, nParam, pAttempted);
    if (pAccepted != NULL) *pAccepted = accepted;
    return TSDB_CODE_SUCCESS;
  }

  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  int32_t        nSentParams = 0;
  SStringBuilder sb = {0};
  const char*    pMsgTail = "]}]}";
  char*          pMsg = NULL;
  char*          pContent = NULL;
  SCURL          conn = {0};
  bool           shouldNotify = false;
  bool           delivered = false;
  uint64_t       pushedRows = 0;
  SStreamNotifyPersistRound* pPersistRound = ppSharedRound == NULL ? NULL : *ppSharedRound;
  bool trackOutput = ppSharedRound != NULL && pTask->type == STREAM_RUNNER_TASK && pTask->persistNotify != NULL &&
                     ((SStreamRunnerTask*)pTask)->notification.calcNotifyOnly;

  if (nParam <= 0) {
    goto _end;
  }

  for (int32_t i = 0; i < nParam; ++i) {
    if (pParams[i].notifyType == STRIGGER_EVENT_WINDOW_NONE) {
      continue;
    }
    if (streamNestedNotifyUsesLeafIdentity(pParams[i].notifyType) &&
        !streamIsCanonicalNestedTriggerId(pTriggerIds[i])) {
      code = TSDB_CODE_INVALID_PARA;
      goto _end;
    }
    if (!streamNestedNotifyUsesLeafIdentity(pParams[i].notifyType) && pParams[i].notifyType != STRIGGER_EVENT_IDLE &&
        pParams[i].notifyType != STRIGGER_EVENT_RESUME) {
      code = TSDB_CODE_INVALID_PARA;
      goto _end;
    }
    shouldNotify = true;
  }
  if (!shouldNotify) {
    goto _end;
  }
  if (pAttempted != NULL) *pAttempted = true;
  if (pTask->persistNotify != NULL && pPersistRound == NULL) {
    int32_t openCode = streamNotifyPersistBeginRound(pTask->persistNotify, &pPersistRound);
    if (openCode != TSDB_CODE_SUCCESS) {
      stWarn("failed to open nested persistence round since %s; push continues", tstrerror(openCode));
    }
  }
  if (taosStringBuilderSetJmp(&sb) != 0) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    goto _end;
  }

  pStreamName = streamNotifyNameWithoutAccount(pStreamName);

  taosStringBuilderEnsureCapacity(&sb, 1024);
  size_t msgTailLen = strlen(pMsgTail);
  code = streamAppendNotifyHeader(pStreamName, &sb);
  QUERY_CHECK_CODE(code, lino, _end);
  sb.pos -= msgTailLen;
  for (int32_t i = 0; i < nParam; ++i) {
    if (pParams[i].notifyType == STRIGGER_EVENT_WINDOW_NONE) {
      continue;
    }
    code = streamBuildNestedNotifyContent(pTableName, triggerTableName, gid, triggerType, &pParams[i], pTriggerIds[i],
                                          &pContent);
    QUERY_CHECK_CODE(code, lino, _end);
    taosStringBuilderAppendString(&sb, pContent);
    if (pPersistRound != NULL) {
      size_t contentLen = strlen(pContent);
      if (contentLen > INT32_MAX) {
        code = TSDB_CODE_INVALID_PARA;
        goto _end;
      }
      int32_t persistCode = trackOutput
                                ? streamNotifyPersistAppendDeferred(pPersistRound, pContent, (int32_t)contentLen,
                                                                    pParams[i].notifyResultRows)
                                : streamNotifyPersistAppendResult(pPersistRound, pContent, (int32_t)contentLen,
                                                                  pParams[i].notifyResultRows);
      if (persistCode != TSDB_CODE_SUCCESS) {
        stWarn("failed to append nested notification for persistence since %s; push continues",
               tstrerror(persistCode));
      }
    }
    cJSON_free(pContent);
    pContent = NULL;
    taosStringBuilderAppendChar(&sb, ',');
    ++nSentParams;
    if (trackOutput) {
      uint64_t rows = pParams[i].notifyResultRows;
      pushedRows = UINT64_MAX - pushedRows < rows ? UINT64_MAX : pushedRows + rows;
    }
  }
  sb.pos -= 1;
  taosStringBuilderAppendStringLen(&sb, pMsgTail, msgTailLen);
  pMsg = taosStringBuilderGetResult(&sb, NULL);

  if (pPersistRound != NULL && ppSharedRound == NULL) {
    SStreamNotifyPersistStats st = {0};
    int32_t persistCode = streamNotifyPersistEndRound(&pPersistRound, &st);
    streamLogNotifyPersistStats(pTask->streamId, pTask->taskId, persistCode, &st);
  }

  const int32_t numOfUrls = pNotifyAddrUrls == NULL ? 0 : TARRAY_SIZE(pNotifyAddrUrls);
  for (int32_t i = 0; i < numOfUrls; ++i) {
    char** pUrl = TARRAY_GET_ELEM(pNotifyAddrUrls, i);
    if (*pUrl == NULL || (*pUrl)[0] == '\0') {
      continue;
    }

    conn.url = taosStrdup(*pUrl);
    QUERY_CHECK_NULL(conn.url, code, lino, _end, terrno);
    code = tcurlConnect(&conn.pConn, *pUrl);
    if (code != TSDB_CODE_SUCCESS) {
      ST_TASK_ELOG("failed to get stream notify handle of %s", *pUrl);
      tcurlClose(&conn);
      if (addOptions & NOTIFY_ON_FAILURE_PAUSE) {
        taosMsleep(STREAM_EVENT_NOTIFY_RETRY_MS);
        --i;
        continue;
      }
      code = TSDB_CODE_SUCCESS;
      continue;
    }

    size_t   totalLen = sb.pos;
    size_t   sentLen = 0;
    int64_t  sendStartMonoMs = taosGetMonoTimestampMs();
    CURLcode res = CURLE_OK;
    while (sentLen < totalLen) {
      size_t nbytes = 0;
      if (sentLen == 0) {
        res = tcurlSend(&conn, pMsg, totalLen, &nbytes, totalLen, CURLWS_TEXT | CURLWS_OFFSET, sendStartMonoMs);
      } else {
        res = tcurlSend(&conn, pMsg + sentLen, totalLen - sentLen, &nbytes, 0, CURLWS_TEXT | CURLWS_OFFSET,
                        sendStartMonoMs);
      }
      if (res != CURLE_OK || nbytes == 0 || nbytes > totalLen - sentLen) {
        if (res == CURLE_OK) {
          res = CURLE_SEND_ERROR;
        }
        break;
      }
      sentLen += nbytes;
    }
    tcurlClose(&conn);
    if (res != CURLE_OK) {
      ST_TASK_ELOG("failed to send stream notify msg to %s for %d", *pUrl, res);
      if (addOptions & NOTIFY_ON_FAILURE_PAUSE) {
        taosMsleep(STREAM_EVENT_NOTIFY_RETRY_MS);
        --i;
      } else {
        code = TSDB_CODE_SUCCESS;
      }
    } else {
      delivered = true;
      ST_TASK_DLOG("notify %d events to %s successfully", nSentParams, *pUrl);
    }
  }

_end:
  if (trackOutput) {
    uint64_t confirmedRows = streamNotifyPersistResolveDeferred(pPersistRound, delivered);
    streamRecordNotifyRunnerOutput(pTask, delivered ? pushedRows : confirmedRows);
  }
  if (pAccepted != NULL) *pAccepted = trackOutput ? delivered : shouldNotify && code == TSDB_CODE_SUCCESS;
  if (ppSharedRound != NULL) {
    *ppSharedRound = pPersistRound;
  } else if (pPersistRound != NULL) {
    (void)streamNotifyPersistAbortRound(&pPersistRound);
  }
  cJSON_free(pContent);
  tcurlClose(&conn);
  taosStringBuilderDestroy(&sb);
  if (code != TSDB_CODE_SUCCESS) {
    ST_TASK_ELOG("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t streamSendNestedResultNotifyContent(SStreamTask* pTask, const char* pStreamName, const char* pTableName,
                                            const char* triggerTableName, int32_t triggerType, int64_t gid,
                                            const SArray* pNotifyAddrUrls, int32_t addOptions,
                                            const SSTriggerCalcParam* pParams, const char* const* pTriggerIds,
                                            int32_t nParam, bool* pAttempted, bool* pAccepted) {
  return streamSendNestedResultNotifyInRound(pTask, NULL, pStreamName, pTableName, triggerTableName, triggerType, gid,
                                              pNotifyAddrUrls, addOptions, pParams, pTriggerIds, nParam,
                                              pAttempted, pAccepted);
}

static int32_t streamAppendNotifyContent(int32_t triggerType, int64_t groupId, const SSTriggerCalcParam* pParam,
                                         SStringBuilder* pBuilder, const char* tableName, const char* triggerTableName,
                                         int8_t precision, size_t maxBytes) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  cJSON*  obj = NULL;
  char*   temp = NULL;

  const char* eventType = NULL;
  if (pParam->notifyType == STRIGGER_EVENT_WINDOW_OPEN) {
    eventType = "WINDOW_OPEN";
  } else if (pParam->notifyType == STRIGGER_EVENT_WINDOW_CLOSE) {
    eventType = "WINDOW_CLOSE";
  } else if (pParam->notifyType == STRIGGER_EVENT_IDLE) {
    eventType = "IDLE";
  } else if (pParam->notifyType == STRIGGER_EVENT_RESUME) {
    eventType = "RESUME";
  } else if (pParam->notifyType == STRIGGER_EVENT_ON_TIME) {
    eventType = "ON_TIME";
  }

  char triggerId[32];
  bool hasEventTriggerId =
      triggerType == STREAM_TRIGGER_EVENT &&
      (pParam->notifyType == STRIGGER_EVENT_WINDOW_OPEN || pParam->notifyType == STRIGGER_EVENT_WINDOW_CLOSE) &&
      pParam->extraNotifyContent != NULL;
  if (!hasEventTriggerId) {
    code = streamBuildNotifyTriggerId(groupId, pParam->wstart, "", triggerId);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  const char* triggerTypeStr = NULL;
  switch (triggerType) {
    case STREAM_TRIGGER_PERIOD:
      triggerTypeStr = "Period";
      break;
    case STREAM_TRIGGER_SLIDING:
      triggerTypeStr = (pParam->notifyType == STRIGGER_EVENT_ON_TIME) ? "Sliding" : "Interval";
      break;
    case STREAM_TRIGGER_SESSION:
      triggerTypeStr = "Session";
      break;
    case STREAM_TRIGGER_COUNT:
      triggerTypeStr = "Count";
      break;
    case STREAM_TRIGGER_STATE:
      triggerTypeStr = "State";
      break;
    case STREAM_TRIGGER_EVENT:
      triggerTypeStr = "Event";
      break;
    default:
      code = TSDB_CODE_INVALID_PARA;
      QUERY_CHECK_CODE(code, lino, _end);
  }

  obj = cJSON_CreateObject();
  QUERY_CHECK_NULL(obj, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  JSON_CHECK_ADD_ITEM(obj, "eventType", cJSON_CreateStringReference(eventType));
  // eventTime: per-event data-domain time in milliseconds (unique across events).
  int64_t eventTimeMs;
  if (pParam->notifyType == STRIGGER_EVENT_IDLE || pParam->notifyType == STRIGGER_EVENT_RESUME) {
    // idlestart is wall-clock ns (union alias of wstart).
    eventTimeMs = streamNotifyWallNsToMs(pParam->idlestart);
  } else if (pParam->notifyType != STRIGGER_EVENT_ON_TIME) {
    eventTimeMs = streamNotifyTsToMs(pParam->wstart, precision);
  } else if (triggerType == STREAM_TRIGGER_PERIOD) {
    // Period ON_TIME uses taosGetTimestampNs() wall clock, not table precision.
    eventTimeMs = streamNotifyWallNsToMs(pParam->triggerTime);
  } else if (triggerType == STREAM_TRIGGER_SLIDING) {
    eventTimeMs = streamNotifyTsToMs(pParam->prevTs, precision);
  } else {
    eventTimeMs = streamNotifyWallNsToMs(pParam->triggerTime);
  }
  JSON_CHECK_ADD_ITEM(obj, "eventTime", cJSON_CreateNumber(eventTimeMs));
  if (!hasEventTriggerId) {
    JSON_CHECK_ADD_ITEM(obj, "triggerId", cJSON_CreateStringReference(triggerId));
  }
  JSON_CHECK_ADD_ITEM(obj, "triggerType", cJSON_CreateStringReference(triggerTypeStr));

  if (tableName != NULL) {
    JSON_CHECK_ADD_ITEM(obj, "tableName", cJSON_CreateStringReference(tableName));
  }

  JSON_CHECK_ADD_ITEM(obj, "triggerTableName",
                      cJSON_CreateStringReference(triggerTableName != NULL ? triggerTableName : ""));

  char gidBuf[32];
  snprintf(gidBuf, sizeof(gidBuf), "%" PRId64, groupId);
  JSON_CHECK_ADD_ITEM(obj, "groupId", cJSON_CreateString(gidBuf));

  if (pParam->notifyType == STRIGGER_EVENT_IDLE || pParam->notifyType == STRIGGER_EVENT_RESUME) {
    JSON_CHECK_ADD_ITEM(obj, "idleStart", cJSON_CreateNumber(streamNotifyWallNsToMs(pParam->idlestart)));
    JSON_CHECK_ADD_ITEM(obj, "idleEnd", cJSON_CreateNumber(streamNotifyWallNsToMs(pParam->idleend)));
  } else if (pParam->notifyType != STRIGGER_EVENT_ON_TIME) {
    JSON_CHECK_ADD_ITEM(obj, "windowStart", cJSON_CreateNumber(streamNotifyTsToMs(pParam->wstart, precision)));
    if (pParam->notifyType == STRIGGER_EVENT_WINDOW_CLOSE) {
      int64_t wend = streamNotifyTsToMs(pParam->wend, precision);
      JSON_CHECK_ADD_ITEM(obj, "windowEnd", cJSON_CreateNumber(wend));
    }
  } else if (triggerType == STREAM_TRIGGER_PERIOD) {
    JSON_CHECK_ADD_ITEM(obj, "windowStart", cJSON_CreateNumber(streamNotifyWallNsToMs(pParam->triggerTime)));
    JSON_CHECK_ADD_ITEM(obj, "windowEnd", cJSON_CreateNumber(streamNotifyWallNsToMs(pParam->triggerTime)));
  } else if (triggerType == STREAM_TRIGGER_SLIDING) {
    JSON_CHECK_ADD_ITEM(obj, "windowStart", cJSON_CreateNumber(streamNotifyTsToMs(pParam->prevTs, precision)));
    JSON_CHECK_ADD_ITEM(obj, "windowEnd", cJSON_CreateNumber(streamNotifyTsToMs(pParam->currentTs, precision)));
  }

  temp = cJSON_PrintUnformatted(obj);
  QUERY_CHECK_NULL(temp, code, lino, _end, TSDB_CODE_OUT_OF_MEMORY);
  size_t headerBytes = strlen(temp);
  if (headerBytes > maxBytes) {
    code = TSDB_CODE_STREAM_INVALID_NOTIFY;
    goto _end;
  }
  taosStringBuilderAppendStringLen(pBuilder, temp, headerBytes);

  const char* fragments[] = {pParam->extraNotifyContent, pParam->resultNotifyContent};
  size_t remaining = maxBytes - headerBytes;
  for (size_t index = 0; index < sizeof(fragments) / sizeof(fragments[0]); ++index) {
    const char* fragment = fragments[index];
    if (fragment == NULL) continue;
    size_t fragmentBytes = maxBytes == SIZE_MAX ? strlen(fragment) : strnlen(fragment, remaining + 2);
    if (fragmentBytes == 0 || fragmentBytes - 1 > remaining) {
      code = TSDB_CODE_STREAM_INVALID_NOTIFY;
      goto _end;
    }
    pBuilder->pos -= 1;
    taosStringBuilderAppendChar(pBuilder, ',');
    taosStringBuilderAppendStringLen(pBuilder, fragment + 1, fragmentBytes - 1);
    remaining -= fragmentBytes - 1;
  }

_end:
  if (temp != NULL) {
    cJSON_free(temp);
  }
  if (obj != NULL) {
    cJSON_Delete(obj);
  }
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// Build JSON from pending items (uses per-item tableName when present).
static int32_t streamBuildNotifyMsgFromItems(const char* streamName, int32_t triggerType, int64_t groupId,
                                             int8_t precision, SStreamNotifyPendingItem** ppItems, int32_t nItems,
                                             char** ppMsg, size_t* pMsgLen) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SStringBuilder sb = {0};
  const char*    msgTail = "]}]}";
  bool           shouldNotify = false;

  *ppMsg = NULL;
  *pMsgLen = 0;

  for (int32_t i = 0; i < nItems; ++i) {
    if (ppItems[i]->param.notifyType != STRIGGER_EVENT_WINDOW_NONE) {
      shouldNotify = true;
      break;
    }
  }
  if (!shouldNotify) {
    goto _end;
  }

  size_t msgTailLen = strlen(msgTail);
  taosStringBuilderEnsureCapacity(&sb, 4096);

  code = streamAppendNotifyHeader(streamName, &sb);
  QUERY_CHECK_CODE(code, lino, _end);
  sb.pos -= msgTailLen;
  for (int32_t i = 0; i < nItems; ++i) {
    if (ppItems[i]->param.notifyType == STRIGGER_EVENT_WINDOW_NONE) {
      continue;
    }
    code = streamAppendNotifyContent(triggerType, groupId, &ppItems[i]->param, &sb, ppItems[i]->tableName,
                                     ppItems[i]->triggerTableName, precision, SIZE_MAX);
    QUERY_CHECK_CODE(code, lino, _end);
    taosStringBuilderAppendChar(&sb, ',');
  }
  sb.pos -= 1;
  taosStringBuilderAppendStringLen(&sb, msgTail, msgTailLen);

  taosStringBuilderGetResult(&sb, NULL);
  *ppMsg = sb.buf;
  *pMsgLen = sb.pos;
  sb.buf = NULL;

_end:
  taosStringBuilderDestroy(&sb);
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// Build JSON from an array of param pointers (zero-copy; params must outlive the call).
static int32_t streamBuildNotifyMsgFromPtrs(const char* streamName, const char* tableName, const char* triggerTableName,
                                            int32_t triggerType, int64_t groupId, int8_t precision,
                                            const SSTriggerCalcParam* const* ppParams, int32_t nParam, char** ppMsg,
                                            size_t* pMsgLen) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SStringBuilder sb = {0};
  const char*    msgTail = "]}]}";
  bool           shouldNotify = false;

  *ppMsg = NULL;
  *pMsgLen = 0;

  for (int32_t i = 0; i < nParam; ++i) {
    if (ppParams[i]->notifyType != STRIGGER_EVENT_WINDOW_NONE) {
      shouldNotify = true;
      break;
    }
  }
  if (!shouldNotify) {
    goto _end;
  }

  size_t msgTailLen = strlen(msgTail);
  taosStringBuilderEnsureCapacity(&sb, 4096);

  code = streamAppendNotifyHeader(streamName, &sb);
  QUERY_CHECK_CODE(code, lino, _end);
  sb.pos -= msgTailLen;
  for (int32_t i = 0; i < nParam; ++i) {
    if (ppParams[i]->notifyType == STRIGGER_EVENT_WINDOW_NONE) {
      continue;
    }
    code = streamAppendNotifyContent(triggerType, groupId, ppParams[i], &sb, tableName, triggerTableName, precision,
                                     SIZE_MAX);
    QUERY_CHECK_CODE(code, lino, _end);
    taosStringBuilderAppendChar(&sb, ',');
  }
  sb.pos -= 1;
  taosStringBuilderAppendStringLen(&sb, msgTail, msgTailLen);

  taosStringBuilderGetResult(&sb, NULL);
  *ppMsg = sb.buf;
  *pMsgLen = sb.pos;
  sb.buf = NULL;

_end:
  taosStringBuilderDestroy(&sb);
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

// Build the JSON notification message from trigger params.
// On success, *ppMsg is a heap-owned NUL-terminated string (caller must free).
// If no params need notification, *ppMsg is NULL and *pMsgLen is 0.
static int32_t streamBuildNotifyMsgInternal(const char* streamName, const char* tableName, const char* triggerTableName,
                                            int32_t triggerType, int64_t groupId, int8_t precision,
                                            const SSTriggerCalcParam* pParams, int32_t nParam, char** ppMsg,
                                            size_t* pMsgLen) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SStringBuilder sb = {0};
  const char*    msgTail = "]}]}";
  bool           shouldNotify = false;

  *ppMsg = NULL;
  *pMsgLen = 0;

  for (int32_t i = 0; i < nParam; ++i) {
    if (pParams[i].notifyType != STRIGGER_EVENT_WINDOW_NONE) {
      shouldNotify = true;
      break;
    }
  }
  if (!shouldNotify) {
    goto _end;
  }

  size_t msgTailLen = strlen(msgTail);
  taosStringBuilderEnsureCapacity(&sb, 1024);

  code = streamAppendNotifyHeader(streamName, &sb);
  QUERY_CHECK_CODE(code, lino, _end);
  sb.pos -= msgTailLen;
  for (int32_t i = 0; i < nParam; ++i) {
    if (pParams[i].notifyType == STRIGGER_EVENT_WINDOW_NONE) {
      continue;
    }
    code = streamAppendNotifyContent(triggerType, groupId, &pParams[i], &sb, tableName, triggerTableName, precision,
                                     SIZE_MAX);
    QUERY_CHECK_CODE(code, lino, _end);
    taosStringBuilderAppendChar(&sb, ',');
  }
  sb.pos -= 1;
  taosStringBuilderAppendStringLen(&sb, msgTail, msgTailLen);

  // Ensure NUL terminator and transfer ownership of buffer.
  taosStringBuilderGetResult(&sb, NULL);
  *ppMsg = sb.buf;
  *pMsgLen = sb.pos;
  sb.buf = NULL;  // prevent Destroy from freeing the transferred buffer

_end:
  taosStringBuilderDestroy(&sb);
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t streamNotifyEnqueueParams(int64_t streamId, const char* streamName, const char* tableName,
                                         const char* triggerTableName, int8_t precision, int32_t triggerType,
                                         int64_t groupId, int32_t addOptions, const SArray* pNotifyAddrUrls,
                                         const SSTriggerCalcParam* pParams, int32_t nParam, bool* pAccepted,
                                         bool* pAcceptedEvents);

// Send a pre-built JSON message to all URLs synchronously.
// When NOTIFY_ON_FAILURE_PAUSE is set in addOptions, retries on failure.
// Otherwise, failures are logged and ignored.
static int32_t streamSendNotifyMsgToUrls(const char* msg, size_t msgLen, const SArray* pNotifyAddrUrls,
                                         int32_t addOptions, int64_t streamId, bool* pAttempted, bool* pDelivered) {
  int32_t code = TSDB_CODE_SUCCESS;
  SCURL   conn = {0};
  bool    attempted = false;
  bool    allTargetsDelivered = true;

  if (pAttempted != NULL) *pAttempted = false;
  if (pDelivered != NULL) *pDelivered = false;

  for (int32_t i = 0; i < TARRAY_SIZE(pNotifyAddrUrls); ++i) {
    char** pUrl = TARRAY_GET_ELEM(pNotifyAddrUrls, i);
    if (*pUrl == NULL) {
      continue;
    }
    attempted = true;

    conn.url = taosStrdup(*pUrl);
    if (!conn.url) {
      stError("streamId:%" PRIx64 " failed to dup notify URL", streamId);
      code = terrno;
      goto _end;
    }
    code = tcurlConnect(&conn.pConn, *pUrl);
    if (code != TSDB_CODE_SUCCESS) {
      stError("streamId:%" PRIx64 " failed to connect notify URL %s", streamId, *pUrl);
      tcurlClose(&conn);
      if (addOptions & NOTIFY_ON_FAILURE_PAUSE) {
        taosMsleep(STREAM_EVENT_NOTIFY_RETRY_MS);
        --i;
        continue;
      } else {
        allTargetsDelivered = false;
        code = TSDB_CODE_SUCCESS;
        continue;
      }
    }

    size_t  totalLen = msgLen;
    size_t  sentLen = 0;
    size_t  frameSize = (size_t)tsStreamNotifyFrameSize * 1024;
    int64_t sendStartMonoMs = taosGetMonoTimestampMs();
    int32_t res = TSDB_CODE_SUCCESS;
    while (sentLen < totalLen) {
      size_t frameLen = totalLen - sentLen;
      if (frameLen > frameSize) {
        frameLen = frameSize;
      }

      size_t       frameSentLen = 0;
      unsigned int flags = CURLWS_TEXT | CURLWS_OFFSET;
      if (sentLen + frameLen < totalLen) {
        flags |= CURLWS_CONT;
      }

      while (frameSentLen < frameLen) {
        size_t nbytes = 0;
        res = tcurlSend(&conn, msg + sentLen + frameSentLen, frameLen - frameSentLen, &nbytes,
                        frameSentLen == 0 ? (curl_off_t)frameLen : 0, flags, sendStartMonoMs);
        if (res != TSDB_CODE_SUCCESS) {
          break;
        }
        if (nbytes == 0) {
          res = TSDB_CODE_FAILED;
          break;
        }
        frameSentLen += nbytes;
      }
      if (res != TSDB_CODE_SUCCESS) {
        break;
      }
      sentLen += frameSentLen;
    }
    tcurlClose(&conn);
    if (res != TSDB_CODE_SUCCESS) {
      stError("streamId:%" PRIx64 " failed to send notify msg to %s, code:%d", streamId, *pUrl, res);
      if (addOptions & NOTIFY_ON_FAILURE_PAUSE) {
        taosMsleep(STREAM_EVENT_NOTIFY_RETRY_MS);
        --i;
      } else {
        allTargetsDelivered = false;
      }
    } else {
      stDebug("streamId:%" PRIx64 " notify sent to %s successfully", streamId, *pUrl);
    }
  }

_end:
  if (pAttempted != NULL) *pAttempted = attempted;
  if (pDelivered != NULL) *pDelivered = attempted && allTargetsDelivered && code == TSDB_CODE_SUCCESS;
  tcurlClose(&conn);
  return code;
}

// DROP mode reports queue acceptance without waiting for network delivery.
int32_t streamBuildNotifyEventJson(int32_t triggerType, int64_t groupId, const SSTriggerCalcParam* pParam,
                                         const char* tableName, const char* triggerTableName, int8_t precision,
                                         int32_t maxBytes, char** ppEventJson, int32_t* pEventBytes) {
  if (pParam == NULL || ppEventJson == NULL || pEventBytes == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  *ppEventJson = NULL;
  *pEventBytes = 0;
  if (maxBytes <= 0) return TSDB_CODE_STREAM_INVALID_NOTIFY;
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  size_t         len = 0;
  char*          pJson = NULL;
  SStringBuilder sb = {0};
  if (taosStringBuilderSetJmp(&sb) != 0) {
    code = TSDB_CODE_OUT_OF_MEMORY;
    lino = __LINE__;
    goto _end;
  }

  taosStringBuilderEnsureCapacity(&sb, 512);
  code = streamAppendNotifyContent(triggerType, groupId, pParam, &sb, tableName, triggerTableName, precision,
                                   (size_t)maxBytes);
  QUERY_CHECK_CODE(code, lino, _end);

  pJson = taosStringBuilderGetResult(&sb, &len);
  if (pJson == NULL || len == 0 || len > INT32_MAX) {
    code = TSDB_CODE_INTERNAL_ERROR;
    goto _end;
  }
  *ppEventJson = pJson;
  *pEventBytes = (int32_t)len;
  sb.buf = NULL;
  sb.pos = 0;
  sb.size = 0;

_end:
  taosStringBuilderDestroy(&sb);
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t streamCollectNotifyParams(SStreamNotifyPersistRound* pRound, const char* tableName,
                                         const char* triggerTableName, int32_t triggerType, int64_t groupId,
                                         int8_t precision, const SSTriggerCalcParam* pParams, int32_t nParam) {
  int32_t firstError = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < nParam; ++i) {
    // The same filter the push payload applies: a param that is not a notification is not an event.
    if (pParams[i].notifyType == STRIGGER_EVENT_WINDOW_NONE) {
      continue;
    }
    uint64_t rows = pParams[i].notifyResultRows;
    char*   pJson = NULL;
    int32_t bytes = 0;
    int32_t eventCode = streamBuildNotifyEventJson(triggerType, groupId, &pParams[i], tableName, triggerTableName,
                                                   precision, streamNotifyPersistEventMaxBytes(pRound), &pJson, &bytes);
    if (eventCode != TSDB_CODE_SUCCESS) {
      // Serialization failure costs this one event, not the execution and not the rest of the round.
      stWarn("skipped notify param %d for persistence since %s", i, tstrerror(eventCode));
      streamNotifyPersistRejectEvent(pRound, eventCode, eventCode == TSDB_CODE_STREAM_INVALID_NOTIFY);
      if (firstError == TSDB_CODE_SUCCESS) firstError = eventCode;
      continue;
    }
    eventCode = streamNotifyPersistAppendResult(pRound, pJson, bytes, rows);
    taosMemoryFree(pJson);
    if (eventCode != TSDB_CODE_SUCCESS && firstError == TSDB_CODE_SUCCESS) {
      firstError = eventCode;
    }
  }

  return firstError;
}

int32_t streamNotifyPersistCollectRound(SStreamTask* pTask, const char* tableName, const char* triggerTableName,
                                        int32_t triggerType, int64_t groupId, int8_t precision,
                                        const SSTriggerCalcParam* pParams, int32_t nParam,
                                        SStreamNotifyPersistStats* pStats) {
  if (pStats != NULL) memset(pStats, 0, sizeof(*pStats));
  if (pTask == NULL || pTask->persistNotify == NULL || pParams == NULL || nParam <= 0) return TSDB_CODE_SUCCESS;

  SStreamNotifyPersistRound* pRound = NULL;
  int32_t code = streamNotifyPersistBeginRound(pTask->persistNotify, &pRound);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  int32_t collectCode = streamCollectNotifyParams(pRound, tableName, triggerTableName, triggerType, groupId, precision,
                                                  pParams, nParam);
  code = streamNotifyPersistEndRound(&pRound, pStats);
  return code != TSDB_CODE_SUCCESS ? code : collectCode;
}

static int32_t streamPushNotifyContent(SStreamTask* pTask, const char* streamName, const char* tableName,
                                          const char* triggerTableName, int32_t triggerType, int64_t groupId,
                                          int8_t precision, const SArray* pNotifyAddrUrls, int32_t addOptions,
                                          const SSTriggerCalcParam* pParams, int32_t nParam, bool* pAttempted,
                                          bool* pAccepted, bool* pAcceptedEvents) {
  int64_t t0 = taosGetTimestampNs();
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  char*   msg = NULL;
  size_t  msgLen = 0;
  bool    attempted = false;
  bool    accepted = false;

  if (nParam <= 0 || taosArrayGetSize(pNotifyAddrUrls) <= 0) {
    goto _end;
  }

  if (addOptions & NOTIFY_ON_FAILURE_PAUSE) {
    streamName = streamNotifyNameWithoutAccount(streamName);
    code = streamBuildNotifyMsgInternal(streamName, tableName, triggerTableName, triggerType, groupId, precision,
                                        pParams, nParam, &msg, &msgLen);
    QUERY_CHECK_CODE(code, lino, _end);
    if (msg != NULL) {
      code =
          streamSendNotifyMsgToUrls(msg, msgLen, pNotifyAddrUrls, addOptions, pTask->streamId, &attempted, &accepted);
      if (accepted && pAcceptedEvents != NULL) {
        for (int32_t i = 0; i < nParam; ++i) {
          pAcceptedEvents[i] = pParams[i].notifyType != STRIGGER_EVENT_WINDOW_NONE;
        }
      }
      QUERY_CHECK_CODE(code, lino, _end);
    }
  } else {
    code = streamNotifyEnqueueParams(pTask->streamId, streamName, tableName, triggerTableName, precision, triggerType,
                                     groupId, addOptions, pNotifyAddrUrls, pParams, nParam, &accepted, pAcceptedEvents);
    QUERY_CHECK_CODE(code, lino, _end);
    attempted = accepted;
  }

_end:
  if (pAttempted != NULL) *pAttempted = attempted;
  if (pAccepted != NULL) *pAccepted = accepted;
  taosMemoryFree(msg);
  if (code != TSDB_CODE_SUCCESS) {
    stError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  } else if (nParam > 0 && taosArrayGetSize(pNotifyAddrUrls) > 0) {
    stTrace("[notify_trace] streamId:%" PRIx64 " gid:%" PRId64 " total_us:%" PRId64 " nParam:%d async:%d",
            pTask->streamId, groupId, (taosGetTimestampNs() - t0) / 1000, nParam,
            !(addOptions & NOTIFY_ON_FAILURE_PAUSE));
  }
  return code;
}

int32_t streamSendNotifyContentWithResult(SStreamTask* pTask, const char* streamName, const char* tableName,
                                          const char* triggerTableName, int32_t triggerType, int64_t groupId,
                                          int8_t precision, const SArray* pNotifyAddrUrls, int32_t addOptions,
                                          const SSTriggerCalcParam* pParams, int32_t nParam, bool* pAttempted,
                                          bool* pAccepted) {
  SStreamNotifyPersistStats stats = {0};
  int32_t code = streamNotifyPersistCollectRound(pTask, tableName, triggerTableName, triggerType, groupId,
                                                  precision, pParams, nParam, &stats);
  streamLogNotifyPersistStats(pTask->streamId, pTask->taskId, code, &stats);
  return streamPushNotifyContent(pTask, streamName, tableName, triggerTableName, triggerType, groupId, precision,
                                  pNotifyAddrUrls, addOptions, pParams, nParam, pAttempted, pAccepted, NULL);
}

int32_t streamSendNotifyContentInRound(SStreamTask* pTask, SStreamNotifyPersistRound** ppRound,
                                       const char* streamName, const char* tableName, const char* triggerTableName,
                                       int32_t triggerType, int64_t groupId, int8_t precision,
                                       const SArray* pNotifyAddrUrls, int32_t addOptions,
                                       const SSTriggerCalcParam* pParams, int32_t nParam, bool* pAttempted,
                                       bool* pAccepted) {
  if (*ppRound == NULL && pTask->persistNotify != NULL && nParam > 0) {
    int32_t code = streamNotifyPersistBeginRound(pTask->persistNotify, ppRound);
    if (code != TSDB_CODE_SUCCESS) {
      ST_TASK_WLOG("failed to begin notification round, error:%s", tstrerror(code));
    }
  }

  bool trackPush = nParam > 0 && pTask->type == STREAM_RUNNER_TASK && pTask->persistNotify != NULL &&
                   ((SStreamRunnerTask*)pTask)->notification.calcNotifyOnly &&
                   streamHasNotifyDestination(pNotifyAddrUrls);
  if (!trackPush) {
    if (*ppRound != NULL) {
      (void)streamCollectNotifyParams(*ppRound, tableName, triggerTableName, triggerType, groupId, precision,
                                      pParams, nParam);
    }
    return streamPushNotifyContent(pTask, streamName, tableName, triggerTableName, triggerType, groupId, precision,
                                    pNotifyAddrUrls, addOptions, pParams, nParam, pAttempted, pAccepted, NULL);
  }

  // Each slice owns its persistence payloads before queue admission. Only after admission
  // can we assign the logical rows to one sink, including when appending triggers a flush.
  enum { MAX_EVENTS_PER_SLICE = STREAM_NOTIFY_PERSIST_BUDGET_BYTES / STREAM_NOTIFY_PERSIST_ROW_MAX_BYTES };
  int32_t pushCode = TSDB_CODE_SUCCESS;
  bool attempted = false;
  bool accepted = false;
  for (int32_t start = 0; start < nParam;) {
    int32_t count = TMIN(nParam - start, MAX_EVENTS_PER_SLICE);
    char* pJson[MAX_EVENTS_PER_SLICE] = {0};
    int32_t bytes[MAX_EVENTS_PER_SLICE] = {0};
    bool acceptedEvents[MAX_EVENTS_PER_SLICE] = {0};
    if (*ppRound != NULL) {
      for (int32_t i = 0; i < count; ++i) {
        const SSTriggerCalcParam* pParam = &pParams[start + i];
        if (pParam->notifyType == STRIGGER_EVENT_WINDOW_NONE) continue;
        int32_t code = streamBuildNotifyEventJson(triggerType, groupId, pParam, tableName, triggerTableName, precision,
                                                  streamNotifyPersistEventMaxBytes(*ppRound), &pJson[i], &bytes[i]);
        if (code != TSDB_CODE_SUCCESS) {
          streamNotifyPersistRejectEvent(*ppRound, code, code == TSDB_CODE_STREAM_INVALID_NOTIFY);
          stWarn("streamId:%" PRIx64 " could not collect notification event:%d, code:%s",
                 pTask->streamId, start + i, tstrerror(code));
        }
      }
    }

    if (pushCode == TSDB_CODE_SUCCESS) {
      bool sliceAttempted = false;
      bool sliceAccepted = false;
      pushCode = streamPushNotifyContent(pTask, streamName, tableName, triggerTableName, triggerType, groupId,
                                         precision, pNotifyAddrUrls, addOptions, pParams + start, count,
                                         &sliceAttempted, &sliceAccepted, acceptedEvents);
      attempted |= sliceAttempted;
      accepted |= sliceAccepted;
    }

    uint64_t pushedRows = 0;
    for (int32_t i = 0; i < count; ++i) {
      uint64_t rows = pParams[start + i].notifyResultRows;
      if (acceptedEvents[i]) {
        pushedRows = UINT64_MAX - pushedRows < rows ? UINT64_MAX : pushedRows + rows;
        rows = 0;
      }
      if (pJson[i] != NULL) {
        (void)streamNotifyPersistAppendResult(*ppRound, pJson[i], bytes[i], rows);
        taosMemoryFree(pJson[i]);
      }
    }
    streamRecordNotifyRunnerOutput(pTask, pushedRows);
    start += count;
  }
  if (pAttempted != NULL) *pAttempted = attempted;
  if (pAccepted != NULL) *pAccepted = accepted && pushCode == TSDB_CODE_SUCCESS;
  return pushCode;
}

uint64_t streamFinishNotifyRound(const SStreamTask* pTask, SStreamNotifyPersistRound** ppRound) {
  if (*ppRound == NULL) return 0;
  SStreamNotifyPersistStats stats = {0};
  int32_t code = streamNotifyPersistEndRound(ppRound, &stats);
  streamLogNotifyPersistStats(pTask->streamId, pTask->taskId, code, &stats);
  stTrace("streamId:%" PRIx64 " taskId:%" PRIx64 " closed notification round with %d events and %d submitted rows",
          pTask->streamId, pTask->taskId, stats.numOfEvents, stats.numOfSubmitted);
  return stats.confirmedLogicalRows;
}

// ---------------------------------------------------------------------------
// Async notification path - per-stream param queue + worker pool
//
// Lock order (never hold queueLock while waiting on mapLock; poolLock is innermost):
//   mapLock   -> queueLock -> poolLock  (reclaim / mapped queue operations)
//   mapLock   -> poolLock               (queue teardown after queueLock is released)
//   queueLock -> poolLock               (enqueue / drain / pop)
// Never acquire mapLock or queueLock while holding poolLock.
//
// Architecture:
//   paramPool         - SObjPool<SStreamNotifyPendingItem> pre-allocated at pool init
//   queueMap          - streamId => active SStreamNotifyQueue (producer lookup)
//   globalQueueList   - FIFO tdlist of queues waiting for workers (protected by mapLock)
//
// Producer: enqueue params under queueLock; EnsureScheduled bumps refCount, releases
//           queueLock, takes mapLock, re-takes queueLock, appends to globalQueueList.
// Consumer: worker pops globalQueueList under mapLock, drains paramList under queueLock;
//           unlocks queueLock only during network send (JSON already built).
// ---------------------------------------------------------------------------

#define STREAM_NOTIFY_QUEUE_DLIST_FIELD queueNode
#define STREAM_NOTIFY_DROP_MAX_RETRIES      16
#define STREAM_NOTIFY_DROP_WORKER_BUDGET_MS 10000
#define STREAM_NOTIFY_WORKER_WAIT_MS        1000

static void    streamNotifyQueueDestroy(SStreamNotifyQueue* pQueue);
static bool    streamNotifyQueueDestroyIfReady(SStreamNotifyQueue* pQueue);
static void    streamNotifyQueueHashFree(void* pHashData);
static int32_t streamNotifyQueueGetOrCreate(int64_t streamId, const char* streamName, const char* tableName,
                                            int8_t precision, int32_t triggerType, int32_t addOptions,
                                            const SArray* pNotifyAddrUrls, SStreamNotifyQueue** ppQueue,
                                            bool* pNewQueue);
static void    streamNotifyQueueRelease(SStreamNotifyQueue* pQueue);
static void    streamNotifyWakeWorkers(SStreamNotifyWorkerPool* pPool);
static int32_t streamNotifyQueueEnsureScheduled(SStreamNotifyWorkerPool* pPool, SStreamNotifyQueue* pQueue);
static void    streamNotifyQueueAdjustPendingBytes(SStreamNotifyQueue* pQueue, size_t itemBytes);

static void streamNotifyPendingItemDestroy(void* pObj) {
  if (pObj == NULL) {
    return;
  }
  SStreamNotifyPendingItem* pItem = (SStreamNotifyPendingItem*)pObj;
  taosMemoryFreeClear(pItem->tableName);
  taosMemoryFreeClear(pItem->triggerTableName);
  tDestroySSTriggerCalcParam(&pItem->param);
}

static int32_t streamNotifyCopyCalcParam(const SSTriggerCalcParam* src, SSTriggerCalcParam* dst) {
  memcpy(dst, src, sizeof(SSTriggerCalcParam));
  dst->eventConditionPath = NULL;
  dst->extraNotifyContent = NULL;
  dst->resultNotifyContent = NULL;
  dst->pExternalWindowData = NULL;

  if (src->eventConditionPath != NULL) {
    dst->eventConditionPath = taosStrdup(src->eventConditionPath);
    if (dst->eventConditionPath == NULL) {
      return terrno;
    }
  }
  if (src->extraNotifyContent != NULL) {
    dst->extraNotifyContent = taosStrdup(src->extraNotifyContent);
    if (dst->extraNotifyContent == NULL) {
      taosMemoryFreeClear(dst->eventConditionPath);
      return terrno;
    }
  }
  if (src->resultNotifyContent != NULL) {
    dst->resultNotifyContent = taosStrdup(src->resultNotifyContent);
    if (dst->resultNotifyContent == NULL) {
      taosMemoryFreeClear(dst->eventConditionPath);
      taosMemoryFreeClear(dst->extraNotifyContent);
      return terrno;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static size_t streamNotifyEstimateParamBytes(const SStreamNotifyPendingItem* pItem) {
  const SSTriggerCalcParam* pParam = &pItem->param;
  // Estimate serialized JSON size (not in-memory struct footprint) for batching.
  size_t bytes = 384;  // Includes the field name and empty string when triggerTableName is NULL.
  if (pItem->triggerTableName != NULL) {
    bytes += 6 * strlen(pItem->triggerTableName);  // JSON escaping can use six bytes per input byte.
  }
  if (pParam->extraNotifyContent != NULL) {
    bytes += strlen(pParam->extraNotifyContent);
  }
  if (pParam->resultNotifyContent != NULL) {
    bytes += strlen(pParam->resultNotifyContent);
  }
  return bytes;
}

static size_t streamNotifyBatchMaxBytes(void) { return (size_t)tsStreamNotifyFrameSize * 1024; }

static int64_t streamNotifyParamPoolMaxBytes(void) { return (int64_t)tsStreamNotifyParamPoolSize * 1024; }

#define STREAM_NOTIFY_PARAM_POOL_INIT_CAP 256
#define STREAM_NOTIFY_PARAM_POOL_GROW_STEP 256

static int64_t streamNotifyParamPoolMaxCap(const SObjPool* pPool) {
  if (pPool == NULL || pPool->nodeSize <= 0) {
    return 4;
  }
  int64_t cap = streamNotifyParamPoolMaxBytes() / (int64_t)pPool->nodeSize;
  return cap < 4 ? 4 : cap;
}

static int32_t streamNotifyListAppendGrow(SObjList* pList, const void* pData) {
  if (pList == NULL || pData == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SStreamNotifyWorkerPool* pWorkerPool = &gStreamMgmt.notifyWorkerPool;
  SObjPool*                pPool = pList->pPool;

  taosThreadMutexLock(&pWorkerPool->poolLock);
  if (pPool->freeHeadIdx == TOBJPOOL_INVALID_IDX) {
    int64_t maxCap = streamNotifyParamPoolMaxCap(pPool);
    if (pPool->capacity >= maxCap) {
      taosThreadMutexUnlock(&pWorkerPool->poolLock);
      return TSDB_CODE_OUT_OF_MEMORY;
    }
    // Link a bounded batch so one enqueue cannot initialize a large slot range
    // while holding the global pool lock. The backing storage stays reserved.
    int64_t newCap = pPool->capacity + STREAM_NOTIFY_PARAM_POOL_GROW_STEP;
    if (newCap > maxCap) {
      newCap = maxCap;
    }
    if (newCap <= pPool->capacity) {
      newCap = pPool->capacity + 1;
    }
    int32_t code = taosObjPoolEnsureCap(pPool, newCap);
    if (code != TSDB_CODE_SUCCESS) {
      taosThreadMutexUnlock(&pWorkerPool->poolLock);
      return code;
    }
  }
  int32_t code = taosObjListAppend(pList, pData);
  taosThreadMutexUnlock(&pWorkerPool->poolLock);
  return code;
}

static void streamNotifyPoolPopHeadEx(SStreamNotifyWorkerPool* pWorkerPool, SObjList* pList, FDelete fp) {
  taosThreadMutexLock(&pWorkerPool->poolLock);
  taosObjListPopHeadEx(pList, fp);
  taosThreadMutexUnlock(&pWorkerPool->poolLock);
}

static void streamNotifyPoolPopTailEx(SStreamNotifyWorkerPool* pWorkerPool, SObjList* pList, FDelete fp) {
  taosThreadMutexLock(&pWorkerPool->poolLock);
  taosObjListPopTailEx(pList, fp);
  taosThreadMutexUnlock(&pWorkerPool->poolLock);
}

static void streamNotifyWakeWorkers(SStreamNotifyWorkerPool* pPool) {
  for (int32_t i = 0; i < pPool->numWorkers; i++) {
    taosThreadMutexLock(&pPool->workers[i].lock);
    pPool->workers[i].pendingWork = true;
    taosThreadCondBroadcast(&pPool->workers[i].cond);
    taosThreadMutexUnlock(&pPool->workers[i].lock);
  }
}

static void streamWorkerSleepMsInterruptible(const SStreamNotifyWorkerPool* pPool, int32_t totalMs) {
  int32_t sleptMs = 0;
  while (sleptMs < totalMs && !pPool->shuttingDown) {
    int32_t stepMs = (int32_t)TMIN(50, totalMs - sleptMs);
    taosMsleep(stepMs);
    sleptMs += stepMs;
  }
}

static void streamNotifyWorkerPoolMarkQueueDestroy(SStreamNotifyWorkerPool* pPool, SStreamNotifyQueue* pQueue) {
  if (pQueue == NULL) {
    return;
  }

  (void)taosThreadMutexLock(&pQueue->lock);
  if (pQueue->inGlobalList) {
    TD_DLIST_POP_WITH_FIELD(&pPool->globalQueueList, pQueue, STREAM_NOTIFY_QUEUE_DLIST_FIELD);
    pQueue->inGlobalList = false;
  }
  pQueue->pendingDestroy = true;
  taosThreadMutexUnlock(&pQueue->lock);
}

static void streamNotifyWorkerPoolPrepareShutdown(SStreamNotifyWorkerPool* pPool) {
  pPool->shuttingDown = true;

  taosThreadMutexLock(&pPool->mapLock);

  // Unregister every queue from queueMap (same as stream drop) so workers may
  // destroy via pendingDestroy+refCount; PurgeQueues must not chase map pointers.
  while (taosHashGetSize(pPool->queueMap) > 0) {
    void* pIter = taosHashIterate(pPool->queueMap, NULL);
    if (pIter == NULL) {
      break;
    }

    SStreamNotifyQueue* pQueue = *(SStreamNotifyQueue**)pIter;
    int64_t             streamId = 0;
    bool                hasStreamId = false;
    void*               pKey = taosHashGetKey(pIter, NULL);
    if (pKey != NULL) {
      streamId = *(int64_t*)pKey;
      hasStreamId = true;
    }
    taosHashCancelIterate(pPool->queueMap, pIter);

    streamNotifyWorkerPoolMarkQueueDestroy(pPool, pQueue);

    if (hasStreamId) {
      stDebug("[notify] streamId:%" PRIx64 " remove notify queue from map during shutdown", streamId);
      if (taosHashRemove(pPool->queueMap, &streamId, sizeof(streamId)) != TSDB_CODE_SUCCESS) {
        stError("[notify] streamId:%" PRIx64 " not found in queue map during shutdown", streamId);
      }
    }

    (void)taosThreadMutexLock(&pQueue->lock);
    if (pQueue->refCount == 0) {
      (void)streamNotifyQueueDestroyIfReady(pQueue);
    } else {
      taosThreadMutexUnlock(&pQueue->lock);
    }
  }

  while (TD_DLIST_NELES(&pPool->globalQueueList) > 0) {
    SStreamNotifyQueue* pQueue = TD_DLIST_HEAD(&pPool->globalQueueList);
    TD_DLIST_POP_WITH_FIELD(&pPool->globalQueueList, pQueue, STREAM_NOTIFY_QUEUE_DLIST_FIELD);
    (void)taosThreadMutexLock(&pQueue->lock);
    pQueue->inGlobalList = false;
    pQueue->pendingDestroy = true;
    taosThreadMutexUnlock(&pQueue->lock);
  }
  taosThreadMutexUnlock(&pPool->mapLock);

  streamNotifyWakeWorkers(pPool);
}

static void streamNotifyWorkerPoolPurgeQueues(SStreamNotifyWorkerPool* pPool) {
  if (pPool->queueMap == NULL) {
    return;
  }

  // PrepareShutdown should have drained queueMap; this is a safety net only.
  while (taosHashGetSize(pPool->queueMap) > 0) {
    void* pIter = taosHashIterate(pPool->queueMap, NULL);
    if (pIter == NULL) {
      break;
    }

    SStreamNotifyQueue* pQueue = *(SStreamNotifyQueue**)pIter;
    int64_t             streamId = 0;
    bool                hasStreamId = false;
    void*               pKey = taosHashGetKey(pIter, NULL);
    if (pKey != NULL) {
      streamId = *(int64_t*)pKey;
      hasStreamId = true;
    }
    taosHashCancelIterate(pPool->queueMap, pIter);

    if (hasStreamId) {
      stDebug("[notify] streamId:%" PRIx64 " purge notify queue from map", streamId);
      if (taosHashRemove(pPool->queueMap, &streamId, sizeof(streamId)) != TSDB_CODE_SUCCESS) {
        stError("[notify] streamId:%" PRIx64 " not found in queue map", streamId);
      }
    }

    if (pQueue != NULL) {
      (void)taosThreadMutexLock(&pQueue->lock);
      taosObjListClearEx(&pQueue->paramList, streamNotifyPendingItemDestroy);
      pQueue->pendingBytes = 0;
      pQueue->refCount = 0;
      pQueue->consuming = false;
      pQueue->inGlobalList = false;
      taosThreadMutexUnlock(&pQueue->lock);
      streamNotifyQueueDestroy(pQueue);
    }
  }

  TD_DLIST_INIT(&pPool->globalQueueList);
}

static void streamNotifyLogEvictedParam(int64_t ownerStreamId, int64_t victimStreamId,
                                        const SStreamNotifyPendingItem* pItem, const char* reason) {
  if (pItem == NULL) {
    return;
  }
  stWarn("[notify] streamId:%" PRIx64 " %s, evicted streamId:%" PRIx64 " groupId:%" PRId64
         " notifyType:%d triggerTime:%" PRId64,
         ownerStreamId, reason, victimStreamId, pItem->groupId, pItem->param.notifyType, pItem->param.triggerTime);
}

// Free one obj-pool node by dropping the oldest pending param on another stream queue.
static bool streamNotifyParamPoolTryReclaim(SStreamNotifyWorkerPool* pWorkerPool, SStreamNotifyQueue* pSkipQueue) {
  if (pWorkerPool == NULL || pWorkerPool->queueMap == NULL) {
    return false;
  }

  if (taosThreadMutexTryLock(&pWorkerPool->mapLock) != 0) {
    return false;
  }

  bool  reclaimed = false;
  void* pIter = taosHashIterate(pWorkerPool->queueMap, NULL);
  while (pIter != NULL) {
    SStreamNotifyQueue* pQueue = *(SStreamNotifyQueue**)pIter;
    if (pQueue != NULL && pQueue != pSkipQueue && !pQueue->consuming && taosThreadMutexTryLock(&pQueue->lock) == 0) {
      SStreamNotifyPendingItem* pHead = (SStreamNotifyPendingItem*)taosObjListGetHead(&pQueue->paramList);
      if (pHead != NULL) {
        streamNotifyLogEvictedParam(pSkipQueue != NULL ? pSkipQueue->streamId : 0, pQueue->streamId, pHead,
                                    "param pool full, reclaim node from");
        size_t itemBytes = streamNotifyEstimateParamBytes(pHead);
        streamNotifyPoolPopHeadEx(pWorkerPool, &pQueue->paramList, streamNotifyPendingItemDestroy);
        streamNotifyQueueAdjustPendingBytes(pQueue, itemBytes);
        reclaimed = true;
        taosThreadMutexUnlock(&pQueue->lock);
        taosHashCancelIterate(pWorkerPool->queueMap, pIter);
        break;
      }
      taosThreadMutexUnlock(&pQueue->lock);
    }
    pIter = taosHashIterate(pWorkerPool->queueMap, pIter);
  }
  taosThreadMutexUnlock(&pWorkerPool->mapLock);
  return reclaimed;
}

// Overwrite the oldest pending param in-place (no extra pool node).
static int32_t streamNotifyListReplaceHeadParam(SStreamNotifyWorkerPool* pWorkerPool, SStreamNotifyQueue* pQueue,
                                                SObjList* pList, SStreamNotifyPendingItem* pNewItem) {
  if (pWorkerPool == NULL || pQueue == NULL || pList == NULL || pNewItem == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pQueue->consuming) {
    return TSDB_CODE_FAILED;
  }

  taosThreadMutexLock(&pWorkerPool->poolLock);
  SStreamNotifyPendingItem* pHead = (SStreamNotifyPendingItem*)taosObjListGetHead(pList);
  if (pHead == NULL) {
    taosThreadMutexUnlock(&pWorkerPool->poolLock);
    return TSDB_CODE_FAILED;
  }

  streamNotifyLogEvictedParam(pQueue->streamId, pQueue->streamId, pHead,
                              "param pool full, replace oldest pending notify with");
  size_t oldBytes = streamNotifyEstimateParamBytes(pHead);
  streamNotifyPendingItemDestroy(pHead);
  // Move all owned pointers to the queue; the caller must no longer release them.
  *pHead = *pNewItem;
  memset(pNewItem, 0, sizeof(*pNewItem));
  taosThreadMutexUnlock(&pWorkerPool->poolLock);

  streamNotifyQueueAdjustPendingBytes(pQueue, oldBytes);
  pQueue->pendingBytes += streamNotifyEstimateParamBytes(pHead);
  return TSDB_CODE_SUCCESS;
}

static int32_t streamNotifyListAppendParam(SObjList* pList, const void* pData) {
  return streamNotifyListAppendGrow(pList, pData);
}

static int32_t streamNotifyListPushParam(SStreamNotifyWorkerPool* pPool, SStreamNotifyQueue* pQueue, int64_t groupId,
                                         const char* tableName, const char* triggerTableName,
                                         const SSTriggerCalcParam* src, bool* pEnqueued) {
  *pEnqueued = false;
  SStreamNotifyPendingItem item = {0};
  item.groupId = groupId;
  int32_t code = streamNotifyCopyCalcParam(src, &item.param);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  if (tableName != NULL) {
    item.tableName = taosStrdup(tableName);
    if (item.tableName == NULL) {
      streamNotifyPendingItemDestroy(&item);
      return terrno;
    }
  }

  if (triggerTableName != NULL && triggerTableName[0] != '\0') {
    item.triggerTableName = taosStrdup(triggerTableName);
    if (item.triggerTableName == NULL) {
      streamNotifyPendingItemDestroy(&item);
      return terrno;
    }
  }

  code = streamNotifyListAppendParam(&pQueue->paramList, &item);
  if (code == TSDB_CODE_SUCCESS) {
    pQueue->pendingBytes += streamNotifyEstimateParamBytes(&item);
    *pEnqueued = true;
    return code;
  }

  // Pool exhausted: reclaim -> replace head -> drop new param (WARN only).
  taosThreadMutexUnlock(&pQueue->lock);
  bool reclaimed = streamNotifyParamPoolTryReclaim(pPool, pQueue);
  (void)taosThreadMutexLock(&pQueue->lock);
  if (pQueue->pendingDestroy) {
    streamNotifyPendingItemDestroy(&item);
    return TSDB_CODE_SUCCESS;
  }
  if (reclaimed) {
    code = streamNotifyListAppendParam(&pQueue->paramList, &item);
    if (code == TSDB_CODE_SUCCESS) {
      pQueue->pendingBytes += streamNotifyEstimateParamBytes(&item);
      *pEnqueued = true;
      return code;
    }
  }

  if (streamNotifyListReplaceHeadParam(pPool, pQueue, &pQueue->paramList, &item) == TSDB_CODE_SUCCESS) {
    streamNotifyPendingItemDestroy(&item);
    *pEnqueued = true;
    return TSDB_CODE_SUCCESS;
  }

  streamNotifyPendingItemDestroy(&item);
  stWarn("[notify] streamId:%" PRIx64 " param pool full, drop new notify groupId:%" PRId64 " notifyType:%d",
         pQueue->streamId, groupId, src->notifyType);
  return TSDB_CODE_SUCCESS;
}

// Caller must have exclusive ownership of pQueue after pendingDestroy is set and
// refCount reaches zero.
static void streamNotifyQueueDestroyParams(SStreamNotifyQueue* pQueue) {
  SObjList* pList = &pQueue->paramList;
  SObjPool* pPool = pList->pPool;
  if (pPool == NULL || pList->headIdx == TOBJPOOL_INVALID_IDX) {
    return;
  }

  // Tear down item payloads before taking the global pool lock so a large
  // backlog does not stall unrelated streams. The notify pool reserves its full
  // backing allocation, so node addresses stay stable while the lock is absent.
  int64_t idx = pList->headIdx;
  while (idx != TOBJPOOL_INVALID_IDX) {
    SObjPoolNode* pNode = TOBJPOOL_GET_NODE(pPool, idx);
    int64_t       nextIdx = pNode->nextIdx;
    streamNotifyPendingItemDestroy(TOBJPOOL_NODE_GET_OBJ(pNode));
    idx = nextIdx;
  }

  SStreamNotifyWorkerPool* pWorkerPool = &gStreamMgmt.notifyWorkerPool;
  int32_t                  code = taosThreadMutexLock(&pWorkerPool->poolLock);
  if (code != TSDB_CODE_SUCCESS) {
    stError("streamId:%" PRIx64
            " failed to lock notify param pool during queue teardown, code:%d (%s)",
            pQueue->streamId, code, tstrerror(code));
    return;
  }
  taosObjListClear(pList);
  code = taosThreadMutexUnlock(&pWorkerPool->poolLock);
  if (code != TSDB_CODE_SUCCESS) {
    stError("streamId:%" PRIx64
            " failed to unlock notify param pool after queue teardown, code:%d (%s)",
            pQueue->streamId, code, tstrerror(code));
  }
}

static void streamNotifyQueueDestroy(SStreamNotifyQueue* pQ) {
  if (pQ == NULL) {
    return;
  }

  streamNotifyQueueDestroyParams(pQ);

  if (pQ->pUrls != NULL) {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pQ->pUrls); i++) {
      char* url = *(char**)taosArrayGet(pQ->pUrls, i);
      taosMemoryFree(url);
    }
    taosArrayDestroy(pQ->pUrls);
  }
  taosMemoryFree(pQ->streamName);
  taosMemoryFree(pQ->tableName);
  taosThreadMutexDestroy(&pQ->lock);
  taosMemoryFree(pQ);
}

// Caller must hold pQueue->lock. Returns true if the queue was destroyed (lock released).
static bool streamNotifyQueueDestroyIfReady(SStreamNotifyQueue* pQueue) {
  if (pQueue == NULL || !pQueue->pendingDestroy || pQueue->refCount > 0) {
    return false;
  }

  taosThreadMutexUnlock(&pQueue->lock);
  streamNotifyQueueDestroy(pQueue);
  return true;
}

// taosHash freeFp receives the hash node's data slot (stores SStreamNotifyQueue*), not the queue itself.
static void streamNotifyQueueHashFree(void* pHashData) {
  (void)pHashData;
  // The hash node only stores a borrowed queue pointer. Queue lifetime is controlled by pendingDestroy and refCount.
}

static SArray* streamNotifyUrlsDeepCopy(const SArray* pNotifyAddrUrls) {
  int32_t urlCount = (int32_t)taosArrayGetSize(pNotifyAddrUrls);
  SArray* pUrlsCopy = taosArrayInit(urlCount, POINTER_BYTES);
  if (pUrlsCopy == NULL) {
    return NULL;
  }

  for (int32_t i = 0; i < urlCount; i++) {
    char* url = *(char**)taosArrayGet(pNotifyAddrUrls, i);
    char* copy = url ? taosStrdup(url) : NULL;
    if (url && copy == NULL) {
      for (int32_t j = 0; j < (int32_t)taosArrayGetSize(pUrlsCopy); j++) {
        taosMemoryFree(*(char**)taosArrayGet(pUrlsCopy, j));
      }
      taosArrayDestroy(pUrlsCopy);
      return NULL;
    }
    if (!taosArrayPush(pUrlsCopy, &copy)) {
      taosMemoryFree(copy);
      for (int32_t j = 0; j < (int32_t)taosArrayGetSize(pUrlsCopy); j++) {
        taosMemoryFree(*(char**)taosArrayGet(pUrlsCopy, j));
      }
      taosArrayDestroy(pUrlsCopy);
      return NULL;
    }
  }
  return pUrlsCopy;
}

static void streamNotifyQueueRelease(SStreamNotifyQueue* pQueue) {
  if (pQueue != NULL) {
    taosThreadMutexUnlock(&pQueue->lock);
  }
}

// Link idle queue onto globalQueueList for workers; worker coalesces by bytes/count/time.
// Caller must hold pQueue->lock; returns with pQueue->lock held.
static int32_t streamNotifyQueueEnsureScheduled(SStreamNotifyWorkerPool* pPool, SStreamNotifyQueue* pQueue) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (pQueue->pendingDestroy) {
    return TSDB_CODE_SUCCESS;
  }

  pQueue->refCount++;
  taosThreadMutexUnlock(&pQueue->lock);

  taosThreadMutexLock(&pPool->mapLock);
  (void)taosThreadMutexLock(&pQueue->lock);
  pQueue->refCount--;

  if (!pQueue->pendingDestroy && !pQueue->inGlobalList && !pQueue->consuming) {
    TD_DLIST_APPEND_WITH_FIELD(&pPool->globalQueueList, pQueue, STREAM_NOTIFY_QUEUE_DLIST_FIELD);
    pQueue->inGlobalList = true;
    stDebug("[notify] streamId:%" PRIx64 " queue scheduled, pending:%" PRId64 " estimatedBytes:%zu", pQueue->streamId,
            pQueue->paramList.neles, pQueue->pendingBytes);
  }

  taosThreadMutexUnlock(&pPool->mapLock);
  return code;
}

static int32_t streamNotifyQueueCreateLocked(SStreamNotifyWorkerPool* pPool, int64_t streamId, const char* streamName,
                                             const char* tableName, int8_t precision, int32_t triggerType,
                                             int32_t addOptions, const SArray* pNotifyAddrUrls,
                                             SStreamNotifyQueue** ppQueue) {
  int32_t code = TSDB_CODE_SUCCESS;

  SStreamNotifyQueue* pQueue = taosMemCalloc(1, sizeof(SStreamNotifyQueue));
  if (pQueue == NULL) {
    return terrno;
  }

  pQueue->streamId = streamId;
  pQueue->triggerType = triggerType;
  pQueue->addOptions = addOptions;
  pQueue->precision = precision;
  pQueue->inGlobalList = false;
  pQueue->consuming = false;
  pQueue->pendingDestroy = false;
  pQueue->refCount = 0;
  pQueue->pendingBytes = 0;

  code = taosThreadMutexInit(&pQueue->lock, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pQueue);
    return code;
  }

  code = taosObjListInit(&pQueue->paramList, &pPool->paramPool);
  if (code != TSDB_CODE_SUCCESS) {
    taosThreadMutexDestroy(&pQueue->lock);
    taosMemoryFree(pQueue);
    return code;
  }

  if (streamName != NULL) {
    const char* name = streamNotifyNameWithoutAccount(streamName);
    pQueue->streamName = taosStrdup(name);
    if (pQueue->streamName == NULL) {
      taosThreadMutexDestroy(&pQueue->lock);
      taosMemoryFree(pQueue);
      return terrno;
    }
  }

  if (tableName != NULL) {
    pQueue->tableName = taosStrdup(tableName);
    if (pQueue->tableName == NULL) {
      taosMemoryFree(pQueue->streamName);
      taosThreadMutexDestroy(&pQueue->lock);
      taosMemoryFree(pQueue);
      return terrno;
    }
  }

  pQueue->pUrls = streamNotifyUrlsDeepCopy(pNotifyAddrUrls);
  if (pQueue->pUrls == NULL) {
    taosMemoryFree(pQueue->tableName);
    taosMemoryFree(pQueue->streamName);
    taosThreadMutexDestroy(&pQueue->lock);
    taosMemoryFree(pQueue);
    return terrno;
  }

  code = taosHashPut(pPool->queueMap, &streamId, sizeof(streamId), &pQueue, POINTER_BYTES);
  if (code != TSDB_CODE_SUCCESS) {
    streamNotifyQueueDestroy(pQueue);
    return code;
  }

  pQueue->inGlobalList = false;

  (void)taosThreadMutexLock(&pQueue->lock);
  *ppQueue = pQueue;
  stInfo("streamId:%" PRIx64 " notify queue created", streamId);
  return TSDB_CODE_SUCCESS;
}

static int32_t streamNotifyQueueGetOrCreate(int64_t streamId, const char* streamName, const char* tableName,
                                            int8_t precision, int32_t triggerType, int32_t addOptions,
                                            const SArray* pNotifyAddrUrls, SStreamNotifyQueue** ppQueue,
                                            bool* pNewQueue) {
  SStreamNotifyWorkerPool* pPool = &gStreamMgmt.notifyWorkerPool;
  *ppQueue = NULL;
  if (pNewQueue != NULL) {
    *pNewQueue = false;
  }

  if (!pPool->inited || pPool->shuttingDown || pNotifyAddrUrls == NULL || taosArrayGetSize(pNotifyAddrUrls) <= 0) {
    return TSDB_CODE_MND_STREAM_INTERNAL_ERROR;
  }

  taosThreadMutexLock(&pPool->mapLock);
  SStreamNotifyQueue** ppExist = taosHashGet(pPool->queueMap, &streamId, sizeof(streamId));
  if (ppExist != NULL && *ppExist != NULL) {
    SStreamNotifyQueue* pQueue = *ppExist;
    (void)taosThreadMutexLock(&pQueue->lock);
    if (pQueue->pendingDestroy) {
      taosThreadMutexUnlock(&pQueue->lock);
      taosThreadMutexUnlock(&pPool->mapLock);
      return TSDB_CODE_SUCCESS;
    }
    if (tableName != NULL && pQueue->tableName == NULL) {
      pQueue->tableName = taosStrdup(tableName);
      if (pQueue->tableName == NULL) {
        taosThreadMutexUnlock(&pQueue->lock);
        taosThreadMutexUnlock(&pPool->mapLock);
        return terrno;
      }
    }
    *ppQueue = pQueue;
    taosThreadMutexUnlock(&pPool->mapLock);
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = streamNotifyQueueCreateLocked(pPool, streamId, streamName, tableName, precision, triggerType,
                                               addOptions, pNotifyAddrUrls, ppQueue);
  if (code == TSDB_CODE_SUCCESS && pNewQueue != NULL) {
    *pNewQueue = true;
  }
  taosThreadMutexUnlock(&pPool->mapLock);
  return code;
}

void streamNotifyQueueUnregister(int64_t streamId) {
  SStreamNotifyWorkerPool* pPool = &gStreamMgmt.notifyWorkerPool;
  if (!pPool->inited) {
    return;
  }

  taosThreadMutexLock(&pPool->mapLock);
  SStreamNotifyQueue** ppQueue = taosHashGet(pPool->queueMap, &streamId, sizeof(streamId));
  SStreamNotifyQueue*  pQueue = (ppQueue != NULL) ? *ppQueue : NULL;
  if (pQueue != NULL) {
    bool deferDestroy = false;

    (void)taosThreadMutexLock(&pQueue->lock);
    if (pQueue->inGlobalList) {
      TD_DLIST_POP_WITH_FIELD(&pPool->globalQueueList, pQueue, STREAM_NOTIFY_QUEUE_DLIST_FIELD);
      pQueue->inGlobalList = false;
    }
    pQueue->pendingDestroy = true;
    int32_t refCount = pQueue->refCount;
    deferDestroy = (refCount > 0);
    taosThreadMutexUnlock(&pQueue->lock);
    if (taosHashRemove(pPool->queueMap, &streamId, sizeof(streamId)) != TSDB_CODE_SUCCESS) {
      stError("[streamNotifyQueueUnregister] failed to remove queue from queueMap");
    }
    taosThreadMutexUnlock(&pPool->mapLock);
    streamNotifyWakeWorkers(pPool);
    if (deferDestroy) {
      stInfo("streamId:%" PRIx64 " notify queue unregistered (deferred destroy, refCount:%d)", streamId, refCount);
    } else {
      (void)taosThreadMutexLock(&pQueue->lock);
      if (!streamNotifyQueueDestroyIfReady(pQueue)) {
        taosThreadMutexUnlock(&pQueue->lock);
      }
      stInfo("streamId:%" PRIx64 " notify queue unregistered", streamId);
    }
    return;
  }
  taosThreadMutexUnlock(&pPool->mapLock);
}

static int32_t streamNotifyEnqueueParams(int64_t streamId, const char* streamName, const char* tableName,
                                         const char* triggerTableName, int8_t precision, int32_t triggerType,
                                         int64_t groupId, int32_t addOptions, const SArray* pNotifyAddrUrls,
                                         const SSTriggerCalcParam* pParams, int32_t nParam, bool* pAccepted,
                                         bool* pAcceptedEvents) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  bool    shouldNotify = false;
  int32_t enqueued = 0;

  if (pAccepted != NULL) {
    *pAccepted = false;
  }

  for (int32_t i = 0; i < nParam; ++i) {
    if (pParams[i].notifyType != STRIGGER_EVENT_WINDOW_NONE) {
      shouldNotify = true;
      break;
    }
  }
  if (!shouldNotify) {
    return TSDB_CODE_SUCCESS;
  }

  SStreamNotifyQueue* pQueue = NULL;
  code = streamNotifyQueueGetOrCreate(streamId, streamName, tableName, precision, triggerType, addOptions,
                                      pNotifyAddrUrls, &pQueue, NULL);
  if (code != TSDB_CODE_SUCCESS || pQueue == NULL) {
    return code;
  }

  SStreamNotifyWorkerPool* pPool = &gStreamMgmt.notifyWorkerPool;
  if (pPool->shuttingDown) {
    streamNotifyQueueRelease(pQueue);
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < nParam; i++) {
    if (pParams[i].notifyType == STRIGGER_EVENT_WINDOW_NONE) {
      continue;
    }

    bool eventEnqueued = false;
    code = streamNotifyListPushParam(pPool, pQueue, groupId, tableName, triggerTableName, &pParams[i], &eventEnqueued);
    if (code != TSDB_CODE_SUCCESS) {
      lino = __LINE__;
      break;
    }
    enqueued += eventEnqueued;
    if (pAcceptedEvents != NULL) pAcceptedEvents[i] = eventEnqueued;
  }

  if (enqueued > 0) {
    stDebug("[notify] streamId:%" PRIx64 " groupId:%" PRId64
            " enqueue processed, params:%d notifyParams:%d pending:%" PRId64 " estimatedBytes:%zu",
            streamId, groupId, nParam, enqueued, pQueue->paramList.neles, pQueue->pendingBytes);
    int32_t scheduleCode = streamNotifyQueueEnsureScheduled(pPool, pQueue);
    if (scheduleCode != TSDB_CODE_SUCCESS || pQueue->pendingDestroy) {
      if (pAcceptedEvents != NULL) memset(pAcceptedEvents, 0, nParam * sizeof(*pAcceptedEvents));
      if (code == TSDB_CODE_SUCCESS) code = scheduleCode;
      lino = __LINE__;
      goto _end;
    }
    if (pAccepted != NULL) *pAccepted = code == TSDB_CODE_SUCCESS;
    streamNotifyWakeWorkers(pPool);
  }

_end:
  if (pQueue != NULL) {
    if (!streamNotifyQueueDestroyIfReady(pQueue)) {
      streamNotifyQueueRelease(pQueue);
    }
  }
  if (code != TSDB_CODE_SUCCESS) {
    stError("streamId:%" PRIx64 " failed to enqueue notify params at line %d since %s", streamId, lino,
            tstrerror(code));
  }
  return code;
}

int32_t streamGetNotifyTriggerTableName(bool partByTbname, const SArray* pValues, char* pName, int32_t nameSize) {
  if (pName == NULL || nameSize <= 0) return TSDB_CODE_INVALID_PARA;
  pName[0] = '\0';
  if (!partByTbname || pValues == NULL) return TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < taosArrayGetSize(pValues); ++i) {
    const SStreamGroupValue* pValue = taosArrayGet(pValues, i);
    if (!pValue->isTbname || pValue->isNull || pValue->data.type != TSDB_DATA_TYPE_VARCHAR ||
        pValue->data.pData == NULL || pValue->data.nData <= 0)
      continue;
    if (pValue->data.nData >= nameSize) return TSDB_CODE_INVALID_PARA;
    memcpy(pName, pValue->data.pData, pValue->data.nData);
    pName[pValue->data.nData] = '\0';
    break;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t streamSendNotifyContent(SStreamTask* pTask, const char* streamName, const char* tableName,
                                const char* triggerTableName, int32_t triggerType, int64_t groupId, int8_t precision,
                                const SArray* pNotifyAddrUrls, int32_t addOptions, const SSTriggerCalcParam* pParams,
                                int32_t nParam) {
  return streamSendNotifyContentWithResult(pTask, streamName, tableName, triggerTableName, triggerType, groupId,
                                           precision, pNotifyAddrUrls, addOptions, pParams, nParam, NULL, NULL);
}

// Low-level: send a buffer to one URL on the thread-local persistent connection.
// Before sending, tcurlEnsureAlive validates the WS session via recv-drain and
// ping-pong so that half-open handles are detected and replaced proactively.
// Returns true when the full message is delivered; at most one reconnect retry.
static bool streamWorkerSendOnUrl(const char* url, const char* msg, size_t msgLen) {
  for (int32_t attempt = 0; attempt < 2; attempt++) {
    int64_t retryAfterMs = tcurlUrlRetryAfterMs(url);
    if (retryAfterMs > 0) {
      if (retryAfterMs > 5000) {
        stWarn("[notify_worker] url %s congested, retry after %" PRId64 " ms", url, retryAfterMs);
        return false;
      }
      taosMsleep((int32_t)TMIN(retryAfterMs, 500));
    }

    SCURL*  pConn = NULL;
    int32_t getCode = tcurlGetConnection(url, &pConn);
    if (getCode != TSDB_CODE_SUCCESS || !pConn || !pConn->pConn) {
      if (getCode == TSDB_CODE_RPC_NETWORK_BUSY) {
        stWarn("[notify_worker] url %s connect congested on attempt %d", url, attempt + 1);
      } else {
        stWarn("[notify_worker] get connection for %s failed on attempt %d", url, attempt + 1);
      }
      if (attempt == 0) {
        taosMsleep(100);
      } else {
        taosMsleep(200);
      }
      continue;
    }

    if (tcurlEnsureAlive(pConn) != TSDB_CODE_SUCCESS) {
      stWarn("[notify_worker] ensure alive for %s failed on attempt %d", url, attempt + 1);
      tcurlRemoveConnection(url);
      if (attempt == 0) {
        taosMsleep(100);
      } else {
        taosMsleep(200);
      }
      continue;
    }

    int32_t code = tcurlSendMessage(pConn, msg, msgLen, streamNotifyBatchMaxBytes());
    if (code == TSDB_CODE_SUCCESS) {
      pConn->lastActiveMs = taosGetTimestampMs();
      return true;
    }

    stWarn("[notify_worker] send to %s failed on attempt %d, dropping cached connection", url, attempt + 1);
    tcurlRemoveConnection(url);
  }

  stError("[notify_worker] send to %s failed after reconnect retry", url);
  return false;
}

static void streamWorkerPrepareUrl(const char* url) {
  if (url == NULL || tcurlUrlCongested(url)) {
    return;
  }
  SCURL* pConn = NULL;
  if (tcurlGetConnection(url, &pConn) != TSDB_CODE_SUCCESS || !pConn) {
    return;
  }
  if (tcurlEnsureAlive(pConn) != TSDB_CODE_SUCCESS) {
    tcurlRemoveConnection(url);
  }
}

static int64_t streamWorkerQueueMaxRetryAfterMs(SStreamNotifyQueue* pQueue) {
  int64_t maxWaitMs = 0;
  if (pQueue == NULL || pQueue->pUrls == NULL) {
    return 0;
  }
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pQueue->pUrls); i++) {
    char* url = *(char**)taosArrayGet(pQueue->pUrls, i);
    if (url == NULL) {
      continue;
    }
    int64_t waitMs = tcurlUrlRetryAfterMs(url);
    if (waitMs > maxWaitMs) {
      maxWaitMs = waitMs;
    }
  }
  return maxWaitMs;
}

static void streamWorkerPrepareQueueUrls(SStreamNotifyQueue* pQueue) {
  if (pQueue == NULL || pQueue->pUrls == NULL) {
    return;
  }
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pQueue->pUrls); i++) {
    char* url = *(char**)taosArrayGet(pQueue->pUrls, i);
    if (url) {
      streamWorkerPrepareUrl(url);
    }
  }
}

static bool streamNotifyQueueHasPendingParams(SStreamNotifyQueue* pQueue) {
  return taosObjListGetHead(&pQueue->paramList) != NULL;
}

static int32_t streamNotifyQueuePendingCount(SStreamNotifyQueue* pQueue) {
  int32_t n = (int32_t)pQueue->paramList.neles;
  return n > 0 ? n : 0;
}

static bool streamNotifyQueueHeavyBacklog(SStreamNotifyQueue* pQueue) {
  if (pQueue->pendingBytes >= streamNotifyBatchMaxBytes() / 4) {
    return true;
  }
  return streamNotifyQueuePendingCount(pQueue) >= 16;
}

static bool streamNotifyQueueMustFlush(SStreamNotifyQueue* pQueue) {
  if (pQueue->pendingBytes >= streamNotifyBatchMaxBytes()) {
    return true;
  }
  return !streamNotifyQueueHasPendingParams(pQueue);
}

// Release queue lock while waiting for more params to coalesce into larger WS batches.
static void streamWorkerDeferConsume(SStreamNotifyWorkerPool* pPool, SStreamNotifyQueue* pQueue) {
  if (pPool->shuttingDown || pQueue->pendingDestroy || streamNotifyQueueMustFlush(pQueue)) {
    return;
  }

  int32_t minEvents = 32;
  int64_t waitMs = tsStreamNotifyBatchIntervalMs;
  if (waitMs < 0) {
    waitMs = 0;
  }
  int64_t deadline = taosGetTimestampMs() + waitMs;

  while (taosGetTimestampMs() < deadline) {
    if (pPool->shuttingDown || pQueue->pendingDestroy) {
      break;
    }
    if (streamNotifyQueueHeavyBacklog(pQueue)) {
      break;
    }
    if (streamNotifyQueuePendingCount(pQueue) >= minEvents) {
      break;
    }
    taosThreadMutexUnlock(&pQueue->lock);
    taosMsleep(1);
    taosThreadMutexLock(&pQueue->lock);
    if (pPool->shuttingDown || pQueue->pendingDestroy || !streamNotifyQueueHasPendingParams(pQueue)) {
      break;
    }
  }
}

// Caller holds the queue lock. Consuming keeps the items alive while sending without the lock.
static bool streamWorkerSendToQueueUrls(SStreamNotifyQueue* pQueue, const char* msg, size_t msgLen,
                                        SStreamNotifyPendingItem** ppItems, int32_t nItems) {
  taosThreadMutexUnlock(&pQueue->lock);
  streamWorkerPrepareQueueUrls(pQueue);
  (void)taosThreadMutexLock(&pQueue->lock);
  for (int32_t i = ppItems[0]->nextUrl; i < (int32_t)taosArrayGetSize(pQueue->pUrls); i++) {
    char* url = *(char**)taosArrayGet(pQueue->pUrls, i);
    int64_t sendStartMonoMs = taosGetMonoTimestampMs();
    stDebug("[notify_worker] streamId:%" PRIx64 " groupId:%" PRId64
            " send begin, urlIndex:%d url:%s items:%d bytes:%zu sendFailures:%d",
            pQueue->streamId, ppItems[0]->groupId, i, url != NULL ? url : "<null>", nItems, msgLen,
            ppItems[0]->sendFailures);
    taosThreadMutexUnlock(&pQueue->lock);
    bool sent = url == NULL || streamWorkerSendOnUrl(url, msg, msgLen);
    (void)taosThreadMutexLock(&pQueue->lock);
    stDebug("[notify_worker] streamId:%" PRIx64 " groupId:%" PRId64
            " send end, urlIndex:%d url:%s items:%d bytes:%zu result:%s elapsedMs:%" PRId64,
            pQueue->streamId, ppItems[0]->groupId, i, url != NULL ? url : "<null>", nItems, msgLen,
            url == NULL ? "skipped" : (sent ? "success" : "failed"), taosGetMonoTimestampMs() - sendStartMonoMs);
    if (!sent) {
      return false;
    }
    for (int32_t j = 0; j < nItems; j++) {
      ppItems[j]->nextUrl = i + 1;
    }
  }
  return true;
}

static void streamNotifyQueueAdjustPendingBytes(SStreamNotifyQueue* pQueue, size_t itemBytes) {
  if (pQueue->pendingBytes >= itemBytes) {
    pQueue->pendingBytes -= itemBytes;
  } else {
    pQueue->pendingBytes = 0;
  }
}

// Merge items with the same group and delivery progress; params stay in queue until caller pops.
// Returns nMerged (>0) on successful send, 0 on merge/build failure (caller may drop head),
// -nMerged on send failure (caller must keep queue and retry).
static int32_t streamWorkerFlushGroupBatch(SStreamNotifyQueue* pQueue, SStreamNotifyPendingItem** ppItems,
                                           int32_t nItems) {
  if (pQueue == NULL || ppItems == NULL || nItems <= 0) {
    return 0;
  }

  int64_t                   groupId = ppItems[0]->groupId;
  SStreamNotifyPendingItem* pMergedItems[256];
  int32_t                   nMerged = 0;

  for (int32_t i = 0; i < nItems && nMerged < (int32_t)(sizeof(pMergedItems) / sizeof(pMergedItems[0])); i++) {
    if (ppItems[i]->groupId != groupId || ppItems[i]->nextUrl != ppItems[0]->nextUrl ||
        ppItems[i]->sendFailures != ppItems[0]->sendFailures) {
      break;
    }
    pMergedItems[nMerged++] = ppItems[i];
    stTrace("[notify_worker] streamId:%" PRIx64 " groupId:%" PRId64 " batch item:%d notifyType:%d wstart:%" PRId64
            " wend:%" PRId64 " precision:%d triggerTime:%" PRId64,
            pQueue->streamId, groupId, i, ppItems[i]->param.notifyType, ppItems[i]->param.wstart,
            ppItems[i]->param.wend, pQueue->precision, ppItems[i]->param.triggerTime);
  }

  if (nMerged <= 0) {
    return 0;
  }

  char*  msg = NULL;
  size_t msgLen = 0;
  if (streamBuildNotifyMsgFromItems(pQueue->streamName, pQueue->triggerType, groupId, pQueue->precision, pMergedItems,
                                    nMerged, &msg, &msgLen) != TSDB_CODE_SUCCESS ||
      msg == NULL) {
    taosMemoryFree(msg);
    return 0;
  }

  stDebug("[notify_worker] streamId:%" PRIx64 " groupId:%" PRId64
          " batch ready, items:%d bytes:%zu nextUrl:%d urls:%zu sendFailures:%d",
          pQueue->streamId, groupId, nMerged, msgLen, ppItems[0]->nextUrl, taosArrayGetSize(pQueue->pUrls),
          ppItems[0]->sendFailures);
  bool sendOk = streamWorkerSendToQueueUrls(pQueue, msg, msgLen, pMergedItems, nMerged);
  taosMemoryFree(msg);
  if (!sendOk) {
    return -nMerged;
  }
  return nMerged;
}

static SStreamNotifyQueue* streamWorkerPopGlobalQueue(SStreamNotifyWorkerPool* pPool) {
  SStreamNotifyQueue* pQueue = NULL;

  taosThreadMutexLock(&pPool->mapLock);
  pQueue = TD_DLIST_HEAD(&pPool->globalQueueList);
  if (pQueue != NULL) {
    (void)taosThreadMutexLock(&pQueue->lock);
    TD_DLIST_POP_WITH_FIELD(&pPool->globalQueueList, pQueue, STREAM_NOTIFY_QUEUE_DLIST_FIELD);
    pQueue->inGlobalList = false;
    pQueue->consuming = true;
    pQueue->refCount++;
  }
  taosThreadMutexUnlock(&pPool->mapLock);

  if (pQueue == NULL) {
    return NULL;
  }

  return pQueue;
}

// Returns 0 after consuming the batch, -1 when failed items remain queued for retry.
static int32_t streamWorkerDrainOneBatch(SStreamNotifyWorkerPool* pWorkerPool, SStreamNotifyQueue* pQueue) {
  size_t    batchMaxBytes = streamNotifyBatchMaxBytes();
  SObjPool* pPool = pQueue->paramList.pPool;

  SArray* pBatch = taosArrayInit(8, POINTER_BYTES);
  if (pBatch == NULL) {
    return 0;
  }

  size_t  batchBytes = 0;
  int64_t idx = pQueue->paramList.headIdx;
  taosThreadMutexLock(&pWorkerPool->poolLock);
  while (idx != TOBJPOOL_INVALID_IDX) {
    SObjPoolNode*             pNode = TOBJPOOL_GET_NODE(pPool, idx);
    SStreamNotifyPendingItem* pItem = (SStreamNotifyPendingItem*)TOBJPOOL_NODE_GET_OBJ(pNode);
    size_t                    itemBytes = streamNotifyEstimateParamBytes(pItem);
    if (batchBytes > 0 && batchBytes + itemBytes >= batchMaxBytes) {
      break;
    }
    if (!taosArrayPush(pBatch, &pItem)) {
      break;
    }
    batchBytes += itemBytes;
    idx = pNode->nextIdx;
    if (batchBytes >= batchMaxBytes) {
      break;
    }
  }
  taosThreadMutexUnlock(&pWorkerPool->poolLock);

  while (taosArrayGetSize(pBatch) > 0) {
    SStreamNotifyPendingItem** ppItems = (SStreamNotifyPendingItem**)TARRAY_DATA(pBatch);
    int32_t                    nItems = (int32_t)taosArrayGetSize(pBatch);
    int32_t                    nSent = streamWorkerFlushGroupBatch(pQueue, ppItems, nItems);
    if (nSent < 0) {
      int32_t nFailed = -nSent;
      for (int32_t i = 0; i < nFailed; i++) {
        ppItems[i]->sendFailures++;
      }
      if ((pQueue->addOptions & NOTIFY_ON_FAILURE_PAUSE) || ppItems[0]->sendFailures < STREAM_NOTIFY_DROP_MAX_RETRIES) {
        taosArrayDestroy(pBatch);
        return -1;
      }
      stWarn("[notify_worker] streamId:%" PRIx64 " drop %d notify item(s) after send retry limit", pQueue->streamId,
             nFailed);
      nSent = nFailed;
    }
    if (nSent == 0) {
      SStreamNotifyPendingItem* pHead = taosObjListGetHead(&pQueue->paramList);
      if (pHead != NULL) {
        size_t itemBytes = streamNotifyEstimateParamBytes(pHead);
        streamNotifyPoolPopHeadEx(pWorkerPool, &pQueue->paramList, streamNotifyPendingItemDestroy);
        streamNotifyQueueAdjustPendingBytes(pQueue, itemBytes);
        stError("[notify_worker] streamId:%" PRIx64 " drop notify item after merge failure", pQueue->streamId);
      }
      break;
    }

    SStreamNotifyPendingItem* pExpectHead = ppItems[0];
    SStreamNotifyPendingItem* pHead = taosObjListGetHead(&pQueue->paramList);
    if (pHead != pExpectHead) {
      stError("[notify_worker] streamId:%" PRIx64 " queue head changed after send, stop pop", pQueue->streamId);
      break;
    }

    for (int32_t i = 0; i < nSent; i++) {
      pHead = taosObjListGetHead(&pQueue->paramList);
      if (pHead == NULL) {
        break;
      }
      size_t itemBytes = streamNotifyEstimateParamBytes(pHead);
      streamNotifyPoolPopHeadEx(pWorkerPool, &pQueue->paramList, streamNotifyPendingItemDestroy);
      streamNotifyQueueAdjustPendingBytes(pQueue, itemBytes);
    }
    taosArrayPopFrontBatch(pBatch, nSent);
  }

  taosArrayDestroy(pBatch);
  return 0;
}

static void streamWorkerConsumeQueue(SStreamNotifyWorkerPool* pPool, SStreamNotifyQueue* pQueue) {
  int64_t streamId = 0;
  bool    dropMode = false;
  int64_t consumeDeadlineMs = 0;

  if (pQueue == NULL) {
    return;
  }

  int64_t consumeStartMonoMs = taosGetMonoTimestampMs();
  stDebug("[notify_worker] streamId:%" PRIx64 " consume begin, pending:%" PRId64 " estimatedBytes:%zu",
          pQueue->streamId, pQueue->paramList.neles, pQueue->pendingBytes);
  streamId = pQueue->streamId;
  dropMode = !(pQueue->addOptions & NOTIFY_ON_FAILURE_PAUSE);
  if (dropMode) {
    consumeDeadlineMs = taosGetTimestampMs() + STREAM_NOTIFY_DROP_WORKER_BUDGET_MS;
  }

  while (true) {
    if (pPool->shuttingDown || pQueue->pendingDestroy) {
      break;
    }

    if (dropMode && taosGetTimestampMs() >= consumeDeadlineMs) {
      stWarn("[notify_worker] streamId:%" PRIx64 " DROP worker budget exhausted, requeue", streamId);
      goto _release;
    }

    streamWorkerDeferConsume(pPool, pQueue);
    if (pPool->shuttingDown || pQueue->pendingDestroy) {
      break;
    }

    while (streamNotifyQueueHasPendingParams(pQueue)) {
      if (pPool->shuttingDown) {
        goto _release;
      }
      if (streamWorkerDrainOneBatch(pPool, pQueue) < 0) {
        if (pPool->shuttingDown) {
          goto _release;
        }
        if (dropMode && taosGetTimestampMs() >= consumeDeadlineMs) {
          stWarn("[notify_worker] streamId:%" PRIx64 " DROP worker budget exhausted after send failure, requeue",
                 streamId);
          goto _release;
        }
        int64_t backoffMs = streamWorkerQueueMaxRetryAfterMs(pQueue);
        if (backoffMs < 150) {
          backoffMs = 150;
        }
        backoffMs = TMIN(backoffMs, 5000);
        if (dropMode) {
          int64_t remainMs = consumeDeadlineMs - taosGetTimestampMs();
          if (remainMs <= 0) {
            stWarn("[notify_worker] streamId:%" PRIx64 " DROP worker budget exhausted before backoff, requeue",
                   streamId);
            goto _release;
          }
          backoffMs = TMIN(backoffMs, remainMs);
        }
        taosThreadMutexUnlock(&pQueue->lock);
        streamWorkerSleepMsInterruptible(pPool, (int32_t)backoffMs);
        taosThreadMutexLock(&pQueue->lock);
        if (pPool->shuttingDown || pQueue->pendingDestroy) {
          goto _release;
        }
        break;
      }
    }

    if (pPool->shuttingDown || pQueue->pendingDestroy) {
      break;
    }

    if (!streamNotifyQueueHasPendingParams(pQueue)) {
      break;
    }
  }

_release:
  stDebug("[notify_worker] streamId:%" PRIx64 " consume end, pending:%" PRId64
          " estimatedBytes:%zu pendingDestroy:%d shuttingDown:%d elapsedMs:%" PRId64,
          streamId, pQueue->paramList.neles, pQueue->pendingBytes, pQueue->pendingDestroy, pPool->shuttingDown,
          taosGetMonoTimestampMs() - consumeStartMonoMs);
  pQueue->consuming = false;
  if (!pPool->shuttingDown && !pQueue->pendingDestroy && streamNotifyQueueHasPendingParams(pQueue)) {
    (void)streamNotifyQueueEnsureScheduled(pPool, pQueue);
    streamNotifyWakeWorkers(pPool);
  }

  pQueue->refCount--;
  if (streamNotifyQueueDestroyIfReady(pQueue)) {
    stInfo("streamId:%" PRIx64 " deferred notify queue destroyed after worker release", streamId);
    return;
  }
  taosThreadMutexUnlock(&pQueue->lock);
}

static void* streamNotifyWorkerThread(void* arg) {
  SStreamNotifyWorker*     pWorker = (SStreamNotifyWorker*)arg;
  SStreamNotifyWorkerPool* pPool = &gStreamMgmt.notifyWorkerPool;
  setThreadName("stm-notify");

  while (true) {
    if (pPool->shuttingDown) {
      break;
    }

    for (int32_t pass = 0; pass < 2; pass++) {
      SStreamNotifyQueue* pQueue = NULL;
      while (!pPool->shuttingDown && (pQueue = streamWorkerPopGlobalQueue(pPool)) != NULL) {
        streamWorkerConsumeQueue(pPool, pQueue);
      }
    }

    taosThreadMutexLock(&pWorker->lock);
    if (!pWorker->running || pPool->shuttingDown) {
      taosThreadMutexUnlock(&pWorker->lock);
      break;
    }
    while (pWorker->running && !pWorker->pendingWork && !pPool->shuttingDown) {
      int64_t         deadlineMs = taosGetTimestampMs() + STREAM_NOTIFY_WORKER_WAIT_MS;
      struct timespec abstime = {0};
      abstime.tv_sec = (time_t)(deadlineMs / 1000);
      abstime.tv_nsec = (long)((deadlineMs % 1000) * 1000000);
      (void)taosThreadCondTimedWait(&pWorker->cond, &pWorker->lock, &abstime);
    }
    if (!pWorker->running || pPool->shuttingDown) {
      taosThreadMutexUnlock(&pWorker->lock);
      break;
    }
    pWorker->pendingWork = false;
    taosThreadMutexUnlock(&pWorker->lock);
  }

  stInfo("[notify_worker] worker-%d exited", pWorker->id);
  return NULL;
}

static int32_t streamNotifyWorkerInit(SStreamNotifyWorker* pWorker, int32_t id) {
  pWorker->id = id;

  int32_t code = taosThreadMutexInit(&pWorker->lock, NULL);
  if (code) {
    return code;
  }

  code = taosThreadCondInit(&pWorker->cond, NULL);
  if (code) {
    taosThreadMutexDestroy(&pWorker->lock);
    return code;
  }

  pWorker->running = true;
  pWorker->pendingWork = false;
  pWorker->inited = true;

  TdThreadAttr attr;
  taosThreadAttrInit(&attr);
  code = taosThreadCreate(&pWorker->thread, &attr, streamNotifyWorkerThread, pWorker);
  taosThreadAttrDestroy(&attr);
  if (code) {
    pWorker->running = false;
    pWorker->inited = false;
    taosThreadCondDestroy(&pWorker->cond);
    taosThreadMutexDestroy(&pWorker->lock);
    return code;
  }
  return TSDB_CODE_SUCCESS;
}

static void streamNotifyWorkerDestroy(SStreamNotifyWorker* pWorker) {
  if (!pWorker->inited) {
    return;
  }

  taosThreadMutexLock(&pWorker->lock);
  pWorker->running = false;
  taosThreadCondSignal(&pWorker->cond);
  taosThreadMutexUnlock(&pWorker->lock);

  taosThreadJoin(pWorker->thread, NULL);
  taosThreadCondDestroy(&pWorker->cond);
  taosThreadMutexDestroy(&pWorker->lock);
  pWorker->inited = false;
}

int32_t streamNotifyWorkerPoolInit(SStreamNotifyWorkerPool* pPool, int32_t numWorkers) {
  pPool->inited = false;
  pPool->numWorkers = 0;
  pPool->workers = NULL;
  pPool->queueMap = NULL;
  memset(&pPool->paramPool, 0, sizeof(SObjPool));
  TD_DLIST_INIT(&pPool->globalQueueList);

  if (numWorkers <= 0) {
    numWorkers = 1;
  }

  int32_t code = taosThreadMutexInit(&pPool->mapLock, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  code = taosThreadMutexInit(&pPool->poolLock, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    taosThreadMutexDestroy(&pPool->mapLock);
    return code;
  }

  size_t  nodeSize = sizeof(SObjPoolNode) + sizeof(SStreamNotifyPendingItem);
  int64_t poolCap = streamNotifyParamPoolMaxBytes() / (int64_t)nodeSize;
  if (poolCap < 4) {
    poolCap = 4;
  }
  // Reserve the full configured capacity so node addresses never move, but
  // commit only a small free list until pending notifications require more.
  int64_t initCap = TMIN(poolCap, STREAM_NOTIFY_PARAM_POOL_INIT_CAP);
  code = taosObjPoolInitReserved(&pPool->paramPool, initCap, poolCap,
                                 sizeof(SStreamNotifyPendingItem));
  if (code != TSDB_CODE_SUCCESS) {
    taosThreadMutexDestroy(&pPool->poolLock);
    taosThreadMutexDestroy(&pPool->mapLock);
    return code;
  }

  pPool->queueMap = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (pPool->queueMap == NULL) {
    taosObjPoolDestroy(&pPool->paramPool);
    taosThreadMutexDestroy(&pPool->poolLock);
    taosThreadMutexDestroy(&pPool->mapLock);
    return terrno;
  }
  taosHashSetFreeFp(pPool->queueMap, streamNotifyQueueHashFree);

  pPool->workers = taosMemCalloc(numWorkers, sizeof(SStreamNotifyWorker));
  if (!pPool->workers) {
    taosHashCleanup(pPool->queueMap);
    pPool->queueMap = NULL;
    taosObjPoolDestroy(&pPool->paramPool);
    taosThreadMutexDestroy(&pPool->poolLock);
    taosThreadMutexDestroy(&pPool->mapLock);
    return terrno;
  }

  for (int32_t i = 0; i < numWorkers; i++) {
    code = streamNotifyWorkerInit(&pPool->workers[i], i);
    if (code != TSDB_CODE_SUCCESS) {
      for (int32_t j = i - 1; j >= 0; j--) {
        streamNotifyWorkerDestroy(&pPool->workers[j]);
      }
      taosMemoryFree(pPool->workers);
      pPool->workers = NULL;
      taosHashCleanup(pPool->queueMap);
      pPool->queueMap = NULL;
      taosObjPoolDestroy(&pPool->paramPool);
      taosThreadMutexDestroy(&pPool->poolLock);
      taosThreadMutexDestroy(&pPool->mapLock);
      return code;
    }
  }

  pPool->numWorkers = numWorkers;
  pPool->shuttingDown = false;
  pPool->inited = true;
  stInfo("stream async notify worker pool started (%d workers, param pool init:%" PRId64 " max:%" PRId64
         " slots, %" PRId64 " KB)",
         numWorkers, initCap, poolCap, (int64_t)tsStreamNotifyParamPoolSize);
  return TSDB_CODE_SUCCESS;
}

void streamNotifyWorkerPoolDestroy(SStreamNotifyWorkerPool* pPool) {
  if (!pPool->inited) {
    return;
  }

  streamNotifyWorkerPoolPrepareShutdown(pPool);

  for (int32_t i = 0; i < pPool->numWorkers; i++) {
    streamNotifyWorkerDestroy(&pPool->workers[i]);
  }

  taosMemoryFree(pPool->workers);
  pPool->workers = NULL;
  pPool->numWorkers = 0;

  taosThreadMutexLock(&pPool->mapLock);
  streamNotifyWorkerPoolPurgeQueues(pPool);
  taosThreadMutexUnlock(&pPool->mapLock);

  taosHashCleanup(pPool->queueMap);
  pPool->queueMap = NULL;
  taosObjPoolDestroy(&pPool->paramPool);
  taosThreadMutexDestroy(&pPool->poolLock);
  taosThreadMutexDestroy(&pPool->mapLock);
  tcurlGlobalPoolShutdown();
  pPool->shuttingDown = false;
  pPool->inited = false;
  stInfo("stream async notify worker pool stopped");
}

static void stReleaseCalcDataCacheIter(void* pValue) {
  releaseDataResultAndResetMgrStatusWithCleanup((void**)pValue);
}

int32_t stCreateCalcDataCacheIterMap(SHashObj** ppMap) {
  if (ppMap == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SHashObj* pMap = taosHashInit(256, MurmurHash3_32, false, HASH_ENTRY_LOCK);
  if (pMap == NULL) {
    return terrno;
  }
  taosHashSetFreeFp(pMap, stReleaseCalcDataCacheIter);
  *ppMap = pMap;
  return TSDB_CODE_SUCCESS;
}

static int32_t stBuildCacheIteratorKey(const SStreamCacheScope* pScope, void** ppKey, int32_t* pKeyLen) {
  if (pScope == NULL || ppKey == NULL || pKeyLen == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t depth = taosArrayGetSize(pScope->lineage.pScopes);
  if (pScope->lineage.pScopes != NULL && pScope->lineage.pScopes->elemSize != sizeof(SScopeInstanceId)) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t keyLen = sizeof(pScope->gid) + sizeof(depth) +
                   depth * (sizeof(int32_t) + sizeof(int8_t) + sizeof(TSKEY) + sizeof(int64_t));
  uint8_t* pKey = taosMemoryMalloc(keyLen);
  if (pKey == NULL) {
    return terrno;
  }
  int32_t offset = 0;
  memcpy(pKey + offset, &pScope->gid, sizeof(pScope->gid));
  offset += sizeof(pScope->gid);
  memcpy(pKey + offset, &depth, sizeof(depth));
  offset += sizeof(depth);
  for (int32_t i = 0; i < depth; ++i) {
    const SScopeInstanceId* pId = taosArrayGet(pScope->lineage.pScopes, i);
    if (pId == NULL) {
      taosMemoryFree(pKey);
      return TSDB_CODE_INVALID_PARA;
    }
    memcpy(pKey + offset, &pId->layerIndex, sizeof(pId->layerIndex));
    offset += sizeof(pId->layerIndex);
    memcpy(pKey + offset, &pId->triggerType, sizeof(pId->triggerType));
    offset += sizeof(pId->triggerType);
    memcpy(pKey + offset, &pId->openingTs, sizeof(pId->openingTs));
    offset += sizeof(pId->openingTs);
    memcpy(pKey + offset, &pId->nativeDiscriminator, sizeof(pId->nativeDiscriminator));
    offset += sizeof(pId->nativeDiscriminator);
  }
  *ppKey = pKey;
  *pKeyLen = keyLen;
  return TSDB_CODE_SUCCESS;
}

static SHashObj* stGetCalcDataCacheIterMap(SStreamTriggerTask* pTask, int64_t sessionId) {
  if (pTask->pRealtimeContext != NULL && pTask->pRealtimeContext->sessionId == sessionId) {
    return pTask->pRealtimeContext->pCalcDataCacheIters;
  }
  if (pTask->pHistoryContext != NULL && pTask->pHistoryContext->sessionId == sessionId) {
    return pTask->pHistoryContext->pCalcDataCacheIters;
  }
  return NULL;
}

static int32_t stRemoveCalcDataCacheIterForScopeLocked(SStreamTriggerTask* pTask, int64_t sessionId,
                                                       const SStreamCacheScope* pScope) {
  SHashObj* pCalcDataCacheIters = stGetCalcDataCacheIterMap(pTask, sessionId);
  if (pCalcDataCacheIters == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  void*   pKey = NULL;
  int32_t keyLen = 0;
  int32_t code = stBuildCacheIteratorKey(pScope, &pKey, &keyLen);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  code = taosHashRemove(pCalcDataCacheIters, pKey, keyLen);
  taosMemoryFree(pKey);
  if (code == TSDB_CODE_INVALID_PARA || code == TSDB_CODE_NOT_FOUND) {
    return TSDB_CODE_SUCCESS;
  }
  return code;
}

static int32_t stRemoveCalcDataCacheIterForScope(SStreamTriggerTask* pTask, int64_t sessionId,
                                                 const SStreamCacheScope* pScope) {
  taosWLockLatch(&pTask->calcDataCacheIterLock);
  int32_t code = stRemoveCalcDataCacheIterForScopeLocked(pTask, sessionId, pScope);
  taosWUnLockLatch(&pTask->calcDataCacheIterLock);
  return code;
}

typedef struct SStreamDataCacheIterKey {
  int64_t groupId;
  TSKEY   start;
  TSKEY   end;
  char    eventConditionPath[32];
} SStreamDataCacheIterKey;

/* Adjust a dispatched calc range back to the cache-write boundary, matching readStreamDataCache. The
 * trigger side mutates sliding boundaries after writing the cache, and the read side reverses that mutation. */
static void stAdjustCacheReadRange(const SStreamTriggerTask* pTask, TSKEY* pStart, TSKEY* pEnd) {
  if (pTask->triggerType == STREAM_TRIGGER_PERIOD) {
    *pStart = INT64_MIN;
    *pEnd = INT64_MAX;
  } else if (pTask->triggerType == STREAM_TRIGGER_SLIDING) {
    if (pTask->interval.interval > 0) {
      (*pEnd)--;
    } else {
      (*pStart)++;
    }
  }
}

int32_t stCleanupCalcDataCacheItersForRequest(SStreamTriggerTask* pTask, const SSTriggerCalcRequest* pReq) {
  if (pTask == NULL || pReq == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pReq->pAncestorContext == NULL) {
    // Non-nested requests use the legacy iterator keyed by (gid, cache-adjusted range, path). Remove them
    // here so an early-finished (e.g. LIMIT) read does not leave unread fragments pinning their block.
    if (pReq->isMultiGroupCalc) {
      return TSDB_CODE_SUCCESS;
    }
    SHashObj* pCalcDataCacheIters = stGetCalcDataCacheIterMap(pTask, pReq->sessionId);
    if (pCalcDataCacheIters == NULL || pReq->params == NULL) {
      return TSDB_CODE_SUCCESS;
    }

    int32_t firstCode = TSDB_CODE_SUCCESS;
    taosWLockLatch(&pTask->calcDataCacheIterLock);
    for (int32_t i = 0; i < taosArrayGetSize(pReq->params); ++i) {
      const SSTriggerCalcParam* pParam = (const SSTriggerCalcParam*)taosArrayGet(pReq->params, i);
      if (pParam == NULL) {
        continue;
      }
      TSKEY start = pParam->wstart;
      TSKEY end = pParam->wend;
      stAdjustCacheReadRange(pTask, &start, &end);
      SStreamDataCacheIterKey key = {.groupId = pReq->gid, .start = start, .end = end};
      if (pParam->eventConditionPath != NULL) {
        tstrncpy(key.eventConditionPath, pParam->eventConditionPath, sizeof(key.eventConditionPath));
      }
      int32_t code = taosHashRemove(pCalcDataCacheIters, &key, sizeof(key));
      if (code != TSDB_CODE_SUCCESS && code != TSDB_CODE_NOT_FOUND && code != TSDB_CODE_INVALID_PARA &&
          firstCode == TSDB_CODE_SUCCESS) {
        firstCode = code;
      }
    }
    taosWUnLockLatch(&pTask->calcDataCacheIterLock);
    return firstCode;
  }

  const SArray* pIdentities =
      pReq->isMultiGroupCalc ? pReq->pAncestorContext->pReadScopeBindings : pReq->pAncestorContext->pParamContexts;
  if (pIdentities == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  size_t expectedElemSize =
      pReq->isMultiGroupCalc ? sizeof(SStreamReadScopeBinding) : sizeof(SStreamAncestorParamContext);
  if (pIdentities->elemSize != expectedElemSize) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t firstCode = TSDB_CODE_SUCCESS;
  taosWLockLatch(&pTask->calcDataCacheIterLock);
  for (int32_t i = 0; i < taosArrayGetSize(pIdentities); ++i) {
    const SStreamCacheScope* pScope = NULL;
    SStreamCacheScope        scope = {0};
    if (pReq->isMultiGroupCalc) {
      const SStreamReadScopeBinding* pBinding = taosArrayGet(pIdentities, i);
      if (pBinding != NULL) {
        pScope = &pBinding->scope;
      }
    } else {
      const SStreamAncestorParamContext* pParam = taosArrayGet(pIdentities, i);
      if (pParam != NULL) {
        scope.gid = pParam->leafIdentity.gid;
        scope.lineage = pParam->leafIdentity.lineage;
        pScope = &scope;
      }
    }

    int32_t code = pScope == NULL ? TSDB_CODE_INVALID_PARA
                                  : stRemoveCalcDataCacheIterForScopeLocked(pTask, pReq->sessionId, pScope);
    if (firstCode == TSDB_CODE_SUCCESS && code != TSDB_CODE_SUCCESS) {
      firstCode = code;
    }
  }
  taosWUnLockLatch(&pTask->calcDataCacheIterLock);
  return firstCode;
}

int32_t stRemoveStreamCacheReadScope(const SStreamCacheReadInfo* pInfo) {
  if (pInfo == NULL || !pInfo->hasCacheScope) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t             code = TSDB_CODE_SUCCESS;
  SStreamTriggerTask* pTask = NULL;
  void*               taskAddr = NULL;
  code = streamAcquireTask(pInfo->taskInfo.streamId, pInfo->taskInfo.taskId, (SStreamTask**)&pTask, &taskAddr);
  if (code == TSDB_CODE_SUCCESS) {
    if (pTask->task.type != STREAM_TRIGGER_TASK) {
      code = TSDB_CODE_STREAM_TASK_NOT_EXIST;
    } else {
      code = stRemoveCalcDataCacheIterForScope(pTask, pInfo->taskInfo.sessionId, &pInfo->cacheScope);
    }
  }
  streamReleaseTask(taskAddr);
  return code;
}

static int32_t readStreamDataCacheScoped(SStreamTriggerTask* pAcquiredTask, int64_t sessionId,
                                         const SStreamCacheScope* pScope, TSKEY start, TSKEY end, SSDataBlock** ppBlock,
                                         bool reset, bool* finished) {
  int32_t   code = TSDB_CODE_SUCCESS;
  int32_t   lino = 0;
  SHashObj* pCalcDataCacheIters = NULL;
  int64_t   streamId = pAcquiredTask->task.streamId;
  void*     pKey = NULL;
  int32_t   keyLen = 0;
  bool      removeEntry = false;
  bool      iterLockHeld = false;

  taosWLockLatch(&pAcquiredTask->calcDataCacheIterLock);
  iterLockHeld = true;
  pCalcDataCacheIters = stGetCalcDataCacheIterMap(pAcquiredTask, sessionId);
  if (pCalcDataCacheIters == NULL) {
    stsError("sessionId %" PRId64 " not found in task %" PRId64, sessionId, pAcquiredTask->task.taskId);
    code = TSDB_CODE_INTERNAL_ERROR;
    lino = __LINE__;
    goto _end;
  }

  if (reset) {
    code = stRemoveCalcDataCacheIterForScopeLocked(pAcquiredTask, sessionId, pScope);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  code = stBuildCacheIteratorKey(pScope, &pKey, &keyLen);
  QUERY_CHECK_CODE(code, lino, _end);
  void** px = taosHashGet(pCalcDataCacheIters, pKey, keyLen);
  if (px == NULL) {
    void* pIter = NULL;
    code = taosHashPut(pCalcDataCacheIters, pKey, keyLen, &pIter, POINTER_BYTES);
    QUERY_CHECK_CODE(code, lino, _end);
    px = taosHashGet(pCalcDataCacheIters, pKey, keyLen);
    QUERY_CHECK_NULL(px, code, lino, _end, TSDB_CODE_INVALID_PARA);
  }
  if (*px == NULL) {
    SStreamDataCacheLease* pLease = NULL;
    void*                  pCache = NULL;
    code = acquireStreamDataCacheLease(pAcquiredTask->task.streamId, pAcquiredTask->task.taskId, sessionId, &pLease,
                                       &pCache);
    QUERY_CHECK_CODE(code, lino, _end);
    code = getStreamDataCacheScoped(pCache, pScope, start, end, px);
    if (code != TSDB_CODE_SUCCESS || *px == NULL) {
      releaseStreamDataCacheLease(&pLease);
      QUERY_CHECK_CODE(code, lino, _end);
    } else {
      ((SResultIter*)*px)->pLease = pLease;
    }
  }
  if (*px != NULL) {
    code = getNextStreamDataCache(px, ppBlock);
    QUERY_CHECK_CODE(code, lino, _end);
  }
  *finished = *px == NULL;
  removeEntry = *finished;

_end:
  if (removeEntry || code != TSDB_CODE_SUCCESS) {
    int32_t removeCode = stRemoveCalcDataCacheIterForScopeLocked(pAcquiredTask, sessionId, pScope);
    if (code == TSDB_CODE_SUCCESS && removeCode != TSDB_CODE_SUCCESS) {
      code = removeCode;
    }
  }
  taosMemoryFree(pKey);
  if (iterLockHeld) {
    taosWUnLockLatch(&pAcquiredTask->calcDataCacheIterLock);
  }
  return code;
}

static int32_t readStreamDataCacheLegacy(SStreamTriggerTask* pTask, int64_t sessionId, int64_t gid, TSKEY start,
                                         TSKEY end, const char* eventConditionPath, SSDataBlock** ppBlock, bool reset,
                                         bool* finished) {
  int32_t   code = TSDB_CODE_SUCCESS;
  SHashObj* pCalcDataCacheIters = NULL;
  void*     pCalcDataCache = NULL;
  bool      removeEntry = false;
  int64_t   streamId = pTask->task.streamId;

  if (pTask->pRealtimeContext != NULL && pTask->pRealtimeContext->sessionId == sessionId) {
    pCalcDataCacheIters = pTask->pRealtimeContext->pCalcDataCacheIters;
    pCalcDataCache = pTask->pRealtimeContext->pCalcDataCache;
  } else if (pTask->pHistoryContext != NULL && pTask->pHistoryContext->sessionId == sessionId) {
    pCalcDataCacheIters = pTask->pHistoryContext->pCalcDataCacheIters;
    pCalcDataCache = pTask->pHistoryContext->pCalcDataCache;
  } else {
    stsError("sessionId %" PRId64 " not found in task %" PRId64, sessionId, pTask->task.taskId);
    return TSDB_CODE_INTERNAL_ERROR;
  }
  if (pCalcDataCacheIters == NULL || pCalcDataCache == NULL) {
    return TSDB_CODE_INTERNAL_ERROR;
  }

  SStreamDataCacheIterKey key = {.groupId = gid, .start = start, .end = end};
  if (eventConditionPath != NULL) {
    tstrncpy(key.eventConditionPath, eventConditionPath, sizeof(key.eventConditionPath));
  }

  if (reset) {
    code = taosHashRemove(pCalcDataCacheIters, &key, sizeof(key));
    if (code == TSDB_CODE_INVALID_PARA || code == TSDB_CODE_NOT_FOUND) {
      code = TSDB_CODE_SUCCESS;
    }
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  void** px = taosHashGet(pCalcDataCacheIters, &key, sizeof(key));
  if (px == NULL) {
    void* pIter = NULL;
    code = taosHashPut(pCalcDataCacheIters, &key, sizeof(key), &pIter, POINTER_BYTES);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    px = taosHashGet(pCalcDataCacheIters, &key, sizeof(key));
    if (px == NULL) {
      code = TSDB_CODE_INVALID_PARA;
      removeEntry = true;
      goto _end;
    }
  }

  if (*px == NULL) {
    if (pTask->pRealtimeContext != NULL && sessionId == pTask->pRealtimeContext->sessionId &&
        pTask->pRealtimeContext->pPeriod != NULL) {
      code = getStreamDataCacheSnapshot(pCalcDataCache, gid, start, end, px);
    } else {
      code = getStreamDataCache(pCalcDataCache, gid, start, end, px);
    }
    if (code != TSDB_CODE_SUCCESS) {
      removeEntry = true;
      goto _end;
    }
    if (*px != NULL && pTask->triggerType == STREAM_TRIGGER_EVENT && pTask->pEventTree != NULL) {
      ((SResultIter*)*px)->exactWindow = true;
      tstrncpy(((SResultIter*)*px)->eventConditionPath, key.eventConditionPath,
               sizeof(((SResultIter*)*px)->eventConditionPath));
    }
  }
  if (*px != NULL) {
    code = getNextStreamDataCache(px, ppBlock);
    if (code != TSDB_CODE_SUCCESS) {
      removeEntry = true;
      goto _end;
    }
  }
  *finished = *px == NULL;
  removeEntry = *finished;

_end:
  if (removeEntry) {
    int32_t removeCode = taosHashRemove(pCalcDataCacheIters, &key, sizeof(key));
    if (removeCode == TSDB_CODE_INVALID_PARA || removeCode == TSDB_CODE_NOT_FOUND) {
      removeCode = TSDB_CODE_SUCCESS;
    }
    if (code == TSDB_CODE_SUCCESS && removeCode != TSDB_CODE_SUCCESS) {
      code = removeCode;
    }
  }
  return code;
}

int32_t readStreamDataCache(SStreamCacheReadInfo* pInfo, bool* finished) {
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  SStreamTriggerTask* pTask = NULL;
  void*               taskAddr = NULL;
  int64_t             streamId = pInfo == NULL ? 0 : pInfo->taskInfo.streamId;

  if (pInfo == NULL || finished == NULL || pInfo->pBlock != NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *finished = false;

  code = streamAcquireTask(pInfo->taskInfo.streamId, pInfo->taskInfo.taskId, (SStreamTask**)&pTask, &taskAddr);
  QUERY_CHECK_CODE(code, lino, _end);

  QUERY_CHECK_CONDITION(pTask->task.type == STREAM_TRIGGER_TASK, code, lino, _end, TSDB_CODE_STREAM_TASK_NOT_EXIST);
  const bool requiresContextPolicy = BIT_FLAG_TEST_MASK(pTask->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN);
  QUERY_CHECK_CONDITION(!requiresContextPolicy || pInfo->pRuntime != NULL, code, lino, _end, TSDB_CODE_INVALID_PARA);
  const SStreamContextPolicy* pContextPolicy =
      pInfo->pRuntime == NULL ? pInfo->pContextPolicy : pInfo->pRuntime->pContextPolicy;
  const SStreamAncestorContext* pAncestorContext =
      pInfo->pRuntime == NULL ? pInfo->pAncestorContext : pInfo->pRuntime->pAncestorContext;
  code = tAdmitStreamContext(pContextPolicy, pAncestorContext, requiresContextPolicy);
  QUERY_CHECK_CODE(code, lino, _end);
  if (pInfo->pRuntime != NULL) {
    QUERY_CHECK_CONDITION(pInfo->gid == pInfo->pRuntime->groupId, code, lino, _end, TSDB_CODE_INVALID_PARA);
  }

  TSKEY start = pInfo->start;
  TSKEY end = pInfo->end;
  stAdjustCacheReadRange((SStreamTriggerTask*)pTask, &start, &end);

  if (!requiresContextPolicy) {
    code = readStreamDataCacheLegacy(pTask, pInfo->taskInfo.sessionId, pInfo->gid, start, end,
                                     pInfo->eventConditionPath, &pInfo->pBlock, pInfo->reset, finished);
    QUERY_CHECK_CODE(code, lino, _end);
    goto _end;
  }

  code = stBindStreamCacheReadScopeForTask(pInfo->pRuntime, true, pTask->task.nodeId, pInfo);
  QUERY_CHECK_CODE(code, lino, _end);
  QUERY_CHECK_CONDITION(pInfo->cacheScope.gid == pInfo->gid, code, lino, _end, TSDB_CODE_INVALID_PARA);
  code = readStreamDataCacheScoped(pTask, pInfo->taskInfo.sessionId, &pInfo->cacheScope, start, end, &pInfo->pBlock,
                                   pInfo->reset, finished);
  QUERY_CHECK_CODE(code, lino, _end);

_end:

  streamReleaseTask(taskAddr);

  if (code != TSDB_CODE_SUCCESS) {
    stsError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

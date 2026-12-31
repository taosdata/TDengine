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

#include "mndDb.h"
#include "mndSnode.h"
#include "mndStb.h"
#include "mndShow.h"
#include "mndStream.h"
#include "mndStreamRecalc.h"
#include "mndTrans.h"
#include "mndVgroup.h"
#include "taoserror.h"
#include "tmisce.h"

bool mstWaitLock(SRWLatch* pLock, bool readLock) {
  if (readLock) {
    while (taosRTryLockLatch(pLock)) {
      taosMsleep(1);
    }

    return true;
  }

  taosWWaitLockLatch(pLock);

  return true;
}

int32_t mstSetExtraErrMsg(char** ppMsg, const char* msg) {
  taosMemoryFreeClear(*ppMsg);
  if (msg == NULL || msg[0] == '\0') {
    return TSDB_CODE_SUCCESS;
  }

  *ppMsg = taosStrdup(msg);
  return *ppMsg == NULL ? terrno : TSDB_CODE_SUCCESS;
}

static void    mstFreeRecalcDetail(void* param);
static int32_t mstCloneRecalcDetails(const SArray* pSrc, SArray** ppDst);

static void mstClearTaskMetricsImpl(SStmTaskStatus* pStatus) {
  taosArrayDestroy(pStatus->metrics.pRecalculates);
  taosArrayDestroyEx(pStatus->metrics.pRecalcDetails, mstFreeRecalcDetail);
  memset(&pStatus->metrics, 0, sizeof(pStatus->metrics));
  pStatus->metricsValid = false;
}

static void mstFreeTriggerRuntimeStatus(SSTriggerRuntimeStatus* pTrigger);

static bool mstRecalcStatusTerminal(EStreamRecalcStatus status) {
  return status == STREAM_RECALC_STATUS_FINISHED || status == STREAM_RECALC_STATUS_FAILED;
}

static int32_t mstFindRecalcRecord(const SArray* pRecords, int64_t recalcId) {
  for (int32_t i = 0; i < taosArrayGetSize(pRecords); ++i) {
    const SStmRecalcRecord* pRecord = taosArrayGet(pRecords, i);
    if (pRecord->snapshot.recalcId == recalcId) return i;
  }
  return -1;
}

static bool mstRecalcRecordCoordinatorOwned(const SStmRecalcRecord* pRecord) { return pRecord->requestTimeMs > 0; }

static void mstClearTaskRecalcRecordsLocked(SStmStatus* status) {
  SArray* pRecords = status->recalcRecords;
  for (int32_t i = taosArrayGetSize(pRecords) - 1; i >= 0; --i) {
    const SStmRecalcRecord* pRecord = taosArrayGet(pRecords, i);
    if (!mstRecalcRecordCoordinatorOwned(pRecord)) {
      taosArrayRemove(pRecords, i);
      ++status->recalcRestoreVersion;
    }
  }
}

typedef struct SStmTerminalRef {
  int32_t index;
  int64_t terminalObservedAtMs;
  int64_t recalcId;
} SStmTerminalRef;

static int32_t mstCompareTerminalRef(const void* pLeft, const void* pRight) {
  const SStmTerminalRef* pLhs = pLeft;
  const SStmTerminalRef* pRhs = pRight;
  if (pLhs->terminalObservedAtMs != pRhs->terminalObservedAtMs) {
    return pLhs->terminalObservedAtMs < pRhs->terminalObservedAtMs ? -1 : 1;
  }
  if (pLhs->recalcId == pRhs->recalcId) return 0;
  return pLhs->recalcId < pRhs->recalcId ? -1 : 1;
}

static int32_t mstCompareTerminalRefIndexDescending(const void* pLeft, const void* pRight) {
  const SStmTerminalRef* pLhs = pLeft;
  const SStmTerminalRef* pRhs = pRight;
  if (pLhs->index == pRhs->index) return 0;
  return pLhs->index > pRhs->index ? -1 : 1;
}

static bool mstRecalcRecordRetainedTerminal(const SStmRecalcRecord* pRecord) {
  return pRecord->visible && !pRecord->hidden && !pRecord->terminalPersisting && pRecord->terminalObservedAtMs > 0 &&
         mstRecalcStatusTerminal(pRecord->snapshot.status);
}

int32_t mstPruneRecalcRecordsLocked(SArray* pRecords, int64_t nowMs) {
  for (int32_t i = taosArrayGetSize(pRecords) - 1; i >= 0; --i) {
    const SStmRecalcRecord* pRecord = taosArrayGet(pRecords, i);
    if (mstRecalcRecordRetainedTerminal(pRecord) && nowMs >= pRecord->terminalObservedAtMs &&
        nowMs - pRecord->terminalObservedAtMs >= 3600000) {
      taosArrayRemove(pRecords, i);
    }
  }

  int32_t terminalCount = 0;
  for (int32_t i = 0; i < taosArrayGetSize(pRecords); ++i) {
    const SStmRecalcRecord* pRecord = taosArrayGet(pRecords, i);
    if (mstRecalcRecordRetainedTerminal(pRecord)) ++terminalCount;
  }
  if (terminalCount <= 100) return TSDB_CODE_SUCCESS;

  int32_t code = TSDB_CODE_SUCCESS;
  SArray* pTerminals = taosArrayInit(terminalCount, sizeof(SStmTerminalRef));
  if (pTerminals == NULL) {
    code = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    goto _exit;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pRecords); ++i) {
    const SStmRecalcRecord* pRecord = taosArrayGet(pRecords, i);
    if (!mstRecalcRecordRetainedTerminal(pRecord)) continue;
    const SStmTerminalRef ref = {
        .index = i,
        .terminalObservedAtMs = pRecord->terminalObservedAtMs,
        .recalcId = pRecord->snapshot.recalcId,
    };
    if (taosArrayPush(pTerminals, &ref) == NULL) {
      code = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
      goto _exit;
    }
  }
  taosArraySort(pTerminals, mstCompareTerminalRef);
  const int32_t pruneCount = terminalCount - 100;
  taosArrayPopTailBatch(pTerminals, terminalCount - pruneCount);
  taosArraySort(pTerminals, mstCompareTerminalRefIndexDescending);
  for (int32_t i = 0; i < pruneCount; ++i) {
    const SStmTerminalRef* pRef = taosArrayGet(pTerminals, i);
    taosArrayRemove(pRecords, pRef->index);
  }

_exit:
  taosArrayDestroy(pTerminals);
  return code;
}

static int32_t mstCloneTaskMetrics(const SStreamTaskMetricsSnapshot* pSource, SStreamTaskMetricsSnapshot* pTarget) {
  *pTarget = *pSource;
  pTarget->pRecalculates = NULL;
  pTarget->pRecalcDetails = NULL;
  if (pSource->pRecalculates != NULL) {
    pTarget->pRecalculates = taosArrayDup(pSource->pRecalculates, NULL);
    if (pTarget->pRecalculates == NULL) {
      return terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  int32_t code = mstCloneRecalcDetails(pSource->pRecalcDetails, &pTarget->pRecalcDetails);
  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroy(pTarget->pRecalculates);
    pTarget->pRecalculates = NULL;
  }
  return code;
}

static void mstFreeRecalcDetail(void* param) {
  SStreamRecalcDetail* pDetail = param;
  if (pDetail == NULL) return;
  taosMemoryFreeClear(pDetail->errorText);
}

static int32_t mstCloneRecalcDetails(const SArray* pSrc, SArray** ppDst) {
  *ppDst = NULL;
  if (pSrc == NULL) return TSDB_CODE_SUCCESS;
  SArray* pDst = taosArrayInit(taosArrayGetSize(pSrc), sizeof(SStreamRecalcDetail));
  if (pDst == NULL) return terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
  for (size_t i = 0; i < taosArrayGetSize(pSrc); ++i) {
    const SStreamRecalcDetail* pSrcDetail = taosArrayGet(pSrc, i);
    SStreamRecalcDetail        detail = *pSrcDetail;
    detail.errorText = pSrcDetail->errorText == NULL ? NULL : taosStrdup(pSrcDetail->errorText);
    if ((pSrcDetail->errorText != NULL && detail.errorText == NULL) || taosArrayPush(pDst, &detail) == NULL) {
      taosMemoryFreeClear(detail.errorText);
      taosArrayDestroyEx(pDst, mstFreeRecalcDetail);
      return terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  *ppDst = pDst;
  return TSDB_CODE_SUCCESS;
}

void mstInvalidateTaskMetrics(SStmTaskStatus* pStatus) {
  if (pStatus == NULL) {
    return;
  }

  (void)mstWaitLock(&pStatus->detailStatusLock, false);
  pStatus->metricsValid = false;
  taosWUnLockLatch(&pStatus->detailStatusLock);
}

void mstClearTaskMetrics(SStmTaskStatus* pStatus) {
  if (pStatus == NULL) {
    return;
  }

  (void)mstWaitLock(&pStatus->detailStatusLock, false);
  mstClearTaskMetricsImpl(pStatus);
  taosWUnLockLatch(&pStatus->detailStatusLock);
}

int64_t mstBumpTaskSeriousId(SStmTaskStatus* pStatus) {
  SStmStatus* pStream = pStatus != NULL && pStatus->type == STREAM_TRIGGER_TASK ? pStatus->pStream : NULL;
  if (pStream != NULL) taosWLockLatch(&pStream->userRecalcLock);
  (void)mstWaitLock(&pStatus->detailStatusLock, false);
  int64_t seriousId = atomic_add_fetch_64(&pStatus->id.seriousId, 1);
  mstClearTaskMetricsImpl(pStatus);
  if (pStream != NULL) {
    mstFreeTriggerRuntimeStatus(pStatus->detailStatus);
    pStatus->detailStatus = NULL;
    mstClearTaskRecalcRecordsLocked(pStream);
  }
  taosWUnLockLatch(&pStatus->detailStatusLock);
  if (pStream != NULL) taosWUnLockLatch(&pStream->userRecalcLock);
  return seriousId;
}

int32_t mstCopyTaskMetrics(SStmTaskStatus* pStatus, const SStreamTaskMetricsSnapshot* pMetrics) {
  if (pStatus == NULL || pMetrics == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SStreamTaskMetricsSnapshot metrics = {0};
  int32_t                    code = mstCloneTaskMetrics(pMetrics, &metrics);
  if (code != TSDB_CODE_SUCCESS) return code;

  (void)mstWaitLock(&pStatus->detailStatusLock, false);
  const uint64_t recalcCapability = pStatus->metrics.applicableMask & STREAM_METRIC_RECALCULATES;
  mstClearTaskMetricsImpl(pStatus);
  metrics.applicableMask |= recalcCapability;
  pStatus->metrics = metrics;
  pStatus->metricsValid = true;
  taosWUnLockLatch(&pStatus->detailStatusLock);
  return TSDB_CODE_SUCCESS;
}

int32_t mstApplyTaskMetrics(SStmTaskStatus* pStatus, int32_t expectedIndex, int64_t expectedStreamId,
                            const SStreamTaskMetricsEntry* pEntry) {
  if (pStatus == NULL || pEntry == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (pEntry->decodeCode != TSDB_CODE_SUCCESS || pEntry->taskStatusIndex != expectedIndex ||
      pEntry->streamId != expectedStreamId || pEntry->taskId != pStatus->id.taskId ||
      pEntry->seriousId != pStatus->id.seriousId) {
    return TSDB_CODE_INVALID_MSG;
  }

  return mstCopyTaskMetrics(pStatus, &pEntry->snapshot);
}

static void mstReadTaskMetrics(SStmTaskStatus* pTask, bool* pValid, SStreamTaskMetricsSnapshot* pMetrics) {
  (void)mstWaitLock(&pTask->detailStatusLock, true);
  *pValid = pTask->metricsValid;
  *pMetrics = pTask->metrics;
  taosRUnLockLatch(&pTask->detailStatusLock);
}

static void mstReadHistoryProgress(const SStmStatus* pStatus, SStreamMetricView* pView) {
  SStmTaskStatus* pTask = pStatus->triggerTask;
  if (pTask == NULL) return;

  (void)mstWaitLock(&pTask->detailStatusLock, true);
  const bool typedApplicable = (pTask->metrics.applicableMask & STREAM_METRIC_HISTORY_PROGRESS) != 0;
  if (typedApplicable) {
    pView->historyProgressValid = pTask->metricsValid &&
                                  (pTask->metrics.validMask & STREAM_METRIC_HISTORY_PROGRESS) != 0 &&
                                  pTask->metrics.historyProgressValid && pTask->metrics.historyProgressPct >= 0 &&
                                  pTask->metrics.historyProgressPct <= 100;
    if (pView->historyProgressValid) pView->historyProgressPct = pTask->metrics.historyProgressPct;
  } else if (pStatus->pCreate != NULL && pStatus->pCreate->fillHistory && pTask->detailStatus != NULL) {
    const SSTriggerRuntimeStatus* pLegacy = pTask->detailStatus;
    pView->historyProgressValid = pLegacy->histroyProgress >= 0 && pLegacy->histroyProgress <= 100;
    if (pView->historyProgressValid) pView->historyProgressPct = pLegacy->histroyProgress;
  }
  taosRUnLockLatch(&pTask->detailStatusLock);
}

int32_t mstBuildStreamMetricView(const SStmStatus* pStatus, SStreamMetricView* pView) {
  if (pStatus == NULL || pView == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  memset(pView, 0, sizeof(*pView));
  if (pStatus->triggerTask != NULL) {
    bool                       metricsValid = false;
    SStreamTaskMetricsSnapshot metrics = {0};
    mstReadTaskMetrics(pStatus->triggerTask, &metricsValid, &metrics);
    pView->inputRateValid = metricsValid && (metrics.validMask & STREAM_METRIC_LOGICAL_INPUT) != 0;
    if (pView->inputRateValid) {
      pView->inputRowsPerSec1m = (double)metrics.logicalInputRows1m / 60.0;
    }
    pView->realtimeLagValid = metricsValid && (metrics.validMask & STREAM_METRIC_REALTIME_LAG) != 0;
    if (pView->realtimeLagValid) {
      pView->realtimeLagMs = metrics.realtimeLagMs;
    }
    mstReadHistoryProgress(pStatus, pView);
  }

  bool        hasFinalRunner = false;
  bool        outputValid = true;
  bool        latencyValid = true;
  long double outputRows = 0;
  long double latencyUs = 0;
  long double latencySamples = 0;
  for (int32_t deploy = 0; deploy < pStatus->runnerDeploys; ++deploy) {
    SArray*         pRunners = pStatus->runners[deploy];
    SStmTaskStatus* pRunner = pRunners != NULL ? taosArrayGetLast(pRunners) : NULL;
    if (pRunner == NULL || pRunner->type != STREAM_RUNNER_TASK) {
      outputValid = false;
      latencyValid = false;
      continue;
    }

    hasFinalRunner = true;
    bool                       metricsValid = false;
    SStreamTaskMetricsSnapshot metrics = {0};
    mstReadTaskMetrics(pRunner, &metricsValid, &metrics);
    bool windowValid = metricsValid && metrics.windowReady;
    if (windowValid && (metrics.validMask & STREAM_METRIC_DELIVERED_OUTPUT) != 0) {
      outputRows += metrics.deliveredOutputRows1m;
    } else {
      outputValid = false;
    }
    if (windowValid && (metrics.validMask & STREAM_METRIC_RESULT_LATENCY) != 0) {
      latencyUs += metrics.resultLatencyUs1m;
      latencySamples += metrics.resultLatencySamples1m;
    } else {
      latencyValid = false;
    }
  }

  pView->outputRateValid = hasFinalRunner && outputValid;
  if (pView->outputRateValid) {
    pView->outputRowsPerSec1m = (double)(outputRows / 60.0L);
  }
  pView->resultLatencyValid = hasFinalRunner && latencyValid && latencySamples != 0;
  if (pView->resultLatencyValid) {
    pView->resultLatencyAvg1mMs = (double)(latencyUs / latencySamples / 1000.0L);
  }
  return TSDB_CODE_SUCCESS;
}

static void mstFreeTriggerRuntimeStatus(SSTriggerRuntimeStatus* pTrigger) {
  if (pTrigger == NULL) {
    return;
  }

  taosArrayDestroy(pTrigger->userRecalcs);
  pTrigger->userRecalcs = NULL;
  taosMemoryFree(pTrigger);
}

int32_t mstCopyTriggerRuntimeStatus(SStmTaskStatus* pStatus, const SSTriggerRuntimeStatus* pTrigger) {
  if (pStatus == NULL || pTrigger == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  SSTriggerRuntimeStatus* pNew = taosMemoryCalloc(1, sizeof(*pNew));
  if (pNew == NULL) {
    return terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
  }

  *pNew = *pTrigger;
  pNew->userRecalcs = NULL;
  if (pTrigger->userRecalcs != NULL) {
    pNew->userRecalcs = taosArrayDup(pTrigger->userRecalcs, NULL);
    if (pNew->userRecalcs == NULL) {
      int32_t code = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
      mstFreeTriggerRuntimeStatus(pNew);
      return code;
    }
  }

  (void)mstWaitLock(&pStatus->detailStatusLock, false);
  mstFreeTriggerRuntimeStatus(pStatus->detailStatus);
  pStatus->detailStatus = pNew;
  taosWUnLockLatch(&pStatus->detailStatusLock);
  return TSDB_CODE_SUCCESS;
}

void mstDestroySStmTaskStatus(void* param) {
  SStmTaskStatus* pTask = (SStmTaskStatus*)param;
  if (pTask != NULL) {
    SStmStatus* pStream = pTask->type == STREAM_TRIGGER_TASK ? pTask->pStream : NULL;
    if (pStream != NULL) {
      taosWLockLatch(&pStream->userRecalcLock);
      mstClearTaskRecalcRecordsLocked(pStream);
      taosWUnLockLatch(&pStream->userRecalcLock);
    }
    (void)mstWaitLock(&pTask->detailStatusLock, false);
    mstClearTaskMetricsImpl(pTask);
    mstFreeTriggerRuntimeStatus(pTask->detailStatus);
    pTask->detailStatus = NULL;
    taosWUnLockLatch(&pTask->detailStatusLock);
    taosMemoryFreeClear(pTask->extraErrMsg);
  }
}

void mstDestroySStmVgStreamStatus(void* p) { 
  SStmVgStreamStatus* pStatus = (SStmVgStreamStatus*)p;
  taosArrayDestroy(pStatus->trigReaders); 
  taosArrayDestroy(pStatus->calcReaders); 
}

void mstDestroySStmSnodeStreamStatus(void* p) { 
  SStmSnodeStreamStatus* pStatus = (SStmSnodeStreamStatus*)p;
  for (int32_t i = 0; i < MND_STREAM_RUNNER_DEPLOY_NUM; ++i) {
    taosArrayDestroy(pStatus->runners[i]);
    pStatus->runners[i] = NULL;
  }
}


void mstDestroyVgroupStatus(SStmVgroupStatus* pVgStatus) {
  taosHashCleanup(pVgStatus->streamTasks);
  pVgStatus->streamTasks = NULL;
}

void mstDestroySStmTaskToDeployExt(void* param) {
  SStmTaskToDeployExt* pExt = (SStmTaskToDeployExt*)param;
#ifdef TD_ENTERPRISE
  if (pExt->remoteSchema) {
    msmReleaseQueuedSchema(pExt->remoteSchema);
    pExt->remoteSchema = NULL;
  }
#endif
  if (pExt->ownsExtSpec && pExt->deploy.task.type == STREAM_READER_TASK) {
    mstDebug("release dynamic external reader spec from deployment queue");
    tFreeSStreamExtTriggerSpec(pExt->deploy.msg.reader.pExtSpec);
    pExt->deploy.msg.reader.pExtSpec = NULL;
    pExt->deploy.msg.reader.ownsExtSpec = false;
    pExt->ownsExtSpec = false;
  }
  // Published drafts transfer their payload to the live queue. The deployed flag also marks
  // a live entry for removal, so it cannot represent ownership by itself.
  if (pExt->payloadDisowned) {
    return;
  }

  if (pExt->deploy.pNotifyTarget != NULL) {
    mstTrace("release queued stream deploy payload, stream:%" PRId64 ", taskType:%d, deployed:%d",
             pExt->deploy.task.streamId, pExt->deploy.task.type, pExt->deployed);
    streamNotifyPersistTargetClear(pExt->deploy.pNotifyTarget);
    taosMemoryFreeClear(pExt->deploy.pNotifyTarget);
  }

  // A deployed live entry shares the remaining message payload with the encoded response.
  // Only the notification target is owned exclusively by the queue at this point.
  if (pExt->deployed) {
    return;
  }
  
  switch (pExt->deploy.task.type) {
    case STREAM_TRIGGER_TASK:
      taosArrayDestroy(pExt->deploy.msg.trigger.readerList);
      pExt->deploy.msg.trigger.readerList = NULL;
      taosArrayDestroy(pExt->deploy.msg.trigger.runnerList);
      pExt->deploy.msg.trigger.runnerList = NULL;
      taosArrayDestroy(pExt->deploy.msg.trigger.pCalcReadVgIds);
      pExt->deploy.msg.trigger.pCalcReadVgIds = NULL;
      tDestroyStreamWindowPlan(&pExt->deploy.msg.trigger.pWindowPlan);
      tDestroyStreamTimeAlignSpec(&pExt->deploy.msg.trigger.pTimeAlign);
      taosArrayDestroy(pExt->deploy.msg.trigger.triggerSourceColIds);
      pExt->deploy.msg.trigger.triggerSourceColIds = NULL;
      break;
    case STREAM_RUNNER_TASK:
      taosMemoryFreeClear(pExt->deploy.msg.runner.pPlan);
      break;
    case STREAM_READER_TASK:
      if (!pExt->deploy.msg.reader.triggerReader) {
        SStreamReaderDeployFromCalc* pCalcReaderDeploy = &pExt->deploy.msg.reader.msg.calc;
        if (pCalcReaderDeploy->freeScanPlan) {
          taosMemoryFreeClear(pCalcReaderDeploy->calcScanPlan);
        }
      }
      break;
    default:  
      break;
  }
}

void mstDestroyScanAddrList(void* param) {
  if (NULL == param) {
    return;
  }
  SArray* pList = *(SArray**)param;
  taosArrayDestroy(pList);
}

void mstDestroySStmSnodeTasksDeploy(void* param) {
  SStmSnodeTasksDeploy* pSnode = (SStmSnodeTasksDeploy*)param;
  taosArrayDestroyEx(pSnode->triggerList, mstDestroySStmTaskToDeployExt);
  taosArrayDestroyEx(pSnode->runnerList, mstDestroySStmTaskToDeployExt);
  taosArrayDestroyEx(pSnode->calcReaderList, mstDestroySStmTaskToDeployExt);
}

void mstDestroySStmVgTasksToDeploy(void* param) {
  SStmVgTasksToDeploy* pVg = (SStmVgTasksToDeploy*)param;
  taosArrayDestroyEx(pVg->taskList, mstDestroySStmTaskToDeployExt);
}

void mstDestroySStmSnodeStatus(void* param) {
  SStmSnodeStatus* pSnode = (SStmSnodeStatus*)param;
  taosHashCleanup(pSnode->streamTasks);
}

void mstDestroySStmVgroupStatus(void* param) {
  SStmVgroupStatus* pVg = (SStmVgroupStatus*)param;
  taosHashCleanup(pVg->streamTasks);
}

void mstFreeTrigOReaderList(void* param) {
  SArray** ppList = (SArray**)param;
  taosArrayDestroyEx(*ppList, mstDestroySStmTaskStatus);
}

int32_t mstRestoreRunnerDeploy(SStmStatus* pStatus, int32_t deployId) {
  if (NULL == pStatus || pStatus->runnerNum <= 0 || deployId < 0 || deployId >= MND_STREAM_RUNNER_DEPLOY_NUM) {
    return TSDB_CODE_MND_STREAM_INTERNAL_ERROR;
  }

  if (NULL == pStatus->runners[deployId]) {
    pStatus->runners[deployId] = taosArrayInit(pStatus->runnerNum, sizeof(SStmTaskStatus));
    if (NULL == pStatus->runners[deployId]) {
      return terrno;
    }
  }

  pStatus->runnerDeploys = TMAX(pStatus->runnerDeploys, deployId + 1);
  atomic_store_32(&pStatus->runnerReplica, MND_STREAM_RUNNER_REPLICA_UNKNOWN);
  return TSDB_CODE_SUCCESS;
}

bool mstRunnerSnapshotUnknown(const SStmStatus* pStatus) {
  return NULL != pStatus && pStatus->runnerNum > 0 &&
         MND_STREAM_RUNNER_REPLICA_UNKNOWN == atomic_load_32((int32_t*)&pStatus->runnerReplica);
}

bool mstTaskDeployNeedsRunnerSnapshot(const SStmStatus* pStatus, const SStmTaskAction* pAction) {
  if (!mstRunnerSnapshotUnknown(pStatus) || NULL == pAction) {
    return false;
  }

  return STREAM_RUNNER_TASK == pAction->type ||
         (STREAM_READER_TASK == pAction->type && !STREAM_IS_TRIGGER_READER(pAction->flag));
}

EStmRunnerSnapshotClaim mstClaimRunnerSnapshotRedeploy(SStmStatus* pStatus) {
  if (!mstRunnerSnapshotUnknown(pStatus)) {
    return MST_RUNNER_SNAPSHOT_CLAIM_KNOWN;
  }

  if (0 != atomic_val_compare_exchange_8(&pStatus->runnerSnapshotRedeployPending, 0, 1)) {
    return MST_RUNNER_SNAPSHOT_CLAIM_ALREADY_PENDING;
  }

  if (!mstRunnerSnapshotUnknown(pStatus)) {
    atomic_store_8(&pStatus->runnerSnapshotRedeployPending, 0);
    return MST_RUNNER_SNAPSHOT_CLAIM_KNOWN;
  }

  return MST_RUNNER_SNAPSHOT_CLAIM_ACQUIRED;
}

void mstResetSStmStatus(SStmStatus* pStatus) {
  (void)mstWaitLock(&pStatus->resetLock, false);
  taosHashCleanup(pStatus->registrations);
  pStatus->registrations = NULL;

  taosArrayDestroyEx(pStatus->trigReaders, mstDestroySStmTaskStatus);
  pStatus->trigReaders = NULL;
  taosArrayDestroyEx(pStatus->trigOReaders, mstFreeTrigOReaderList);
  pStatus->trigOReaders = NULL;
  tdListFreeP(pStatus->calcReaders, mstDestroySStmTaskStatus);
  pStatus->calcReaders = NULL;
  nodesDestroyList(pStatus->calcSubqueryEndpoints);
  pStatus->calcSubqueryEndpoints = NULL;
  if (pStatus->triggerTask) {
    mstDestroySStmTaskStatus(pStatus->triggerTask);
  }
  taosMemoryFreeClear(pStatus->triggerTask);
  for (int32_t i = 0; i < MND_STREAM_RUNNER_DEPLOY_NUM; ++i) {
    taosArrayDestroyEx(pStatus->runners[i], mstDestroySStmTaskStatus);
    pStatus->runners[i] = NULL;
  }
  pStatus->lastTrigMgmtReqId = 0;
  pStatus->schemaErrMsg[0] = '\0';
#ifdef TD_ENTERPRISE
  taosHashCleanup(pStatus->retiredExtReaders);
  pStatus->retiredExtReaders = NULL;
  msmCancelSchemaBatch(pStatus->pendingSchema);
  pStatus->pendingSchema = NULL;
#endif

  taosWUnLockLatch(&pStatus->resetLock);
}

void mstReleaseDeployInput(SStmDeployInput* input) {
  if (atomic_sub_fetch_32(&input->refs, 1) == 0) {
    taosMemoryFree(input->name);
    tFreeSCMCreateStreamReq(input->create);
    taosMemoryFree(input->create);
    taosMemoryFree(input);
  }
}

void mstDestroySStmStatus(void* param) {
  SStmStatus* pStatus = (SStmStatus*)param;
  taosMemoryFreeClear(pStatus->extraErrMsg);

  mstResetSStmStatus(pStatus);

  mndStreamRecalcCancelPending(pStatus, TSDB_CODE_MND_STREAM_NOT_AVAILABLE);
  taosWLockLatch(&pStatus->userRecalcLock);
  taosArrayDestroy(pStatus->recalcRecords);
  pStatus->recalcRecords = NULL;
  taosWUnLockLatch(&pStatus->userRecalcLock);

  if (pStatus->deployInput) {
    mstReleaseDeployInput(pStatus->deployInput);
    pStatus->deployInput = NULL;
    pStatus->streamName = NULL;
    pStatus->pCreate = NULL;
  } else {
    taosMemoryFreeClear(pStatus->streamName);
    tFreeSCMCreateStreamReq(pStatus->pCreate);
    taosMemoryFreeClear(pStatus->pCreate);
  }
}

void mstDestroySStmAction(void* param) {
  SStmAction* pAction = (SStmAction*)param;

  taosArrayDestroy(pAction->undeploy.taskList);
  taosArrayDestroy(pAction->recalc.recalcList);
}

void mstClearSStmStreamDeploy(SStmStreamDeploy* pDeploy) {
  pDeploy->readerTasks = NULL;
  pDeploy->triggerTask = NULL;
  pDeploy->runnerTasks = NULL;
}

int32_t mstIsStreamDropped(SMnode *pMnode, int64_t streamId, bool* dropped) {
  SSdb   *pSdb = pMnode->pSdb;
  void   *pIter = NULL;
  
  while (1) {
    SStreamObj *pStream = NULL;
    pIter = sdbFetch(pSdb, SDB_STREAM, pIter, (void **)&pStream);
    if (pIter == NULL) break;

    if (pStream->pCreate->streamId == streamId) {
      *dropped = pStream->userDropped ? true : false;
      sdbRelease(pSdb, pStream);
      sdbCancelFetch(pSdb, pIter);
      mstsDebug("stream found, dropped:%d", *dropped);
      return TSDB_CODE_SUCCESS;
    }
    
    sdbRelease(pSdb, pStream);
  }

  *dropped = true;

  return TSDB_CODE_SUCCESS;
}

typedef struct SStmCheckDbInUseCtx {
  bool* dbStream;
  bool* vtableStream;
  bool  ignoreCurrDb;
} SStmCheckDbInUseCtx;

static bool mstChkSetDbInUse(SMnode *pMnode, void *pObj, void *p1, void *p2, void *p3) {
  SStreamObj *pStream = pObj;
  if (atomic_load_8(&pStream->userDropped)) {
    return true;
  }

  SStmCheckDbInUseCtx* pCtx = (SStmCheckDbInUseCtx*)p2;
  // [FIX-198] streamDB may be NULL for legacy/corrupt stream objects persisted in sdb
  // before the required-field check was added. Tolerate it instead of crashing the mnode.
  if (pCtx->ignoreCurrDb && pStream->pCreate->streamDB != NULL &&
      0 == strcmp(pStream->pCreate->streamDB, p1)) {
    return true;
  }
  
  if (pStream->pCreate->triggerDB && 0 == strcmp(pStream->pCreate->triggerDB, p1)) {
    *pCtx->dbStream = true;
    return false;
  }

  int32_t calcDBNum = taosArrayGetSize(pStream->pCreate->calcDB);
  for (int32_t i = 0; i < calcDBNum; ++i) {
    char* calcDB = taosArrayGetP(pStream->pCreate->calcDB, i);
    if (0 == strcmp(calcDB, p1)) {
      *pCtx->dbStream = true;
      return false;
    }
  }

  if (pStream->pCreate->vtableCalc || STREAM_IS_VIRTUAL_TABLE(pStream->pCreate->triggerTblType, pStream->pCreate->flags)) {
    *pCtx->vtableStream = true;
    return true;
  }
  
  return true;
}

void mstCheckDbInUse(SMnode *pMnode, char *dbFName, bool *dbStream, bool *vtableStream, bool ignoreCurrDb) {
  int32_t streamNum = sdbGetSize(pMnode->pSdb, SDB_STREAM);
  if (streamNum <= 0) {
    return;
  }

  SStmCheckDbInUseCtx ctx = {dbStream, vtableStream, ignoreCurrDb};
  sdbTraverse(pMnode->pSdb, SDB_STREAM, mstChkSetDbInUse, dbFName, &ctx, NULL);
}

static void mstShowStreamStatus(char *dst, int8_t status, int32_t bufLen) {
  if (status == STREAM_STATUS_INIT) {
    tstrncpy(dst, "init", bufLen);
  } else if (status == STREAM_STATUS_RUNNING) {
    tstrncpy(dst, "running", bufLen);
  } else if (status == STREAM_STATUS_STOPPED) {
    tstrncpy(dst, "stopped", bufLen);
  } else if (status == STREAM_STATUS_FAILED) {
    tstrncpy(dst, "failed", bufLen);
  }
}

int32_t mstCheckSnodeExists(SMnode *pMnode) {
  SSdb      *pSdb = pMnode->pSdb;
  void      *pIter = NULL;
  SSnodeObj *pObj = NULL;

  while (1) {
    pIter = sdbFetch(pSdb, SDB_SNODE, pIter, (void **)&pObj);
    if (pIter == NULL) {
      break;
    }

    sdbRelease(pSdb, pObj);
    sdbCancelFetch(pSdb, pIter);
    return TSDB_CODE_SUCCESS;
  }

  return TSDB_CODE_SNODE_NOT_DEPLOYED;
}

int32_t mstSetTaskStatusFromMsg(SStmGrpCtx* pCtx, SStmTaskStatus* pTask, SStmTaskStatusMsg* pMsg) {
  pTask->id.taskId = pMsg->taskId;
  pTask->id.deployId = pMsg->deployId;
  pTask->id.seriousId = pMsg->seriousId;
  pTask->id.nodeId = pMsg->nodeId;
  pTask->id.taskIdx = pMsg->taskIdx;

  pTask->type = pMsg->type;
  pTask->flags = pMsg->flags;
  pTask->status = pMsg->status;
  pTask->errCode = pMsg->errorCode;
  pTask->lastUpTs = pCtx->currTs;
  TAOS_CHECK_RETURN(mstSetExtraErrMsg(&pTask->extraErrMsg, pMsg->extraErrMsg));
  TAOS_RETURN(TSDB_CODE_SUCCESS);
}

bool mndStreamActionDequeue(SStmActionQ* queue, SStmQNode** result) {
  taosWLockLatch(&queue->lock);
  SStmQNode* previous = queue->head;
  SStmQNode* node = previous ? previous->next : NULL;
  if (node) {
    queue->head = node;
    if (node->type == STREAM_ACT_DEPLOY_IF_MISSING) {
      int64_t id = node->action.stream.streamId;
      TAOS_UNUSED(taosHashRemove(queue->queuedCreates, &id, sizeof(id)));
    }
    (void)atomic_sub_fetch_64(&queue->qRemainNum, 1);
  }
  taosWUnLockLatch(&queue->lock);
  if (!node) return false;
  taosMemoryFree(previous);
  *result = node;
  return true;
}

int32_t mstEnqueueAction(SStmActionQ* queue, const SStmQNode* action) {
  int32_t code = TSDB_CODE_SUCCESS;
  bool    firstDeploy = action->type == STREAM_ACT_DEPLOY_IF_MISSING;
  taosWLockLatch(&queue->lock);
  if (firstDeploy && taosHashGet(queue->queuedCreates, &action->action.stream.streamId, sizeof(int64_t))) {
    goto _exit;
  }
  SStmQNode* node = taosMemoryMalloc(sizeof(*node));
  if (!node) {
    code = terrno;
    goto _exit;
  }
  if (firstDeploy) {
    code = taosHashPut(queue->queuedCreates, &action->action.stream.streamId, sizeof(int64_t), NULL, 0);
    if (code) {
      taosMemoryFree(node);
      goto _exit;
    }
  }
  *node = *action;
  queue->tail->next = node;
  queue->tail = node;
  (void)atomic_add_fetch_64(&queue->qRemainNum, 1);
_exit:
  taosWUnLockLatch(&queue->lock);
  return code;
}

char* mstGetStreamActionString(int32_t action) {
  switch (action) {
    case STREAM_ACT_DEPLOY:
      return "DEPLOY";
    case STREAM_ACT_DEPLOY_IF_MISSING:
      return "DEPLOY IF MISSING";
    case STREAM_ACT_UNDEPLOY:
      return "UNDEPLOY";
    case STREAM_ACT_START:
      return "START";
    case STREAM_ACT_UPDATE_TRIGGER:
      return "UPDATE TRIGGER";
    case STREAM_ACT_RECALC:
      return "USER RECALC";
    default:
      break;
  }

  return "UNKNOWN";
}

static int32_t mstPostStreamActionImpl(SStmActionQ* actionQ, int64_t streamId, char* streamName, void* param,
                                       bool userAction, int32_t action, bool runnerSnapshotRedeployOwner,
                                       int8_t retryStopped, int64_t retryVersion) {
  SStmQNode node = {.type = action, .streamAct = true};
  node.action.stream.streamId = streamId;
  tstrncpy(node.action.stream.streamName, streamName, sizeof(node.action.stream.streamName));
  node.action.stream.userAction = userAction;
  node.action.stream.retryStopped = retryStopped;
  node.action.stream.retryVersion = retryVersion;
  node.action.stream.runnerSnapshotRedeployOwner = runnerSnapshotRedeployOwner;
  node.action.stream.actionParam = param;
  int32_t code = mstEnqueueAction(actionQ, &node);
  if (code) {
    taosMemoryFreeClear(param);
    mstsError("could not enqueue stream action %s: %s", mstGetStreamActionString(action), tstrerror(code));
  }
  return code;
}

int32_t mstPostStreamCreate(int64_t streamId, char* streamName) {
  taosRLockLatch(&mStreamMgmt.runtimeLock);
  int32_t code = TSDB_CODE_MND_STREAM_NOT_AVAILABLE;
  if (atomic_load_8(&mStreamMgmt.active) && mStreamMgmt.actionQ) {
    code = mstPostStreamAction(mStreamMgmt.actionQ, streamId, streamName, NULL, true, STREAM_ACT_DEPLOY_IF_MISSING);
  }
  taosRUnLockLatch(&mStreamMgmt.runtimeLock);
  return code;
}

int32_t mstPostStreamAction(SStmActionQ* actionQ, int64_t streamId, char* streamName, void* param, bool userAction,
                            int32_t action) {
  return mstPostStreamActionImpl(actionQ, streamId, streamName, param, userAction, action, false, 0, 0);
}

// Health owns runtimeLock exclusively. Keep one pending retry per stream until the drainer claims it.
int32_t mstPostStreamRetry(SStmActionQ* queue, int64_t id, SStmStatus* status, int8_t stopped) {
  if (status->retryQueued) return TSDB_CODE_SUCCESS;
  int32_t code = mstPostStreamActionImpl(queue, id, status->streamName, NULL, false, STREAM_ACT_DEPLOY, false, stopped,
                                         atomic_load_64(&status->buildVersion));
  if (!code) status->retryQueued = true;
  return code;
}

int32_t mstPostRunnerSnapshotRedeploy(SStmActionQ* actionQ, int64_t streamId, SStmStatus* pStatus) {
  if (NULL == actionQ || NULL == pStatus || NULL == pStatus->streamName) {
    return TSDB_CODE_MND_STREAM_INTERNAL_ERROR;
  }

  if (atomic_load_64(&pStatus->deferredTaskId) ||
      MST_RUNNER_SNAPSHOT_CLAIM_ACQUIRED != mstClaimRunnerSnapshotRedeploy(pStatus)) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t code =
      mstPostStreamActionImpl(actionQ, streamId, pStatus->streamName, NULL, false, STREAM_ACT_DEPLOY, true, 0, 0);
  if (code) {
    atomic_store_8(&pStatus->runnerSnapshotRedeployPending, 0);
  }
  return code;
}

int32_t mstPostTaskAction(SStmActionQ* actionQ, SStmTaskAction* pAction, int32_t action) {
  SStmQNode node = {.type = action};
  node.action.task = *pAction;
  int32_t code = mstEnqueueAction(actionQ, &node);
  if (code) {
    mstError("stream %" PRIx64 " could not enqueue task %" PRIx64 ": %s", pAction->streamId, pAction->id.taskId,
             tstrerror(code));
  } else {
    mstDebug("stream %" PRIx64 " task action %s posted enqueue, taskId:0x%" PRIx64 " nodeId:%d, qRemainNum:%" PRIu64,
             pAction->streamId, mstGetStreamActionString(action), pAction->id.taskId, pAction->id.nodeId,
             atomic_load_64(&actionQ->qRemainNum));
  }
  return code;
}

void mstDestroyDbVgroupsHash(SSHashObj *pDbVgs) {
  int32_t iter = 0;
  SDBVgHashInfo* pVg = NULL;
  void* p = NULL;
  while (NULL != (p = tSimpleHashIterate(pDbVgs, p, &iter))) {
    pVg = (SDBVgHashInfo*)p;
    taosArrayDestroy(pVg->vgArray);
  }
  
  tSimpleHashCleanup(pDbVgs);
}


int32_t mstBuildDBVgroupsMap(SMnode* pMnode, SSHashObj** ppRes) {
  void*   pIter = NULL;
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SArray* pTarget = NULL;
  SArray* pNew = NULL;
  SDbObj* pDb = NULL;
  SDBVgHashInfo dbInfo = {0}, *pDbInfo = NULL;
  SVgObj* pVgroup = NULL;

  SSHashObj* pDbVgroup = tSimpleHashInit(20, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  TSDB_CHECK_NULL(pDbVgroup, code, lino, _exit, terrno);

  while (1) {
    pIter = sdbFetch(pMnode->pSdb, SDB_VGROUP, pIter, (void**)&pVgroup);
    if (pIter == NULL) {
      break;
    }

    pDbInfo = (SDBVgHashInfo*)tSimpleHashGet(pDbVgroup, pVgroup->dbName, strlen(pVgroup->dbName) + 1);
    if (NULL == pDbInfo) {
      pNew = taosArrayInit(20, sizeof(SVGroupHashInfo));
      if (NULL == pNew) {
        sdbRelease(pMnode->pSdb, pVgroup);
        sdbCancelFetch(pMnode->pSdb, pIter);
        pVgroup = NULL;
        TSDB_CHECK_NULL(pNew, code, lino, _exit, terrno);
      }
      
      pDb = mndAcquireDb(pMnode, pVgroup->dbName);
      if (NULL == pDb) {
        sdbRelease(pMnode->pSdb, pVgroup);
        sdbCancelFetch(pMnode->pSdb, pIter);      
        pVgroup = NULL;
        TSDB_CHECK_NULL(pDb, code, lino, _exit, terrno);
      }
      dbInfo.vgSorted = false;
      dbInfo.hashMethod = pDb->cfg.hashMethod;
      dbInfo.hashPrefix = pDb->cfg.hashPrefix;
      dbInfo.hashSuffix = pDb->cfg.hashSuffix;
      dbInfo.vgArray = pNew;
      
      mndReleaseDb(pMnode, pDb);

      pTarget = pNew;
    } else {
      pTarget = pDbInfo->vgArray;
    }

    SVGroupHashInfo vgInfo = {.vgId = pVgroup->vgId, .hashBegin = pVgroup->hashBegin, .hashEnd = pVgroup->hashEnd};
    if (NULL == taosArrayPush(pTarget, &vgInfo)) {
      sdbRelease(pMnode->pSdb, pVgroup);
      sdbCancelFetch(pMnode->pSdb, pIter);      
      pVgroup = NULL;
      TSDB_CHECK_NULL(NULL, code, lino, _exit, terrno);
    }

    if (NULL == pDbInfo) {
      code = tSimpleHashPut(pDbVgroup, pVgroup->dbName, strlen(pVgroup->dbName) + 1, &dbInfo, sizeof(dbInfo));
      if (code) {
        sdbRelease(pMnode->pSdb, pVgroup);
        sdbCancelFetch(pMnode->pSdb, pIter);      
        pVgroup = NULL;
        TAOS_CHECK_EXIT(code);
      }
      pNew = NULL;
    }

    sdbRelease(pMnode->pSdb, pVgroup);
    pVgroup = NULL;
  }

  *ppRes = pDbVgroup;
  
_exit:

  taosArrayDestroy(pNew);

  if (code) {
    mstError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  }

  return code;
}

int mstDbVgInfoComp(const void* lp, const void* rp) {
  SVGroupHashInfo* pLeft = (SVGroupHashInfo*)lp;
  SVGroupHashInfo* pRight = (SVGroupHashInfo*)rp;
  if (pLeft->hashBegin < pRight->hashBegin) {
    return -1;
  } else if (pLeft->hashBegin > pRight->hashBegin) {
    return 1;
  }

  return 0;
}

int32_t mstTableHashValueComp(void const* lp, void const* rp) {
  uint32_t*    key = (uint32_t*)lp;
  SVgroupInfo* pVg = (SVgroupInfo*)rp;

  if (*key < pVg->hashBegin) {
    return -1;
  } else if (*key > pVg->hashEnd) {
    return 1;
  }

  return 0;
}


int32_t mstGetTableVgId(SSHashObj* pDbVgroups, char* dbFName, char *tbName, int32_t* vgId) {
  int32_t code = 0;
  int32_t lino = 0;
  SVgroupInfo* vgInfo = NULL;
  char         tbFullName[TSDB_TABLE_FNAME_LEN];

  SDBVgHashInfo* dbInfo = (SDBVgHashInfo*)tSimpleHashGet(pDbVgroups, dbFName, strlen(dbFName) + 1);
  if (NULL == dbInfo) {
    mstError("db %s does not exist", dbFName);
    TAOS_CHECK_EXIT(TSDB_CODE_MND_DB_NOT_EXIST);
  }
  
  (void)snprintf(tbFullName, sizeof(tbFullName), "%s.%s", dbFName, tbName);
  uint32_t hashValue = taosGetTbHashVal(tbFullName, (uint32_t)strlen(tbFullName), dbInfo->hashMethod,
                                        dbInfo->hashPrefix, dbInfo->hashSuffix);

  if (!dbInfo->vgSorted) {
    taosArraySort(dbInfo->vgArray, mstDbVgInfoComp);
    dbInfo->vgSorted = true;
  }

  vgInfo = taosArraySearch(dbInfo->vgArray, &hashValue, mstTableHashValueComp, TD_EQ);
  if (NULL == vgInfo) {
    mstError("no hash range found for hash value [%u], dbFName:%s, numOfVgId:%d", hashValue, dbFName,
             (int32_t)taosArrayGetSize(dbInfo->vgArray));
    TAOS_CHECK_EXIT(TSDB_CODE_MND_STREAM_INTERNAL_ERROR);
  }

  *vgId = vgInfo->vgId;

_exit:

  if (code) {
    mstError("%s failed at line %d, error:%s", __FUNCTION__, lino, tstrerror(code));
  }

  return code;
}


void mstLogSStreamObj(char* tips, SStreamObj* p) {
  if (!(stDebugFlag & DEBUG_DEBUG)) {
    return;
  }
  
  if (NULL == p) {
    mstDebug("%s: stream is NULL", tips);
    return;
  }

  mstDebug("%s: stream obj", tips);
  mstDebug("name:%s mainSnodeId:%d userDropped:%d userStopped:%d createTime:%" PRId64 " updateTime:%" PRId64,
      p->name, p->mainSnodeId, p->userDropped, p->userStopped, p->createTime, p->updateTime);

  SCMCreateStreamReq* q = p->pCreate;
  if (NULL == q) {
    mstDebug("stream pCreate is NULL");
    return;
  }

  int64_t streamId = q->streamId;
  int32_t calcDBNum = taosArrayGetSize(q->calcDB);
  int32_t calcScanNum = taosArrayGetSize(q->calcScanPlanList);
  int32_t notifyUrlNum = taosArrayGetSize(q->pNotifyAddrUrls);
  int32_t outColNum = taosArrayGetSize(q->outCols);
  int32_t outTagNum = taosArrayGetSize(q->outTags);
  int32_t forceOutColNum = taosArrayGetSize(q->forceOutCols);

  mstsDebugL("create_info: name:%s sql:%s streamDB:%s triggerDB:%s outDB:%s calcDBNum:%d triggerTblName:%s outTblName:%s "
      "igExists:%d triggerType:%d igDisorder:%d deleteReCalc:%d deleteOutTbl:%d fillHistory:%d fillHistroyFirst:%d "
      "calcNotifyOnly:%d lowLatencyCalc:%d igNoDataTrigger:%d enableMultiGroupCalc:%d notifyUrlNum:%d notifyEventTypes:%d addOptions:%d notifyHistory:%d "
      "outColsNum:%d outTagsNum:%d maxDelay:%" PRId64 " fillHistoryStartTs:%" PRId64 " watermark:%" PRId64 " expiredTime:%" PRId64 " "
      "triggerTblType:%d triggerTblUid:%" PRIx64 " triggerTblSuid:%" PRIx64 " vtableCalc:%d outTblType:%d outStbExists:%d outStbUid:%" PRIu64 " outStbSversion:%d "
      "eventTypes:0x%" PRIx64 " flags:0x%" PRIx64 " tsmaId:0x%" PRIx64 " placeHolderBitmap:0x%" PRIx64 " calcTsSlotId:%d triTsSlotId:%d calcPkSlotId:%d triPkSlotId:%d "
      "triggerTblVgId:%d outTblVgId:%d calcScanPlanNum:%d forceOutCols:%d idleTimeoutMs:%" PRId64,
      q->name, q->sql, q->streamDB, q->triggerDB, q->outDB, calcDBNum, q->triggerTblName, q->outTblName,
      q->igExists, q->triggerType, q->igDisorder, q->deleteReCalc, q->deleteOutTbl, q->fillHistory, q->fillHistoryFirst,
      q->calcNotifyOnly, q->lowLatencyCalc, q->igNoDataTrigger, q->enableMultiGroupCalc, notifyUrlNum, q->notifyEventTypes, q->addOptions, q->notifyHistory,
      outColNum, outTagNum, q->maxDelay, q->fillHistoryStartTime, q->watermark, q->expiredTime,
      q->triggerTblType, q->triggerTblUid, q->triggerTblSuid, q->vtableCalc, q->outTblType, q->outStbExists, q->outStbUid, q->outStbSversion,
      q->eventTypes, q->flags, q->tsmaId, q->placeHolderBitmap, q->calcTsSlotId, q->triTsSlotId, q->calcPkSlotId, q->triPkSlotId,
      q->triggerTblVgId, q->outTblVgId, calcScanNum, forceOutColNum, q->idleTimeoutMs);

  switch (q->triggerType) {
    case WINDOW_TYPE_INTERVAL: {
      SSlidingTrigger* t = &q->trigger.sliding;
      mstsDebug("sliding trigger options, intervalUnit:%d, slidingUnit:%d, offsetUnit:%d, soffsetUnit:%d, precision:%d, interval:%" PRId64 ", offset:%" PRId64 ", sliding:%" PRId64 ", soffset:%" PRId64, 
          t->intervalUnit, t->slidingUnit, t->offsetUnit, t->soffsetUnit, t->precision, t->interval, t->offset, t->sliding, t->soffset);
      break;
    }  
    case WINDOW_TYPE_SESSION: {
      SSessionTrigger* t = &q->trigger.session;
      mstsDebug("session trigger options, slotId:%d, sessionVal:%" PRId64, t->slotId, t->sessionVal);
      break;
    }
    case WINDOW_TYPE_STATE: {
      SStateWinTrigger* t = &q->trigger.stateWin;
      int32_t           slotIdNum = t->pSlotIds ? taosArrayGetSize(t->pSlotIds) : 0;
      int16_t           firstSlotId = (slotIdNum > 0) ? *(int16_t*)taosArrayGet(t->pSlotIds, 0) : -1;
      mstsDebug(
          "state trigger options, slotIdNum:%d, firstSlotId:%d, expr:%s, extend:%d, zeroth:%s, trueForType: %d, trueForCount: %d, "
          "trueForDuration:%" PRId64,
          slotIdNum, firstSlotId, (char*)t->expr, t->extend, (char*)t->zeroth, t->trueForType, t->trueForCount,
          t->trueForDuration);
      break;
    }
    case WINDOW_TYPE_EVENT:{
      SEventTrigger* t = &q->trigger.event;
      mstsDebug(
          "event trigger options, startCond:%s, endCond:%s, trueForType: %d, trueForCount: %d, "
          "trueForDuration:%" PRId64,
          (char*)t->startCond, (char*)t->endCond, t->trueForType, t->trueForCount, t->trueForDuration);
      break;
    }
    case WINDOW_TYPE_COUNT: {
      SCountTrigger* t = &q->trigger.count;
      mstsDebug("count trigger options, countVal:%" PRId64 ", sliding:%" PRId64 ", condCols:%s", t->countVal,
                t->sliding, (char*)t->condCols);
      break;
    }
    case WINDOW_TYPE_PERIOD: {
      SPeriodTrigger* t = &q->trigger.period;
      mstsDebug("period trigger options, periodUnit:%d, offsetUnit:%d, precision:%d, period:%" PRId64 ", offset:%" PRId64, 
          t->periodUnit, t->offsetUnit, t->precision, t->period, t->offset);
      break;
    }
    default:
      mstsDebug("unknown triggerType:%d", q->triggerType);
      break;
  }

  mstsDebugL("create_info: triggerCols:[%s]", (char*)q->triggerCols);

  mstsDebugL("create_info: partitionCols:[%s]", (char*)q->partitionCols);

  mstsDebugL("create_info: triggerScanPlan:[%s]", (char*)q->triggerScanPlan);

  mstsDebugL("create_info: calcPlan:[%s]", (char*)q->calcPlan);

  mstsDebugL("create_info: subTblNameExpr:[%s]", (char*)q->subTblNameExpr);

  mstsDebugL("create_info: tagValueExpr:[%s]", (char*)q->tagValueExpr);


  for (int32_t i = 0; i < calcDBNum; ++i) {
    char* dbName = taosArrayGetP(q->calcDB, i);
    mstsDebug("create_info: calcDB[%d] - %s", i, dbName);
  }

  for (int32_t i = 0; i < calcScanNum; ++i) {
    SStreamCalcScan* pScan = taosArrayGet(q->calcScanPlanList, i);
    int32_t vgNum = taosArrayGetSize(pScan->vgList);
    mstsDebugL("create_info: calcScanPlan[%d] - readFromCache:%d vgNum:%d scanPlan:[%s]", i, pScan->readFromCache, vgNum, (char*)pScan->scanPlan);
    for (int32_t v = 0; v < vgNum; ++v) {
      mstsDebug("create_info: calcScanPlan[%d] vg[%d] - vgId:%d", i, v, *(int32_t*)taosArrayGet(pScan->vgList, v));
    }
  }

  for (int32_t i = 0; i < notifyUrlNum; ++i) {
    char* url = taosArrayGetP(q->pNotifyAddrUrls, i);
    mstsDebug("create_info: notifyUrl[%d] - %s", i, url);
  }

  for (int32_t i = 0; i < outColNum; ++i) {
    SFieldWithOptions* o = taosArrayGet(q->outCols, i);
    mstsDebug("create_info: outCol[%d] - name:%s type:%d flags:%d bytes:%d compress:%u typeMod:%d", 
        i, o->name, o->type, o->flags, o->bytes, o->compress, o->typeMod);
  }
      
}

void mstLogSStmTaskStatus(char* name, int64_t streamId, SStmTaskStatus* pTask, int32_t idx) {
  mstsDebug("%s[%d]: task %" PRIx64 " deployId:%d SID:%" PRId64 " nodeId:%d tidx:%d type:%s flags:%" PRIx64 " status:%s lastUpTs:%" PRId64, 
      name, idx, pTask->id.taskId, pTask->id.deployId, pTask->id.seriousId, pTask->id.nodeId, pTask->id.taskIdx,
      mndStreamTaskTypeStr(pTask->type), pTask->flags, mndStreamStatusStr(pTask->status), pTask->lastUpTs);
}

void mstLogSStmStatus(char* tips, int64_t streamId, SStmStatus* p) {
  if (!(stDebugFlag & DEBUG_DEBUG)) {
    return;
  }
  
  if (NULL == p) {
    mstsDebug("%s: stream status is NULL", tips);
    return;
  }

  int32_t trigReaderNum = taosArrayGetSize(p->trigReaders);
  int32_t trigOReaderNum = msmGetTrigOReaderSize(p->trigOReaders);
  int32_t calcReaderNum = MST_LIST_SIZE(p->calcReaders);
  int32_t triggerNum = p->triggerTask ? 1 : 0;
  int32_t runnerNum = 0;

  for (int32_t i = 0; i < p->runnerDeploys; ++i) {
    runnerNum += taosArrayGetSize(p->runners[i]);
  }

  mstsDebug("%s: stream status", tips);
  mstsDebug("name:%s runnerNum:%d runnerDeploys:%d runnerReplica:%d lastActionTs:%" PRId64
            " trigReaders:%d trigOReaders:%d calcReaders:%d trigger:%d runners:%d",
            p->streamName, p->runnerNum, p->runnerDeploys, atomic_load_32(&p->runnerReplica), p->lastActionTs,
            trigReaderNum, trigOReaderNum, calcReaderNum, triggerNum, runnerNum);

  SStmTaskStatus* pTask = NULL;
  for (int32_t i = 0; i < trigReaderNum; ++i) {
    pTask = taosArrayGet(p->trigReaders, i);
    mstLogSStmTaskStatus("trigReader task", streamId, pTask, i);
  }

  SStmOrigReaderIter iter = {0};
  for (int32_t i = 0; (pTask = msmNextTrigOReader(p->trigOReaders, &iter)); ++i) {
    mstLogSStmTaskStatus("trigOReader task", streamId, pTask, i);
  }

  SListNode* pNode = listHead(p->calcReaders);
  for (int32_t i = 0; i < calcReaderNum; ++i) {
    pTask = (SStmTaskStatus*)pNode->data;
    mstLogSStmTaskStatus("calcReader task", streamId, pTask, i);
    pNode = TD_DLIST_NODE_NEXT(pNode);
  }

  if (triggerNum > 0) {
    mstLogSStmTaskStatus("trigger task", streamId, p->triggerTask, 0);
  }

  for (int32_t i = 0; i < p->runnerDeploys; ++i) {
    int32_t num = taosArrayGetSize(p->runners[i]);
    if (num <= 0) {
      continue;
    }
    
    mstsDebug("the %dth deploy runners status", i);
    for (int32_t m = 0; m < num; ++m) {
      pTask = taosArrayGet(p->runners[i], m);
      mstLogSStmTaskStatus("runner task", streamId, pTask, m);
    }
  }
      
}

bool mstEventPassIsolation(int32_t num, int32_t event) {
  bool ret = ((mStreamMgmt.lastTs[event].ts + num * MST_SHORT_ISOLATION_DURATION) <= mStreamMgmt.hCtx.currentTs);
  if (ret) {
    mstDebug("event %s passed %d isolation, last:%" PRId64 ", curr:%" PRId64, 
        gMndStreamEvent[event], num, mStreamMgmt.lastTs[event].ts, mStreamMgmt.hCtx.currentTs);
  }

  return ret;
}

bool mstEventHandledChkSet(int32_t event) {
  if (0 == atomic_val_compare_exchange_8((int8_t*)&mStreamMgmt.lastTs[event].handled, 0, 1)) {
    mstDebug("event %s set handled", gMndStreamEvent[event]);
    return true;
  }
  return false;
}

// Caller must hold pStatus->resetLock. Renders the runtime-driven part of the
// status/message pair (the user-flag and streamMgmt-active checks are applied
// by the caller before reaching here).
static void mstRenderRuntimeStatus(SStmStatus* pStatus, char* status, int32_t statusSize, char* msg,
                                   int32_t msgSize) {
  // mstsDebug() expects a local streamId.
  int64_t streamId = pStatus->pCreate != NULL ? pStatus->pCreate->streamId : 0;
  char    tmpBuf[256];
  int8_t stopped = atomic_load_8(&pStatus->stopped);
  switch (stopped) {
    case 1:
      STR_WITH_MAXSIZE_TO_VARSTR(status, gStreamStatusStr[STREAM_STATUS_FAILED], statusSize);
      if (pStatus->extraErrMsg != NULL) {
        snprintf(tmpBuf, sizeof(tmpBuf), "Last error: %s, %s, Failed times: %" PRId64, tstrerror(pStatus->fatalError),
                 pStatus->extraErrMsg, pStatus->fatalRetryTimes);
      } else {
        snprintf(tmpBuf, sizeof(tmpBuf), "Last error: %s, Failed times: %" PRId64, tstrerror(pStatus->fatalError),
                 pStatus->fatalRetryTimes);
      }
      STR_WITH_MAXSIZE_TO_VARSTR(msg, tmpBuf, msgSize);
      return;
    case 4:
      STR_WITH_MAXSIZE_TO_VARSTR(status, gStreamStatusStr[STREAM_STATUS_FAILED], statusSize);
      snprintf(tmpBuf, sizeof(tmpBuf), "Error: %s", tstrerror(TSDB_CODE_GRANT_STREAM_EXPIRED));
      STR_WITH_MAXSIZE_TO_VARSTR(msg, tmpBuf, msgSize);
      return;
    default:
      break;
  }

  if (pStatus->triggerTask && STREAM_STATUS_RUNNING == pStatus->triggerTask->status) {
    STR_WITH_MAXSIZE_TO_VARSTR(status, gStreamStatusStr[STREAM_STATUS_RUNNING], statusSize);
    tstrncpy(tmpBuf, "Running start from: ", sizeof(tmpBuf));
    int32_t offset = strlen(tmpBuf);
    (void)formatTimestampLocal(tmpBuf + offset, sizeof(tmpBuf) - offset, pStatus->triggerTask->runningStartTs,
                               TSDB_TIME_PRECISION_MILLI);
    STR_WITH_MAXSIZE_TO_VARSTR(msg, tmpBuf, msgSize);
    return;
  }

  mstsDebug("return Idle: pStatus=%p triggerTask=%p triggerStatus=%d (show streams view)",
      (void*)pStatus, (void*)(pStatus ? pStatus->triggerTask : NULL),
      (pStatus && pStatus->triggerTask) ? (int)pStatus->triggerTask->status : -1);
  STR_WITH_MAXSIZE_TO_VARSTR(status, gStreamStatusStr[STREAM_STATUS_INIT], statusSize);
  snprintf(tmpBuf, sizeof(tmpBuf), "Current deploy times: %" PRId64, pStatus->deployTimes);
  STR_WITH_MAXSIZE_TO_VARSTR(msg, tmpBuf, msgSize);
}

int32_t mstGetStreamStatusStr(SStreamObj* pStream, char* status, int32_t statusSize, char* msg, int32_t msgSize) {
  int8_t active = atomic_load_8(&mStreamMgmt.active), state = atomic_load_8(&mStreamMgmt.state);
  if (0 == active || MND_STM_STATE_NORMAL != state) {
    mstDebug("mnode streamMgmt not in active mode, active:%d, state:%d", active, state);
    STR_WITH_MAXSIZE_TO_VARSTR(status, gStreamStatusStr[STREAM_STATUS_UNDEPLOYED], statusSize);
    STR_WITH_MAXSIZE_TO_VARSTR(msg, "Mnode may be unstable, try again later", msgSize);
    return TSDB_CODE_SUCCESS;
  }

  if (atomic_load_8(&pStream->userDropped)) {
    STR_WITH_MAXSIZE_TO_VARSTR(status, gStreamStatusStr[STREAM_STATUS_DROPPING], statusSize);
    STR_WITH_MAXSIZE_TO_VARSTR(msg, "", msgSize);
    return TSDB_CODE_SUCCESS;
  }

  if (atomic_load_8(&pStream->userStopped)) {
    STR_WITH_MAXSIZE_TO_VARSTR(status, gStreamStatusStr[STREAM_STATUS_STOPPED], statusSize);
    STR_WITH_MAXSIZE_TO_VARSTR(msg, "", msgSize);
    return TSDB_CODE_SUCCESS;
  }

  (void)mstWaitLock(&mStreamMgmt.runtimeLock, true);

  (void)mstWaitLock(&mStreamMgmt.actionQLock, true);
  int64_t streamId = pStream->pCreate->streamId;
  SStmStatus* pStatus = (SStmStatus*)taosHashGet(mStreamMgmt.streamMap, &streamId, sizeof(streamId));
  if (NULL == pStatus) {
    mstDebug("return Undeployed: stream not in streamMap (show streams)");
    STR_WITH_MAXSIZE_TO_VARSTR(status, gStreamStatusStr[STREAM_STATUS_UNDEPLOYED], statusSize);
    STR_WITH_MAXSIZE_TO_VARSTR(msg, "", msgSize);
    goto _exit;
  }

  (void)mstWaitLock(&pStatus->resetLock, true);
  mstRenderRuntimeStatus(pStatus, status, statusSize, msg, msgSize);

_exit:

  if (pStatus) taosRUnLockLatch(&pStatus->resetLock);
  taosRUnLockLatch(&mStreamMgmt.actionQLock);
  taosRUnLockLatch(&mStreamMgmt.runtimeLock);

  return TSDB_CODE_SUCCESS;
}

// Per-page snapshot of the runtime status/message and metric columns. One
// atomic page-level latch round replaces the two global latch rounds that were
// previously taken for every single stream row.
typedef struct {
  char              status[20 + VARSTR_HEADER_SIZE];
  char              msg[TSDB_RESERVE_VALUE_LEN + VARSTR_HEADER_SIZE];
  SStreamMetricView metric;
} SStmPageSnapEntry;

typedef struct {
  SHashObj* map;  // int64 streamId -> SStmPageSnapEntry
} SStmPageSnap;

// The snapshot belongs to one SHOW object: it is built once on the first page
// and freed by the show destructor, so a worker thread never keeps a stale
// snapshot alive and a multi-page scan does not rescan the global stream map.
static void mstFreeStreamPageSnap(void* param) {
  SStmPageSnap* pSnap = (SStmPageSnap*)param;
  if (pSnap == NULL) return;
  if (pSnap->map != NULL) taosHashCleanup(pSnap->map);
  taosMemoryFree(pSnap);
}

static SStmPageSnap* mstGetStreamPageSnap(const SShowObj* pShow) {
  return pShow != NULL ? (SStmPageSnap*)pShow->pShowCache : NULL;
}

static int32_t mstBuildStreamPageSnap(SShowObj* pShow, bool needStatusMsg, bool needMetric) {
  int32_t code = TSDB_CODE_SUCCESS;

  SStmPageSnap* pSnap = mstGetStreamPageSnap(pShow);
  if (pSnap == NULL) {
    pSnap = taosMemoryCalloc(1, sizeof(*pSnap));
    if (pSnap == NULL) return terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    pShow->pShowCache = pSnap;
    pShow->freeShowCache = mstFreeStreamPageSnap;
  } else if (pSnap->map != NULL) {
    taosHashCleanup(pSnap->map);
    pSnap->map = NULL;
  }

  SHashObj* pMap = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (pMap == NULL) return terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;

  (void)mstWaitLock(&mStreamMgmt.runtimeLock, true);
  (void)mstWaitLock(&mStreamMgmt.actionQLock, true);
  if (mStreamMgmt.streamMap != NULL) {
    void* pIter = NULL;
    while (1) {
      pIter = taosHashIterate(mStreamMgmt.streamMap, pIter);
      if (pIter == NULL) break;

      int64_t*    pKey = (int64_t*)taosHashGetKey(pIter, NULL);
      SStmStatus* pStatus = (SStmStatus*)pIter;
      if (pKey == NULL || pStatus == NULL) continue;

      SStmPageSnapEntry entry;
      memset(&entry, 0, sizeof(entry));
      (void)mstWaitLock(&pStatus->resetLock, true);
      if (needStatusMsg) {
        mstRenderRuntimeStatus(pStatus, entry.status, sizeof(entry.status), entry.msg, sizeof(entry.msg));
      }
      if (needMetric) {
        code = mstBuildStreamMetricView(pStatus, &entry.metric);
      }
      taosRUnLockLatch(&pStatus->resetLock);
      if (code != TSDB_CODE_SUCCESS) break;

      code = taosHashPut(pMap, pKey, sizeof(int64_t), &entry, sizeof(entry));
      if (code != TSDB_CODE_SUCCESS) break;
    }
    // An error break leaves the iterator holding a node reference; release it
    // before dropping the global latches.
    if (pIter != NULL) taosHashCancelIterate(mStreamMgmt.streamMap, pIter);
  }
  taosRUnLockLatch(&mStreamMgmt.actionQLock);
  taosRUnLockLatch(&mStreamMgmt.runtimeLock);

  if (code != TSDB_CODE_SUCCESS) {
    taosHashCleanup(pMap);
    return code;
  }
  pSnap->map = pMap;
  return TSDB_CODE_SUCCESS;
}

static int32_t mstEnsureStreamPageSnap(SShowObj* pShow, bool needStatusMsg, bool needMetric) {
  if (pShow == NULL) return TSDB_CODE_SUCCESS;
  SStmPageSnap* pSnap = mstGetStreamPageSnap(pShow);
  // Build the snapshot once per SHOW (it is owned by the show object and freed
  // by its destructor). Rebuilding per page would rescan the global stream map
  // for every page, which is O(N) per page and O(N^2/B) for a full scan; a
  // query-level snapshot keeps it O(N) and is consistent across pages.
  if (pSnap == NULL || pSnap->map == NULL) {
    int32_t code = mstBuildStreamPageSnap(pShow, needStatusMsg, needMetric);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  return TSDB_CODE_SUCCESS;
}

static bool mstStreamPageSnapReady(const SShowObj* pShow) {
  const SStmPageSnap* pSnap = mstGetStreamPageSnap(pShow);
  return pSnap != NULL && pSnap->map != NULL;
}

static int32_t mstGetStreamStatusStrFromSnap(SStreamObj* pStream, const SShowObj* pShow, char* status,
                                             int32_t statusSize, char* msg, int32_t msgSize) {
  if (!mstStreamPageSnapReady(pShow)) {
    return mstGetStreamStatusStr(pStream, status, statusSize, msg, msgSize);
  }

  int8_t active = atomic_load_8(&mStreamMgmt.active), state = atomic_load_8(&mStreamMgmt.state);
  if (0 == active || MND_STM_STATE_NORMAL != state) {
    STR_WITH_MAXSIZE_TO_VARSTR(status, gStreamStatusStr[STREAM_STATUS_UNDEPLOYED], statusSize);
    STR_WITH_MAXSIZE_TO_VARSTR(msg, "Mnode may be unstable, try again later", msgSize);
    return TSDB_CODE_SUCCESS;
  }

  if (atomic_load_8(&pStream->userDropped)) {
    STR_WITH_MAXSIZE_TO_VARSTR(status, gStreamStatusStr[STREAM_STATUS_DROPPING], statusSize);
    STR_WITH_MAXSIZE_TO_VARSTR(msg, "", msgSize);
    return TSDB_CODE_SUCCESS;
  }

  if (atomic_load_8(&pStream->userStopped)) {
    STR_WITH_MAXSIZE_TO_VARSTR(status, gStreamStatusStr[STREAM_STATUS_STOPPED], statusSize);
    STR_WITH_MAXSIZE_TO_VARSTR(msg, "", msgSize);
    return TSDB_CODE_SUCCESS;
  }

  int64_t            streamId = pStream->pCreate->streamId;
  SStmPageSnapEntry* pEntry =
      (SStmPageSnapEntry*)taosHashGet(mstGetStreamPageSnap(pShow)->map, &streamId, sizeof(streamId));
  if (pEntry == NULL) {
    STR_WITH_MAXSIZE_TO_VARSTR(status, gStreamStatusStr[STREAM_STATUS_UNDEPLOYED], statusSize);
    STR_WITH_MAXSIZE_TO_VARSTR(msg, "", msgSize);
    return TSDB_CODE_SUCCESS;
  }

  int32_t len = TMIN((int32_t)varDataLen(pEntry->status), statusSize - VARSTR_HEADER_SIZE);
  varDataSetLen(status, len);
  memcpy(varDataVal(status), varDataVal(pEntry->status), len);

  len = TMIN((int32_t)varDataLen(pEntry->msg), msgSize - VARSTR_HEADER_SIZE);
  varDataSetLen(msg, len);
  memcpy(varDataVal(msg), varDataVal(pEntry->msg), len);
  return TSDB_CODE_SUCCESS;
}

// Positions of the expensive columns in streamSchema / streamTaskSchema.
#define MND_STREAM_SQL_COL_IDX           4
#define MND_STREAM_STATUS_COL_IDX        5
#define MND_STREAM_SNODE_REPLICA_COL_IDX 7
#define MND_STREAM_MESSAGE_COL_IDX       8
#define MND_STREAM_METRIC_BEGIN_COL_IDX  10
#define MND_STREAM_METRIC_END_COL_IDX    14
#define MND_STREAM_TASK_EXTRA_COL_IDX    12
#define MND_STREAM_TASK_MESSAGE_COL_IDX  13
// streamRecalculateSchema: message at index 8
#define MND_STREAM_RECALC_MESSAGE_COL_IDX 8

// A NULL show object (unit-test callers) means "every column is requested".
static bool mstStreamShowColRequested(const SShowObj* pShow, int32_t colIdx) {
  return pShow == NULL ? true : mndShowColRequested(pShow, colIdx);
}

int32_t mstSetStreamAttrResBlockEx(SMnode *pMnode, SStreamObj* pStream, SSDataBlock* pBlock, int32_t numOfRows,
                                   int64_t viewerTxnId, SShowObj* pShow) {
  int32_t code = 0;
  int32_t cols = 0;
  int32_t lino = 0;
  bool    needSql = mstStreamShowColRequested(pShow, MND_STREAM_SQL_COL_IDX);
  bool    needStatus = mstStreamShowColRequested(pShow, MND_STREAM_STATUS_COL_IDX);
  bool    needReplica = mstStreamShowColRequested(pShow, MND_STREAM_SNODE_REPLICA_COL_IDX);
  bool    needMessage = mstStreamShowColRequested(pShow, MND_STREAM_MESSAGE_COL_IDX);
  bool    needAnyMetric = false;
  for (int32_t c = MND_STREAM_METRIC_BEGIN_COL_IDX; c <= MND_STREAM_METRIC_END_COL_IDX; ++c) {
    if (mstStreamShowColRequested(pShow, c)) {
      needAnyMetric = true;
      break;
    }
  }

  // Build the page snapshot once, before the first row. When none of the
  // runtime columns are projected the stream latches are never touched.
  if (needStatus || needMessage || needAnyMetric) {
    code = mstEnsureStreamPageSnap(pShow, needStatus || needMessage, needAnyMetric);
    TSDB_CHECK_CODE(code, lino, _end);
  }

  char streamName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_WITH_MAXSIZE_TO_VARSTR(streamName, mndGetStableStr(pStream->name), sizeof(streamName));
  SColumnInfoData* pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);

  code = colDataSetVal(pColInfo, numOfRows, (const char*)streamName, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // db_name
  char streamDB[TSDB_DB_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_WITH_MAXSIZE_TO_VARSTR(streamDB, mndGetDbStr(pStream->pCreate->streamDB), sizeof(streamDB));
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)&streamDB, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // create time
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)&pStream->createTime, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // stream id
  char streamId2[19] = {0};
  char streamId[19 + VARSTR_HEADER_SIZE] = {0};
  snprintf(streamId2, sizeof(streamId2), "%" PRIx64, pStream->pCreate->streamId);
  STR_WITH_MAXSIZE_TO_VARSTR(streamId, streamId2, sizeof(streamId));
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)streamId, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // sql: skipped (NULL) unless projected.
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  if (needSql) {
    char sql[TSDB_INS_STREAM_SQL_LEN + VARSTR_HEADER_SIZE] = {0};
    STR_WITH_MAXSIZE_TO_VARSTR(sql, pStream->pCreate->sql, sizeof(sql));
    code = colDataSetVal(pColInfo, numOfRows, (const char*)sql, false);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    colDataSetNULL(pColInfo, numOfRows);
  }

  // status / message: both are produced by the runtime view, so the runtime latch
  // round is only taken when at least one of them is projected.
  char   status[20 + VARSTR_HEADER_SIZE] = {0};
  char msg[TSDB_RESERVE_VALUE_LEN + VARSTR_HEADER_SIZE] = {0};
  if (needStatus || needMessage) {
    // batch-meta-txn (stream phase 2): to the txn that owns an uncommitted change, report the
    // pending state instead of the runtime status (FS Sec.4.6/Sec.9). A pending_create stream has no
    // runtime instance at all, and a pending_drop one is still running - the runtime status
    // would say "Running" in both cases and hide the fact that the change is uncommitted.
    // Other connections fall through to the real status: they must not see the pending state.
    if (pStream->txnId != 0 && pStream->txnId == (txn_id_t)viewerTxnId &&
        (pStream->txnStatus == META_TXN_PRE_CREATE || pStream->txnStatus == META_TXN_PRE_DROP)) {
      const char* pending =
          (pStream->txnStatus == META_TXN_PRE_CREATE) ? "pending_create" : "pending_drop";
      STR_WITH_MAXSIZE_TO_VARSTR(status, pending, sizeof(status));
    } else {
      code = mstGetStreamStatusStrFromSnap(pStream, pShow, status, sizeof(status), msg, sizeof(msg));
      TSDB_CHECK_CODE(code, lino, _end);
      if (needMessage && ((varDataLen(status) == strlen("Running") && !memcmp(varDataVal(status), "Running", varDataLen(status))) ||
          (varDataLen(status) == strlen("Stopped") && !memcmp(varDataVal(status), "Stopped", varDataLen(status))) ||
          (varDataLen(status) == strlen("Idle") && !memcmp(varDataVal(status), "Idle", varDataLen(status))))) {
        taosRLockLatch(&pStream->lock);
        if (pStream->reloadMessage[0]) STR_WITH_MAXSIZE_TO_VARSTR(msg, pStream->reloadMessage, sizeof(msg));
        taosRUnLockLatch(&pStream->lock);
      }
    }
  }

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  if (needStatus) {
    code = colDataSetVal(pColInfo, numOfRows, (const char*)&status, false);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    colDataSetNULL(pColInfo, numOfRows);
  }

  // snodeLeader
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)&pStream->mainSnodeId, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // snodeReplica: skipped unless projected (avoids one snode acquire per row).
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  if (needReplica) {
    SSnodeObj* pSnode = mndAcquireSnode(pMnode, pStream->mainSnodeId);
    int32_t replicaSnodeId = pSnode ? pSnode->replicaId : -1;
    mndReleaseSnode(pMnode, pSnode);
    code = colDataSetVal(pColInfo, numOfRows, (const char*)&replicaSnodeId, false);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    colDataSetNULL(pColInfo, numOfRows);
  }

  // msg
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  if (needMessage) {
    code = colDataSetVal(pColInfo, numOfRows, (const char*)msg, false);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    colDataSetNULL(pColInfo, numOfRows);
  }

  // external_sources
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)&pStream->pCreate->numOfExtSpecs, false);
  TSDB_CHECK_CODE(code, lino, _end);

  SStreamMetricView metricView = {0};
  if (needAnyMetric) {
    if (mstStreamPageSnapReady(pShow)) {
      int64_t            streamIdValue = pStream->pCreate->streamId;
      SStmPageSnapEntry* pEntry =
          (SStmPageSnapEntry*)taosHashGet(mstGetStreamPageSnap(pShow)->map, &streamIdValue, sizeof(streamIdValue));
      if (pEntry != NULL) metricView = pEntry->metric;
    } else {
      (void)mstWaitLock(&mStreamMgmt.runtimeLock, true);
      (void)mstWaitLock(&mStreamMgmt.actionQLock, true);
      int64_t     streamIdValue = pStream->pCreate->streamId;
      SStmStatus* pStatus = taosHashGet(mStreamMgmt.streamMap, &streamIdValue, sizeof(streamIdValue));
      if (pStatus != NULL) {
        (void)mstWaitLock(&pStatus->resetLock, true);
        code = mstBuildStreamMetricView(pStatus, &metricView);
        taosRUnLockLatch(&pStatus->resetLock);
      }
      taosRUnLockLatch(&mStreamMgmt.actionQLock);
      taosRUnLockLatch(&mStreamMgmt.runtimeLock);
      TSDB_CHECK_CODE(code, lino, _end);
    }
  }

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  if (mstStreamShowColRequested(pShow, MND_STREAM_METRIC_BEGIN_COL_IDX)) {
    code = colDataSetVal(pColInfo, numOfRows, (const char*)&metricView.realtimeLagMs, !metricView.realtimeLagValid);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    colDataSetNULL(pColInfo, numOfRows);
  }

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  if (mstStreamShowColRequested(pShow, MND_STREAM_METRIC_BEGIN_COL_IDX + 1)) {
    code = colDataSetVal(pColInfo, numOfRows, (const char*)&metricView.inputRowsPerSec1m, !metricView.inputRateValid);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    colDataSetNULL(pColInfo, numOfRows);
  }

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  if (mstStreamShowColRequested(pShow, MND_STREAM_METRIC_BEGIN_COL_IDX + 2)) {
    code = colDataSetVal(pColInfo, numOfRows, (const char*)&metricView.outputRowsPerSec1m, !metricView.outputRateValid);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    colDataSetNULL(pColInfo, numOfRows);
  }

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  if (mstStreamShowColRequested(pShow, MND_STREAM_METRIC_BEGIN_COL_IDX + 3)) {
    code = colDataSetVal(pColInfo, numOfRows, (const char*)&metricView.resultLatencyAvg1mMs,
                         !metricView.resultLatencyValid);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    colDataSetNULL(pColInfo, numOfRows);
  }

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  if (mstStreamShowColRequested(pShow, MND_STREAM_METRIC_BEGIN_COL_IDX + 4)) {
    code = colDataSetVal(pColInfo, numOfRows, (const char*)&metricView.historyProgressPct,
                         !metricView.historyProgressValid);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    colDataSetNULL(pColInfo, numOfRows);
  }

  bool timeConfigMissing = pStream->pCreate->timeConfig.timezone[0] == '\0';
  char timezone[TD_TIMEZONE_LEN + VARSTR_HEADER_SIZE] = {0};
  if (!timeConfigMissing) {
    STR_WITH_MAXSIZE_TO_VARSTR(timezone, pStream->pCreate->timeConfig.timezone, sizeof(timezone));
  }
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, timeConfigMissing ? NULL : timezone, timeConfigMissing);
  TSDB_CHECK_CODE(code, lino, _end);

  int32_t firstDayOfWeek = pStream->pCreate->timeConfig.firstDayOfWeek;
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, timeConfigMissing ? NULL : (const char*)&firstDayOfWeek, timeConfigMissing);
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code) {
    mError("error happens when build stream attr result block, lino:%d, code:%s", lino, tstrerror(code));
  }
  return code;
}

int32_t mstSetStreamAttrResBlock(SMnode *pMnode, SStreamObj* pStream, SSDataBlock* pBlock, int32_t numOfRows,
                                 int64_t viewerTxnId) {
  return mstSetStreamAttrResBlockEx(pMnode, pStream, pBlock, numOfRows, viewerTxnId, NULL);
}

typedef struct {
  SStmTaskId      id;
  EStreamTaskType type;
  EStreamStatus   status;
  int64_t         flags;
  int64_t         runningStartTs;
  int64_t         lastUpTs;
  int32_t         errCode;
  char*           extraErrMsg;
  uint64_t        metricMask;
  double          inputRate;
  double          outputRate;
  double          latencyAvgMs;
} SStmTaskRow;

static void mstFreeTaskRow(void* item) {
  SStmTaskRow* row = item;
  taosMemoryFree(row->extraErrMsg);
}

static int32_t mstCopyTaskRow(SArray* rows, SStmTaskStatus* task, bool finalRunner) {
  SStmTaskRow* row = taosArrayReserve(rows, 1);
  if (row == NULL) return terrno;
  row->id = task->id;
  row->type = task->type;
  row->status = task->status;
  row->flags = task->flags;
  row->runningStartTs = task->runningStartTs;
  row->lastUpTs = task->lastUpTs;
  row->errCode = task->errCode;
  if (task->status == STREAM_STATUS_FAILED && task->errCode && task->extraErrMsg != NULL) {
    row->extraErrMsg = taosStrndup(task->extraErrMsg, TSDB_RESERVE_VALUE_LEN);
    if (row->extraErrMsg == NULL) return terrno;
  }

  bool inputReader = task->type == STREAM_READER_TASK && STREAM_IS_TRIGGER_READER(task->flags);
  if (inputReader || finalRunner) {
    bool                       valid = false;
    SStreamTaskMetricsSnapshot metrics = {0};
    mstReadTaskMetrics(task, &valid, &metrics);
    if (valid && metrics.windowReady) {
      if (inputReader && (metrics.validMask & STREAM_METRIC_PHYSICAL_INPUT)) {
        row->metricMask |= STREAM_METRIC_PHYSICAL_INPUT;
        row->inputRate = (double)metrics.physicalInputRows1m / 60.0;
      }
      if (finalRunner && (metrics.validMask & STREAM_METRIC_DELIVERED_OUTPUT)) {
        row->metricMask |= STREAM_METRIC_DELIVERED_OUTPUT;
        row->outputRate = (double)metrics.deliveredOutputRows1m / 60.0;
      }
      if (finalRunner && (metrics.validMask & STREAM_METRIC_RESULT_LATENCY) && metrics.resultLatencySamples1m) {
        row->metricMask |= STREAM_METRIC_RESULT_LATENCY;
        row->latencyAvgMs = (double)metrics.resultLatencyUs1m / (double)metrics.resultLatencySamples1m / 1000.0;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t mstCopyTaskArray(SArray* rows, SArray* tasks, bool hasFinalRunner) {
  size_t count = taosArrayGetSize(tasks);
  for (size_t i = 0; i < count; ++i) {
    TAOS_CHECK_RETURN(mstCopyTaskRow(rows, taosArrayGet(tasks, i), hasFinalRunner && i + 1 == count));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t mstGetTaskExtraStr(const SStmTaskRow* pTask, char* extraStr, int32_t extraSize) {
  switch (pTask->type) {
    case STREAM_READER_TASK:
      if (STREAM_IS_TRIGGER_READER(pTask->flags)) {
        STR_WITH_MAXSIZE_TO_VARSTR(extraStr, "trigReader", extraSize);
      } else {
        STR_WITH_MAXSIZE_TO_VARSTR(extraStr, "calcReader", extraSize);
      }
      return TSDB_CODE_SUCCESS;
    case STREAM_RUNNER_TASK:
      if (STREAM_IS_TOP_RUNNER(pTask->flags)) {
        STR_WITH_MAXSIZE_TO_VARSTR(extraStr, "topRunner", extraSize);
        return TSDB_CODE_SUCCESS;
      }
      break;
    default:
      break;
  }

  STR_WITH_MAXSIZE_TO_VARSTR(extraStr, "", extraSize);
  return TSDB_CODE_SUCCESS;
}

static int32_t mstSetStreamTaskResBlock(SStreamObj* pStream, const SStmTaskRow* pTask, SSDataBlock* pBlock,
                                        int32_t numOfRows, const SShowObj* pShow) {
  int32_t code = 0;
  int32_t cols = 0;
  int32_t lino = 0;
  bool    needExtra = mstStreamShowColRequested(pShow, MND_STREAM_TASK_EXTRA_COL_IDX);
  bool    needMessage = mstStreamShowColRequested(pShow, MND_STREAM_TASK_MESSAGE_COL_IDX);

  // stream_name
  char streamName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_WITH_MAXSIZE_TO_VARSTR(streamName, mndGetStableStr(pStream->name), sizeof(streamName));
  SColumnInfoData* pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);

  code = colDataSetVal(pColInfo, numOfRows, (const char*)streamName, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // stream id
  char idstr[19 + VARSTR_HEADER_SIZE] = {0};
  snprintf(&idstr[VARSTR_HEADER_SIZE], sizeof(idstr) - VARSTR_HEADER_SIZE, "%" PRIx64, pStream->pCreate->streamId);
  varDataSetLen(idstr, strlen(&idstr[VARSTR_HEADER_SIZE])); 
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)idstr, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // task id
  snprintf(&idstr[VARSTR_HEADER_SIZE], sizeof(idstr) - VARSTR_HEADER_SIZE, "%" PRIx64, pTask->id.taskId);
  varDataSetLen(idstr, strlen(&idstr[VARSTR_HEADER_SIZE]));
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)idstr, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // type
  char type[20 + VARSTR_HEADER_SIZE] = {0};
  STR_WITH_MAXSIZE_TO_VARSTR(type, (STREAM_READER_TASK == pTask->type) ? "Reader" : ((STREAM_TRIGGER_TASK == pTask->type) ? "Trigger" : "Runner"), sizeof(type));
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)type, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // serious id
  snprintf(&idstr[VARSTR_HEADER_SIZE], sizeof(idstr) - VARSTR_HEADER_SIZE, "%" PRIx64, pTask->id.seriousId);
  varDataSetLen(idstr, strlen(&idstr[VARSTR_HEADER_SIZE]));
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)idstr, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // deploy id
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)&pTask->id.deployId, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // node_type
  char nodeType[10 + VARSTR_HEADER_SIZE] = {0};
  STR_WITH_MAXSIZE_TO_VARSTR(nodeType, (STREAM_READER_TASK == pTask->type) ? "vnode" : "snode", sizeof(nodeType));
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)nodeType, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // node id
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)&pTask->id.nodeId, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // task idx
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)&pTask->id.taskIdx, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // status
  char   status[20 + VARSTR_HEADER_SIZE] = {0};
  char msg[TSDB_RESERVE_VALUE_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_WITH_MAXSIZE_TO_VARSTR(status, mndStreamStatusStr(pTask->status), sizeof(status));
  if (pTask->status == STREAM_STATUS_FAILED && pTask->errCode) {
    char text[TSDB_RESERVE_VALUE_LEN];
    snprintf(text, sizeof(text), "Last error: %s%s%s", tstrerror(pTask->errCode), pTask->extraErrMsg ? ", " : "",
             pTask->extraErrMsg ? pTask->extraErrMsg : "");
    STR_WITH_MAXSIZE_TO_VARSTR(msg, text, sizeof(msg));
  }

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)&status, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // start time
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  if (pTask->runningStartTs) {
    code = colDataSetVal(pColInfo, numOfRows, (const char*)&pTask->runningStartTs, false);
  } else {
    code = colDataSetVal(pColInfo, numOfRows, (const char*)&pTask->runningStartTs, true);
  }
  TSDB_CHECK_CODE(code, lino, _end);

  // last update
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  if (pTask->lastUpTs) {
    code = colDataSetVal(pColInfo, numOfRows, (const char*)&pTask->lastUpTs, false);
  } else {
    code = colDataSetVal(pColInfo, numOfRows, (const char*)&pTask->lastUpTs, true);
  }
  TSDB_CHECK_CODE(code, lino, _end);

  // extra info
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  if (needExtra) {
    char extra[64 + VARSTR_HEADER_SIZE] = {0};
    code = mstGetTaskExtraStr(pTask, extra, sizeof(extra));
    TSDB_CHECK_CODE(code, lino, _end);
    code = colDataSetVal(pColInfo, numOfRows, (const char*)extra, false);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    colDataSetNULL(pColInfo, numOfRows);
  }

  // msg
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  if (needMessage) {
    code = colDataSetVal(pColInfo, numOfRows, (const char*)msg, false);
    TSDB_CHECK_CODE(code, lino, _end);
  } else {
    colDataSetNULL(pColInfo, numOfRows);
  }

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)&pTask->inputRate,
                       !(pTask->metricMask & STREAM_METRIC_PHYSICAL_INPUT));
  TSDB_CHECK_CODE(code, lino, _end);

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)&pTask->outputRate,
                       !(pTask->metricMask & STREAM_METRIC_DELIVERED_OUTPUT));
  TSDB_CHECK_CODE(code, lino, _end);

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)&pTask->latencyAvgMs,
                       !(pTask->metricMask & STREAM_METRIC_RESULT_LATENCY));
  TSDB_CHECK_CODE(code, lino, _end);

_end:
  if (code) {
    mError("error happens when build stream attr result block, lino:%d, code:%s", lino, tstrerror(code));
  }
  return code;
}

int32_t mstSetStreamTasksResBlock(SStreamObj* pStream, SSDataBlock* pBlock, int32_t* numOfRows, int32_t rowsCapacity) {
  return mstSetStreamTasksResBlockEx(pStream, pBlock, numOfRows, rowsCapacity, NULL);
}

int32_t mstGetNumOfStreamTasks(SStmStatus* pStatus) {
  int32_t num = taosArrayGetSize(pStatus->trigReaders) + msmGetTrigOReaderSize(pStatus->trigOReaders) + MST_LIST_SIZE(pStatus->calcReaders) + (pStatus->triggerTask ? 1 : 0);
  for (int32_t i = 0; i < MND_STREAM_RUNNER_DEPLOY_NUM; ++i) {
    num += taosArrayGetSize(pStatus->runners[i]);
  }

  return num;
}

static int32_t mstCopyStreamTaskRows(SStmStatus* status, SArray** rows) {
  int32_t count = mstGetNumOfStreamTasks(status);
  if (count == 0) return TSDB_CODE_SUCCESS;
  *rows = taosArrayInit(count, sizeof(SStmTaskRow));
  if (*rows == NULL) return terrno;

  TAOS_CHECK_RETURN(mstCopyTaskArray(*rows, status->trigReaders, false));
  for (size_t i = 0; i < taosArrayGetSize(status->trigOReaders); ++i) {
    TAOS_CHECK_RETURN(mstCopyTaskArray(*rows, taosArrayGetP(status->trigOReaders, i), false));
  }
  for (SListNode* node = status->calcReaders ? listHead(status->calcReaders) : NULL; node;
       node = TD_DLIST_NODE_NEXT(node)) {
    TAOS_CHECK_RETURN(mstCopyTaskRow(*rows, (SStmTaskStatus*)node->data, false));
  }
  if (status->triggerTask) {
    TAOS_CHECK_RETURN(mstCopyTaskRow(*rows, status->triggerTask, false));
  }
  for (int32_t i = 0; i < MND_STREAM_RUNNER_DEPLOY_NUM; ++i) {
    TAOS_CHECK_RETURN(mstCopyTaskArray(*rows, status->runners[i], i < status->runnerDeploys));
  }
  return TSDB_CODE_SUCCESS;
}

int32_t mstSetStreamTasksResBlockEx(SStreamObj* pStream, SSDataBlock* pBlock, int32_t* numOfRows, int32_t rowsCapacity,
                                    const SShowObj* pShow) {
  int32_t code = TSDB_CODE_SUCCESS;
  int64_t streamId = pStream->pCreate->streamId;
  SArray* rows = NULL;

  // Full deployment replaces the arrays under runtimeLock; dynamic readers modify them under actionQLock.
  (void)mstWaitLock(&mStreamMgmt.runtimeLock, true);
  (void)mstWaitLock(&mStreamMgmt.actionQLock, true);
  SStmStatus* status = taosHashGet(mStreamMgmt.streamMap, &streamId, sizeof(streamId));
  if (status && !atomic_load_8(&status->stopped)) {
    (void)mstWaitLock(&status->resetLock, true);
    code = mstCopyStreamTaskRows(status, &rows);
    taosRUnLockLatch(&status->resetLock);
  }
  taosRUnLockLatch(&mStreamMgmt.actionQLock);
  taosRUnLockLatch(&mStreamMgmt.runtimeLock);

  int32_t count = taosArrayGetSize(rows);
  if (code == TSDB_CODE_SUCCESS && *numOfRows + count > rowsCapacity) {
    code = blockDataEnsureCapacity(pBlock, *numOfRows + count);
  }
  for (int32_t i = 0; code == TSDB_CODE_SUCCESS && i < count; ++i) {
    code = mstSetStreamTaskResBlock(pStream, taosArrayGet(rows, i), pBlock, *numOfRows, pShow);
    if (code == TSDB_CODE_SUCCESS) ++*numOfRows;
  }
  pBlock->info.rows = *numOfRows;
  taosArrayDestroyEx(rows, mstFreeTaskRow);
  if (code) mstsError("failed to build stream task rows, code:%s", tstrerror(code));
  return code;
}

static TSKEY mstConvertRecalcTsPrecision(TSKEY ts, int32_t fromPrecision, int32_t toPrecision) {
  if (ts == INT64_MIN || ts == INT64_MAX) return ts;
  return convertTimePrecision(ts, fromPrecision, toPrecision);
}

void mstConvertRecalcRangePrecision(STimeWindow* pRange, int32_t fromPrecision, int32_t toPrecision) {
  pRange->skey = mstConvertRecalcTsPrecision(pRange->skey, fromPrecision, toPrecision);
  pRange->ekey = mstConvertRecalcTsPrecision(pRange->ekey, fromPrecision, toPrecision);
}

static const char* mstRecalcStatusName(EStreamRecalcStatus status) {
  switch (status) {
    case STREAM_RECALC_STATUS_PENDING:
      return "Pending";
    case STREAM_RECALC_STATUS_RUNNING:
      return "Running";
    case STREAM_RECALC_STATUS_FINISHED:
      return "Finished";
    case STREAM_RECALC_STATUS_FAILED:
      return "Failed";
  }
  return NULL;
}

static int32_t mstCopyRecalcViewLocked(SStmStatus* pStatus, SArray** ppRecords) {
  int32_t code = TSDB_CODE_SUCCESS;
  SArray* pRecords = NULL;

  taosWLockLatch(&pStatus->userRecalcLock);
  if (pStatus->recalcRecords == NULL) {
    pStatus->recalcRecords = taosArrayInit(0, sizeof(SStmRecalcRecord));
    if (pStatus->recalcRecords == NULL) {
      code = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
      goto _unlock_records;
    }
  }
  size_t oldCount = taosArrayGetSize(pStatus->recalcRecords);
  code = mstPruneRecalcRecordsLocked(pStatus->recalcRecords, taosGetTimestampMs());
  if (oldCount != taosArrayGetSize(pStatus->recalcRecords)) ++pStatus->recalcRestoreVersion;
  if (code != TSDB_CODE_SUCCESS) goto _unlock_records;
  pRecords = taosArrayDup(pStatus->recalcRecords, NULL);
  if (pRecords == NULL) {
    code = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    goto _unlock_records;
  }

_unlock_records:
  taosWUnLockLatch(&pStatus->userRecalcLock);
  if (code != TSDB_CODE_SUCCESS) goto _exit;

  if (pStatus->triggerTask != NULL) {
    (void)mstWaitLock(&pStatus->triggerTask->detailStatusLock, true);
    const bool typedRecalcApplicable = (pStatus->triggerTask->metrics.applicableMask & STREAM_METRIC_RECALCULATES) != 0;
    const SSTriggerRuntimeStatus* pLegacy = typedRecalcApplicable ? NULL : pStatus->triggerTask->detailStatus;
    for (int32_t i = 0; pLegacy != NULL && i < taosArrayGetSize(pLegacy->userRecalcs); ++i) {
      const SSTriggerRecalcProgress* pProgress = taosArrayGet(pLegacy->userRecalcs, i);
      if (mstFindRecalcRecord(pRecords, pProgress->recalcId) >= 0) continue;
      const SStmRecalcRecord record = {
          .snapshot =
              {
                  .recalcId = pProgress->recalcId,
                  .start = pProgress->start,
                  .end = pProgress->end,
                  .progressPct = pProgress->progress,
              },
          .typedStatusKnown = false,
      };
      if (taosArrayPush(pRecords, &record) == NULL) {
        code = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
        break;
      }
    }
    taosRUnLockLatch(&pStatus->triggerTask->detailStatusLock);
  }
  if (code != TSDB_CODE_SUCCESS) goto _exit;

  *ppRecords = pRecords;
  pRecords = NULL;

_exit:
  taosArrayDestroy(pRecords);
  return code;
}

static int32_t mstSetStreamRecalculateResBlock(SStreamObj* pStream, const SStmRecalcRecord* pRecord,
                                               SSDataBlock* pBlock, int32_t numOfRows, const SShowObj* pShow) {
  int32_t                      code = 0;
  int32_t                      cols = 0;
  int32_t                      lino = 0;
  const bool                   needMessage = mstStreamShowColRequested(pShow, MND_STREAM_RECALC_MESSAGE_COL_IDX);
  const SStreamRecalcSnapshot* pProgress = &pRecord->snapshot;
  STimeWindow                  range = {.skey = pProgress->start, .ekey = pProgress->end};
  mstConvertRecalcRangePrecision(&range, pStream->pCreate->triggerPrec, TSDB_TIME_PRECISION_MILLI);

  // stream_name
  char streamName[TSDB_TABLE_NAME_LEN + VARSTR_HEADER_SIZE] = {0};
  STR_WITH_MAXSIZE_TO_VARSTR(streamName, mndGetStableStr(pStream->name), sizeof(streamName));
  SColumnInfoData* pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);

  code = colDataSetVal(pColInfo, numOfRows, (const char*)streamName, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // stream id
  char idstr[19 + VARSTR_HEADER_SIZE] = {0};
  snprintf(&idstr[VARSTR_HEADER_SIZE], sizeof(idstr) - VARSTR_HEADER_SIZE, "%" PRIx64, pStream->pCreate->streamId);
  varDataSetLen(idstr, strlen(&idstr[VARSTR_HEADER_SIZE]));
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)idstr, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // recalc id
  snprintf(&idstr[VARSTR_HEADER_SIZE], sizeof(idstr) - VARSTR_HEADER_SIZE, "%" PRIx64, pProgress->recalcId);
  varDataSetLen(idstr, strlen(&idstr[VARSTR_HEADER_SIZE]));
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)idstr, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // start
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)&range.skey, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // end
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)&range.ekey, false);
  TSDB_CHECK_CODE(code, lino, _end);

  // progress
  char          progress[20 + VARSTR_HEADER_SIZE] = {0};
  const int32_t progressPct = pProgress->status == STREAM_RECALC_STATUS_FINISHED ? 100 : pProgress->progressPct;
  const int32_t fraction = pProgress->progressTenths % STREAM_RECALC_PROGRESS_SCALE;
  if (fraction > 0 && progressPct < 100) {
    snprintf(&progress[VARSTR_HEADER_SIZE], sizeof(progress) - VARSTR_HEADER_SIZE, "%d.%d%%", progressPct, fraction);
  } else {
    snprintf(&progress[VARSTR_HEADER_SIZE], sizeof(progress) - VARSTR_HEADER_SIZE, "%d%%", progressPct);
  }
  mstTrace("report recalc progress, recalcId:%" PRIx64 ", progressPct:%d", pProgress->recalcId, progressPct);
  varDataSetLen(progress, strlen(&progress[VARSTR_HEADER_SIZE]));
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, (const char*)progress, false);
  TSDB_CHECK_CODE(code, lino, _end);

  char        status[16 + VARSTR_HEADER_SIZE] = {0};
  const char* pStatus = pRecord->typedStatusKnown ? mstRecalcStatusName(pProgress->status) : NULL;
  if (pStatus != NULL) STR_WITH_MAXSIZE_TO_VARSTR(status, pStatus, sizeof(status));
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, status, pStatus == NULL);
  TSDB_CHECK_CODE(code, lino, _end);

  // request_time
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  if (pRecord->requestTimeMs > 0) {
    code = colDataSetVal(pColInfo, numOfRows, (const char*)&pRecord->requestTimeMs, false);
  } else {
    code = colDataSetVal(pColInfo, numOfRows, NULL, true);
  }
  TSDB_CHECK_CODE(code, lino, _end);

  // message: only rendered for a failed/retrying record; skip even that work
  // when the column is not projected.
  char rawMessage[257] = {0};
  bool messageNull = true;
  if (needMessage) {
    if (pProgress->status == STREAM_RECALC_STATUS_RUNNING && pRecord->retryOrdinal >= 1 &&
        pRecord->retryOrdinal <= 3 && pRecord->errorCode != TSDB_CODE_SUCCESS) {
      (void)snprintf(rawMessage, sizeof(rawMessage), "retrying %d/3: [0x%08" PRIX32 "] %s", pRecord->retryOrdinal,
                     (uint32_t)pRecord->errorCode, tstrerror(pRecord->errorCode));
      messageNull = false;
    } else if (pProgress->status == STREAM_RECALC_STATUS_FAILED && pRecord->errorCode != TSDB_CODE_SUCCESS) {
      (void)snprintf(rawMessage, sizeof(rawMessage), "[0x%08" PRIX32 "] %s", (uint32_t)pRecord->errorCode,
                     tstrerror(pRecord->errorCode));
      messageNull = false;
    }
  }

  char message[256 + VARSTR_HEADER_SIZE] = {0};
  if (!messageNull) STR_WITH_MAXSIZE_TO_VARSTR(message, rawMessage, sizeof(message));
  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  code = colDataSetVal(pColInfo, numOfRows, messageNull ? NULL : message, messageNull);
  TSDB_CHECK_CODE(code, lino, _end);

  pColInfo = taosArrayGet(pBlock->pDataBlock, cols++);
  TSDB_CHECK_NULL(pColInfo, code, lino, _end, terrno);
  const bool hasFinishTime = pRecord->typedStatusKnown && pProgress->finishTimeMs > 0 &&
                             (pProgress->status == STREAM_RECALC_STATUS_FINISHED ||
                              pProgress->status == STREAM_RECALC_STATUS_FAILED);
  code = colDataSetVal(pColInfo, numOfRows, hasFinishTime ? (const char*)&pProgress->finishTimeMs : NULL,
                       !hasFinishTime);
  TSDB_CHECK_CODE(code, lino, _end);
  if (hasFinishTime) {
    mstTrace("report recalc finish time, recalcId:%" PRIx64 ", finishTimeMs:%" PRId64,
             pProgress->recalcId, pProgress->finishTimeMs);
  }

_end:
  if (code) {
    mError("error happens when build stream attr result block, lino:%d, code:%s", lino, tstrerror(code));
  }
  return code;
}

int32_t mstSetStreamRecalculatesResBlock(SStreamObj* pStream, SSDataBlock* pBlock, int32_t* numOfRows,
                                         int32_t rowsCapacity, const SShowObj* pShow) {
  int32_t code = 0;
  int32_t lino = 0;
  int64_t streamId = pStream->pCreate->streamId;
  SArray* pRecords = NULL;

  (void)mstWaitLock(&mStreamMgmt.runtimeLock, true);

  SStmStatus* pStatus = (SStmStatus*)taosHashGet(mStreamMgmt.streamMap, &streamId, sizeof(streamId));
  if (NULL == pStatus) {
    mstsDebug("stream not in streamMap, ignore it, dropped:%d, stopped:%d", atomic_load_8(&pStream->userDropped), atomic_load_8(&pStream->userStopped));
    goto _exit;
  }

  int8_t stopped = atomic_load_8(&pStatus->stopped);
  if (stopped) {
    mstsDebug("stream stopped %d, ignore it", stopped);
    goto _exit;
  }

  TAOS_CHECK_EXIT(mstCopyRecalcViewLocked(pStatus, &pRecords));
  int32_t count = taosArrayGetSize(pRecords);

  if (*numOfRows + count > rowsCapacity) {
    code = blockDataEnsureCapacity(pBlock, *numOfRows + count);
    if (code) {
      mstError("failed to prepare the result block buffer, rows:%d", *numOfRows + count);
      TAOS_CHECK_EXIT(code);
    }
  }

  for (int32_t i = 0; i < count; ++i) {
    const SStmRecalcRecord* pRecord = taosArrayGet(pRecords, i);
    if (pRecord->hidden) continue;

    code = mstSetStreamRecalculateResBlock(pStream, pRecord, pBlock, *numOfRows, pShow);
    if (code == TSDB_CODE_SUCCESS) {
      (*numOfRows)++;
    }
  }

  pBlock->info.rows = *numOfRows;

_exit:

  taosRUnLockLatch(&mStreamMgmt.runtimeLock);
  taosArrayDestroy(pRecords);

  if (code) {
    mError("error happens when build stream recalculates result block, lino:%d, code:%s", lino, tstrerror(code));
  }

  return code;
}

int32_t mstGetScanUidFromSubplan(int64_t streamId, const SSubplan* pSubplan, int64_t* uid) {
  // Security hardening (see "item 194"): nodesStringToNode returns SUCCESS and
  // leaves *pNode NULL when scanPlan is a missing/optional JSON key, and it
  // instantiates whatever NodeType the JSON names. A NULL or wrong-typed node
  // here would be dereferenced right below (pSubplan->pNode) and crash the
  // mnode. Reject non-physical-subplan results instead of walking them.
  if (NULL == pSubplan || QUERY_NODE_PHYSICAL_SUBPLAN != nodeType((SNode*)pSubplan)) {
    mstsError("stream:%" PRId64 " scanPlan decoded to invalid node (null:%d, type:%d)", streamId, (pSubplan == NULL),
              (pSubplan ? nodeType((SNode*)pSubplan) : -1));
    return TSDB_CODE_MND_STREAM_INTERNAL_ERROR;
  }

  // The calc-scan reader root is usually a TABLE_SCAN. For the virtual-stable-agg pushdown the
  // reader is rooted at a partial aggregate (HASH_AGG -> TableScan); only in that case descend
  // through the aggregate to the nested table scan. For every other plan shape, preserve the
  // original behavior of inspecting the root node only, so we never bind to an unrelated nested
  // TABLE_SCAN (which would route the reader to the wrong table). A plan with no resolvable
  // TABLE_SCAN is a legitimate case (the caller treats an unset/zero uid as "no match").
  SPhysiNode* pNode = (SPhysiNode*)pSubplan->pNode;
  while (pNode && nodeType(pNode) == QUERY_NODE_PHYSICAL_PLAN_HASH_AGG) {
    pNode = (SPhysiNode*)nodesListGetNode(pNode->pChildren, 0);
  }
  if (pNode && nodeType(pNode) == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) {
    *uid = ((SScanPhysiNode*)pNode)->uid;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t mstGetScanUidFromPlan(int64_t streamId, void* scanPlan, int64_t* uid) {
  SSubplan* pSubplan = NULL;
  int32_t code = TSDB_CODE_SUCCESS, lino = 0;

  TAOS_CHECK_EXIT(nodesStringToNode(scanPlan, (SNode**)&pSubplan));

  TAOS_CHECK_EXIT(mstGetScanUidFromSubplan(streamId, pSubplan, uid));

_exit:

  if (code) {
    mstsError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }

  nodesDestroyNode((SNode *)pSubplan);

  return code;
}

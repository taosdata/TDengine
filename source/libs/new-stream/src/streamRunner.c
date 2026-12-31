/*
 * Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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

#include "streamRunner.h"
#include "cmdnodes.h"
#include "dataSink.h"
#include "dataSinkMgt.h"
#include "executor.h"
#include "osMemory.h"
#include "scalar.h"
#include "stream.h"
#include "streamInt.h"
#include "streamTaskStats.h"
#include "taoserror.h"
#include "tarray.h"
#include "tcommon.h"
#include "tdatablock.h"
#include "tglobal.h"
#include "ttime.h"

#define STREAM_RUNNER_MEMORY_SAMPLE_INTERVAL_US 1000000LL

// All Runner tasks share one recycle timer and a queue linking nodes embedded in their execution slots.
// Enqueue with execMgr.lock held before acquiring the queue lock. The timer copies only the slot identity
// for lookup and releases the queue lock before looking up the task or acquiring execMgr.lock.
static SRWLatch                         gRunnerFetchAbortLock;
static TD_DLIST(SStreamRunnerFetchAbort) gRunnerPendingFetchAborts;

static void stRunnerRetryPendingFetchAborts(int64_t startMonoUs);
static int32_t stRunnerFinishFetchAbort(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec, int32_t code,
                                       bool reuseExec);

static void stRunnerRecordInput(void* param, uint64_t rows, uint64_t blocks) {
  stTaskStatsRecordRunnerInput(param, rows, blocks, streamTaskGetMonotonicUs());
}

typedef struct {
  int64_t  startMonoUs;
  uint64_t durationUs;
  bool     active;
} SRunnerBlockingStats;

struct SStreamRunnerGroupedContinuation {
  SSTriggerGroupCalcInfo* pActiveGroup;
  SSHashObj*              pSettledGids;
  int64_t                 activeGid;
  int32_t                 nextGroupIdx;
  bool                    retained;
  bool                    inUse;
  bool                    runnerEogBatch;
  bool                    eofPending;
  SStreamRunnerFetchBatch pending;  // owns at most one DATA block and its lineage, never EOGs
};

#define STREAM_RUNNER_EOG_BATCH_WORK_US 1000

// A top calculation owns its executor, current operator block and notification state while its write is pending.
// Each level records only its next write. Work before that write (including force output) runs exactly once.
typedef enum {
  RESULT_NEW,
  RESULT_LEGACY_PREVIOUS_GROUP,
  RESULT_LEGACY_BLOCK,
  RESULT_LEGACY_LAST_GROUP,
  RESULT_GROUP_END,
  RESULT_GROUP_BLOCK,
  RESULT_CREATE_ONLY,
  RESULT_EXTERNAL_BLOCK,
  RESULT_FORCE_BLOCK,
  RESULT_SINGLE_BLOCK,
  RESULT_FINAL_BLOCK
} ERunnerResultStep;

typedef struct {
  SSDataBlock* block;
  uint64_t     rows;
  uint64_t     offset;
  int32_t      startWinIdx;
  int32_t      winIdx;
} SRunnerNotifyBatch;

struct SStreamRunnerResultState {
  SStreamResultWait*          wait;
  SStreamRunnerTaskExecution* exec;
  ERunnerResultStep           step;
  int32_t                     winNum;
  int32_t                     nextOutIdx;
  bool                        createTable;
  bool                        failureClassified;
  uint64_t                    calcDurationUs;
  uint64_t                    completedCalcDurationUs;
  uint64_t                    currentWindowCalcDurationUs;
  uint64_t                    windowCalcMaxUs;
  int32_t                     calcWindowIdx;
  int32_t                     firstWinIdx;
  SSDataBlock*                forceBlock;
  SSDataBlock*                block;
  SRunnerNotifyBatch          notify;
  SArray*                     overlapNotify;  // SRunnerNotifyBatch per window in the current group
  bool                        finished;
  SSHashObj*                  settledGids;
  SSTriggerGroupCalcInfo*     activeGroup;
  SSTriggerGroupCalcInfo*     publishedGroup;
  int64_t                     activeGid;
  int64_t                     publishedGid;
  SArray*                     publishedWinIdx;
  int32_t                     nextGroupIdx;
  int32_t                     groupNextOutIdx;
  bool                        activeCreateTable;
  bool                        finalizeFlush;
  int32_t                     externalStep;
  int32_t                     externalStart;
  int32_t                     mergeStep;
  SSDataBlock*                mergeBlock;
  bool                        writing;
  bool                        retryCreate;
  SStreamDataInserterInfo     insert;
  int32_t                     timeAlignBatchEnd;
  int32_t                     timeAlignBatchChecked;
  bool                        timeAlignBatchBlocked;
};

typedef enum {
  STREAM_RUNNER_ACQUIRE_BRAND_NEW = 0,
  STREAM_RUNNER_ACQUIRE_RETAINED_CONTINUATION,
  STREAM_RUNNER_ACQUIRE_LEGACY_FREE_REUSE,
  STREAM_RUNNER_ACQUIRE_OBSERVER,
  // Appended: inserting above would renumber the members dev already has.
  STREAM_RUNNER_ACQUIRE_ABORT_FETCH,
  STREAM_RUNNER_ACQUIRE_ALIGNED_PRECREATE,
} EStreamRunnerAcquireMode;

static void stRunnerRecordBlocking(void* param, bool blocking) {
  SRunnerBlockingStats* pStats = param;
  int64_t               nowMonoUs = streamTaskGetMonotonicUs();
  if (blocking) {
    if (!pStats->active) {
      pStats->startMonoUs = nowMonoUs;
      pStats->active = true;
    }
    return;
  }

  if (pStats->active) {
    if (nowMonoUs >= pStats->startMonoUs) {
      uint64_t durationUs = (uint64_t)(nowMonoUs - pStats->startMonoUs);
      pStats->durationUs = UINT64_MAX - pStats->durationUs < durationUs ? UINT64_MAX : pStats->durationUs + durationUs;
    }
    pStats->active = false;
  }
}

static void stRunnerTimeAlignStatAdd(uint64_t* pValue, uint64_t delta) {
  *pValue = UINT64_MAX - *pValue < delta ? UINT64_MAX : *pValue + delta;
}

static int64_t stRunnerTimeAlignSinkNotifyStart(const SStreamRunnerTask* pTask) {
  return BIT_FLAG_TEST_MASK(pTask->addOptions, STREAM_OPTION_TIME_ALIGN) ? streamTaskGetMonotonicUs() : 0;
}

static void stRunnerRecordTimeAlignSinkNotify(SStreamRunnerTaskExecution* pExec, int64_t startMonoUs) {
  if (startMonoUs == 0) return;
  int64_t endMonoUs = streamTaskGetMonotonicUs();
  if (endMonoUs >= startMonoUs) {
    stRunnerTimeAlignStatAdd(&pExec->runtimeInfo.timeAlignStats.sinkNotifyDurationUs,
                             (uint64_t)(endMonoUs - startMonoUs));
  }
}

#define STREAM_RUNNER_PERIOD_LOG_BUFFER_SIZE 4096
#define STREAM_RUNNER_PERIOD_LOG_FORMAT                                                                               \
  "record=task_period task_type=runner stream_id=%" PRId64 " task_id=%" PRId64 " serious_id=%" PRId64                 \
  " node_id=%d status=%s stats_start_at=%" PRId64 " uptime_ms=%" PRId64 " stats_window_ms=%" PRId64                   \
  " calc_request_count=%" PRIu64 " logical_window_count=%" PRIu64 " input_rows=%" PRIu64 " input_blocks=%" PRIu64     \
  " output_rows=%" PRIu64 " output_blocks=%" PRIu64 " no_result_window_count=%" PRIu64 " calc_failure_count=%" PRIu64 \
  " sink_failure_count=%" PRIu64 " notify_failure_count=%" PRIu64                                                     \
  " input_rows_per_sec=%.3f input_blocks_per_sec=%.3f"                                                                \
  " output_rows_per_sec=%.3f output_blocks_per_sec=%.3f calc_duration_samples=%" PRIu64                               \
  " calc_duration_avg_ms=%s calc_duration_max_ms=%s calc_duration_lifetime_max_ms=%s"                                 \
  " calc_duration_lifetime_max_at=%s result_latency_samples=%" PRIu64                                                 \
  " result_latency_avg_ms=%s result_latency_max_ms=%s result_latency_lifetime_max_ms=%s"                              \
  " result_latency_lifetime_max_at=%s free_exec_count=%s running_exec_count=%s parallel_execution_limit=%s"           \
  " last_calc_at=%s last_result_at=%s last_output_at=%s runner_owned_memory_bytes_estimate=%s executor_memory_bytes_estimate=%s stats_overflow=%s"

static int32_t stRunnerFormatOptionalI64(char* pBuffer, int32_t bufferSize, bool valid, int64_t value) {
  int32_t len = valid ? snprintf(pBuffer, bufferSize, "%" PRId64, value) : snprintf(pBuffer, bufferSize, "NA");
  return len < 0 || len >= bufferSize ? TSDB_CODE_OUT_OF_BUFFER : TSDB_CODE_SUCCESS;
}

static int32_t stRunnerFormatOptionalMs(char* pBuffer, int32_t bufferSize, bool valid, double valueMs) {
  int32_t len = valid ? snprintf(pBuffer, bufferSize, "%.3f", valueMs) : snprintf(pBuffer, bufferSize, "NA");
  return len < 0 || len >= bufferSize ? TSDB_CODE_OUT_OF_BUFFER : TSDB_CODE_SUCCESS;
}

static bool stRunnerAddMemoryBytes(int64_t *pTotal, size_t bytes) {
  if (bytes > INT64_MAX || *pTotal > INT64_MAX - (int64_t)bytes) return false;
  *pTotal += (int64_t)bytes;
  return true;
}

/* The executor estimate is published only through the DEBUG period log, while qGetTaskMemorySize()
 * walks the whole operator tree (one taosMemSize() call per operator pointer) and emits one qDebug()
 * line per operator.  The walk is therefore only performed when query debug logging is enabled; the
 * last published snapshot is kept otherwise. */
static bool stRunnerExecutorMemorySamplingEnabled(void) { return (qDebugFlag & DEBUG_DEBUG) != 0; }

/* A fresh exec reports a valid 0 bytes for its executor, which means "this slot has no executor
 * yet" rather than "an executor without memory".  Once an executor is created the value is
 * unknown until the next successful sample, because the walk is skipped when query debug logging
 * is disabled; publishing the initial 0 would misreport the executor memory. */
static void stRunnerInvalidateExecutorMemorySnapshot(SStreamRunnerTaskExecution* pExec) {
  pExec->executorMemoryBytes = 0;
  pExec->executorMemoryValid = false;
}

static void stRunnerRefreshMemorySnapshot(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec) {
  int64_t nowMonoUs = streamTaskGetMonotonicUs();
  if (pExec->memorySnapshotPublished && nowMonoUs >= pExec->memorySnapshotAtMonoUs &&
      nowMonoUs - pExec->memorySnapshotAtMonoUs < STREAM_RUNNER_MEMORY_SAMPLE_INTERVAL_US) {
    return;
  }

  size_t outputBytes = pExec->pOutBlock == NULL ? 0 : blockDataGetMemorySize(pExec->pOutBlock);
  pExec->outputMemoryValid = outputBytes <= INT64_MAX;
  pExec->outputMemoryBytes = pExec->outputMemoryValid ? (int64_t)outputBytes : 0;

  bool    executorSampled = false;
  int32_t code = TSDB_CODE_SUCCESS;
  if (stRunnerExecutorMemorySamplingEnabled()) {
    int64_t executorBytes = 0;
    code = pExec->pExecutor == NULL ? TSDB_CODE_SUCCESS
                                    : qGetTaskMemorySize((qTaskInfo_t)pExec->pExecutor, &executorBytes);
    pExec->executorMemoryValid = code == TSDB_CODE_SUCCESS && executorBytes >= 0;
    pExec->executorMemoryBytes = pExec->executorMemoryValid ? executorBytes : 0;
    executorSampled = true;
  }

  pExec->memorySnapshotAtMonoUs = nowMonoUs;
  pExec->memorySnapshotPublished = true;
  if (!pExec->outputMemoryValid || (executorSampled && !pExec->executorMemoryValid)) {
    ST_TASK_WLOG("failed to sample runner memory, execId:%d, outputValid:%d, executorValid:%d, code:%d",
                 pExec->runtimeInfo.execId, pExec->outputMemoryValid, pExec->executorMemoryValid, code);
  } else if (executorSampled) {
    ST_TASK_DLOG("sampled runner memory, execId:%d, outputBytes:%" PRId64 ", executorBytes:%" PRId64,
                 pExec->runtimeInfo.execId, pExec->outputMemoryBytes, pExec->executorMemoryBytes);
  }
}

static bool stRunnerGetMemoryEstimate(const SList *pList, int64_t *pTotal) {
  if (pList == NULL || pTotal == NULL) return false;
  if (!stRunnerAddMemoryBytes(pTotal, sizeof(*pList))) return false;
  for (SListNode *pNode = listHead(pList); pNode != NULL; pNode = TD_DLIST_NODE_NEXT(pNode)) {
    if (!stRunnerAddMemoryBytes(pTotal, sizeof(*pNode) + (size_t)listEleSize(pList))) return false;
    const SStreamRunnerTaskExecution *pExec = (const SStreamRunnerTaskExecution *)pNode->data;
    if (!pExec->outputMemoryValid || !stRunnerAddMemoryBytes(pTotal, (size_t)pExec->outputMemoryBytes)) {
      return false;
    }
  }
  return true;
}

static bool stRunnerGetExecutorMemoryEstimate(const SList *pList, int64_t *pTotal) {
  if (pList == NULL || pTotal == NULL) return false;
  for (SListNode *pNode = listHead(pList); pNode != NULL; pNode = TD_DLIST_NODE_NEXT(pNode)) {
    const SStreamRunnerTaskExecution *pExec = (const SStreamRunnerTaskExecution *)pNode->data;
    if (!pExec->executorMemoryValid || !stRunnerAddMemoryBytes(pTotal, (size_t)pExec->executorMemoryBytes)) {
      return false;
    }
  }
  return true;
}

int32_t stRunnerTaskLogStats(SStreamRunnerTask* pTask, const SStreamTaskPeriodSnapshot* pSnapshot) {
  if (pTask == NULL || pSnapshot == NULL || pTask->task.type != STREAM_RUNNER_TASK ||
      pSnapshot->taskType != STREAM_RUNNER_TASK || pSnapshot->statsWindowMs <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  bool         execSnapshotValid = false;
  int32_t      freeExecCount = 0;
  int32_t      runningExecCount = 0;
  int32_t      parallelExecutionLimit = 0;
  int64_t      ownedMemoryBytesEstimate = 0;
  bool         ownedMemoryValid = false;
  int64_t      executorMemoryBytesEstimate = 0;
  bool         executorMemoryValid = false;
  SStreamTask* pOwner = NULL;
  void*        taskAddr = NULL;
  // Heartbeat holds pStream->lock, which keeps the list node and base identity alive. The task-map handle protects
  // execMgr through formatting and logging because its release may complete a pending undeploy.
  if (gStreamMgmt.taskMap != NULL &&
      streamAcquireTask(pTask->task.streamId, pTask->task.taskId, &pOwner, &taskAddr) == TSDB_CODE_SUCCESS &&
      pOwner == &pTask->task) {
    if (pTask->execMgr.stateLockInited && taosThreadMutexLock(&pTask->execMgr.stateLock) == TSDB_CODE_SUCCESS) {
      if (pTask->execMgr.lockInited && taosThreadMutexLock(&pTask->execMgr.lock) == TSDB_CODE_SUCCESS) {
        if (pTask->execMgr.pFreeExecs != NULL && pTask->execMgr.pRunningExecs != NULL) {
          freeExecCount = listNEles(pTask->execMgr.pFreeExecs);
          runningExecCount = listNEles(pTask->execMgr.pRunningExecs);
          parallelExecutionLimit = pTask->parallelExecutionNun;
          execSnapshotValid = true;
          ownedMemoryValid = stRunnerGetMemoryEstimate(pTask->execMgr.pFreeExecs, &ownedMemoryBytesEstimate) &&
                             stRunnerGetMemoryEstimate(pTask->execMgr.pRunningExecs, &ownedMemoryBytesEstimate);
          executorMemoryValid =
              stRunnerGetExecutorMemoryEstimate(pTask->execMgr.pFreeExecs, &executorMemoryBytesEstimate) &&
              stRunnerGetExecutorMemoryEstimate(pTask->execMgr.pRunningExecs, &executorMemoryBytesEstimate);
        }
        if (taosThreadMutexUnlock(&pTask->execMgr.lock) != TSDB_CODE_SUCCESS) execSnapshotValid = false;
      }
      if (taosThreadMutexUnlock(&pTask->execMgr.stateLock) != TSDB_CODE_SUCCESS) execSnapshotValid = false;
    }
  } else if (taskAddr != NULL) {
    streamReleaseTask(taskAddr);
    taskAddr = NULL;
  }

  const SStreamRunnerPeriodStats*   pPeriod = &pSnapshot->period.runner;
  const SStreamRunnerPeriodStats*   pCumulative = &pSnapshot->cumulative.runner;
  const SStreamRunnerGaugeSnapshot* pGauges = &pSnapshot->runnerGauges;
  char                              calcAvgMs[32] = {0};
  char                              calcMaxMs[32] = {0};
  char                              calcLifetimeMaxMs[32] = {0};
  char                              calcLifetimeMaxAt[32] = {0};
  char                              resultAvgMs[32] = {0};
  char                              resultMaxMs[32] = {0};
  char                              resultLifetimeMaxMs[32] = {0};
  char                              resultLifetimeMaxAt[32] = {0};
  char                              lastCalcAt[32] = {0};
  char                              lastResultAt[32] = {0};
  char                              lastOutputAt[32] = {0};
  char                              freeExecCountValue[32] = {0};
  char                              runningExecCountValue[32] = {0};
  char                              parallelExecutionLimitValue[32] = {0};
  char                              ownedMemoryBytesEstimateValue[32] = {0};
  char                              executorMemoryBytesEstimateValue[32] = {0};

  int32_t code = stRunnerFormatOptionalMs(
      calcAvgMs, sizeof(calcAvgMs), pPeriod->calcDuration.samples > 0,
      pPeriod->calcDuration.samples > 0
          ? (double)pPeriod->calcDuration.totalUs / (double)pPeriod->calcDuration.samples / 1000.0
          : 0.0);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  code = stRunnerFormatOptionalI64(executorMemoryBytesEstimateValue, sizeof(executorMemoryBytesEstimateValue),
                                   executorMemoryValid, executorMemoryBytesEstimate);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  code = stRunnerFormatOptionalI64(ownedMemoryBytesEstimateValue, sizeof(ownedMemoryBytesEstimateValue),
                                   ownedMemoryValid, ownedMemoryBytesEstimate);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  code = stRunnerFormatOptionalMs(calcMaxMs, sizeof(calcMaxMs), pPeriod->calcDuration.samples > 0,
                                  (double)pPeriod->calcDuration.maxUs / 1000.0);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  code = stRunnerFormatOptionalMs(calcLifetimeMaxMs, sizeof(calcLifetimeMaxMs), pCumulative->calcDuration.samples > 0,
                                  (double)pCumulative->calcDuration.maxUs / 1000.0);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  code = stRunnerFormatOptionalI64(calcLifetimeMaxAt, sizeof(calcLifetimeMaxAt), pCumulative->calcDuration.samples > 0,
                                   pCumulative->calcDuration.maxAtMs);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  code = stRunnerFormatOptionalMs(
      resultAvgMs, sizeof(resultAvgMs), pPeriod->resultLatency.samples > 0,
      pPeriod->resultLatency.samples > 0
          ? (double)pPeriod->resultLatency.totalUs / (double)pPeriod->resultLatency.samples / 1000.0
          : 0.0);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  code = stRunnerFormatOptionalMs(resultMaxMs, sizeof(resultMaxMs), pPeriod->resultLatency.samples > 0,
                                  (double)pPeriod->resultLatency.maxUs / 1000.0);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  code =
      stRunnerFormatOptionalMs(resultLifetimeMaxMs, sizeof(resultLifetimeMaxMs), pCumulative->resultLatency.samples > 0,
                               (double)pCumulative->resultLatency.maxUs / 1000.0);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  code = stRunnerFormatOptionalI64(resultLifetimeMaxAt, sizeof(resultLifetimeMaxAt),
                                   pCumulative->resultLatency.samples > 0, pCumulative->resultLatency.maxAtMs);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  code = stRunnerFormatOptionalI64(lastCalcAt, sizeof(lastCalcAt), pGauges->lastCalcAtMs > 0, pGauges->lastCalcAtMs);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  code = stRunnerFormatOptionalI64(lastResultAt, sizeof(lastResultAt), pGauges->lastResultAtMs > 0,
                                   pGauges->lastResultAtMs);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  code = stRunnerFormatOptionalI64(lastOutputAt, sizeof(lastOutputAt), pGauges->lastOutputAtMs > 0,
                                   pGauges->lastOutputAtMs);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  code = stRunnerFormatOptionalI64(freeExecCountValue, sizeof(freeExecCountValue), execSnapshotValid, freeExecCount);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  code = stRunnerFormatOptionalI64(runningExecCountValue, sizeof(runningExecCountValue), execSnapshotValid,
                                   runningExecCount);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  code = stRunnerFormatOptionalI64(parallelExecutionLimitValue, sizeof(parallelExecutionLimitValue), execSnapshotValid,
                                   parallelExecutionLimit);
  if (code != TSDB_CODE_SUCCESS) goto _exit;

  const double seconds = (double)pSnapshot->statsWindowMs / 1000.0;
  const char*  pStatus = pTask->task.status >= STREAM_STATUS_UNDEPLOYED && pTask->task.status <= STREAM_STATUS_DROPPING
                             ? gStreamStatusStr[pTask->task.status]
                             : "Unknown";
  char         line[STREAM_RUNNER_PERIOD_LOG_BUFFER_SIZE] = {0};
  int32_t      len = snprintf(
      line, sizeof(line), STREAM_RUNNER_PERIOD_LOG_FORMAT, pTask->task.streamId, pTask->task.taskId,
      pTask->task.seriousId, pTask->task.nodeId, pStatus, pSnapshot->statsStartAtMs, pSnapshot->uptimeMs,
      pSnapshot->statsWindowMs, pPeriod->calcRequestCount, pPeriod->logicalWindowCount, pPeriod->inputRows,
      pPeriod->inputBlocks, pPeriod->outputRows, pPeriod->outputBlocks, pPeriod->noResultWindowCount,
      pPeriod->calcFailureCount, pPeriod->sinkFailureCount, pPeriod->notifyFailureCount,
      (double)pPeriod->inputRows / seconds, (double)pPeriod->inputBlocks / seconds,
      (double)pPeriod->outputRows / seconds, (double)pPeriod->outputBlocks / seconds, pPeriod->calcDuration.samples,
      calcAvgMs, calcMaxMs, calcLifetimeMaxMs, calcLifetimeMaxAt, pPeriod->resultLatency.samples, resultAvgMs,
      resultMaxMs, resultLifetimeMaxMs, resultLifetimeMaxAt, freeExecCountValue, runningExecCountValue,
      parallelExecutionLimitValue, lastCalcAt, lastResultAt, lastOutputAt, ownedMemoryBytesEstimateValue,
      executorMemoryBytesEstimateValue, pSnapshot->statsOverflow ? "true" : "false");
  if (len < 0 || len >= sizeof(line)) {
    code = TSDB_CODE_OUT_OF_BUFFER;
    goto _exit;
  }

  ST_TASK_DLOG("%s", line);
  code = TSDB_CODE_SUCCESS;

_exit:
  if (taskAddr != NULL) streamReleaseTask(taskAddr);
  return code;
}

static int32_t stRunnerInitTaskExecMgr(SStreamRunnerTask* pTask, const SStreamRunnerDeployMsg* pMsg) {
  SStreamRunnerTaskExecMgr*  pMgr = &pTask->execMgr;
  SStreamRunnerTaskExecution exec = {
      .pExecutor = NULL, .pPlan = pTask->pPlan, .outputMemoryValid = true, .executorMemoryValid = true};
  // decode plan into queryPlan
  int32_t code = 0, lino = 0;
  code = taosThreadMutexInit(&pMgr->lock, 0);
  if (code != 0) {
    ST_TASK_ELOG("failed to init stream runner task mgr mutex, code:%s", tstrerror(code));
    return code;
  }

  pMgr->lockInited = true;

  code = taosThreadMutexInit(&pMgr->stateLock, 0);
  if (code != 0) {
    ST_TASK_ELOG("failed to init stream runner task state mutex, code:%s", tstrerror(code));
    TAOS_UNUSED(taosThreadMutexDestroy(&pMgr->lock));
    pMgr->lockInited = false;
    return code;
  }
  pMgr->stateLockInited = true;
  
  code = taosThreadMutexLock(&pMgr->lock);
  if(code != 0) {
    ST_TASK_ELOG("failed to lock stream runner task mgr mutex, code:%s", tstrerror(code));
    TAOS_UNUSED(taosThreadMutexDestroy(&pMgr->stateLock));
    pMgr->stateLockInited = false;
    TAOS_UNUSED(taosThreadMutexDestroy(&pMgr->lock));
    pMgr->lockInited = false;
    return code;
  }
  pMgr->pFreeExecs = tdListNew(sizeof(SStreamRunnerTaskExecution));
  TSDB_CHECK_NULL(pMgr->pFreeExecs, code, lino, _exit, terrno);

  exec.runtimeInfo.vtableDeployGot = &pTask->vtableDeployGot;
  exec.runtimeInfo.pInputStatsParam = pTask->pStats;
  exec.runtimeInfo.inputStatsFp = stRunnerRecordInput;

  for (int32_t i = 0; i < pTask->parallelExecutionNun && code == 0; ++i) {
    exec.runtimeInfo.execId = i + pTask->task.deployId * pTask->parallelExecutionNun;
    if (pMsg->outTblType == TSDB_NORMAL_TABLE) {
      tstrncpy(exec.tbname, pMsg->outTblName, sizeof(exec.tbname));
    }
    ST_TASK_DLOG("init task exec mgr with execId:%d, topTask:%d, deployId: %d", exec.runtimeInfo.execId, pTask->topTask,
		    pTask->task.deployId);
    code = tdListAppend(pMgr->pFreeExecs, &exec);
    if (code != 0) {
      ST_TASK_ELOG("failed to append task exec mgr:%s", tstrerror(code));
      TAOS_CHECK_EXIT(code);
    }
  }

  pMgr->pRunningExecs = tdListNew(sizeof(SStreamRunnerTaskExecution));
  if (!pMgr->pRunningExecs) {
    code = terrno;
    goto _exit;
  }

_exit:

  taosThreadMutexUnlock(&pMgr->lock);
  if (code != TSDB_CODE_SUCCESS && pMgr->stateLockInited) {
    TAOS_UNUSED(taosThreadMutexDestroy(&pMgr->stateLock));
    pMgr->stateLockInited = false;
  }
  
  return code;
}

static void stRunnerCleanupCalcRequestRuntime(SStreamRuntimeInfo* pRuntimeInfo);

static void stRunnerDestroyGroupedContinuation(SStreamRunnerTaskExecution* pExec) {
  if (pExec == NULL || pExec->pGroupedContinuation == NULL) return;

  SStreamRunnerGroupedContinuation* pContinuation = pExec->pGroupedContinuation;
  pContinuation->pActiveGroup = NULL;
  pContinuation->activeGid = 0;
  pContinuation->retained = false;
  pContinuation->inUse = false;
  tSimpleHashCleanup(pContinuation->pSettledGids);
  pContinuation->pSettledGids = NULL;
  tDestroySStreamRunnerFetchBatch(&pContinuation->pending);
  taosMemoryFree(pContinuation);
  pExec->pGroupedContinuation = NULL;
}

static void stRunnerDestroyRuntimeInfo(SStreamRuntimeInfo* pRuntime) {
  stRunnerCleanupCalcRequestRuntime(pRuntime);
  tDestroyStRtFuncInfo(&pRuntime->funcInfo);
  // The execution owns requests not yet collected by heartbeat and unconsumed responses.
  taosArrayDestroy(pRuntime->vtableDeployInfo.addVgIds);
  pRuntime->vtableDeployInfo.addVgIds = NULL;
  taosArrayDestroy(pRuntime->vtableDeployInfo.addedVgInfo);
  pRuntime->vtableDeployInfo.addedVgInfo = NULL;
}

static void stRunnerRemovePendingFetchAbort(SStreamRunnerTaskExecution* pExec) {
  if (!pExec->fetchAbortPending) return;
  taosWLockLatch(&gRunnerFetchAbortLock);
  if (pExec->fetchAbort.queued) {
    TD_DLIST_POP(&gRunnerPendingFetchAborts, &pExec->fetchAbort);
    pExec->fetchAbort.queued = false;
  }
  taosWUnLockLatch(&gRunnerFetchAbortLock);
  pExec->fetchAbortPending = false;
}

// Drop a retry token whose owning stream/task is gone. The slot may already be unreachable,
// so locate the node by identity and let the slot destructor clear fetchAbortPending later.
static void stRunnerDropPendingFetchAbort(const SStreamRunnerFetchAbort* pKey) {
  taosWLockLatch(&gRunnerFetchAbortLock);
  for (SStreamRunnerFetchAbort* pNode = TD_DLIST_TAIL(&gRunnerPendingFetchAborts);
       pNode != NULL; pNode = TD_DLIST_NODE_PREV(pNode)) {
    if (pNode->streamId != pKey->streamId || pNode->taskId != pKey->taskId ||
        pNode->seriousId != pKey->seriousId || pNode->execId != pKey->execId) {
      continue;
    }

    TD_DLIST_POP(&gRunnerPendingFetchAborts, pNode);
    pNode->queued = false;
    break;
  }
  taosWUnLockLatch(&gRunnerFetchAbortLock);
}

static void stRunnerDestroyTaskExecution(void* pExec) {
  SStreamRunnerTaskExecution* pExecution = pExec;
  stRunnerRemovePendingFetchAbort(pExecution);
  pExecution->pPlan = NULL;
  streamDestroyExecTask(pExecution->pExecutor);
  dsDestroyDataSinker(pExecution->pSinkHandle);
  stRunnerDestroyGroupedContinuation(pExecution);
  stRunnerDestroyRuntimeInfo(&pExecution->runtimeInfo);
  blockDataDestroy(pExecution->pOutBlock);
}

static int32_t stRunnerTaskAcquireExec(SStreamRunnerTask* pTask, int32_t execId, EStreamRunnerAcquireMode mode,
                                       SStreamRunnerTaskExecution** ppExec) {
  SStreamRunnerTaskExecMgr* pMgr = &pTask->execMgr;
  int32_t                   code = TSDB_CODE_SUCCESS;
  *ppExec = NULL;
  code = taosThreadMutexLock(&pMgr->lock);
  if (code != 0) {
    ST_TASK_ELOG("failed to lock stream runner task exec mgr mutex, code:%s", tstrerror(code));
    return code;
  }
  ST_TASK_DLOG("get task exec with execId:%d mode:%d", execId, mode);
  bool brandNew = mode == STREAM_RUNNER_ACQUIRE_BRAND_NEW || mode == STREAM_RUNNER_ACQUIRE_ALIGNED_PRECREATE;
  if (brandNew || mode == STREAM_RUNNER_ACQUIRE_LEGACY_FREE_REUSE) {
    SListNode* pNode = tdListGetHead(pMgr->pFreeExecs);
    while (pNode) {
      SStreamRunnerTaskExecution* pExec = (SStreamRunnerTaskExecution*)pNode->data;
      if ((execId == -1 && brandNew) || pExec->runtimeInfo.execId == execId) {
        if (pExec->pGroupedContinuation != NULL) {
          code = TSDB_CODE_STREAM_TASK_IVLD_STATUS;
          goto _exit;
        }
        pNode = tdListPopNode(pMgr->pFreeExecs, pNode);
        tdListAppendNode(pMgr->pRunningExecs, pNode);
        *ppExec = (SStreamRunnerTaskExecution*)pNode->data;
        (*ppExec)->idleSinceMonoUs = 0;
        goto _exit;
      }
      pNode = pNode->dl_next_;
    }
  }
  // An earlier timed-out dispatch can still own the only replica. Let the Trigger back off.
  if (mode == STREAM_RUNNER_ACQUIRE_ALIGNED_PRECREATE && listNEles(pMgr->pRunningExecs)) {
    code = TSDB_CODE_STREAM_INPUTQ_FULL;
    goto _exit;
  }
  const bool recoverPendingAbort = brandNew && execId != -1;
  if (recoverPendingAbort || mode == STREAM_RUNNER_ACQUIRE_RETAINED_CONTINUATION ||
      mode == STREAM_RUNNER_ACQUIRE_ABORT_FETCH) {
    SListNode* pNode = tdListGetHead(pMgr->pRunningExecs);
    while (pNode) {
      SStreamRunnerTaskExecution* pExec = (SStreamRunnerTaskExecution*)pNode->data;
      if (pExec->runtimeInfo.execId == execId) {
        // An active calculation can publish its continuation outside the execution manager lock.
        if (recoverPendingAbort && !pExec->fetchAbortPending) {
          code = TSDB_CODE_STREAM_TASK_IVLD_STATUS;
          ST_TASK_DLOG("new runner calculation cannot reuse active execution, execId:%d", execId);
          goto _exit;
        }
        SStreamRunnerGroupedContinuation* pContinuation = pExec->pGroupedContinuation;
        if (recoverPendingAbort &&
            (pContinuation == NULL || pContinuation->inUse || qTaskIsExecuting(pExec->pExecutor))) {
          code = TSDB_CODE_QRY_IN_EXEC;
        } else if (pContinuation == NULL || !pContinuation->retained || pContinuation->inUse) {
          code = TSDB_CODE_STREAM_TASK_IVLD_STATUS;
        } else if (mode == STREAM_RUNNER_ACQUIRE_RETAINED_CONTINUATION &&
                   (pExec->fetchAbortPending || qTaskIsExecuting(pExec->pExecutor))) {
          code = TSDB_CODE_QRY_IN_EXEC;
        } else {
          pContinuation->inUse = true;
          *ppExec = pExec;
        }
        goto _exit;
      }
      pNode = pNode->dl_next_;
    }
  } else if (mode == STREAM_RUNNER_ACQUIRE_OBSERVER) {
    SListNode* pNode = tdListGetHead(pMgr->pFreeExecs);
    while (pNode) {
      SStreamRunnerTaskExecution* pExec = (SStreamRunnerTaskExecution*)pNode->data;
      if (execId == -1 || pExec->runtimeInfo.execId == execId) {
        *ppExec = pExec;
        goto _exit;
      }
      pNode = pNode->dl_next_;
    }
    if (execId != -1) {
      pNode = tdListGetHead(pMgr->pRunningExecs);
      while (pNode) {
        SStreamRunnerTaskExecution* pExec = (SStreamRunnerTaskExecution*)pNode->data;
        if (pExec->runtimeInfo.execId == execId) {
          *ppExec = pExec;
          goto _exit;
        }
        pNode = pNode->dl_next_;
      }
    }
  }

  code = TSDB_CODE_STREAM_TASK_IVLD_STATUS;

_exit:
  
  TAOS_UNUSED(taosThreadMutexUnlock(&pMgr->lock));
  if (*ppExec) ST_TASK_DLOG("get exec task with execId: %d", (*ppExec)->runtimeInfo.execId);
  return code;
}

static void stRunnerTaskDestroyIdleExecutor(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec);

static void stRunnerTaskReleaseExec(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec) {
  SStreamRunnerTaskExecMgr* pMgr = &pTask->execMgr;
  int32_t code = (taosThreadMutexLock(&pMgr->lock));
  if (code != 0) {
    ST_TASK_ELOG("failed to lock stream runner task exec mgr mutex, code:%s", tstrerror(code));
    return;
  }
  stRunnerRemovePendingFetchAbort(pExec);
  if (pExec->resetFailed && pExec->everBuilt) stRunnerTaskDestroyIdleExecutor(pTask, pExec);
  stRunnerRefreshMemorySnapshot(pTask, pExec);
  pExec->idleSinceMonoUs = pExec->pExecutor != NULL ? streamTaskGetMonotonicUs() : 0;
  SListNode* pNode = listNode(pExec);
  pNode = tdListPopNode(pMgr->pRunningExecs, pNode);
  tdListPrependNode(pMgr->pFreeExecs, pNode);
  TAOS_UNUSED(taosThreadMutexUnlock(&pMgr->lock));
}

/*
 * Idle executor recycling.
 *
 * A built executor keeps its operator state and buffers (most notably the sys-table scan result
 * buffers) until undeploy. On a node with hundreds of streams and several execution slots per
 * runner task, that is several GB of idle memory. Once a slot has been idle for
 * streamRunnerExecIdleTtlSec, destroy only the heavyweight executor-side objects; the slot, the
 * serialized plan (pTask->pPlan), the output parameters and the runtime identity stay local, so
 * the next request rebuilds the executor in stRunnerBuildTask() without contacting mnode.
 *
 * A slot is skipped while it still owns pending vtable deploy requests/responses: those arrays are
 * consumed asynchronously by heartbeat and must survive.
 */
static bool stRunnerExecRecycleAllowed(SStreamRunnerTaskExecution* pExec) {
  if (pExec->pExecutor == NULL || pExec->pGroupedContinuation != NULL) return false;
  if (atomic_load_ptr(&pExec->runtimeInfo.vtableDeployInfo.addVgIds) != NULL) return false;
  if (atomic_load_ptr(&pExec->runtimeInfo.vtableDeployInfo.addedVgInfo) != NULL) return false;
  return true;
}

static void stRunnerTaskDestroyIdleExecutor(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec) {
  if (pExec->pExecutor != NULL) {
    streamDestroyExecTask(pExec->pExecutor);
    pExec->pExecutor = NULL;
  }
  if (pExec->pSinkHandle != NULL) {
    dsDestroyDataSinker(pExec->pSinkHandle);
    pExec->pSinkHandle = NULL;
  }
  if (pExec->pOutBlock != NULL) {
    blockDataDestroy(pExec->pOutBlock);
    pExec->pOutBlock = NULL;
  }
  stRunnerCleanupCalcRequestRuntime(&pExec->runtimeInfo);
  tDestroyStRtFuncInfo(&pExec->runtimeInfo.funcInfo);
  // Mirror stRunnerResetTaskExec(): a reused super-table slot must derive its output table from
  // the next group instead of inheriting the previous group's tbname.
  if (pTask->output.outTblType != TSDB_NORMAL_TABLE) pExec->tbname[0] = '\0';
  stRunnerInvalidateExecutorMemorySnapshot(pExec);
  pExec->resetFailed = false;
  pExec->idleSinceMonoUs = 0;
}

#define STREAM_RUNNER_EXEC_RECYCLE_INTERVAL_MS 5000
#define STREAM_RUNNER_EXEC_RECYCLE_BUDGET_US   5000

void stRunnerTaskRecycleIdleExecs(SStreamRunnerTask* pTask) {
  if (pTask == NULL) return;

  int32_t ttlSec = atomic_load_32(&tsStreamRunnerExecIdleTtlSec);
  if (ttlSec <= 0) return;

  SStreamRunnerTaskExecMgr* pMgr = &pTask->execMgr;
  if (!pMgr->lockInited || pMgr->pFreeExecs == NULL) return;

  // stateLock serializes access to the exec lists with undeploy, which frees the lists without
  // taking execMgr.lock (see stRunnerExecuteRequest). Take it in the same order as the request path.
  bool stateLockHeld = false;
  if (pMgr->stateLockInited) {
    if (taosThreadMutexLock(&pMgr->stateLock) != TSDB_CODE_SUCCESS) return;
    stateLockHeld = true;
  }
  if (taosThreadMutexLock(&pMgr->lock) != 0) {
    if (stateLockHeld) TAOS_UNUSED(taosThreadMutexUnlock(&pMgr->stateLock));
    return;
  }

  int64_t now = streamTaskGetMonotonicUs();
  int64_t ttlUs = (int64_t)ttlSec * 1000000LL;
  // Bounded work per tick: destroying an executor may release a large operator tree, so spread
  // several idle slots over several timer ticks instead of stalling one sweep.
  const int32_t budget = 2;
  int32_t       recycled = 0;
  int64_t       recycleStartMonoUs = streamTaskGetMonotonicUs();

  SListNode* pNode = tdListGetHead(pMgr->pFreeExecs);
  while (pNode != NULL && recycled < budget) {
    if (streamTaskGetMonotonicUs() - recycleStartMonoUs >= STREAM_RUNNER_EXEC_RECYCLE_BUDGET_US) break;
    SListNode*                    next = pNode->dl_next_;
    SStreamRunnerTaskExecution*   pExec = (SStreamRunnerTaskExecution*)pNode->data;
    if (pExec->idleSinceMonoUs > 0 && now >= pExec->idleSinceMonoUs &&
        now - pExec->idleSinceMonoUs >= ttlUs && stRunnerExecRecycleAllowed(pExec)) {
      stRunnerTaskDestroyIdleExecutor(pTask, pExec);
      ++recycled;
    }
    pNode = next;
  }
  TAOS_UNUSED(taosThreadMutexUnlock(&pMgr->lock));
  if (stateLockHeld) TAOS_UNUSED(taosThreadMutexUnlock(&pMgr->stateLock));

  if (recycled > 0) {
    ST_TASK_ILOG("recycled %d idle runner executor(s), ttl:%ds", recycled, ttlSec);
  }
}

/*
 * Periodic sweeper for idle executors. Runs on the stream timer thread (not the heartbeat status
 * builder, which holds every stream lock) and spends at most ~5 ms per tick destroying executors,
 * so a large backlog of newly-idle slots is drained over several ticks without stalling heartbeats.
 */
static tmr_h        gRunnerExecRecycleTmr = NULL;
static TdThreadOnce gRunnerExecRecycleTmrOnce = PTHREAD_ONCE_INIT;

static void stRunnerRecycleIdleExecTmr(void* param, void* tmrId) {
  STREAM_TMR_CB_ENTER("runner-exec-recycle");

  int64_t startMonoUs = streamTaskGetMonotonicUs();
  stRunnerRetryPendingFetchAborts(startMonoUs);

  if (atomic_load_32(&tsStreamRunnerExecIdleTtlSec) > 0) {
    for (int32_t gid = 0; gid < STREAM_MAX_GROUP_NUM; ++gid) {
      if (streamTaskGetMonotonicUs() - startMonoUs >= STREAM_RUNNER_EXEC_RECYCLE_BUDGET_US) break;

      SHashObj* pHash = atomic_load_ptr(&gStreamMgmt.stmGrp[gid]);
      if (pHash == NULL) continue;

      void*        pIter = NULL;
      SStreamInfo* pStream = NULL;
      while ((pIter = taosHashIterate(pHash, pIter)) != NULL) {
        if (streamTaskGetMonotonicUs() - startMonoUs >= STREAM_RUNNER_EXEC_RECYCLE_BUDGET_US) {
          taosHashCancelIterate(pHash, pIter);
          break;
        }
        pStream = (SStreamInfo*)pIter;
        if (pStream->runnerList == NULL) continue;
        // Best effort: deployment/undeploy owns the stream lock; try again next tick.
        if (taosWTryLockLatch(&pStream->lock) != 0) continue;

        SListIter  iter = {0};
        SListNode* listNode = NULL;
        tdListInitIter(pStream->runnerList, &iter, TD_LIST_FORWARD);
        while ((listNode = tdListNext(&iter)) != NULL) {
          SStreamRunnerTask* pRunner = (SStreamRunnerTask*)listNode->data;
          SStreamTask*       pOwner = NULL;
          void*              taskAddr = NULL;
          // The stream latch protects the list node. Pin the task through the task map
          // so undeploy cannot destroy its executor locks during recycling.
          if (streamAcquireTask(pRunner->task.streamId, pRunner->task.taskId, &pOwner, &taskAddr) == TSDB_CODE_SUCCESS) {
            if (pOwner == &pRunner->task) stRunnerTaskRecycleIdleExecs(pRunner);
            streamReleaseTask(taskAddr);
          }
          if (streamTaskGetMonotonicUs() - startMonoUs >= STREAM_RUNNER_EXEC_RECYCLE_BUDGET_US) break;
        }
        taosWUnLockLatch(&pStream->lock);
      }
    }
  }

  // Self re-arm before LEAVE: the timer protocol requires STREAM_TMR_CB_LEAVE
  // to be the last statement. streamTmrStart refuses after cleanup was signalled.
  streamTmrStart(stRunnerRecycleIdleExecTmr, STREAM_RUNNER_EXEC_RECYCLE_INTERVAL_MS, NULL, gStreamMgmt.timer,
                 &gRunnerExecRecycleTmr, "runner-exec-recycle");
  STREAM_TMR_CB_LEAVE();
}

static void stRunnerRecycleIdleExecTmrInit(void) {
  streamTmrStart(stRunnerRecycleIdleExecTmr, STREAM_RUNNER_EXEC_RECYCLE_INTERVAL_MS, NULL, gStreamMgmt.timer,
                 &gRunnerExecRecycleTmr, "runner-exec-recycle");
}

static int32_t stRunnerCreateGroupedContinuation(SStreamRunnerTaskExecution* pExec) {
  if (pExec == NULL || pExec->pGroupedContinuation != NULL) return TSDB_CODE_INVALID_PARA;

  SStreamRunnerGroupedContinuation* pContinuation = taosMemoryCalloc(1, sizeof(*pContinuation));
  if (pContinuation == NULL) return terrno;
  pContinuation->pSettledGids = tSimpleHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  if (pContinuation->pSettledGids == NULL) {
    int32_t code = terrno;
    taosMemoryFree(pContinuation);
    return code;
  }
  pContinuation->nextGroupIdx = 0;
  pContinuation->inUse = true;
  pExec->pGroupedContinuation = pContinuation;
  return TSDB_CODE_SUCCESS;
}

static int32_t stRunnerTaskRetainExec(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec) {
  SStreamRunnerTaskExecMgr* pMgr = &pTask->execMgr;
  int32_t                   code = taosThreadMutexLock(&pMgr->lock);
  if (code != TSDB_CODE_SUCCESS) return code;

  SStreamRunnerGroupedContinuation* pContinuation = pExec->pGroupedContinuation;
  if (pContinuation == NULL || !pContinuation->inUse) {
    code = TSDB_CODE_STREAM_TASK_IVLD_STATUS;
  } else {
    stRunnerRefreshMemorySnapshot(pTask, pExec);
    pContinuation->retained = true;
    pContinuation->inUse = false;
  }
  TAOS_UNUSED(taosThreadMutexUnlock(&pMgr->lock));
  return code;
}

static void stSetRunnerOutputInfo(SStreamRunnerTask* pTask, SStreamRunnerDeployMsg* pMsg) {
  if (pMsg->outDBFName) {
    tstrncpy(pTask->output.outDbFName, pMsg->outDBFName, sizeof(pTask->output.outDbFName));
  } else {
    pTask->output.outDbFName[0] = '\0';
  }
  TSWAP(pTask->output.outCols, pMsg->outCols);
  TSWAP(pTask->output.outStbFullCols, pMsg->outStbFullCols);
  TSWAP(pTask->output.outStbFullColCids, pMsg->outStbFullColCids);
  pTask->output.outTblType = pMsg->outTblType;
  pTask->output.outStbUid = pMsg->outStbUid;
  TSWAP(pTask->output.outTags, pMsg->outTags);
  TSWAP(pTask->output.colCids, pMsg->colCids);
  TSWAP(pTask->output.tagCids, pMsg->tagCids);
  if (pMsg->outTblType == TSDB_SUPER_TABLE)
    tstrncpy(pTask->output.outSTbName, pMsg->outTblName, sizeof(pTask->output.outSTbName));
}

int32_t stRunnerTaskDeploy(SStreamRunnerTask* pTask, SStreamRunnerDeployMsg* pMsg) {
  int32_t code = 0;

  ST_TASK_DLOGL("deploy runner task for %s.%s, runner plan:%s", pMsg->outDBFName, pMsg->outTblName,
                (char*)(pMsg->pPlan));

  pTask->topTask = pMsg->topPlan;
  code = streamTaskStatsInit(&pTask->task, &pTask->pStats);
  if (code != TSDB_CODE_SUCCESS) {
    ST_TASK_ELOG("failed to create task statistics: %s", tstrerror(code));
    pTask->task.status = STREAM_STATUS_FAILED;
    return code;
  }

  // Allocate diagnostics before taking ownership of other deployment resources.
  // Later deployment failures must release this added state explicitly.
  if (BIT_FLAG_TEST_MASK(pMsg->addOptions, STREAM_OPTION_DERIVATIVE_TAG)) {
    code = scalarCreateStreamDerivativeLogState(&pTask->pDerivativeLogState);
    if (code != TSDB_CODE_SUCCESS) {
      streamTaskStatsHandleLifecycle(&pTask->pStats, STREAM_TASK_STATS_DEPLOY_FAILED);
      pTask->task.status = STREAM_STATUS_FAILED;
      return code;
    }
  }

  TSWAP(pTask->pPlan, pMsg->pPlan);
  TSWAP(pTask->notification.pNotifyAddrUrls, pMsg->pNotifyAddrUrls);
  TSWAP(pTask->forceOutCols, pMsg->forceOutCols);
  pTask->parallelExecutionNun = pMsg->execReplica;
  pTask->output.outStbVersion = pMsg->outStbSversion;
  pTask->lowLatencyCalc = pMsg->lowLatencyCalc;
  pTask->notification.calcNotifyOnly = pMsg->calcNotifyOnly;
  pTask->addOptions = pMsg->addOptions;
  pTask->streamName = taosStrdup(pMsg->streamName);

  code = stRunnerInitTaskExecMgr(pTask, pMsg);
  if (code != 0) {
    ST_TASK_ELOG("failed to init task exec mgr code:%s", tstrerror(code));
    scalarDestroyStreamDerivativeLogState(pTask->pDerivativeLogState);
    pTask->pDerivativeLogState = NULL;
    streamTaskStatsHandleLifecycle(&pTask->pStats, STREAM_TASK_STATS_DEPLOY_FAILED);
    pTask->task.status = STREAM_STATUS_FAILED;
    return code;
  }


  code = nodesStringToList(pMsg->tagValueExpr, &pTask->output.pTagValExprs);
  ST_TASK_DLOG("pTagValExprs: %s", (char*)pMsg->tagValueExpr);
  if (code != 0) {
    ST_TASK_ELOG("failed to convert tag value expr to node err: %s expr: %s", strerror(code),
                 (char*)pMsg->tagValueExpr);
    scalarDestroyStreamDerivativeLogState(pTask->pDerivativeLogState);
    pTask->pDerivativeLogState = NULL;
    streamTaskStatsHandleLifecycle(&pTask->pStats, STREAM_TASK_STATS_DEPLOY_FAILED);
    pTask->task.status = STREAM_STATUS_FAILED;
    return code;
  }
  stSetRunnerOutputInfo(pTask, pMsg);
  ST_TASK_DLOG("subTblNameExpr: %s", (char*)pMsg->subTblNameExpr);
  code = nodesStringToNode(pMsg->subTblNameExpr, (SNode**)&pTask->pSubTableExpr);
  if (code != 0) {
    ST_TASK_ELOG("failed to deserialize sub table expr: %s", tstrerror(code));
    scalarDestroyStreamDerivativeLogState(pTask->pDerivativeLogState);
    pTask->pDerivativeLogState = NULL;
    streamTaskStatsHandleLifecycle(&pTask->pStats, STREAM_TASK_STATS_DEPLOY_FAILED);
    pTask->task.status = STREAM_STATUS_FAILED;
    return code;
  }

  pTask->task.status = STREAM_STATUS_INIT;
  int32_t tmrCode = taosThreadOnce(&gRunnerExecRecycleTmrOnce, stRunnerRecycleIdleExecTmrInit);
  if (tmrCode != TSDB_CODE_SUCCESS) {
    ST_TASK_WLOG("failed to start the idle executor recycler, code:%d", tmrCode);
  }
  return 0;
}

int32_t stRunnerTaskUndeployImpl(SStreamRunnerTask** ppTask, const SStreamUndeployTaskMsg* pMsg, taskUndeplyCallback cb) {
  SStreamRunnerTask* pTask = *ppTask;
  SStreamRunnerTaskExecMgr* pMgr = &pTask->execMgr;
  if (pMgr->stateLockInited) {
    int32_t code = taosThreadMutexLock(&pMgr->stateLock);
    if (code != TSDB_CODE_SUCCESS) {
      ST_TASK_ELOG("failed to lock stream runner task state mutex during undeploy, code:%s", tstrerror(code));
      return code;
    }
  }

  int32_t code = smCloseTaskNotifyPersist(&pTask->task, pMsg->doCleanup);
  if (code != TSDB_CODE_SUCCESS) {
    ST_TASK_ELOG("failed to close notify persistence before runner task undeploy, error:%s", tstrerror(code));
    if (pMgr->stateLockInited) {
      TAOS_UNUSED(taosThreadMutexUnlock(&pMgr->stateLock));
    }
    return code;
  }

  tdListFreeP(pMgr->pRunningExecs, stRunnerDestroyTaskExecution);
  tdListFreeP(pMgr->pFreeExecs, stRunnerDestroyTaskExecution);
  if (pMgr->stateLockInited) {
    TAOS_UNUSED(taosThreadMutexUnlock(&pMgr->stateLock));
    TAOS_UNUSED(taosThreadMutexDestroy(&pMgr->stateLock));
    pMgr->stateLockInited = false;
  }
  if (pMgr->lockInited) {
    TAOS_UNUSED(taosThreadMutexDestroy(&pMgr->lock));
    pMgr->lockInited = false;
  }
  NODES_DESTORY_NODE(pTask->pSubTableExpr);
  NODES_DESTORY_LIST(pTask->output.pTagValExprs);
  taosArrayDestroy(pTask->output.outCols);
  taosArrayDestroy(pTask->output.outStbFullCols);
  taosArrayDestroy(pTask->output.outStbFullColCids);
  taosArrayDestroy(pTask->output.outTags);
  taosMemoryFreeClear(pTask->pPlan);
  taosArrayDestroyEx(pTask->forceOutCols, destroySStreamOutCols);
  taosArrayDestroyP(pTask->notification.pNotifyAddrUrls, taosMemFree);
  taosMemoryFreeClear(pTask->streamName);
  scalarDestroyStreamDerivativeLogState(pTask->pDerivativeLogState);
  pTask->pDerivativeLogState = NULL;
  taosArrayDestroy(pTask->output.colCids);
  taosArrayDestroy(pTask->output.tagCids);
  streamTaskStatsHandleLifecycle(&pTask->pStats, STREAM_TASK_STATS_UNDEPLOYED);

  // Undeploy can precede the management response in the same heartbeat.
  taosWLockLatch(&pTask->task.mgmtReqLock);
  SStreamMgmtReq* pMgmtReq = atomic_exchange_ptr(&pTask->task.pMgmtReq, NULL);
  tFreeSStreamMgmtReq(pMgmtReq);
  taosMemoryFree(pMgmtReq);
  taosWUnLockLatch(&pTask->task.mgmtReqLock);

  cb(ppTask);
  
  return 0;
}

void stRunnerKillAllExecs(SStreamRunnerTask *pTask) {
  SStreamRunnerTaskExecMgr* pMgr = &pTask->execMgr;
  int32_t                   code = 0;

  if (!pMgr->lockInited) {
    return;
  }

  code = taosThreadMutexLock(&pMgr->lock);
  if (code != 0) {
    ST_TASK_ELOG("failed to lock stream runner task exec mgr mutex, code:%s", tstrerror(code));
    return;
  }
  if (NULL == pMgr->pRunningExecs) {
    TAOS_UNUSED(taosThreadMutexUnlock(&pMgr->lock));
    return;
  }
  ST_TASK_DLOG("start to kill running execs, num:%d", listNEles(pMgr->pRunningExecs));
  SListNode* pNode = tdListGetHead(pMgr->pRunningExecs);
  while (pNode) {
    SStreamRunnerTaskExecution* pExec = (SStreamRunnerTaskExecution*)pNode->data;
    TAOS_UNUSED(qAsyncKillTask(pExec->pExecutor, TSDB_CODE_STREAM_EXEC_CANCELLED));
    pNode = pNode->dl_next_;
  }
  ST_TASK_DLOG("all runner execs killed, num: %d", listNEles(pMgr->pRunningExecs));
  TAOS_UNUSED(taosThreadMutexUnlock(&pMgr->lock));
}

int32_t stRunnerTaskUndeploy(SStreamRunnerTask** ppTask, bool force) {
  int32_t             code = TSDB_CODE_SUCCESS;
  SStreamRunnerTask *pTask = *ppTask;
  int64_t            streamId = pTask->task.streamId;
  int64_t            taskId = pTask->task.taskId;

  stRunnerKillAllExecs(pTask);
  
  if (!force && taosWTryForceLockLatch(&pTask->task.entryLock)) {
    stsDebug("ignore undeploy runner task %" PRIx64 " since working", taskId);
    return code;
  }

  ST_TASK_DLOG("runner task start undeploy impl, entryLock:%x", pTask->task.entryLock);

  return stRunnerTaskUndeployImpl(ppTask, &pTask->task.undeployMsg, pTask->task.undeployCb);
}

static bool stRunnerTaskWaitQuit(SStreamRunnerTask* pTask) { return taosHasRWWFlag(&pTask->task.entryLock); }

static int32_t stRunnerResetTaskExec(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec, bool ignoreTbName) {
  int32_t code = 0;
  bool measure = pTask != NULL && BIT_FLAG_TEST_MASK(pTask->addOptions, STREAM_OPTION_TIME_ALIGN) &&
                 atomic_load_8((int8_t volatile*)&tsStreamPerfLogEnabled) != 0;
  int64_t startMonoUs = measure ? streamTaskGetMonotonicUs() : 0;
  if (!ignoreTbName) pExec->tbname[0] = '\0';
  ST_TASK_DLOG("streamResetTaskExec:%p, execId:%d exec finished, ignoreTbName:%d tbname: %s", pExec, pExec->runtimeInfo.execId, ignoreTbName, pExec->tbname);
  code = streamClearStatesForOperators(pExec->pExecutor);
  if (code != TSDB_CODE_SUCCESS) pExec->resetFailed = true;
  int64_t endMonoUs = measure ? streamTaskGetMonotonicUs() : 0;
  if (measure && endMonoUs >= startMonoUs) {
    stRunnerTimeAlignStatAdd(&pExec->runtimeInfo.timeAlignStats.resetDurationUs,
                             (uint64_t)(endMonoUs - startMonoUs));
  }
  return code;
}

static int32_t stMakeSValueFromColInfoData(SStreamRunnerTask* pTask, SStreamGroupValue* pVal,
                                           const SColumnInfoData* pCol) {
  int32_t code = 0;
  pVal->data.type = pCol->info.type;
  char* p = colDataGetData(pCol, 0);
  pVal->isNull = colDataIsNull(pCol, 1, 0, NULL);
  if (!pVal->isNull) {
    size_t len = 0;
    if (IS_VAR_DATA_TYPE(pVal->data.type)) {
      len = varDataLen(p);
      pVal->data.pData = taosMemoryCalloc(1, len);
      if (!pVal->data.pData) {
        code = terrno;
        ST_TASK_ELOG("failed to make svalue from col info data: %s", strerror(code));
        return code;
      }
      memcpy(pVal->data.pData, varDataVal(p), len);
      pVal->data.nData = len;
    } else if (pVal->data.type == TSDB_DATA_TYPE_DECIMAL) {
      pVal->data.pData = taosMemoryCalloc(1, tDataTypes[TSDB_DATA_TYPE_DECIMAL].bytes);
      if (!pVal->data.pData) {
        code = terrno;
        ST_TASK_ELOG("failed to make svalue from col info data: %s", strerror(code));
        return code;
      }
      memcpy(pVal->data.pData, p, pCol->info.bytes);
      pVal->data.nData = pCol->info.bytes;
    } else {
      valueSetDatum(&pVal->data, pVal->data.type, p, pCol->info.bytes);
    }
  }
  return code;
}

static void stRunnerFreeTagInfo(void* p) {
  SStreamTagInfo* pTagInfo = p;
  if (pTagInfo->val.data.type == TSDB_DATA_TYPE_DECIMAL || IS_VAR_DATA_TYPE(pTagInfo->val.data.type))
    taosMemoryFreeClear(pTagInfo->val.data.pData);
}

static int32_t stRunnerCalcSubTbTagVal(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec,
                                       SArray** ppTagVals) {
  int32_t code = 0;
  int32_t lino = 0;
  SNode*  pNode = NULL;
  *ppTagVals = NULL;
  int32_t tagIdx = 0;
  FOREACH(pNode, pTask->output.pTagValExprs) {
    SScalarParam dst = {0};
    if (!*ppTagVals) *ppTagVals = taosArrayInit(1, sizeof(SStreamTagInfo));
    if (!*ppTagVals) {
      ST_TASK_ELOG("failed to init  stream tag info array: %s", strerror(code));
      code = terrno;
      break;
    }
    const SFieldWithOptions* pTagField = taosArrayGet(pTask->output.outTags, tagIdx);
    tagIdx++;
    SColumnInfoData* pCol = taosMemoryCalloc(1, sizeof(SColumnInfoData));
    if (!pCol) {
      code = terrno;
      break;
    }
    SDataType pType = ((SExprNode*)pNode)->resType;
    pCol->info.type = pType.type;
    pCol->info.bytes = pType.bytes;
    pCol->info.precision = pType.precision;
    pCol->info.scale = pType.scale;
    if (pTask->output.tagCids) {
      pCol->info.colId = *(col_id_t*)taosArrayGet(pTask->output.tagCids, tagIdx - 1);
    }
    code = colInfoDataEnsureCapacity(pCol, 1, true);
    if (code != 0) {
      ST_TASK_ELOG("failed to ensure capacity for col info data: %s", strerror(code));
      taosMemoryFreeClear(pCol);
      break;
    }

    dst.colAlloced = true;
    dst.numOfRows = 1;
    dst.columnData = pCol;
    if (pNode->type == QUERY_NODE_VALUE) {
      void* p = nodesGetValueFromNode((SValueNode*)pNode);
      code = colDataSetVal(pCol, 0, p, ((SValueNode*)pNode)->isNull);
    } else {
      code = streamCalcOneScalarExpr(pNode, &dst, &pExec->runtimeInfo.funcInfo);
    }
    if (code != 0) {
      sclFreeParam(&dst);
      break;
    }
    SStreamTagInfo tagInfo = {0};
    tstrncpy(tagInfo.tagName, pTagField->name, TSDB_COL_NAME_LEN);
    code = stMakeSValueFromColInfoData(pTask, &tagInfo.val, dst.columnData);
    sclFreeParam(&dst);
    if (NULL == taosArrayPush(*ppTagVals, &tagInfo)) {
      if (IS_VAR_DATA_TYPE(tagInfo.val.data.type) || tagInfo.val.data.type == TSDB_DATA_TYPE_DECIMAL)
        taosMemoryFreeClear(tagInfo.val.data.pData);
      code = terrno;
      break;
    }
    if (code != 0) break;
  }

  return code;
}

static int32_t stRunnerInitTbTagVal(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec, SArray** ppTagVals) {
  int32_t code = 0;
  if (pTask->output.outTblType == TSDB_SUPER_TABLE) {
    int32_t nextIdx = pExec->runtimeInfo.funcInfo.curIdx;
    pExec->runtimeInfo.funcInfo.curIdx = 0;  // always use the first window to calc tag vals
    code = stRunnerCalcSubTbTagVal(pTask, pExec, ppTagVals);
    pExec->runtimeInfo.funcInfo.curIdx = nextIdx;
  }
  return code;
}

static int32_t stRunnerGetNotifyTbName(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec,
                                       const char** ppTbName) {
  if (pExec->tbname[0] == '\0') {
    if (pTask->notification.calcNotifyOnly && pTask->pSubTableExpr == NULL) {
      *ppTbName = NULL;
      return TSDB_CODE_SUCCESS;
    } else {
      int32_t code = TSDB_CODE_SUCCESS;
      if (pTask->output.outTblType != TSDB_NORMAL_TABLE) {
        // An empty window no longer enters the sink, so it cannot repopulate
        // pExec->tbname from the stream-insert cache. Recover the already
        // created output subtable name for this stream group before falling
        // back to evaluating the OUTPUT_SUBTABLE expression.
        code = streamGetInsertTableName(pTask->task.streamId, pExec->runtimeInfo.funcInfo.groupId,
                                        pTask->output.outTblType, pExec->tbname, sizeof(pExec->tbname));
        if (code == TSDB_CODE_SUCCESS) {
          ST_TASK_ILOG("%s table name is blank, recovered %s from stream insert cache.", __FUNCTION__,
                       pExec->tbname);
          *ppTbName = pExec->tbname;
          return TSDB_CODE_SUCCESS;
        }
      }
      code = streamCalcOutputTbName(pTask->pSubTableExpr, pExec->tbname, &pExec->runtimeInfo.funcInfo);
      if (code != 0) {
        ST_TASK_ELOG("%s failed to calc output tbname for notification: %s", __FUNCTION__, tstrerror(code));
        return code;
      }
      ST_TASK_ILOG("%s table name is blank, so calc output table name, get %s.", __FUNCTION__, pExec->tbname);
    }
  }

  *ppTbName = pExec->tbname;
  return TSDB_CODE_SUCCESS;
}

static void stRunnerRecordFailure(SStreamRunnerTask* pTask, EStreamRunnerFailure failure, bool* pClassified) {
  stTaskStatsRecordRunnerFailure(pTask->pStats, failure, streamTaskGetMonotonicUs());
  if (pClassified != NULL) {
    *pClassified = true;
  }
}

static void stRunnerRecordOutput(SStreamRunnerTask* pTask, uint64_t rows, uint64_t blocks) {
  stTaskStatsRecordRunnerOutput(pTask->pStats, rows, blocks, streamTaskGetMonotonicUs(), taosGetTimestampMs());
}

void streamRecordNotifyRunnerOutput(void* pParam, uint64_t rows) {
  SStreamRunnerTask* pTask = pParam;
  if (pTask->notification.calcNotifyOnly && rows > 0) {
    stRunnerRecordOutput(pTask, rows, 1);
  }
}

static void stRunnerRecordReadyWindow(SStreamRunnerTask* pTask, int64_t requestStartMonoUs, bool hasResult) {
  int64_t  nowMonoUs = streamTaskGetMonotonicUs();
  uint64_t latencyUs = nowMonoUs >= requestStartMonoUs ? (uint64_t)(nowMonoUs - requestStartMonoUs) : 0;
  int64_t  nowWallMs = taosGetTimestampMs();
  stTaskStatsRecordRunnerWindow(pTask->pStats, hasResult, latencyUs, nowMonoUs, nowWallMs);
}

static uint64_t stRunnerCountNotificationRows(const SStreamRunnerTask* pTask, const SSDataBlock* pBlock,
                                              int32_t startRow, int32_t endRow) {
  if (pBlock == NULL || pBlock->info.rows <= 0 || startRow >= pBlock->info.rows || endRow < startRow) return 0;

  if (endRow >= pBlock->info.rows) {
    endRow = (int32_t)pBlock->info.rows - 1;
  }
  if ((pTask->addOptions & NOTIFY_HAS_FILTER) == 0) {
    return (uint64_t)(endRow - startRow + 1);
  }

  int32_t          filterIndex = (int32_t)taosArrayGetSize(pBlock->pDataBlock) - 1;
  SColumnInfoData* pFilterCol = taosArrayGet(pBlock->pDataBlock, filterIndex);
  if (pFilterCol == NULL || pFilterCol->info.type != TSDB_DATA_TYPE_BOOL) return 0;

  uint64_t rows = 0;
  for (int32_t row = startRow; row <= endRow; ++row) {
    if (!colDataIsNull_s(pFilterCol, row) && *(bool*)colDataGetData(pFilterCol, row)) {
      ++rows;
    }
  }
  return rows;
}

static void stRunnerFreeCreateTable(void* ptr) {
  SStreamCreateTable* table = ptr;
  taosArrayDestroyEx(table->tagVals, stRunnerFreeTagInfo);
}

static int32_t stRunnerPrecreate(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* exec, SSTriggerCalcRequest* req,
                                 SStreamRunnerResultState* frame) {
  if (!frame->wait || pTask->notification.calcNotifyOnly) return TSDB_CODE_INVALID_MSG;
  SStreamDataInserterInfo* insert = &frame->insert;
  if (!frame->writing) {
    *insert =
        (SStreamDataInserterInfo){.streamId = pTask->task.streamId,
                                  .resultAdmission = exec->resultAdmission.roundId ? &exec->resultAdmission : NULL,
                                  .resultWait = frame->wait,
                                  .createGroups = req->createGroups,
                                  .createStartUs = req->resultStartMonoUs};
    size_t count = taosArrayGetSize(req->createGroups);
    insert->createTables = taosArrayInit_s(sizeof(SStreamCreateTable), count);
    if (!insert->createTables) return terrno;
    SStreamRuntimeFuncInfo* runtime = &exec->runtimeInfo.funcInfo;
    SArray*                 savedValues = runtime->pStreamPartColVals;
    for (size_t i = 0; i < count; ++i) {
      SStreamCreateGroup* group = taosArrayGet(req->createGroups, i);
      SStreamCreateTable* table = taosArrayGet(insert->createTables, i);
      runtime->groupId = group->gid;
      runtime->rollupTbCount = group->rollupTbCount;
      runtime->pStreamPartColVals = group->groupColVals;
      if (pTask->output.outTblType == TSDB_NORMAL_TABLE && exec->tbname[0]) {
        tstrncpy(table->name, exec->tbname, sizeof(table->name));
      } else {
        group->code = streamCalcOutputTbName(pTask->pSubTableExpr, table->name, runtime);
      }
      if (!group->code) group->code = stRunnerInitTbTagVal(pTask, exec, &table->tagVals);
      runtime->pStreamPartColVals = savedValues;
      tDestroyStreamCreateGroup(group);
    }
    runtime->groupId = req->gid;
    runtime->rollupTbCount = req->rollupTbCount;
    frame->writing = true;
  }
  if (stRunnerTaskWaitQuit(pTask)) frame->wait->cancelled = true;
  SInputData input = {.pStreamDataInserterInfo = insert, .pTask = pTask};
  bool       cont = false;
  int32_t    code = dsPutDataBlock(exec->pSinkHandle, &input, &cont);
  // On re-entry the sink owns the encoded submits and their position maps.
  taosArrayDestroyEx(insert->createTables, stRunnerFreeCreateTable);
  insert->createTables = NULL;
  if (code == TSDB_CODE_ACTION_IN_PROGRESS) return code;
  frame->writing = false;
  if (!code) frame->createTable = false;
  return code;
}

static int32_t stRunnerOutputBlock(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec, SSDataBlock* pBlock,
                                   bool* createTb, bool* pFailureClassified) {
  SStreamRunnerResultState* state = pExec->pResultState;
  SStreamDataInserterInfo   local = {0};
  SStreamDataInserterInfo*  insert = state ? &state->insert : &local;
  bool                      cont = false;
  bool                      retryCreate = false;
  int32_t                   code = 0;
  if (state && stRunnerTaskWaitQuit(pTask)) state->wait->cancelled = true;
  if (state && state->writing) goto put;
  if (state && state->wait->cancelled) return TSDB_CODE_STREAM_EXEC_CANCELLED;
  if (stRunnerTaskWaitQuit(pTask)) {
    ST_TASK_ILOG("[runner calc]quit, skip output. status:%d", pTask->task.status);
    return TSDB_CODE_SUCCESS;
  }
  if (pTask->notification.calcNotifyOnly) return 0;
  if (BIT_FLAG_TEST_MASK(pTask->addOptions, STREAM_OPTION_TIME_ALIGN) &&
      (!pTask->topTask || !pExec->resultAdmission.roundId))
    return TSDB_CODE_INVALID_MSG;
  if (!pExec->tbname[0] &&
      (*createTb || (pExec->runtimeInfo.funcInfo.isMultiGroupCalc && pTask->output.outTblType != TSDB_NORMAL_TABLE))) {
    code = streamCalcOutputTbName(pTask->pSubTableExpr, pExec->tbname, &pExec->runtimeInfo.funcInfo);
    if (code) return code;
  }
  *insert =
      (SStreamDataInserterInfo){.tbName = pExec->tbname,
                                .triggerPrecision = pExec->runtimeInfo.funcInfo.precision + 1,
                                .affectedRows = -1,
                                .resultAdmission = pExec->resultAdmission.roundId ? &pExec->resultAdmission : NULL,
                                .resultWait = state ? state->wait : NULL,
                                .streamId = pTask->task.streamId,
                                .groupId = pExec->runtimeInfo.funcInfo.groupId,
                                .isAutoCreateTable = *createTb};
  if (*createTb) {
    code = stRunnerInitTbTagVal(pTask, pExec, &insert->pTagVals);
    if (code) goto done;
  }
  if (state) {
    state->writing = true;
    state->retryCreate = false;
  }
put: {
  SInputData input = {.pData = pBlock, .pStreamDataInserterInfo = insert, .pTask = pTask};
  int64_t sinkStartMonoUs = stRunnerTimeAlignSinkNotifyStart(pTask);
  code = dsPutDataBlock(pExec->pSinkHandle, &input, &cont);
  stRunnerRecordTimeAlignSinkNotify(pExec, sinkStartMonoUs);
  if (state && code == TSDB_CODE_ACTION_IN_PROGRESS) return code;
  if (!(state ? state->retryCreate : retryCreate) && !*createTb && code == TSDB_CODE_STREAM_INSERT_TBINFO_NOT_FOUND &&
      pTask->output.outTblType == TSDB_NORMAL_TABLE) {
    if (state) state->retryCreate = true;
    retryCreate = true;
    insert->isAutoCreateTable = true;
    goto put;
  }
}
  ST_TASK_DLOG("runner output block to sink code:0x%0x, rows: %" PRId64 ", tbname: %s, createTb: %d, gid: %" PRId64,
               code, pBlock ? pBlock->info.rows : 0, pExec->tbname, *createTb, pExec->runtimeInfo.funcInfo.groupId);
  printDataBlock(pBlock, "output block to sink", "runner", pTask->task.streamId, pTask->task.charsetCxt);
  if (code == TSDB_CODE_SUCCESS) {
    *createTb = false;
    int64_t rows = insert->affectedRows >= 0 ? insert->affectedRows : (pBlock ? pBlock->info.rows : 0);
    if (rows > 0) stRunnerRecordOutput(pTask, rows, 1);
  } else {
    stRunnerRecordFailure(pTask, STREAM_RUNNER_FAILURE_SINK, pFailureClassified);
  }
done:
  taosArrayDestroyEx(insert->pTagVals, stRunnerFreeTagInfo);
  insert->pTagVals = NULL;
  if (state) state->writing = false;

  return code;
}

static bool stRunnerEmptyOutputNeedsRoundValidation(const SStreamRunnerTask* pTask,
                                                    const SStreamRunnerTaskExecution* pExec) {
  if (pExec->resultAdmission.roundId == 0 || pTask->notification.pNotifyAddrUrls == NULL ||
      pTask->notification.pNotifyAddrUrls->size == 0) {
    return false;
  }
  const SArray* pParams = pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals;
  int32_t       nParams = pParams != NULL ? (int32_t)taosArrayGetSize(pParams) : 0;
  if (nParams <= 0) {
    return false;
  }
  if (!pExec->runtimeInfo.funcInfo.withExternalWindow) {
    int32_t idx = pExec->runtimeInfo.funcInfo.curOutIdx;
    if (idx < 0 || idx >= nParams) {
      return false;
    }
    const SSTriggerCalcParam* pParam = taosArrayGet(pParams, idx);
    return pParam != NULL && pParam->notifyType != STRIGGER_EVENT_WINDOW_NONE;
  }
  for (int32_t i = 0; i < nParams; ++i) {
    const SSTriggerCalcParam* pParam = taosArrayGet(pParams, i);
    if (pParam != NULL && pParam->notifyType != STRIGGER_EVENT_WINDOW_NONE) {
      return true;
    }
  }
  return false;
}

static int32_t stRunnerMergeOutputBlock(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec,
                                        SSDataBlock* pBlock, bool finished, bool* createTb, bool* pFailureClassified,
                                        bool* inputWritten) {
  int32_t code = 0, lino = 0;
  const bool                lowLatencyCalc = pTask->lowLatencyCalc || (tsStreamBatchRequestWaitMs < 1000);
  SSDataBlock* pOutput = pExec->pOutBlock;
  SStreamRunnerResultState* state = pExec->pResultState;
  if (state && state->mergeStep) {
    pOutput = state->mergeBlock;
    if (state->mergeStep == 1) goto writeEmpty;
    goto writeBlock;
  }
  if (stRunnerTaskWaitQuit(pTask)) {
    ST_TASK_ILOG("[runner calc]quit, skip merge block. status:%d", pTask->task.status);
    return TSDB_CODE_SUCCESS;
  }
  
  if (pTask->notification.calcNotifyOnly) return code;

  if (pBlock && pBlock->info.rows > 0) {
    if (pBlock->info.rows >= 4096 || lowLatencyCalc) {
      pOutput = pBlock;
    } else if (NULL == pExec->pOutBlock) {
      TAOS_CHECK_EXIT(createOneDataBlock(pBlock, true, &pExec->pOutBlock));
      pOutput = pExec->pOutBlock;
    } else {
      TAOS_CHECK_EXIT(blockDataMerge(pExec->pOutBlock, pBlock));
    }
  } else {
    if (state) {
      state->mergeStep = 1;
      state->mergeBlock = pOutput;
    }
  writeEmpty:
    // A TIME_ALIGN sink submit also validates the calculation round. Keep it
    // when the empty window still needs to emit a notification.
    if ((createTb && *createTb) || stRunnerEmptyOutputNeedsRoundValidation(pTask, pExec)) {
      code = stRunnerOutputBlock(pTask, pExec, NULL, createTb, pFailureClassified);
      if (state && code == TSDB_CODE_ACTION_IN_PROGRESS) return code;
      TAOS_CHECK_EXIT(code);
    }
  }

  if (pOutput && pOutput->info.rows > 0) {
    int32_t winNum = taosArrayGetSize(pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals);
    if (lowLatencyCalc || (pExec->runtimeInfo.funcInfo.curOutIdx) >= winNum || pOutput->info.rows >= 4096) {
      if (state) {
        state->mergeStep = 2;
        state->mergeBlock = pOutput;
      }
    writeBlock:
      code = stRunnerOutputBlock(pTask, pExec, pOutput, createTb, pFailureClassified);
      if (state && code == TSDB_CODE_ACTION_IN_PROGRESS) return code;
      TAOS_CHECK_EXIT(code);
      if (inputWritten != NULL && pOutput == pBlock) {
        *inputWritten = true;
        ST_TASK_DLOG("preserving written result block for notification, rows:%" PRId64, pBlock->info.rows);
      } else {
        blockDataCleanup(pOutput);
      }
    }
  }

_exit:
  if (state) state->mergeStep = 0;

  if (code) {
    ST_TASK_ELOG("%s failed at line %d since %s", __FUNCTION__, lino, tstrerror(code));
  }
  
  return code;
}

// A task produces notifications for its configured WebSocket URLs, its persistence target, or both.
// A persist-only stream has no URL yet must still run the notification pipeline so its events reach
// the sink, hence the persistence check alongside the URL check.
static bool stRunnerHasNotifySink(const SStreamRunnerTask* pTask) {
  return (pTask->notification.pNotifyAddrUrls != NULL && pTask->notification.pNotifyAddrUrls->size > 0) ||
         pTask->task.persistNotify != NULL;
}

static bool stRunnerPersistsNoticesOnly(const SStreamRunnerTask* pTask) {
  return pTask->task.persistNotify != NULL && !streamHasNotifyDestination(pTask->notification.pNotifyAddrUrls);
}

static int32_t streamDoNotification(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec, int32_t startWinIdx,
                                    int32_t endWinIdx, const char* tbname, bool lastFinished, bool* pFailureClassified);

static int32_t streamPrepareNotification(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec,
                                         const SSDataBlock* pBlock, const int32_t curWinIdx, const int32_t startRow,
                                         const int32_t endRow, uint64_t offset, bool finished,
                                         bool* pFailureClassified) {
  int32_t code = 0;
  if (!stRunnerHasNotifySink(pTask)) {
    return code;
  }
  char* pContent = NULL;
  bool  hasNotifyRows = false;
  code = streamBuildBlockResultNotifyContent(pTask, pBlock, &pContent, pTask->output.outCols, startRow, endRow, offset,
                                             finished, &hasNotifyRows);
  if (code == 0 && hasNotifyRows) {
    ST_TASK_DLOG("prepare notification, bytes:%zu", strlen(pContent));
    SSTriggerCalcParam* pTriggerCalcParams = taosArrayGet(pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals, curWinIdx);
    if (pTriggerCalcParams == NULL) {
      ST_TASK_ELOG("%s failed to get trigger calc params for win index:%d, size:%d", __FUNCTION__, curWinIdx,
                   (int32_t)pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals->size);
      taosMemoryFreeClear(pContent);
      code = TSDB_CODE_MND_STREAM_INTERNAL_ERROR;
      goto _exit;
    }
    pTriggerCalcParams->resultNotifyContent = pContent;
    pTriggerCalcParams->notifyResultRows = stRunnerCountNotificationRows(pTask, pBlock, startRow, endRow);
    if (stRunnerPersistsNoticesOnly(pTask)) {
      return streamDoNotification(pTask, pExec, curWinIdx, curWinIdx + 1, pExec->tbname, finished, pFailureClassified);
    }
  } else if (code == 0) {
    taosMemoryFreeClear(pContent);
  }
_exit:
  if (code != 0) {
    bool* pClassified = (pTask->addOptions & NOTIFY_ON_FAILURE_PAUSE) != 0 ? pFailureClassified : NULL;
    stRunnerRecordFailure(pTask, STREAM_RUNNER_FAILURE_NOTIFY, pClassified);
    ST_TASK_ELOG("failed to prepare notification for task:%" PRIx64 ", code:%s", pTask->task.streamId, tstrerror(code));
    if (pContent) taosMemoryFreeClear(pContent);
    if (code == TSDB_CODE_STREAM_INVALID_NOTIFY || (pTask->addOptions & NOTIFY_ON_FAILURE_PAUSE) == 0) {
      code = TSDB_CODE_SUCCESS;
    }
  }
  return code;
}

static void clearNotifyParamHeapFields(SSTriggerCalcParam* pParam, bool finished) {
  if (pParam == NULL) {
    return;
  }
  if (finished) {
    taosMemoryFreeClear(pParam->eventConditionPath);
    taosMemoryFreeClear(pParam->extraNotifyContent);
  }
  taosMemoryFreeClear(pParam->resultNotifyContent);
  pParam->notifyResultRows = 0;
}

static void clearNotifyContent(SStreamRunnerTaskExecution* pExec, int32_t startWinIdx, int32_t endWinIdx) {
  for (int i = startWinIdx; i < endWinIdx; ++i) {
    SSTriggerCalcParam* pTriggerCalcParams = taosArrayGet(pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals, i);
    if (pTriggerCalcParams != NULL && pTriggerCalcParams->resultNotifyContent != NULL) {
      clearNotifyParamHeapFields(pTriggerCalcParams, true);
    }
  }
}

static bool stRunnerNotifyUsesNestedLeafId(int32_t notifyType) {
  return notifyType == STRIGGER_EVENT_WINDOW_OPEN || notifyType == STRIGGER_EVENT_WINDOW_CLOSE ||
         notifyType == STRIGGER_EVENT_ON_TIME;
}

static int32_t stRunnerBuildResultTriggerId(const SStreamRunnerTask* pTask, const SStreamRunnerTaskExecution* pExec,
                                            int32_t paramIndex, char triggerId[STREAM_NESTED_TRIGGER_ID_LEN]) {
  if (pTask == NULL || pExec == NULL || triggerId == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  triggerId[0] = '\0';
  if (!BIT_FLAG_TEST_MASK(pTask->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN)) {
    return TSDB_CODE_SUCCESS;
  }

  const SArray* pParams = pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals;
  if (paramIndex < 0 || pParams == NULL || pParams->elemSize != sizeof(SSTriggerCalcParam) ||
      paramIndex >= taosArrayGetSize(pParams)) {
    return TSDB_CODE_INVALID_PARA;
  }
  const SSTriggerCalcParam* pCalcParam = taosArrayGet(pParams, paramIndex);
  if (pCalcParam == NULL || !stRunnerNotifyUsesNestedLeafId(pCalcParam->notifyType)) {
    return TSDB_CODE_INVALID_PARA;
  }

  const SStreamAncestorContext* pAncestorContext = pExec->runtimeInfo.funcInfo.pAncestorContext;
  if (pAncestorContext == NULL || pAncestorContext->pParamContexts == NULL ||
      pAncestorContext->pParamContexts->elemSize != sizeof(SStreamAncestorParamContext)) {
    return TSDB_CODE_INVALID_PARA;
  }

  const int64_t                      gid = pExec->runtimeInfo.funcInfo.groupId;
  const SStreamAncestorParamContext* pMatch = NULL;
  int32_t                            matchCount = 0;
  for (int32_t i = 0; i < taosArrayGetSize(pAncestorContext->pParamContexts); ++i) {
    const SStreamAncestorParamContext* pParam = taosArrayGet(pAncestorContext->pParamContexts, i);
    if (pParam != NULL && pParam->leafIdentity.gid == gid && pParam->paramIndex == paramIndex) {
      pMatch = pParam;
      ++matchCount;
    }
  }
  if (matchCount != 1) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t windowIndex = -1;
  int32_t code = stResolveNestedLeafWindowIndex(pExec->runtimeInfo.funcInfo.triggerType, &pMatch->leafIdentity,
                                                pCalcParam->notifyType, pCalcParam->extraNotifyContent, &windowIndex);
  if (code != TSDB_CODE_SUCCESS) return code;
  return stBuildNestedTriggerId(pMatch->leafIdentity.gid, &pMatch->leafIdentity.lineage, pMatch->leafIdentity.openingTs,
                                windowIndex, triggerId);
}

static int32_t streamDoNotificationCurrentWins(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec,
                                               const char* tbname, uint64_t notifyRows, bool* pFailureClassified) {
  int32_t             code = 0;
  int32_t             lino = 0;
  int32_t             winSize = 0;
  int32_t             nParam = 0;
  SSTriggerCalcParam* params = NULL;
  bool                attempted = false;
  bool                accepted = false;
  char*               pTriggerIdStorage = NULL;
  const char**        pTriggerIds = NULL;
  const bool          nested = BIT_FLAG_TEST_MASK(pTask->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN);
  const bool          persistOnly = stRunnerPersistsNoticesOnly(pTask);
  if (!stRunnerHasNotifySink(pTask)) {
    return TSDB_CODE_SUCCESS;
  }

  // isTbname marks the actual partition value, including direct child-table sources.
  char triggerTableName[TSDB_TABLE_NAME_LEN] = {0};
  TAOS_CHECK_GOTO(streamGetNotifyTriggerTableName(true, pExec->runtimeInfo.funcInfo.pStreamPartColVals,
                                                  triggerTableName, sizeof(triggerTableName)),
                  &lino, _exit);

  if (tbname[0] == '\0') {
    TAOS_CHECK_EXIT(stRunnerGetNotifyTbName(pTask, pExec, &tbname));
  }

  winSize = pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals->size;
  params = taosMemoryCalloc(winSize, sizeof(SSTriggerCalcParam));
  if (!params) {
    ST_TASK_ELOG("failed to init stream pesudo func vals array, size:%d", winSize);
    TAOS_CHECK_EXIT(terrno);
  }
  if (nested) {
    pTriggerIdStorage = taosMemoryCalloc(winSize, STREAM_NESTED_TRIGGER_ID_LEN);
    if (pTriggerIdStorage == NULL) {
      ST_TASK_ELOG("failed to init nested trigger id storage, size:%d", winSize);
      TAOS_CHECK_EXIT(terrno);
    }
    pTriggerIds = taosMemoryCalloc(winSize, sizeof(*pTriggerIds));
    if (pTriggerIds == NULL) {
      ST_TASK_ELOG("failed to init nested trigger id array, size:%d", winSize);
      TAOS_CHECK_EXIT(terrno);
    }
  }

  for (int i = 0; i < winSize; ++i) {
    SSTriggerCalcParam* pTriggerCalcParams = taosArrayGet(pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals, i);
    if (pTriggerCalcParams == NULL) {
      continue;
    }
    if (pTriggerCalcParams->resultNotifyContent == NULL) {
      ST_TASK_DLOG("%s no notify content for index:%d", __FUNCTION__, i);
      continue;
    }
    if (nested && stRunnerNotifyUsesNestedLeafId(pTriggerCalcParams->notifyType)) {
      char* pTriggerId = pTriggerIdStorage + (size_t)nParam * STREAM_NESTED_TRIGGER_ID_LEN;
      int32_t idCode = stRunnerBuildResultTriggerId(pTask, pExec, i, pTriggerId);
      if (!persistOnly) TAOS_CHECK_EXIT(idCode);
      if (idCode == TSDB_CODE_SUCCESS) pTriggerIds[nParam] = pTriggerId;
    }
    params[nParam] = *pTriggerCalcParams;
    ++nParam;
  }

  if (nested) {
    int64_t notifyStartMonoUs = stRunnerTimeAlignSinkNotifyStart(pTask);
    code = streamSendNestedResultNotifyInRound(&pTask->task, &pExec->pNotifyRound, pTask->streamName, tbname,
                                               triggerTableName,
                                               pExec->runtimeInfo.funcInfo.triggerType,
                                               pExec->runtimeInfo.funcInfo.groupId, pTask->notification.pNotifyAddrUrls,
                                               pTask->addOptions, params, pTriggerIds, nParam, &attempted, &accepted);
    stRunnerRecordTimeAlignSinkNotify(pExec, notifyStartMonoUs);
  } else {
    int64_t notifyStartMonoUs = stRunnerTimeAlignSinkNotifyStart(pTask);
    code = streamSendNotifyContentInRound(
        &pTask->task, &pExec->pNotifyRound, pTask->streamName, tbname, triggerTableName,
        pExec->runtimeInfo.funcInfo.triggerType,
        pExec->runtimeInfo.funcInfo.groupId, pExec->runtimeInfo.funcInfo.precision, pTask->notification.pNotifyAddrUrls,
        pTask->addOptions, params, nParam, &attempted, &accepted);
    stRunnerRecordTimeAlignSinkNotify(pExec, notifyStartMonoUs);
  }
  TAOS_CHECK_EXIT(code);

_exit:
  if (code != TSDB_CODE_SUCCESS || (attempted && !accepted)) {
    bool* pClassified =
        code != TSDB_CODE_SUCCESS && (pTask->addOptions & NOTIFY_ON_FAILURE_PAUSE) != 0 ? pFailureClassified : NULL;
    stRunnerRecordFailure(pTask, STREAM_RUNNER_FAILURE_NOTIFY, pClassified);
    if (code != TSDB_CODE_SUCCESS) {
      ST_TASK_ELOG("failed to send notification for task:%" PRIx64 ", code:%s lino:%d", pTask->task.streamId,
                   tstrerror(code), lino);
    } else {
      ST_TASK_ELOG("notification delivery failed for task:%" PRIx64, pTask->task.streamId);
    }
  } else {
    ST_TASK_DLOG("send notification for task:%" PRIx64 ", win count:%d", pTask->task.streamId, nParam);
    if (pTask->notification.calcNotifyOnly && pTask->task.persistNotify == NULL &&
        accepted && notifyRows > 0) {
      stRunnerRecordOutput(pTask, notifyRows, 1);
    }
  }
  if (persistOnly || (!nested && (pTask->addOptions & NOTIFY_ON_FAILURE_PAUSE) == 0)) {
    code = TSDB_CODE_SUCCESS;  // if notify error handle is 0, then ignore the error
  }
  clearNotifyContent(pExec, 0, winSize);
  taosMemoryFreeClear(pTriggerIds);
  taosMemoryFreeClear(pTriggerIdStorage);
  taosMemoryFreeClear(params);
  return code;
}

static int32_t streamDoNotification(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec, int32_t startWinIdx,
                                    int32_t endWinIdx, const char* tbname, bool lastFinished,
                                    bool* pFailureClassified) {
  int32_t             code = 0;
  int32_t             lino = 0;
  int32_t             nParam = endWinIdx - startWinIdx;
  uint64_t            notifyRows = 0;
  SSTriggerCalcParam* params = NULL;
  bool                attempted = false;
  bool                accepted = false;
  char*               pTriggerIdStorage = NULL;
  const char**        pTriggerIds = NULL;
  const bool          nested = BIT_FLAG_TEST_MASK(pTask->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN);
  const bool          persistOnly = stRunnerPersistsNoticesOnly(pTask);
  if (!stRunnerHasNotifySink(pTask)) {
    return TSDB_CODE_SUCCESS;
  }

  char triggerTableName[TSDB_TABLE_NAME_LEN] = {0};
  TAOS_CHECK_GOTO(streamGetNotifyTriggerTableName(true, pExec->runtimeInfo.funcInfo.pStreamPartColVals,
                                                  triggerTableName, sizeof(triggerTableName)),
                  &lino, _exit);

  if (tbname[0] == '\0') {
    TAOS_CHECK_EXIT(stRunnerGetNotifyTbName(pTask, pExec, &tbname));
  }

  params = taosMemoryCalloc(nParam, sizeof(SSTriggerCalcParam));
  if (!params) {
    ST_TASK_ELOG("failed to init stream pesudo func vals array, size:%d", nParam);
    TAOS_CHECK_EXIT(terrno);
  }
  if (nested) {
    pTriggerIdStorage = taosMemoryCalloc(nParam, STREAM_NESTED_TRIGGER_ID_LEN);
    if (pTriggerIdStorage == NULL) {
      ST_TASK_ELOG("failed to init nested trigger id storage, size:%d", nParam);
      TAOS_CHECK_EXIT(terrno);
    }
    pTriggerIds = taosMemoryCalloc(nParam, sizeof(*pTriggerIds));
    if (pTriggerIds == NULL) {
      ST_TASK_ELOG("failed to init nested trigger id array, size:%d", nParam);
      TAOS_CHECK_EXIT(terrno);
    }
  }

  nParam = 0;
  for (int i = startWinIdx; i < endWinIdx; ++i) {
    SSTriggerCalcParam* pTriggerCalcParams = taosArrayGet(pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals, i);
    if (pTriggerCalcParams == NULL) {
      ST_TASK_ELOG("%s failed to get trigger calc params for index:%d, size:%d", __FUNCTION__, i,
                   (int32_t)pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals->size);
      TAOS_CHECK_EXIT(TSDB_CODE_MND_STREAM_INTERNAL_ERROR);
    }
    if (pTriggerCalcParams->resultNotifyContent == NULL) {
      ST_TASK_DLOG("%s no notify content for index:%d", __FUNCTION__, i);
      continue;
    }
    if (nested && stRunnerNotifyUsesNestedLeafId(pTriggerCalcParams->notifyType)) {
      char* pTriggerId = pTriggerIdStorage + (size_t)nParam * STREAM_NESTED_TRIGGER_ID_LEN;
      int32_t idCode = stRunnerBuildResultTriggerId(pTask, pExec, i, pTriggerId);
      if (!persistOnly) TAOS_CHECK_EXIT(idCode);
      if (idCode == TSDB_CODE_SUCCESS) pTriggerIds[nParam] = pTriggerId;
    }
    uint64_t rows = pTriggerCalcParams->notifyResultRows;
    notifyRows = UINT64_MAX - notifyRows < rows ? UINT64_MAX : notifyRows + rows;
    params[nParam] = *pTriggerCalcParams;
    ++nParam;
  }

  if (nested) {
    int64_t notifyStartMonoUs = stRunnerTimeAlignSinkNotifyStart(pTask);
    code = streamSendNestedResultNotifyInRound(&pTask->task, &pExec->pNotifyRound, pTask->streamName, tbname,
                                               triggerTableName,
                                               pExec->runtimeInfo.funcInfo.triggerType,
                                               pExec->runtimeInfo.funcInfo.groupId, pTask->notification.pNotifyAddrUrls,
                                               pTask->addOptions, params, pTriggerIds, nParam, &attempted, &accepted);
    stRunnerRecordTimeAlignSinkNotify(pExec, notifyStartMonoUs);
  } else {
    int64_t notifyStartMonoUs = stRunnerTimeAlignSinkNotifyStart(pTask);
    code = streamSendNotifyContentInRound(
        &pTask->task, &pExec->pNotifyRound, pTask->streamName, tbname, triggerTableName,
        pExec->runtimeInfo.funcInfo.triggerType,
        pExec->runtimeInfo.funcInfo.groupId, pExec->runtimeInfo.funcInfo.precision, pTask->notification.pNotifyAddrUrls,
        pTask->addOptions, params, nParam, &attempted, &accepted);
    stRunnerRecordTimeAlignSinkNotify(pExec, notifyStartMonoUs);
  }

_exit:
  if (code != TSDB_CODE_SUCCESS || (attempted && !accepted)) {
    bool* pClassified =
        code != TSDB_CODE_SUCCESS && (pTask->addOptions & NOTIFY_ON_FAILURE_PAUSE) != 0 ? pFailureClassified : NULL;
    stRunnerRecordFailure(pTask, STREAM_RUNNER_FAILURE_NOTIFY, pClassified);
    if (code != TSDB_CODE_SUCCESS) {
      ST_TASK_ELOG("failed to send notification for task:%" PRIx64 ", code:%s", pTask->task.streamId, tstrerror(code));
    } else {
      ST_TASK_ELOG("notification delivery failed for task:%" PRIx64, pTask->task.streamId);
    }
  } else {
    ST_TASK_DLOG("send notification for task:%" PRIx64 ", win count:%d", pTask->task.streamId, nParam);
    if (pTask->notification.calcNotifyOnly && pTask->task.persistNotify == NULL &&
        accepted && notifyRows > 0) {
      stRunnerRecordOutput(pTask, notifyRows, 1);
    }
  }
  if (persistOnly || (!nested && (pTask->addOptions & NOTIFY_ON_FAILURE_PAUSE) == 0)) {
    code = TSDB_CODE_SUCCESS;  // if notify error handle is 0, then ignore the error
  }
  if (!lastFinished) {
    // Retain the last window's identity for its next batch.
    --endWinIdx;
    clearNotifyParamHeapFields(taosArrayGet(pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals, endWinIdx), false);
  }
  clearNotifyContent(pExec, startWinIdx, endWinIdx);
  taosMemoryFreeClear(pTriggerIds);
  taosMemoryFreeClear(pTriggerIdStorage);
  taosMemoryFreeClear(params);
  return code;
}

static int32_t streamDoNotification1For1(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec,
                                         const SSDataBlock* pBlock, SStreamRunnerResultState* frame, uint64_t rows,
                                         bool finished) {
  int32_t    code = 0;
  int32_t    lino = 0;
  const bool nested = BIT_FLAG_TEST_MASK(pTask->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN);
  const bool persistOnly = stRunnerPersistsNoticesOnly(pTask);
  const char* tbname = pExec->tbname;
  bool        attempted = false;
  bool        accepted = false;

  const int32_t endRow = pBlock && pBlock->info.rows > 0 ? pBlock->info.rows - 1 : 0;

  char triggerTableName[TSDB_TABLE_NAME_LEN] = {0};
  TAOS_CHECK_GOTO(streamGetNotifyTriggerTableName(true, pExec->runtimeInfo.funcInfo.pStreamPartColVals,
                                                  triggerTableName, sizeof(triggerTableName)),
                  &lino, _exit);

  if (tbname[0] == '\0') {
    TAOS_CHECK_GOTO(stRunnerGetNotifyTbName(pTask, pExec, &tbname), &lino, _exit);
  }
  char* pContent = NULL;
  bool  hasNotifyRows = false;
  code = streamBuildBlockResultNotifyContent(pTask, pBlock, &pContent, pTask->output.outCols, 0, endRow,
                                             frame->notify.offset, finished, &hasNotifyRows);
  if (code == 0 && hasNotifyRows) {
    ST_TASK_DLOG("start to send notification, bytes:%zu", strlen(pContent));
    int32_t             index = frame->notify.winIdx;
    SSTriggerCalcParam* pTriggerCalcParams = taosArrayGet(pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals, index);
    if (pTriggerCalcParams == NULL) {
      ST_TASK_ELOG("%s failed to get trigger calc params for index:%d, size:%d", __FUNCTION__, index,
                   (int32_t)pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals->size);
      taosMemoryFreeClear(pContent);
      code = TSDB_CODE_MND_STREAM_INTERNAL_ERROR;
      lino = __LINE__;
      goto _exit;
    }
    pTriggerCalcParams->resultNotifyContent = pContent;

    pTriggerCalcParams->notifyResultRows = rows;
    if (nested) {
      char        triggerId[STREAM_NESTED_TRIGGER_ID_LEN] = {0};
      const char* pTriggerIds[1] = {NULL};
      if (stRunnerNotifyUsesNestedLeafId(pTriggerCalcParams->notifyType)) {
        code = stRunnerBuildResultTriggerId(pTask, pExec, index, triggerId);
        if (code == TSDB_CODE_SUCCESS) pTriggerIds[0] = triggerId;
      }
      if (code == TSDB_CODE_SUCCESS || persistOnly) {
        int64_t notifyStartMonoUs = stRunnerTimeAlignSinkNotifyStart(pTask);
        code = streamSendNestedResultNotifyInRound(
            &pTask->task, &pExec->pNotifyRound, pTask->streamName, tbname, triggerTableName,
            pExec->runtimeInfo.funcInfo.triggerType,
            pExec->runtimeInfo.funcInfo.groupId, pTask->notification.pNotifyAddrUrls, pTask->addOptions,
            pTriggerCalcParams, pTriggerIds, 1, &attempted, &accepted);
        stRunnerRecordTimeAlignSinkNotify(pExec, notifyStartMonoUs);
      }
    } else {
      int64_t notifyStartMonoUs = stRunnerTimeAlignSinkNotifyStart(pTask);
      code = streamSendNotifyContentInRound(
          &pTask->task, &pExec->pNotifyRound, pTask->streamName, tbname, triggerTableName,
          pExec->runtimeInfo.funcInfo.triggerType,
          pExec->runtimeInfo.funcInfo.groupId, pExec->runtimeInfo.funcInfo.precision,
          pTask->notification.pNotifyAddrUrls, pTask->addOptions, pTriggerCalcParams, 1, &attempted, &accepted);
      stRunnerRecordTimeAlignSinkNotify(pExec, notifyStartMonoUs);
    }
    clearNotifyParamHeapFields(pTriggerCalcParams, finished);
  } else if (code == 0) {
    taosMemoryFreeClear(pContent);
  }
_exit:
  if (code != TSDB_CODE_SUCCESS || (attempted && !accepted)) {
    bool* pClassified = code != TSDB_CODE_SUCCESS && (pTask->addOptions & NOTIFY_ON_FAILURE_PAUSE) != 0
                            ? &frame->failureClassified
                            : NULL;
    stRunnerRecordFailure(pTask, STREAM_RUNNER_FAILURE_NOTIFY, pClassified);
    if (code != TSDB_CODE_SUCCESS) {
      ST_TASK_ELOG("%s failed at line %d since %s", __FUNCTION__, lino, tstrerror(code));
    } else {
      ST_TASK_ELOG("notification delivery failed for task:%" PRIx64, pTask->task.streamId);
    }
  } else if (pTask->notification.calcNotifyOnly && pTask->task.persistNotify == NULL && accepted && rows > 0) {
    stRunnerRecordOutput(pTask, rows, 1);
  }
  if (persistOnly || code == TSDB_CODE_STREAM_INVALID_NOTIFY ||
      (!nested && (pTask->addOptions & NOTIFY_ON_FAILURE_PAUSE) == 0)) {
    return TSDB_CODE_SUCCESS;
  }
  return code;
}

static int32_t stRunnerFlushNotification(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec,
                                         SStreamRunnerResultState* frame, SRunnerNotifyBatch* batch, bool finished) {
  int32_t      code = TSDB_CODE_SUCCESS;
  SSDataBlock* block = batch->block;
  if (block) {
    if (pExec->runtimeInfo.funcInfo.withExternalWindow) {
      int32_t end = block->info.rows - 1;
      code = streamPrepareNotification(pTask, pExec, block, batch->winIdx, 0, end, batch->offset, finished,
                                       &frame->failureClassified);
      if (code == TSDB_CODE_SUCCESS && !stRunnerPersistsNoticesOnly(pTask)) {
        code = streamDoNotification(pTask, pExec, batch->startWinIdx, batch->winIdx + 1, pExec->tbname, finished,
                                    &frame->failureClassified);
      }
    } else {
      code = streamDoNotification1For1(pTask, pExec, block, frame, batch->rows, finished);
    }
    // Include skipped batches so receivers can detect a gap in either execution path.
    if (!finished) batch->offset += batch->rows;
    blockDataDestroy(block);
    batch->block = NULL;
  }
  if (finished) batch->offset = 0;
  return code;
}

static void stRunnerDestroyNotifyBatch(void* p) { blockDataDestroy(((SRunnerNotifyBatch*)p)->block); }

static int32_t stRunnerFinishNotifications(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec,
                                           SStreamRunnerResultState* frame) {
  if (frame->overlapNotify == NULL) {
    return stRunnerFlushNotification(pTask, pExec, frame, &frame->notify, true);
  }
  for (int32_t i = 0; i < taosArrayGetSize(frame->overlapNotify); ++i) {
    SRunnerNotifyBatch* batch = taosArrayGet(frame->overlapNotify, i);
    TAOS_CHECK_RETURN(stRunnerFlushNotification(pTask, pExec, frame, batch, true));
  }
  taosArrayDestroy(frame->overlapNotify);
  frame->overlapNotify = NULL;
  return TSDB_CODE_SUCCESS;
}

static int32_t stRunnerNotifyResultSlice(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec,
                                         SStreamRunnerResultState* frame, SSDataBlock* block, int32_t winIdx,
                                         int32_t start, int32_t end, bool finished, int32_t startWinIdx) {
  if (!stRunnerHasNotifySink(pTask)) return TSDB_CODE_SUCCESS;
  uint64_t                      rows = stRunnerCountNotificationRows(pTask, block, start, end);
  SRunnerNotifyBatch*           batch = &frame->notify;
  const SStreamRuntimeFuncInfo* info = &pExec->runtimeInfo.funcInfo;
  if (info->withExternalWindow && (pTask->addOptions & CALC_SLIDING_OVERLAP) != 0 &&
      taosArrayGetSize(info->pStreamPesudoFuncVals) > 1) {
    // Overlapping windows can alternate even within a block. A different window cannot close this one.
    if (rows == 0) return TSDB_CODE_SUCCESS;
    if (frame->overlapNotify == NULL) {
      frame->overlapNotify = taosArrayInit_s(sizeof(SRunnerNotifyBatch), taosArrayGetSize(info->pStreamPesudoFuncVals));
      if (frame->overlapNotify == NULL) {
        int32_t code = terrno;
        stRunnerRecordFailure(pTask, STREAM_RUNNER_FAILURE_NOTIFY, &frame->failureClassified);
        return code;
      }
    }
    batch = taosArrayGet(frame->overlapNotify, winIdx);
    if (batch == NULL) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    startWinIdx = winIdx;
    finished = false;
  } else if (winIdx != batch->winIdx) {
    TAOS_CHECK_RETURN(stRunnerFlushNotification(pTask, pExec, frame, batch, true));
  }
  batch->winIdx = winIdx;
  if (batch->block && (rows > 0 || finished)) {
    TAOS_CHECK_RETURN(stRunnerFlushNotification(pTask, pExec, frame, batch, rows == 0));
  }

  if (finished || rows == 0) {
    if (info->withExternalWindow) {
      return streamPrepareNotification(pTask, pExec, block, winIdx, start, end, batch->offset, true,
                                       &frame->failureClassified);
    }
    return streamDoNotification1For1(pTask, pExec, block, frame, rows, true);
  }

  // The executor reuses its block. Keep only this window's last matching slice.
  batch->rows = rows;
  batch->startWinIdx = startWinIdx;
  int32_t code = start == 0 && end + 1 == block->info.rows
                     ? createOneDataBlock(block, true, &batch->block)
                     : blockDataExtractBlock(block, start, end - start + 1, &batch->block);
  if (code != TSDB_CODE_SUCCESS) {
    bool pause = (pTask->addOptions & NOTIFY_ON_FAILURE_PAUSE) != 0;
    stRunnerRecordFailure(pTask, STREAM_RUNNER_FAILURE_NOTIFY, pause ? &frame->failureClassified : NULL);
    bool nested = BIT_FLAG_TEST_MASK(pTask->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN);
    if (stRunnerPersistsNoticesOnly(pTask) || (!pause && !nested)) {
      batch->offset += rows;
      return TSDB_CODE_SUCCESS;
    }
  }
  return code;
}

static int32_t stRunnerHandleSingleWinResultBlock(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec,
                                                  SSDataBlock* pBlock, SStreamRunnerResultState* frame) {
  bool hasNotifySink = stRunnerHasNotifySink(pTask);
  bool inputWritten = false;
  int32_t code = stRunnerMergeOutputBlock(pTask, pExec, pBlock, false, &frame->createTable, &frame->failureClassified,
                                          hasNotifySink ? &inputWritten : NULL);
  if (code == TSDB_CODE_SUCCESS && hasNotifySink) {
    int32_t end = pBlock && pBlock->info.rows > 0 ? pBlock->info.rows - 1 : 0;
    int32_t winIdx = pExec->runtimeInfo.funcInfo.curOutIdx;
    code = stRunnerNotifyResultSlice(pTask, pExec, frame, pBlock, winIdx, 0, end, frame->finished, winIdx);
  }
  if (inputWritten) blockDataCleanup(pBlock);
  return code;
}

static int32_t stRunnerMergeBlockHandleOverflow(const SSDataBlock* pSrc, SSDataBlock* pDst, int32_t start,
                                                int32_t rowsToCopy, SSDataBlock** ppExtraBlock) {
  *ppExtraBlock = NULL;
  int32_t code = 0;
  if (pDst->info.rows + rowsToCopy > 4096) {
    int32_t rowsToCopy2 = 4096 - pDst->info.rows;
    if (rowsToCopy2 > 0) {
      code = blockDataMergeNRows(pDst, pSrc, start, rowsToCopy2);
      if (code != 0) return code;
      start += rowsToCopy2;
      rowsToCopy -= rowsToCopy2;
    }
  }
  if (rowsToCopy > 0) {
    code = createOneDataBlock(pSrc, false, ppExtraBlock);
    if (code == 0) {
      code = blockDataMergeNRows(*ppExtraBlock, pSrc, start, rowsToCopy);
      if (code != 0) {
        blockDataDestroy(*ppExtraBlock);
        *ppExtraBlock = NULL;
      }
    }
  }
  return code;
}

static void printOutputProjBlock(SStreamRunnerTask* pTask, const SSDataBlock* pBlock, const SArray* pWinIdxArr) {
  if (stDebugFlag & DEBUG_DEBUG) {
    if (pBlock == NULL || pBlock->info.rows == 0) {
      stDebugL("output projection block is null or has no rows");
      return;
    }

#define tsBufferMax 8192
    char    tsString[tsBufferMax] = {0};
    char    tempBuffer[32] = {0};
    int32_t tsLen = 0;

    SColumnInfoData* pTsCol = taosArrayGet(pBlock->pDataBlock, 0);
    for (int32_t i = 0; i < pBlock->info.rows; ++i) {
      if (tsLen > 0) {
        tsString[tsLen] = ',';
        tsLen++;
      }
      if (colDataIsNull_s(pTsCol, i)) {
        TAOS_UNUSED(snprintf(tsString + tsLen, tsBufferMax - tsLen, "null"));
        tsLen += 4;
      } else {
        int64_t* pTsData = (int64_t*)colDataGetNumData(pTsCol, i);
        TAOS_UNUSED(snprintf(tempBuffer, sizeof(tempBuffer), "%"PRId64, *pTsData));
        TAOS_UNUSED(snprintf(tsString + tsLen, tsBufferMax - tsLen, "%s", tempBuffer));
        tsLen += strlen(tempBuffer);

      }
      if (tsLen >= tsBufferMax - 32) {
        ST_TASK_DLOG("output projection block ts:%s ...", tsString);
        tsLen = 0;
        tsString[0] = '\0';
      }
    }
    if (tsLen > 0) {
      ST_TASK_DLOG("output projection block ts:%s", tsString);
    }
    tsLen = 0;
    tsString[0] = '\0';
    if (pWinIdxArr && pWinIdxArr->size > 0) {
      for (int i = 0; i < pWinIdxArr->size; ++i) {
        int64_t idx = *(int64_t*)taosArrayGet(pWinIdxArr, i);
        snprintf(tempBuffer, sizeof(tempBuffer), "%"PRId64, idx);
        char* p = strncat(tsString, tempBuffer, tsBufferMax - tsLen - 1);
        tsLen += strlen(tempBuffer);
        if (tsLen >= tsBufferMax - 12) {
          ST_TASK_DLOG("output projection block win idx:%s ...", tsString);
          tsLen = 0;
          tsString[0] = '\0';
        }
      }
    }
    if (tsLen > 0) {
      ST_TASK_DLOG("output projection block win idx:%s", tsString);
    }
  }
}

static int32_t stRunnerMergeExternalWinOutput(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec,
                                              SSDataBlock** ppForceOutBlock, bool finished, bool* createTable,
                                              bool* pFailureClassified) {
  if (finished || ((*ppForceOutBlock) && (*ppForceOutBlock)->info.rows > 0)) {
    int32_t code = stRunnerMergeOutputBlock(pTask, pExec, *ppForceOutBlock, false, createTable, pFailureClassified, NULL);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t stRunnerTopTaskHandleExternalWinOutputBlock(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec,
                                                           SSDataBlock* pBlock, SSDataBlock** ppForceOutBlock,
                                                           int32_t* pNextOutIdx, bool finished, bool* createTable,
                                                           int64_t                   requestStartMonoUs,
                                                           SStreamRunnerResultState* frame) {
  bool*                         pFailureClassified = &frame->failureClassified;
  int32_t code = 0;
  int     lino = 0;
  int32_t startWinIdx = *pNextOutIdx;
  int32_t endWinIdx = 0;
  const SStreamRuntimeFuncInfo* info = &pExec->runtimeInfo.funcInfo;
  // The single-group loop can also end when its output cursor reaches the window count.
  const bool                lastFinished = finished || (!info->isMultiGroupCalc && info->curOutIdx >= frame->winNum);
  SStreamRunnerResultState* state = pExec->pResultState;
  if (state && state->externalStep) {
    startWinIdx = state->externalStart;
    switch (state->externalStep) {
      case 1:
        goto emptyOutput;
      case 2:
        goto forceOutput;
      case 3:
        goto dataOutput;
    }
  }
  if (*ppForceOutBlock) blockDataCleanup(*ppForceOutBlock);

  if (stRunnerHasNotifySink(pTask) ||
      (taosArrayGetSize(pExec->runtimeInfo.pForceOutputCols) > 0)) {
    if (pBlock == NULL || pBlock->info.rows == 0) {
      TAOS_CHECK_GOTO(stRunnerFinishNotifications(pTask, pExec, frame), &lino, _exit);
      // no data in current block, force output all windows between last output window and current window
      while (*pNextOutIdx < pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals->size) {
        TAOS_CHECK_GOTO(streamForceOutput(pExec->pExecutor, ppForceOutBlock, *pNextOutIdx), &lino, _exit);
        stRunnerRecordReadyWindow(pTask, requestStartMonoUs,
                                  *ppForceOutBlock != NULL && (*ppForceOutBlock)->info.rows > 0);
        TAOS_CHECK_GOTO(
            streamPrepareNotification(pTask, pExec, *ppForceOutBlock, *pNextOutIdx, 0, 0, 0, true, pFailureClassified),
            &lino, _exit);
        // won't overflow, total rows should smaller than 4096
        (*pNextOutIdx)++;
      }
      if (startWinIdx < *pNextOutIdx) {
        if (!pExec->runtimeInfo.funcInfo.isMultiGroupCalc || *createTable ||
            (*ppForceOutBlock != NULL && (*ppForceOutBlock)->info.rows > 0)) {
        emptyOutput:
          code = stRunnerMergeOutputBlock(pTask, pExec, *ppForceOutBlock, false, createTable, pFailureClassified, NULL);
          if (state) state->externalStep = code == TSDB_CODE_ACTION_IN_PROGRESS ? 1 : 0;
          TAOS_CHECK_GOTO(code, &lino, _exit);
        }
        if (!stRunnerPersistsNoticesOnly(pTask)) {
          endWinIdx = *pNextOutIdx;
          TAOS_CHECK_GOTO(
              streamDoNotification(pTask, pExec, startWinIdx, endWinIdx, pExec->tbname, true, pFailureClassified),
              &lino, _exit);
        }
      }
      return TSDB_CODE_SUCCESS;
    }

    // printOutputProjBlock(pTask, pBlock, pExec->runtimeInfo.funcInfo.pStreamBlkWinIdx);
    bool    preparedGap = false;
    SArray* pBlkWinIdx = pExec->runtimeInfo.funcInfo.pStreamBlkWinIdx;
    if (pBlkWinIdx == NULL || taosArrayGetSize(pBlkWinIdx) == 0) {
      int32_t totalWins = (int32_t)taosArrayGetSize(pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals);
      int32_t remainingWins = totalWins - *pNextOutIdx;
      // With a single window there is no ambiguity, even after the first block.
      bool continuation = totalWins == 1 && *pNextOutIdx == 1 && stRunnerHasNotifySink(pTask);
      if (remainingWins != 1 && !continuation) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        lino = __LINE__;
        ST_TASK_ELOG("missing external-window row index for output block, remainingWins:%d, rows:%" PRId64,
                     remainingWins, pBlock->info.rows);
        goto _exit;
      }

      startWinIdx = totalWins - 1;
      if (!continuation) {
        stRunnerRecordReadyWindow(pTask, requestStartMonoUs, true);
        (*pNextOutIdx)++;
      }
      TAOS_CHECK_GOTO(stRunnerNotifyResultSlice(pTask, pExec, frame, pBlock, startWinIdx, 0, pBlock->info.rows - 1,
                                                lastFinished, startWinIdx),
                      &lino, _exit);
    } else {
      for (int32_t i = 0; i < taosArrayGetSize(pBlkWinIdx); ++i) {
        int64_t idx = *(int64_t*)taosArrayGet(pBlkWinIdx, i);
        int32_t winOutIdx = idx & 0xFFFFFFFF;
        int32_t rowStartIdx = idx >> 32;
        int32_t rowEndIdx = i + 1 < taosArrayGetSize(pBlkWinIdx)
                                ? (*(int64_t*)taosArrayGet(pBlkWinIdx, i + 1) >> 32) - 1
                                : (int32_t)pBlock->info.rows - 1;
        startWinIdx = TMIN(startWinIdx, winOutIdx);
        if (*pNextOutIdx < winOutIdx) {
          preparedGap = true;
          TAOS_CHECK_GOTO(stRunnerFlushNotification(pTask, pExec, frame, &frame->notify, true), &lino, _exit);
        }
        while (*pNextOutIdx < winOutIdx) {
          TAOS_CHECK_GOTO(streamForceOutput(pExec->pExecutor, ppForceOutBlock, *pNextOutIdx), &lino, _exit);
          stRunnerRecordReadyWindow(pTask, requestStartMonoUs,
                                    *ppForceOutBlock != NULL && (*ppForceOutBlock)->info.rows > 0);
          TAOS_CHECK_GOTO(streamPrepareNotification(pTask, pExec, *ppForceOutBlock, *pNextOutIdx, 0, 0, 0, true,
                                                    pFailureClassified),
                          &lino, _exit);
          (*pNextOutIdx)++;
        }
        if (*pNextOutIdx == winOutIdx) {
          stRunnerRecordReadyWindow(pTask, requestStartMonoUs, rowEndIdx >= rowStartIdx);
          (*pNextOutIdx)++;
        }
        bool complete = lastFinished || i + 1 < taosArrayGetSize(pBlkWinIdx);
        TAOS_CHECK_GOTO(stRunnerNotifyResultSlice(pTask, pExec, frame, pBlock, winOutIdx, rowStartIdx, rowEndIdx,
                                                  complete, startWinIdx),
                        &lino, _exit);
      }
    }
    // Overlapping slices are sent individually. Only forced output can still be ready for a block send.
    if (frame->overlapNotify != NULL && !preparedGap) startWinIdx = *pNextOutIdx;
  forceOutput:
    code = stRunnerMergeExternalWinOutput(pTask, pExec, ppForceOutBlock, finished, createTable, pFailureClassified);
    if (state) state->externalStep = code == TSDB_CODE_ACTION_IN_PROGRESS ? 2 : 0;
    TAOS_CHECK_GOTO(code, &lino, _exit);
  } else if (pBlock == NULL || pBlock->info.rows == 0) {
    while (*pNextOutIdx < pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals->size) {
      stRunnerRecordReadyWindow(pTask, requestStartMonoUs, false);
      (*pNextOutIdx)++;
    }
  } else {
    SArray* pBlkWinIdx = pExec->runtimeInfo.funcInfo.pStreamBlkWinIdx;
    if (pBlkWinIdx == NULL || taosArrayGetSize(pBlkWinIdx) == 0) {
      stRunnerRecordReadyWindow(pTask, requestStartMonoUs, true);
      (*pNextOutIdx)++;
    } else {
      for (int32_t i = 0; i < taosArrayGetSize(pBlkWinIdx); ++i) {
        int64_t idx = *(int64_t*)taosArrayGet(pBlkWinIdx, i);
        int32_t winOutIdx = idx & 0xFFFFFFFF;
        while (*pNextOutIdx < winOutIdx) {
          stRunnerRecordReadyWindow(pTask, requestStartMonoUs, false);
          (*pNextOutIdx)++;
        }
        if (*pNextOutIdx == winOutIdx) {
          stRunnerRecordReadyWindow(pTask, requestStartMonoUs, true);
          (*pNextOutIdx)++;
        }
      }
    }
  }

  if (pBlock != NULL && (!pExec->runtimeInfo.funcInfo.isMultiGroupCalc || pBlock->info.rows > 0 || *createTable)) {
  dataOutput:
    code = stRunnerMergeOutputBlock(pTask, pExec, pBlock, finished, createTable, pFailureClassified, NULL);
    if (state) state->externalStep = code == TSDB_CODE_ACTION_IN_PROGRESS ? 3 : 0;
    TAOS_CHECK_GOTO(code, &lino, _exit);
  }
  endWinIdx = *pNextOutIdx;
  if (lastFinished && frame->overlapNotify != NULL) {
    TAOS_CHECK_GOTO(stRunnerFinishNotifications(pTask, pExec, frame), &lino, _exit);
  }
  if (!frame->notify.block && endWinIdx > startWinIdx && !stRunnerPersistsNoticesOnly(pTask)) {
    TAOS_CHECK_GOTO(streamDoNotification(pTask, pExec, startWinIdx, endWinIdx, pExec->tbname, true, pFailureClassified),
                    &lino, _exit);
  }
_exit:
  if (state && code == TSDB_CODE_ACTION_IN_PROGRESS) {
    state->externalStart = startWinIdx;
    return code;
  }
  if (code != 0) {
    ST_TASK_ELOG("failed to handle output block, code:%s, lino:%d", tstrerror(code), lino);
  }
  return code;
}

static int32_t stRunnerBuildTask(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec) {
  int32_t vgId = pTask->task.nodeId;
  int64_t st = taosGetTimestampMs();
  int64_t streamId = pTask->task.streamId;
  int32_t taskId = pTask->task.taskId;
  int32_t code = 0;

  ST_TASK_DLOG("vgId:%d start to build stream task", vgId);
  SReadHandle handle = {0};
  handle.streamRtInfo = &pExec->runtimeInfo;
  handle.pMsgCb = &pTask->msgCb;
  //handle.pMsgCb = pTask->pMsgCb;
  handle.pWorkerCb = pTask->pWorkerCb;
  if (pTask->topTask && !pTask->notification.calcNotifyOnly) {
    SStreamInserterParam params = {.dbFName = pTask->output.outDbFName,
                                   .tbname = pExec->tbname,
                                   .pFields = pTask->output.outCols,
                                   .pFullFields = pTask->output.outStbFullCols,
                                   .pFullColCids = pTask->output.outStbFullColCids,
                                   .pTagFields = pTask->output.outTags,
                                   .suid = pTask->output.outStbUid,
                                   .tbType = pTask->output.outTblType,
                                   .sver = pTask->output.outStbVersion,
                                   .stbname = pTask->output.outSTbName,
                                   .pSinkHandle = NULL,
                                   .colCids = pTask->output.colCids,
                                   .tagCids = pTask->output.tagCids};
    code = qCreateStreamExecTaskInfo(&pExec->pExecutor, (void*)pExec->pPlan, &handle, &params, vgId, taskId);
    pExec->pSinkHandle = params.pSinkHandle;
  } else {
    code = qCreateStreamExecTaskInfo(&pExec->pExecutor, (void*)pExec->pPlan, &handle, NULL, vgId, taskId);
  }
  if (code) {
    ST_TASK_ELOG("failed to build task, code:%s", tstrerror(code));
    /* A failed create may destroy the task it built while still handing back its handle, so the
     * executor must never be kept: the cleanup path below samples the executor memory and would
     * otherwise dereference freed memory. */
    pExec->pExecutor = NULL;
    return code;
  }

  code = qSetTaskId(pExec->pExecutor, taskId, streamId);
  if (code) {
    return code;
  }

  if (code) {
    ST_TASK_ELOG("failed to set stream notify info, code:%s", tstrerror(code));
    return code;
  }

  int64_t elapsedMs = taosGetTimestampMs() - st;
  double  el = elapsedMs / 1000.0;
  if (pExec->everBuilt) {
    // The slot was idle long enough for the recycler to destroy the executor; the plan and
    // output parameters stayed on the task, so this rebuild is local (no mnode round-trip).
    ST_TASK_ILOG("[runner exec]rebuilt recycled executor, execId:%d, elapsed:%" PRId64 "ms",
                 pExec->runtimeInfo.execId, elapsedMs);
  } else {
    pExec->everBuilt = true;
    ST_TASK_DLOG("expand stream task completed, elapsed time:%.2fsec", el);
  }

  stRunnerInvalidateExecutorMemorySnapshot(pExec);
  return code;
}

static uint64_t stRunnerCountRequestWindows(const SSTriggerCalcRequest* pReq) {
  if (!pReq->isMultiGroupCalc) return taosArrayGetSize(pReq->params);
  if (pReq->pGroupCalcInfos == NULL) return 0;

  uint64_t                windows = 0;
  int32_t                 iter = 0;
  SSTriggerGroupCalcInfo* pGroup = tSimpleHashIterate(pReq->pGroupCalcInfos, NULL, &iter);
  while (pGroup != NULL) {
    uint64_t groupWindows = taosArrayGetSize(pGroup->pParams);
    windows = UINT64_MAX - windows < groupWindows ? UINT64_MAX : windows + groupWindows;
    pGroup = tSimpleHashIterate(pReq->pGroupCalcInfos, pGroup, &iter);
  }
  return windows;
}

static int32_t stRunnerValidateContextPolicy(const SStreamRunnerTask* pTask, const SSTriggerCalcRequest* pReq) {
  const bool nested = BIT_FLAG_TEST_MASK(pTask->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN);
  return tValidateSTriggerCalcRequestAncestorContext(pReq, nested);
}

static bool stRunnerIsLegacyCreateOnlyRequest(const SSTriggerCalcRequest* pReq) {
  return pReq != NULL && !pReq->isMultiGroupCalc && pReq->createTable == 1 && taosArrayGetSize(pReq->params) == 0 &&
         (pReq->pGroupCalcInfos == NULL || tSimpleHashGetSize(pReq->pGroupCalcInfos) == 0) &&
         (pReq->pGroupReadInfos == NULL || tSimpleHashGetSize(pReq->pGroupReadInfos) == 0);
}

static bool stRunnerIsCanonicalCreateOnlyRequest(const SSTriggerCalcRequest* pReq) {
  if (pReq == NULL || pReq->isMultiGroupCalc || pReq->createTable != 1 || taosArrayGetSize(pReq->params) != 1 ||
      (pReq->pGroupCalcInfos != NULL && tSimpleHashGetSize(pReq->pGroupCalcInfos) != 0) ||
      (pReq->pGroupReadInfos != NULL && tSimpleHashGetSize(pReq->pGroupReadInfos) != 0)) {
    return false;
  }

  const SSTriggerCalcParam* pParam = taosArrayGet(pReq->params, 0);
  if (pParam == NULL || pParam->notifyType != 0 || pParam->extraNotifyContent != NULL ||
      pParam->pExternalWindowData != NULL || pParam->hasPrevWindow) {
    return false;
  }
  const SSTriggerCalcParam empty = {0};
  return memcmp(pParam, &empty, offsetof(SSTriggerCalcParam, notifyType)) == 0;
}

static int32_t stRunnerValidateBrandNewRequest(const SStreamRunnerTask* pTask, const SSTriggerCalcRequest* pReq,
                                               bool legacyCreateOnly, bool canonicalCreateOnly) {
  SSTriggerCalcRequest        view = *pReq;
  const SSTriggerCalcRequest* pAdmitted = pReq;
  SArray*                     pSyntheticParams = NULL;
  int32_t                     code = TSDB_CODE_SUCCESS;

  if (legacyCreateOnly) {
    pSyntheticParams = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
    if (pSyntheticParams == NULL) return terrno;
    view.params = pSyntheticParams;
    pAdmitted = &view;
  }

  code = tValidateSTriggerCalcRequest(pAdmitted);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  if ((legacyCreateOnly || canonicalCreateOnly) &&
      BIT_FLAG_TEST_MASK(pTask->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN) && pAdmitted->pContextPolicy == NULL) {
    code = TSDB_CODE_INVALID_PARA;
    goto _exit;
  }
  if (!legacyCreateOnly && !canonicalCreateOnly) code = stRunnerValidateContextPolicy(pTask, pAdmitted);

_exit:
  taosArrayDestroy(pSyntheticParams);
  return code;
}

static void stRunnerClearSettlementAliases(SStreamRuntimeFuncInfo* pRuntime) {
  pRuntime->pStreamPesudoFuncVals = NULL;
  pRuntime->pStreamPartColVals = NULL;
  pRuntime->pStreamBlkWinIdx = NULL;
  pRuntime->curGrpCalc = NULL;
  pRuntime->groupId = 0;
  pRuntime->createTable = NULL;
  pRuntime->rollupTbCount = 0;
}

static void stRunnerClearPublishedGroupAliases(SStreamRuntimeFuncInfo* pRuntime) {
  stRunnerClearSettlementAliases(pRuntime);
  tClearStreamCurrentGroupRead(pRuntime);
}

static void stRunnerCleanupCalcRequestRuntime(SStreamRuntimeInfo* pRuntimeInfo) {
  SStreamRuntimeFuncInfo* pRuntime = &pRuntimeInfo->funcInfo;
  qClearStreamFetchRuntime(pRuntimeInfo);
  tDestroyStreamFetchContext(&pRuntimeInfo->pPreparedFetchContext);
  tDestroyStreamContextFrames(&pRuntimeInfo->pContextFrames);
  if (pRuntime->isMultiGroupCalc) {
    stRunnerClearPublishedGroupAliases(pRuntime);
    qCleanupExternalWindowGroupCtx(pRuntime->pGroupCalcInfos);
  } else {
    taosArrayDestroyEx(pRuntime->pStreamPesudoFuncVals, tDestroySSTriggerCalcParam);
    pRuntime->pStreamPesudoFuncVals = NULL;
    taosArrayDestroyEx(pRuntime->pStreamPartColVals, tDestroySStreamGroupValue);
    pRuntime->pStreamPartColVals = NULL;
  }

  tDestroyStreamContextPolicy(&pRuntime->pContextPolicy);
  tDestroyStreamAncestorContext(&pRuntime->pAncestorContext);
  if (pRuntime->pGroupReadInfos != NULL) {
    tSimpleHashCleanup(pRuntime->pGroupReadInfos);
    pRuntime->pGroupReadInfos = NULL;
  }
  if (pRuntime->pGroupCalcInfos != NULL) {
    tSimpleHashCleanup(pRuntime->pGroupCalcInfos);
    pRuntime->pGroupCalcInfos = NULL;
  }
  taosArrayDestroy(pRuntime->pGroupCalcOrder);
  pRuntime->pGroupCalcOrder = NULL;
  pRuntime->isMultiGroupCalc = false;
}

static int32_t stRunnerCompareCanonicalGroupId(const void* lhs, const void* rhs) {
  const uint64_t left = *(const uint64_t*)lhs;
  const uint64_t right = *(const uint64_t*)rhs;
  return left < right ? -1 : left > right;
}

static int32_t stRunnerBuildCanonicalGroupOrder(SSHashObj* pGroups, SArray** ppOrder) {
  if (pGroups == NULL || ppOrder == NULL || tSimpleHashGetSize(pGroups) <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  SArray* pOrder = taosArrayInit(tSimpleHashGetSize(pGroups), sizeof(uint64_t));
  if (pOrder == NULL) return terrno;

  int32_t iter = 0;
  void*   pGroup = tSimpleHashIterate(pGroups, NULL, &iter);
  while (pGroup != NULL) {
    size_t          keyLen = 0;
    const uint64_t* pGid = tSimpleHashGetKey(pGroup, &keyLen);
    if (pGid == NULL || keyLen != sizeof(*pGid) || *pGid == 0 || taosArrayPush(pOrder, pGid) == NULL) {
      code = pGid == NULL || keyLen != sizeof(*pGid) || *pGid == 0 ? TSDB_CODE_INVALID_PARA : terrno;
      goto _exit;
    }
    pGroup = tSimpleHashIterate(pGroups, pGroup, &iter);
  }

  if (taosArrayGetSize(pOrder) != tSimpleHashGetSize(pGroups)) {
    code = TSDB_CODE_INVALID_PARA;
    goto _exit;
  }
  taosArraySort(pOrder, stRunnerCompareCanonicalGroupId);
  for (int32_t i = 1; i < taosArrayGetSize(pOrder); ++i) {
    const uint64_t* previous = taosArrayGet(pOrder, i - 1);
    const uint64_t* current = taosArrayGet(pOrder, i);
    if (previous == NULL || current == NULL || *previous == *current) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
  }

  *ppOrder = pOrder;
  pOrder = NULL;

_exit:
  taosArrayDestroy(pOrder);
  return code;
}

static int32_t stRunnerInstallCalcRequestRuntime(SStreamRunnerTask* pTask, SStreamRuntimeInfo* pRuntimeInfo,
                                                 SSTriggerCalcRequest* pReq, int32_t* pTotalParams) {
  if (pRuntimeInfo == NULL || pReq == NULL || pTotalParams == NULL || !pReq->brandNew || !pReq->isMultiGroupCalc) {
    return TSDB_CODE_INVALID_PARA;
  }

  SStreamRuntimeFuncInfo* pRuntime = &pRuntimeInfo->funcInfo;
  uint64_t total = stRunnerCountRequestWindows(pReq);
  if (total == 0 || total > STREAM_MULTI_GROUP_CALC_REQ_MAX_WIN_NUM) return TSDB_CODE_INVALID_PARA;
  int32_t code = TSDB_CODE_SUCCESS;
  if (pReq->pAncestorContext != NULL) {
    code = tPrepareStreamAncestorParamIndex(pReq->pAncestorContext);
    if (code != TSDB_CODE_SUCCESS) return code;
  }

  stRunnerCleanupCalcRequestRuntime(pRuntimeInfo);
  TSWAP(pRuntimeInfo->pContextFrames, pReq->pContextFrames);
  TSWAP(pRuntime->pGroupCalcInfos, pReq->pGroupCalcInfos);
  TSWAP(pRuntime->pGroupReadInfos, pReq->pGroupReadInfos);
  TSWAP(pRuntime->pContextPolicy, pReq->pContextPolicy);
  TSWAP(pRuntime->pAncestorContext, pReq->pAncestorContext);
  pRuntime->isMultiGroupCalc = true;
  pRuntime->stbPartByTbname = pReq->stbPartByTbname;
  pRuntime->addOptions = pTask->addOptions;
  code = stRunnerBuildCanonicalGroupOrder(pRuntime->pGroupCalcInfos, &pRuntime->pGroupCalcOrder);
  if (code != TSDB_CODE_SUCCESS) return code;
  stRunnerClearPublishedGroupAliases(pRuntime);
  *pTotalParams = (int32_t)total;
  if (BIT_FLAG_TEST_MASK(pTask->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN) && pRuntime->pGroupReadInfos != NULL &&
      pRuntime->pGroupCalcInfos != NULL && tSimpleHashGetSize(pRuntime->pGroupReadInfos) > 0 &&
      !stRunnerIsLegacyCreateOnlyRequest(pReq) && !stRunnerIsCanonicalCreateOnlyRequest(pReq)) {
    code = tPrepareStreamFetchContext(pRuntime, pRuntimeInfo->pContextFrames, &pRuntimeInfo->pPreparedFetchContext);
    if (code == TSDB_CODE_OUT_OF_MEMORY) {
      tDestroyStreamFetchContext(&pRuntimeInfo->pPreparedFetchContext);
      code = TSDB_CODE_SUCCESS;
    }
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t stRunnerValidatePublishedGroup(SStreamRunnerTaskExecution* pExec, SSTriggerGroupCalcInfo* pGroup,
                                              int64_t groupId) {
  if (pExec == NULL || pGroup == NULL || groupId == 0) return TSDB_CODE_INVALID_PARA;

  SStreamRuntimeFuncInfo* pRuntime = &pExec->runtimeInfo.funcInfo;
  if (!pRuntime->isMultiGroupCalc || pRuntime->pGroupCalcInfos == NULL || pGroup->pParams == NULL ||
      taosArrayGetSize(pGroup->pParams) <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  SSTriggerGroupCalcInfo* pExact = tSimpleHashGet(pRuntime->pGroupCalcInfos, &groupId, sizeof(groupId));
  if (pExact != pGroup) return TSDB_CODE_INVALID_PARA;

  return TSDB_CODE_SUCCESS;
}

static int32_t stRunnerBindPublishedGroup(SStreamRunnerTaskExecution* pExec, SSTriggerGroupCalcInfo* pGroup,
                                          int64_t groupId) {
  int32_t code = stRunnerValidatePublishedGroup(pExec, pGroup, groupId);
  if (code != TSDB_CODE_SUCCESS) return code;

  SStreamRuntimeFuncInfo* pRuntime = &pExec->runtimeInfo.funcInfo;
  pRuntime->groupId = groupId;
  pRuntime->curGrpCalc = pGroup;
  pRuntime->pStreamPesudoFuncVals = pGroup->pParams;
  pRuntime->pStreamPartColVals = pGroup->pGroupColVals;
  pRuntime->createTable = &pGroup->createTable;
  pRuntime->rollupTbCount = pGroup->rollupTbCount;
  return TSDB_CODE_SUCCESS;
}

static int32_t stRunnerBeginPublishedGroup(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec,
                                           SSTriggerGroupCalcInfo* pGroup, int64_t groupId, SArray* pPublishedWinIdx) {
  SStreamRuntimeFuncInfo* pRuntime = &pExec->runtimeInfo.funcInfo;
  if (pExec->pOutBlock != NULL) blockDataCleanup(pExec->pOutBlock);
  if (pRuntime->pStreamPesudoFuncVals != NULL) {
    clearNotifyContent(pExec, 0, taosArrayGetSize(pRuntime->pStreamPesudoFuncVals));
  }
  if (pTask->output.outTblType != TSDB_NORMAL_TABLE) pExec->tbname[0] = '\0';
  stRunnerClearSettlementAliases(pRuntime);

  int32_t code = stRunnerBindPublishedGroup(pExec, pGroup, groupId);
  if (code == TSDB_CODE_SUCCESS) pRuntime->pStreamBlkWinIdx = pPublishedWinIdx;
  return code;
}

static int32_t stRunnerSettleLegacyNonTopGroup(SStreamRunnerTaskExecution* pExec) {
  SStreamRunnerGroupedContinuation* pContinuation = pExec->pGroupedContinuation;
  if (pContinuation == NULL || pContinuation->pSettledGids == NULL) return TSDB_CODE_INVALID_PARA;
  if (pContinuation->pActiveGroup == NULL) return TSDB_CODE_SUCCESS;
  if (tSimpleHashGet(pContinuation->pSettledGids, &pContinuation->activeGid, sizeof(pContinuation->activeGid)) !=
      NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t code = stRunnerBindPublishedGroup(pExec, pContinuation->pActiveGroup, pContinuation->activeGid);
  if (code != TSDB_CODE_SUCCESS) return code;
  int8_t settled = 1;
  code = tSimpleHashPut(pContinuation->pSettledGids, &pContinuation->activeGid, sizeof(pContinuation->activeGid),
                        &settled, sizeof(settled));
  if (code != TSDB_CODE_SUCCESS) return code;
  pContinuation->pActiveGroup = NULL;
  pContinuation->activeGid = 0;
  return TSDB_CODE_SUCCESS;
}

static int32_t stRunnerObserveLegacyNonTopGroup(SStreamRunnerTaskExecution* pExec, SSTriggerGroupCalcInfo* pPublished,
                                                int64_t publishedGid) {
  SStreamRunnerGroupedContinuation* pContinuation = pExec->pGroupedContinuation;
  if (pContinuation == NULL || pContinuation->pSettledGids == NULL || pPublished == NULL || publishedGid == 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pContinuation->pActiveGroup == pPublished) {
    if (pContinuation->activeGid != publishedGid) return TSDB_CODE_INVALID_PARA;
    return stRunnerBindPublishedGroup(pExec, pPublished, publishedGid);
  }

  int32_t code = stRunnerSettleLegacyNonTopGroup(pExec);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (tSimpleHashGet(pContinuation->pSettledGids, &publishedGid, sizeof(publishedGid)) != NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  code = stRunnerBindPublishedGroup(pExec, pPublished, publishedGid);
  if (code != TSDB_CODE_SUCCESS) return code;
  pContinuation->pActiveGroup = pPublished;
  pContinuation->activeGid = publishedGid;
  return TSDB_CODE_SUCCESS;
}

static int32_t stRunnerResolveExpectedGroup(SStreamRunnerTaskExecution* pExec, int32_t nextGroupIdx,
                                            SSTriggerGroupCalcInfo** ppGroup, int64_t* pGroupId) {
  if (pExec == NULL || ppGroup == NULL || pGroupId == NULL || nextGroupIdx < 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  SStreamRuntimeFuncInfo* pRuntime = &pExec->runtimeInfo.funcInfo;
  if (!pRuntime->isMultiGroupCalc || pRuntime->pGroupCalcInfos == NULL || pRuntime->pGroupCalcOrder == NULL ||
      nextGroupIdx >= taosArrayGetSize(pRuntime->pGroupCalcOrder)) {
    return TSDB_CODE_INVALID_PARA;
  }

  const uint64_t* pOrderedGid = taosArrayGet(pRuntime->pGroupCalcOrder, nextGroupIdx);
  if (pOrderedGid == NULL || *pOrderedGid == 0) return TSDB_CODE_INVALID_PARA;

  int64_t                 groupId = (int64_t)*pOrderedGid;
  SSTriggerGroupCalcInfo* pGroup = tSimpleHashGet(pRuntime->pGroupCalcInfos, &groupId, sizeof(groupId));
  if (stRunnerValidatePublishedGroup(pExec, pGroup, groupId) != TSDB_CODE_SUCCESS) {
    return TSDB_CODE_INVALID_PARA;
  }

  *ppGroup = pGroup;
  *pGroupId = groupId;
  return TSDB_CODE_SUCCESS;
}

static int32_t stRunnerValidateMultiGroupBlock(SStreamRunnerTaskExecution* pExec, const SSDataBlock* pBlock,
                                               SSTriggerGroupCalcInfo* pExpectedGroup, int64_t expectedGid) {
  if (pExec == NULL || pBlock == NULL || pExpectedGroup == NULL || expectedGid == 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  const bool strictEog = qIsMultiGroupEogBlock(pBlock);
  // baseGId is the protocol identity. groupId may remain unpartitioned after projection.
  if ((!strictEog && pBlock->info.rows <= 0) || pBlock->info.id.baseGId != expectedGid) {
    return TSDB_CODE_INVALID_PARA;
  }

  const SStreamRuntimeFuncInfo* pRuntime = &pExec->runtimeInfo.funcInfo;
  if ((pRuntime->curGrpCalc != NULL && pRuntime->curGrpCalc != pExpectedGroup) ||
      (pRuntime->groupId != 0 && pRuntime->groupId != expectedGid) ||
      (pRuntime->curGrpCalc != NULL && pRuntime->groupId != expectedGid)) {
    return TSDB_CODE_INVALID_PARA;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t stRunnerFinalizePublishedGroup(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec,
                                              SSTriggerGroupCalcInfo* pGroup, int64_t groupId, int32_t* pNextOutIdx,
                                              SSDataBlock** ppForceOutBlock, bool* pCreateTable,
                                              int64_t requestStartMonoUs, SStreamRunnerResultState* frame) {
  bool*                     pFailureClassified = &frame->failureClassified;
  SStreamRunnerResultState* state = pExec->pResultState;
  int32_t                   code = 0;
  if (state && state->finalizeFlush) goto flush;
  code = stRunnerBindPublishedGroup(pExec, pGroup, groupId);
  if (code != TSDB_CODE_SUCCESS) return code;

  code = stRunnerTopTaskHandleExternalWinOutputBlock(pTask, pExec, NULL, ppForceOutBlock, pNextOutIdx, true,
                                                     pCreateTable, requestStartMonoUs, frame);
  if (state && code == TSDB_CODE_ACTION_IN_PROGRESS) return code;
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  if ((pExec->pOutBlock != NULL && pExec->pOutBlock->info.rows > 0) || *pCreateTable) {
    if (state) state->finalizeFlush = true;
  flush:
    code = stRunnerOutputBlock(pTask, pExec, pExec->pOutBlock, pCreateTable, pFailureClassified);
    if (state && code == TSDB_CODE_ACTION_IN_PROGRESS) return code;
    if (state) state->finalizeFlush = false;
    if (code != TSDB_CODE_SUCCESS) goto _exit;
  }
  code = streamDoNotificationCurrentWins(
      pTask, pExec, pExec->tbname,
      pExec->pOutBlock != NULL && pExec->pOutBlock->info.rows > 0 ? (uint64_t)pExec->pOutBlock->info.rows : 0,
      pFailureClassified);

_exit:
  if (pExec->pOutBlock != NULL) blockDataCleanup(pExec->pOutBlock);
  if (ppForceOutBlock != NULL && *ppForceOutBlock != NULL) blockDataCleanup(*ppForceOutBlock);
  if (pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals != NULL) {
    clearNotifyContent(pExec, 0, taosArrayGetSize(pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals));
  }
  pExec->runtimeInfo.funcInfo.pStreamBlkWinIdx = NULL;
  pGroup->createTable = *pCreateTable;
  return code;
}

static bool stRunnerVtableRetryRequest(const SStreamRunnerTask* pTask, const SSTriggerCalcRequest* pReq) {
  return pTask != NULL && pReq != NULL && pReq->brandNew && pTask->topTask &&
         pTask->notification.calcNotifyOnly && !pReq->isMultiGroupCalc;
}

static bool stRunnerVtableRetryActive(const SStreamRunnerTask* pTask, const SStreamRunnerTaskExecution* pExec,
                                      const SSTriggerCalcRequest* pReq, int32_t winNum) {
  return pExec != NULL && winNum > 1 && stRunnerVtableRetryRequest(pTask, pReq) &&
         !pExec->runtimeInfo.funcInfo.withExternalWindow && qTaskMayNeedVtableRedeploy(pExec->pExecutor);
}

static bool stRunnerTimeAlignBatchParamEligible(const SSTriggerCalcParam* pParam) {
  return pParam != NULL && pParam->wstart == pParam->wend && !pParam->hasPrevWindow &&
         pParam->pExternalWindowData == NULL && pParam->stateEndKey == NULL;
}

static int64_t stRunnerTimeAlignBatchMaxGapTicks(int8_t precision) {
  if (precision < TSDB_TIME_PRECISION_MILLI || precision > TSDB_TIME_PRECISION_NANO) return 1;
  int64_t gap = convertTimePrecision(STREAM_TIME_ALIGN_BATCH_MAX_GAP_MS, TSDB_TIME_PRECISION_MILLI, precision);
  return TMAX(1, gap);
}

enum { STREAM_TIME_ALIGN_BATCH_SPARSE_GAP_RATIO = 4 };

static int32_t stRunnerSelectTimeAlignBatchEnd(const SStreamRunnerTask* pTask, const SSTriggerCalcRequest* pReq,
                                               SStreamRunnerTaskExecution* pExec, int32_t startWinIdx,
                                               int32_t winNum, bool carryBlocked) {
  if (carryBlocked) return 0;
  if (pTask == NULL || !BIT_FLAG_TEST_MASK(pTask->addOptions, STREAM_OPTION_TIME_ALIGN)) return 0;
  if (pExec != NULL && atomic_load_8((int8_t volatile*)&tsStreamTimeAlignBatchExec) == 0) {
    stRunnerTimeAlignStatAdd(&pExec->runtimeInfo.timeAlignStats.batchFallbackDisabled, 1);
    return 0;
  }
  if (pTask == NULL || pReq == NULL || pExec == NULL ||
      !pTask->topTask || pTask->notification.calcNotifyOnly || pReq->isMultiGroupCalc ||
      BIT_FLAG_TEST_MASK(pTask->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN) ||
      pReq->triggerType != STREAM_TRIGGER_COUNT || pReq->countWindowSize != 1 || !pReq->stbPartByTbname ||
      pReq->manualAttempt.chainId != 0 ||
      pReq->pContextPolicy != NULL || pReq->pAncestorContext != NULL ||
      (pReq->sessionId != STREAM_TRIGGER_REALTIME_SESSIONID && pReq->sessionId != STREAM_TRIGGER_HISTORY_SESSIONID) ||
      pExec->pExecutor == NULL || pExec->runtimeInfo.funcInfo.withExternalWindow ||
      pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals == NULL || startWinIdx < 0 || startWinIdx >= winNum) {
    if (pExec != NULL) stRunnerTimeAlignStatAdd(&pExec->runtimeInfo.timeAlignStats.batchFallbackRequest, 1);
    return 0;
  }
  if (!qStreamTimeAlignBatchSupported(pExec->pExecutor)) {
    stRunnerTimeAlignStatAdd(&pExec->runtimeInfo.timeAlignStats.batchFallbackPlan, 1);
    return 0;
  }

  const SArray* pParams = pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals;
  const SSTriggerCalcParam* pFirst = taosArrayGet(pParams, startWinIdx);
  const SSTriggerCalcParam* pDensityFirst = taosArrayGet(pParams, 0);
  if (!stRunnerTimeAlignBatchParamEligible(pFirst)) {
    stRunnerTimeAlignStatAdd(&pExec->runtimeInfo.timeAlignStats.batchFallbackParam, 1);
    return 0;
  }

  // The Trigger already bounds this wire request. A second Runner-local limit
  // would split a monotonic sequence into fresh Reader/seed scans even though
  // input remains streamed and carry has its own memory budget.
  int32_t end = startWinIdx;
  int64_t maxGap = stRunnerTimeAlignBatchMaxGapTicks(pExec->runtimeInfo.funcInfo.precision);
  while (end < winNum) {
    const SSTriggerCalcParam* pParam = taosArrayGet(pParams, end);
    if (!stRunnerTimeAlignBatchParamEligible(pParam)) break;
    if (end > startWinIdx) {
      const SSTriggerCalcParam* pPrev = taosArrayGet(pParams, end - 1);
      if (pPrev == NULL || pParam->wstart <= pPrev->wstart) {
        if (end - startWinIdx >= 2) {
          stRunnerTimeAlignStatAdd(&pExec->runtimeInfo.timeAlignStats.batchFallbackParam, 1);
        }
        break;
      }
      uint64_t gap = (uint64_t)pParam->wstart - (uint64_t)pPrev->wstart;
      if (gap > (uint64_t)maxGap) {
        // Without source-density statistics, bound each sparse gap as a
        // conservative proxy for the cost of merging and aligning unused rows.
        stRunnerTimeAlignStatAdd(&pExec->runtimeInfo.timeAlignStats.batchFallbackSpan, 1);
        break;
      }
      uint64_t span = (uint64_t)pParam->wstart - (uint64_t)pFirst->wstart;
      if (span > INT64_MAX) {
        // The synthetic envelope stores this span in a signed wduration.
        stRunnerTimeAlignStatAdd(&pExec->runtimeInfo.timeAlignStats.batchFallbackSpan, 1);
        break;
      }
      bool densityActive = span > (uint64_t)maxGap;
      if (!densityActive && startWinIdx > 0 && stRunnerTimeAlignBatchParamEligible(pDensityFirst) &&
          pParam->wstart >= pDensityFirst->wstart) {
        uint64_t requestSpan = (uint64_t)pParam->wstart - (uint64_t)pDensityFirst->wstart;
        densityActive = requestSpan > (uint64_t)maxGap;
      }
      if (end > startWinIdx + 1 && densityActive) {
        const SSTriggerCalcParam* pPrevPrev = taosArrayGet(pParams, end - 2);
        uint64_t prevGap = (uint64_t)pPrev->wstart - (uint64_t)pPrevPrev->wstart;
        bool densityJump = prevGap > 0 && gap / prevGap >= STREAM_TIME_ALIGN_BATCH_SPARSE_GAP_RATIO;
        if (!densityJump && end + 1 < winNum) {
          const SSTriggerCalcParam* pNext = taosArrayGet(pParams, end + 1);
          if (stRunnerTimeAlignBatchParamEligible(pNext) && pNext->wstart > pParam->wstart) {
            uint64_t nextGap = (uint64_t)pNext->wstart - (uint64_t)pParam->wstart;
            densityJump = nextGap > 0 && gap / nextGap >= STREAM_TIME_ALIGN_BATCH_SPARSE_GAP_RATIO;
          }
        }
        if (densityJump) {
          // The request-level span keeps density checks active after an early
          // split; compare both neighbors to protect a following dense cluster.
          stRunnerTimeAlignStatAdd(&pExec->runtimeInfo.timeAlignStats.batchFallbackSpan, 1);
          break;
        }
      }
    }
    ++end;
  }
  if (end - startWinIdx < 2) {
    stRunnerTimeAlignStatAdd(&pExec->runtimeInfo.timeAlignStats.batchFallbackParam, 1);
    return 0;
  }
  return end;
}

static int32_t stRunnerExecuteRequest(SStreamRunnerTask* pTask, SSTriggerCalcRequest* pReq, int64_t requestStartMonoUs,
                                      SStreamRunnerResultState* frame) {
  int32_t                     code = 0;
  int32_t                     lino = 0;
  bool                        retainMultiGroupRuntime = false;
  bool                        multiGroupTreeReset = false;
  bool                        strictMultiGroupProtocol = false;
  int64_t                     statsNowMonoUs = 0;
  SStreamRunnerTaskExecution* pExec = NULL;
  EStreamRunnerAcquireMode    acquireMode = STREAM_RUNNER_ACQUIRE_BRAND_NEW;
  bool                        recoveredFetchAbort = false;
  if (pTask == NULL || pReq == NULL) return TSDB_CODE_INVALID_PARA;
  if (frame->step != RESULT_NEW) {
    pExec = frame->exec;
    switch (frame->step) {
      case RESULT_LEGACY_PREVIOUS_GROUP:
        goto legacyPreviousGroup;
      case RESULT_LEGACY_BLOCK:
        goto legacyBlock;
      case RESULT_LEGACY_LAST_GROUP:
        goto legacyLastGroup;
      case RESULT_GROUP_END:
        goto groupEnd;
      case RESULT_GROUP_BLOCK:
        goto groupBlock;
      case RESULT_CREATE_ONLY:
        goto createOnly;
      case RESULT_EXTERNAL_BLOCK:
        goto externalBlock;
      case RESULT_FORCE_BLOCK:
        goto forceBlock;
      case RESULT_SINGLE_BLOCK:
        goto singleBlock;
      case RESULT_FINAL_BLOCK:
        goto finalBlock;
      default:
        return TSDB_CODE_INTERNAL_ERROR;
    }
  }
  blockDataDestroy(pReq->pOutBlock);
  pReq->pOutBlock = NULL;
  tDestroySStreamRunnerFetchFrame(&pReq->outFrame);
  tDestroySStreamRunnerFetchBatch(&pReq->outBatch);
  pReq->outFinished = true;
  pReq->vtableRetryStartWins = pReq->vtableCompletedWins;
  if (pReq->createGroups && (!pTask->topTask || !pReq->brandNew)) return TSDB_CODE_INVALID_MSG;
  const bool legacyCreateOnly = stRunnerIsLegacyCreateOnlyRequest(pReq);
  const bool canonicalCreateOnly = stRunnerIsCanonicalCreateOnlyRequest(pReq);
  ST_TASK_DLOG("[runner calc]start, gid:%" PRId64 ", topTask: %d, brandNew:%d", pReq->gid, pTask->topTask, pReq->brandNew);

  if (pTask->topTask) {
    bool bounded = BIT_FLAG_TEST_MASK(pTask->addOptions, STREAM_OPTION_TIME_ALIGN);
    // Top tasks write results only on a Trigger dispatch. A fetch continuation has no such identity.
    if (bounded != (pReq->resultAdmission.roundId != 0) || (bounded && !pReq->brandNew)) return TSDB_CODE_INVALID_MSG;
  }
  if (pReq->brandNew) {
    code = stRunnerValidateBrandNewRequest(pTask, pReq, legacyCreateOnly, canonicalCreateOnly);
    if (code != TSDB_CODE_SUCCESS) return code;
    stTaskStatsRecordRunnerRequest(pTask->pStats, stRunnerCountRequestWindows(pReq), requestStartMonoUs,
                                   taosGetTimestampMs());
  }

  /* stateLock only covers the exec allocation window: it serializes access to the exec lists with
   * the heartbeat sampler, which reads the published memory snapshots of both lists, and with
   * undeploy, which frees those lists without taking execMgr.lock.  Reset, operator execution and
   * release are NOT covered by it; operator-owned state is never inspected off the execution
   * thread.  The lock only exists while the task is deployed, so a task without it has no undeploy
   * in flight and the request proceeds without locking. */
  bool    stateLockHeld = false;
  int32_t stateLockCode = TSDB_CODE_SUCCESS;
  if (pTask->execMgr.stateLockInited) {
    stateLockCode = taosThreadMutexLock(&pTask->execMgr.stateLock);
    if (stateLockCode != TSDB_CODE_SUCCESS) {
      ST_TASK_ELOG("failed to lock stream runner task state mutex, code:%s", tstrerror(stateLockCode));
      return stateLockCode;
    }
    stateLockHeld = true;
  }
  acquireMode = pReq->brandNew ? STREAM_RUNNER_ACQUIRE_BRAND_NEW : STREAM_RUNNER_ACQUIRE_RETAINED_CONTINUATION;
  if (pReq->createGroups && pReq->resultAdmission.roundId && pReq->execId == -1)
    acquireMode = STREAM_RUNNER_ACQUIRE_ALIGNED_PRECREATE;
  code = stRunnerTaskAcquireExec(pTask, pReq->execId, acquireMode, &pExec);
  if (code != TSDB_CODE_SUCCESS && !pReq->brandNew && !pReq->isMultiGroupCalc) {
    acquireMode = STREAM_RUNNER_ACQUIRE_LEGACY_FREE_REUSE;
    code = stRunnerTaskAcquireExec(pTask, pReq->execId, acquireMode, &pExec);
  }
  if (stateLockHeld) TAOS_UNUSED(taosThreadMutexUnlock(&pTask->execMgr.stateLock));
  if (code == TSDB_CODE_STREAM_INPUTQ_FULL) return code;
  if (code == TSDB_CODE_SUCCESS && pReq->brandNew && pExec->fetchAbortPending) {
    ST_TASK_DLOG("new runner calculation recovering pending fetch abort, execId:%d", pReq->execId);
    code = stRunnerResetTaskExec(pTask, pExec, true);
    code = stRunnerFinishFetchAbort(pTask, pExec, code, true);
    if (code == TSDB_CODE_SUCCESS) {
      recoveredFetchAbort = true;
      if (pTask->output.outTblType != TSDB_NORMAL_TABLE) pExec->tbname[0] = '\0';
    }
  }
  if (code != 0) {
    ST_TASK_ELOG("failed to get task exec for stream code:%s", tstrerror(code));
    stRunnerRecordFailure(pTask, STREAM_RUNNER_FAILURE_CALC, NULL);
    stTaskStatsRecordRunnerCalcDuration(pTask->pStats, 0, streamTaskGetMonotonicUs(), taosGetTimestampMs());
    return code;
  }
  if (pReq->brandNew) memset(&pExec->runtimeInfo.timeAlignStats, 0, sizeof(pExec->runtimeInfo.timeAlignStats));
  frame->exec = pExec;
  pExec->pResultState = frame->wait ? frame : NULL;
  if (pReq->brandNew) pExec->resultAdmission = pReq->resultAdmission;
  pExec->runtimeInfo.pInputStatsParam = pTask->pStats;
  pExec->runtimeInfo.inputStatsFp = stRunnerRecordInput;
  pTask->task.status = STREAM_STATUS_RUNNING;
  pTask->task.sessionId = pReq->sessionId;
  if (pReq->brandNew && pExec->pExecutor != NULL && !recoveredFetchAbort) {
    STREAM_CHECK_RET_GOTO(stRunnerResetTaskExec(pTask, pExec, pTask->output.outTblType == TSDB_NORMAL_TABLE));
  }
  if (pReq->brandNew && pReq->isMultiGroupCalc && !pTask->topTask) {
    STREAM_CHECK_RET_GOTO(stRunnerCreateGroupedContinuation(pExec));
    pExec->pGroupedContinuation->runnerEogBatch = pReq->runnerEogBatch;
  }
  STREAM_CHECK_CONDITION_GOTO(
      pExec->pGroupedContinuation != NULL && pExec->pGroupedContinuation->runnerEogBatch != pReq->runnerEogBatch,
      TSDB_CODE_INVALID_PARA);
  STREAM_CHECK_CONDITION_GOTO(!pReq->brandNew && pExec->pGroupedContinuation != NULL && !pReq->isMultiGroupCalc,
                              TSDB_CODE_INVALID_PARA);
  if (pReq->isMultiGroupCalc) {
    if (pReq->brandNew) {
      STREAM_CHECK_RET_GOTO(stRunnerInstallCalcRequestRuntime(pTask, &pExec->runtimeInfo, pReq, &frame->winNum));
    } else {
      STREAM_CHECK_CONDITION_GOTO(
          !pExec->runtimeInfo.funcInfo.isMultiGroupCalc || pExec->runtimeInfo.funcInfo.pGroupCalcInfos == NULL,
          TSDB_CODE_INVALID_PARA);
    }
  } else {
    if (pReq->pAncestorContext != NULL) {
      STREAM_CHECK_RET_GOTO(tPrepareStreamAncestorParamIndex(pReq->pAncestorContext));
    }
    if (pReq->brandNew && pExec->runtimeInfo.funcInfo.isMultiGroupCalc) {
      stRunnerCleanupCalcRequestRuntime(&pExec->runtimeInfo);
    }
    tDestroyStreamContextPolicy(&pExec->runtimeInfo.funcInfo.pContextPolicy);
    tDestroyStreamAncestorContext(&pExec->runtimeInfo.funcInfo.pAncestorContext);
    TSWAP(pExec->runtimeInfo.funcInfo.pContextPolicy, pReq->pContextPolicy);
    TSWAP(pExec->runtimeInfo.funcInfo.pAncestorContext, pReq->pAncestorContext);
    // Empty arrays decode as NULL. A new request must still replace state left by a reused exec.
    if (pReq->groupColVals || pReq->brandNew) {
      TSWAP(pExec->runtimeInfo.funcInfo.pStreamPartColVals, pReq->groupColVals);
    }
    if (pReq->params || pReq->brandNew) {
      TSWAP(pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals, pReq->params);
    }
    pExec->runtimeInfo.funcInfo.stbPartByTbname = pReq->stbPartByTbname;
    pExec->runtimeInfo.funcInfo.groupId = pReq->gid;
    frame->winNum = legacyCreateOnly || canonicalCreateOnly
                        ? 0
                        : taosArrayGetSize(pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals);
  }
  pExec->runtimeInfo.pForceOutputCols = pTask->forceOutCols;
  if (pReq->brandNew || !pReq->isMultiGroupCalc) {
    pExec->runtimeInfo.funcInfo.sessionId = pReq->sessionId;
    pExec->runtimeInfo.funcInfo.derivativeLogEpoch = pReq->derivativeLogEpoch;
    pExec->runtimeInfo.funcInfo.triggerType = pReq->triggerType;
    pExec->runtimeInfo.funcInfo.isWindowTrigger = pReq->isWindowTrigger;
    pExec->runtimeInfo.funcInfo.precision = pReq->precision;
  }
  if (!pReq->isMultiGroupCalc) pExec->runtimeInfo.funcInfo.rollupTbCount = pReq->rollupTbCount;
  pExec->runtimeInfo.funcInfo.addOptions = pTask->addOptions;
  pExec->runtimeInfo.funcInfo.pDerivativeLogState = pTask->pDerivativeLogState;

  STREAM_CHECK_CONDITION_GOTO(frame->winNum > (pReq->isMultiGroupCalc ? STREAM_MULTI_GROUP_CALC_REQ_MAX_WIN_NUM
                                                                   : STREAM_CALC_REQ_MAX_WIN_NUM),
                              TSDB_CODE_STREAM_TASK_IVLD_STATUS);

  if (!pExec->pExecutor) {
    STREAM_CHECK_RET_GOTO(stRunnerBuildTask(pTask, pExec));
  }
  strictMultiGroupProtocol = pReq->isMultiGroupCalc && qTaskUsesMultiGroupJoinProtocol(pExec->pExecutor);

  if (pReq->brandNew || !pReq->isMultiGroupCalc) {
    const bool vtableRetryActive = stRunnerVtableRetryActive(pTask, pExec, pReq, frame->winNum);
    if (vtableRetryActive && pReq->vtableRetryRspRetain && pReq->pVtableRetryRsp == NULL) {
      SSTriggerCalcResponse probe = {};
      probe.vtableCompletedWins = 1;
      int32_t rspLen = tSerializeSTriggerCalcResponse(NULL, 0, &probe);
      if (rspLen <= 0) {
        code = rspLen < 0 ? rspLen : TSDB_CODE_INTERNAL_ERROR;
        lino = __LINE__;
        goto _cleanup;
      }
      pReq->pVtableRetryRsp = rpcMallocCont(rspLen);
      if (pReq->pVtableRetryRsp == NULL) {
        code = terrno != TSDB_CODE_SUCCESS ? terrno : TSDB_CODE_OUT_OF_MEMORY;
        lino = __LINE__;
        goto _cleanup;
      }
      pReq->vtableRetryRspLen = rspLen;
    }
    int32_t startWinIdx = pReq->curWinIdx;
    if (vtableRetryActive && pReq->vtableCompletedWins > startWinIdx) {
      startWinIdx = TMIN(pReq->vtableCompletedWins, frame->winNum);
    }
    pExec->runtimeInfo.funcInfo.curIdx = startWinIdx;
    pExec->runtimeInfo.funcInfo.curOutIdx = startWinIdx;
  }
  frame->createTable = !pReq->isMultiGroupCalc && (pReq->createTable != 0);
  frame->nextOutIdx = pExec->runtimeInfo.funcInfo.curOutIdx;
  frame->timeAlignBatchChecked = -1;
  frame->calcWindowIdx = -1;
  frame->firstWinIdx = pExec->runtimeInfo.funcInfo.curOutIdx;

  ST_TASK_DLOG("[runner calc]start to loop, winNum:%d, extWindow:%d, nextOutIdx:%d, gid:%" PRId64, frame->winNum,
               pExec->runtimeInfo.funcInfo.withExternalWindow, frame->nextOutIdx, pReq->gid);

  if (pReq->isMultiGroupCalc && !strictMultiGroupProtocol && pTask->topTask) {
    STREAM_CHECK_CONDITION_GOTO(!pExec->runtimeInfo.funcInfo.withExternalWindow, TSDB_CODE_INVALID_PARA);
    frame->settledGids = tSimpleHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
    STREAM_CHECK_NULL_GOTO(frame->settledGids, terrno);

    frame->activeGroup = NULL;
    frame->activeGid = 0;
    frame->groupNextOutIdx = 0;
    frame->activeCreateTable = false;
    frame->finished = false;
    while (!frame->finished && code == TSDB_CODE_SUCCESS) {
      if (stRunnerTaskWaitQuit(pTask)) {
        ST_TASK_ILOG("[runner calc]quit, skip legacy grouped calc. status:%d", pTask->task.status);
        goto end;
      }

      frame->block = NULL;
      SRunnerBlockingStats blockingStats = {0};
      pExec->runtimeInfo.pBlockingStatsParam = &blockingStats;
      pExec->runtimeInfo.blockingStatsFp = stRunnerRecordBlocking;
      int64_t calcStartMonoUs = streamTaskGetMonotonicUs();
      code = streamExecuteTask(pExec->pExecutor, &frame->block, &frame->finished);
      pExec->runtimeInfo.pBlockingStatsParam = NULL;
      pExec->runtimeInfo.blockingStatsFp = NULL;
      int64_t calcEndMonoUs = streamTaskGetMonotonicUs();
      if (calcEndMonoUs >= calcStartMonoUs) {
        uint64_t durationUs = (uint64_t)(calcEndMonoUs - calcStartMonoUs);
        durationUs -= TMIN(durationUs, blockingStats.durationUs);
        frame->calcDurationUs =
            UINT64_MAX - frame->calcDurationUs < durationUs ? UINT64_MAX : frame->calcDurationUs + durationUs;
      }
      if (code != TSDB_CODE_SUCCESS) {
        lino = __LINE__;
        goto end;
      }
      printDataBlock(frame->block, __func__, "streamExecuteTask block", pTask->task.streamId, pTask->task.charsetCxt);

      frame->publishedGroup = pExec->runtimeInfo.funcInfo.curGrpCalc;
      frame->publishedGid = pExec->runtimeInfo.funcInfo.groupId;
      frame->publishedWinIdx = pExec->runtimeInfo.funcInfo.pStreamBlkWinIdx;
      STREAM_CHECK_CONDITION_GOTO(frame->block == NULL && !frame->finished, TSDB_CODE_INVALID_PARA);
      STREAM_CHECK_CONDITION_GOTO(
          frame->block == NULL && frame->publishedGroup != NULL && frame->publishedGroup != frame->activeGroup,
          TSDB_CODE_INVALID_PARA);
      if (frame->block != NULL) {
        STREAM_CHECK_RET_GOTO(stRunnerValidatePublishedGroup(pExec, frame->publishedGroup, frame->publishedGid));
        STREAM_CHECK_CONDITION_GOTO(
            frame->block->info.id.baseGId != 0 && frame->block->info.id.baseGId != frame->publishedGid,
            TSDB_CODE_INVALID_PARA);
      }

      if (frame->publishedGroup != NULL && frame->publishedGroup != frame->activeGroup) {
        if (frame->activeGroup != NULL) {
          pExec->runtimeInfo.funcInfo.pStreamBlkWinIdx = NULL;
          frame->step = RESULT_LEGACY_PREVIOUS_GROUP;
        legacyPreviousGroup:
          STREAM_CHECK_RET_GOTO(stRunnerFinalizePublishedGroup(pTask, pExec, frame->activeGroup, frame->activeGid,
                                                               &frame->groupNextOutIdx, &frame->forceBlock,
                                                               &frame->activeCreateTable, requestStartMonoUs, frame));
          int8_t settled = 1;
          STREAM_CHECK_RET_GOTO(tSimpleHashPut(frame->settledGids, &frame->activeGid, sizeof(frame->activeGid),
                                               &settled, sizeof(settled)));
        }
        STREAM_CHECK_CONDITION_GOTO(
            tSimpleHashGet(frame->settledGids, &frame->publishedGid, sizeof(frame->publishedGid)) != NULL,
            TSDB_CODE_INVALID_PARA);
        STREAM_CHECK_RET_GOTO(stRunnerBeginPublishedGroup(pTask, pExec, frame->publishedGroup, frame->publishedGid,
                                                          frame->publishedWinIdx));
        frame->activeGroup = frame->publishedGroup;
        frame->activeGid = frame->publishedGid;
        frame->groupNextOutIdx = 0;
        frame->activeCreateTable = frame->publishedGroup->createTable != 0;
      } else if (frame->publishedGroup != NULL) {
        STREAM_CHECK_CONDITION_GOTO(frame->publishedGid != frame->activeGid, TSDB_CODE_INVALID_PARA);
        STREAM_CHECK_RET_GOTO(stRunnerBindPublishedGroup(pExec, frame->publishedGroup, frame->publishedGid));
      }

      if (frame->block != NULL) {
        STREAM_CHECK_CONDITION_GOTO(frame->activeGroup == NULL, TSDB_CODE_INVALID_PARA);
        frame->step = RESULT_LEGACY_BLOCK;
      legacyBlock:
        STREAM_CHECK_RET_GOTO(stRunnerTopTaskHandleExternalWinOutputBlock(
            pTask, pExec, frame->block, &frame->forceBlock, &frame->groupNextOutIdx, frame->finished,
            &frame->activeCreateTable, requestStartMonoUs, frame));
        frame->activeGroup->createTable = frame->activeCreateTable;
      }
    }

    if (frame->activeGroup != NULL) {
      frame->step = RESULT_LEGACY_LAST_GROUP;
    legacyLastGroup:
      STREAM_CHECK_RET_GOTO(stRunnerFinalizePublishedGroup(pTask, pExec, frame->activeGroup, frame->activeGid,
                                                           &frame->groupNextOutIdx, &frame->forceBlock,
                                                           &frame->activeCreateTable, requestStartMonoUs, frame));
      int8_t settled = 1;
      STREAM_CHECK_RET_GOTO(
          tSimpleHashPut(frame->settledGids, &frame->activeGid, sizeof(frame->activeGid), &settled, sizeof(settled)));
    }
    STREAM_CHECK_CONDITION_GOTO(
        tSimpleHashGetSize(frame->settledGids) != tSimpleHashGetSize(pExec->runtimeInfo.funcInfo.pGroupCalcInfos),
        TSDB_CODE_INVALID_PARA);
    multiGroupTreeReset = true;
    STREAM_CHECK_RET_GOTO(stRunnerResetTaskExec(pTask, pExec, true));
    goto end;
  }

  if (pReq->isMultiGroupCalc && !strictMultiGroupProtocol && !pTask->topTask) {
    SStreamRunnerGroupedContinuation* pContinuation = pExec->pGroupedContinuation;
    STREAM_CHECK_CONDITION_GOTO(pContinuation == NULL || pContinuation->pSettledGids == NULL || !pContinuation->inUse,
                                TSDB_CODE_INVALID_PARA);
    bool finished = false;
    while (!finished) {
      if (stRunnerTaskWaitQuit(pTask)) {
        ST_TASK_ILOG("[runner calc]quit, skip legacy grouped continuation. status:%d", pTask->task.status);
        goto end;
      }

      SSDataBlock*         pBlock = NULL;
      SRunnerBlockingStats blockingStats = {0};
      pExec->runtimeInfo.pBlockingStatsParam = &blockingStats;
      pExec->runtimeInfo.blockingStatsFp = stRunnerRecordBlocking;
      int64_t calcStartMonoUs = streamTaskGetMonotonicUs();
      code = streamExecuteTask(pExec->pExecutor, &pBlock, &finished);
      pExec->runtimeInfo.pBlockingStatsParam = NULL;
      pExec->runtimeInfo.blockingStatsFp = NULL;
      int64_t calcEndMonoUs = streamTaskGetMonotonicUs();
      if (calcEndMonoUs >= calcStartMonoUs) {
        uint64_t durationUs = (uint64_t)(calcEndMonoUs - calcStartMonoUs);
        durationUs -= TMIN(durationUs, blockingStats.durationUs);
        frame->calcDurationUs =
            UINT64_MAX - frame->calcDurationUs < durationUs ? UINT64_MAX : frame->calcDurationUs + durationUs;
      }
      if (code != TSDB_CODE_SUCCESS) {
        lino = __LINE__;
        goto end;
      }

      STREAM_CHECK_CONDITION_GOTO(pBlock == NULL && !finished, TSDB_CODE_INVALID_PARA);
      if (pBlock == NULL) break;

      SSTriggerGroupCalcInfo* pPublished = pExec->runtimeInfo.funcInfo.curGrpCalc;
      int64_t                 publishedGid = pExec->runtimeInfo.funcInfo.groupId;
      STREAM_CHECK_RET_GOTO(stRunnerObserveLegacyNonTopGroup(pExec, pPublished, publishedGid));
      STREAM_CHECK_CONDITION_GOTO(pBlock->info.id.baseGId != 0 && pBlock->info.id.baseGId != publishedGid,
                                  TSDB_CODE_INVALID_PARA);
      if (pBlock->info.rows == 0) {
        STREAM_CHECK_CONDITION_GOTO(finished, TSDB_CODE_INVALID_PARA);
        stRunnerRecordReadyWindow(pTask, requestStartMonoUs, false);
        STREAM_CHECK_RET_GOTO(stRunnerSettleLegacyNonTopGroup(pExec));
        continue;
      }

      STREAM_CHECK_RET_GOTO(createOneDataBlock(pBlock, true, (SSDataBlock**)&pReq->pOutBlock));
      pReq->outFinished = finished;
      stRunnerRecordReadyWindow(pTask, requestStartMonoUs, true);
      stRunnerRecordOutput(pTask, pBlock->info.rows, 1);
      pReq->execId = pExec->runtimeInfo.execId;
      if (!finished) {
        STREAM_CHECK_RET_GOTO(stRunnerTaskRetainExec(pTask, pExec));
        retainMultiGroupRuntime = true;
        goto end;
      }
    }

    STREAM_CHECK_RET_GOTO(stRunnerSettleLegacyNonTopGroup(pExec));
    STREAM_CHECK_CONDITION_GOTO(tSimpleHashGetSize(pContinuation->pSettledGids) !=
                                    tSimpleHashGetSize(pExec->runtimeInfo.funcInfo.pGroupCalcInfos),
                                TSDB_CODE_INVALID_PARA);
    pReq->execId = pExec->runtimeInfo.execId;
    multiGroupTreeReset = true;
    STREAM_CHECK_RET_GOTO(stRunnerResetTaskExec(pTask, pExec, true));
    goto end;
  }

  if (pReq->isMultiGroupCalc && !pTask->topTask) {
    SStreamRunnerGroupedContinuation* pContinuation = pExec->pGroupedContinuation;
    STREAM_CHECK_CONDITION_GOTO(pContinuation == NULL || pContinuation->pSettledGids == NULL || !pContinuation->inUse,
                                TSDB_CODE_INVALID_PARA);
    const bool    batchMode = pContinuation->runnerEogBatch;
    const int64_t collectStartUs = streamTaskGetMonotonicUs();
    if (batchMode && pContinuation->pending.pBlock != NULL) {
      pReq->outBatch = pContinuation->pending;
      memset(&pContinuation->pending, 0, sizeof(pContinuation->pending));
    }
    bool finished = pContinuation->eofPending;
    while (!finished) {
      if (stRunnerTaskWaitQuit(pTask)) {
        ST_TASK_ILOG("[runner calc]quit, skip grouped continuation. status:%d", pTask->task.status);
        tDestroySStreamRunnerFetchBatch(&pReq->outBatch);
        goto end;
      }
      if (batchMode && (pReq->outBatch.pBlock != NULL || taosArrayGetSize(pReq->outBatch.pEogGids) > 0) &&
          (taosArrayGetSize(pReq->outBatch.pEogGids) >= STREAM_RUNNER_EOG_BATCH_MAX ||
           streamTaskGetMonotonicUs() - collectStartUs >= STREAM_RUNNER_EOG_BATCH_WORK_US)) {
        break;
      }

      SSDataBlock*         pBlock = NULL;
      SRunnerBlockingStats blockingStats = {0};
      pExec->runtimeInfo.pBlockingStatsParam = &blockingStats;
      pExec->runtimeInfo.blockingStatsFp = stRunnerRecordBlocking;
      int64_t calcStartMonoUs = streamTaskGetMonotonicUs();
      code = streamExecuteTask(pExec->pExecutor, &pBlock, &finished);
      pExec->runtimeInfo.pBlockingStatsParam = NULL;
      pExec->runtimeInfo.blockingStatsFp = NULL;
      int64_t calcEndMonoUs = streamTaskGetMonotonicUs();
      if (calcEndMonoUs >= calcStartMonoUs) {
        uint64_t durationUs = (uint64_t)(calcEndMonoUs - calcStartMonoUs);
        durationUs -= TMIN(durationUs, blockingStats.durationUs);
        frame->calcDurationUs =
            UINT64_MAX - frame->calcDurationUs < durationUs ? UINT64_MAX : frame->calcDurationUs + durationUs;
      }
      if (code != TSDB_CODE_SUCCESS) {
        lino = __LINE__;
        goto end;
      }

      STREAM_CHECK_CONDITION_GOTO(pBlock == NULL && !finished, TSDB_CODE_INVALID_PARA);
      if (pBlock == NULL) {
        STREAM_CHECK_CONDITION_GOTO(
            pContinuation->pActiveGroup != NULL ||
                pContinuation->nextGroupIdx != taosArrayGetSize(pExec->runtimeInfo.funcInfo.pGroupCalcOrder) ||
                tSimpleHashGetSize(pContinuation->pSettledGids) !=
                    taosArrayGetSize(pExec->runtimeInfo.funcInfo.pGroupCalcOrder),
            TSDB_CODE_INVALID_PARA);
        if (batchMode) pContinuation->eofPending = true;
        break;
      }
      STREAM_CHECK_CONDITION_GOTO(finished, TSDB_CODE_INVALID_PARA);

      SSTriggerGroupCalcInfo* pExpectedGroup = NULL;
      int64_t                 expectedGid = 0;
      STREAM_CHECK_RET_GOTO(
          stRunnerResolveExpectedGroup(pExec, pContinuation->nextGroupIdx, &pExpectedGroup, &expectedGid));
      STREAM_CHECK_RET_GOTO(stRunnerValidateMultiGroupBlock(pExec, pBlock, pExpectedGroup, expectedGid));

      if (qIsMultiGroupEogBlock(pBlock)) {
        STREAM_CHECK_CONDITION_GOTO(
            (pContinuation->pActiveGroup != NULL && pContinuation->pActiveGroup != pExpectedGroup) ||
                (pContinuation->activeGid != 0 && pContinuation->activeGid != expectedGid) ||
                tSimpleHashGet(pContinuation->pSettledGids, &expectedGid, sizeof(expectedGid)) != NULL,
            TSDB_CODE_INVALID_PARA);
        STREAM_CHECK_RET_GOTO(stRunnerBindPublishedGroup(pExec, pExpectedGroup, expectedGid));
        if (pContinuation->pActiveGroup == NULL) {
          stRunnerRecordReadyWindow(pTask, requestStartMonoUs, false);
        }
        int8_t settled = 1;
        STREAM_CHECK_RET_GOTO(
            tSimpleHashPut(pContinuation->pSettledGids, &expectedGid, sizeof(expectedGid), &settled, sizeof(settled)));
        ++pContinuation->nextGroupIdx;
        pContinuation->pActiveGroup = NULL;
        pContinuation->activeGid = 0;
        stRunnerClearSettlementAliases(&pExec->runtimeInfo.funcInfo);
        if (batchMode) {
          if (pReq->outBatch.pEogGids == NULL) {
            pReq->outBatch.pEogGids = taosArrayInit(STREAM_RUNNER_EOG_BATCH_MAX, sizeof(uint64_t));
            STREAM_CHECK_NULL_GOTO(pReq->outBatch.pEogGids, terrno);
          }
          uint64_t gid = (uint64_t)expectedGid;
          STREAM_CHECK_NULL_GOTO(taosArrayPush(pReq->outBatch.pEogGids, &gid), terrno);
          continue;
        }
        pReq->outFrame.type = STREAM_RUNNER_FETCH_EOG;
        pReq->outFrame.baseGId = (uint64_t)expectedGid;
        pReq->outFinished = false;
        pReq->execId = pExec->runtimeInfo.execId;
        STREAM_CHECK_RET_GOTO(stRunnerTaskRetainExec(pTask, pExec));
        retainMultiGroupRuntime = true;
        goto end;
      }

      STREAM_CHECK_CONDITION_GOTO(
          (pContinuation->pActiveGroup != NULL && pContinuation->pActiveGroup != pExpectedGroup) ||
              (pContinuation->activeGid != 0 && pContinuation->activeGid != expectedGid),
          TSDB_CODE_INVALID_PARA);
      STREAM_CHECK_RET_GOTO(stRunnerBindPublishedGroup(pExec, pExpectedGroup, expectedGid));
      pContinuation->pActiveGroup = pExpectedGroup;
      pContinuation->activeGid = expectedGid;
      SStreamRunnerFetchFrame frame = {
          .type = STREAM_RUNNER_FETCH_DATA,
          .baseGId = (uint64_t)expectedGid,
          .pLineage = pExec->runtimeInfo.funcInfo.pStreamBlkWinIdx,
      };
      STREAM_CHECK_RET_GOTO(tValidateSStreamRunnerFetchFrame(&frame, pBlock->info.rows));
      if (batchMode) {
        bool deferData = pReq->outBatch.pBlock != NULL || taosArrayGetSize(pReq->outBatch.pEogGids) > 0;
        SStreamRunnerFetchBatch* pOutput = deferData ? &pContinuation->pending : &pReq->outBatch;
        // Executor blocks and lineage may be overwritten by the next call or EOG settlement.
        pOutput->dataFrame.pLineage = taosArrayDup(frame.pLineage, NULL);
        STREAM_CHECK_NULL_GOTO(pOutput->dataFrame.pLineage, terrno);
        STREAM_CHECK_RET_GOTO(createOneDataBlock(pBlock, true, &pOutput->pBlock));
        pOutput->dataFrame.type = STREAM_RUNNER_FETCH_DATA;
        pOutput->dataFrame.baseGId = (uint64_t)expectedGid;
        stRunnerRecordReadyWindow(pTask, requestStartMonoUs, true);
        if (deferData) break;
        continue;
      }
      pReq->outFrame.pLineage = taosArrayDup(frame.pLineage, NULL);
      STREAM_CHECK_NULL_GOTO(pReq->outFrame.pLineage, terrno);
      STREAM_CHECK_RET_GOTO(createOneDataBlock(pBlock, true, (SSDataBlock**)&pReq->pOutBlock));
      pReq->outFrame.type = STREAM_RUNNER_FETCH_DATA;
      pReq->outFrame.baseGId = (uint64_t)expectedGid;
      pReq->outFinished = false;
      stRunnerRecordReadyWindow(pTask, requestStartMonoUs, true);
      stRunnerRecordOutput(pTask, pBlock->info.rows, 1);
      pReq->execId = pExec->runtimeInfo.execId;
      STREAM_CHECK_RET_GOTO(stRunnerTaskRetainExec(pTask, pExec));
      retainMultiGroupRuntime = true;
      goto end;
    }

    if (batchMode && (pReq->outBatch.pBlock != NULL || taosArrayGetSize(pReq->outBatch.pEogGids) > 0)) {
      pReq->outFinished = false;
      pReq->execId = pExec->runtimeInfo.execId;
      STREAM_CHECK_RET_GOTO(stRunnerTaskRetainExec(pTask, pExec));
      retainMultiGroupRuntime = true;
      if (pReq->outBatch.pBlock != NULL) stRunnerRecordOutput(pTask, pReq->outBatch.pBlock->info.rows, 1);
      goto end;
    }
    pReq->execId = pExec->runtimeInfo.execId;
    multiGroupTreeReset = true;
    STREAM_CHECK_RET_GOTO(stRunnerResetTaskExec(pTask, pExec, true));
    goto end;
  }

  if (pReq->isMultiGroupCalc) {
    STREAM_CHECK_CONDITION_GOTO(!pExec->runtimeInfo.funcInfo.withExternalWindow, TSDB_CODE_INVALID_PARA);
    frame->settledGids = tSimpleHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
    STREAM_CHECK_NULL_GOTO(frame->settledGids, terrno);

    frame->activeGroup = NULL;
    frame->activeGid = 0;
    frame->groupNextOutIdx = 0;
    frame->nextGroupIdx = 0;
    frame->activeCreateTable = false;
    frame->finished = false;
    while (!frame->finished && code == TSDB_CODE_SUCCESS) {
      if (stRunnerTaskWaitQuit(pTask)) {
        ST_TASK_ILOG("[runner calc]quit, skip grouped calc. status:%d", pTask->task.status);
        goto end;
      }

      frame->block = NULL;
      SRunnerBlockingStats blockingStats = {0};
      pExec->runtimeInfo.pBlockingStatsParam = &blockingStats;
      pExec->runtimeInfo.blockingStatsFp = stRunnerRecordBlocking;
      int64_t calcStartMonoUs = streamTaskGetMonotonicUs();
      code = streamExecuteTask(pExec->pExecutor, &frame->block, &frame->finished);
      pExec->runtimeInfo.pBlockingStatsParam = NULL;
      pExec->runtimeInfo.blockingStatsFp = NULL;
      int64_t calcEndMonoUs = streamTaskGetMonotonicUs();
      if (calcEndMonoUs >= calcStartMonoUs) {
        uint64_t durationUs = (uint64_t)(calcEndMonoUs - calcStartMonoUs);
        durationUs -= TMIN(durationUs, blockingStats.durationUs);
        frame->calcDurationUs =
            UINT64_MAX - frame->calcDurationUs < durationUs ? UINT64_MAX : frame->calcDurationUs + durationUs;
      }
      if (code != TSDB_CODE_SUCCESS) {
        lino = __LINE__;
        goto end;
      }
      printDataBlock(frame->block, __func__, "streamExecuteTask block", pTask->task.streamId, pTask->task.charsetCxt);

      STREAM_CHECK_CONDITION_GOTO(frame->block == NULL && !frame->finished, TSDB_CODE_INVALID_PARA);
      if (frame->block == NULL) {
        STREAM_CHECK_CONDITION_GOTO(
            frame->activeGroup != NULL ||
                frame->nextGroupIdx != taosArrayGetSize(pExec->runtimeInfo.funcInfo.pGroupCalcOrder) ||
                tSimpleHashGetSize(frame->settledGids) != taosArrayGetSize(pExec->runtimeInfo.funcInfo.pGroupCalcOrder),
            TSDB_CODE_INVALID_PARA);
        break;
      }
      STREAM_CHECK_CONDITION_GOTO(frame->finished, TSDB_CODE_INVALID_PARA);

      frame->publishedGroup = NULL;
      frame->publishedGid = 0;
      frame->publishedWinIdx = pExec->runtimeInfo.funcInfo.pStreamBlkWinIdx;
      STREAM_CHECK_RET_GOTO(
          stRunnerResolveExpectedGroup(pExec, frame->nextGroupIdx, &frame->publishedGroup, &frame->publishedGid));
      STREAM_CHECK_RET_GOTO(
          stRunnerValidateMultiGroupBlock(pExec, frame->block, frame->publishedGroup, frame->publishedGid));

      if (qIsMultiGroupEogBlock(frame->block)) {
        STREAM_CHECK_CONDITION_GOTO(
            (frame->activeGroup != NULL && frame->activeGroup != frame->publishedGroup) ||
                (frame->activeGid != 0 && frame->activeGid != frame->publishedGid) ||
                tSimpleHashGet(frame->settledGids, &frame->publishedGid, sizeof(frame->publishedGid)) != NULL,
            TSDB_CODE_INVALID_PARA);
        if (frame->activeGroup == NULL) {
          STREAM_CHECK_RET_GOTO(stRunnerBeginPublishedGroup(pTask, pExec, frame->publishedGroup, frame->publishedGid,
                                                            frame->publishedWinIdx));
          frame->activeGroup = frame->publishedGroup;
          frame->activeGid = frame->publishedGid;
          frame->groupNextOutIdx = 0;
          frame->activeCreateTable = frame->publishedGroup->createTable != 0;
        } else {
          STREAM_CHECK_RET_GOTO(stRunnerBindPublishedGroup(pExec, frame->publishedGroup, frame->publishedGid));
        }
        pExec->runtimeInfo.funcInfo.pStreamBlkWinIdx = NULL;
        frame->step = RESULT_GROUP_END;
      groupEnd:
        STREAM_CHECK_RET_GOTO(stRunnerFinalizePublishedGroup(pTask, pExec, frame->publishedGroup, frame->publishedGid,
                                                             &frame->groupNextOutIdx, &frame->forceBlock,
                                                             &frame->activeCreateTable, requestStartMonoUs, frame));
        int8_t settled = 1;
        STREAM_CHECK_RET_GOTO(tSimpleHashPut(frame->settledGids, &frame->publishedGid, sizeof(frame->publishedGid),
                                             &settled, sizeof(settled)));
        ++frame->nextGroupIdx;
        frame->activeGroup = NULL;
        frame->activeGid = 0;
        stRunnerClearSettlementAliases(&pExec->runtimeInfo.funcInfo);
        continue;
      }

      STREAM_CHECK_CONDITION_GOTO((frame->activeGroup != NULL && frame->activeGroup != frame->publishedGroup) ||
                                      (frame->activeGid != 0 && frame->activeGid != frame->publishedGid),
                                  TSDB_CODE_INVALID_PARA);
      if (frame->activeGroup == NULL) {
        STREAM_CHECK_RET_GOTO(stRunnerBeginPublishedGroup(pTask, pExec, frame->publishedGroup, frame->publishedGid,
                                                          frame->publishedWinIdx));
        frame->activeGroup = frame->publishedGroup;
        frame->activeGid = frame->publishedGid;
        frame->groupNextOutIdx = 0;
        frame->activeCreateTable = frame->publishedGroup->createTable != 0;
      } else {
        STREAM_CHECK_RET_GOTO(stRunnerBindPublishedGroup(pExec, frame->publishedGroup, frame->publishedGid));
        pExec->runtimeInfo.funcInfo.pStreamBlkWinIdx = frame->publishedWinIdx;
      }
      frame->step = RESULT_GROUP_BLOCK;
    groupBlock:
      STREAM_CHECK_RET_GOTO(stRunnerTopTaskHandleExternalWinOutputBlock(
          pTask, pExec, frame->block, &frame->forceBlock, &frame->groupNextOutIdx, false, &frame->activeCreateTable,
          requestStartMonoUs, frame));
      frame->activeGroup->createTable = frame->activeCreateTable;
    }
    multiGroupTreeReset = true;
    STREAM_CHECK_RET_GOTO(stRunnerResetTaskExec(pTask, pExec, true));
    goto end;
  }

  // A zero-window request only initializes the output table; it must not calculate or notify.
  if (frame->winNum == 0) {
    if (pTask->topTask && frame->createTable) {
      frame->step = RESULT_CREATE_ONLY;
    createOnly:
      code = pReq->createGroups
                 ? stRunnerPrecreate(pTask, pExec, pReq, frame)
                 : stRunnerOutputBlock(pTask, pExec, NULL, &frame->createTable, &frame->failureClassified);
      if (code != TSDB_CODE_SUCCESS) {
        lino = __LINE__;
      } else if (frame->createTable) {
        code = TSDB_CODE_MND_STREAM_TABLE_NOT_CREATE;
        lino = __LINE__;
      }
    }
    goto _cleanup;
  }

  while (pExec->runtimeInfo.funcInfo.curOutIdx < frame->winNum && code == 0) {
    if (stRunnerTaskWaitQuit(pTask)) {
      ST_TASK_ILOG("[runner calc]quit, skip calc. gid:%" PRId64 ", status:%d", pReq->gid, pTask->task.status);
      break;
    }
    if (pTask->topTask && !pExec->runtimeInfo.funcInfo.withExternalWindow && frame->timeAlignBatchEnd == 0 &&
        frame->timeAlignBatchChecked != pExec->runtimeInfo.funcInfo.curOutIdx) {
      frame->timeAlignBatchChecked = pExec->runtimeInfo.funcInfo.curOutIdx;
      int32_t batchEnd = stRunnerSelectTimeAlignBatchEnd(pTask, pReq, pExec,
                                                         pExec->runtimeInfo.funcInfo.curOutIdx, frame->winNum,
                                                         frame->timeAlignBatchBlocked);
      if (batchEnd > 0) {
        code = qStreamTimeAlignBatchBegin(pExec->pExecutor, pExec->runtimeInfo.funcInfo.curOutIdx, batchEnd);
        if (code != TSDB_CODE_SUCCESS) {
          lino = __LINE__;
          goto end;
        }
        frame->timeAlignBatchEnd = batchEnd;
      }
    }
    frame->finished = false;
    frame->block = NULL;
    if (frame->calcWindowIdx != pExec->runtimeInfo.funcInfo.curOutIdx) {
      frame->calcWindowIdx = pExec->runtimeInfo.funcInfo.curOutIdx;
      frame->currentWindowCalcDurationUs = 0;
    }
    SRunnerBlockingStats blockingStats = {0};
    pExec->runtimeInfo.pBlockingStatsParam = &blockingStats;
    pExec->runtimeInfo.blockingStatsFp = stRunnerRecordBlocking;
    int64_t calcStartMonoUs = streamTaskGetMonotonicUs();
    const bool scalarSubquery = !pTask->topTask && streamTaskIsScalarSubquery(pExec->pExecutor);
    if (scalarSubquery) {
      code = streamExecuteScalarTask(pExec->pExecutor, (SSDataBlock**)&pReq->pOutBlock, &frame->finished);
    } else {
      code = streamExecuteTask(pExec->pExecutor, &frame->block, &frame->finished);
    }
    pExec->runtimeInfo.pBlockingStatsParam = NULL;
    pExec->runtimeInfo.blockingStatsFp = NULL;
    int64_t calcEndMonoUs = streamTaskGetMonotonicUs();
    if (calcEndMonoUs >= calcStartMonoUs) {
      uint64_t durationUs = (uint64_t)(calcEndMonoUs - calcStartMonoUs);
      durationUs -= TMIN(durationUs, blockingStats.durationUs);
      frame->calcDurationUs =
          UINT64_MAX - frame->calcDurationUs < durationUs ? UINT64_MAX : frame->calcDurationUs + durationUs;
      frame->currentWindowCalcDurationUs =
          UINT64_MAX - frame->currentWindowCalcDurationUs < durationUs
              ? UINT64_MAX
              : frame->currentWindowCalcDurationUs + durationUs;
    }
    if (code != TSDB_CODE_SUCCESS) {
      lino = __LINE__;
      goto end;
    }
    printDataBlock(frame->block, __func__, "streamExecuteTask block", pTask->task.streamId, pTask->task.charsetCxt);
    if (pTask->topTask) {
      if (pExec->runtimeInfo.funcInfo.withExternalWindow) {
        ST_TASK_DLOG("[runner calc] external window: %d, curIdx: %d, curOutIdx: %d, nextOutIdx: %d, gid:%" PRId64,
                     pExec->runtimeInfo.funcInfo.withExternalWindow, pExec->runtimeInfo.funcInfo.curIdx,
                     pExec->runtimeInfo.funcInfo.curOutIdx, frame->nextOutIdx, pReq->gid);
        frame->step = RESULT_EXTERNAL_BLOCK;
      externalBlock:
        STREAM_CHECK_RET_GOTO(stRunnerTopTaskHandleExternalWinOutputBlock(
            pTask, pExec, frame->block, &frame->forceBlock, &frame->nextOutIdx, frame->finished, &frame->createTable,
            requestStartMonoUs, frame));
      } else {
        // no external window, only one window to calc, force output and output block
        if (!frame->block || frame->block->info.rows == 0) {
          if (frame->nextOutIdx <= pExec->runtimeInfo.funcInfo.curOutIdx) {
            if (frame->forceBlock) blockDataCleanup(frame->forceBlock);
            code = streamForceOutput(pExec->pExecutor, &frame->forceBlock, frame->nextOutIdx);
            if (code == 0) {
              stRunnerRecordReadyWindow(pTask, requestStartMonoUs,
                                        frame->forceBlock != NULL && frame->forceBlock->info.rows > 0);
              frame->step = RESULT_FORCE_BLOCK;
            forceBlock:
              code = stRunnerHandleSingleWinResultBlock(pTask, pExec, frame->forceBlock, frame);
              if (frame->wait && code == TSDB_CODE_ACTION_IN_PROGRESS && frame->writing) return code;
            }
            ++frame->nextOutIdx;
          }
          ST_TASK_DLOG("[runner calc]gid:%" PRId64 " result has no data, status:%d", pReq->gid, pTask->task.status);
        } else {
          ST_TASK_DLOG("[runner calc]gid:%" PRId64
                       " non external window, %d, curIdx: %d, curOutIdx: %d, nextOutIdx: %d",
                       pReq->gid, pExec->runtimeInfo.funcInfo.withExternalWindow, pExec->runtimeInfo.funcInfo.curIdx,
                       pExec->runtimeInfo.funcInfo.curOutIdx, frame->nextOutIdx);
          if (frame->nextOutIdx <= pExec->runtimeInfo.funcInfo.curOutIdx) {
            stRunnerRecordReadyWindow(pTask, requestStartMonoUs, true);
          }
          frame->step = RESULT_SINGLE_BLOCK;
        singleBlock:
          code = stRunnerHandleSingleWinResultBlock(pTask, pExec, frame->block, frame);
          if (frame->wait && code == TSDB_CODE_ACTION_IN_PROGRESS && frame->writing) return code;
          frame->nextOutIdx = pExec->runtimeInfo.funcInfo.curOutIdx + 1;
        }
        if (frame->finished && code == TSDB_CODE_SUCCESS) {
          code = stRunnerFinishNotifications(pTask, pExec, frame);
        }
        if (frame->finished && code == TSDB_CODE_SUCCESS) {
          ++pExec->runtimeInfo.funcInfo.curIdx;
          ++pExec->runtimeInfo.funcInfo.curOutIdx;
          ST_TASK_DLOG("[runner calc]gid:%" PRId64 " finished, %d, curIdx: %d, curOutIdx: %d, nextOutIdx: %d",
                       pReq->gid, pExec->runtimeInfo.funcInfo.withExternalWindow, pExec->runtimeInfo.funcInfo.curIdx,
                       pExec->runtimeInfo.funcInfo.curOutIdx, frame->nextOutIdx);
        }
      }
    } else {
      // The scalar collector returns an owned block. Other Runners fetch one block per call.
      if (scalarSubquery && pReq->pOutBlock) {
        stRunnerRecordReadyWindow(pTask, requestStartMonoUs, true);
        stRunnerRecordOutput(pTask, 1, 1);
      } else if (frame->block && frame->block->info.rows > 0) {
        STREAM_CHECK_RET_GOTO(createOneDataBlock(frame->block, true, (SSDataBlock**)&pReq->pOutBlock));
        stRunnerRecordReadyWindow(pTask, requestStartMonoUs, true);
        stRunnerRecordOutput(pTask, frame->block->info.rows, 1);
      } else {
        stRunnerRecordReadyWindow(pTask, requestStartMonoUs, false);
      }
      if (pReq->forceFetchCompleted || frame->finished) {
        streamDiscardSubqueryFetchResults(pExec->pExecutor);
      }
      pReq->execId = pExec->runtimeInfo.execId;
      break;
    }
    if (frame->finished && code == TSDB_CODE_SUCCESS) {
      stRunnerTimeAlignStatAdd(&frame->completedCalcDurationUs, frame->currentWindowCalcDurationUs);
      frame->windowCalcMaxUs = TMAX(frame->windowCalcMaxUs, frame->currentWindowCalcDurationUs);
      if (frame->timeAlignBatchEnd > 0 && pExec->runtimeInfo.funcInfo.curOutIdx < frame->timeAlignBatchEnd &&
          !qStreamTimeAlignBatchStopRequested(pExec->pExecutor)) {
        int64_t resetStartMonoUs = streamTaskGetMonotonicUs();
        code = qStreamTimeAlignBatchAdvance(pExec->pExecutor, pExec->runtimeInfo.funcInfo.curOutIdx);
        int64_t resetEndMonoUs = streamTaskGetMonotonicUs();
        if (resetEndMonoUs >= resetStartMonoUs) {
          stRunnerTimeAlignStatAdd(&pExec->runtimeInfo.timeAlignStats.resetDurationUs,
                                   (uint64_t)(resetEndMonoUs - resetStartMonoUs));
        }
        if (code != TSDB_CODE_SUCCESS) {
          lino = __LINE__;
          break;
        }
        frame->nextOutIdx = pExec->runtimeInfo.funcInfo.curOutIdx;
        continue;
      }
      if (frame->timeAlignBatchEnd > 0 && qStreamTimeAlignBatchStopRequested(pExec->pExecutor)) {
        stRunnerTimeAlignStatAdd(&pExec->runtimeInfo.timeAlignStats.batchFallbackCarry, 1);
        frame->timeAlignBatchBlocked = true;
      }
      if (frame->timeAlignBatchEnd > 0) {
        qStreamTimeAlignBatchEnd(pExec->pExecutor);
        frame->timeAlignBatchEnd = 0;
      }
      SStreamRuntimeInfo* pRuntime = &pExec->runtimeInfo;
      pRuntime->keepVtableRootRefsOnReset =
          pTask->topTask && !pReq->isMultiGroupCalc && !pRuntime->funcInfo.withExternalWindow &&
          pRuntime->funcInfo.curOutIdx < frame->winNum;
      code = stRunnerResetTaskExec(pTask, pExec, true);
      pRuntime->keepVtableRootRefsOnReset = false;
      if (code != 0) {
        ST_TASK_ELOG("failed to reset task exec, code:%s", tstrerror(code));
        break;
      }
      if (pExec->runtimeInfo.funcInfo.withExternalWindow) break;
    }
  }

end:
  if (frame->wait && code == TSDB_CODE_ACTION_IN_PROGRESS && frame->writing) return code;

  if (!pReq->isMultiGroupCalc && TSDB_CODE_SUCCESS == code &&
      ((pExec->pOutBlock && pExec->pOutBlock->info.rows > 0) || frame->createTable)) {
    if (!pExec->pOutBlock || pExec->pOutBlock->info.rows == 0) {
      ST_TASK_DLOG(
          "output block is empty but createTable is true, do stRunnerOutputBlock to initTableInfo, gid:%" PRId64,
          pReq->gid);
    }
    frame->step = RESULT_FINAL_BLOCK;
  finalBlock:
    code = stRunnerOutputBlock(pTask, pExec, pExec->pOutBlock, &frame->createTable, &frame->failureClassified);
    TAOS_CHECK_GOTO(code, &lino, end);
    code = streamDoNotificationCurrentWins(
        pTask, pExec, pExec->tbname,
        pExec->pOutBlock != NULL && pExec->pOutBlock->info.rows > 0 ? (uint64_t)pExec->pOutBlock->info.rows : 0,
        &frame->failureClassified);
    TAOS_CHECK_GOTO(code, &lino, end);
    if (pExec->pOutBlock) {
      blockDataCleanup(pExec->pOutBlock);
    }
  }

_cleanup:
  if (frame->wait && code == TSDB_CODE_ACTION_IN_PROGRESS && frame->writing) return code;
  blockDataDestroy(frame->notify.block);
  taosArrayDestroyEx(frame->overlapNotify, stRunnerDestroyNotifyBatch);
  streamFinishNotifyRound(&pTask->task, &pExec->pNotifyRound);

  if (frame->timeAlignBatchEnd > 0) {
    if (pExec->pExecutor != NULL) qStreamTimeAlignBatchEnd(pExec->pExecutor);
    frame->timeAlignBatchEnd = 0;
    if (pExec->pExecutor != NULL) {
      int32_t resetCode = stRunnerResetTaskExec(pTask, pExec, true);
      if (code == TSDB_CODE_SUCCESS && resetCode != TSDB_CODE_SUCCESS) {
        code = resetCode;
        lino = __LINE__;
      }
    }
  }

  if (code != TSDB_CODE_SUCCESS && !pTask->topTask && !pReq->isMultiGroupCalc &&
      streamTaskIsSubquery(pExec->pExecutor)) {
    // An error can leave Fetch requests in flight. Reset before releasing the execution slot.
    int32_t resetCode = stRunnerResetTaskExec(pTask, pExec, true);
    if (resetCode != TSDB_CODE_SUCCESS) {
      ST_TASK_ELOG("failed to clean up stream subquery, code:%s", tstrerror(resetCode));
    }
  }

  if (!retainMultiGroupRuntime &&
      (acquireMode == STREAM_RUNNER_ACQUIRE_RETAINED_CONTINUATION || pExec->pGroupedContinuation != NULL ||
       pExec->runtimeInfo.funcInfo.isMultiGroupCalc)) {
    if (!multiGroupTreeReset && pExec->pExecutor != NULL) {
      int32_t resetCode = stRunnerResetTaskExec(pTask, pExec, true);
      if (code == TSDB_CODE_SUCCESS && resetCode != TSDB_CODE_SUCCESS) {
        code = resetCode;
        lino = __LINE__;
      }
    }
  }
  if (!retainMultiGroupRuntime && pExec->pOutBlock != NULL) blockDataCleanup(pExec->pOutBlock);
  if (frame->forceBlock != NULL) {
    blockDataDestroy(frame->forceBlock);
    frame->forceBlock = NULL;
  }
  if (!retainMultiGroupRuntime &&
      (acquireMode == STREAM_RUNNER_ACQUIRE_RETAINED_CONTINUATION || pExec->pGroupedContinuation != NULL ||
       pExec->runtimeInfo.funcInfo.isMultiGroupCalc)) {
    if (pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals != NULL) {
      clearNotifyContent(pExec, 0, taosArrayGetSize(pExec->runtimeInfo.funcInfo.pStreamPesudoFuncVals));
    }
    pExec->runtimeInfo.funcInfo.pStreamBlkWinIdx = NULL;
    if (pTask->output.outTblType != TSDB_NORMAL_TABLE) pExec->tbname[0] = '\0';
    stRunnerDestroyGroupedContinuation(pExec);
    stRunnerCleanupCalcRequestRuntime(&pExec->runtimeInfo);
  }
  if (frame->settledGids != NULL) tSimpleHashCleanup(frame->settledGids);
  statsNowMonoUs = streamTaskGetMonotonicUs();
  if (atomic_load_8((int8_t volatile*)&tsStreamPerfLogEnabled) != 0 && pTask->topTask && !pReq->isMultiGroupCalc &&
      !pTask->notification.calcNotifyOnly && !pExec->runtimeInfo.funcInfo.withExternalWindow &&
      BIT_FLAG_TEST_MASK(pTask->addOptions, STREAM_OPTION_TIME_ALIGN)) {
    const SStreamTimeAlignRequestStats* pStats = &pExec->runtimeInfo.timeAlignStats;
    int32_t completed = TMAX(0, TMIN(pExec->runtimeInfo.funcInfo.curOutIdx, frame->winNum) - frame->firstWinIdx);
    uint64_t avgCalcUs = completed > 0 ? frame->completedCalcDurationUs / (uint64_t)completed : 0;
    int64_t  requestWallStartUs = pReq->resultStartMonoUs > 0 ? pReq->resultStartMonoUs : requestStartMonoUs;
    ST_TASK_ILOG(
        "record=time_align_request stream_id=%" PRIx64 " task_id=%" PRIx64 " session_id=%" PRId64
        " gid=%" PRId64 " round_id=%" PRIu64 " code=%d window_count=%d source_reset_count=%" PRIu64
        " source_fetch_count=%" PRIu64
        " source_rows=%" PRIu64 " source_rsp_bytes=%" PRIu64 " runner_calc_us=%" PRIu64
        " completed_calc_us=%" PRIu64
        " window_calc_avg_us=%" PRIu64 " window_calc_max_us=%" PRIu64 " runner_reset_us=%" PRIu64
        " sink_notify_us=%" PRIu64 " request_wall_us=%" PRIu64
        " batch_segment_count=%" PRIu64 " batch_selected_window_count=%" PRIu64
        " batch_fallback_request=%" PRIu64 " batch_fallback_disabled=%" PRIu64
        " batch_fallback_limit=%" PRIu64 " batch_fallback_span=%" PRIu64 " batch_fallback_plan=%" PRIu64
        " batch_fallback_param=%" PRIu64 " batch_fallback_carry=%" PRIu64 " batch_carry_peak_bytes=%" PRIu64,
        pTask->task.streamId, pTask->task.taskId, pReq->sessionId, pReq->gid, pReq->resultAdmission.roundId, code,
        completed,
        pStats->sourceResetCount, pStats->sourceFetchCount, pStats->sourceRows, pStats->sourceRspBytes,
        frame->calcDurationUs, frame->completedCalcDurationUs, avgCalcUs, frame->windowCalcMaxUs,
        pStats->resetDurationUs, pStats->sinkNotifyDurationUs,
        statsNowMonoUs >= requestWallStartUs ? (uint64_t)(statsNowMonoUs - requestWallStartUs) : 0,
        pStats->batchSegmentCount, pStats->batchSelectedWindowCount, pStats->batchFallbackRequest,
        pStats->batchFallbackDisabled, pStats->batchFallbackLimit, pStats->batchFallbackSpan,
        pStats->batchFallbackPlan, pStats->batchFallbackParam, pStats->batchFallbackCarry,
        pStats->batchCarryPeakBytes);
  }
  stTaskStatsRecordRunnerCalcDuration(pTask->pStats, frame->calcDurationUs, statsNowMonoUs, taosGetTimestampMs());
  if (code != TSDB_CODE_SUCCESS && code != TSDB_CODE_MND_STREAM_TABLE_NOT_CREATE && !frame->failureClassified) {
    stRunnerRecordFailure(pTask, STREAM_RUNNER_FAILURE_CALC, &frame->failureClassified);
  }

  ST_TASK_DLOG("execId %d stop to run, gid:%" PRId64, pExec->runtimeInfo.execId, pReq->gid);

  bool keepVtableRetryRsp = false;
  if (stRunnerVtableRetryActive(pTask, pExec, pReq, frame->winNum)) {
    if (code == TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY) {
      int32_t completedWins = TMAX(0, TMIN(pExec->runtimeInfo.funcInfo.curOutIdx, frame->winNum));
      if (completedWins > pReq->vtableCompletedWins) {
        pReq->vtableCompletedWins = completedWins;
      }
      if (pReq->vtableRetryRspRetain && pReq->vtableCompletedWins > pReq->vtableRetryStartWins &&
          pReq->pVtableRetryRsp != NULL) {
        SSTriggerCalcResponse calcRsp = {};
        calcRsp.vtableCompletedWins = pReq->vtableCompletedWins;
        int32_t rspLen =
            tSerializeSTriggerCalcResponse(pReq->pVtableRetryRsp, pReq->vtableRetryRspLen, &calcRsp);
        if (rspLen > 0) {
          pReq->vtableRetryRspLen = rspLen;
          keepVtableRetryRsp = true;
        } else {
          ST_TASK_ELOG("failed to encode vtable retry progress response, code:%s", tstrerror(rspLen));
        }
      }
    }
  }
  if (!keepVtableRetryRsp) {
    if (pReq->pVtableRetryRsp != NULL) {
      rpcFreeCont(pReq->pVtableRetryRsp);
      pReq->pVtableRetryRsp = NULL;
    }
    pReq->vtableRetryRspLen = 0;
  }

  pExec->pResultState = NULL;
  if (!retainMultiGroupRuntime) stRunnerTaskReleaseExec(pTask, pExec);

  if (code) {
    blockDataDestroy(pReq->pOutBlock);
    pReq->pOutBlock = NULL;
    tDestroySStreamRunnerFetchFrame(&pReq->outFrame);
    tDestroySStreamRunnerFetchBatch(&pReq->outBatch);
    pReq->outFinished = true;
    ST_TASK_ELOG("[runner calc]failed, gid:%" PRId64 ", lino:%d code:%s", pReq->gid, lino, tstrerror(code));
    if (code == TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY) {
      return TSDB_CODE_STREAM_VTABLE_NEED_REDEPLOY;
    }
    if (code != TSDB_CODE_MND_STREAM_TABLE_NOT_CREATE &&
        !(pReq->resultAdmission.roundId && code == TSDB_CODE_STREAM_EXEC_CANCELLED)) {
      pTask->task.status = STREAM_STATUS_FAILED;
    }
  } else {
    ST_TASK_DLOG("[runner calc]success, gid:%" PRId64 ",, status:%d", pReq->gid, pTask->task.status);
  }
  return code;
}

int32_t stRunnerTaskExecute(SStreamRunnerTask* task, SSTriggerCalcRequest* req, int64_t start) {
  if (task && req && task->topTask && req->brandNew && (req->resultAdmission.roundId || req->createGroups)) {
    // Direct callers use the synchronous API. The snode schedules these same steps on its runner queue.
    SStreamResultWait wait = {0};
    int32_t           code = stRunnerTaskExecuteResumable(task, req, start, &wait);
    while (code == TSDB_CODE_ACTION_IN_PROGRESS && wait.runnerState) {
      taosMsleep(wait.delayMs);
      code = stRunnerTaskExecuteResumable(task, req, start, &wait);
    }
    return code;
  }
  SStreamRunnerResultState frame = {0};
  return stRunnerExecuteRequest(task, req, start, &frame);
}

int32_t stRunnerTaskExecuteResumable(SStreamRunnerTask* task, SSTriggerCalcRequest* req, int64_t start,
                                     SStreamResultWait* wait) {
  if (!task || !req || !wait || !task->topTask || (!req->resultAdmission.roundId && !req->createGroups))
    return TSDB_CODE_INVALID_PARA;
  SStreamRunnerResultState* state = wait->runnerState;
  if (!state) {
    if (wait->cancelled || stRunnerTaskWaitQuit(task)) return TSDB_CODE_STREAM_EXEC_CANCELLED;
    state = taosMemoryCalloc(1, sizeof(*state));
    if (!state) return terrno;
    state->wait = wait;
    wait->runnerState = state;
  }
  wait->delayMs = 0;
  if (stRunnerTaskWaitQuit(task)) wait->cancelled = true;
  int32_t code = stRunnerExecuteRequest(task, req, start, state);
  if (code != TSDB_CODE_ACTION_IN_PROGRESS || !state->writing) {
    taosMemoryFreeClear(wait->runnerState);
  }
  return code;
}

static int32_t stRunnerFinishFetchAbort(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec, int32_t code,
                                       bool reuseExec) {
  int32_t execId = pExec->runtimeInfo.execId;
  int32_t lockCode = taosThreadMutexLock(&pTask->execMgr.lock);
  if (lockCode != TSDB_CODE_SUCCESS) {
    ST_TASK_ELOG("failed to finish runner fetch abort, execId:%d, code:%s", execId, tstrerror(lockCode));
    return lockCode;
  }
  if (code == TSDB_CODE_QRY_IN_EXEC) {
    if (!pExec->fetchAbortPending) {
      pExec->fetchAbort = (SStreamRunnerFetchAbort){
          .streamId = pTask->task.streamId,
          .taskId = pTask->task.taskId,
          .seriousId = pTask->task.seriousId,
          .execId = execId,
      };
      pExec->fetchAbortPending = true;
      taosWLockLatch(&gRunnerFetchAbortLock);
      TD_DLIST_APPEND(&gRunnerPendingFetchAborts, &pExec->fetchAbort);
      pExec->fetchAbort.queued = true;
      taosWUnLockLatch(&gRunnerFetchAbortLock);
      ST_TASK_DLOG("runner fetch abort deferred while executor is busy, execId:%d", execId);
    }
    pExec->pGroupedContinuation->inUse = false;
    TAOS_UNUSED(taosThreadMutexUnlock(&pTask->execMgr.lock));
    return code;
  }
  stRunnerDestroyGroupedContinuation(pExec);
  bool keepRunning = reuseExec && code == TSDB_CODE_SUCCESS;
  if (keepRunning) stRunnerRemovePendingFetchAbort(pExec);
  TAOS_UNUSED(taosThreadMutexUnlock(&pTask->execMgr.lock));
  stRunnerCleanupCalcRequestRuntime(&pExec->runtimeInfo);
  if (!keepRunning) stRunnerTaskReleaseExec(pTask, pExec);
  ST_TASK_DLOG("runner fetch abort finished, execId:%d, reuse:%d, code:%s", execId, keepRunning, tstrerror(code));
  return code;
}

static void stRunnerTaskRetryFetchAbort(SStreamRunnerTask* pTask, int32_t execId) {
  SStreamRunnerTaskExecMgr* pMgr = &pTask->execMgr;
  if (taosThreadMutexTryLock(&pMgr->lock) != TSDB_CODE_SUCCESS) {
    ST_TASK_DLOG("retry runner fetch abort on a later tick, execId:%d", execId);
    return;
  }

  SStreamRunnerTaskExecution* pPending = NULL;
  for (SListNode* pNode = tdListGetHead(pMgr->pRunningExecs); pNode != NULL; pNode = pNode->dl_next_) {
    SStreamRunnerTaskExecution* pExec = (SStreamRunnerTaskExecution*)pNode->data;
    if (pExec->runtimeInfo.execId != execId || !pExec->fetchAbortPending) continue;
    SStreamRunnerGroupedContinuation* pContinuation = pExec->pGroupedContinuation;
    if (pContinuation != NULL && !pContinuation->inUse && !qTaskIsExecuting(pExec->pExecutor)) {
      pContinuation->inUse = true;
      pPending = pExec;
      break;
    }
  }
  TAOS_UNUSED(taosThreadMutexUnlock(&pMgr->lock));

  if (pPending != NULL) {
    int32_t code = stRunnerResetTaskExec(pTask, pPending, true);
    code = stRunnerFinishFetchAbort(pTask, pPending, code, false);
    if (code != TSDB_CODE_SUCCESS && code != TSDB_CODE_QRY_IN_EXEC) {
      ST_TASK_ELOG("failed to finish pending runner fetch abort, code:%s", tstrerror(code));
    }
  }
}

static void stRunnerRetryPendingFetchAborts(int64_t startMonoUs) {
  // Bound each pass by the initial queue size as well as the timer budget.
  int32_t remaining = -1;
  while (remaining != 0 && streamTaskGetMonotonicUs() - startMonoUs < STREAM_RUNNER_EXEC_RECYCLE_BUDGET_US) {
    if (taosWTryLockLatch(&gRunnerFetchAbortLock) != 0) break;
    SStreamRunnerFetchAbort* pHead = TD_DLIST_HEAD(&gRunnerPendingFetchAborts);
    if (pHead == NULL) {
      taosWUnLockLatch(&gRunnerFetchAbortLock);
      break;
    }
    if (remaining < 0) remaining = TD_DLIST_NELES(&gRunnerPendingFetchAborts);
    --remaining;
    // The slot may be destroyed after unlocking. Keep only its identity for the task lookup.
    SStreamRunnerFetchAbort key = {
        .streamId = pHead->streamId,
        .taskId = pHead->taskId,
        .seriousId = pHead->seriousId,
        .execId = pHead->execId,
    };
    TD_DLIST_POP(&gRunnerPendingFetchAborts, pHead);
    TD_DLIST_APPEND(&gRunnerPendingFetchAborts, pHead);
    taosWUnLockLatch(&gRunnerFetchAbortLock);

    SHashObj* pGrp = atomic_load_ptr(&gStreamMgmt.stmGrp[STREAM_GID(key.streamId)]);
    if (pGrp == NULL) {
      stRunnerDropPendingFetchAbort(&key);
      continue;
    }

    SStreamInfo* pStream = taosHashAcquire(pGrp, &key.streamId, sizeof(key.streamId));
    if (pStream == NULL) {
      stRunnerDropPendingFetchAbort(&key);
      continue;
    }

    SStreamTask* pTask = NULL;
    void*        taskAddr = NULL;
    bool         drop = false;
    if (taosRTryLockLatch(&pStream->lock) == 0) {
      if (!streamTaskExists(key.streamId, key.taskId)) {
        drop = true;
      } else if (streamAcquireTask(key.streamId, key.taskId, &pTask, &taskAddr) != TSDB_CODE_SUCCESS) {
        // entryLock being write-held means the task is dropping. Keep the retry token only while
        // the taskMap identity still exists; a missing key is permanently stale.
        drop = !streamTaskExists(key.streamId, key.taskId);
      }
      taosRUnLockLatch(&pStream->lock);
    }
    taosHashRelease(pGrp, pStream);

    if (pTask != NULL) {
      if (pTask->type == STREAM_RUNNER_TASK && pTask->seriousId == key.seriousId) {
        SStreamRunnerTask* pRunner = (SStreamRunnerTask*)pTask;
        if (pRunner->execMgr.lockInited) stRunnerTaskRetryFetchAbort(pRunner, key.execId);
      } else {
        drop = true;
      }
      streamReleaseTask(taskAddr);
    }
    if (drop) {
      stRunnerDropPendingFetchAbort(&key);
    }
  }
}

#if defined(BUILD_TEST)
void stRunnerTestRetryPendingFetchAborts(int64_t startMonoUs) { stRunnerRetryPendingFetchAborts(startMonoUs); }
int32_t stRunnerTestPendingFetchAbortCount(void) {
  taosRLockLatch(&gRunnerFetchAbortLock);
  int32_t count = TD_DLIST_NELES(&gRunnerPendingFetchAborts);
  taosRUnLockLatch(&gRunnerFetchAbortLock);
  return count;
}
#endif

int32_t stRunnerTaskAbortFetch(SStreamRunnerTask* pTask, int32_t execId) {
  SStreamRunnerTaskExecution* pExec = NULL;
  int32_t code = stRunnerTaskAcquireExec(pTask, execId, STREAM_RUNNER_ACQUIRE_ABORT_FETCH, &pExec);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = stRunnerResetTaskExec(pTask, pExec, true);
  return stRunnerFinishFetchAbort(pTask, pExec, code, false);
}

static int32_t streamBuildTask(SStreamRunnerTask* pTask, SStreamRunnerTaskExecution* pExec) {
  int32_t vgId = pTask->task.nodeId;
  int64_t st = taosGetTimestampMs();
  int64_t streamId = pTask->task.streamId;
  int32_t taskId = pTask->task.taskId;
  int32_t code = 0;

  ST_TASK_DLOG("vgId:%d start to build stream task", vgId);
  SReadHandle handle = {0};
  handle.streamRtInfo = &pExec->runtimeInfo;
  handle.pMsgCb = &pTask->msgCb;
  //handle.pMsgCb = pTask->pMsgCb;
  handle.pWorkerCb = pTask->pWorkerCb;
  if (pTask->topTask && !pTask->notification.calcNotifyOnly) {
    SStreamInserterParam params = {.dbFName = pTask->output.outDbFName,
                                   .tbname = pExec->tbname,
                                   .pFields = pTask->output.outCols,
                                   .pFullFields = pTask->output.outStbFullCols,
                                   .pFullColCids = pTask->output.outStbFullColCids,
                                   .pTagFields = pTask->output.outTags,
                                   .suid = pTask->output.outStbUid,
                                   .tbType = pTask->output.outTblType,
                                   .sver = pTask->output.outStbVersion,
                                   .stbname = pTask->output.outSTbName,
                                   .pSinkHandle = NULL,
                                   .colCids = pTask->output.colCids,
                                   .tagCids = pTask->output.tagCids};
    code = qCreateStreamExecTaskInfo(&pExec->pExecutor, (void*)pExec->pPlan, &handle, &params, vgId, taskId);
    pExec->pSinkHandle = params.pSinkHandle;
  } else {
    code = qCreateStreamExecTaskInfo(&pExec->pExecutor, (void*)pExec->pPlan, &handle, NULL, vgId, taskId);
  }
  if (code) {
    ST_TASK_ELOG("failed to build task, code:%s", tstrerror(code));
    /* See stRunnerBuildTask(): never keep the handle of a task that the failed create destroyed. */
    pExec->pExecutor = NULL;
    return code;
  }

  code = qSetTaskId(pExec->pExecutor, taskId, streamId);
  if (code) {
    return code;
  }

  if (code) {
    ST_TASK_ELOG("failed to set stream notify info, code:%s", tstrerror(code));
    return code;
  }

  double el = (taosGetTimestampMs() - st) / 1000.0;
  ST_TASK_ILOG("The %dth runner exec built completed, elapsed time:%.2fsec", atomic_fetch_add_32(&pTask->execMgr.execBuildNum, 1), el);

  stRunnerInvalidateExecutorMemorySnapshot(pExec);
  return code;
}

void stClearStreamCacheReadScope(SStreamCacheReadInfo* pReadInfo) {
  if (pReadInfo == NULL) {
    return;
  }
  taosArrayDestroy(pReadInfo->cacheScope.lineage.pScopes);
  pReadInfo->cacheScope = (SStreamCacheScope){0};
  pReadInfo->readInfoIndex = -1;
  pReadInfo->hasCacheScope = false;
  pReadInfo->pRuntime = NULL;
}

static int32_t stCopyStreamCacheReadScope(const SStreamCacheScope* pSource, int32_t readInfoIndex,
                                          SStreamCacheReadInfo* pReadInfo) {
  SArray* pScopes = NULL;
  if (taosArrayGetSize(pSource->lineage.pScopes) > 0) {
    pScopes = taosArrayDup(pSource->lineage.pScopes, NULL);
    if (pScopes == NULL) {
      return terrno;
    }
  }
  pReadInfo->cacheScope.gid = pSource->gid;
  pReadInfo->cacheScope.lineage.pScopes = pScopes;
  pReadInfo->readInfoIndex = readInfoIndex;
  pReadInfo->hasCacheScope = true;
  return TSDB_CODE_SUCCESS;
}

int32_t stBindStreamCacheReadScopeForTask(const SStreamRuntimeFuncInfo* pRuntime, bool nested, int32_t expectedNodeId,
                                          SStreamCacheReadInfo* pReadInfo) {
  if (pRuntime == NULL || pReadInfo == NULL || pReadInfo->hasCacheScope) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (!nested) {
    SStreamCacheScope legacyScope = {.gid = pRuntime->groupId};
    return stCopyStreamCacheReadScope(&legacyScope, -1, pReadInfo);
  }
  if (pRuntime->pAncestorContext == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (pRuntime->isMultiGroupCalc) {
    if (taosArrayGetSize(pRuntime->pAncestorContext->pReadScopeBindings) != 1) {
      return TSDB_CODE_INVALID_PARA;
    }
    const SStreamReadScopeBinding* pBinding = taosArrayGet(pRuntime->pAncestorContext->pReadScopeBindings, 0);
    if (pBinding == NULL || pBinding->vgId != expectedNodeId || pBinding->scope.gid != pRuntime->groupId) {
      return TSDB_CODE_INVALID_PARA;
    }
    return stCopyStreamCacheReadScope(&pBinding->scope, pBinding->readInfoIndex, pReadInfo);
  }

  const SStreamAncestorParamContext* pMatch = NULL;
  int32_t                            count = 0;
  for (int32_t i = 0; i < taosArrayGetSize(pRuntime->pAncestorContext->pParamContexts); ++i) {
    const SStreamAncestorParamContext* pParam = taosArrayGet(pRuntime->pAncestorContext->pParamContexts, i);
    if (pParam != NULL && pParam->leafIdentity.gid == pRuntime->groupId && pParam->paramIndex == pRuntime->curIdx) {
      pMatch = pParam;
      ++count;
    }
  }
  if (count != 1) {
    return TSDB_CODE_INVALID_PARA;
  }
  SStreamCacheScope scope = {.gid = pMatch->leafIdentity.gid, .lineage = pMatch->leafIdentity.lineage};
  return stCopyStreamCacheReadScope(&scope, -1, pReadInfo);
}

int32_t stBindStreamCacheReadScope(const SStreamRuntimeFuncInfo* pRuntime, SStreamCacheReadInfo* pReadInfo) {
  if (pRuntime == NULL || pReadInfo == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  const bool nested = BIT_FLAG_TEST_MASK(pRuntime->addOptions, STREAM_OPTION_NESTED_WINDOW_PLAN);
  if (nested) {
    int32_t code = tAdmitStreamContext(pRuntime->pContextPolicy, pRuntime->pAncestorContext, true);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  return stBindStreamCacheReadScopeForTask(pRuntime, nested, pRuntime->curNodeId, pReadInfo);
}

int32_t stRunnerFetchDataFromCache(SStreamCacheReadInfo* pInfo, bool* finished) {
  int64_t streamId = pInfo == NULL ? 0 : pInfo->taskInfo.streamId;
  int32_t code = readStreamDataCache(pInfo, finished);
  if (code) {
    stsError("%s failed, error:%s", __FUNCTION__, tstrerror(code));
  }
  return code;
}

int32_t stRunnerTaskDropTable(SStreamRunnerTask* pTask, SSTriggerDropRequest* pReq) {

  int32_t  code = dropStreamTable(&pTask->msgCb, (void*)&pTask->output, pReq);
  if(code == TSDB_CODE_STREAM_INSERT_TBINFO_NOT_FOUND) {
      char    tbname[TSDB_TABLE_NAME_LEN];
      SStreamRuntimeFuncInfo pStreamRuntimeInfo = {.pStreamPartColVals = pReq->groupColVals};
      code = streamCalcOutputTbName(pTask->pSubTableExpr, tbname, &pStreamRuntimeInfo);
      if(code == TSDB_CODE_SUCCESS) {
          code = dropStreamTableByTbName(&pTask->msgCb, pTask->output.outDbFName, pReq, tbname);
      }
  }
  return code;
}

int32_t stReaderAppendMgmtReq(SStreamRunnerTask* pTask, SArray** ppRes, int32_t execId, int64_t uid, SArray* pReq) {
  int32_t code = TSDB_CODE_SUCCESS, lino = 0;
  if (NULL == *ppRes) {
    *ppRes = taosArrayInit(4, sizeof(SStreamOReaderDeployReq));
    TSDB_CHECK_NULL(*ppRes, code, lino, _exit, terrno);
  }

  SStreamOReaderDeployReq req = {.execId = execId, .vgIds = pReq, .uid = uid};
  TSDB_CHECK_NULL(taosArrayPush(*ppRes, &req), code, lino, _exit, terrno);

_exit:

  if (code) {
    ST_TASK_ELOG("%s failed at lino %d since %s", __func__, lino, tstrerror(code));
  }

  return code;
}

int32_t stRunnerBuildTaskMgmtReq(SStreamRunnerTask* pTask) {
  SStreamRunnerTaskExecMgr* pMgr = &pTask->execMgr;
  int32_t                   code = 0, lino = 0;

  // A deployment request that has not been answered yet must not be replaced: the new vgroups stay in
  // vtableDeployInfo and are reported once the pending request is released. Restore the deploy flag so
  // the next heartbeat retries instead of silently dropping them.
  //
  // pMgmtReq is read under mgmtReqLock: the undeploy path and the management response free the request
  // while holding the same latch, so dereferencing it outside of the latch would race with that free.
  int64_t pendingReqId = -1;
  taosRLockLatch(&pTask->task.mgmtReqLock);
  SStreamMgmtReq* pPending = atomic_load_ptr(&pTask->task.pMgmtReq);
  if (pPending != NULL) {
    pendingReqId = pPending->reqId;
  }
  taosRUnLockLatch(&pTask->task.mgmtReqLock);

  if (pendingReqId >= 0) {
    (void)atomic_val_compare_exchange_8(&pTask->vtableDeployGot, 0, 1);
    ST_TASK_DLOG("skip building task mgmtReq, previous reqId:%" PRId64 " is still pending", pendingReqId);
    return TSDB_CODE_SUCCESS;
  }

  code = taosThreadMutexLock(&pMgr->lock);
  if (code != 0) {
    ST_TASK_ELOG("%s failed to lock stream runner task exec mgr mutex, code:%s", __func__, tstrerror(code));
    return code;
  }

  SArray* pMgmgReq = NULL;
  SStreamVtableDeployInfo* pDeploy = NULL;
  SListNode* pNode = tdListGetHead(pMgr->pFreeExecs);
  while (pNode) {
    SStreamRunnerTaskExecution* pExec = (SStreamRunnerTaskExecution*)pNode->data;
    pDeploy = &pExec->runtimeInfo.vtableDeployInfo;
    SArray* pReq = atomic_load_ptr(&pDeploy->addVgIds);
    if (pReq && pReq == atomic_val_compare_exchange_ptr(&pDeploy->addVgIds, pReq, NULL)) {
      TAOS_CHECK_EXIT(stReaderAppendMgmtReq(pTask, &pMgmgReq, pExec->runtimeInfo.execId, pDeploy->uid, pReq));
    }
    pNode = pNode->dl_next_;
  }

  pNode = tdListGetHead(pMgr->pRunningExecs);
  while (pNode) {
    SStreamRunnerTaskExecution* pExec = (SStreamRunnerTaskExecution*)pNode->data;
    pDeploy = &pExec->runtimeInfo.vtableDeployInfo;
    SArray* pReq = atomic_load_ptr(&pDeploy->addVgIds);
    if (pReq && pReq == atomic_val_compare_exchange_ptr(&pDeploy->addVgIds, pReq, NULL)) {
      TAOS_CHECK_EXIT(stReaderAppendMgmtReq(pTask, &pMgmgReq, pExec->runtimeInfo.execId, pDeploy->uid, pReq));
    }
    pNode = pNode->dl_next_;
  }

  if (pMgmgReq && taosArrayGetSize(pMgmgReq) > 0) {
    SStreamMgmtReq *pReq = taosMemoryCalloc(1, sizeof(SStreamMgmtReq));
    QUERY_CHECK_NULL(pReq, code, lino, _exit, terrno);
    pReq->reqId = atomic_fetch_add_64(&pTask->mgmtReqId, 1);
    pReq->type = STREAM_MGMT_REQ_RUNNER_ORIGTBL_READER;
    pReq->cont.pReqs = pMgmgReq;

    ST_TASK_DLOG("task mgmtReq built with %d exec reqs", (int32_t)taosArrayGetSize(pMgmgReq));
    atomic_store_ptr(&pTask->task.pMgmtReq, pReq);
  }

  TAOS_UNUSED(taosThreadMutexUnlock(&pMgr->lock));

  return code;

_exit:

  TAOS_UNUSED(taosThreadMutexUnlock(&pMgr->lock));

  if (code) {
    taosArrayDestroyEx(pMgmgReq, tFreeRunnerOReaderDeployReq);
    ST_TASK_ELOG("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  
  return code;
}

#if defined(BUILD_TEST)
int32_t stRunnerTestBuildTaskMgmtReq(SStreamRunnerTask* pTask) { return stRunnerBuildTaskMgmtReq(pTask); }
int32_t stRunnerTestSelectTimeAlignBatchEnd(const SStreamRunnerTask* pTask, const SSTriggerCalcRequest* pReq,
                                            SStreamRunnerTaskExecution* pExec, int32_t startWinIdx, int32_t winNum) {
  return stRunnerSelectTimeAlignBatchEnd(pTask, pReq, pExec, startWinIdx, winNum, false);
}
#endif

int32_t stRunnerSetMgmtRsp(SStreamRunnerTask* pTask, SArray* pRspList, int32_t rspCode) {
  int32_t code = TSDB_CODE_SUCCESS, lino = 0;
  int32_t rspNum = taosArrayGetSize(pRspList);
  if (rspCode != TSDB_CODE_SUCCESS) {
    if (rspNum <= 0) {
      // mnode rejected the deploy request before producing any deploy record
      // (e.g. stream stopped or not running while a heartbeat-borne deploy
      // request was still in flight, or the runner snapshot is still
      // recovering). These are transient states that the undeploy/redeploy
      // flow resolves, so keep the pre-timeout behavior of not failing the
      // task; the executor-side 60s timeout still guards the case where no
      // response ever arrives (defect 7138880370).
      ST_TASK_ELOG("orig reader deploy rejected without records for stream task %" PRIx64 ", code:%s",
                   pTask->task.taskId, tstrerror(rspCode));
      return TSDB_CODE_SUCCESS;
    }
    // mnode failed mid-deploy with partially built deploy records. Fail the
    // task with the real mnode error code instead of swapping in a half-baked
    // vg list that would let the calc proceed on undeployed vgroups.
    ST_TASK_ELOG("orig reader deploy partially failed for stream task %" PRIx64 ", code:%s",
                 pTask->task.taskId, tstrerror(rspCode));
    return rspCode;
  }
  if (rspNum <= 0) {
    // Success response carrying no deploy records: the deploy chain is broken.
    // Fail with an explicit timeout so the calc stops retrying need-redeploy
    // forever (defect 7138880370).
    ST_TASK_ELOG("orig reader deploy response empty for stream task %" PRIx64 ", redeploy chain broken",
                 pTask->task.taskId);
    return TSDB_CODE_STREAM_VTABLE_REDEPLOY_TIMEOUT;
  }
  SStreamRunnerTaskExecution* pExec = NULL;
  for (int32_t i = 0; i < rspNum; ++i) {
    SStreamOReaderDeployRsp* pRsp = taosArrayGet(pRspList, i);
    TAOS_CHECK_EXIT(stRunnerTaskAcquireExec(pTask, pRsp->execId, STREAM_RUNNER_ACQUIRE_OBSERVER, &pExec));
    TSWAP(pExec->runtimeInfo.vtableDeployInfo.addedVgInfo, pRsp->vgList);
  }

_exit:

  if (code) {
    ST_TASK_ELOG("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }

  return code;
}

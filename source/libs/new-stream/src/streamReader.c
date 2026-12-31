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

#include "streamReader.h"
#include "streamSharedPlan.h"
#include "tdTestSeam.h"
#include <stdint.h>
#ifdef LINUX
#include <sys/mman.h>
#include <unistd.h>
#endif
#include <tdef.h>
#include "osMemPool.h"
#include "osMemory.h"
#include "streamInt.h"
#include "streamTaskStats.h"
#include "executor.h"
#include "tarray.h"
#include "tdatablock.h"
#include "tdef.h"
#include "thash.h"
#include "tsimplehash.h"
#include "tcommon.h"
#include "tmsg.h"
#include "extTypeMap.h"  // extColumnNameEqual

void stReaderCaptureFetchState(SStreamReaderFetchState* pState, const SResFetchReq* pReq, int32_t actualNodeId) {
  *pState = (SStreamReaderFetchState){.enabled = true,
                                      .id = pReq->readerFetchId,
                                      .queryId = pReq->queryId,
                                      .taskId = pReq->taskId,
                                      .execId = pReq->execId,
                                      .nodeId = actualNodeId,
                                      .streamGen = pReq->pStRtFuncInfo->streamGen,
                                      .sessionId = pReq->pStRtFuncInfo->sessionId,
                                      .dynTbname = pReq->dynTbname,
                                      .readerGroupMode = pReq->readerGroupMode,
                                      .readerDimensionBatch = pReq->readerDimensionBatch};
}

int32_t stReaderCheckFetchContinuation(const SStreamTriggerReaderCalcInfo* pCalc, const SResFetchReq* pReq,
                                       int32_t actualNodeId) {
  if (pCalc == NULL || pReq == NULL || pReq->pStRtFuncInfo == NULL) return TSDB_CODE_INVALID_MSG;
  const SStreamReaderFetchState* pState = &pCalc->fetchState;
  const SStreamRuntimeFuncInfo*  pRt = pReq->pStRtFuncInfo;
  if (!pState->enabled || pState->id == 0 || pState->id != pReq->readerFetchId || pState->queryId != pReq->queryId ||
      pState->taskId != pReq->taskId || pState->execId != pReq->execId || pState->nodeId != actualNodeId ||
      pState->streamGen != pRt->streamGen || pState->sessionId != pRt->sessionId ||
      pState->dynTbname != pReq->dynTbname || pState->readerGroupMode != pReq->readerGroupMode ||
      pState->readerDimensionBatch != pReq->readerDimensionBatch ||
      (pReq->readerDimensionBatch && (!pReq->readerGroupMode || pReq->dynTbname)) || !pRt->isMultiGroupCalc ||
      pReq->reset || pReq->reuseReader || pReq->pOpParam != NULL || pRt->pGroupCalcInfos != NULL ||
      pRt->pGroupReadInfos != NULL || pRt->curGrpRead != NULL || pRt->pContextPolicy != NULL ||
      pRt->pAncestorContext != NULL || pReq->pContextFrames != NULL) {
    return TSDB_CODE_INVALID_MSG;
  }
  return TSDB_CODE_SUCCESS;
}

void stReaderInvalidateFetchState(SStreamTriggerReaderCalcInfo* pCalc) {
  if (pCalc != NULL) pCalc->fetchState.id = 0;
}

int32_t stReaderBindDimensionGroup(SStreamTriggerReaderCalcInfo* pCalc, uint64_t gid) {
  if (pCalc == NULL || !pCalc->dimensionBatch.installed) return TSDB_CODE_INVALID_PARA;
  SStreamReaderDimensionBatch* pBatch = &pCalc->dimensionBatch;
  SSTriggerGroupCalcInfo*      pGroup = tSimpleHashGet(pBatch->runtime.pGroupCalcInfos, &gid, sizeof(gid));
  if (pGroup == NULL || taosArrayGetSize(pGroup->pParams) == 0) return TSDB_CODE_INVALID_PARA;
  SStreamRuntimeFuncInfo view = pBatch->runtime;
  view.isMultiGroupCalc = false;
  view.pGroupCalcInfos = NULL;
  view.pGroupCalcOrder = NULL;
  view.groupId = gid;
  view.curIdx = 0;
  view.curGrpCalc = pGroup;
  view.pStreamPesudoFuncVals = pGroup->pParams;
  view.pStreamPartColVals = pGroup->pGroupColVals;
  view.createTable = &pGroup->createTable;
  view.rollupTbCount = pGroup->rollupTbCount;
  view.hasPlaceHolder = pCalc->hasPlaceHolder;
  view.pContextPolicy = NULL;
  view.pAncestorContext = NULL;
  int32_t lo = 0, hi = taosArrayGetSize(pBatch->pContextViews);
  while (lo < hi) {
    int32_t                      mid = lo + (hi - lo) / 2;
    SStreamCalcContextGroupView* pView = taosArrayGet(pBatch->pContextViews, mid);
    if ((uint64_t)pView->gid < gid)
      lo = mid + 1;
    else
      hi = mid;
  }
  if (lo < taosArrayGetSize(pBatch->pContextViews)) {
    SStreamCalcContextGroupView* pView = taosArrayGet(pBatch->pContextViews, lo);
    if ((uint64_t)pView->gid == gid) {
      view.pContextPolicy = pView->pContextPolicy;
      view.pAncestorContext = pView->pAncestorContext;
    }
  }
  if (pCalc->requiresContextPolicy && view.pContextPolicy == NULL) return TSDB_CODE_INVALID_PARA;
  pCalc->rtInfo.funcInfo = view;
  return TSDB_CODE_SUCCESS;
}

void stReaderClearDimensionBatch(SStreamTriggerReaderCalcInfo* pCalc) {
  if (pCalc == NULL || !pCalc->dimensionBatch.installed) return;
  // A scan can retain pointers into the current group until reset or destruction.
  qDestroyTask(pCalc->pTaskInfo);
  pCalc->pTaskInfo = NULL;
  memset(&pCalc->rtInfo.funcInfo, 0, sizeof(pCalc->rtInfo.funcInfo));
  tDestroyStreamCalcContextGroupViews(&pCalc->dimensionBatch.pContextViews);
  taosArrayDestroy(pCalc->dimensionBatch.pGroupOrder);
  tDestroyStRtFuncInfo(&pCalc->dimensionBatch.runtime);
  memset(&pCalc->dimensionBatch, 0, sizeof(pCalc->dimensionBatch));
}

int32_t stReaderSetGroupOutputMode(SStreamTriggerReaderCalcInfo* pCalc, const SResFetchReq* pReq) {
  if (pCalc == NULL || pReq == NULL) return TSDB_CODE_INVALID_PARA;
  if (!pReq->reset) {
    if (!pCalc->readerGroupModeSet || pReq->readerGroupMode != pCalc->readerGroupRequested ||
        (pCalc->readerGroupAccepted && pReq->pOpParam != NULL))
      return TSDB_CODE_INVALID_PARA;
    return TSDB_CODE_SUCCESS;
  }
  pCalc->readerGroupModeSet = false;
  pCalc->readerGroupAccepted = false;
  int32_t code = qEnableReaderGroupOutput(pCalc->pTaskInfo, pReq->readerGroupMode && pReq->pOpParam == NULL,
                                          &pCalc->readerGroupAccepted);
  if (code != TSDB_CODE_SUCCESS) return code;
  pCalc->readerGroupRequested = pReq->readerGroupMode;
  pCalc->readerGroupModeSet = true;
  return TSDB_CODE_SUCCESS;
}

bool stReaderCanSkipReleasedParams(const SStreamTriggerReaderCalcInfo* pCalc, const SResFetchReq* pReq) {
  return pCalc->readerParamsReleased && !pCalc->readerHasPendingOutput && pReq->pOpParam == NULL;
}

void stReaderRecordFetchResult(SStreamTriggerReaderCalcInfo* pCalc, bool hasNext) {
  pCalc->readerHasPendingOutput = hasNext;
}

#define STREAM_READER_PERIOD_LOG_BUFFER_SIZE 2560
// Six int64 values, one int32, the longest status, eight uint64 values, two rates, fifteen optional values, and a bool.
// Note: reader_vtb_cache_bytes_estimate includes the vtable hash-table memory
// already reported by reader_shallow_memory_bytes_estimate; the two must not be added.
#define STREAM_READER_PERIOD_LOG_VALUE_BYTES (6 * 21 + 11 + 10 + 8 * 20 + 2 * 32 + 15 * 32 + 5)
#define STREAM_READER_PERIOD_LOG_FORMAT                                                                              \
  "record=task_period stream_id=%" PRId64 " task_id=%" PRId64 " serious_id=%" PRId64                                 \
  " node_id=%d task_type=reader status=%s stats_start_at=%" PRId64 " uptime_ms=%" PRId64 " stats_window_ms=%" PRId64 \
  " pull_count=%" PRIu64 " success_count=%" PRIu64 " no_data_count=%" PRIu64 " no_context_count=%" PRIu64            \
  " failure_count=%" PRIu64 " data_rows=%" PRIu64 " data_blocks=%" PRIu64                                            \
  " data_rows_per_sec=%.3f data_blocks_per_sec=%.3f"                                                                 \
  " scan_duration_samples=%" PRIu64                                                                                  \
  " scan_duration_avg_ms=%s scan_duration_max_ms=%s scan_duration_lifetime_max_ms=%s"                                \
  " scan_duration_lifetime_max_at=%s last_returned_wal_ver=%s last_success_at=%s"                                    \
  " active_scan_contexts=%s table_count=%s cache_entries=%s reader_shallow_memory_bytes_estimate=%s"                \
  " reader_plan_string_bytes=%s reader_plan_bytes_estimate=%s reader_ast_node_count=%s reader_scan_cols=%s"         \
  " reader_vtb_cache_bytes_estimate=%s stats_overflow=%s"

enum {
  STREAM_READER_PERIOD_LOG_BUFFER_CHECK =
      1 / (int)(sizeof(STREAM_READER_PERIOD_LOG_FORMAT) + STREAM_READER_PERIOD_LOG_VALUE_BYTES <=
                STREAM_READER_PERIOD_LOG_BUFFER_SIZE)
};

static bool stReaderAddMemoryBytes(int64_t *pTotal, size_t bytes) {
  if (bytes > INT64_MAX || *pTotal > INT64_MAX - (int64_t)bytes) return false;
  *pTotal += (int64_t)bytes;
  return true;
}

static bool stReaderAddArrayMemory(int64_t *pTotal, const SArray *pArray) {
  if (pArray == NULL) return true;
  if (pArray->elemSize != 0 && pArray->capacity > SIZE_MAX / pArray->elemSize) return false;
  return stReaderAddMemoryBytes(pTotal, sizeof(*pArray) + (size_t)pArray->capacity * pArray->elemSize);
}

static bool stReaderAddBlockMemory(int64_t *pTotal, const SSDataBlock *pBlock) {
  return pBlock == NULL || stReaderAddMemoryBytes(pTotal, blockDataGetMemorySize(pBlock));
}

bool stReaderTaskGetShallowMemoryEstimate(const SStreamReaderTask *pTask, int64_t *pBytes) {
  if (pTask == NULL || pTask->info == NULL || pBytes == NULL ||
      (pTask->task.flags & STREAM_FLAG_REF_EXT_SOURCE) != 0) {
    return false;
  }

  if (pTask->triggerReader != 1) {
    const SArray *pCalcInfos = (const SArray *)pTask->info;
    int64_t       total = 0;
    if (!stReaderAddArrayMemory(&total, pCalcInfos) || pCalcInfos->elemSize != POINTER_BYTES) return false;
    for (size_t i = 0; i < pCalcInfos->size; ++i) {
      const SStreamTriggerReaderCalcInfo *pCalcInfo = *(SStreamTriggerReaderCalcInfo **)TARRAY_GET_ELEM(pCalcInfos, i);
      if (pCalcInfo != NULL && !stReaderAddMemoryBytes(&total, sizeof(*pCalcInfo))) return false;
    }
    *pBytes = total;
    return true;
  }

  SStreamTriggerReaderInfo* pInfo = (SStreamTriggerReaderInfo*)pTask->info;
  int64_t total = sizeof(*pInfo);
  taosRLockLatch(&pInfo->lock);
  bool groupInputsCounted = stReaderAddMemoryBytes(&total, taosHashGetMemSize(pInfo->tableList.rollupPaths)) &&
                            stReaderAddMemoryBytes(&total, taosHashGetMemSize(pInfo->tableList.partitionInputs));
  taosRUnLockLatch(&pInfo->lock);
  if (!groupInputsCounted) return false;
  taosRLockLatch(&pInfo->timeAlignScanLock);
  size_t scanBytes = taosHashGetMemSize(pInfo->pTimeAlignScans);
  size_t roundBytes = taosHashGetMemSize(pInfo->pTimeAlignRounds);
  bool   widthsCounted = stReaderAddArrayMemory(&total, pInfo->timeAlignWidthTxns);
  size_t uidHashTriggerBytes = tSimpleHashGetMemSize(pInfo->uidHashTrigger);
  size_t uidHashCalcBytes = tSimpleHashGetMemSize(pInfo->uidHashCalc);
  taosRUnLockLatch(&pInfo->timeAlignScanLock);
  taosRLockLatch(&pInfo->stateHistoryTagLock);
  size_t historyTagBytes = taosHashGetMemSize(pInfo->pStateHistoryTagVersions);
  historyTagBytes += taosHashGetMemSize(pInfo->pStateHistoryValidation);
  historyTagBytes += taosHashGetMemSize(pInfo->pWalTagSnapshots);
  historyTagBytes += taosHashGetMemSize(pInfo->pWalTagSnapshotVersions);
  bool walTagsCounted = stReaderAddMemoryBytes(&total, taosHashGetMemSize(pInfo->pWalTagVersions));
  if (!stReaderAddArrayMemory(&total, pInfo->pStateHistoryGroups)) walTagsCounted = false;
  if (!stReaderAddMemoryBytes(&total, pInfo->walTagVersionDataBytes)) walTagsCounted = false;
  if (!stReaderAddMemoryBytes(&total, pInfo->walTagSnapshotDataBytes)) walTagsCounted = false;
  taosRUnLockLatch(&pInfo->stateHistoryTagLock);
  if (!walTagsCounted || !stReaderAddMemoryBytes(&total, historyTagBytes)) return false;
  if (!widthsCounted || !stReaderAddMemoryBytes(&total, scanBytes) || !stReaderAddMemoryBytes(&total, roundBytes))
    return false;
  const SHashObj *hashes[] = {pInfo->streamTaskMap, pInfo->groupIdMap, pInfo->pTableMetaCacheTrigger,
                              pInfo->pTableMetaCacheCalc, pInfo->triggerTableSchemaMapVTable};
  const size_t simpleHashBytes[] = {uidHashTriggerBytes, uidHashCalcBytes};
  const SArray *arrays[] = {pInfo->tableList.pTableList, pInfo->vSetTableList.pTableList, pInfo->tsSchemas};
  const SSDataBlock *blocks[] = {pInfo->triggerResBlock, pInfo->triggerBlock, pInfo->calcResBlock,
                                 pInfo->calcBlock, pInfo->metaBlock, pInfo->tsBlock};

  for (size_t i = 0; i < sizeof(hashes) / sizeof(hashes[0]); ++i) {
    if (!stReaderAddMemoryBytes(&total, taosHashGetMemSize(hashes[i]))) return false;
  }
  for (size_t i = 0; i < sizeof(simpleHashBytes) / sizeof(simpleHashBytes[0]); ++i) {
    if (!stReaderAddMemoryBytes(&total, simpleHashBytes[i])) return false;
  }
  for (size_t i = 0; i < sizeof(arrays) / sizeof(arrays[0]); ++i) {
    if (!stReaderAddArrayMemory(&total, arrays[i])) return false;
  }
  for (size_t i = 0; i < sizeof(blocks) / sizeof(blocks[0]); ++i) {
    if (!stReaderAddBlockMemory(&total, blocks[i])) return false;
  }
  if (pInfo->vtbCache != NULL) {
    // The cache commit path replaces/frees these arrays and hashes under the
    // cache write latch, so the accounting must hold the shared latch too.
    // dbVgInfo is a borrowed hash written by the fetch path without the cache
    // latch; it is excluded here (the deep estimate does the same) instead of
    // reading its size concurrently.
    SStreamVTableInfoCache *pCache = pInfo->vtbCache;
    bool                    cacheCounted = stReaderAddMemoryBytes(&total, sizeof(*pCache));
    taosRLockLatch(&pCache->lock);
    cacheCounted = cacheCounted && stReaderAddArrayMemory(&total, pCache->reqColCids) &&
                   stReaderAddArrayMemory(&total, pCache->reqTagCids) &&
                   stReaderAddArrayMemory(&total, pCache->uidSlice) &&
                   stReaderAddMemoryBytes(&total, tSimpleHashGetMemSize(pCache->uid2Result));
    taosRUnLockLatch(&pCache->lock);
    if (!cacheCounted) return false;
  }
  *pBytes = total;
  return true;
}

// Refresh the deep vtable-cache estimate at most this often. Reader pulls can
// happen per input row for COUNT_WINDOW(1) streams, so rescanning a wide cache
// on every pull would defeat the low-overhead goal.
#define STREAM_READER_VTB_BYTES_SAMPLE_INTERVAL_US (60 * 1000000LL)

bool stReaderTaskGetVtbCacheMemoryEstimate(const SStreamReaderTask *pTask, int64_t *pBytes) {
  if (pTask == NULL || pTask->info == NULL || pBytes == NULL || pTask->triggerReader != 1 ||
      (pTask->task.flags & STREAM_FLAG_REF_EXT_SOURCE) != 0) {
    return false;
  }

  SStreamTriggerReaderInfo *pInfo = (SStreamTriggerReaderInfo *)pTask->info;
  SStreamVTableInfoCache   *pCache = pInfo->vtbCache;
  if (pCache == NULL) return false;

  int64_t nowUs = streamTaskGetMonotonicUs();
  // Hot path: the pull response calls this on every fetch. The sampler stores
  // the estimate before the timestamp, so a timestamp from the current window
  // means a complete estimate is visible. No lock is taken here.
  int64_t sampledAtUs = atomic_load_64(&pCache->bytesSampledAtUs);
  if (sampledAtUs != 0 && nowUs >= sampledAtUs &&
      nowUs - sampledAtUs < STREAM_READER_VTB_BYTES_SAMPLE_INTERVAL_US) {
    *pBytes = atomic_load_64(&pCache->bytesEstimate);
    return true;
  }

  // The shallow estimate adds only hash-table level memory (bucket arrays and
  // node headers). The resolved column/tag maps inside uid2Result dominate for
  // wide (500+ column) vstables. Results are owned by the hash without a
  // refcount, so they cannot be snapshotted and walked after dropping the
  // latch (a writer frees them); walk them under the shared latch instead,
  // which only conflicts with cache commits and runs at most once per
  // interval. dbVgInfo is a borrowed hash written by the fetch path without
  // this latch, so it is deliberately excluded from the estimate.
  int64_t total = 0;
  bool    ok = true;
  taosRLockLatch(&pCache->lock);
  ok = stReaderAddArrayMemory(&total, pCache->reqColCids) &&
       stReaderAddArrayMemory(&total, pCache->reqTagCids) &&
       stReaderAddArrayMemory(&total, pCache->uidSlice) &&
       stReaderAddMemoryBytes(&total, tSimpleHashGetMemSize(pCache->uid2Result));
  void   *iter = NULL;
  int32_t slot = 0;
  while (ok && (iter = tSimpleHashIterate(pCache->uid2Result, iter, &slot)) != NULL) {
    SVTableResolveResult **ppRes = (SVTableResolveResult **)iter;
    SVTableResolveResult  *pRes = ppRes != NULL ? *ppRes : NULL;
    if (pRes == NULL) continue;
    ok = stReaderAddMemoryBytes(&total, sizeof(*pRes)) &&
         stReaderAddMemoryBytes(&total, pRes->groupTableName != NULL ? (int64_t)strlen(pRes->groupTableName) + 1 : 0);
    if (!ok) break;
    if (pRes->colMap != NULL) {
      ok = stReaderAddMemoryBytes(&total, tSimpleHashGetMemSize(pRes->colMap));
      void   *colIter = NULL;
      int32_t colSlot = 0;
      while (ok && (colIter = tSimpleHashIterate(pRes->colMap, colIter, &colSlot)) != NULL) {
        SColResolveItem **ppItem = (SColResolveItem **)colIter;
        SColResolveItem  *pItem = ppItem != NULL ? *ppItem : NULL;
        if (pItem == NULL) continue;
        ok = stReaderAddMemoryBytes(&total, sizeof(*pItem)) &&
             stReaderAddMemoryBytes(&total, pItem->tagCondLen > 0 ? (int64_t)pItem->tagCondLen : 0);
      }
      if (!ok) break;
    }
    if (pRes->tagMap != NULL) {
      ok = stReaderAddMemoryBytes(&total, tSimpleHashGetMemSize(pRes->tagMap));
      void   *tagIter = NULL;
      int32_t tagSlot = 0;
      while (ok && (tagIter = tSimpleHashIterate(pRes->tagMap, tagIter, &tagSlot)) != NULL) {
        STagValue **ppTag = (STagValue **)tagIter;
        STagValue  *pTag = ppTag != NULL ? *ppTag : NULL;
        if (pTag == NULL) continue;
        ok = stReaderAddMemoryBytes(&total, sizeof(*pTag)) &&
             stReaderAddMemoryBytes(&total, pTag->nLen > 0 ? (int64_t)pTag->nLen : 0);
      }
      if (!ok) break;
    }
  }
  taosRUnLockLatch(&pCache->lock);
  if (!ok) return false;

  // Publish the estimate before the sample timestamp so the unlocked reader
  // above never observes a new timestamp with a stale value. atomic_load/store_64
  // are sequentially consistent on Linux (__ATOMIC_SEQ_CST in osAtomic.c); on
  // Windows they are plain aligned 64-bit accesses, where a reordered pair can
  // only yield a stale diagnostic byte count, never an unsafe read.
  atomic_store_64(&pCache->bytesEstimate, total);
  atomic_store_64(&pCache->bytesSampledAtUs, nowUs);

  *pBytes = total;
  return true;
}

// Average in-memory bytes attributed to one serialized SNode when estimating a
// cloned AST. SPhysiNode headers are ~80 bytes; column/target/function nodes add
// name and value payloads, so 192 is a deliberately conservative per-node figure.
#define STREAM_READER_AST_NODE_BYTES_EST 192

int64_t stReaderCountPlanJsonNodes(const char *pPlanJson) {
  if (pPlanJson == NULL) return 0;

  // nodeToJson() writes the node type under the "NodeType" key for every SNode,
  // including expression nodes and list elements, so counting that key counts
  // the nodes a decoded plan allocates. A string value that merely spells
  // NodeType is not followed by ':', so it is not miscounted.
  static const char kNodeTypeKey[] = "\"NodeType\"";
  int64_t           count = 0;
  const char       *p = pPlanJson;
  while ((p = strstr(p, kNodeTypeKey)) != NULL) {
    const char *q = p + sizeof(kNodeTypeKey) - 1;
    while (*q == ' ' || *q == '\t' || *q == '\r' || *q == '\n') ++q;
    if (*q == ':') ++count;
    p = q;
  }
  return count;
}

int64_t stReaderEstimateAstBytes(int64_t jsonBytes, int64_t nodeCount) {
  if (nodeCount <= 0 || jsonBytes < 0) return 0;
  if (nodeCount > INT64_MAX / STREAM_READER_AST_NODE_BYTES_EST) return INT64_MAX;
  int64_t nodeBytes = nodeCount * (int64_t)STREAM_READER_AST_NODE_BYTES_EST;
  // In-memory nodes add struct/list overhead on top of the string payload that
  // the serialized JSON already accounts for. This is an attribution estimate,
  // not an allocator reading.
  if (jsonBytes > INT64_MAX - nodeBytes) return INT64_MAX;
  return nodeBytes + jsonBytes;
}

int64_t stReaderPlanScanCols(const SSubplan *pAst) {
  if (pAst == NULL || pAst->pNode == NULL) return 0;
  ENodeType type = nodeType((SNode *)pAst->pNode);
  if (type != QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN && type != QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN) return 0;
  const STableScanPhysiNode *pScan = (const STableScanPhysiNode *)pAst->pNode;
  return (int64_t)LIST_LENGTH(pScan->scan.pScanCols);
}

static void stReaderPlanFootprintAddEx(SStreamReaderPlanFootprint *pTotal, const SSubplan *pAst,
                                       const char *pPlanJson, bool retainPlanString) {
  if (pTotal == NULL) return;

  int64_t jsonBytes = pPlanJson != NULL ? (int64_t)strlen(pPlanJson) + 1 : 0;
  if (retainPlanString && jsonBytes > 0 &&
      !stReaderAddMemoryBytes(&pTotal->planStringBytes, (size_t)jsonBytes)) {
    pTotal->planStringBytes = INT64_MAX;
  }
  int64_t nodes = stReaderCountPlanJsonNodes(pPlanJson);
  // The AST estimate covers the parsed node clones; the JSON string is only
  // part of the reader's memory when the reader actually retains it.
  int64_t bytes = stReaderEstimateAstBytes(retainPlanString ? jsonBytes : 0, nodes);
  if (!stReaderAddMemoryBytes(&pTotal->astNodeCount, (size_t)nodes)) pTotal->astNodeCount = INT64_MAX;
  if (!stReaderAddMemoryBytes(&pTotal->astBytesEstimate, (size_t)bytes)) pTotal->astBytesEstimate = INT64_MAX;
  if (!stReaderAddMemoryBytes(&pTotal->scanCols, (size_t)stReaderPlanScanCols(pAst))) pTotal->scanCols = INT64_MAX;
}

void stReaderPlanFootprintAdd(SStreamReaderPlanFootprint *pTotal, const SSubplan *pAst, const char *pPlanJson) {
  stReaderPlanFootprintAddEx(pTotal, pAst, pPlanJson, true);
}

static int32_t stReaderFormatOptionalI64(char* pBuffer, int32_t bufferSize, bool valid, int64_t value) {
  int32_t len = valid ? snprintf(pBuffer, bufferSize, "%" PRId64, value) : snprintf(pBuffer, bufferSize, "NA");
  return len < 0 || len >= bufferSize ? TSDB_CODE_OUT_OF_BUFFER : TSDB_CODE_SUCCESS;
}

static int32_t stReaderFormatOptionalMs(char* pBuffer, int32_t bufferSize, bool valid, double valueMs) {
  int32_t len = valid ? snprintf(pBuffer, bufferSize, "%.3f", valueMs) : snprintf(pBuffer, bufferSize, "NA");
  return len < 0 || len >= bufferSize ? TSDB_CODE_OUT_OF_BUFFER : TSDB_CODE_SUCCESS;
}

int32_t stReaderTaskLogStats(SStreamTask* pTask, const SStreamTaskPeriodSnapshot* pSnapshot) {
  if (pTask == NULL || pSnapshot == NULL || pTask->type != STREAM_READER_TASK ||
      pSnapshot->taskType != STREAM_READER_TASK || pSnapshot->statsWindowMs <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  const SStreamReaderPeriodStats*   pPeriod = &pSnapshot->period.reader;
  const SStreamReaderPeriodStats*   pCumulative = &pSnapshot->cumulative.reader;
  const SStreamReaderGaugeSnapshot* pGauges = &pSnapshot->readerGauges;
  char                              scanAvgMs[32] = {0};
  char                              scanMaxMs[32] = {0};
  char                              scanLifetimeMaxMs[32] = {0};
  char                              scanLifetimeMaxAt[32] = {0};
  char                              lastReturnedWalVer[32] = {0};
  char                              lastSuccessAt[32] = {0};
  char                              activeScanContexts[32] = {0};
  char                              tableCount[32] = {0};
  char                              cacheEntries[32] = {0};
  char                              shallowMemoryBytesEstimate[32] = {0};
  char                              planStringBytes[32] = {0};
  char                              planBytesEstimate[32] = {0};
  char                              astNodeCount[32] = {0};
  char                              scanCols[32] = {0};
  char                              vtbCacheBytesEstimate[32] = {0};
  const bool                        planValid = (pGauges->validMask & STREAM_READER_GAUGE_PLAN_FOOTPRINT) != 0;
  const bool                        vtbValid = (pGauges->validMask & STREAM_READER_GAUGE_VTB_CACHE) != 0;

  int32_t code = stReaderFormatOptionalMs(
      scanAvgMs, sizeof(scanAvgMs), pPeriod->scanDuration.samples > 0,
      pPeriod->scanDuration.samples > 0
          ? (double)pPeriod->scanDuration.totalUs / (double)pPeriod->scanDuration.samples / 1000.0
          : 0.0);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = stReaderFormatOptionalI64(
      shallowMemoryBytesEstimate, sizeof(shallowMemoryBytesEstimate),
      (pGauges->validMask & STREAM_READER_GAUGE_SHALLOW_MEMORY) != 0, pGauges->shallowMemoryBytesEstimate);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = stReaderFormatOptionalMs(scanMaxMs, sizeof(scanMaxMs), pPeriod->scanDuration.samples > 0,
                                  (double)pPeriod->scanDuration.maxUs / 1000.0);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = stReaderFormatOptionalMs(scanLifetimeMaxMs, sizeof(scanLifetimeMaxMs), pCumulative->scanDuration.samples > 0,
                                  (double)pCumulative->scanDuration.maxUs / 1000.0);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = stReaderFormatOptionalI64(scanLifetimeMaxAt, sizeof(scanLifetimeMaxAt), pCumulative->scanDuration.samples > 0,
                                   pCumulative->scanDuration.maxAtMs);
  if (code != TSDB_CODE_SUCCESS) return code;
  code =
      stReaderFormatOptionalI64(lastReturnedWalVer, sizeof(lastReturnedWalVer),
                                (pGauges->validMask & STREAM_READER_GAUGE_LAST_WAL) != 0, pGauges->lastReturnedWalVer);
  if (code != TSDB_CODE_SUCCESS) return code;
  code =
      stReaderFormatOptionalI64(lastSuccessAt, sizeof(lastSuccessAt),
                                (pGauges->validMask & STREAM_READER_GAUGE_LAST_SUCCESS) != 0, pGauges->lastSuccessAtMs);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = stReaderFormatOptionalI64(activeScanContexts, sizeof(activeScanContexts),
                                   (pGauges->validMask & STREAM_READER_GAUGE_ACTIVE_CONTEXTS) != 0,
                                   pGauges->activeScanContexts);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = stReaderFormatOptionalI64(tableCount, sizeof(tableCount),
                                   (pGauges->validMask & STREAM_READER_GAUGE_TABLE_COUNT) != 0, pGauges->tableCount);
  if (code != TSDB_CODE_SUCCESS) return code;
  code =
      stReaderFormatOptionalI64(cacheEntries, sizeof(cacheEntries),
                                (pGauges->validMask & STREAM_READER_GAUGE_CACHE_ENTRIES) != 0, pGauges->cacheEntries);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = stReaderFormatOptionalI64(planStringBytes, sizeof(planStringBytes), planValid, pGauges->planStringBytes);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = stReaderFormatOptionalI64(planBytesEstimate, sizeof(planBytesEstimate), planValid,
                                   pGauges->planBytesEstimate);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = stReaderFormatOptionalI64(astNodeCount, sizeof(astNodeCount), planValid, pGauges->astNodeCount);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = stReaderFormatOptionalI64(scanCols, sizeof(scanCols), planValid, pGauges->scanCols);
  if (code != TSDB_CODE_SUCCESS) return code;
  code = stReaderFormatOptionalI64(vtbCacheBytesEstimate, sizeof(vtbCacheBytesEstimate), vtbValid,
                                   pGauges->vtbCacheBytesEstimate);
  if (code != TSDB_CODE_SUCCESS) return code;

  const double rowsPerSec = (double)pPeriod->dataRows * 1000.0 / (double)pSnapshot->statsWindowMs;
  const double blocksPerSec = (double)pPeriod->dataBlocks * 1000.0 / (double)pSnapshot->statsWindowMs;
  const char*  pStatus = pTask->status >= STREAM_STATUS_UNDEPLOYED && pTask->status <= STREAM_STATUS_DROPPING
                             ? gStreamStatusStr[pTask->status]
                             : "Unknown";
  char         line[STREAM_READER_PERIOD_LOG_BUFFER_SIZE] = {0};
  int32_t      len = snprintf(line, sizeof(line), STREAM_READER_PERIOD_LOG_FORMAT, pTask->streamId, pTask->taskId,
                              pTask->seriousId, pTask->nodeId, pStatus, pSnapshot->statsStartAtMs, pSnapshot->uptimeMs,
                              pSnapshot->statsWindowMs, pPeriod->pullCount, pPeriod->successCount, pPeriod->noDataCount,
                              pPeriod->noContextCount, pPeriod->failureCount, pPeriod->dataRows, pPeriod->dataBlocks,
                              rowsPerSec, blocksPerSec, pPeriod->scanDuration.samples, scanAvgMs, scanMaxMs,
                              scanLifetimeMaxMs, scanLifetimeMaxAt, lastReturnedWalVer, lastSuccessAt, activeScanContexts,
                              tableCount, cacheEntries, shallowMemoryBytesEstimate, planStringBytes, planBytesEstimate,
                              astNodeCount, scanCols, vtbCacheBytesEstimate, pSnapshot->statsOverflow ? "true" : "false");
  if (len < 0 || len >= sizeof(line)) return TSDB_CODE_OUT_OF_BUFFER;

  ST_TASK_DLOG("%s", line);
  return TSDB_CODE_SUCCESS;
}

static const SStreamContextPolicyEntry* stFindReaderContextPolicyEntry(const SStreamContextPolicy* pPolicy, int64_t gid,
                                                                       int32_t paramIndex) {
  int32_t low = 0;
  int32_t high = taosArrayGetSize(pPolicy == NULL ? NULL : pPolicy->pEntries) - 1;
  while (low <= high) {
    const int32_t                    mid = low + (high - low) / 2;
    const SStreamContextPolicyEntry* pEntry = taosArrayGet(pPolicy->pEntries, mid);
    if (pEntry == NULL) return NULL;
    if (pEntry->gid == gid && pEntry->paramIndex == paramIndex) return pEntry;
    if (pEntry->gid < gid || (pEntry->gid == gid && pEntry->paramIndex < paramIndex)) {
      low = mid + 1;
    } else {
      high = mid - 1;
    }
  }
  return NULL;
}

typedef struct {
  int32_t layerIndex;
  int8_t  triggerType;
  int8_t  reserved[3];
  TSKEY   openingTs;
  int64_t nativeDiscriminator;
} SStreamReaderLineageScopeKey;

typedef struct {
  int64_t                      gid;
  int32_t                      scopeCount;
  int32_t                      reserved;
  SStreamReaderLineageScopeKey scopes[STREAM_WINDOW_MAX_LAYERS - 1];
} SStreamReaderLineageKey;

typedef struct {
  int32_t vgId;
  int32_t readInfoIndex;
} SStreamReaderReadKey;

struct SStreamReaderCalcProjection {
  const SStreamRuntimeFuncInfo* pSource;
  int32_t                       actualNodeId;
  SSHashObj*                    pLineageParams;
  SSHashObj*                    pReadBindings;
  SSHashObj*                    pAncestorGids;
};

static int32_t stMakeReaderLineageKey(int64_t gid, const SWindowLineage* pLineage, SStreamReaderLineageKey* pKey) {
  if (pKey == NULL) return TSDB_CODE_INVALID_PARA;
  memset(pKey, 0, sizeof(*pKey));
  pKey->gid = gid;
  pKey->scopeCount = taosArrayGetSize(pLineage == NULL ? NULL : pLineage->pScopes);
  if (pKey->scopeCount <= 0 || pKey->scopeCount >= STREAM_WINDOW_MAX_LAYERS) return TSDB_CODE_INVALID_PARA;
  for (int32_t i = 0; i < pKey->scopeCount; ++i) {
    const SScopeInstanceId* pScope = taosArrayGet(pLineage->pScopes, i);
    if (pScope == NULL) return TSDB_CODE_INVALID_PARA;
    pKey->scopes[i].layerIndex = pScope->layerIndex;
    pKey->scopes[i].triggerType = pScope->triggerType;
    pKey->scopes[i].openingTs = pScope->openingTs;
    pKey->scopes[i].nativeDiscriminator = pScope->nativeDiscriminator;
  }
  return TSDB_CODE_SUCCESS;
}

void stDestroyReaderCalcProjection(SStreamReaderCalcProjection** ppProjection) {
  if (ppProjection == NULL || *ppProjection == NULL) return;
  SStreamReaderCalcProjection* pProjection = *ppProjection;
  tSimpleHashCleanup(pProjection->pLineageParams);
  tSimpleHashCleanup(pProjection->pReadBindings);
  tSimpleHashCleanup(pProjection->pAncestorGids);
  taosMemoryFreeClear(*ppProjection);
}

int32_t stPrepareReaderCalcProjection(const SStreamRuntimeFuncInfo* pSource, int32_t actualNodeId,
                                      SStreamReaderCalcProjection** ppProjection) {
  if (pSource == NULL || ppProjection == NULL || actualNodeId <= 0 || !pSource->isMultiGroupCalc ||
      taosArrayGetSize(pSource->curGrpRead) <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppProjection = NULL;
  const bool sourceHasContext = pSource->pContextPolicy != NULL || pSource->pAncestorContext != NULL;
  int32_t    code = tAdmitStreamContext(pSource->pContextPolicy, pSource->pAncestorContext, sourceHasContext);
  if (code != TSDB_CODE_SUCCESS) return code;

  SStreamReaderCalcProjection* pProjection = taosMemoryCalloc(1, sizeof(*pProjection));
  if (pProjection == NULL) return terrno;
  pProjection->pSource = pSource;
  pProjection->actualNodeId = actualNodeId;
  const int32_t paramCount =
      taosArrayGetSize(pSource->pAncestorContext == NULL ? NULL : pSource->pAncestorContext->pParamContexts);
  const int32_t bindingCount =
      taosArrayGetSize(pSource->pAncestorContext == NULL ? NULL : pSource->pAncestorContext->pReadScopeBindings);
  pProjection->pLineageParams = tSimpleHashInit(TMAX(paramCount, 1), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  pProjection->pReadBindings =
      tSimpleHashInit(TMAX(bindingCount, 1), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  pProjection->pAncestorGids = tSimpleHashInit(TMAX(paramCount, 1), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  if (pProjection->pLineageParams == NULL || pProjection->pReadBindings == NULL || pProjection->pAncestorGids == NULL) {
    code = terrno;
    goto _exit;
  }

  for (int32_t i = 0; i < taosArrayGetSize(pSource->pContextPolicy == NULL ? NULL : pSource->pContextPolicy->pEntries);
       ++i) {
    const SStreamContextPolicyEntry* pEntry = taosArrayGet(pSource->pContextPolicy->pEntries, i);
    if (pEntry->contextPolicy != STREAM_CONTEXT_POLICY_ANCESTOR) continue;
    const bool present = true;
    code = tSimpleHashPut(pProjection->pAncestorGids, &pEntry->gid, sizeof(pEntry->gid), &present, sizeof(present));
    if (code != TSDB_CODE_SUCCESS && code != TSDB_CODE_DUP_KEY) goto _exit;
  }

  for (int32_t i = 0; i < paramCount; ++i) {
    const SStreamAncestorParamContext* pParam = taosArrayGet(pSource->pAncestorContext->pParamContexts, i);
    SStreamReaderLineageKey            key = {0};
    code = stMakeReaderLineageKey(pParam->leafIdentity.gid, &pParam->leafIdentity.lineage, &key);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
    int32_t* pCurrent = tSimpleHashGet(pProjection->pLineageParams, &key, sizeof(key));
    if (pCurrent == NULL) {
      code = tSimpleHashPut(pProjection->pLineageParams, &key, sizeof(key), &i, sizeof(i));
      if (code != TSDB_CODE_SUCCESS) goto _exit;
    } else {
      const SStreamAncestorParamContext* pExisting = taosArrayGet(pSource->pAncestorContext->pParamContexts, *pCurrent);
      if (pExisting == NULL) {
        code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
      if (pParam->paramIndex < pExisting->paramIndex) *pCurrent = i;
    }
  }

  for (int32_t i = 0; i < bindingCount; ++i) {
    const SStreamReadScopeBinding* pBinding = taosArrayGet(pSource->pAncestorContext->pReadScopeBindings, i);
    SStreamReaderReadKey           key = {.vgId = pBinding->vgId, .readInfoIndex = pBinding->readInfoIndex};
    code = tSimpleHashPut(pProjection->pReadBindings, &key, sizeof(key), &i, sizeof(i));
    if (code != TSDB_CODE_SUCCESS) goto _exit;
  }

  *ppProjection = pProjection;
  return TSDB_CODE_SUCCESS;

_exit:
  stDestroyReaderCalcProjection(&pProjection);
  return code;
}

static int32_t stCloneReaderProjectedContext(const SStreamAncestorParamContext* pParam,
                                             const SStreamReadScopeBinding*     pBinding,
                                             SStreamAncestorContext**           ppProjected) {
  SStreamAncestorContext selected = {0};
  selected.pParamContexts = taosArrayInit(1, sizeof(SStreamAncestorParamContext));
  selected.pReadScopeBindings = taosArrayInit(1, sizeof(SStreamReadScopeBinding));
  if (selected.pParamContexts == NULL || selected.pReadScopeBindings == NULL) {
    taosArrayDestroy(selected.pParamContexts);
    taosArrayDestroy(selected.pReadScopeBindings);
    return terrno;
  }
  SStreamAncestorParamContext projectedParam = *pParam;
  projectedParam.paramIndex = 0;
  int32_t code = TSDB_CODE_SUCCESS;
  if (taosArrayPush(selected.pParamContexts, &projectedParam) == NULL ||
      taosArrayPush(selected.pReadScopeBindings, pBinding) == NULL) {
    code = terrno;
  } else {
    code = tCloneStreamAncestorContext(&selected, ppProjected);
  }
  taosArrayDestroy(selected.pParamContexts);
  taosArrayDestroy(selected.pReadScopeBindings);
  return code;
}

int32_t stProjectPreparedReaderCalcContext(const SStreamReaderCalcProjection* pProjection, int32_t readInfoIndex,
                                           SStreamRuntimeFuncInfo* pTarget) {
  if (pProjection == NULL || pTarget == NULL || readInfoIndex < 0 ||
      taosArrayGetSize(pTarget->pStreamPesudoFuncVals) != 1) {
    return TSDB_CODE_INVALID_PARA;
  }
  const SStreamRuntimeFuncInfo* pSource = pProjection->pSource;
  const SSTriggerGroupReadInfo* pReadInfo = taosArrayGet(pSource->curGrpRead, readInfoIndex);
  if (pReadInfo == NULL) return TSDB_CODE_INVALID_PARA;

  SStreamReaderReadKey readKey = {.vgId = pProjection->actualNodeId, .readInfoIndex = readInfoIndex};
  const int32_t*       pBindingIndex = tSimpleHashGet(pProjection->pReadBindings, &readKey, sizeof(readKey));
  const bool hasAncestor = tSimpleHashGet(pProjection->pAncestorGids, &pReadInfo->gid, sizeof(pReadInfo->gid)) != NULL;
  if (pBindingIndex == NULL && hasAncestor) return TSDB_CODE_INVALID_PARA;

  const SStreamContextPolicyEntry* pSourceEntry = NULL;
  SStreamAncestorContext*          pProjectedContext = NULL;
  int32_t                          code = TSDB_CODE_SUCCESS;
  if (pBindingIndex != NULL) {
    const SStreamReadScopeBinding* pBinding =
        taosArrayGet(pSource->pAncestorContext->pReadScopeBindings, *pBindingIndex);
    if (pBinding == NULL || pBinding->scope.gid != pReadInfo->gid) return TSDB_CODE_INVALID_PARA;
    SStreamReaderLineageKey lineageKey = {0};
    code = stMakeReaderLineageKey(pBinding->scope.gid, &pBinding->scope.lineage, &lineageKey);
    if (code != TSDB_CODE_SUCCESS) return code;
    const int32_t* pParamIndex = tSimpleHashGet(pProjection->pLineageParams, &lineageKey, sizeof(lineageKey));
    const SStreamAncestorParamContext* pParam =
        pParamIndex == NULL ? NULL : taosArrayGet(pSource->pAncestorContext->pParamContexts, *pParamIndex);
    if (pParam == NULL) return TSDB_CODE_INVALID_PARA;
    pSourceEntry = stFindReaderContextPolicyEntry(pSource->pContextPolicy, pReadInfo->gid, pParam->paramIndex);
    if (pSourceEntry == NULL || pSourceEntry->contextPolicy != STREAM_CONTEXT_POLICY_ANCESTOR) {
      return TSDB_CODE_INVALID_PARA;
    }
    code = stCloneReaderProjectedContext(pParam, pBinding, &pProjectedContext);
    if (code != TSDB_CODE_SUCCESS) return code;
  }

  SStreamContextPolicy* pProjectedPolicy = NULL;
  if (pSourceEntry != NULL) {
    pProjectedPolicy = taosMemoryCalloc(1, sizeof(*pProjectedPolicy));
    if (pProjectedPolicy == NULL) {
      code = terrno;
      goto _exit;
    }
    pProjectedPolicy->pEntries = taosArrayInit(1, sizeof(SStreamContextPolicyEntry));
    if (pProjectedPolicy->pEntries == NULL) {
      code = terrno;
      goto _exit;
    }
    SStreamContextPolicyEntry projectedEntry = *pSourceEntry;
    projectedEntry.paramIndex = 0;
    if (taosArrayPush(pProjectedPolicy->pEntries, &projectedEntry) == NULL) {
      code = terrno;
      goto _exit;
    }
    code = tAdmitStreamContext(pProjectedPolicy, pProjectedContext, true);
    if (code != TSDB_CODE_SUCCESS) goto _exit;
  }

  tDestroyStreamContextPolicy(&pTarget->pContextPolicy);
  tDestroyStreamAncestorContext(&pTarget->pAncestorContext);
  pTarget->isMultiGroupCalc = false;
  pTarget->groupId = pReadInfo->gid;
  pTarget->curIdx = 0;
  pTarget->addOptions = pSource->addOptions;
  pTarget->pContextPolicy = pProjectedPolicy;
  pProjectedPolicy = NULL;
  pTarget->pAncestorContext = pProjectedContext;
  pProjectedContext = NULL;

_exit:
  tDestroyStreamContextPolicy(&pProjectedPolicy);
  tDestroyStreamAncestorContext(&pProjectedContext);
  return code;
}

int32_t stProjectReaderCalcContext(const SStreamRuntimeFuncInfo* pSource, int32_t actualNodeId, int32_t readInfoIndex,
                                   int32_t sourceParamIndex, SStreamRuntimeFuncInfo* pTarget) {
  if (pSource == NULL || pTarget == NULL || taosArrayGetSize(pTarget->pStreamPesudoFuncVals) != 1) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (pSource->isMultiGroupCalc) {
    if (sourceParamIndex >= 0) return TSDB_CODE_INVALID_PARA;
    SStreamReaderCalcProjection* pProjection = NULL;
    int32_t                      code = stPrepareReaderCalcProjection(pSource, actualNodeId, &pProjection);
    if (code == TSDB_CODE_SUCCESS) {
      code = stProjectPreparedReaderCalcContext(pProjection, readInfoIndex, pTarget);
    }
    stDestroyReaderCalcProjection(&pProjection);
    return code;
  }

  const bool sourceHasContext = pSource->pContextPolicy != NULL || pSource->pAncestorContext != NULL;
  int32_t    code = tAdmitStreamContext(pSource->pContextPolicy, pSource->pAncestorContext, sourceHasContext);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  int64_t                          gid = pSource->groupId;
  const SStreamContextPolicyEntry* pSourceEntry = NULL;
  SStreamAncestorContext*          pProjectedContext = NULL;
  if (!pSource->isMultiGroupCalc) {
    if (readInfoIndex >= 0 || sourceParamIndex < 0 ||
        sourceParamIndex >= taosArrayGetSize(pSource->pStreamPesudoFuncVals)) {
      return TSDB_CODE_INVALID_PARA;
    }
    if (pSource->pContextPolicy != NULL) {
      pSourceEntry = stFindReaderContextPolicyEntry(pSource->pContextPolicy, gid, sourceParamIndex);
      if (pSourceEntry == NULL) {
        return TSDB_CODE_INVALID_PARA;
      }
      if (pSourceEntry->contextPolicy == STREAM_CONTEXT_POLICY_ANCESTOR) {
        code = tProjectStreamAncestorContext(pSource->pAncestorContext, gid, sourceParamIndex, 0, &pProjectedContext);
        if (code != TSDB_CODE_SUCCESS) {
          return code;
        }
      }
    }
  }

  SStreamContextPolicy* pProjectedPolicy = NULL;
  if (pSourceEntry != NULL) {
    pProjectedPolicy = taosMemoryCalloc(1, sizeof(*pProjectedPolicy));
    if (pProjectedPolicy == NULL) {
      code = terrno;
      goto _exit;
    }
    pProjectedPolicy->pEntries = taosArrayInit(1, sizeof(SStreamContextPolicyEntry));
    if (pProjectedPolicy->pEntries == NULL) {
      code = terrno;
      goto _exit;
    }
    SStreamContextPolicyEntry projectedEntry = *pSourceEntry;
    projectedEntry.paramIndex = 0;
    if (taosArrayPush(pProjectedPolicy->pEntries, &projectedEntry) == NULL) {
      code = terrno;
      goto _exit;
    }
    code = tAdmitStreamContext(pProjectedPolicy, pProjectedContext, true);
    if (code != TSDB_CODE_SUCCESS) {
      goto _exit;
    }
  }

  tDestroyStreamContextPolicy(&pTarget->pContextPolicy);
  tDestroyStreamAncestorContext(&pTarget->pAncestorContext);
  pTarget->isMultiGroupCalc = false;
  pTarget->groupId = gid;
  pTarget->curIdx = 0;
  pTarget->addOptions = pSource->addOptions;
  pTarget->pContextPolicy = pProjectedPolicy;
  pProjectedPolicy = NULL;
  pTarget->pAncestorContext = pProjectedContext;
  pProjectedContext = NULL;

_exit:
  tDestroyStreamContextPolicy(&pProjectedPolicy);
  tDestroyStreamAncestorContext(&pProjectedContext);
  return code;
}

int32_t stValidateNodeGroupReadBindings(const SStreamRuntimeFuncInfo* pSource, int32_t actualNodeId) {
  if (pSource == NULL || actualNodeId <= 0 || !pSource->isMultiGroupCalc ||
      taosArrayGetSize(pSource->curGrpRead) <= 0 || pSource->pGroupCalcInfos == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  const bool sourceHasContext = pSource->pContextPolicy != NULL || pSource->pAncestorContext != NULL;
  int32_t    code = tAdmitStreamContext(pSource->pContextPolicy, pSource->pAncestorContext, sourceHasContext);
  if (code != TSDB_CODE_SUCCESS) return code;

  SSHashObj*                    pBorrowedNodeReads = NULL;
  SSHashObj*                    pAncestorGids = NULL;
  SSHashObj*                    pGroupReadInfos = pSource->pGroupReadInfos;
  SArray*                       pNodeBindings = NULL;
  SStreamAncestorContext        nodeContext = {0};
  const SStreamAncestorContext* pValidationContext = pSource->pAncestorContext;
  if (pGroupReadInfos == NULL) {
    pBorrowedNodeReads = tSimpleHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT));
    if (pBorrowedNodeReads == NULL) return terrno;
    code = tSimpleHashPut(pBorrowedNodeReads, &actualNodeId, sizeof(actualNodeId), &pSource->curGrpRead, POINTER_BYTES);
    if (code != TSDB_CODE_SUCCESS) {
      tSimpleHashCleanup(pBorrowedNodeReads);
      return code;
    }
    pGroupReadInfos = pBorrowedNodeReads;
    if (pSource->pAncestorContext != NULL) {
      nodeContext = *pSource->pAncestorContext;
      nodeContext.pParamIndex = NULL;
      const int32_t bindingCount = taosArrayGetSize(pSource->pAncestorContext->pReadScopeBindings);
      pNodeBindings = taosArrayInit(bindingCount, sizeof(SStreamReadScopeBinding));
      if (pNodeBindings == NULL) {
        code = terrno;
        goto _exit;
      }
      for (int32_t i = 0; i < bindingCount; ++i) {
        const SStreamReadScopeBinding* pBinding = taosArrayGet(pSource->pAncestorContext->pReadScopeBindings, i);
        if (pBinding != NULL && pBinding->vgId == actualNodeId && taosArrayPush(pNodeBindings, pBinding) == NULL) {
          code = terrno;
          goto _exit;
        }
      }
      nodeContext.pReadScopeBindings = pNodeBindings;
      pValidationContext = &nodeContext;
      if (taosArrayGetSize(pNodeBindings) == 0) {
        const int32_t policyCount = taosArrayGetSize(pSource->pContextPolicy->pEntries);
        pAncestorGids = tSimpleHashInit(policyCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
        if (pAncestorGids == NULL) {
          code = terrno;
          goto _exit;
        }
        const bool present = true;
        for (int32_t i = 0; i < policyCount; ++i) {
          const SStreamContextPolicyEntry* pEntry = taosArrayGet(pSource->pContextPolicy->pEntries, i);
          if (pEntry != NULL && pEntry->contextPolicy == STREAM_CONTEXT_POLICY_ANCESTOR &&
              tSimpleHashGet(pAncestorGids, &pEntry->gid, sizeof(pEntry->gid)) == NULL) {
            code = tSimpleHashPut(pAncestorGids, &pEntry->gid, sizeof(pEntry->gid), &present, sizeof(present));
            if (code != TSDB_CODE_SUCCESS) goto _exit;
          }
        }
        for (int32_t i = 0; i < taosArrayGetSize(pSource->curGrpRead); ++i) {
          const SSTriggerGroupReadInfo* pRead = taosArrayGet(pSource->curGrpRead, i);
          if (pRead != NULL && tSimpleHashGet(pAncestorGids, &pRead->gid, sizeof(pRead->gid)) != NULL) {
            code = TSDB_CODE_INVALID_PARA;
            goto _exit;
          }
        }
      }
    }
  }

  if (pGroupReadInfos != NULL) {
    SSTriggerCalcRequest request = {
        .isMultiGroupCalc = 1,
        .pGroupCalcInfos = pSource->pGroupCalcInfos,
        .pGroupReadInfos = pGroupReadInfos,
        .pContextPolicy = pSource->pContextPolicy,
        .pAncestorContext = (SStreamAncestorContext*)pValidationContext,
    };
    code = tValidateSTriggerCalcRequest(&request);
    if (code != TSDB_CODE_SUCCESS) goto _exit;

    if (pSource->pGroupReadInfos == NULL) {
      code = TSDB_CODE_SUCCESS;
      goto _exit;
    }
    if (pSource->curNodeId != actualNodeId) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
    SArray** ppNodeReads = tSimpleHashGet(pSource->pGroupReadInfos, &actualNodeId, sizeof(actualNodeId));
    if (ppNodeReads == NULL || *ppNodeReads == NULL ||
        taosArrayGetSize(*ppNodeReads) != taosArrayGetSize(pSource->curGrpRead)) {
      code = TSDB_CODE_INVALID_PARA;
      goto _exit;
    }
    for (int32_t readInfoIndex = 0; readInfoIndex < taosArrayGetSize(pSource->curGrpRead); ++readInfoIndex) {
      const SSTriggerGroupReadInfo* pRead = taosArrayGet(pSource->curGrpRead, readInfoIndex);
      const SSTriggerGroupReadInfo* pSourceRead = taosArrayGet(*ppNodeReads, readInfoIndex);
      if (pRead == NULL || pSourceRead == NULL || pSourceRead->gid != pRead->gid ||
          !tEqualSTriggerCalcParamValues(&pSourceRead->firstParam, &pRead->firstParam) ||
          !tEqualSTriggerCalcParamValues(&pSourceRead->lastParam, &pRead->lastParam)) {
        code = TSDB_CODE_INVALID_PARA;
        goto _exit;
      }
    }
    code = TSDB_CODE_SUCCESS;
    goto _exit;
  }

_exit:
  tSimpleHashCleanup(pAncestorGids);
  taosArrayDestroy(pNodeBindings);
  tSimpleHashCleanup(pBorrowedNodeReads);
  return code;
}

static void freeUidMapElementList(void* pData) {
  if (pData == NULL) return;
  SArray* elements = *(SArray**)pData;
  taosArrayDestroy(elements);
}

void qStreamDestroyTableInfo(StreamTableListInfo* pTableListInfo) { 
  if (pTableListInfo == NULL) return;
  taosArrayDestroyP(pTableListInfo->pTableList, taosMemFree);
  pTableListInfo->pTableList = NULL;
  taosHashCancelIterate(pTableListInfo->gIdMap, pTableListInfo->pIter);
  taosHashCleanup(pTableListInfo->gIdMap);
  stDebug("release gIdMap:%p", pTableListInfo->gIdMap);
  pTableListInfo->pIter = NULL;
  pTableListInfo->gIdMap = NULL;
  taosHashCleanup(pTableListInfo->historyGIdMap);
  pTableListInfo->historyGIdMap = NULL;
  taosHashCleanup(pTableListInfo->uIdMap);
  pTableListInfo->uIdMap = NULL;
  taosHashCleanup(pTableListInfo->partitionInputs);
  pTableListInfo->partitionInputs = NULL;
  taosHashCleanup(pTableListInfo->rollupPaths);
  pTableListInfo->rollupPaths = NULL;
  pTableListInfo->uIdMapMode = UIDMAP_SINGLE;
}

void qStreamClearTableInfo(StreamTableListInfo* pTableListInfo){
  if (pTableListInfo->pTableList) {
    taosArrayClearP(pTableListInfo->pTableList, taosMemFree);
  }

  if (pTableListInfo->gIdMap) {
    taosHashCancelIterate(pTableListInfo->gIdMap, pTableListInfo->pIter);
    taosHashClear(pTableListInfo->gIdMap);
    pTableListInfo->pIter = NULL;
  }

  if (pTableListInfo->uIdMap) {
    taosHashClear(pTableListInfo->uIdMap);
  }
  taosHashClear(pTableListInfo->historyGIdMap);
  taosHashClear(pTableListInfo->partitionInputs);
  taosHashClear(pTableListInfo->rollupPaths);
}

static int32_t removeList(SHashObj* idMap, SStreamTableKeyInfo* table, uint64_t key){
  int32_t code = 0;
  int32_t lino = 0;
  SStreamTableList* list = taosHashGet(idMap, &key, LONG_BYTES);
  if (list == NULL) {
    stError("stream reader remove table list failed, groupId does not exist, key:%"PRIu64, key);
    code = TSDB_CODE_NOT_FOUND;
    goto end;
  } 
  if (list->head == table && list->tail == table) {
    // only one element
    list->head = NULL;
    list->tail = NULL;
    list->size = 0;
    code = taosHashRemove(idMap, &key, LONG_BYTES);
    if (code != 0) {
      stError("stream reader remove table list failed, remove groupId failed, key:%"PRIu64, key);
      goto end;
    }
  } else if (list->head == table) {
    // first element
    list->head = table->next;
    list->head->prev = NULL;
    list->size -= 1;
  } else if (list->tail == table) {
    // last element
    list->tail = table->prev;
    list->tail->next = NULL;
    list->size -= 1;
  } else {
    // middle element
    table->prev->next = table->next;
    table->next->prev = table->prev;
    list->size -= 1;
  }
end:
  return code;
}

static int32_t addList(SHashObj* idMap, SStreamTableKeyInfo* table, uint64_t key){
  int32_t code = 0;
  int32_t lino = 0;

  SStreamTableList* list = taosHashGet(idMap, &key, LONG_BYTES);
  if (list == NULL) {
    SStreamTableList tmp  = {.head = table, .tail = table, .size = 1};
    STREAM_CHECK_RET_GOTO(taosHashPut(idMap, &key, LONG_BYTES, &tmp, sizeof(SStreamTableList)));
  } else {
    list->tail->next = table;
    table->prev = list->tail;
    list->tail = table;
    list->size += 1;
  }

end:
  return code;
}

int32_t initStreamTableListInfo(StreamTableListInfo* pTableListInfo, EUidMapMode uIdMapMode) {
  int32_t                   code = 0;
  int32_t                   lino = 0;
  if (pTableListInfo->uIdMap != NULL) {
    STREAM_CHECK_CONDITION_GOTO(pTableListInfo->uIdMapMode != uIdMapMode, TSDB_CODE_INVALID_PARA);
  } else {
    pTableListInfo->uIdMapMode = uIdMapMode;
  }

  if (pTableListInfo->pTableList == NULL) {
    pTableListInfo->pTableList = taosArrayInit(4, POINTER_BYTES);
    STREAM_CHECK_NULL_GOTO(pTableListInfo->pTableList, terrno);
  }
  if (pTableListInfo->gIdMap == NULL) {
    pTableListInfo->gIdMap = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_ENTRY_LOCK);
    STREAM_CHECK_NULL_GOTO(pTableListInfo->gIdMap, terrno);
  }
  if (pTableListInfo->uIdMap == NULL) {
    pTableListInfo->uIdMap = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_ENTRY_LOCK);
    STREAM_CHECK_NULL_GOTO(pTableListInfo->uIdMap, terrno);
    if (pTableListInfo->uIdMapMode == UIDMAP_MULTI) {
      taosHashSetFreeFp(pTableListInfo->uIdMap, freeUidMapElementList);
    }
  }
end:
  return code;
}

static int32_t addHistoryTable(SHashObj* groups, SStreamTableKeyInfo* table) {
  table->historyNext = NULL;
  SStreamTableList* history = taosHashGet(groups, &table->groupId, LONG_BYTES);
  if (history == NULL) {
    SStreamTableList initial = {.head = table, .tail = table, .size = 1};
    return taosHashPut(groups, &table->groupId, LONG_BYTES, &initial, sizeof(initial));
  }
  history->tail->historyNext = table;
  history->tail = table;
  ++history->size;
  return TSDB_CODE_SUCCESS;
}

int32_t  qStreamSetTableList(StreamTableListInfo* pTableListInfo, int64_t uid, uint64_t gid){
  int32_t code = 0;
  int32_t lino = 0;

  stDebug("stream reader set table list, uid:%"PRIu64", gid:%"PRIu64, uid, gid);
  STREAM_CHECK_RET_GOTO(initStreamTableListInfo(pTableListInfo, pTableListInfo->uIdMapMode));
  SStreamTableKeyInfo* keyInfo = taosMemoryCalloc(1, sizeof(SStreamTableKeyInfo));
  STREAM_CHECK_NULL_GOTO(keyInfo, terrno);
  *keyInfo = (SStreamTableKeyInfo){.uid = uid, .groupId = gid, .markedDeleted = false, .prev = NULL, .next = NULL};
  if (taosArrayPush(pTableListInfo->pTableList, &keyInfo) == NULL) {
    taosMemoryFreeClear(keyInfo);
    code = terrno;
    goto end;
  }

  STREAM_CHECK_RET_GOTO(addList(pTableListInfo->gIdMap, keyInfo, gid));
  if (pTableListInfo->historyGIdMap != NULL)
    STREAM_CHECK_RET_GOTO(addHistoryTable(pTableListInfo->historyGIdMap, keyInfo));

  SStreamTableMapElement element = {.table = keyInfo, .index = taosArrayGetSize(pTableListInfo->pTableList) - 1};
  if (pTableListInfo->uIdMapMode == UIDMAP_MULTI) {
    SArray** pElements = taosHashGet(pTableListInfo->uIdMap, &uid, LONG_BYTES);
    if (pElements == NULL) {
      SArray* elements = taosArrayInit(1, sizeof(SStreamTableMapElement));
      STREAM_CHECK_NULL_GOTO(elements, terrno);
      if (taosArrayPush(elements, &element) == NULL) {
        code = terrno;
        taosArrayDestroy(elements);
        goto end;
      }
      STREAM_CHECK_RET_GOTO(taosHashPut(pTableListInfo->uIdMap, &uid, LONG_BYTES, &elements, sizeof(elements)));
    } else {
      STREAM_CHECK_NULL_GOTO(taosArrayPush(*pElements, &element), terrno);
    }
  } else {
    STREAM_CHECK_RET_GOTO(taosHashPut(pTableListInfo->uIdMap, &uid, LONG_BYTES, &element, sizeof(element)));
  }

end:
  return code;
}

// A skipped or previously retired child may have no live registration.
int32_t qStreamRemoveRegisteredUid(SHashObj* registry, int64_t uid) {
  if (taosHashGetSize(registry) == 0) return TSDB_CODE_SUCCESS;
  int32_t code = taosHashRemove(registry, &uid, sizeof(uid));
  return code == TSDB_CODE_NOT_FOUND ? TSDB_CODE_SUCCESS : code;
}

int32_t qStreamRemoveTableListAtVersion(StreamTableListInfo* pTableListInfo, int64_t uid, int64_t version) {
  int32_t code = 0;
  int32_t lino = 0;

  STREAM_CHECK_NULL_GOTO(pTableListInfo->pTableList, terrno);
  STREAM_CHECK_NULL_GOTO(pTableListInfo->gIdMap, terrno);
  STREAM_CHECK_NULL_GOTO(pTableListInfo->uIdMap, terrno);
  if (pTableListInfo->uIdMapMode == UIDMAP_MULTI) {
    SArray** pElements = taosHashGet(pTableListInfo->uIdMap, &uid, LONG_BYTES);
    if (pElements == NULL) {
      goto end;
    }

    int32_t numOfElements = taosArrayGetSize(*pElements);
    for (int32_t i = 0; i < numOfElements; ++i) {
      SStreamTableMapElement* info = taosArrayGet(*pElements, i);
      STREAM_CHECK_NULL_GOTO(info, terrno);
      STREAM_CHECK_RET_GOTO(removeList(pTableListInfo->gIdMap, info->table, info->table->groupId));
      SStreamTableKeyInfo* tmp = taosArrayGetP(pTableListInfo->pTableList, info->index);
      if (tmp != NULL) {
        tmp->markedDeleted = true;
        tmp->removedVersion = version;
      }
    }
  } else {
    SStreamTableMapElement* info = taosHashGet(pTableListInfo->uIdMap, &uid, LONG_BYTES);
    if (info == NULL) {
      goto end;
    }

    STREAM_CHECK_RET_GOTO(removeList(pTableListInfo->gIdMap, info->table, info->table->groupId));

    SStreamTableKeyInfo* tmp = taosArrayGetP(pTableListInfo->pTableList, info->index);
    if (tmp != NULL) {
      tmp->markedDeleted = true;
      tmp->removedVersion = version;
    }
  }
  STREAM_CHECK_RET_GOTO(qStreamRemoveRegisteredUid(pTableListInfo->partitionInputs, uid));
  code = taosHashRemove(pTableListInfo->uIdMap, &uid, LONG_BYTES);
  
end:
  return code;
}

int32_t qStreamRemoveTableList(StreamTableListInfo* pTableListInfo, int64_t uid) {
  return qStreamRemoveTableListAtVersion(pTableListInfo, uid, 0);
}

static void* copyTableInfo(void* p) {
  SStreamTableKeyInfo* src = (SStreamTableKeyInfo*)p;
  SStreamTableKeyInfo* dst = taosMemoryMalloc(sizeof(SStreamTableKeyInfo));
  if (dst != NULL) {
    *dst = *src;
    dst->prev = NULL;
    dst->next = NULL;
    dst->historyNext = NULL;
  }
  return dst;
}

static bool uidMapHasTable(StreamTableListInfo* pTableListInfo, SStreamTableKeyInfo* table) {
  if (pTableListInfo->uIdMapMode == UIDMAP_MULTI) {
    SArray** pElements = taosHashGet(pTableListInfo->uIdMap, &table->uid, LONG_BYTES);
    if (pElements == NULL) {
      return false;
    }

    int32_t numOfElements = taosArrayGetSize(*pElements);
    for (int32_t i = 0; i < numOfElements; ++i) {
      SStreamTableMapElement* element = taosArrayGet(*pElements, i);
      if (element != NULL && element->table == table) {
        return true;
      }
    }
    return false;
  }

  SStreamTableMapElement* element = taosHashGet(pTableListInfo->uIdMap, &table->uid, LONG_BYTES);
  return element != NULL && element->table == table;
}

int32_t  qStreamCopyTableInfo(SStreamTriggerReaderInfo* sStreamReaderInfo, StreamTableListInfo* dst){
  int32_t code = 0;
  int32_t lino = 0;
  taosRLockLatch(&sStreamReaderInfo->lock);
  StreamTableListInfo* src = sStreamReaderInfo->isVtableStream ? &sStreamReaderInfo->vSetTableList : &sStreamReaderInfo->tableList;
  STREAM_CHECK_RET_GOTO(initStreamTableListInfo(dst, src->uIdMapMode));
  int32_t totalSize = taosArrayGetSize(src->pTableList);
  for (int32_t i = 0; i < totalSize; ++i) {
    SStreamTableKeyInfo* info = taosArrayGetP(src->pTableList, i);
    if (info == NULL) {
      continue;
    }
    if (info->markedDeleted || !uidMapHasTable(src, info)) {
      continue;
    }
    STREAM_CHECK_RET_GOTO(qStreamSetTableList(dst, info->uid, info->groupId));
  }
end:
   taosRUnLockLatch(&sStreamReaderInfo->lock);
  return code;
}

SArray* qStreamGetTableArrayList(SStreamTriggerReaderInfo* sStreamReaderInfo) { 
  taosRLockLatch(&sStreamReaderInfo->lock);
  SArray* pTableList = taosArrayDup(sStreamReaderInfo->tableList.pTableList, copyTableInfo);
  taosRUnLockLatch(&sStreamReaderInfo->lock);
  return pTableList;
}

int32_t  qStreamGetTableListNum(SStreamTriggerReaderInfo* sStreamReaderInfo){
  taosRLockLatch(&sStreamReaderInfo->lock);
  StreamTableListInfo* tmp = sStreamReaderInfo->isVtableStream ? &sStreamReaderInfo->vSetTableList : &sStreamReaderInfo->tableList;
  int32_t num = taosArrayGetSize(tmp->pTableList);
  taosRUnLockLatch(&sStreamReaderInfo->lock);
  return num;
}

int32_t  qStreamGetTableListGroupNum(SStreamTriggerReaderInfo* sStreamReaderInfo){
  taosRLockLatch(&sStreamReaderInfo->lock);
  StreamTableListInfo* tmp = sStreamReaderInfo->isVtableStream ? &sStreamReaderInfo->vSetTableList : &sStreamReaderInfo->tableList;
  int32_t num = taosHashGetSize(tmp->gIdMap);
  taosRUnLockLatch(&sStreamReaderInfo->lock);
  return num;
}

bool isRollupMultiReader(SStreamTriggerReaderInfo* sStreamReaderInfo) {
  return sStreamReaderInfo->isRollupReader && !sStreamReaderInfo->isVtableStream;
}

int32_t qStreamGetGroupTableCount(SStreamTriggerReaderInfo* sStreamReaderInfo, uint64_t gid) {
  int32_t num = 0;

  taosRLockLatch(&sStreamReaderInfo->lock);
  if (isRollupMultiReader(sStreamReaderInfo)) {
    SStreamTableList* list = taosHashGet(sStreamReaderInfo->tableList.gIdMap, &gid, LONG_BYTES);
    if (list != NULL) {
      num = list->size;
    }
  }
  taosRUnLockLatch(&sStreamReaderInfo->lock);

  return num;
}

static uint64_t qStreamGetGroupId(StreamTableListInfo* tmp, int64_t uid){
  uint64_t groupId = -1;
  if (tmp->uIdMapMode == UIDMAP_MULTI) {
    SArray** pElements = taosHashGet(tmp->uIdMap, &uid, LONG_BYTES);
    if (pElements != NULL) {
      int32_t numOfElements = taosArrayGetSize(*pElements);
      for (int32_t i = 0; i < numOfElements; ++i) {
        SStreamTableMapElement* element = taosArrayGet(*pElements, i);
        if (element == NULL || element->table == NULL || element->table->markedDeleted) {
          continue;
        }
        groupId = element->table->groupId;
        break;
      }
    }
  } else {
    SStreamTableMapElement* info = taosHashGet(tmp->uIdMap, &uid, LONG_BYTES);
    if (info != NULL) {
      groupId = info->table->groupId;
    }
  }
  return groupId;
}

uint64_t qStreamGetGroupIdFromOrigin(SStreamTriggerReaderInfo* sStreamReaderInfo, int64_t uid){
  StreamTableListInfo* tmp = &sStreamReaderInfo->tableList;
  uint64_t groupId = qStreamGetGroupId(tmp, uid);
  return groupId;
}

uint64_t qStreamGetGroupIdFromSet(SStreamTriggerReaderInfo* sStreamReaderInfo, int64_t uid){
  uint64_t groupId = uid;
  taosRLockLatch(&sStreamReaderInfo->lock);
  if (!sStreamReaderInfo->isVtableStream){
    groupId = qStreamGetGroupId(&sStreamReaderInfo->tableList, uid);
  }
  taosRUnLockLatch(&sStreamReaderInfo->lock);
  return groupId;
}

static int32_t buildTableListFromList(STableKeyInfo** pKeyInfo, int32_t* size, SStreamTableList* list){
  *size = list->size;
  *pKeyInfo = taosMemoryCalloc(*size, sizeof(STableKeyInfo));
  if (*pKeyInfo == NULL) {
    return terrno;
  }
  SStreamTableKeyInfo* iter = list->head;
  STableKeyInfo* kInfo = *pKeyInfo;
  while (iter != NULL) {
    stDebug("stream reader get table list, uid:%"PRIu64", gid:%"PRIu64, iter->uid, iter->groupId);
    kInfo->uid = iter->uid;
    kInfo->groupId = iter->groupId;
    iter = iter->next;
    kInfo++;
  }
  return 0;
}

static int32_t buildTableListFromArray(STableKeyInfo** pKeyInfo, int32_t* size, SArray* pTableList){
  int32_t totalSize = taosArrayGetSize(pTableList);
  *size = totalSize;
  *pKeyInfo = taosMemoryCalloc(*size, sizeof(STableKeyInfo));
  if (*pKeyInfo == NULL) {
    return terrno;
  }
  STableKeyInfo* kInfo = *pKeyInfo;
  for (int32_t i = 0; i < totalSize; ++i) {
    SStreamTableKeyInfo* info = taosArrayGetP(pTableList, i);
    if (info == NULL || info->markedDeleted) {
      continue;
    }
    kInfo->uid = info->uid;
    kInfo->groupId = info->groupId;
    kInfo++;
  }
  return 0;
}

int32_t qStreamGetTableList(SStreamTriggerReaderInfo* sStreamReaderInfo, uint64_t gid, STableKeyInfo** pKeyInfo, int32_t* size) {
  int32_t      code = 0;
  int32_t      lino = 0;
  if (pKeyInfo == NULL || size == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  void* pTask = sStreamReaderInfo->pTask;
  *size = 0;
  *pKeyInfo = NULL;
  taosRLockLatch(&sStreamReaderInfo->lock);
  StreamTableListInfo* tmp = sStreamReaderInfo->isVtableStream ? &sStreamReaderInfo->vSetTableList : &sStreamReaderInfo->tableList;
  if (gid == 0) {   // return all tables
    STREAM_CHECK_RET_GOTO(buildTableListFromArray(pKeyInfo, size, tmp->pTableList));
    goto end;
  }
  SStreamTableList* list = taosHashGet(tmp->gIdMap, &gid, LONG_BYTES);
  if (list == NULL) {
    ST_TASK_DLOG("%s not found gid:%"PRId64, __func__, gid);
    goto end;
  }

  STREAM_CHECK_RET_GOTO(buildTableListFromList(pKeyInfo, size, list));
end:
  taosRUnLockLatch(&sStreamReaderInfo->lock);
  return code;
}

int32_t qStreamGetHistoryTableList(SStreamTriggerReaderInfo* sStreamReaderInfo, uint64_t gid, int64_t version,
                                   STableKeyInfo** pKeyInfo, int32_t* size) {
  if (pKeyInfo == NULL || size == NULL || version <= 0) return TSDB_CODE_INVALID_PARA;
  *pKeyInfo = NULL;
  *size = 0;
  taosWLockLatch(&sStreamReaderInfo->lock);
  StreamTableListInfo* historyList = &sStreamReaderInfo->tableList;
  if (historyList->historyGIdMap == NULL) {
    SHashObj* groups = taosHashInit(1024, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_ENTRY_LOCK);
    int32_t code = groups == NULL ? terrno : TSDB_CODE_SUCCESS;
    for (int32_t index = 0; code == TSDB_CODE_SUCCESS && index < taosArrayGetSize(historyList->pTableList); ++index) {
      SStreamTableKeyInfo* table = taosArrayGetP(historyList->pTableList, index);
      if (table != NULL) code = addHistoryTable(groups, table);
    }
    if (code != TSDB_CODE_SUCCESS) {
      taosHashCleanup(groups);
      taosWUnLockLatch(&sStreamReaderInfo->lock);
      return code;
    }
    historyList->historyGIdMap = groups;
  }
  taosWUnLockLatch(&sStreamReaderInfo->lock);
  taosRLockLatch(&sStreamReaderInfo->lock);
  StreamTableListInfo* list = &sStreamReaderInfo->tableList;
  if (list->version <= 0 || version < list->version || list->pTableList == NULL) {
    bool fixedTable = (sStreamReaderInfo->tableType == TD_NORMAL_TABLE ||
                       sStreamReaderInfo->tableType == TD_CHILD_TABLE) && sStreamReaderInfo->uid != 0 &&
                      (gid == 0 || gid == sStreamReaderInfo->uid);
    if (!sStreamReaderInfo->isVtableStream && !sStreamReaderInfo->isRollupReader &&
        (fixedTable || (sStreamReaderInfo->groupByTbname && gid != 0))) {
      *pKeyInfo = taosMemoryCalloc(1, sizeof(**pKeyInfo));
      if (*pKeyInfo == NULL) {
        taosRUnLockLatch(&sStreamReaderInfo->lock);
        return terrno;
      }
      **pKeyInfo = (STableKeyInfo){.uid = fixedTable ? sStreamReaderInfo->uid : (int64_t)gid, .groupId = gid};
      *size = 1;
      taosRUnLockLatch(&sStreamReaderInfo->lock);
      return TSDB_CODE_SUCCESS;
    }
    stError("state history membership unavailable, gid:%" PRIu64 " snapshot:%" PRId64 " reader baseline:%" PRId64,
            gid, version, list->version);
    taosRUnLockLatch(&sStreamReaderInfo->lock);
    return TSDB_CODE_WAL_LOG_NOT_EXIST;
  }
  SStreamTableList* history = gid == 0 ? NULL : taosHashGet(list->historyGIdMap, &gid, LONG_BYTES);
  SStreamTableKeyInfo* first = history == NULL ? NULL : history->head;
  int32_t count = 0;
  int32_t total = taosArrayGetSize(list->pTableList);
  SStreamTableKeyInfo* table = first;
  for (int32_t entry = 0; gid == 0 ? entry < total : table != NULL; ++entry) {
    if (gid == 0) table = taosArrayGetP(list->pTableList, entry);
    if (table != NULL &&
        (table->addedVersion == 0 || table->addedVersion <= version) &&
        (table->removedVersion == 0 || version < table->removedVersion)) ++count;
    if (gid != 0) table = table->historyNext;
  }
  if (count > 0) {
    *pKeyInfo = taosMemoryCalloc(count, sizeof(**pKeyInfo));
    if (*pKeyInfo == NULL) {
      taosRUnLockLatch(&sStreamReaderInfo->lock);
      return terrno;
    }
    table = first;
    for (int32_t entry = 0; gid == 0 ? entry < total : table != NULL; ++entry) {
      if (gid == 0) table = taosArrayGetP(list->pTableList, entry);
      if (table != NULL &&
          (table->addedVersion == 0 || table->addedVersion <= version) &&
          (table->removedVersion == 0 || version < table->removedVersion)) {
        (*pKeyInfo)[(*size)++] = (STableKeyInfo){.uid = table->uid, .groupId = table->groupId};
      }
      if (gid != 0) table = table->historyNext;
    }
  }
  taosRUnLockLatch(&sStreamReaderInfo->lock);
  return TSDB_CODE_SUCCESS;
}

int32_t qStreamIterTableList(StreamTableListInfo* tableInfo, STableKeyInfo** pKeyInfo, int32_t* size, int64_t* suid) {
  int32_t      code = 0;
  int32_t      lino = 0;
  if (pKeyInfo == NULL || size == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *size = 0;
  *pKeyInfo = NULL;
  tableInfo->pIter = taosHashIterate(tableInfo->gIdMap, tableInfo->pIter);
  STREAM_CHECK_NULL_GOTO(tableInfo->pIter, code);

  int64_t* key = (int64_t*)taosHashGetKey(tableInfo->pIter, NULL);
  *suid = *key;
  stDebug("stream reader iter table list, suid:%"PRId64, *suid);
  SStreamTableList* list = (SStreamTableList*)(tableInfo->pIter);
  STREAM_CHECK_RET_GOTO(buildTableListFromList(pKeyInfo, size, list));
end:
  return code;
}

int32_t qBuildVTableList(SStreamTriggerReaderInfo* sStreamReaderInfo) {
  int32_t      code = 0;
  int32_t      lino = 0;
  int32_t iter = 0;
  void* pTask = sStreamReaderInfo->pTask;
  void*   px = tSimpleHashIterate(sStreamReaderInfo->uidHashTrigger, NULL, &iter);
  while (px != NULL) {
    int64_t* id = tSimpleHashGetKey(px, NULL);
    STREAM_CHECK_RET_GOTO(qStreamSetTableList(&sStreamReaderInfo->vSetTableList, *(id+1), *id));
    px = tSimpleHashIterate(sStreamReaderInfo->uidHashTrigger, px, &iter);
    ST_TASK_DLOG("%s build tablelist for vtable, suid:%"PRId64" uid:%"PRId64, __func__, *id, *(id+1));
  }
  
end:
  return code;
}

void releaseStreamTask(void* p) {
  if (p == NULL) return;
  SStreamReaderTaskInner* pTask = *((SStreamReaderTaskInner**)p);
  if (pTask == NULL) return;
  blockDataDestroy(pTask->pResBlock);
  blockDataDestroy(pTask->pResBlockDst);
  pTask->storageApi->tsdReader.tsdReaderClose(pTask->pReader);
  cleanupQueryTableDataCond(&pTask->cond);
  taosArrayDestroy(pTask->rawColumnAliases);
  tSimpleHashCleanup(pTask->pRollupMetaByUid);
  tSimpleHashCleanup(pTask->pRollupMetaCount);
  taosMemoryFree(pTask->pMetaTables);

  taosMemoryFree(pTask);
}

int32_t createDataBlockForStream(SArray* schemas, SSDataBlock** pBlockRet) {
  int32_t      code = 0;
  int32_t      lino = 0;
  int32_t      numOfCols = taosArrayGetSize(schemas);
  SSDataBlock* pBlock = NULL;
  STREAM_CHECK_RET_GOTO(createDataBlock(&pBlock));

  for (int32_t i = 0; i < numOfCols; ++i) {
    SSchema* pSchema = taosArrayGet(schemas, i);
    STREAM_CHECK_NULL_GOTO(pSchema, terrno);
    SColumnInfoData idata = createColumnInfoData(pSchema->type, pSchema->bytes, pSchema->colId);

    STREAM_CHECK_RET_GOTO(blockDataAppendColInfo(pBlock, &idata));
  }
  STREAM_CHECK_RET_GOTO(blockDataEnsureCapacity(pBlock, STREAM_RETURN_ROWS_NUM));

end:
  // STREAM_PRINT_LOG_END(code, lino)
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pBlock);
    pBlock = NULL;
  }
  *pBlockRet = pBlock;
  return code;
}

int32_t createDataBlockForTs(SSDataBlock** pBlockRet) {
  int32_t      code = 0;
  int32_t      lino = 0;
  SSDataBlock* pBlock = NULL;
  STREAM_CHECK_RET_GOTO(createDataBlock(&pBlock));
  SColumnInfoData idata = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, LONG_BYTES, PRIMARYKEY_TIMESTAMP_COL_ID);
  STREAM_CHECK_RET_GOTO(blockDataAppendColInfo(pBlock, &idata));

end:
  STREAM_PRINT_LOG_END(code, lino)
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pBlock);
    pBlock = NULL;
  }
  *pBlockRet = pBlock;
  return code;
}

int32_t qStreamInitQueryTableDataCond(SQueryTableDataCond* pCond, int32_t order, void* schemas, bool isSchema,
                                      STimeWindow twindows, uint64_t suid, int64_t ver, int32_t** pSlotList) {
  int32_t code = 0;
  int32_t lino = 0;

  memset(pCond, 0, sizeof(*pCond));

  pCond->order = order;
  pCond->numOfCols = isSchema ? taosArrayGetSize((SArray*)schemas) : LIST_LENGTH((SNodeList*)schemas);
  pCond->pSlotList = pSlotList != NULL ? *pSlotList : taosMemoryMalloc(sizeof(int32_t) * pCond->numOfCols);
  STREAM_CHECK_NULL_GOTO(pCond->pSlotList, terrno);

  pCond->colList = taosMemoryCalloc(pCond->numOfCols, sizeof(SColumnInfo));
  STREAM_CHECK_NULL_GOTO(pCond->colList, terrno);
  

  pCond->twindows = twindows;
  pCond->suid = suid;
  pCond->type = TIMEWINDOW_RANGE_CONTAINED;
  pCond->startVersion = -1;
  pCond->endVersion = ver;
  //  pCond->skipRollup = readHandle->skipRollup;

  pCond->notLoadData = false;

  SListCell* pSchemaCell = !isSchema && NULL != schemas ? ((SNodeList*)schemas)->pHead : NULL;
  for (int32_t i = 0; i < pCond->numOfCols;
       ++i, pSchemaCell = (NULL != pSchemaCell ? pSchemaCell->pNext : NULL)) {
    SColumnInfo* pColInfo = &pCond->colList[i];
    if (isSchema) {
      SSchema* pSchema = taosArrayGet((SArray*)schemas, i);
      pCond->colList[i].type = pSchema->type;
      pCond->colList[i].bytes = pSchema->bytes;
      pCond->colList[i].colId = pSchema->colId;
      pCond->colList[i].pk = pSchema->flags & COL_IS_KEY;

      if (pSlotList == NULL ) pCond->pSlotList[i] = i;
    } else {
      STargetNode* pNode = (STargetNode*)(NULL != pSchemaCell ? pSchemaCell->pNode : NULL);
      STREAM_CHECK_NULL_GOTO(pNode, TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);

      SColumnNode* pColNode = (SColumnNode*)pNode->pExpr;
      STREAM_CHECK_NULL_GOTO(pColNode, TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);

      pCond->colList[i].type = pColNode->node.resType.type;
      pCond->colList[i].bytes = pColNode->node.resType.bytes;
      pCond->colList[i].precision = pColNode->node.resType.precision;
      pCond->colList[i].scale = pColNode->node.resType.scale;
      pCond->colList[i].colId = pColNode->colId;
      pCond->colList[i].pk = pColNode->isPk;

      if (pSlotList == NULL)  pCond->pSlotList[i] = pNode->slotId;
    }
  }

end:
  STREAM_PRINT_LOG_END(code, lino);
  if (code != TSDB_CODE_SUCCESS) {
    taosMemoryFree(pCond->colList);
    taosMemoryFree(pCond->pSlotList);
    pCond->colList = NULL;
    pCond->pSlotList = NULL;
  }
  if (pSlotList != NULL) *pSlotList = NULL;
  return code;
}

int32_t createStreamTask(void* pVnode, SStreamOptions* options, SStreamReaderTaskInner** ppTask,
                         SSDataBlock* pResBlock, STableKeyInfo* pList, int32_t pNum, SStorageAPI* storageApi) {
  int32_t                 code = 0;
  int32_t                 lino = 0;
  SStreamReaderTaskInner* pTaskInner = taosMemoryCalloc(1, sizeof(SStreamReaderTaskInner));

  STREAM_CHECK_NULL_GOTO(pTaskInner, terrno);
  pTaskInner->options = options;
  pTaskInner->storageApi = storageApi;
  if (pResBlock != NULL) {
    STREAM_CHECK_RET_GOTO(createOneDataBlock(pResBlock, false, &pTaskInner->pResBlock));
  } else {
    STREAM_CHECK_RET_GOTO(createDataBlockForStream(pTaskInner->options->schemas, &pTaskInner->pResBlock));
  }

  cleanupQueryTableDataCond(&pTaskInner->cond);
  STREAM_CHECK_RET_GOTO(qStreamInitQueryTableDataCond(&pTaskInner->cond, options->order, options->schemas, options->isSchema,
                                                    options->twindows, options->suid, options->ver, options->pSlotList));
  pTaskInner->cond.cacheSttStatis = options->cacheSttStatis;
  STREAM_CHECK_RET_GOTO(pTaskInner->storageApi->tsdReader.tsdReaderOpen(pVnode, &pTaskInner->cond, pList, pNum, pTaskInner->pResBlock,
                                                          (void**)&pTaskInner->pReader, pTaskInner->idStr, NULL));
  *ppTask = pTaskInner;
  pTaskInner = NULL;

end:
  releaseStreamTask(&pTaskInner);
  return code;
}

int32_t createStreamTaskForTs(SStreamOptions* options, SStreamReaderTaskInner** ppTask, SStorageAPI* storageApi) {
  SStreamReaderTaskInner* pTaskInner = taosMemoryCalloc(1, sizeof(SStreamReaderTaskInner));
  if (pTaskInner == NULL) 
    return terrno;
  
  pTaskInner->options = options;
  pTaskInner->storageApi = storageApi;
  *ppTask = pTaskInner;
  return 0;
}

static void destroyCondition(SNode* pCond) {
  if (pCond == NULL) return;
  nodesDestroyNode(pCond);
}

static void destroyBlock(void* data) {
  if (data == NULL) return;
  blockDataDestroy(*(SSDataBlock**)data);
}

void streamTblRefCacheItemFree(void *param) {
  SVTableRefResolveRspItem *p = (SVTableRefResolveRspItem *)param;
  if (p) {
    taosMemoryFreeClear(p->tagData);
    taosMemoryFreeClear(p->nextRef.tagCondJson);
  }
}

// Total bytes (installed + in-flight accumulators) of the vc_cols cache on this
// dnode, bounded by tsStreamVcColsCacheSize. Updated with 64-bit atomics.
static int64_t gVcColsCacheTotalBytes = 0;
// Monotonic incarnation seed: every generation transition (new object or
// Clear) takes the next value, so a generation captured by an in-flight scan
// round is never reused by a later object even when the old one was dropped and
// recreated.
static int64_t gVcColsCacheGeneration = 0;

// Capacity eviction: drop idle entries (only the registry reference, i.e. no
// in-flight serve) so their budget becomes available again when the cap is hit
// by a growing set of no-longer-visited fingerprint keys. Defined after
// SVcColsCacheKey; TryReserve uses this forward declaration.
static int64_t stStreamVcColsCacheEvictIdle(void);

bool stStreamVcColsCacheTryReserve(int64_t bytes) {
  // Return false when caching is disabled or nothing is to reserve: the caller
  // must not build a copy it would later Release() without a matching charge.
  // A single block larger than the whole cap can never fit: reject it before
  // evicting, so an unsatisfiable reserve does not clear other vnodes' live
  // caches for nothing.
  if (!tsStreamVcColsCache || tsStreamVcColsCacheSize <= 0 || bytes <= 0 || bytes > tsStreamVcColsCacheSize) {
    return false;
  }
  for (;;) {
    int64_t total = atomic_load_64(&gVcColsCacheTotalBytes);
    if (total + bytes <= tsStreamVcColsCacheSize) {
      // Publish the reserve with a CAS only when it fits, so a failed reserve
      // never exposes a transient over-budget total that Acquire would misread
      // as a capacity shrink.
      if (atomic_val_compare_exchange_64(&gVcColsCacheTotalBytes, total, total + bytes) == total) {
        return true;
      }
      continue;
    }
    // Budget exhausted: evict idle entries once and retry; with no budget freed,
    // fall back to a full scan (the caller must not build an unbilled copy).
    if (stStreamVcColsCacheEvictIdle() <= 0) {
      return false;
    }
  }
}

void stStreamVcColsCacheRelease(int64_t bytes) {
  if (bytes <= 0) {
    return;
  }
  atomic_sub_fetch_64(&gVcColsCacheTotalBytes, bytes);
}

int64_t stStreamVcColsCacheGetTotalBytes(void) { return atomic_load_64(&gVcColsCacheTotalBytes); }

static void stStreamVcColsCacheFreeBlocks(SStreamVcColsCache *pCache) {
  if (pCache->pBlocks == NULL) {
    return;
  }
  int32_t n = taosArrayGetSize(pCache->pBlocks);
  for (int32_t i = 0; i < n; ++i) {
    SSDataBlock *pBlock = *(SSDataBlock **)taosArrayGet(pCache->pBlocks, i);
    blockDataDestroy(pBlock);
  }
  taosArrayDestroy(pCache->pBlocks);
  stStreamVcColsCacheRelease(pCache->bytes);
  pCache->bytes = 0;
  pCache->pBlocks = NULL;
}

// Destroy a block array that has not been installed into the cache yet (used
// for losing committers, where taosArrayDestroy alone would leak the blocks).
// Uninstalled blocks were never accounted in gVcColsCacheTotalBytes.
static void stStreamVcColsCacheFreeBlocksArray(SArray *pBlocks) {
  if (pBlocks == NULL) {
    return;
  }
  int32_t n = taosArrayGetSize(pBlocks);
  for (int32_t i = 0; i < n; ++i) {
    SSDataBlock *pBlock = *(SSDataBlock **)taosArrayGet(pBlocks, i);
    blockDataDestroy(pBlock);
  }
  taosArrayDestroy(pBlocks);
}

void stStreamVcColsCacheInit(SStreamVcColsCache *pCache) {
  if (pCache == NULL) {
    return;
  }
  taosThreadMutexInit(&pCache->lock, NULL);
  pCache->pBlocks = NULL;
  pCache->valid = false;
  pCache->generation = 0;
  pCache->refCount = 0;
  pCache->vtableGen = 0;
  pCache->bytes = 0;
}

// Free the cache object once the last reference is gone. No other thread can
// be touching it at this point.
static void stStreamVcColsCacheReleaseLast(SStreamVcColsCache *pCache) {
  stStreamVcColsCacheFreeBlocks(pCache);
  taosThreadMutexDestroy(&pCache->lock);
  taosMemoryFree(pCache);
}

void stStreamVcColsCacheClear(SStreamVcColsCache *pCache) {
  if (pCache == NULL) {
    return;
  }
  taosThreadMutexLock(&pCache->lock);
  stStreamVcColsCacheFreeBlocks(pCache);
  pCache->valid = false;
  // Use a globally monotonic token, not a local increment: a local value could
  // collide with a later recreated object's generation (which also starts from
  // the global counter) after the cache was disabled and re-enabled.
  pCache->generation = atomic_add_fetch_64(&gVcColsCacheGeneration, 1);
  taosThreadMutexUnlock(&pCache->lock);
}

typedef struct {
  int64_t suid;
  int32_t vgId;
} SVcColsCacheGroupKey;

typedef struct {
  int64_t   vtableGen;
  SHashObj *pEntries;
} SVcColsCacheGroup;

// Group by (vgId, suid) so advancing one generation drops only that group's fingerprints.
static SHashObj      *gVcColsCacheMap = NULL;
static SHashObj      *gVcColsCacheVgFloors = NULL;
static TdThreadMutex  gVcColsCacheMapLock;
static TdThreadOnce   gVcColsCacheMapLockOnce = PTHREAD_ONCE_INIT;
static bool           gVcColsCacheMapLockReady = false;

// Windows requires explicit initialization of the registry mutex.
static void stStreamVcColsCacheMapLockInit(void) {
  gVcColsCacheMapLockReady = taosThreadMutexInit(&gVcColsCacheMapLock, NULL) == TSDB_CODE_SUCCESS;
}

static bool stStreamVcColsCacheMapLockAcquire(void) {
  if (taosThreadOnce(&gVcColsCacheMapLockOnce, stStreamVcColsCacheMapLockInit) != TSDB_CODE_SUCCESS ||
      !gVcColsCacheMapLockReady) {
    return false;
  }
  return taosThreadMutexLock(&gVcColsCacheMapLock) == TSDB_CODE_SUCCESS;
}

static void stStreamVcColsCacheDeleteEntry(void *pValue) {
  SStreamVcColsCache *pCache = *(SStreamVcColsCache **)pValue;
  stStreamVcColsCacheClear(pCache);
  stStreamVcColsCacheUnref(pCache);
}

static void stStreamVcColsCacheDeleteGroup(void *pValue) {
  SVcColsCacheGroup *pGroup = pValue;
  taosHashCleanup(pGroup->pEntries);
}

static SVcColsCacheGroup *stStreamVcColsCacheGetGroup(const SVcColsCacheGroupKey *pKey, int64_t vtableGen) {
  if (gVcColsCacheMap == NULL) {
    gVcColsCacheMap = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
    if (gVcColsCacheMap == NULL) {
      return NULL;
    }
    taosHashSetFreeFp(gVcColsCacheMap, stStreamVcColsCacheDeleteGroup);
  }

  SVcColsCacheGroup *pGroup = taosHashGet(gVcColsCacheMap, pKey, sizeof(*pKey));
  if (pGroup == NULL) {
    SVcColsCacheGroup group = {.vtableGen = vtableGen};
    group.pEntries = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
    if (group.pEntries == NULL) {
      return NULL;
    }
    taosHashSetFreeFp(group.pEntries, stStreamVcColsCacheDeleteEntry);
    int32_t code = taosHashPut(gVcColsCacheMap, pKey, sizeof(*pKey), &group, sizeof(group));
    if (code != TSDB_CODE_SUCCESS) {
      taosHashCleanup(group.pEntries);
      qError("failed to register vc_cols cache group vgId:%d suid:%" PRId64 ", code:%d", pKey->vgId, pKey->suid, code);
      return NULL;
    }
    return taosHashGet(gVcColsCacheMap, pKey, sizeof(*pKey));
  }
  // A caller can sample the metadata generation before another caller acquires the registry lock.
  if (vtableGen < pGroup->vtableGen) {
    return NULL;
  }
  if (vtableGen > pGroup->vtableGen) {
    qDebug("invalidating vc_cols cache vgId:%d suid:%" PRId64 ", entries:%d, generation:%" PRId64 " -> %" PRId64,
           pKey->vgId, pKey->suid, taosHashGetSize(pGroup->pEntries), pGroup->vtableGen, vtableGen);
    taosHashClear(pGroup->pEntries);
    pGroup->vtableGen = vtableGen;
  }
  return pGroup;
}

static bool stStreamVcColsCacheCleanupVgLocked(int32_t vgId, int64_t generationFloor) {
  SVcColsCacheGroup *pGroup = NULL;
  bool success = true;
  while ((pGroup = taosHashIterate(gVcColsCacheMap, pGroup)) != NULL) {
    const SVcColsCacheGroupKey *pKey = taosHashGetKey(pGroup, NULL);
    if (pKey->vgId == vgId && (generationFloor == 0 || pGroup->vtableGen < generationFloor)) {
      int32_t code = taosHashRemove(gVcColsCacheMap, pKey, sizeof(*pKey));
      if (code != TSDB_CODE_SUCCESS) {
        qError("failed to remove vc_cols cache group vgId:%d suid:%" PRId64 ", code:%d", vgId, pKey->suid, code);
        success = false;
      }
    }
  }
  return success;
}

static bool stStreamVcColsCacheApplyFloor(int32_t vgId, int64_t vtableGen, int64_t generationFloor) {
  if (gVcColsCacheVgFloors == NULL) {
    gVcColsCacheVgFloors = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), true, HASH_NO_LOCK);
    if (gVcColsCacheVgFloors == NULL) {
      qError("failed to allocate vc_cols cache generation floors, vgId:%d, code:%d", vgId, terrno);
      return false;
    }
  }

  int64_t *pAppliedFloor = taosHashGet(gVcColsCacheVgFloors, &vgId, sizeof(vgId));
  // Register every vnode before creating any group, including callers without a floor.
  // A missing registration guarantees there are no groups for this vnode.
  if (pAppliedFloor == NULL) {
    int32_t code = taosHashPut(gVcColsCacheVgFloors, &vgId, sizeof(vgId), &generationFloor, sizeof(generationFloor));
    if (code != TSDB_CODE_SUCCESS) {
      qError("failed to record vc_cols cache generation floor, vgId:%d, code:%d", vgId, code);
      return false;
    }
    qDebug("registered vc_cols cache generation floor, vgId:%d, generation floor:%" PRId64, vgId, generationFloor);
    return true;
  }
  if (*pAppliedFloor >= generationFloor) {
    return vtableGen >= *pAppliedFloor;
  }
  if (!stStreamVcColsCacheCleanupVgLocked(vgId, generationFloor)) return false;
  *pAppliedFloor = generationFloor;
  qDebug("reclaimed old vc_cols cache groups, vgId:%d, generation floor:%" PRId64, vgId, generationFloor);
  return true;
}

void stStreamVcColsCacheCleanupVg(int32_t vgId) {
  if (!stStreamVcColsCacheMapLockAcquire()) {
    return;
  }
  if (stStreamVcColsCacheCleanupVgLocked(vgId, 0) && gVcColsCacheVgFloors != NULL &&
      taosHashGet(gVcColsCacheVgFloors, &vgId, sizeof(vgId)) != NULL) {
    int32_t code = taosHashRemove(gVcColsCacheVgFloors, &vgId, sizeof(vgId));
    if (code != TSDB_CODE_SUCCESS) {
      qError("failed to remove vc_cols cache generation floor, vgId:%d, code:%d", vgId, code);
    }
  }
  taosThreadMutexUnlock(&gVcColsCacheMapLock);
}

void stStreamVcColsCacheCleanupSuid(int32_t vgId, int64_t suid, int64_t dropGen) {
  if (!stStreamVcColsCacheMapLockAcquire()) {
    return;
  }
  SVcColsCacheGroupKey key;
  memset(&key, 0, sizeof(key));
  key.vgId = vgId;
  key.suid = suid;
  SVcColsCacheGroup *pGroup = taosHashGet(gVcColsCacheMap, &key, sizeof(key));
  if (pGroup != NULL && pGroup->vtableGen < dropGen) {
    int32_t code = taosHashRemove(gVcColsCacheMap, &key, sizeof(key));
    qDebug("drop vc_cols cache group vgId:%d suid:%" PRId64 ", generation:%" PRId64 ", code:%d",
           vgId, suid, dropGen, code);
  }
  taosThreadMutexUnlock(&gVcColsCacheMapLock);
}

static int64_t stStreamVcColsCacheEvictIdle(void) {
  if (!stStreamVcColsCacheMapLockAcquire()) {
    return 0;
  }

  int64_t released = 0;
  SVcColsCacheGroup *pGroup = NULL;
  while ((pGroup = taosHashIterate(gVcColsCacheMap, pGroup)) != NULL) {
    SStreamVcColsCache **ppCache = NULL;
    while ((ppCache = taosHashIterate(pGroup->pEntries, ppCache)) != NULL) {
      SStreamVcColsCache *pCache = *ppCache;
      if (atomic_load_32(&pCache->refCount) != 1 || pCache->bytes <= 0) {
        continue;
      }
      size_t keyLen = 0;
      const void *pKey = taosHashGetKey(ppCache, &keyLen);
      int32_t code = taosHashRemove(pGroup->pEntries, pKey, keyLen);
      if (code == TSDB_CODE_SUCCESS) {
        released += pCache->bytes;
      } else {
        qError("failed to evict idle vc_cols cache, code:%d", code);
      }
    }
    if (taosHashGetSize(pGroup->pEntries) == 0) {
      const void *pKey = taosHashGetKey(pGroup, NULL);
      int32_t code = taosHashRemove(gVcColsCacheMap, pKey, sizeof(SVcColsCacheGroupKey));
      if (code != TSDB_CODE_SUCCESS) {
        qError("failed to evict empty vc_cols cache group, code:%d", code);
      }
    }
  }
  taosThreadMutexUnlock(&gVcColsCacheMapLock);
  return released;
}

SStreamVcColsCache *stStreamVcColsCacheAcquireChecked(int32_t vgId, int64_t suid, const uint64_t fingerprint[2],
                                                     int64_t vtableGen, int64_t generationFloor, void *pVnode,
                                                     int64_t (*getRegisteredGeneration)(void *, int64_t)) {
  if (!stStreamVcColsCacheMapLockAcquire()) {
    return NULL;
  }
  if (!tsStreamVcColsCache || tsStreamVcColsCacheSize <= 0 ||
      atomic_load_64(&gVcColsCacheTotalBytes) > tsStreamVcColsCacheSize) {
    if (taosHashGetSize(gVcColsCacheMap) > 0) {
      taosHashClear(gVcColsCacheMap);
    }
    if (taosHashGetSize(gVcColsCacheVgFloors) > 0) {
      taosHashClear(gVcColsCacheVgFloors);
    }
    if (!tsStreamVcColsCache || tsStreamVcColsCacheSize <= 0) {
      taosThreadMutexUnlock(&gVcColsCacheMapLock);
      return NULL;
    }
  }

  if (getRegisteredGeneration != NULL && (vtableGen == 0 || getRegisteredGeneration(pVnode, suid) != vtableGen)) {
    taosThreadMutexUnlock(&gVcColsCacheMapLock);
    return NULL;
  }

  if (vtableGen < generationFloor || !stStreamVcColsCacheApplyFloor(vgId, vtableGen, generationFloor)) {
    taosThreadMutexUnlock(&gVcColsCacheMapLock);
    return NULL;
  }

  SVcColsCacheGroupKey key;
  memset(&key, 0, sizeof(key));
  key.vgId = vgId;
  key.suid = suid;
  SVcColsCacheGroup *pGroup = stStreamVcColsCacheGetGroup(&key, vtableGen);
  if (pGroup == NULL) {
    taosThreadMutexUnlock(&gVcColsCacheMapLock);
    return NULL;
  }

  const uint64_t emptyFingerprint[2] = {0};
  const uint64_t *pFingerprint = fingerprint != NULL ? fingerprint : emptyFingerprint;
  SStreamVcColsCache **ppCache = taosHashGet(pGroup->pEntries, pFingerprint, sizeof(emptyFingerprint));
  SStreamVcColsCache *pCache = ppCache != NULL ? *ppCache : NULL;
  if (pCache == NULL) {
    pCache = taosMemoryCalloc(1, sizeof(SStreamVcColsCache));
    if (pCache != NULL) {
      stStreamVcColsCacheInit(pCache);
      pCache->vtableGen = vtableGen;
      pCache->refCount = 1;
      pCache->generation = atomic_add_fetch_64(&gVcColsCacheGeneration, 1);
      int32_t code = taosHashPut(pGroup->pEntries, pFingerprint, sizeof(emptyFingerprint), &pCache, POINTER_BYTES);
      if (code != TSDB_CODE_SUCCESS) {
        stStreamVcColsCacheReleaseLast(pCache);
        pCache = NULL;
        qError("failed to register vc_cols cache entry vgId:%d suid:%" PRId64 ", code:%d", vgId, suid, code);
      }
    }
  }
  if (pCache != NULL) {
    // Hold a reference for the caller; Unref() releases it.
    atomic_add_fetch_32(&pCache->refCount, 1);
  }
  taosThreadMutexUnlock(&gVcColsCacheMapLock);
  return pCache;
}

SStreamVcColsCache *stStreamVcColsCacheAcquire(int32_t vgId, int64_t suid, const uint64_t fingerprint[2],
                                               int64_t vtableGen) {
  return stStreamVcColsCacheAcquireChecked(vgId, suid, fingerprint, vtableGen, 0, NULL, NULL);
}

void stStreamVcColsCacheUnref(SStreamVcColsCache *pCache) {
  if (pCache == NULL) {
    return;
  }
  if (atomic_sub_fetch_32(&pCache->refCount, 1) == 0) {
    stStreamVcColsCacheReleaseLast(pCache);
  }
}

bool stStreamVcColsCacheIsValid(SStreamVcColsCache *pCache) {
  if (pCache == NULL) {
    return false;
  }
  taosThreadMutexLock(&pCache->lock);
  bool valid = pCache->valid;
  taosThreadMutexUnlock(&pCache->lock);
  return valid;
}

int32_t stStreamVcColsCacheReadBlock(SStreamVcColsCache *pCache, int64_t vtableGen, int32_t idx, SSDataBlock *pDst,
                                     uint64_t *pGeneration, bool *pFinished) {
  if (pCache == NULL || pDst == NULL || pGeneration == NULL || pFinished == NULL || idx < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t code = TSDB_CODE_SUCCESS;
  *pFinished = false;
  taosThreadMutexLock(&pCache->lock);
  int32_t n = pCache->pBlocks != NULL ? taosArrayGetSize(pCache->pBlocks) : 0;
  if (!pCache->valid || pCache->vtableGen != vtableGen || (idx > 0 && *pGeneration != pCache->generation)) {
    code = idx == 0 ? TSDB_CODE_NOT_FOUND : TSDB_CODE_STREAM_INTERNAL_ERROR;
    goto end;
  }
  if (n == 0) {
    if (idx == 0) {
      *pGeneration = pCache->generation;
    }
    *pFinished = true;
    goto end;
  }

  SSDataBlock *pFirst = *(SSDataBlock **)taosArrayGet(pCache->pBlocks, 0);
  size_t nCols = blockDataGetNumOfCols(pFirst);
  if (nCols != blockDataGetNumOfCols(pDst)) {
    code = idx == 0 ? TSDB_CODE_NOT_FOUND : TSDB_CODE_STREAM_INTERNAL_ERROR;
    goto end;
  }
  for (size_t i = 0; i < nCols; ++i) {
    SColumnInfoData *pA = taosArrayGet(pFirst->pDataBlock, (int32_t)i);
    SColumnInfoData *pB = taosArrayGet(pDst->pDataBlock, (int32_t)i);
    if (pA->info.colId != pB->info.colId || pA->info.type != pB->info.type) {
      code = idx == 0 ? TSDB_CODE_NOT_FOUND : TSDB_CODE_STREAM_INTERNAL_ERROR;
      goto end;
    }
  }
  if (idx == 0) {
    *pGeneration = pCache->generation;
  }
  if (idx < n) {
    SSDataBlock *pBlock = *(SSDataBlock **)taosArrayGet(pCache->pBlocks, idx);
    code = copyDataBlock(pDst, pBlock);
  } else {
    *pFinished = true;
  }

end:
  taosThreadMutexUnlock(&pCache->lock);
  return code;
}

uint64_t stStreamVcColsCacheGetGeneration(SStreamVcColsCache *pCache) {
  if (pCache == NULL) {
    return 0;
  }
  taosThreadMutexLock(&pCache->lock);
  uint64_t generation = pCache->generation;
  taosThreadMutexUnlock(&pCache->lock);
  return generation;
}

// Install the first completed scan result; later committers are discarded. A
// committer whose scan began before a Clear() (generation mismatch) also
// discards its stale blocks. `bytes` was already reserved by the caller via
// TryReserve() and is transferred to the cache here, not re-added.
void stStreamVcColsCacheCommit(SStreamVcColsCache *pCache, SArray *pBlocks, uint64_t expectedGeneration,
                               int64_t bytes) {
  if (pCache == NULL || pBlocks == NULL) {
    stStreamVcColsCacheFreeBlocksArray(pBlocks);
    stStreamVcColsCacheRelease(bytes);
    return;
  }
  taosThreadMutexLock(&pCache->lock);
  if (pCache->valid || expectedGeneration != pCache->generation) {
    taosThreadMutexUnlock(&pCache->lock);
    stStreamVcColsCacheFreeBlocksArray(pBlocks);
    stStreamVcColsCacheRelease(bytes);
    return;
  }
  pCache->pBlocks = pBlocks;
  pCache->bytes = bytes;
  pCache->valid = true;
  taosThreadMutexUnlock(&pCache->lock);
}

// ---------------------------------------------------------------------------
// Vnode-level sharing registry for resolved vtable colMap/tagMap payloads
// ---------------------------------------------------------------------------
// Mirrors SStreamVcColsCache: grouped by (vgId, suid) with generation tracking
// and vnode-wide generation floors, inner entries keyed by (uid, fingerprint[2]).
// Published payloads are strictly immutable and reference-counted. Readers keep
// their own SVTableResolveResult shell (private fields) and borrow colMap/tagMap
// pointers from pShared. On remote multi-hop changes that do not bump local
// vtableGen, the registry slot is replaced with a new payload while other
// Readers keep their pinned old payload until their own recheck diffs and swaps.

typedef struct {
  int64_t suid;
  int32_t vgId;
} SVtResolveGroupKey;

typedef struct {
  int64_t   vtableGen;
  SHashObj *pEntries;  // key: SVtResolveEntryKey, value: SStreamVtResolvePayload*
} SVtResolveGroup;

typedef struct {
  int64_t  uid;
  uint64_t fingerprint[2];
} SVtResolveEntryKey;

static int64_t       gVtResolveShareTotalBytes = 0;
// Monotonic idle-transition counter and the sequence last observed by a
// complete idle scan (protected by the registry lock). A saturated budget
// skips the full scan while the two are equal. Unref only touches this
// counter after releasing its reference, never the payload fields.
static int64_t       gVtResolveShareIdleSeq = 0;
static int64_t       gVtResolveShareNoIdleAtSeq = 0;
static int64_t       gVtResolveShareEntryCount = 0;
static int64_t       gVtResolveShareHits = 0;
static int64_t       gVtResolveShareMisses = 0;
static int64_t       gVtResolveShareEvictions = 0;
static SHashObj     *gVtResolveShareMap = NULL;
static SHashObj     *gVtResolveShareVgFloors = NULL;
static TdThreadMutex gVtResolveShareMapLock;
static TdThreadOnce  gVtResolveShareMapLockOnce = PTHREAD_ONCE_INIT;
static bool          gVtResolveShareMapLockReady = false;

static void stStreamVtResolveMapLockInit(void) {
  gVtResolveShareMapLockReady = taosThreadMutexInit(&gVtResolveShareMapLock, NULL) == TSDB_CODE_SUCCESS;
}

static bool stStreamVtResolveMapLockAcquire(void) {
  if (taosThreadOnce(&gVtResolveShareMapLockOnce, stStreamVtResolveMapLockInit) != TSDB_CODE_SUCCESS ||
      !gVtResolveShareMapLockReady) {
    return false;
  }
  return taosThreadMutexLock(&gVtResolveShareMapLock) == TSDB_CODE_SUCCESS;
}

static uint64_t vtResolveMix64(uint64_t x) {
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

static uint64_t vtResolveHashBytes(uint64_t h, const void *data, size_t len) {
  const uint8_t *p = (const uint8_t *)data;
  for (size_t i = 0; i < len; ++i) {
    h ^= (uint64_t)p[i];
    h *= 1099511628211ULL;
  }
  return h;
}

static uint64_t vtResolveHashU64(uint64_t h, uint64_t v) {
  return vtResolveHashBytes(h, &v, sizeof(v));
}

static uint64_t vtResolveHashCStr(uint64_t h, const char *s) {
  if (s == NULL) {
    uint8_t zero = 0;
    return vtResolveHashBytes(h, &zero, 1);
  }
  return vtResolveHashBytes(h, s, strlen(s) + 1);
}

static int vtResolveCompareColId(const void *a, const void *b) {
  col_id_t ca = *(const col_id_t *)a;
  col_id_t cb = *(const col_id_t *)b;
  return (ca > cb) - (ca < cb);
}

static bool vtResolveColItemEqual(const SColResolveItem *pLeft, const SColResolveItem *pRight) {
  if (pLeft == NULL && pRight == NULL) return true;
  if (pLeft == NULL || pRight == NULL) return false;
  if (pLeft->hasRef != pRight->hasRef) return false;
  if (!pLeft->hasRef) return true;
  if (pLeft->tagCondLen != pRight->tagCondLen || pLeft->tagCondLen < 0) return false;
  if (pLeft->tagCondLen > 0 &&
      (pLeft->tagCondJson == NULL || pRight->tagCondJson == NULL ||
       memcmp(pLeft->tagCondJson, pRight->tagCondJson, (size_t)pLeft->tagCondLen) != 0)) {
    return false;
  }
  return pLeft->refType == pRight->refType &&
         strcmp(pLeft->refSourceName, pRight->refSourceName) == 0 &&
         strcmp(pLeft->refSchemaName, pRight->refSchemaName) == 0 &&
         strcmp(pLeft->refDbName, pRight->refDbName) == 0 &&
         strcmp(pLeft->refTableName, pRight->refTableName) == 0 &&
         strcmp(pLeft->refColName, pRight->refColName) == 0;
}

static bool vtResolveTagValueEqual(const STagValue *a, const STagValue *b) {
  if (a == NULL && b == NULL) return true;
  if (a == NULL || b == NULL) return false;
  if (a->type != b->type || a->fromRef != b->fromRef || a->nLen != b->nLen) return false;
  if (a->pData == NULL || b->pData == NULL) return a->pData == b->pData;
  if (a->nLen <= 0) return true;
  return memcmp(a->pData, b->pData, (size_t)a->nLen) == 0;
}

static uint64_t vtResolveComputeContentHash(const SSHashObj *colMap, const SSHashObj *tagMap) {
  uint64_t colXor = 0;
  uint64_t colSum = 0;
  int32_t  nCols = colMap ? tSimpleHashGetSize(colMap) : 0;
  if (colMap != NULL) {
    void   *iter = NULL;
    int32_t slot = 0;
    while ((iter = tSimpleHashIterate(colMap, iter, &slot)) != NULL) {
      col_id_t               cid = *(col_id_t *)tSimpleHashGetKey(iter, NULL);
      const SColResolveItem *item = *(const SColResolveItem **)iter;
      uint64_t               h = 14695981039346656037ULL;
      h = vtResolveHashU64(h, (uint64_t)(uint16_t)cid);
      if (item != NULL) {
        h = vtResolveHashU64(h, item->hasRef ? 1ULL : 0ULL);
        if (item->hasRef) {
          h = vtResolveHashU64(h, (uint64_t)(uint8_t)item->refType);
          h = vtResolveHashCStr(h, item->refSourceName);
          h = vtResolveHashCStr(h, item->refSchemaName);
          h = vtResolveHashCStr(h, item->refDbName);
          h = vtResolveHashCStr(h, item->refTableName);
          h = vtResolveHashCStr(h, item->refColName);
          h = vtResolveHashU64(h, (uint64_t)(uint32_t)item->tagCondLen);
          if (item->tagCondLen > 0 && item->tagCondJson != NULL) {
            h = vtResolveHashBytes(h, item->tagCondJson, (size_t)item->tagCondLen);
          }
        }
      }
      uint64_t mixed = vtResolveMix64(h);
      colXor ^= mixed;
      colSum += mixed;
    }
  }

  uint64_t tagXor = 0;
  uint64_t tagSum = 0;
  int32_t  nTags = tagMap ? tSimpleHashGetSize(tagMap) : 0;
  if (tagMap != NULL) {
    void   *iter = NULL;
    int32_t slot = 0;
    while ((iter = tSimpleHashIterate(tagMap, iter, &slot)) != NULL) {
      col_id_t         cid = *(col_id_t *)tSimpleHashGetKey(iter, NULL);
      const STagValue *tv = *(const STagValue **)iter;
      uint64_t         h = 0xcbf29ce484222325ULL ^ 0x5555555555555555ULL;
      h = vtResolveHashU64(h, (uint64_t)(uint16_t)cid);
      if (tv != NULL) {
        h = vtResolveHashU64(h, (uint64_t)(uint8_t)tv->type);
        h = vtResolveHashU64(h, tv->fromRef ? 1ULL : 0ULL);
        h = vtResolveHashU64(h, (uint64_t)(uint32_t)tv->nLen);
        h = vtResolveHashU64(h, tv->pData != NULL ? 1ULL : 0ULL);
        if (tv->pData != NULL && tv->nLen > 0) {
          h = vtResolveHashBytes(h, tv->pData, (size_t)tv->nLen);
        }
      }
      uint64_t mixed = vtResolveMix64(h);
      tagXor ^= mixed;
      tagSum += mixed;
    }
  }

  uint64_t combined = vtResolveMix64(colXor ^ vtResolveMix64(colSum));
  combined ^= vtResolveMix64(tagXor ^ vtResolveMix64(tagSum) ^ 0x9e3779b97f4a7c15ULL);
  combined ^= vtResolveMix64(((uint64_t)(uint32_t)nCols << 32) | (uint64_t)(uint32_t)nTags);
  return combined;
}

static bool vtResolvePayloadEquals(const SStreamVtResolvePayload *pExisting, SSHashObj *colMap, SSHashObj *tagMap) {
  int32_t aCols = pExisting->colMap ? tSimpleHashGetSize(pExisting->colMap) : 0;
  int32_t bCols = colMap ? tSimpleHashGetSize(colMap) : 0;
  if (aCols != bCols) return false;

  int32_t aTags = pExisting->tagMap ? tSimpleHashGetSize(pExisting->tagMap) : 0;
  int32_t bTags = tagMap ? tSimpleHashGetSize(tagMap) : 0;
  if (aTags != bTags) return false;

  if (aCols > 0) {
    void   *iter = NULL;
    int32_t slot = 0;
    while ((iter = tSimpleHashIterate(pExisting->colMap, iter, &slot)) != NULL) {
      col_id_t                cid = *(col_id_t *)tSimpleHashGetKey(iter, NULL);
      const SColResolveItem  *itemA = *(const SColResolveItem **)iter;
      SColResolveItem       **ppB = (SColResolveItem **)tSimpleHashGet(colMap, &cid, sizeof(cid));
      if (ppB == NULL || !vtResolveColItemEqual(itemA, *ppB)) {
        return false;
      }
    }
  }

  if (aTags > 0) {
    void   *iter = NULL;
    int32_t slot = 0;
    while ((iter = tSimpleHashIterate(pExisting->tagMap, iter, &slot)) != NULL) {
      col_id_t          cid = *(col_id_t *)tSimpleHashGetKey(iter, NULL);
      const STagValue  *tvA = *(const STagValue **)iter;
      STagValue       **ppB = (STagValue **)tSimpleHashGet(tagMap, &cid, sizeof(cid));
      if (ppB == NULL || !vtResolveTagValueEqual(tvA, *ppB)) {
        return false;
      }
    }
  }

  return true;
}

int64_t stStreamVtResolveEstimatePayloadBytes(const SSHashObj *colMap, const SSHashObj *tagMap) {
  int64_t total = (int64_t)sizeof(SStreamVtResolvePayload);
  if (colMap != NULL) {
    total += (int64_t)tSimpleHashGetMemSize(colMap);
    void   *iter = NULL;
    int32_t slot = 0;
    while ((iter = tSimpleHashIterate(colMap, iter, &slot)) != NULL) {
      const SColResolveItem *item = *(const SColResolveItem **)iter;
      total += (int64_t)(sizeof(col_id_t) + POINTER_BYTES);
      if (item != NULL) {
        total += (int64_t)sizeof(SColResolveItem);
        if (item->tagCondJson != NULL && item->tagCondLen > 0) {
          total += (int64_t)item->tagCondLen + 1;
        }
      }
    }
  }
  if (tagMap != NULL) {
    total += (int64_t)tSimpleHashGetMemSize(tagMap);
    void   *iter = NULL;
    int32_t slot = 0;
    while ((iter = tSimpleHashIterate(tagMap, iter, &slot)) != NULL) {
      const STagValue *tv = *(const STagValue **)iter;
      total += (int64_t)(sizeof(col_id_t) + POINTER_BYTES);
      if (tv != NULL) {
        total += (int64_t)sizeof(STagValue);
        if (tv->pData != NULL && tv->nLen > 0) {
          total += (int64_t)tv->nLen;
        }
      }
    }
  }
  return total;
}

int64_t stStreamVtResolveEstimateCacheDeepBytes(const SStreamVTableInfoCache *pCache, int64_t *pSharedBytes,
                                                int64_t *pPrivateBytes) {
  if (pSharedBytes != NULL) *pSharedBytes = 0;
  if (pPrivateBytes != NULL) *pPrivateBytes = 0;
  if (pCache == NULL) return 0;

  int64_t sharedBytes = 0;
  int64_t privateBytes = (int64_t)sizeof(*pCache);
  taosRLockLatch((SRWLatch *)&pCache->lock);
  if (pCache->reqColCids != NULL) {
    privateBytes += (int64_t)sizeof(SArray) + (int64_t)pCache->reqColCids->capacity * (int64_t)pCache->reqColCids->elemSize;
  }
  if (pCache->reqTagCids != NULL) {
    privateBytes += (int64_t)sizeof(SArray) + (int64_t)pCache->reqTagCids->capacity * (int64_t)pCache->reqTagCids->elemSize;
  }
  if (pCache->uidSlice != NULL) {
    privateBytes += (int64_t)sizeof(SArray) + (int64_t)pCache->uidSlice->capacity * (int64_t)pCache->uidSlice->elemSize;
  }
  privateBytes += (int64_t)taosHashGetMemSize(pCache->dbVgInfo);
  if (pCache->uid2Result != NULL) {
    privateBytes += (int64_t)tSimpleHashGetMemSize(pCache->uid2Result);
    void   *iter = NULL;
    int32_t slot = 0;
    while ((iter = tSimpleHashIterate(pCache->uid2Result, iter, &slot)) != NULL) {
      const SVTableResolveResult *pRes = *(const SVTableResolveResult **)iter;
      privateBytes += (int64_t)(sizeof(int64_t) + POINTER_BYTES);
      if (pRes == NULL) continue;
      privateBytes += (int64_t)sizeof(SVTableResolveResult);
      if (pRes->groupTableName != NULL) {
        privateBytes += (int64_t)strlen(pRes->groupTableName) + 1;
      }
      if (pRes->pShared != NULL) {
        sharedBytes += pRes->pShared->bytes;
      } else {
        privateBytes += stStreamVtResolveEstimatePayloadBytes(pRes->colMap, pRes->tagMap) -
                        (int64_t)sizeof(SStreamVtResolvePayload);
      }
    }
  }
  taosRUnLockLatch((SRWLatch *)&pCache->lock);
  if (pSharedBytes != NULL) *pSharedBytes = sharedBytes;
  if (pPrivateBytes != NULL) *pPrivateBytes = privateBytes;
  return sharedBytes + privateBytes;
}

void stStreamVtResolveComputeTagFilterFingerprint(const SNode *pTagCond, const SNode *pTagIndexCond, uint64_t out[2]) {
  if (out == NULL) return;
  if (pTagCond == NULL && pTagIndexCond == NULL) {
    out[0] = 0;
    out[1] = 0;
    return;
  }

  uint64_t h1 = 14695981039346656037ULL;
  uint64_t h2 = 0x84222325cbf29ce4ULL;

  const SNode *nodes[2] = {pTagCond, pTagIndexCond};
  for (int32_t i = 0; i < 2; ++i) {
    uint64_t tag = (uint64_t)(i + 1) * 0x10001ULL;
    h1 = vtResolveHashU64(h1, tag);
    h2 = vtResolveHashU64(h2, tag ^ 0x9e3779b97f4a7c15ULL);
    if (nodes[i] == NULL) {
      h1 = vtResolveHashU64(h1, 0);
      h2 = vtResolveHashU64(h2, 0);
      continue;
    }
    char   *str = NULL;
    int32_t len = 0;
    if (nodesNodeToString(nodes[i], false, &str, &len) == TSDB_CODE_SUCCESS && str != NULL && len > 0) {
      size_t n = strnlen(str, (size_t)len);
      h1 = vtResolveHashBytes(h1, str, n);
      h2 = vtResolveHashBytes(h2, str, n);
      taosMemoryFree(str);
    } else {
      taosMemoryFree(str);
      stWarn("vt_resolve_share: failed to serialize tag filter node, sharing disabled for this reader");
      uintptr_t addr = (uintptr_t)nodes[i];
      h1 = vtResolveHashU64(h1, (uint64_t)addr ^ 0xdeadbeefULL);
      h2 = vtResolveHashU64(h2, (uint64_t)addr ^ 0xcafebabeULL);
    }
  }
  out[0] = vtResolveMix64(h1);
  out[1] = vtResolveMix64(h2);
  if (out[0] == 0 && out[1] == 0) {
    out[0] = 1;
  }
}

static void vtResolveHashSortedCids(const SArray *pCids, bool distinguishNull, uint64_t *pH1, uint64_t *pH2) {
  if (pCids == NULL) {
    if (distinguishNull) {
      uint64_t tag = 1ULL;
      *pH1 = vtResolveHashU64(*pH1, tag);
      *pH2 = vtResolveHashU64(*pH2, tag ^ 0x5a5a5a5a5a5a5a5aULL);
      return;
    }
    // NULL and an empty array both mean "no items"; hash the empty sequence so
    // the two requests share one entry.
    *pH1 = vtResolveHashU64(*pH1, 2ULL);
    *pH2 = vtResolveHashU64(*pH2, 2ULL ^ 0x5a5a5a5a5a5a5a5aULL);
    *pH1 = vtResolveHashU64(*pH1, 0ULL);
    *pH2 = vtResolveHashU64(*pH2, 0ULL);
    return;
  }
  int32_t n = (int32_t)taosArrayGetSize(pCids);
  *pH1 = vtResolveHashU64(*pH1, 2ULL);
  *pH2 = vtResolveHashU64(*pH2, 2ULL ^ 0x5a5a5a5a5a5a5a5aULL);
  if (n <= 0) {
    *pH1 = vtResolveHashU64(*pH1, 0ULL);
    *pH2 = vtResolveHashU64(*pH2, 0ULL);
    return;
  }

  col_id_t  stackBuf[64];
  col_id_t *sorted = (n <= 64) ? stackBuf : (col_id_t *)taosMemoryMalloc((size_t)n * sizeof(col_id_t));
  if (sorted == NULL) {
    // OOM fallback: hash raw order so we never crash.
    for (int32_t i = 0; i < n; ++i) {
      col_id_t cid = *(col_id_t *)taosArrayGet(pCids, i);
      *pH1 = vtResolveHashU64(*pH1, (uint64_t)(uint16_t)cid);
      *pH2 = vtResolveHashU64(*pH2, (uint64_t)(uint16_t)cid ^ 0x3c3c3c3cULL);
    }
    return;
  }
  for (int32_t i = 0; i < n; ++i) {
    sorted[i] = *(col_id_t *)taosArrayGet(pCids, i);
  }
  taosSort(sorted, n, sizeof(col_id_t), vtResolveCompareColId);

  int32_t uniqueCount = 0;
  for (int32_t i = 0; i < n; ++i) {
    if (i > 0 && sorted[i] == sorted[i - 1]) continue;
    ++uniqueCount;
    *pH1 = vtResolveHashU64(*pH1, (uint64_t)(uint16_t)sorted[i]);
    *pH2 = vtResolveHashU64(*pH2, (uint64_t)(uint16_t)sorted[i] ^ 0x3c3c3c3cULL);
  }
  *pH1 = vtResolveHashU64(*pH1, (uint64_t)(uint32_t)uniqueCount);
  *pH2 = vtResolveHashU64(*pH2, (uint64_t)(uint32_t)uniqueCount);
  if (sorted != stackBuf) {
    taosMemoryFree(sorted);
  }
}

void stStreamVtResolveComputeRequestFingerprint(const uint64_t tagFilterFp[2], const SArray *reqColCids,
                                                const SArray *reqTagCids, bool includeOwn, bool requireLocal,
                                                uint64_t out[2]) {
  if (out == NULL) return;
  uint64_t h1 = 14695981039346656037ULL;
  uint64_t h2 = 0x84222325cbf29ce4ULL;
  uint64_t tf0 = tagFilterFp ? tagFilterFp[0] : 0;
  uint64_t tf1 = tagFilterFp ? tagFilterFp[1] : 0;
  h1 = vtResolveHashU64(h1, tf0);
  h1 = vtResolveHashU64(h1, tf1);
  h2 = vtResolveHashU64(h2, tf1);
  h2 = vtResolveHashU64(h2, tf0 ^ 0x9e3779b97f4a7c15ULL);

  uint64_t flags = (includeOwn ? 1ULL : 0ULL) | (requireLocal ? 2ULL : 0ULL);
  h1 = vtResolveHashU64(h1, flags);
  h2 = vtResolveHashU64(h2, flags ^ 0xf0f0f0f0ULL);

  // reqColCids: NULL means "all columns" while empty means "no columns"; must distinguish.
  vtResolveHashSortedCids(reqColCids, true, &h1, &h2);
  // reqTagCids: NULL and empty both mean "no tags".
  vtResolveHashSortedCids(reqTagCids, false, &h1, &h2);

  out[0] = vtResolveMix64(h1);
  out[1] = vtResolveMix64(h2);
}

static void stStreamVtResolvePayloadReleaseLast(SStreamVtResolvePayload *pPayload) {
  if (pPayload == NULL) return;
  int64_t bytes = pPayload->bytes;
  tSimpleHashCleanup(pPayload->colMap);
  tSimpleHashCleanup(pPayload->tagMap);
  taosMemoryFree(pPayload);
  if (bytes > 0) {
    atomic_sub_fetch_64(&gVtResolveShareTotalBytes, bytes);
  }
}

void stStreamVtResolvePayloadUnref(SStreamVtResolvePayload *pPayload) {
  if (pPayload == NULL) return;
  int32_t newRef = atomic_sub_fetch_32(&pPayload->refCount, 1);
  if (newRef == 0) {
    stStreamVtResolvePayloadReleaseLast(pPayload);
  } else if (newRef == 1) {
    // The registry or the last reader dropped its reference; the payload may
    // now be idle. Do not touch pPayload fields here: once this reference is
    // released another thread may drop the final reference and free it.
    atomic_add_fetch_64(&gVtResolveShareIdleSeq, 1);
  }
}

static void stStreamVtResolveDeleteEntry(void *pValue) {
  SStreamVtResolvePayload *pPayload = *(SStreamVtResolvePayload **)pValue;
  atomic_sub_fetch_64(&gVtResolveShareEntryCount, 1);
  stStreamVtResolvePayloadUnref(pPayload);
}

static void stStreamVtResolveDeleteGroup(void *pValue) {
  SVtResolveGroup *pGroup = pValue;
  taosHashCleanup(pGroup->pEntries);
}

static SVtResolveGroup *stStreamVtResolveGetGroupLocked(const SVtResolveGroupKey *pKey, int64_t vtableGen) {
  if (gVtResolveShareMap == NULL) {
    gVtResolveShareMap = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
    if (gVtResolveShareMap == NULL) {
      return NULL;
    }
    taosHashSetFreeFp(gVtResolveShareMap, stStreamVtResolveDeleteGroup);
  }

  SVtResolveGroup *pGroup = taosHashGet(gVtResolveShareMap, pKey, sizeof(*pKey));
  if (pGroup == NULL) {
    SVtResolveGroup group = {.vtableGen = vtableGen};
    group.pEntries = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
    if (group.pEntries == NULL) {
      return NULL;
    }
    taosHashSetFreeFp(group.pEntries, stStreamVtResolveDeleteEntry);
    int32_t code = taosHashPut(gVtResolveShareMap, pKey, sizeof(*pKey), &group, sizeof(group));
    if (code != TSDB_CODE_SUCCESS) {
      taosHashCleanup(group.pEntries);
      qError("failed to register vt_resolve share group vgId:%d suid:%" PRId64 ", code:%d", pKey->vgId, pKey->suid,
             code);
      return NULL;
    }
    return taosHashGet(gVtResolveShareMap, pKey, sizeof(*pKey));
  }
  if (vtableGen < pGroup->vtableGen) {
    return NULL;
  }
  if (vtableGen > pGroup->vtableGen) {
    qDebug("invalidating vt_resolve share cache vgId:%d suid:%" PRId64 ", entries:%d, generation:%" PRId64 " -> %" PRId64,
           pKey->vgId, pKey->suid, taosHashGetSize(pGroup->pEntries), pGroup->vtableGen, vtableGen);
    taosHashClear(pGroup->pEntries);
    pGroup->vtableGen = vtableGen;
  }
  return pGroup;
}

static bool stStreamVtResolveCleanupVgLocked(int32_t vgId, int64_t generationFloor) {
  if (gVtResolveShareMap == NULL) return true;
  SVtResolveGroup *pGroup = NULL;
  bool             success = true;
  while ((pGroup = taosHashIterate(gVtResolveShareMap, pGroup)) != NULL) {
    const SVtResolveGroupKey *pKey = taosHashGetKey(pGroup, NULL);
    if (pKey->vgId == vgId && (generationFloor == 0 || pGroup->vtableGen < generationFloor)) {
      int32_t code = taosHashRemove(gVtResolveShareMap, pKey, sizeof(*pKey));
      if (code != TSDB_CODE_SUCCESS) {
        qError("failed to remove vt_resolve share group vgId:%d suid:%" PRId64 ", code:%d", vgId, pKey->suid, code);
        success = false;
      }
    }
  }
  return success;
}

static bool stStreamVtResolveApplyFloorLocked(int32_t vgId, int64_t vtableGen, int64_t generationFloor) {
  if (gVtResolveShareVgFloors == NULL) {
    gVtResolveShareVgFloors = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), true, HASH_NO_LOCK);
    if (gVtResolveShareVgFloors == NULL) {
      qError("failed to allocate vt_resolve share generation floors, vgId:%d, code:%d", vgId, terrno);
      return false;
    }
  }

  int64_t *pAppliedFloor = taosHashGet(gVtResolveShareVgFloors, &vgId, sizeof(vgId));
  if (pAppliedFloor == NULL) {
    int32_t code = taosHashPut(gVtResolveShareVgFloors, &vgId, sizeof(vgId), &generationFloor, sizeof(generationFloor));
    if (code != TSDB_CODE_SUCCESS) {
      qError("failed to record vt_resolve share generation floor, vgId:%d, code:%d", vgId, code);
      return false;
    }
    return true;
  }
  if (*pAppliedFloor >= generationFloor) {
    return vtableGen >= *pAppliedFloor;
  }
  if (!stStreamVtResolveCleanupVgLocked(vgId, generationFloor)) return false;
  *pAppliedFloor = generationFloor;
  return true;
}

static int64_t stStreamVtResolveEvictIdleLocked(void) {
  if (gVtResolveShareMap == NULL) return 0;
  int64_t seqBefore = atomic_load_64(&gVtResolveShareIdleSeq);
  if (seqBefore == gVtResolveShareNoIdleAtSeq) return 0;
  int64_t          released = 0;
  bool             allRemoved = true;
  SVtResolveGroup *pGroup = NULL;
  while ((pGroup = taosHashIterate(gVtResolveShareMap, pGroup)) != NULL) {
    SStreamVtResolvePayload **ppPayload = NULL;
    while ((ppPayload = taosHashIterate(pGroup->pEntries, ppPayload)) != NULL) {
      SStreamVtResolvePayload *pPayload = *ppPayload;
      if (atomic_load_32(&pPayload->refCount) != 1) {
        continue;
      }
      int64_t     entryBytes = pPayload->bytes;
      size_t      keyLen = 0;
      const void *pKey = taosHashGetKey(ppPayload, &keyLen);
      int32_t     code = taosHashRemove(pGroup->pEntries, pKey, keyLen);
      if (code == TSDB_CODE_SUCCESS) {
        released += entryBytes;
        atomic_add_fetch_64(&gVtResolveShareEvictions, 1);
      } else {
        allRemoved = false;
        qError("failed to evict idle vt_resolve share entry, code:%d", code);
      }
    }
    if (taosHashGetSize(pGroup->pEntries) == 0) {
      const void *pKey = taosHashGetKey(pGroup, NULL);
      int32_t     code = taosHashRemove(gVtResolveShareMap, pKey, sizeof(SVtResolveGroupKey));
      if (code != TSDB_CODE_SUCCESS) {
        allRemoved = false;
        qError("failed to evict empty vt_resolve share group, code:%d", code);
      }
    }
  }
  if (allRemoved) {
    // Any idle transition that happened during the scan bumped IdleSeq past
    // seqBefore, so the next miss will scan again instead of skipping it.
    gVtResolveShareNoIdleAtSeq = seqBefore;
  }
  return released;
}

static void stStreamVtResolveClearLocked(void) {
  if (gVtResolveShareMap != NULL && taosHashGetSize(gVtResolveShareMap) > 0) {
    taosHashClear(gVtResolveShareMap);
    gVtResolveShareNoIdleAtSeq = atomic_load_64(&gVtResolveShareIdleSeq);
  }
  if (gVtResolveShareVgFloors != NULL && taosHashGetSize(gVtResolveShareVgFloors) > 0) {
    taosHashClear(gVtResolveShareVgFloors);
  }
}

void stStreamVtResolveCacheReleaseWhenDisabled(void) {
  if (tsStreamVtResolveShare && tsStreamVtResolveShareSize > 0) {
    return;
  }
  if (atomic_load_64(&gVtResolveShareEntryCount) <= 0) {
    return;
  }
  if (!stStreamVtResolveMapLockAcquire()) {
    return;
  }
  if (!tsStreamVtResolveShare || tsStreamVtResolveShareSize <= 0) {
    stStreamVtResolveClearLocked();
  }
  taosThreadMutexUnlock(&gVtResolveShareMapLock);
}

bool stStreamVtResolveCacheInternChecked(int32_t vgId, int64_t suid, const uint64_t fingerprint[2], int64_t vtableGen,
                                         int64_t generationFloor, int64_t uid, SVTableResolveResult *pRes,
                                         void *pVnode, int64_t (*getRegisteredGeneration)(void *, int64_t)) {
  if (pRes == NULL || pRes->pShared != NULL) {
    return false;
  }

  if (!tsStreamVtResolveShare || tsStreamVtResolveShareSize <= 0) {
    stStreamVtResolveCacheReleaseWhenDisabled();
    return false;
  }

  if (vtableGen < generationFloor) {
    // Stale generation: reject before paying the full payload estimate/hash.
    return false;
  }

  int64_t payloadBytes = stStreamVtResolveEstimatePayloadBytes(pRes->colMap, pRes->tagMap);
  if (payloadBytes <= 0 || payloadBytes > tsStreamVtResolveShareSize) {
    return false;
  }
  uint64_t contentHash = vtResolveComputeContentHash(pRes->colMap, pRes->tagMap);

  if (!stStreamVtResolveMapLockAcquire()) {
    return false;
  }

  if (!tsStreamVtResolveShare || tsStreamVtResolveShareSize <= 0) {
    stStreamVtResolveClearLocked();
    taosThreadMutexUnlock(&gVtResolveShareMapLock);
    return false;
  }

  if (getRegisteredGeneration != NULL && (vtableGen == 0 || getRegisteredGeneration(pVnode, suid) != vtableGen)) {
    taosThreadMutexUnlock(&gVtResolveShareMapLock);
    return false;
  }

  if (!stStreamVtResolveApplyFloorLocked(vgId, vtableGen, generationFloor)) {
    taosThreadMutexUnlock(&gVtResolveShareMapLock);
    return false;
  }

  SVtResolveGroupKey groupKey;
  memset(&groupKey, 0, sizeof(groupKey));
  groupKey.vgId = vgId;
  groupKey.suid = suid;

  SVtResolveGroup *pGroup = stStreamVtResolveGetGroupLocked(&groupKey, vtableGen);
  if (pGroup == NULL) {
    taosThreadMutexUnlock(&gVtResolveShareMapLock);
    return false;
  }

  SVtResolveEntryKey entryKey;
  memset(&entryKey, 0, sizeof(entryKey));
  entryKey.uid = uid;
  if (fingerprint != NULL) {
    entryKey.fingerprint[0] = fingerprint[0];
    entryKey.fingerprint[1] = fingerprint[1];
  }

  SStreamVtResolvePayload **ppExisting = taosHashGet(pGroup->pEntries, &entryKey, sizeof(entryKey));
  if (ppExisting != NULL && *ppExisting != NULL) {
    SStreamVtResolvePayload *pExisting = *ppExisting;
    if (pExisting->contentHash == contentHash && vtResolvePayloadEquals(pExisting, pRes->colMap, pRes->tagMap)) {
      atomic_add_fetch_32(&pExisting->refCount, 1);
      atomic_add_fetch_64(&gVtResolveShareHits, 1);
      taosThreadMutexUnlock(&gVtResolveShareMapLock);

      SSHashObj *oldColMap = pRes->colMap;
      SSHashObj *oldTagMap = pRes->tagMap;
      pRes->pShared = pExisting;
      pRes->colMap = pExisting->colMap;
      pRes->tagMap = pExisting->tagMap;
      tSimpleHashCleanup(oldColMap);
      tSimpleHashCleanup(oldTagMap);
      return true;
    }
    // Remote multi-hop change under the same local vtableGen: evict the stale
    // registry slot first (readers still pinning pExisting stay untouched).
    int32_t removeCode = taosHashRemove(pGroup->pEntries, &entryKey, sizeof(entryKey));
    if (removeCode != TSDB_CODE_SUCCESS) {
      qError("failed to remove stale vt_resolve share entry vgId:%d uid:%" PRId64 ", code:%d", vgId, uid,
             removeCode);
    }
  }

  int64_t budget = tsStreamVtResolveShareSize;
  if (payloadBytes > budget - atomic_load_64(&gVtResolveShareTotalBytes)) {
    (void)stStreamVtResolveEvictIdleLocked();
    if (payloadBytes > budget - atomic_load_64(&gVtResolveShareTotalBytes)) {
      taosThreadMutexUnlock(&gVtResolveShareMapLock);
      return false;
    }
    // Idle eviction may have removed an empty group; re-acquire cleanly.
    pGroup = stStreamVtResolveGetGroupLocked(&groupKey, vtableGen);
    if (pGroup == NULL) {
      taosThreadMutexUnlock(&gVtResolveShareMapLock);
      return false;
    }
  }

  SStreamVtResolvePayload *pNew = taosMemoryCalloc(1, sizeof(*pNew));
  if (pNew == NULL) {
    taosThreadMutexUnlock(&gVtResolveShareMapLock);
    return false;
  }
  pNew->colMap = pRes->colMap;
  pNew->tagMap = pRes->tagMap;
  pNew->refCount = 2;  // 1 registry + 1 caller SVTableResolveResult
  pNew->bytes = payloadBytes;
  pNew->vtableGen = vtableGen;
  pNew->contentHash = contentHash;

  int32_t code = taosHashPut(pGroup->pEntries, &entryKey, sizeof(entryKey), &pNew, POINTER_BYTES);
  if (code != TSDB_CODE_SUCCESS) {
    // Caller keeps ownership of pRes->colMap/tagMap; free only the shell.
    taosMemoryFree(pNew);
    taosThreadMutexUnlock(&gVtResolveShareMapLock);
    return false;
  }

  atomic_add_fetch_64(&gVtResolveShareTotalBytes, payloadBytes);
  atomic_add_fetch_64(&gVtResolveShareEntryCount, 1);
  atomic_add_fetch_64(&gVtResolveShareMisses, 1);
  pRes->pShared = pNew;
  taosThreadMutexUnlock(&gVtResolveShareMapLock);
  return true;
}

bool stStreamVtResolveCacheIntern(int32_t vgId, int64_t suid, const uint64_t fingerprint[2], int64_t vtableGen,
                                  int64_t uid, SVTableResolveResult *pRes) {
  return stStreamVtResolveCacheInternChecked(vgId, suid, fingerprint, vtableGen, 0, uid, pRes, NULL, NULL);
}

void stStreamVtResolveCacheCleanupVg(int32_t vgId) {
  if (!stStreamVtResolveMapLockAcquire()) {
    return;
  }
  if (stStreamVtResolveCleanupVgLocked(vgId, 0) && gVtResolveShareVgFloors != NULL &&
      taosHashGet(gVtResolveShareVgFloors, &vgId, sizeof(vgId)) != NULL) {
    int32_t code = taosHashRemove(gVtResolveShareVgFloors, &vgId, sizeof(vgId));
    if (code != TSDB_CODE_SUCCESS) {
      qError("failed to remove vt_resolve share generation floor, vgId:%d, code:%d", vgId, code);
    }
  }
  taosThreadMutexUnlock(&gVtResolveShareMapLock);
}

void stStreamVtResolveCacheCleanupSuid(int32_t vgId, int64_t suid, int64_t dropGen) {
  if (!stStreamVtResolveMapLockAcquire()) {
    return;
  }
  if (gVtResolveShareMap != NULL) {
    SVtResolveGroupKey key;
    memset(&key, 0, sizeof(key));
    key.vgId = vgId;
    key.suid = suid;
    SVtResolveGroup *pGroup = taosHashGet(gVtResolveShareMap, &key, sizeof(key));
    if (pGroup != NULL && pGroup->vtableGen < dropGen) {
      int32_t code = taosHashRemove(gVtResolveShareMap, &key, sizeof(key));
      qDebug("drop vt_resolve share group vgId:%d suid:%" PRId64 ", generation:%" PRId64 ", code:%d", vgId, suid,
             dropGen, code);
    }
  }
  taosThreadMutexUnlock(&gVtResolveShareMapLock);
}

void stStreamVtResolveCacheClearAll(void) {
  if (!stStreamVtResolveMapLockAcquire()) {
    return;
  }
  if (gVtResolveShareMap != NULL) {
    taosHashClear(gVtResolveShareMap);
    gVtResolveShareNoIdleAtSeq = atomic_load_64(&gVtResolveShareIdleSeq);
  }
  if (gVtResolveShareVgFloors != NULL) {
    taosHashClear(gVtResolveShareVgFloors);
  }
  atomic_store_64(&gVtResolveShareHits, 0);
  atomic_store_64(&gVtResolveShareMisses, 0);
  atomic_store_64(&gVtResolveShareEvictions, 0);
  taosThreadMutexUnlock(&gVtResolveShareMapLock);
}

int64_t stStreamVtResolveCacheGetTotalBytes(void) { return atomic_load_64(&gVtResolveShareTotalBytes); }

void stStreamVtResolveCacheGetStats(SStreamVtResolveShareStats *pStats) {
  if (pStats == NULL) return;
  pStats->totalBytes = atomic_load_64(&gVtResolveShareTotalBytes);
  pStats->budgetBytes = tsStreamVtResolveShareSize;
  pStats->entryCount = atomic_load_64(&gVtResolveShareEntryCount);
  pStats->hits = atomic_load_64(&gVtResolveShareHits);
  pStats->misses = atomic_load_64(&gVtResolveShareMisses);
  pStats->evictions = atomic_load_64(&gVtResolveShareEvictions);
}

int32_t streamVTableInfoCacheInit(SStreamVTableInfoCache *pCache) {
  if (pCache == NULL) return TSDB_CODE_INVALID_PARA;
  taosInitRWLatch(&pCache->lock);
  // reqColCids / reqTagCids are NULL until the first commit. NULL means
  // "resolve all columns" downstream; an empty array would mean "resolve
  // zero columns" and produce a false diff on recheck.
  pCache->reqColCids  = NULL;
  pCache->reqTagCids  = NULL;
  pCache->uid2Result  = tSimpleHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT));
  pCache->dbVgInfo    = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
  // Reference results are cached by the call-private resolve view
  // (streamResolveCacheInit / streamResolveCacheEnableRefCache), so a
  // reader-lifetime hash here would be allocated and never written. Both
  // lookup and insert skip a NULL tblRefCache.
  pCache->tblRefCache = NULL;
  pCache->uidSlice    = taosArrayInit(64, sizeof(int64_t));
  pCache->sliceCursor = 0;
  pCache->terminalError = TSDB_CODE_SUCCESS;
  pCache->lastCheckMs = 0;
  pCache->genFloorSeen = 0;
  pCache->valid       = false;
  pCache->bytesEstimate = 0;
  pCache->bytesSampledAtUs = 0;
  if (!pCache->uid2Result || !pCache->dbVgInfo || !pCache->uidSlice) {
    streamVTableInfoCacheDestroy(pCache);
    return terrno;
  }
  tSimpleHashSetFreeFp(pCache->uid2Result, streamVTableResolveResultDestroy);
  return 0;
}

void streamVTableResolveResultDestroy(void *ptr) {
  if (!ptr) return;
  SVTableResolveResult *pRes = *(SVTableResolveResult **)ptr;
  if (pRes == NULL) return;
  if (pRes->pShared != NULL) {
    stStreamVtResolvePayloadUnref(pRes->pShared);
    pRes->pShared = NULL;
    pRes->colMap = NULL;
    pRes->tagMap = NULL;
  } else {
    tSimpleHashCleanup(pRes->colMap);
    tSimpleHashCleanup(pRes->tagMap);
  }
  taosMemoryFree(pRes->groupTableName);
  taosMemoryFree(pRes);
}

void streamVTableInfoCacheDestroy(SStreamVTableInfoCache *pCache) {
  if (!pCache) return;
  tSimpleHashCleanup(pCache->uid2Result);
  taosArrayDestroy(pCache->reqColCids);
  taosArrayDestroy(pCache->reqTagCids);
  taosArrayDestroy(pCache->uidSlice);
  if (pCache->dbVgInfo) {
    void *iter = taosHashIterate(pCache->dbVgInfo, NULL);
    while (iter != NULL) {
      tFreeSUsedbRsp((SUseDbRsp *)iter);
      iter = taosHashIterate(pCache->dbVgInfo, iter);
    }
    taosHashCleanup(pCache->dbVgInfo);
  }
  taosHashCleanup(pCache->tblRefCache);
  pCache->uid2Result  = NULL;
  pCache->reqColCids  = NULL;
  pCache->reqTagCids  = NULL;
  pCache->dbVgInfo    = NULL;
  pCache->tblRefCache = NULL;
  pCache->uidSlice    = NULL;
  pCache->sliceCursor = 0;
  pCache->genFloorSeen = 0;
  pCache->valid       = false;
}

bool stDiscardUnusedBufferPagesEx(void *ptr, size_t size, size_t *pResidentBytes) {
  if (pResidentBytes != NULL) *pResidentBytes = 0;
#if defined(LINUX) && defined(MADV_DONTNEED)
  long pageSize = sysconf(_SC_PAGESIZE);
  if (ptr == NULL || pageSize <= 0 || size < (size_t)pageSize) return true;
  size_t page = (size_t)pageSize;
  size_t leading = (page - (uintptr_t)ptr % page) % page;
  if (leading >= size) return true;
  unsigned char *start = (unsigned char *)ptr + leading;
  size_t pages = (size - leading) / page;
  if (pages == 0) return true;
  if (pResidentBytes == NULL) {
    return madvise(start, pages * page, MADV_DONTNEED) == 0;
  }
  size_t resident = 0;
  bool allOk = true;
  unsigned char states[128];
  // Exclude partial pages shared with the allocator or other allocations.
  while (pages > 0) {
    size_t count = pages < sizeof(states) ? pages : sizeof(states);
    size_t length = count * page;
    bool haveMincore = (mincore(start, length, states) == 0);
    if (madvise(start, length, MADV_DONTNEED) == 0) {
      if (haveMincore) {
        for (size_t i = 0; i < count; ++i) resident += (states[i] & 1) != 0;
      }
    } else {
      allOk = false;
    }
    start += length;
    pages -= count;
  }
  *pResidentBytes = resident * page;
  return allOk;
#else
  (void)ptr;
  (void)size;
  return true;
#endif
}

size_t stDiscardUnusedBufferPages(void *ptr, size_t size) {
  size_t resident = 0;
  (void)stDiscardUnusedBufferPagesEx(ptr, size, &resident);
  return resident;
}

static void releaseStreamReaderInfo(void* p) {
  if (p == NULL) return;
  SStreamTriggerReaderInfo* pInfo = (SStreamTriggerReaderInfo*)p;
  taosArrayDestroy(pInfo->timeAlignWidthTxns);
  taosHashCleanup(pInfo->pTimeAlignScans);
  pInfo->pTimeAlignScans = NULL;
  taosHashCleanup(pInfo->pTimeAlignRounds);
  pInfo->pTimeAlignRounds = NULL;
  taosHashCleanup(pInfo->streamTaskMap);
  taosHashCleanup(pInfo->groupIdMap);
  taosArrayDestroy(pInfo->pendingGroupColRefresh);
  pInfo->pendingGroupColRefresh = NULL;
  if (pInfo->groupColRefreshCursor != NULL) {
    pInfo->storageApi.metaFn.closeCtbCursor(pInfo->groupColRefreshCursor);
    pInfo->groupColRefreshCursor = NULL;
  }
  taosMemoryFreeClear(pInfo->walMetaRspCache);
  pInfo->walMetaRspCacheLen = 0;
  pInfo->streamTaskMap = NULL;

  if (pInfo->pSharedPlan == NULL) {
    nodesDestroyNode((SNode*)(pInfo->triggerAst));
    nodesDestroyNode((SNode*)(pInfo->calcAst));
    nodesDestroyList(pInfo->partitionCols);
    nodesDestroyList(pInfo->pRollupTagCols);
  }
  blockDataDestroy(pInfo->triggerResBlock);
  blockDataDestroy(pInfo->calcResBlock);
  blockDataDestroy(pInfo->tsBlock);
  taosArrayDestroy(pInfo->tsSchemas);
  destroyExprInfo(pInfo->pExprInfoTriggerTag, pInfo->numOfExprTriggerTag);
  taosMemoryFreeClear(pInfo->pExprInfoTriggerTag);
  destroyExprInfo(pInfo->pExprInfoCalcTag, pInfo->numOfExprCalcTag);
  taosMemoryFreeClear(pInfo->pExprInfoCalcTag);
  tSimpleHashCleanup(pInfo->uidHashTrigger);
  tSimpleHashCleanup(pInfo->uidHashCalc);
  qStreamDestroyTableInfo(&pInfo->tableList);
  qStreamDestroyTableInfo(&pInfo->vSetTableList);
  filterFreeInfo(pInfo->pFilterInfo);
  pInfo->pFilterInfo = NULL;
  if (pInfo->pFilterConditions != NULL) {
    nodesDestroyNode(pInfo->pFilterConditions);
    pInfo->pFilterConditions = NULL;
  }
  blockDataDestroy(pInfo->extendedWalBlock[0]);
  blockDataDestroy(pInfo->extendedWalBlock[1]);
  blockDataDestroy(pInfo->triggerBlock);
  pInfo->triggerBlock = NULL;
  blockDataDestroy(pInfo->calcBlock);
  pInfo->calcBlock = NULL;
  blockDataDestroy(pInfo->metaBlock);
  pInfo->metaBlock = NULL;
  taosHashCleanup(pInfo->triggerTableSchemaMapVTable);
  taosMemoryFreeClear(pInfo->triggerTableSchema);
  taosHashCleanup(pInfo->pTableMetaCacheTrigger);
  taosHashCleanup(pInfo->pTableMetaCacheCalc);
  taosHashCleanup(pInfo->pStateHistoryTagVersions);
  taosHashCleanup(pInfo->pStateHistoryValidation);
  taosArrayDestroy(pInfo->pStateHistoryGroups);
  taosHashCleanup(pInfo->pWalTagSnapshots);
  taosHashCleanup(pInfo->pWalTagSnapshotVersions);
  taosHashCleanup(pInfo->pWalTagVersions);
  if (pInfo->vtbCache) {
    streamVTableInfoCacheDestroy(pInfo->vtbCache);
    taosMemoryFreeClear(pInfo->vtbCache);
  }
  taosMemoryFreeClear(pInfo->extraErrMsg);
  if (pInfo->pSharedPlan != NULL) {
    stSharedTriggerPlanRelease(pInfo->pSharedPlan);
    pInfo->pSharedPlan = NULL;
  }
  taosMemoryFree(pInfo);
}

typedef struct SStreamReaderCalcPlan {
  int32_t refs;
  char*   text;
} SStreamReaderCalcPlan;

static void releaseReaderCalcPlan(SStreamReaderCalcPlan* pPlan) {
  if (pPlan != NULL && atomic_sub_fetch_32(&pPlan->refs, 1) == 0) {
    taosMemoryFree(pPlan->text);
    taosMemoryFree(pPlan);
  }
}

static SStreamReaderCalcPlan* createReaderCalcPlan(const char* text) {
  if (text == NULL) {
    terrno = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  SStreamReaderCalcPlan* pPlan = taosMemoryCalloc(1, sizeof(SStreamReaderCalcPlan));
  if (pPlan == NULL) return NULL;
  pPlan->refs = 1;
  pPlan->text = taosStrdup(text);
  if (pPlan->text == NULL) {
    releaseReaderCalcPlan(pPlan);
    return NULL;
  }
  return pPlan;
}

static void releaseStreamReaderCalcInfo(void* p) {
  if (p == NULL) return;
  SStreamTriggerReaderCalcInfo* pInfo = (SStreamTriggerReaderCalcInfo*)p;
  if (pInfo == NULL) return;
  nodesDestroyNode((SNode*)(pInfo->calcAst));
  qDestroyTask(pInfo->pTaskInfo);
  releaseReaderCalcPlan(pInfo->pCalcPlanOwner);
  pInfo->pCalcPlanOwner = NULL;
  pInfo->calcScanPlan = NULL;
  pInfo->pTaskInfo = NULL;
  nodesDestroyNode((SNode*)pInfo->tsConditions);
  filterFreeInfo(pInfo->pFilterInfo);
  taosArrayDestroy(pInfo->fetchResults);

  stReaderClearDimensionBatch(pInfo);
  tDestroyStRtFuncInfo(&pInfo->rtInfo.funcInfo);
  tDestroyStreamContextPolicy(&pInfo->tmpRtFuncInfo.pContextPolicy);
  tDestroyStreamAncestorContext(&pInfo->tmpRtFuncInfo.pAncestorContext);
  taosArrayDestroy(pInfo->tmpRtFuncInfo.pStreamPesudoFuncVals);
  taosMemoryFree(pInfo);
}

int32_t qStreamBuildSchema(SArray* schemas, int8_t type, int32_t bytes, col_id_t colId) {
  SSchema* pSchema = taosArrayReserve(schemas, 1);
  if (pSchema == NULL) {
    return terrno;
  }
  pSchema->type = type;
  pSchema->bytes = bytes;
  pSchema->colId = colId;
  return 0;
}

static void releaseGroupIdMap(void* p) {
  if (p == NULL) return;
  SArray* gInfo = *((SArray**)p);
  if (gInfo == NULL) return;
  taosArrayDestroyEx(gInfo, tDestroySStreamGroupValue);
}

SHashObj* qStreamCreateGroupValueMap(SHashLockTypeE lockType) {
  SHashObj* groups = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, lockType);
  taosHashSetFreeFp(groups, releaseGroupIdMap);
  return groups;
}

static int32_t setColIdForCalcResBlock(SNodeList* colList, SArray* pDataBlock){
  int32_t  code = 0;
  int32_t  lino = 0;
  SNode*  nodeItem = NULL;
  FOREACH(nodeItem, colList) {
    SNode*           pNode = ((STargetNode*)nodeItem)->pExpr;
    int32_t          slotId = ((STargetNode*)nodeItem)->slotId;
    SColumnInfoData* pColData = taosArrayGet(pDataBlock, slotId);
    STREAM_CHECK_NULL_GOTO(pColData, terrno);

    if (nodeType(pNode) == QUERY_NODE_FUNCTION){
      SFunctionNode* pFuncNode = (SFunctionNode*)pNode;
      STREAM_CHECK_CONDITION_GOTO(pFuncNode->funcType != FUNCTION_TYPE_TBNAME, TSDB_CODE_INVALID_PARA);
      pColData->info.colId = -1;
    } else if (nodeType(pNode) == QUERY_NODE_COLUMN) {
      SColumnNode*     valueNode = (SColumnNode*)(pNode);
      pColData->info.colId = valueNode->colId;
    } else {
      code = TSDB_CODE_INVALID_PARA;
      goto end;
    }
  }
end:
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

static void freeTagCache(void* pData){
  if (pData == NULL) return;
  SArray* tagCache = *(SArray**)pData;
  taosArrayDestroyP(tagCache, taosMemFree);
}

static void freeSchema(void* pData){
  if (pData == NULL) return;
  STSchema* schema = *(STSchema**)pData;
  taosMemoryFree(schema);
}

bool qStreamPartitionByTbname(SNodeList* pGroupList) {
  SNode* pNode = NULL;
  FOREACH(pNode, pGroupList) {
    if ((nodeType(pNode) == QUERY_NODE_FUNCTION &&
         strcmp(((SFunctionNode*)pNode)->functionName, "tbname") == 0) ||
        (nodeType(pNode) == QUERY_NODE_COLUMN &&
         ((SColumnNode*)pNode)->colType == COLUMN_TYPE_TBNAME)) {
      return true;
    }
  }
  return false;
}

static SStreamTriggerReaderInfo* createStreamReaderInfoShared(void* pTask, const SStreamReaderDeployMsg* pMsg) {
  int32_t code = 0;
  int32_t lino = 0;

  SStreamTriggerReaderInfo* info = taosMemoryCalloc(1, sizeof(*info));
  STREAM_CHECK_NULL_GOTO(info, terrno);

  info->lock = 0;
  info->pTask = pTask;
  info->timeAlignConsumer = pMsg->msg.trigger.timeAlignConsumer;
  info->requireLocalVtableRefs = pMsg->msg.trigger.requireLocalVtableRefs;
  info->tableType = pMsg->msg.trigger.triggerTblType;
  info->isVtableStream = pMsg->msg.trigger.isTriggerTblVirt;
  info->suid = pMsg->msg.trigger.triggerTblSuid;
  info->uid = pMsg->msg.trigger.triggerTblUid;
  info->deleteReCalc = pMsg->msg.trigger.deleteReCalc;
  info->deleteOutTbl = pMsg->msg.trigger.deleteOutTbl;

  SStreamReaderTask* pReaderTask = (SStreamReaderTask*)pTask;
  code = stSharedTriggerPlanAcquire(pReaderTask->task.streamId, pMsg, &info->pSharedPlan);
  if (code != TSDB_CODE_SUCCESS) {
    /* The caller checks the NULL return against terrno; publish the real code
     * so a shared-plan build failure is not reported as success. */
    terrno = code;
    lino = __LINE__;
    goto end;
  }

  info->triggerAst = info->pSharedPlan->triggerAst;
  info->calcAst = info->pSharedPlan->calcCacheAst;
  info->partitionCols = info->pSharedPlan->partitionCols;
  info->pRollupTagCols = info->pSharedPlan->rollupTagCols;
  info->groupByTbname = info->pSharedPlan->groupByTbname;
  info->isRollupReader = info->pSharedPlan->isRollupReader;
  info->twindows = info->pSharedPlan->twindows;
  if (info->isRollupReader) {
    info->tableList.uIdMapMode = UIDMAP_MULTI;
  }

  info->pTagCond = info->triggerAst->pTagCond;
  info->pTagIndexCond = info->triggerAst->pTagIndexCond;

  /* filterInitFromNode rewrites its input tree in place; the shared AST is
   * immutable, so initialise the filter from a private clone. pConditions must
   * reference the same (rewritten) tree as in the non-shared path because later
   * scans walk it as the effective filter condition. */
  if (info->triggerAst->pNode->pConditions != NULL) {
    code = nodesCloneNode((SNode*)info->triggerAst->pNode->pConditions, &info->pFilterConditions);
    if (code != TSDB_CODE_SUCCESS) {
      lino = __LINE__;
      goto end;
    }
    info->pConditions = info->pFilterConditions;
  }
  code = filterInitFromNode(info->pFilterConditions, &info->pFilterInfo, 0, NULL);
  if (code != TSDB_CODE_SUCCESS) {
    lino = __LINE__;
    goto end;
  }

  info->triggerCols = ((STableScanPhysiNode*)(info->triggerAst->pNode))->scan.pScanCols;
  STREAM_CHECK_NULL_GOTO(info->triggerCols, TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);
  SDataBlockDescNode* pDescNode =
      ((STableScanPhysiNode*)(info->triggerAst->pNode))->scan.node.pOutputDataBlockDesc;
  info->triggerResBlock = createDataBlockFromDescNode(pDescNode);
  STREAM_CHECK_NULL_GOTO(info->triggerResBlock, TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);

  info->triggerPseudoCols = ((STableScanPhysiNode*)(info->triggerAst->pNode))->scan.pScanPseudoCols;
  if (info->triggerPseudoCols != NULL) {
    code = createExprInfo(info->triggerPseudoCols, NULL, &info->pExprInfoTriggerTag,
                          &info->numOfExprTriggerTag);
    if (code != TSDB_CODE_SUCCESS) {
      lino = __LINE__;
      goto end;
    }
  }
  code = setColIdForCalcResBlock(info->triggerPseudoCols, info->triggerResBlock->pDataBlock);
  if (code != TSDB_CODE_SUCCESS) {
    lino = __LINE__;
    goto end;
  }
  code = setColIdForCalcResBlock(info->triggerCols, info->triggerResBlock->pDataBlock);
  if (code != TSDB_CODE_SUCCESS) {
    lino = __LINE__;
    goto end;
  }

  if (info->calcAst != NULL) {
    SDataBlockDescNode* pCalcDesc =
        ((STableScanPhysiNode*)(info->calcAst->pNode))->scan.node.pOutputDataBlockDesc;
    info->calcResBlock = createDataBlockFromDescNode(pCalcDesc);
    STREAM_CHECK_NULL_GOTO(info->calcResBlock, TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);

    SNodeList* pseudoCols = ((STableScanPhysiNode*)(info->calcAst->pNode))->scan.pScanPseudoCols;
    if (pseudoCols != NULL) {
      code = createExprInfo(pseudoCols, NULL, &info->pExprInfoCalcTag, &info->numOfExprCalcTag);
      if (code != TSDB_CODE_SUCCESS) {
        lino = __LINE__;
        goto end;
      }
    }
    SNodeList* pScanCols = ((STableScanPhysiNode*)(info->calcAst->pNode))->scan.pScanCols;
    code = setColIdForCalcResBlock(pseudoCols, info->calcResBlock->pDataBlock);
    if (code != TSDB_CODE_SUCCESS) {
      lino = __LINE__;
      goto end;
    }
    code = setColIdForCalcResBlock(pScanCols, info->calcResBlock->pDataBlock);
    if (code != TSDB_CODE_SUCCESS) {
      lino = __LINE__;
      goto end;
    }
    code = createOneDataBlock(info->calcResBlock, false, &info->calcBlock);
    if (code != TSDB_CODE_SUCCESS) {
      lino = __LINE__;
      goto end;
    }
    SColumnInfoData idata = createColumnInfoData(TSDB_DATA_TYPE_BIGINT, LONG_BYTES, INT16_MIN);
    code = blockDataAppendColInfo(info->calcBlock, &idata);
    if (code != TSDB_CODE_SUCCESS) {
      lino = __LINE__;
      goto end;
    }
    info->pTableMetaCacheCalc =
        taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_ENTRY_LOCK);
    STREAM_CHECK_NULL_GOTO(info->pTableMetaCacheCalc, terrno);
    taosHashSetFreeFp(info->pTableMetaCacheCalc, freeTagCache);
  }

  info->tsSchemas = taosArrayInit(4, sizeof(SSchema));
  STREAM_CHECK_NULL_GOTO(info->tsSchemas, terrno);
  code = qStreamBuildSchema(info->tsSchemas, TSDB_DATA_TYPE_TIMESTAMP, LONG_BYTES,
                            PRIMARYKEY_TIMESTAMP_COL_ID);
  if (code != TSDB_CODE_SUCCESS) {
    lino = __LINE__;
    goto end;
  }
  code = createDataBlockForTs(&info->tsBlock);
  if (code != TSDB_CODE_SUCCESS) {
    lino = __LINE__;
    goto end;
  }
  info->groupIdMap = qStreamCreateGroupValueMap(HASH_ENTRY_LOCK);
  STREAM_CHECK_NULL_GOTO(info->groupIdMap, terrno);
  info->streamTaskMap =
      taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_ENTRY_LOCK);
  STREAM_CHECK_NULL_GOTO(info->streamTaskMap, terrno);
  taosHashSetFreeFp(info->streamTaskMap, releaseStreamTask);
  info->pTableMetaCacheTrigger =
      taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_ENTRY_LOCK);
  STREAM_CHECK_NULL_GOTO(info->pTableMetaCacheTrigger, terrno);
  taosHashSetFreeFp(info->pTableMetaCacheTrigger, freeTagCache);
  info->triggerTableSchemaMapVTable =
      taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_ENTRY_LOCK);
  STREAM_CHECK_NULL_GOTO(info->triggerTableSchemaMapVTable, terrno);
  taosHashSetFreeFp(info->triggerTableSchemaMapVTable, freeSchema);

  code = createOneDataBlock(info->triggerResBlock, false, &info->triggerBlock);
  if (code != TSDB_CODE_SUCCESS) {
    lino = __LINE__;
    goto end;
  }
  SColumnInfoData idata = createColumnInfoData(TSDB_DATA_TYPE_BIGINT, LONG_BYTES, INT16_MIN);
  code = blockDataAppendColInfo(info->triggerBlock, &idata);
  if (code != TSDB_CODE_SUCCESS) {
    lino = __LINE__;
    goto end;
  }

  info->vtbCache = taosMemoryCalloc(1, sizeof(SStreamVTableInfoCache));
  STREAM_CHECK_NULL_GOTO(info->vtbCache, terrno);
  code = streamVTableInfoCacheInit(info->vtbCache);
  if (code != TSDB_CODE_SUCCESS) {
    lino = __LINE__;
    goto end;
  }

  return info;

end:
  STREAM_PRINT_LOG_END(code, lino);
  if (code != 0) {
    releaseStreamReaderInfo(info);
    info = NULL;
  }
  return info;
}

static SStreamTriggerReaderInfo* createStreamReaderInfo(void* pTask, const SStreamReaderDeployMsg* pMsg) {
  if (stSharedPlanEnabled()) {
    return createStreamReaderInfoShared(pTask, pMsg);
  }

  int32_t    code = 0;
  int32_t    lino = 0;

  SStreamTriggerReaderInfo* sStreamReaderInfo = taosMemoryCalloc(1, sizeof(SStreamTriggerReaderInfo));
  STREAM_CHECK_NULL_GOTO(sStreamReaderInfo, terrno);

  sStreamReaderInfo->lock = 0;
  sStreamReaderInfo->pTask = pTask;
  sStreamReaderInfo->timeAlignConsumer = pMsg->msg.trigger.timeAlignConsumer;
  sStreamReaderInfo->requireLocalVtableRefs = pMsg->msg.trigger.requireLocalVtableRefs;
  sStreamReaderInfo->tableType = pMsg->msg.trigger.triggerTblType;
  sStreamReaderInfo->isVtableStream = pMsg->msg.trigger.isTriggerTblVirt;

  sStreamReaderInfo->suid = pMsg->msg.trigger.triggerTblSuid;
  sStreamReaderInfo->uid = pMsg->msg.trigger.triggerTblUid;

  ST_TASK_DLOG("pMsg->msg.trigger.deleteReCalc: %d", pMsg->msg.trigger.deleteReCalc);
  sStreamReaderInfo->deleteReCalc = pMsg->msg.trigger.deleteReCalc;
  sStreamReaderInfo->deleteOutTbl = pMsg->msg.trigger.deleteOutTbl;
  // process triggerScanPlan
  STREAM_CHECK_RET_GOTO(
      nodesStringToNode(pMsg->msg.trigger.triggerScanPlan, (SNode**)(&sStreamReaderInfo->triggerAst)));
  if (sStreamReaderInfo->triggerAst != NULL) {
    STREAM_CHECK_CONDITION_GOTO(
        QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN != nodeType(sStreamReaderInfo->triggerAst->pNode) &&
            QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN != nodeType(sStreamReaderInfo->triggerAst->pNode),
        TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);
    sStreamReaderInfo->pTagCond = sStreamReaderInfo->triggerAst->pTagCond;
    sStreamReaderInfo->pTagIndexCond = sStreamReaderInfo->triggerAst->pTagIndexCond;
    if (tsStreamVtResolveShare && tsStreamVtResolveShareSize > 0 && sStreamReaderInfo->isVtableStream) {
      stStreamVtResolveComputeTagFilterFingerprint(sStreamReaderInfo->pTagCond, sStreamReaderInfo->pTagIndexCond,
                                                   sStreamReaderInfo->tagFilterFingerprint);
      sStreamReaderInfo->tagFilterFingerprintValid = true;
    }
    sStreamReaderInfo->pConditions = sStreamReaderInfo->triggerAst->pNode->pConditions;
    STREAM_CHECK_RET_GOTO(filterInitFromNode(sStreamReaderInfo->pConditions, &sStreamReaderInfo->pFilterInfo, 0, NULL));
    STREAM_CHECK_RET_GOTO(nodesStringToList(pMsg->msg.trigger.partitionCols, &sStreamReaderInfo->partitionCols));
    sStreamReaderInfo->twindows = ((STableScanPhysiNode*)(sStreamReaderInfo->triggerAst->pNode))->scanRange;
    sStreamReaderInfo->triggerCols = ((STableScanPhysiNode*)(sStreamReaderInfo->triggerAst->pNode))->scan.pScanCols;
    STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->triggerCols, TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);
    SDataBlockDescNode* pDescNode =
        ((STableScanPhysiNode*)(sStreamReaderInfo->triggerAst->pNode))->scan.node.pOutputDataBlockDesc;
    sStreamReaderInfo->triggerResBlock = createDataBlockFromDescNode(pDescNode);
    STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->triggerResBlock, TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);

    // SColumnInfoData idata = createColumnInfoData(TSDB_DATA_TYPE_BIGINT, LONG_BYTES, -1); // uid
    // STREAM_CHECK_RET_GOTO(blockDataAppendColInfo(sStreamReaderInfo->triggerResBlockNew, &idata));
    // idata = createColumnInfoData(TSDB_DATA_TYPE_UBIGINT, LONG_BYTES, -1); // gid
    // STREAM_CHECK_RET_GOTO(blockDataAppendColInfo(sStreamReaderInfo->triggerResBlockNew, &idata));

    // STREAM_CHECK_RET_GOTO(buildSTSchemaForScanData(&sStreamReaderInfo->triggerSchema, sStreamReaderInfo->triggerCols));
    sStreamReaderInfo->triggerPseudoCols = ((STableScanPhysiNode*)(sStreamReaderInfo->triggerAst->pNode))->scan.pScanPseudoCols;
    if (sStreamReaderInfo->triggerPseudoCols != NULL) {
      STREAM_CHECK_RET_GOTO(
          createExprInfo(sStreamReaderInfo->triggerPseudoCols, NULL, &sStreamReaderInfo->pExprInfoTriggerTag, &sStreamReaderInfo->numOfExprTriggerTag));
    }
    STREAM_CHECK_RET_GOTO(setColIdForCalcResBlock(sStreamReaderInfo->triggerPseudoCols, sStreamReaderInfo->triggerResBlock->pDataBlock));
    STREAM_CHECK_RET_GOTO(setColIdForCalcResBlock(sStreamReaderInfo->triggerCols, sStreamReaderInfo->triggerResBlock->pDataBlock));
    sStreamReaderInfo->groupByTbname = qStreamPartitionByTbname(sStreamReaderInfo->partitionCols);
    if (pMsg->msg.trigger.rollupTagCols != NULL) {
      SNodeList* pList = NULL;
      STREAM_CHECK_RET_GOTO(nodesStringToList(pMsg->msg.trigger.rollupTagCols, &pList));
      if (LIST_LENGTH(pList) != 1 || nodesListGetNode(pList, 0) == NULL) {
        nodesDestroyList(pList);
        code = TSDB_CODE_INVALID_PARA;
        lino = __LINE__;
        goto end;
      }
      sStreamReaderInfo->pRollupTagCols = pList;
      nodesListGetNode(sStreamReaderInfo->pRollupTagCols, 0)->type = QUERY_NODE_COLUMN;
      sStreamReaderInfo->isRollupReader = true;
      sStreamReaderInfo->tableList.uIdMapMode = UIDMAP_MULTI;
      ST_TASK_ILOG("rollup reader deployed, tag:%s",
                   ((SColumnNode*)nodesListGetNode(sStreamReaderInfo->pRollupTagCols, 0))->colName);
    }
  }

  // process calcCacheScanPlan
  STREAM_CHECK_RET_GOTO(nodesStringToNode(pMsg->msg.trigger.calcCacheScanPlan, (SNode**)(&sStreamReaderInfo->calcAst)));
  if (sStreamReaderInfo->calcAst != NULL) {
    STREAM_CHECK_CONDITION_GOTO(
        QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN != nodeType(sStreamReaderInfo->calcAst->pNode) &&
            QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN != nodeType(sStreamReaderInfo->calcAst->pNode),
        TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);
    
    SDataBlockDescNode* pDescNode =
        ((STableScanPhysiNode*)(sStreamReaderInfo->calcAst->pNode))->scan.node.pOutputDataBlockDesc;
    sStreamReaderInfo->calcResBlock = createDataBlockFromDescNode(pDescNode);
    STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->calcResBlock, TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);
    

    SNodeList* pseudoCols = ((STableScanPhysiNode*)(sStreamReaderInfo->calcAst->pNode))->scan.pScanPseudoCols;
    if (pseudoCols != NULL) {
      STREAM_CHECK_RET_GOTO(
          createExprInfo(pseudoCols, NULL, &sStreamReaderInfo->pExprInfoCalcTag, &sStreamReaderInfo->numOfExprCalcTag));
    }
    SNodeList* pScanCols = ((STableScanPhysiNode*)(sStreamReaderInfo->calcAst->pNode))->scan.pScanCols;
    STREAM_CHECK_RET_GOTO(setColIdForCalcResBlock(pseudoCols, sStreamReaderInfo->calcResBlock->pDataBlock));
    STREAM_CHECK_RET_GOTO(setColIdForCalcResBlock(pScanCols, sStreamReaderInfo->calcResBlock->pDataBlock));
    STREAM_CHECK_RET_GOTO(createOneDataBlock(sStreamReaderInfo->calcResBlock, false, &sStreamReaderInfo->calcBlock));
    SColumnInfoData idata = createColumnInfoData(TSDB_DATA_TYPE_BIGINT, LONG_BYTES, INT16_MIN); // ver
    STREAM_CHECK_RET_GOTO(blockDataAppendColInfo(sStreamReaderInfo->calcBlock, &idata));

    sStreamReaderInfo->pTableMetaCacheCalc = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_ENTRY_LOCK);
    STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->pTableMetaCacheCalc, terrno);
    taosHashSetFreeFp(sStreamReaderInfo->pTableMetaCacheCalc, freeTagCache);
  }

  sStreamReaderInfo->tsSchemas = taosArrayInit(4, sizeof(SSchema));
  STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->tsSchemas, terrno)
  STREAM_CHECK_RET_GOTO(
      qStreamBuildSchema(sStreamReaderInfo->tsSchemas, TSDB_DATA_TYPE_TIMESTAMP, LONG_BYTES, PRIMARYKEY_TIMESTAMP_COL_ID))  // first ts
  STREAM_CHECK_RET_GOTO(createDataBlockForTs(&sStreamReaderInfo->tsBlock));
  sStreamReaderInfo->groupIdMap = qStreamCreateGroupValueMap(HASH_ENTRY_LOCK);
  STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->groupIdMap, terrno);

  sStreamReaderInfo->streamTaskMap =
      taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_ENTRY_LOCK);
  STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->streamTaskMap, terrno);
  taosHashSetFreeFp(sStreamReaderInfo->streamTaskMap, releaseStreamTask);

  sStreamReaderInfo->pTableMetaCacheTrigger = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_ENTRY_LOCK);
  STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->pTableMetaCacheTrigger, terrno);
  taosHashSetFreeFp(sStreamReaderInfo->pTableMetaCacheTrigger, freeTagCache);

  sStreamReaderInfo->triggerTableSchemaMapVTable = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), true, HASH_ENTRY_LOCK);
  STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->triggerTableSchemaMapVTable, terrno);
  taosHashSetFreeFp(sStreamReaderInfo->triggerTableSchemaMapVTable, freeSchema);

  STREAM_CHECK_RET_GOTO(createOneDataBlock(sStreamReaderInfo->triggerResBlock, false, &sStreamReaderInfo->triggerBlock));
  SColumnInfoData idata = createColumnInfoData(TSDB_DATA_TYPE_BIGINT, LONG_BYTES, INT16_MIN); // ver
  STREAM_CHECK_RET_GOTO(blockDataAppendColInfo(sStreamReaderInfo->triggerBlock, &idata));

  sStreamReaderInfo->vtbCache = taosMemoryCalloc(1, sizeof(SStreamVTableInfoCache));
  STREAM_CHECK_NULL_GOTO(sStreamReaderInfo->vtbCache, terrno);
  STREAM_CHECK_RET_GOTO(streamVTableInfoCacheInit(sStreamReaderInfo->vtbCache));

end:
  STREAM_PRINT_LOG_END(code, lino);

  if (code != 0) {
    releaseStreamReaderInfo(sStreamReaderInfo);
    sStreamReaderInfo = NULL;
  }
  return sStreamReaderInfo;
}

static EDealRes checkPlaceHolderColumn(SNode* pNode, void* pContext) {
  if (QUERY_NODE_FUNCTION != nodeType((pNode))) {
    return DEAL_RES_CONTINUE;
  }
  SFunctionNode* pFuncNode = (SFunctionNode*)(pNode);
  if (fmIsStreamPesudoColVal(pFuncNode->funcId)) {
    *(bool*)pContext = true;
  }

  return DEAL_RES_CONTINUE;
}

int32_t stReaderEnsureCalcAst(SStreamTriggerReaderCalcInfo* pInfo) {
  if (pInfo == NULL) return TSDB_CODE_INVALID_PARA;
  if (pInfo->calcAst != NULL) return TSDB_CODE_SUCCESS;
  if (pInfo->calcScanPlan == NULL) return TSDB_CODE_INVALID_PARA;

  SNode* pPlan = NULL;
  int32_t code = nodesStringToNode(pInfo->calcScanPlan, &pPlan);
  if (code == TSDB_CODE_SUCCESS &&
      (pPlan == NULL || nodeType(pPlan) != QUERY_NODE_PHYSICAL_SUBPLAN || ((SSubplan*)pPlan)->pNode == NULL)) {
    code = TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN;
  }
  if (code != TSDB_CODE_SUCCESS) {
    nodesDestroyNode(pPlan);
    return code;
  }

  // Publish only a complete slot-private AST. The caller owns fetchInProgress.
  pInfo->calcAst = (SSubplan*)pPlan;
  if (QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN == nodeType(pInfo->calcAst->pNode) ||
      QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN == nodeType(pInfo->calcAst->pNode)) {
    SNode* pNode = NULL;
    FOREACH(pNode, ((STableScanPhysiNode*)pInfo->calcAst->pNode)->scan.pScanCols) {
      SColumnNode* pCol = (SColumnNode*)((STargetNode*)pNode)->pExpr;
      if (pCol->colId == PRIMARYKEY_TIMESTAMP_COL_ID) pInfo->pTargetNodeTs = (STargetNode*)pNode;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static SStreamTriggerReaderCalcInfo* createStreamReaderCalcInfo(void* pTask, SStreamReaderCalcPlan* pSharedPlan,
                                                               SNode* pPlan) {
  int32_t code = 0;
  int32_t lino = 0;
  SStreamTriggerReaderCalcInfo* pInfo = taosMemoryCalloc(1, sizeof(SStreamTriggerReaderCalcInfo));
  STREAM_CHECK_NULL_GOTO(pInfo, terrno);
  STREAM_CHECK_CONDITION_GOTO(pPlan == NULL || nodeType(pPlan) != QUERY_NODE_PHYSICAL_SUBPLAN ||
                                 ((SSubplan*)pPlan)->pNode == NULL,
                             TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);
  pInfo->pTask = pTask;
  pInfo->requiresContextPolicy = ((SSubplan*)pPlan)->requiresAncestorContext;
  nodesWalkExpr(((SSubplan*)pPlan)->pTagCond, checkPlaceHolderColumn, &pInfo->hasPlaceHolder);
  atomic_add_fetch_32(&pSharedPlan->refs, 1);
  pInfo->pCalcPlanOwner = pSharedPlan;
  pInfo->calcScanPlan = pSharedPlan->text;
  pInfo->tmpRtFuncInfo.pStreamPesudoFuncVals = taosArrayInit_s(sizeof(SSTriggerCalcParam), 1);
  STREAM_CHECK_NULL_GOTO(pInfo->tmpRtFuncInfo.pStreamPesudoFuncVals, terrno);

end:
  STREAM_PRINT_LOG_END(code, lino);
  if (code != 0) {
    terrno = code;
    releaseStreamReaderCalcInfo(pInfo);
    pInfo = NULL;
  }
  return pInfo;
}

/* Forward declarations to bridge ext-source reader lifecycle without
 * including streamReaderExt.h (which redefines SStreamTriggerReaderInfo in
 * this translation unit, causing a redefinition error).  The functions are
 * implemented in streamReaderExt.c via void* to avoid the type clash. */
extern int32_t stExtReaderOpen(void *pSpec, const SStreamTask *pTask, SNode *pCalcTimeRange,
                               const char *timezone, int8_t tsTzClass, void **ppInfo);
extern void    stExtReaderClose(void *pInfo);
/* Spec-based timestamp timezone class, shared with streamReaderExt.c so the
 * deploy-time and runtime classification cannot drift. */
extern int8_t  streamReaderExtSpecTsTzClass(const void *pSpec);

static bool stExtFedScanMatchesSource(const SFederatedScanPhysiNode *pFedScan, const char *sourceName) {
  if (pFedScan == NULL) {
    return false;
  }
  if (sourceName == NULL) {
    return true;
  }
  if (sourceName[0] == '\0') {
    return false;
  }
  if (pFedScan->pExtTable == NULL || nodeType(pFedScan->pExtTable) != QUERY_NODE_EXTERNAL_TABLE) {
    return false;
  }

  const SExtTableNode *pExtTable = (const SExtTableNode *)pFedScan->pExtTable;
  return strcmp(pExtTable->sourceName, sourceName) == 0;
}

static const SScanLogicNode *stExtFindLogicScanInPlan(const SNode *pNode, const char *sourceName) {
  // Walk only logical plan nodes: the logical node enum block runs from
  // QUERY_NODE_LOGIC_PLAN_SCAN through QUERY_NODE_LOGIC_PLAN_WINDOW_FUNC. Do not rely on the
  // gap between the logical and physical enum ranges staying empty when new node types land.
  if (pNode == NULL || nodeType(pNode) < QUERY_NODE_LOGIC_PLAN_SCAN ||
      nodeType(pNode) > QUERY_NODE_LOGIC_PLAN_WINDOW_FUNC) {
    return NULL;
  }

  if (nodeType(pNode) == QUERY_NODE_LOGIC_PLAN_SCAN) {
    const SScanLogicNode *pScan = (const SScanLogicNode *)pNode;
    if (pScan->scanType != SCAN_TYPE_EXTERNAL || pScan->pExtTableNode == NULL ||
        nodeType(pScan->pExtTableNode) != QUERY_NODE_EXTERNAL_TABLE) {
      return NULL;
    }
    const SExtTableNode *pExtTable = (const SExtTableNode *)pScan->pExtTableNode;
    if (sourceName != NULL && (sourceName[0] == '\0' || strcmp(pExtTable->sourceName, sourceName) != 0)) {
      return NULL;
    }
    return pScan;
  }

  const SLogicNode *pLogic = (const SLogicNode *)pNode;
  SNode *pChild = NULL;
  FOREACH(pChild, pLogic->pChildren) {
    const SScanLogicNode *pScan = stExtFindLogicScanInPlan(pChild, sourceName);
    if (pScan != NULL) {
      return pScan;
    }
  }
  return NULL;
}

static SFederatedScanPhysiNode *stExtFindFedScanInPlan(SNode *pNode, const char *sourceName, bool requireExtTable) {
  if (pNode == NULL) {
    return NULL;
  }

  if (nodeType(pNode) == QUERY_NODE_PHYSICAL_SUBPLAN) {
    return stExtFindFedScanInPlan((SNode *)((SSubplan *)pNode)->pNode, sourceName, requireExtTable);
  }

  if (nodeType(pNode) == QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN) {
    SFederatedScanPhysiNode *pFedScan = (SFederatedScanPhysiNode *)pNode;
    if (pFedScan->pRemotePlan != NULL) {
      stDebug("ext: skip remote logical plan during physical namespace lookup, nodeType:%d",
              (int)nodeType(pFedScan->pRemotePlan));
    }
    if ((!requireExtTable || pFedScan->pExtTable != NULL) && stExtFedScanMatchesSource(pFedScan, sourceName)) {
      return pFedScan;
    }
  }

  SPhysiNode *pPhysi = (SPhysiNode *)pNode;
  SNode      *pChild = NULL;
  FOREACH(pChild, pPhysi->pChildren) {
    SFederatedScanPhysiNode *pFedScan = stExtFindFedScanInPlan(pChild, sourceName, requireExtTable);
    if (pFedScan != NULL) {
      return pFedScan;
    }
  }

  return NULL;
}

static SNodeList *stExtFindCalcScanColsInPlan(SNode *pNode, const char *sourceName,
                                              SFederatedScanPhysiNode **ppFedScan,
                                              ENodeType *pScanType) {
  if (pNode == NULL) {
    return NULL;
  }

  ENodeType ntype = nodeType(pNode);
  if (ntype == QUERY_NODE_PHYSICAL_SUBPLAN) {
    SSubplan *pSubplan = (SSubplan *)pNode;
    return stExtFindCalcScanColsInPlan((SNode *)pSubplan->pNode, sourceName, ppFedScan, pScanType);
  }

  if (ntype == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN ||
      ntype == QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN) {
    // Local-table scans carry no source identity: when the caller looks for a specific
    // external source, only the matching FEDERATED_SCAN (or its remote logical scan) can
    // provide the calc columns. Accept a TABLE_SCAN only for the source-agnostic lookup,
    // otherwise a mixed WAL/EXT plan could hand the external reader the local table's
    // column list.
    if (sourceName == NULL) {
      if (ppFedScan != NULL) {
        *ppFedScan = NULL;
      }
      if (pScanType != NULL) {
        *pScanType = ntype;
      }
      return ((STableScanPhysiNode *)pNode)->scan.pScanCols;
    }
  }

  if (ntype == QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN) {
    SFederatedScanPhysiNode *pFedScan = (SFederatedScanPhysiNode *)pNode;
    if (stExtFedScanMatchesSource(pFedScan, sourceName)) {
      if (ppFedScan != NULL) {
        *ppFedScan = pFedScan;
      }
      if (pScanType != NULL) {
        *pScanType = ntype;
      }
      return pFedScan->pScanCols;
    }
    if (pFedScan->pRemotePlan != NULL) {
      const SScanLogicNode *pRemoteScan =
          stExtFindLogicScanInPlan(pFedScan->pRemotePlan, sourceName);
      if (pRemoteScan != NULL) {
        if (ppFedScan != NULL) {
          *ppFedScan = NULL;
        }
        if (pScanType != NULL) {
          *pScanType = QUERY_NODE_LOGIC_PLAN_SCAN;
        }
        stDebug("ext: found remote logical scan for source=%s", sourceName != NULL ? sourceName : "(any)");
        return pRemoteScan->pScanCols;
      }
      stDebug("ext: remote logical plan has no matching external scan, nodeType:%d",
              (int)nodeType(pFedScan->pRemotePlan));
    }
  }

  SPhysiNode *pPhysi = (SPhysiNode *)pNode;
  SNode      *pChild = NULL;
  FOREACH(pChild, pPhysi->pChildren) {
    SNodeList *pScanCols = stExtFindCalcScanColsInPlan(pChild, sourceName, ppFedScan, pScanType);
    if (pScanCols != NULL) {
      return pScanCols;
    }
  }

  return NULL;
}

static void stExtOverrideNamespaceFromFedScan(SStreamReaderTask *pTask, SStreamExtTriggerSpec *pExtSpec,
                                              const SFederatedScanPhysiNode *pFedScan) {
  if (pFedScan == NULL || pFedScan->pExtTable == NULL ||
      nodeType(pFedScan->pExtTable) != QUERY_NODE_EXTERNAL_TABLE) {
    return;
  }

  const SExtTableNode *pExtTable = (const SExtTableNode *)pFedScan->pExtTable;
  const SScanLogicNode *pRemoteScan =
      stExtFindLogicScanInPlan(pFedScan->pRemotePlan, pExtSpec->sourceName);
  if (pRemoteScan != NULL && pRemoteScan->pExtTableNode != NULL &&
      nodeType(pRemoteScan->pExtTableNode) == QUERY_NODE_EXTERNAL_TABLE) {
    pExtTable = (const SExtTableNode *)pRemoteScan->pExtTableNode;
  }
  if (strcmp(pExtSpec->sourceName, pExtTable->sourceName) != 0) {
    ST_TASK_DLOG("ext: skip namespace from source=%s for spec source=%s", pExtTable->sourceName,
                 pExtSpec->sourceName);
    return;
  }

  if (pExtTable->table.dbName[0] != '\0'){
    tstrncpy(pExtSpec->extDb, pExtTable->table.dbName, sizeof(pExtSpec->extDb));
  }
  if (pExtTable->schemaName[0] != '\0'){
    tstrncpy(pExtSpec->extSchema, pExtTable->schemaName, sizeof(pExtSpec->extSchema));
  }
}

static int32_t stExtOverrideNamespaceFromPlanNode(SStreamReaderTask *pTask, SStreamExtTriggerSpec *pExtSpec,
                                                  SNode *pPlanRoot) {
  if (pPlanRoot == NULL) {
    ST_TASK_ELOG("%s", "ext: cannot resolve reader namespace from NULL scan plan");
    return TSDB_CODE_INVALID_PARA;
  }

  SPhysiNode *pPlan = nodeType(pPlanRoot) == QUERY_NODE_PHYSICAL_SUBPLAN
                         ? (SPhysiNode *)((SSubplan *)pPlanRoot)->pNode
                         : (SPhysiNode *)pPlanRoot;
  SFederatedScanPhysiNode *pFedScan =
      stExtFindFedScanInPlan(pPlanRoot, pExtSpec == NULL ? NULL : pExtSpec->sourceName, true);
  int32_t code = TSDB_CODE_SUCCESS;
  if (pFedScan != NULL) {
    ST_TASK_DLOG("ext: resolved reader namespace from federated scan under node type=%d",
                 pPlan != NULL ? (int)nodeType(pPlan) : -1);
    stExtOverrideNamespaceFromFedScan(pTask, pExtSpec, pFedScan);
  } else if (pExtSpec != NULL && pExtSpec->extDb[0] != '\0' && pExtSpec->extTable[0] != '\0' &&
             pExtSpec->tsColumn[0] != '\0') {
    ST_TASK_DLOG("ext: using reader namespace from ext spec, source:%s db:%s schema:%s table:%s ts:%s planType:%d",
                 pExtSpec->sourceName, pExtSpec->extDb, pExtSpec->extSchema, pExtSpec->extTable,
                 pExtSpec->tsColumn, pPlan != NULL ? (int)nodeType(pPlan) : -1);
  } else {
    ST_TASK_ELOG("ext: cannot resolve reader namespace from scan node type=%d",
                 pPlan != NULL ? (int)nodeType(pPlan) : -1);
    code = TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN;
  }
  return code;
}

static int32_t stExtOverrideNamespaceFromPlan(SStreamReaderTask *pTask, SStreamExtTriggerSpec *pExtSpec,
                                              const char *planStr) {
  if (planStr == NULL) {
    ST_TASK_ELOG("%s", "ext: cannot resolve reader namespace from NULL scan plan");
    return TSDB_CODE_INVALID_PARA;
  }

  SSubplan *pSubplan = NULL;
  int32_t code = nodesStringToNode(planStr, (SNode **)&pSubplan);
  if (code != TSDB_CODE_SUCCESS || pSubplan == NULL) {
    ST_TASK_ELOG("ext: failed to parse scan plan for reader namespace, code=%d", code);
    nodesDestroyNode((SNode *)pSubplan);
    return code != TSDB_CODE_SUCCESS ? code : TSDB_CODE_INVALID_PARA;
  }

  code = stExtOverrideNamespaceFromPlanNode(pTask, pExtSpec, (SNode *)pSubplan);
  nodesDestroyNode((SNode *)pSubplan);
  return code;
}

/* ---------------------------------------------------------------------------
 * stExtResolveTsTzClass -- timezone class of the reader's source ts column.
 *
 * The connector decodes timezone-naive source timestamps (MySQL DATETIME, PG
 * timestamp without time zone, SQL Server datetime2) with the client timezone
 * and timezone-aware ones (MySQL TIMESTAMP, PG timestamptz) with the server
 * timezone.  The remote fetch/metadata bounds must be rendered with the same
 * timezone as the decode, so the reader needs the class of the ts column.
 * The hint is resolved with the rule the parser and mnode use for the same
 * reference: the exact spelling wins across the whole hint list, and only a
 * column without an exact hint falls back to extColumnNameEqual() (MySQL /
 * SQL Server fold case; PostgreSQL, InfluxDB and Oracle are byte-exact).  The
 * hints keep the catalog order, so folding first would take the class of a
 * case-sibling column stored earlier - a table holding TS and a quoted "ts"
 * would render the naive primary column's bounds in the aware column's UTC
 * basis.  A reference that does not match falls back to the spec lookup
 * instead of silently picking another column.
 * Returns EXT_TIMESTAMP_TZ_CLASS_UNKNOWN when the plan carries no hint.
 * --------------------------------------------------------------------------- */
static int8_t stExtResolveTsTzClass(const SFederatedScanPhysiNode *pFedScan,
                                    const char *tsColumn) {
  if (pFedScan == NULL || pFedScan->pTimestampTypeHints == NULL || tsColumn == NULL ||
      tsColumn[0] == '\0') {
    return EXT_TIMESTAMP_TZ_CLASS_UNKNOWN;
  }

  EExtSourceType srcType = (EExtSourceType)pFedScan->sourceType;
  for (int32_t pass = 0; pass < 2; ++pass) {
    for (int32_t i = 0; i < pFedScan->numTimestampTypeHints; ++i) {
      const char *hintName = pFedScan->pTimestampTypeHints[i].colName;
      bool matched = (pass == 0) ? (0 == strcmp(hintName, tsColumn))
                                 : extColumnNameEqual(srcType, hintName, tsColumn);
      if (matched) {
        stDebug("ext: resolved timestamp class sourceType:%d column:%s class:%d",
                (int)pFedScan->sourceType, tsColumn,
                (int)pFedScan->pTimestampTypeHints[i].tzClass);
        return pFedScan->pTimestampTypeHints[i].tzClass;
      }
    }
  }
  return EXT_TIMESTAMP_TZ_CLASS_UNKNOWN;
}

/* Find the (single) table scan of a serialized stream subplan.  A stream whose
 * trigger table is a virtual table is planned as a plain table scan even when
 * the underlying data comes from an external source, so its deploy plan has no
 * federated-scan node to read the timezone from. */
static const STableScanPhysiNode *stExtFindTableScanInPlan(SNode *pNode) {
  if (pNode == NULL) {
    return NULL;
  }

  if (nodeType(pNode) == QUERY_NODE_PHYSICAL_SUBPLAN) {
    return stExtFindTableScanInPlan((SNode *)((SSubplan *)pNode)->pNode);
  }

  switch (nodeType(pNode)) {
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SEQ_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN:
      return (const STableScanPhysiNode *)pNode;
    default:
      break;
  }

  SPhysiNode *pPhysi = (SPhysiNode *)pNode;
  SNode      *pChild = NULL;
  FOREACH(pChild, pPhysi->pChildren) {
    const STableScanPhysiNode *pScan = stExtFindTableScanInPlan(pChild);
    if (pScan != NULL) {
      return pScan;
    }
  }
  return NULL;
}

/* Timezone class of the reader's ts column from the deploy spec's column
 * mappings.  A virtual-table stream deploys its original-table reader from a
 * plain table scan, which carries no timestamp type hints; the remote type of
 * the bound timestamp column (e.g. "datetimeoffset(6)") is still available in
 * the mapping built by mnode from the external table metadata.  The matching
 * rules live in streamReaderExt.c because the reader also needs them at open
 * time (streamReaderExtSpecTsTzClass). */
static int8_t stExtResolveSpecTsTzClass(const SStreamExtTriggerSpec *pSpec) {
  return streamReaderExtSpecTsTzClass(pSpec);
}

/* ---------------------------------------------------------------------------
 * stExtResolveReaderTimezone -- resolve the reader's client timezone and the
 * timezone class of its source timestamp column from the deploy-time plan.
 *
 * The external reader executes its own SQL at runtime and therefore has no
 * physi node to read the timezone from; taking it from the deploy-time plan
 * keeps timezone-naive source timestamps (MySQL DATETIME, PG timestamp
 * without time zone, SQL Server datetime2) interpreted in the stream's
 * timezone rather than the server global one.  Federated scans carry both the
 * timezone (SFederatedScanPhysiNode.timezone) and the timestamp type hints; a
 * virtual-table stream is deployed from a plain table scan, whose
 * STableScanPhysiNode.timezoneName still holds the creating session's
 * timezone, and whose timestamp class is recovered from the deploy spec's
 * remote type mapping.
 *
 * Leaves ``timezone`` empty when nothing carries it (connector falls back to
 * the server global TZ) and reports the ts-column timezone class through
 * ``pTsTzClass``.
 * --------------------------------------------------------------------------- */
static void stExtResolveReaderTimezone(SNode *pPlan, const SStreamExtTriggerSpec *pSpec,
                                       char *timezone, int32_t len, int8_t *pTsTzClass) {
  if (pTsTzClass != NULL) {
    *pTsTzClass = EXT_TIMESTAMP_TZ_CLASS_UNKNOWN;
  }
  if (timezone == NULL || len <= 0) {
    return;
  }
  timezone[0] = '\0';

  const char *sourceName = pSpec != NULL ? pSpec->sourceName : NULL;
  const char *tsColumn = pSpec != NULL ? pSpec->tsColumn : NULL;
  const SFederatedScanPhysiNode *pFedScan =
      pPlan != NULL ? stExtFindFedScanInPlan(pPlan, sourceName, false) : NULL;
  if (pFedScan != NULL && pFedScan->timezone[0] != '\0') {
    tstrncpy(timezone, pFedScan->timezone, (size_t)len);
  } else {
    const STableScanPhysiNode *pTableScan = stExtFindTableScanInPlan(pPlan);
    if (pTableScan != NULL && pTableScan->timezoneName[0] != '\0') {
      tstrncpy(timezone, pTableScan->timezoneName, (size_t)len);
    }
  }

  if (pTsTzClass == NULL) {
    return;
  }
  *pTsTzClass = stExtResolveTsTzClass(pFedScan, tsColumn);
  if (*pTsTzClass == EXT_TIMESTAMP_TZ_CLASS_UNKNOWN) {
    *pTsTzClass = stExtResolveSpecTsTzClass(pSpec);
  }
}

/* String-plan wrapper: parse once, then delegate to the node-based core. */
static void stExtResolvePlanTimezone(const char *planStr, const SStreamExtTriggerSpec *pSpec,
                                     char *timezone, int32_t len, int8_t *pTsTzClass) {
  if (planStr == NULL) {
    stExtResolveReaderTimezone(NULL, pSpec, timezone, len, pTsTzClass);
    return;
  }

  SNode  *pPlan = NULL;
  int32_t code = nodesStringToNode(planStr, &pPlan);
  if (code != TSDB_CODE_SUCCESS || pPlan == NULL) {
    nodesDestroyNode(pPlan);
    stExtResolveReaderTimezone(NULL, pSpec, timezone, len, pTsTzClass);
    return;
  }

  stExtResolveReaderTimezone(pPlan, pSpec, timezone, len, pTsTzClass);
  nodesDestroyNode(pPlan);
}

/* ---------------------------------------------------------------------------
 * stExtBuildTriggerColumns -- parse triggerCols node-list and populate
 * pExtSpec->triggerColumns + pExtSpec->pColMappings so that fetchDataForUid
 * can build a precise SELECT list instead of SELECT *.
 * --------------------------------------------------------------------------- */
static int32_t stExtBuildTriggerColumns(SStreamReaderTask *pTask,
                                        const SStreamReaderDeployMsg *pMsg) {
  int32_t    code = TSDB_CODE_SUCCESS;
  SNodeList *pTrigCols = NULL;

  if (pMsg->pExtSpec->triggerColumns != NULL && pMsg->pExtSpec->pColMappings != NULL &&
      pMsg->pExtSpec->numColMappings > 0) {
    ST_TASK_DLOG("ext: reuse deploy triggerColumns count=%d", pMsg->pExtSpec->numColMappings);
    return code;
  }

  if (pMsg->msg.trigger.triggerCols == NULL) {
    ST_TASK_DLOG("%s", "ext: triggerCols empty, fetchDataForUid will use SELECT *");
    return code;
  }

  int32_t trigParseCode = nodesStringToList(
      (const char *)pMsg->msg.trigger.triggerCols, &pTrigCols);
  if (trigParseCode != TSDB_CODE_SUCCESS) {
    ST_TASK_DLOG("ext: triggerCols parse failed code=%d, fetchDataForUid will use SELECT *",
                 trigParseCode);
    return code;
  }
  if (pTrigCols == NULL || LIST_LENGTH(pTrigCols) == 0) {
    ST_TASK_DLOG("%s", "ext: triggerCols empty, fetchDataForUid will use SELECT *");
    nodesDestroyList(pTrigCols);
    return code;
  }

  int32_t nCols = LIST_LENGTH(pTrigCols);
  if (pMsg->pExtSpec->triggerColumns == NULL) {
    pMsg->pExtSpec->triggerColumns = taosArrayInit(nCols, TSDB_COL_NAME_LEN);
  }
  if (pMsg->pExtSpec->pColMappings == NULL) {
    pMsg->pExtSpec->pColMappings =
        (SExtColTypeMapping *)taosMemoryCalloc(nCols, sizeof(SExtColTypeMapping));
  }
  if (pMsg->pExtSpec->triggerColumns == NULL || pMsg->pExtSpec->pColMappings == NULL) {
    ST_TASK_ELOG("%s", "ext: OOM allocating triggerColumns / pColMappings");
    nodesDestroyList(pTrigCols);
    return terrno ? terrno : TSDB_CODE_OUT_OF_MEMORY;
  }

  int32_t colIdx = 0;
  SNode  *pNode = NULL;
  FOREACH(pNode, pTrigCols) {
    if (nodeType(pNode) != QUERY_NODE_COLUMN) continue;
    SColumnNode *pCol = (SColumnNode *)pNode;
    if (taosArrayPush(pMsg->pExtSpec->triggerColumns, pCol->colName) == NULL) {
      ST_TASK_ELOG("ext: OOM pushing triggerColumn '%s'", pCol->colName);
      code = terrno;
      break;
    }
    SExtColTypeMapping *pMap = &pMsg->pExtSpec->pColMappings[colIdx];
    pMap->tdType = ((SExprNode *)pNode)->resType;
    tstrncpy(pMap->colName, pCol->colName, sizeof(pMap->colName));
    /* The connector decodes a timestamp column at tsPrecision and treats every
     * other value as microseconds (DS 5.3.7).  This builder runs when mnode did
     * not pre-fill the mappings - the direct trigger table - and the spec
     * precision is that table's transport precision (mnode derives it from the
     * source schema), so it is the decode basis for every timestamp column of
     * the table, not only for the primary-key one.  Leaving it zero truncates a
     * TIMESTAMP(7..9) value below one microsecond: on the timestamp column that
     * the trigger's LAST_TS / MIN / MAX mapping reports as the watermark the
     * newest row can never enter a later fetch range, and on any other column
     * the projected value is simply wrong. */
    if (pMap->tdType.type == TSDB_DATA_TYPE_TIMESTAMP &&
        (pMsg->pExtSpec->precision == TSDB_TIME_PRECISION_MILLI ||
         pMsg->pExtSpec->precision == TSDB_TIME_PRECISION_MICRO ||
         pMsg->pExtSpec->precision == TSDB_TIME_PRECISION_NANO)) {
      pMap->tsPrecision = pMsg->pExtSpec->precision;
    }
    ST_TASK_DLOG("ext: triggerColumns[%d] col='%s' type=%d bytes=%d tsPrec=%d",
                 colIdx, pCol->colName, pMap->tdType.type, pMap->tdType.bytes,
                 (int)pMap->tsPrecision);
    colIdx++;
  }
  pMsg->pExtSpec->numColMappings = colIdx;
  ST_TASK_DLOG("ext: triggerColumns built count=%d numColMappings=%d", colIdx, colIdx);

  nodesDestroyList(pTrigCols);
  return code;
}

/* ---------------------------------------------------------------------------
 * stExtCollectScanCols -- iterate a pScanCols node-list and fill
 * pExtSpec->calcColumns + pExtSpec->pCalcMappings.
 *
 * pFedScan != NULL   ->   federated-scan path (unwrap STargetNode, use
 *                      pColTypeMappings when available).
 * pFedScan == NULL   ->   table-scan path (raw SColumnNode entries).
 * --------------------------------------------------------------------------- */
static int32_t stExtCollectScanCols(SStreamReaderTask *pTask,
                                    SStreamExtTriggerSpec *pExtSpec,
                                    SNodeList *pScanCols,
                                    SFederatedScanPhysiNode *pFedScan) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t nCalc = LIST_LENGTH(pScanCols);
  const char *tag = pFedScan ? "(federated)" : "";

  pExtSpec->calcColumns =
      taosArrayInit(nCalc, TSDB_COL_NAME_LEN);
  pExtSpec->pCalcMappings =
      (SExtColTypeMapping *)taosMemoryCalloc(nCalc, sizeof(SExtColTypeMapping));
  if (pExtSpec->calcColumns == NULL || pExtSpec->pCalcMappings == NULL) {
    ST_TASK_ELOG("ext: OOM allocating calcColumns/pCalcMappings %s", tag);
    return terrno ? terrno : TSDB_CODE_OUT_OF_MEMORY;
  }

  int32_t calcIdx = 0;
  int32_t nodeIdx = 0;
  SNode  *pCalcNode = NULL;
  FOREACH(pCalcNode, pScanCols) {
    int32_t scanIdx = nodeIdx++;
    SNode *pExpr = pCalcNode;
    if (nodeType(pCalcNode) == QUERY_NODE_TARGET) {
      pExpr = ((STargetNode *)pCalcNode)->pExpr;
    }
    if (pExpr == NULL || nodeType(pExpr) != QUERY_NODE_COLUMN) {
      ST_TASK_DLOG("ext: calcScanCols[%d] nodeType=%d exprType=%d skipped %s",
                   scanIdx, (int)nodeType(pCalcNode),
                   pExpr ? (int)nodeType(pExpr) : -1, tag);
      continue;
    }
    SColumnNode *pCol = (SColumnNode *)pExpr;
    if (taosArrayPush(pExtSpec->calcColumns, pCol->colName) == NULL) {
      ST_TASK_ELOG("ext: OOM pushing calcColumn '%s' %s", pCol->colName, tag);
      return terrno;
    }
    SExtColTypeMapping *pMap = &pExtSpec->pCalcMappings[calcIdx];
    if (pFedScan && pFedScan->pColTypeMappings != NULL &&
        calcIdx < pFedScan->numColTypeMappings) {
      pMap->tdType = pFedScan->pColTypeMappings[calcIdx].tdType;
      /* The plan carries the source transport precision separately from the
       * output type (DS 5.3.7): carrying it over is what keeps an Oracle
       * TIMESTAMP(7..9) column decoding at nanoseconds.  Without it the
       * connector falls back to microseconds and the calc result timestamp is
       * truncated, which normalization to NANO can only pad with zeros. */
      pMap->tsPrecision = pFedScan->pColTypeMappings[calcIdx].tsPrecision;
    } else {
      pMap->tdType = ((SExprNode *)pExpr)->resType;
    }
    if (pMap->tdType.type == TSDB_DATA_TYPE_TIMESTAMP) {
      if (pMap->tsPrecision == 0 &&
          (pExtSpec->precision == TSDB_TIME_PRECISION_MILLI ||
           pExtSpec->precision == TSDB_TIME_PRECISION_MICRO ||
           pExtSpec->precision == TSDB_TIME_PRECISION_NANO)) {
        /* No plan mapping (or no source precision in it): the spec precision is
         * the trigger table's transport precision, the same fallback the trigger
         * column mappings use. */
        pMap->tsPrecision = pExtSpec->precision;
      }
      if (pMap->tdType.precision != pExtSpec->precision) {
        ST_TASK_DLOG("ext: normalize calc mapping timestamp precision col='%s' precision:%d->%d %s",
                     pCol->colName, pMap->tdType.precision, pExtSpec->precision, tag);
        pMap->tdType.precision = pExtSpec->precision;
      }
    }
    tstrncpy(pMap->colName, pCol->colName, sizeof(pMap->colName));
    ST_TASK_DLOG("ext: calcColumns[%d] col='%s' type=%d bytes=%d precision=%d srcPrec=%d %s",
                 calcIdx, pCol->colName, pMap->tdType.type, pMap->tdType.bytes, pMap->tdType.precision,
                 (int)pMap->tsPrecision, tag);
    calcIdx++;
  }
  pExtSpec->numCalcMappings = calcIdx;
  ST_TASK_DLOG("ext: calcColumns built count=%d numCalcMappings=%d %s", calcIdx, calcIdx, tag);
  return code;
}

/* ---------------------------------------------------------------------------
 * stExtBuildCalcColumnsFromPlan -- parse a serialized scan plan string and
 * populate pExtSpec->calcColumns + pExtSpec->pCalcMappings.
 *
 * Called by:
 *   - trigger reader deploy: planStr = pMsg->msg.trigger.calcCacheScanPlan
 *   - calc reader deploy:    planStr = pMsg->msg.calc.calcScanPlan
 * --------------------------------------------------------------------------- */
static int32_t stExtBuildCalcColumnsFromPlanNode(SStreamReaderTask *pTask,
                                                 SStreamExtTriggerSpec *pExtSpec,
                                                 SNode *pPlanRoot,
                                                 bool updateSpecPrecision) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (pExtSpec != NULL && pExtSpec->calcColumns != NULL && pExtSpec->pCalcMappings != NULL &&
      pExtSpec->numCalcMappings > 0) {
    ST_TASK_DLOG("ext: reuse deploy calcColumns count=%d", pExtSpec->numCalcMappings);
    return code;
  }

  if (pPlanRoot == NULL) {
    ST_TASK_DLOG("%s", "ext: calcScanPlan is NULL, calcColumns empty");
    return code;
  }

  // extract the physical scan node from the (sub)plan root
  SPhysiNode *pCalcPlan = NULL;
  if (nodeType(pPlanRoot) == QUERY_NODE_PHYSICAL_SUBPLAN) {
    pCalcPlan = (((SSubplan *)pPlanRoot)->pNode != NULL) ? (SPhysiNode *)((SSubplan *)pPlanRoot)->pNode : NULL;
  } else {
    pCalcPlan = (SPhysiNode *)pPlanRoot;
  }

  ENodeType ntype = (pCalcPlan != NULL) ? nodeType(pCalcPlan) : (ENodeType)0;
  ST_TASK_DLOG("ext: scanPlan subplan pNode type=%d", (int)ntype);

  if (updateSpecPrecision && pExtSpec != NULL && pCalcPlan != NULL &&
      pCalcPlan->pOutputDataBlockDesc != NULL) {
    int8_t calcPrecision = (int8_t)pCalcPlan->pOutputDataBlockDesc->precision;
    if (calcPrecision >= TSDB_MIN_PRECISION && calcPrecision <= TSDB_MAX_PRECISION) {
      if (pExtSpec->precision != calcPrecision) {
        ST_TASK_DLOG("ext: update calc reader precision from plan precision:%d->%d",
                     pExtSpec->precision, calcPrecision);
      }
      pExtSpec->precision = calcPrecision;
    } else {
      ST_TASK_WLOG("ext: invalid calc plan precision:%d, keep spec precision:%d",
                   calcPrecision, pExtSpec->precision);
    }
  }

  SNodeList *pScanCols = NULL;
  SFederatedScanPhysiNode *pFedScan = NULL;
  ENodeType scanType = (ENodeType)0;
  pScanCols = stExtFindCalcScanColsInPlan((SNode *)pCalcPlan, pExtSpec == NULL ? NULL : pExtSpec->sourceName,
                                          &pFedScan, &scanType);
  if (pScanCols != NULL) {
    ST_TASK_DLOG("ext: scanPlan found scan node type=%d under root node type=%d",
                 (int)scanType, (int)ntype);
  } else {
    ST_TASK_DLOG("ext: scanPlan root node type=%d has no matching TABLE_SCAN/FEDERATED_SCAN, calcColumns empty",
                 (int)ntype);
  }

  if (pScanCols != NULL && LIST_LENGTH(pScanCols) > 0) {
    code = stExtCollectScanCols(pTask, pExtSpec, pScanCols, pFedScan);
  } else if (pScanCols != NULL) {
    const char *tag = pFedScan ? "federated " : "";
    ST_TASK_DLOG("ext: %sscanPlan has no scan cols, calcColumns empty", tag);
  }

  return code;
}

/* String-plan wrapper: parse once, delegate to the node-based core. */
static int32_t stExtBuildCalcColumnsFromPlan(SStreamReaderTask *pTask,
                                             SStreamExtTriggerSpec *pExtSpec,
                                             const char *planStr,
                                             bool updateSpecPrecision) {
  if (planStr == NULL) {
    ST_TASK_DLOG("%s", "ext: scanPlan is NULL, calcColumns empty");
    return TSDB_CODE_SUCCESS;
  }

  SSubplan *pCalcSubplan = NULL;
  int32_t calcParseCode = nodesStringToNode(planStr, (SNode**)&pCalcSubplan);
  if (calcParseCode != TSDB_CODE_SUCCESS || pCalcSubplan == NULL) {
    ST_TASK_DLOG("ext: scanPlan parse failed code=%d, calcColumns will be empty",
                 calcParseCode);
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = stExtBuildCalcColumnsFromPlanNode(pTask, pExtSpec, (SNode *)pCalcSubplan, updateSpecPrecision);
  nodesDestroyNode((SNode*)pCalcSubplan);
  return code;
}

static void stExtResetCalcColumns(SStreamExtTriggerSpec *pExtSpec) {
  taosArrayDestroy(pExtSpec->calcColumns);
  taosMemoryFree(pExtSpec->pCalcMappings);
  pExtSpec->calcColumns = NULL;
  pExtSpec->pCalcMappings = NULL;
  pExtSpec->numCalcMappings = 0;
}

/* Convenience wrapper for the trigger reader deploy path. */
static int32_t stExtBuildCalcColumns(SStreamReaderTask *pTask,
                                     const SStreamReaderDeployMsg *pMsg) {
  const char *calcCachePlan = (const char *)pMsg->msg.trigger.calcCacheScanPlan;
  const char *triggerPlan = (const char *)pMsg->msg.trigger.triggerScanPlan;
  const char *scanPlan = calcCachePlan;
  const char *planSource = "calcCacheScanPlan";

  if (scanPlan == NULL) {
    /* A PERIOD stream whose calculation reads the source directly has no
     * cached calculation scan. Its trigger scan still carries the timestamp
     * projection and transport mapping needed by external connectors. */
    scanPlan = triggerPlan;
    planSource = "triggerScanPlan";
    ST_TASK_DLOG("%s", "ext: calc cache scan plan is empty, using trigger scan plan");
  }

  int32_t code = stExtBuildCalcColumnsFromPlan(pTask, pMsg->pExtSpec, scanPlan, false);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  if (pMsg->pExtSpec->numCalcMappings > 0 ||
      calcCachePlan == NULL || triggerPlan == NULL || calcCachePlan == triggerPlan) {
    ST_TASK_DLOG("ext: trigger reader projection source=%s columns=%d", planSource,
                 pMsg->pExtSpec->numCalcMappings);
    return TSDB_CODE_SUCCESS;
  }

  ST_TASK_DLOG("ext: projection source=%s yielded no columns, retrying triggerScanPlan",
               planSource);
  stExtResetCalcColumns(pMsg->pExtSpec);
  code = stExtBuildCalcColumnsFromPlan(pTask, pMsg->pExtSpec, triggerPlan, false);
  ST_TASK_DLOG("ext: triggerScanPlan fallback columns=%d", pMsg->pExtSpec->numCalcMappings);
  return code;
}

/* Extract the stream calc scan time range (STimeRangeNode) from an already
 * parsed calc scan plan node.  An external calc reader's physical plan is rooted
 * at (or contains) an SFederatedScanPhysiNode; its pTimeRange carries the SELECT
 * time range when the calc statement uses time-returning expressions.
 * *ppTimeRange is a cloned node owned by the caller, or NULL when the plan has
 * no time range. */
static int32_t stExtExtractCalcTimeRange(SStreamReaderTask *pTask, SNode *pPlanRoot,
                                         const char *sourceName, SNode **ppTimeRange) {
  *ppTimeRange = NULL;
  if (pPlanRoot == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  SFederatedScanPhysiNode *pFedScan = stExtFindFedScanInPlan(pPlanRoot, sourceName, false);
  if (pFedScan != NULL && pFedScan->pTimeRange != NULL) {
    code = nodesCloneNode(pFedScan->pTimeRange, ppTimeRange);
    if (code != TSDB_CODE_SUCCESS) {
      ST_TASK_ELOG("ext: failed to clone calc scan time range, code=%d", code);
    }
  }
  ST_TASK_DLOG("ext: calc scan time range %s", (*ppTimeRange != NULL) ? "found" : "absent, full scan");
  return code;
}

/* ---------------------------------------------------------------------------
 * stReaderTaskDeploy -- deploy a reader task (trigger, ext-trigger, or calc).
 * --------------------------------------------------------------------------- */
static void stReaderTaskReleaseInfo(SStreamReaderTask *pTask) {
  if (pTask == NULL || pTask->info == NULL) return;

  bool isExternal = STREAM_IS_REF_EXT_SOURCE(pTask->task.flags);
  ST_TASK_DLOG("release reader info:%p external:%d trigger:%d", pTask->info,
               isExternal, pTask->triggerReader);
  if (pTask->triggerReader == 1) {
    if (isExternal) {
      stExtReaderClose(pTask->info);
    } else {
      releaseStreamReaderInfo(pTask->info);
    }
  } else {
    taosArrayDestroyP(pTask->info, isExternal ? stExtReaderClose
                                             : releaseStreamReaderCalcInfo);
  }
  pTask->info = NULL;
}

static int32_t stExtDeployCalcReaders(SStreamReaderTask *pTask,
                                    const SStreamReaderDeployMsg *pMsg,
                                    SNode *pCalcPlan) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t replicas = pMsg->msg.calc.execReplica;
  SNode  *pTimeRange = NULL;
  SNode  *pReplicaTimeRange = NULL;
  char    timezone[TD_TIMEZONE_LEN] = {0};
  int8_t  tsTzClass = EXT_TIMESTAMP_TZ_CLASS_UNKNOWN;

  if (replicas <= 0) {
    ST_TASK_ELOG("ext: invalid calc reader replica count:%d", replicas);
    return TSDB_CODE_INVALID_PARA;
  }
  pTask->info = taosArrayInit(replicas, POINTER_BYTES);
  STREAM_CHECK_NULL_GOTO(pTask->info, terrno);
  TAOS_CHECK_GOTO(stExtExtractCalcTimeRange(pTask, pCalcPlan,
                                            pMsg->pExtSpec->sourceName, &pTimeRange),
                  &lino, end);

  /* The calc reader has no physi node at execution time: carry the planner's
   * client timezone (SFederatedScanPhysiNode.timezone, or the table scan's
   * timezoneName for a virtual-table trigger) so timezone-naive source
   * timestamps are converted with the stream's timezone. */
  stExtResolveReaderTimezone(pCalcPlan, pMsg->pExtSpec, timezone, sizeof(timezone), &tsTzClass);
  ST_TASK_DLOG("ext: calc reader timezone:%s tsTzClass:%d",
               timezone[0] != '\0' ? timezone : "(none)", (int)tsTzClass);

  for (int32_t execId = 0; execId < replicas; ++execId) {
    void *pExtInfo = NULL;
    TAOS_CHECK_GOTO(nodesCloneNode(pTimeRange, &pReplicaTimeRange), &lino, end);
    code = stExtReaderOpen(pMsg->pExtSpec, &pTask->task,
                           pReplicaTimeRange, timezone, tsTzClass, &pExtInfo);
    pReplicaTimeRange = NULL;
    TAOS_CHECK_GOTO(code, &lino, end);
    if (taosArrayPush(pTask->info, &pExtInfo) == NULL) {
      code = terrno;
      stExtReaderClose(pExtInfo);
      TAOS_CHECK_GOTO(code, &lino, end);
    }
    ST_TASK_DLOG("ext: calc reader opened execId:%d replicas:%d info:%p",
                 execId, replicas, pExtInfo);
  }

end:
  nodesDestroyNode(pReplicaTimeRange);
  nodesDestroyNode(pTimeRange);
  STREAM_PRINT_LOG_END(code, lino);
  return code;
}

void stReaderTaskDiscardInstall(SStreamReaderTask* pTask) {
  streamTaskStatsHandleLifecycle(&pTask->pStats, STREAM_TASK_STATS_DEPLOY_FAILED);
  stReaderTaskReleaseInfo(pTask);
}

int32_t stReaderTaskDeploy(SStreamReaderTask* pTask, const SStreamReaderDeployMsg* pMsg) {
  int32_t code = 0;
  int32_t lino = 0;
  SNode*  pPlan = NULL;
  SNode*  pCalcPlan = NULL;
  SStreamReaderCalcPlan* pSharedPlan = NULL;
  STREAM_CHECK_NULL_GOTO(pTask, TSDB_CODE_INVALID_PARA);
  STREAM_CHECK_NULL_GOTO(pMsg, TSDB_CODE_INVALID_PARA);
  TAOS_CHECK_GOTO(streamTaskStatsInit(&pTask->task, &pTask->pStats), &lino, end);

  pTask->triggerReader = pMsg->triggerReader;
  if (pMsg->pExtSpec != NULL) {
    pTask->task.flags |= STREAM_FLAG_REF_EXT_SOURCE;
  }
  if (pMsg->triggerReader == 1) {
    if (pMsg->pExtSpec != NULL) {
      /* External-source trigger reader: initialize via streamReaderExtOpen
       * instead of createStreamReaderInfo, which requires a TABLE_SCAN plan
       * node unavailable for federated scans. */
      ST_TASK_DLOG("ext trigger reader deploy: pExtSpec=%p", pMsg->pExtSpec);

      TAOS_CHECK_GOTO(stExtOverrideNamespaceFromPlan(pTask, pMsg->pExtSpec,
                                                    (const char *)pMsg->msg.trigger.triggerScanPlan),
                      &lino, end);
      TAOS_CHECK_GOTO(stExtBuildTriggerColumns(pTask, pMsg), &lino, end);
      TAOS_CHECK_GOTO(stExtBuildCalcColumns(pTask, pMsg), &lino, end);

      void *pExtInfo = NULL;
      char   timezone[TD_TIMEZONE_LEN] = {0};
      int8_t tsTzClass = EXT_TIMESTAMP_TZ_CLASS_UNKNOWN;
      stExtResolvePlanTimezone((const char *)pMsg->msg.trigger.triggerScanPlan, pMsg->pExtSpec,
                               timezone, sizeof(timezone), &tsTzClass);
      ST_TASK_DLOG("ext trigger reader timezone:%s tsTzClass:%d",
                   timezone[0] != '\0' ? timezone : "(none)", (int)tsTzClass);
      TAOS_CHECK_GOTO(stExtReaderOpen((void *)pMsg->pExtSpec, &pTask->task, NULL, timezone,
                                      tsTzClass, &pExtInfo), &lino, end);
      pTask->info = pExtInfo;
      ST_TASK_DLOG("ext trigger reader opened: pInfo=%p flags=%" PRId64,
                   pTask->info, pTask->task.flags);
    } else {
      ST_TASK_DLOGL("triggerScanPlan:%s", (char*)(pMsg->msg.trigger.triggerScanPlan));
      ST_TASK_DLOGL("calcCacheScanPlan:%s", (char*)(pMsg->msg.trigger.calcCacheScanPlan));
      pTask->info = createStreamReaderInfo(pTask, pMsg);
      STREAM_CHECK_NULL_GOTO(pTask->info, terrno);
    }
  } else {
    if (pMsg->pExtSpec != NULL) {
      /* External-source calc readers keep one independent instance per execId
       * in pTask->info, matching the ordinary calc reader array. */
      ST_TASK_DLOG("ext calc reader deploy: pExtSpec=%p calcScanPlan=%p",
                   pMsg->pExtSpec, pMsg->msg.calc.calcScanPlan);

      /* Multi-source federated calc: each calc reader scans its own external
       * table, but the mnode-supplied ext spec only carries the source-level
       * connection.  Override the per-scan table identity delivered in the
       * deploy msg so streamReaderExtFetchData targets the correct table/ts col.
       *
       * The connectors report the exact remote spelling (DS 5.3.6 R1); the
       * reader adds its own quoting when it renders the table reference, so the
       * bytes are copied verbatim for every provider.  A name may itself
       * contain a literal double quote, which must not be stripped. */
      if (pMsg->msg.calc.extTable[0] != '\0') {
        if ((EExtSourceType)pMsg->pExtSpec->sourceType == EXT_SOURCE_ORACLE) {
          extCopyRemoteTableSpelling(pMsg->msg.calc.extTable, pMsg->pExtSpec->extTable,
                                     sizeof(pMsg->pExtSpec->extTable));
        } else {
          tstrncpy(pMsg->pExtSpec->extTable, pMsg->msg.calc.extTable,
                   sizeof(pMsg->pExtSpec->extTable));
        }
      }
      if (pMsg->msg.calc.tsColumn[0] != '\0') {
        tstrncpy(pMsg->pExtSpec->tsColumn, pMsg->msg.calc.tsColumn, sizeof(pMsg->pExtSpec->tsColumn));
      }

      /* Parse the serialized calc scan plan once and share the parsed node
       * across namespace override, calc-column build and time-range
       * extraction (each previously re-parsed the same string). */
      const char *calcScanPlan = (const char *)pMsg->msg.calc.calcScanPlan;
      if (calcScanPlan == NULL) {
        ST_TASK_ELOG("%s", "ext: calcScanPlan is NULL, cannot deploy ext calc reader");
        code = TSDB_CODE_INVALID_PARA;
        goto end;
      }
      TAOS_CHECK_GOTO(nodesStringToNode(calcScanPlan, &pCalcPlan), &lino, end);
      if (pCalcPlan == NULL) {
        code = TSDB_CODE_INVALID_PARA;
        goto end;
      }

      TAOS_CHECK_GOTO(stExtOverrideNamespaceFromPlanNode(pTask, pMsg->pExtSpec, pCalcPlan),
                      &lino, end);
      TAOS_CHECK_GOTO(stExtBuildCalcColumnsFromPlanNode(pTask, pMsg->pExtSpec, pCalcPlan, true),
                      &lino, end);
      TAOS_CHECK_GOTO(stExtDeployCalcReaders(pTask, pMsg, pCalcPlan), &lino, end);
      nodesDestroyNode(pCalcPlan);
      pCalcPlan = NULL;
    } else {
      ST_TASK_DLOGL("calcScanPlan:%s", (char*)(pMsg->msg.calc.calcScanPlan));
      pTask->info = taosArrayInit(pMsg->msg.calc.execReplica, POINTER_BYTES);
      STREAM_CHECK_NULL_GOTO(pTask->info, terrno);
      pSharedPlan = createReaderCalcPlan(pMsg->msg.calc.calcScanPlan);
      STREAM_CHECK_NULL_GOTO(pSharedPlan, terrno);
      STREAM_CHECK_RET_GOTO(nodesStringToNode(pSharedPlan->text, &pPlan));
      STREAM_CHECK_CONDITION_GOTO(pPlan == NULL || nodeType(pPlan) != QUERY_NODE_PHYSICAL_SUBPLAN ||
                                     ((SSubplan*)pPlan)->pNode == NULL,
                                 TSDB_CODE_STREAM_NOT_TABLE_SCAN_PLAN);

      for (int32_t i = 0; i < pMsg->msg.calc.execReplica; ++i) {
        SStreamTriggerReaderCalcInfo* pCalcInfo = createStreamReaderCalcInfo(pTask, pSharedPlan, pPlan);
        STREAM_CHECK_NULL_GOTO(pCalcInfo, terrno);
        if (NULL == taosArrayPush(pTask->info, &pCalcInfo)) {
          releaseStreamReaderCalcInfo(pCalcInfo);
          STREAM_CHECK_NULL_GOTO(NULL, terrno);
        }
      }
    }
    nodesDestroyNode(pPlan);
    pPlan = NULL;
  }

  // Static plan footprint: one sample per deploy, never on the fetch path.
  // External readers keep their own plan representation, so skip them.
  if (code == 0 && pMsg->pExtSpec == NULL && pTask->pStats != NULL) {
    SStreamReaderPlanFootprint footprint = {0};
    int64_t                    scanCols = 0;
    if (pTask->triggerReader == 1) {
      SStreamTriggerReaderInfo *pInfo = (SStreamTriggerReaderInfo *)pTask->info;
      // The trigger reader parses these strings and does not retain them, so
      // the plan-string gauge (and the AST JSON component) covers only calc readers.
      stReaderPlanFootprintAddEx(&footprint, pInfo->triggerAst,
                                 (const char *)pMsg->msg.trigger.triggerScanPlan, false);
      stReaderPlanFootprintAddEx(&footprint, pInfo->calcAst,
                                 (const char *)pMsg->msg.trigger.calcCacheScanPlan, false);
      int64_t triggerCols = stReaderPlanScanCols(pInfo->triggerAst);
      int64_t calcCols = stReaderPlanScanCols(pInfo->calcAst);
      scanCols = triggerCols > calcCols ? triggerCols : calcCols;
    } else {
      const SArray *pCalcInfos = (const SArray *)pTask->info;
      for (size_t i = 0; pCalcInfos != NULL && i < pCalcInfos->size; ++i) {
        const SStreamTriggerReaderCalcInfo *pCalcInfo =
            *(SStreamTriggerReaderCalcInfo **)TARRAY_GET_ELEM(pCalcInfos, i);
        if (pCalcInfo != NULL) {
          stReaderPlanFootprintAdd(&footprint, pCalcInfo->calcAst, pCalcInfo->calcScanPlan);
          int64_t cols = stReaderPlanScanCols(pCalcInfo->calcAst);
          if (cols > scanCols) scanCols = cols;
        }
      }
    }
    // scanCols reports the representative plan width, not the sum over
    // replicas/tasks; byte and node counts stay cumulative.
    footprint.scanCols = scanCols;
    stTaskStatsSetReaderPlanFootprint(pTask->pStats, footprint.planStringBytes, footprint.astBytesEstimate,
                                      footprint.astNodeCount, footprint.scanCols);
  }

  ST_TASK_DLOG("stReaderTaskDeploy: stream %" PRIx64 " task %" PRIx64 " vgId:%d pTask:%p, info:%p", pTask->task.streamId,
         pTask->task.taskId, pTask->task.nodeId, pTask, pTask->info);

  pTask->task.status = STREAM_STATUS_INIT;

end:

  STREAM_PRINT_LOG_END(code, lino);

  if (code) {
    nodesDestroyNode(pPlan);
    nodesDestroyNode(pCalcPlan);
    stReaderTaskDiscardInstall(pTask);
    pTask->task.status = STREAM_STATUS_FAILED;
  }
  releaseReaderCalcPlan(pSharedPlan);

  return code;
}

int32_t stReaderTaskUndeployImpl(SStreamReaderTask** ppTask, const SStreamUndeployTaskMsg* pMsg, taskUndeplyCallback cb) {
  int32_t code = 0;
  int32_t lino = 0;
  STREAM_CHECK_NULL_GOTO(ppTask, TSDB_CODE_INVALID_PARA);
  STREAM_CHECK_NULL_GOTO(pMsg, TSDB_CODE_INVALID_PARA);
  SStreamReaderTask* pTask = *ppTask;
  stReaderTaskReleaseInfo(pTask);
  streamTaskStatsHandleLifecycle(&(*ppTask)->pStats, STREAM_TASK_STATS_UNDEPLOYED);

end:
  STREAM_PRINT_LOG_END(code, lino);
  (*cb)(ppTask);

  return code;
}


int32_t stReaderTaskUndeploy(SStreamReaderTask** ppTask, bool force) {
  int32_t            code = TSDB_CODE_SUCCESS;
  SStreamReaderTask *pTask = *ppTask;
  
  if (!force && taosWTryForceLockLatch(&pTask->task.entryLock)) {
    ST_TASK_DLOG("ignore undeploy reader task since working, entryLock:%x", pTask->task.entryLock);
    return code;
  }

  return stReaderTaskUndeployImpl(ppTask, &pTask->task.undeployMsg, pTask->task.undeployCb);
}
// int32_t stReaderTaskExecute(SStreamReaderTask* pTask, SStreamMsg* pMsg);
// void qStreamSetGroupId(void* pTableListInfo, SSDataBlock* pBlock) {
//   pBlock->ino.id.groupId = tableListGetTableGroupId(pTableListInfo, pBlock->info.id.uid);
// }

void* qStreamGetReaderInfo(int64_t streamId, int64_t taskId, void** taskAddr) {
  TD_SEAM_RET(qStreamGetReaderInfo, void* (*)(int64_t, int64_t, void**), (streamId, taskId, taskAddr));
  int32_t      code = 0;
  int32_t      lino = 0;
  SStreamTask* pTask = NULL;
  STREAM_CHECK_RET_GOTO(streamAcquireTask(streamId, taskId, &pTask, taskAddr));

  pTask->status = STREAM_STATUS_RUNNING;

end:
  STREAM_PRINT_LOG_END(code, lino);
  if (code == TSDB_CODE_SUCCESS) {
    ST_TASK_DLOG("qStreamGetReaderInfo, pTask:%p, info:%p", pTask, ((SStreamReaderTask*)pTask)->info);
    return ((SStreamReaderTask*)pTask)->info;
  }
  terrno = code;
  return NULL;
}


int32_t streamBuildFetchRsp(SArray* pResList, bool hasNext, void** data, size_t* size, int8_t precision) {
  int32_t code = 0;
  int32_t lino = 0;
  void*   buf = NULL;
  if (data == NULL || size == NULL) return TSDB_CODE_INVALID_PARA;
  *data = NULL;
  *size = 0;

  int32_t blockNum = 0;
  size_t  dataEncodeBufSize = sizeof(SRetrieveTableRsp);
  for(size_t i = 0; i < taosArrayGetSize(pResList); i++){
    SSDataBlock* pBlock = taosArrayGetP(pResList, i);
    if (pBlock == NULL || pBlock->info.rows == 0) continue;
    int32_t blockSize = blockGetInternalEncodeSize(pBlock);
    STREAM_CHECK_CONDITION_GOTO(blockSize < 0 ||
                                    (int64_t)blockSize + INT_BYTES * 2 >
                                        INT32_MAX - (int64_t)dataEncodeBufSize,
                                TSDB_CODE_INVALID_MSG);
    dataEncodeBufSize += INT_BYTES * 2 + (size_t)blockSize;
    blockNum++;
  }
  buf = rpcMallocCont(dataEncodeBufSize);
  STREAM_CHECK_NULL_GOTO(buf, terrno);

  SRetrieveTableRsp* pRetrieve = (SRetrieveTableRsp*)buf;
  memset(pRetrieve, 0, sizeof(*pRetrieve));
  pRetrieve->version = 0;
  pRetrieve->precision = precision;
  pRetrieve->compressed = 0;
  pRetrieve->completed = hasNext ? 0 : 1;
  pRetrieve->numOfRows = 0;
  pRetrieve->numOfBlocks = htonl(blockNum);
  pRetrieve->payloadLen = htonl((int32_t)(dataEncodeBufSize - sizeof(*pRetrieve)));
  pRetrieve->compLen = pRetrieve->payloadLen;

  char* dataBuf = (char*)(pRetrieve->data);
  for(size_t i = 0; i < taosArrayGetSize(pResList); i++){
    SSDataBlock* pBlock = taosArrayGetP(pResList, i);
    if (pBlock == NULL || pBlock->info.rows == 0) continue;
    int32_t blockSize = blockGetInternalEncodeSize(pBlock);
    STREAM_CHECK_CONDITION_GOTO(blockSize < 0, terrno);
    *((int32_t*)(dataBuf)) = blockSize;
    *((int32_t*)(dataBuf + INT_BYTES)) = blockSize;
    pRetrieve->numOfRows += pBlock->info.rows;
    int32_t actualLen =
        blockEncodeInternal(pBlock, dataBuf + INT_BYTES * 2, blockSize, taosArrayGetSize(pBlock->pDataBlock));
    STREAM_CHECK_CONDITION_GOTO(actualLen != blockSize, actualLen < 0 ? terrno : TSDB_CODE_INVALID_MSG);
    dataBuf += INT_BYTES * 2 + blockSize;
  }
  stDebug("stream fetch get result blockNum:%d, rows:%" PRId64, blockNum, pRetrieve->numOfRows);

  pRetrieve->numOfRows = htobe64(pRetrieve->numOfRows);
  
  *data = buf;
  *size = dataEncodeBufSize;
  buf = NULL;

end:
  rpcFreeCont(buf);
  return code;
}

static int32_t encodeReaderFetchBatch(SEncoder* pEncoder, const SArray* pBlocks, int32_t* pBlockCount,
                                      int64_t* pRowCount) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  size_t  itemCount = pBlocks == NULL ? 0 : taosArrayGetSize(pBlocks);
  if (itemCount > STREAM_CALC_REQ_MAX_WIN_NUM || itemCount > INT32_MAX) return TSDB_CODE_INVALID_PARA;

  TAOS_CHECK_EXIT(tEncodeU8(pEncoder, STREAM_READER_FETCH_BATCH_VERSION));
  TAOS_CHECK_EXIT(tEncodeI32(pEncoder, (int32_t)itemCount));
  for (size_t i = 0; i < itemCount; ++i) {
    const SSDataBlock* pBlock = taosArrayGetP(pBlocks, i);
    if (pBlock == NULL || pBlock->info.id.baseGId == 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);

    const bool isEog = qIsMultiGroupEogBlock(pBlock);
    if (!isEog && pBlock->info.rows <= 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
    TAOS_CHECK_EXIT(tEncodeU8(pEncoder, isEog ? STREAM_RUNNER_FETCH_EOG : STREAM_RUNNER_FETCH_DATA));
    TAOS_CHECK_EXIT(tEncodeU64(pEncoder, pBlock->info.id.baseGId));
    if (isEog) {
      TAOS_CHECK_EXIT(tEncodeBinary(pEncoder, NULL, 0));
      continue;
    }

    int32_t blockSize = blockGetInternalEncodeSize(pBlock);
    if (blockSize <= 0) TAOS_CHECK_EXIT(TSDB_CODE_INVALID_PARA);
    TAOS_CHECK_EXIT(tEncodeU32v(pEncoder, (uint32_t)blockSize));
    if (pEncoder->data != NULL) {
      if ((size_t)blockSize > TD_CODER_REMAIN_CAPACITY(pEncoder)) TAOS_CHECK_EXIT(TSDB_CODE_OUT_OF_RANGE);
      int32_t actualLen = blockEncodeInternal(pBlock, (char*)TD_CODER_CURRENT(pEncoder), blockSize,
                                              taosArrayGetSize(pBlock->pDataBlock));
      if (actualLen != blockSize) TAOS_CHECK_EXIT(actualLen < 0 ? terrno : TSDB_CODE_INVALID_MSG);
    }
    pEncoder->pos += blockSize;
    if (pBlockCount != NULL) ++*pBlockCount;
    if (pRowCount != NULL) *pRowCount += pBlock->info.rows;
  }

_exit:
  return code;
}

int32_t streamBuildGroupFetchRsp(const SArray* pBlocks, bool hasNext, void** ppData, size_t* pSize, int8_t precision) {
  SEncoder encoder = {0};
  void*    pBuffer = NULL;
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  blockCount = 0;
  int64_t  rowCount = 0;

  if (ppData == NULL || pSize == NULL) return TSDB_CODE_INVALID_PARA;
  *ppData = NULL;
  *pSize = 0;

  tEncoderInit(&encoder, NULL, 0);
  code = encodeReaderFetchBatch(&encoder, pBlocks, &blockCount, &rowCount);
  if (code != TSDB_CODE_SUCCESS) goto _exit;
  if (encoder.pos > INT32_MAX - sizeof(SRetrieveTableRsp)) {
    code = TSDB_CODE_OUT_OF_RANGE;
    goto _exit;
  }
  const int32_t payloadLen = (int32_t)encoder.pos;
  const size_t  totalSize = sizeof(SRetrieveTableRsp) + (size_t)payloadLen;
  tEncoderClear(&encoder);

  pBuffer = rpcMallocCont(totalSize);
  if (pBuffer == NULL) {
    code = terrno;
    goto _exit;
  }
  memset(pBuffer, 0, sizeof(SRetrieveTableRsp));
  SRetrieveTableRsp* pRsp = pBuffer;
  pRsp->version = RETRIEVE_TABLE_RSP_VERSION;
  pRsp->completed = hasNext ? 0 : 1;
  pRsp->precision = precision;
  pRsp->streamBlockType = STREAM_READER_FETCH_BATCH;
  pRsp->payloadLen = htonl(payloadLen);
  pRsp->compLen = htonl(payloadLen);
  pRsp->numOfBlocks = htonl(blockCount);
  pRsp->numOfRows = htobe64(rowCount);

  tEncoderInit(&encoder, pRsp->data, payloadLen);
  code = encodeReaderFetchBatch(&encoder, pBlocks, NULL, NULL);
  if (code != TSDB_CODE_SUCCESS || encoder.pos != (size_t)payloadLen) {
    if (code == TSDB_CODE_SUCCESS) code = TSDB_CODE_INVALID_MSG;
    goto _exit;
  }

  *ppData = pBuffer;
  *pSize = totalSize;
  pBuffer = NULL;

_exit:
  tEncoderClear(&encoder);
  rpcFreeCont(pBuffer);
  return code;
}

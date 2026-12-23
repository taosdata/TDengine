/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL"), as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

#include "streamTimeAlignBatch.h"

#if !defined(WINDOWS)
#include <strings.h>
#endif

#include "executorInt.h"
#include "functionMgt.h"
#include "nodes.h"
#include "plannodes.h"
#include "taoserror.h"
#include "tmsg.h"

typedef struct STimeAlignBatchPlanCtx {
  SOperatorInfo* pHost;
  int32_t        hostCount;
  bool           invalid;
  bool           forbiddenFunc;
  bool           hasLower;
  bool           hasUpper;
  bool           hasExchange;
  bool           hasVirtualSuperTable;
} STimeAlignBatchPlanCtx;

typedef struct STimeAlignBatchExprCtx {
  bool forbidden;
} STimeAlignBatchExprCtx;

static void streamTimeAlignBatchResetBlock(SSDataBlock* pBlock) {
  if (pBlock == NULL) return;
  blockDataCleanup(pBlock);
  pBlock->info.rows = 0;
}

static int32_t streamTimeAlignBatchPrepareBlock(SSDataBlock** ppDst, const SSDataBlock* pSrc, int32_t rows) {
  if (*ppDst == NULL) {
    int32_t code = createOneDataBlock(pSrc, false, ppDst);
    if (code != TSDB_CODE_SUCCESS) return code;
  } else {
    streamTimeAlignBatchResetBlock(*ppDst);
  }

  SSDataBlock* pDst = *ppDst;
  pDst->info.id = pSrc->info.id;
  pDst->info.window = pSrc->info.window;
  pDst->info.scanFlag = pSrc->info.scanFlag;
  pDst->info.scanPhase = pSrc->info.scanPhase;
  pDst->info.dataLoad = pSrc->info.dataLoad;
  pDst->info.version = pSrc->info.version;
  pDst->info.childId = pSrc->info.childId;
  pDst->info.calWin = pSrc->info.calWin;
  pDst->info.watermark = pSrc->info.watermark;
  tstrncpy(pDst->info.parTbName, pSrc->info.parTbName, sizeof(pDst->info.parTbName));
  pDst->info.rows = 0;
  pDst->info.smaSourceRows = 0;
  return blockDataEnsureCapacity(pDst, rows);
}

static int32_t streamTimeAlignBatchCopyRows(SSDataBlock** ppDst, const SSDataBlock* pSrc, int32_t start,
                                            int32_t rows) {
  if (rows <= 0) return TSDB_CODE_SUCCESS;
  if (pSrc == NULL || start < 0 || rows > pSrc->info.rows - start) return TSDB_CODE_INVALID_PARA;

  int32_t code = streamTimeAlignBatchPrepareBlock(ppDst, pSrc, rows);
  if (code != TSDB_CODE_SUCCESS) return code;
  return blockDataMergeNRows(*ppDst, pSrc, start, rows);
}

static int32_t streamTimeAlignBatchAddCarryBytes(uint64_t* pTotal, uint64_t bytes) {
  if (UINT64_MAX - *pTotal < bytes) return TSDB_CODE_OUT_OF_RANGE;
  *pTotal += bytes;
  return *pTotal > STREAM_TIME_ALIGN_BATCH_MAX_CARRY_BYTES ? TSDB_CODE_QRY_NOT_ENOUGH_BUFFER : TSDB_CODE_SUCCESS;
}

static uint64_t streamTimeAlignBatchVarAllocSize(uint32_t allocated, uint64_t required) {
  if (allocated >= required) return allocated;
  uint64_t size = allocated <= 1 ? 8 : allocated;
  while (size < required && size <= UINT32_MAX) {
    size = (uint64_t)(size * 1.5);
  }
  return size;
}

// Match createOneDataBlock/blockDataEnsureCapacity/colDataAssignNRows before
// copying. The block and its retained column capacities all count toward the
// carry budget; encoded payload size does not bound variable-column growth.
static int32_t streamTimeAlignBatchCarryCapacity(const SStreamTimeAlignBatchSlice* pSlice,
                                                 const SSDataBlock* pAligned, int32_t keepStart, int32_t rows,
                                                 uint64_t* pBytes) {
  if (pSlice == NULL || pAligned == NULL || pBytes == NULL || keepStart < 0 || rows <= 0 ||
      keepStart > pAligned->info.rows - rows) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t numOfCols = taosArrayGetSize(pAligned->pDataBlock);
  uint64_t total = sizeof(SSDataBlock) + sizeof(SArray);
  if (pSlice->pCarry != NULL && pSlice->pCarry->pDataBlock == NULL) return TSDB_CODE_INVALID_PARA;
  size_t arrayCapacity = pSlice->pCarry != NULL ? pSlice->pCarry->pDataBlock->capacity : TARRAY_MIN_SIZE;
  if (arrayCapacity == 0) return TSDB_CODE_INVALID_PARA;
  while (arrayCapacity < (size_t)numOfCols) arrayCapacity *= 2;
  int32_t code = streamTimeAlignBatchAddCarryBytes(&total, arrayCapacity * sizeof(SColumnInfoData));
  if (code != TSDB_CODE_SUCCESS) return code;

  for (int32_t i = 0; i < 2; ++i) {
    const SValue* pValue = pSlice->pCarry != NULL ? &pSlice->pCarry->info.pks[i] : &pAligned->info.pks[i];
    code = streamTimeAlignBatchAddCarryBytes(&total, pValue->nData);
    if (code != TSDB_CODE_SUCCESS) return code;
  }

  uint32_t rowCapacity = pSlice->pCarry != NULL ? pSlice->pCarry->info.capacity : 0;
  rowCapacity = TMAX(rowCapacity, (uint32_t)rows);
  for (int32_t i = 0; i < numOfCols; ++i) {
    const SColumnInfoData* pSrc = taosArrayGet(pAligned->pDataBlock, i);
    const SColumnInfoData* pDst =
        pSlice->pCarry != NULL ? taosArrayGet(pSlice->pCarry->pDataBlock, i) : NULL;
    if (pSrc == NULL || (pSlice->pCarry != NULL && pDst == NULL)) return TSDB_CODE_INVALID_PARA;

    uint64_t fixedBytes = IS_VAR_DATA_TYPE(pSrc->info.type) ? sizeof(int32_t) : (uint64_t)pSrc->info.bytes;
    code = streamTimeAlignBatchAddCarryBytes(&total, (uint64_t)rowCapacity * fixedBytes);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (!IS_VAR_DATA_TYPE(pSrc->info.type)) {
      code = streamTimeAlignBatchAddCarryBytes(&total, BitmapLen(rowCapacity));
      if (code != TSDB_CODE_SUCCESS) return code;
      continue;
    }

    uint64_t payloadBytes = 0;
    for (int32_t row = keepStart; row < keepStart + rows; ++row) {
      int32_t rowBytes = colDataGetRowLength(pSrc, row);
      if (rowBytes < 0) return TSDB_CODE_INVALID_PARA;
      payloadBytes += (uint32_t)rowBytes;
    }
    uint64_t allocated = pDst != NULL ? pDst->varmeta.allocLen : 0;
    allocated = streamTimeAlignBatchVarAllocSize((uint32_t)allocated, payloadBytes);
    if (allocated > UINT32_MAX) return TSDB_CODE_OUT_OF_MEMORY;
    code = streamTimeAlignBatchAddCarryBytes(&total, allocated);
    if (code != TSDB_CODE_SUCCESS) return code;
  }

  *pBytes = total;
  return TSDB_CODE_SUCCESS;
}

static int32_t streamTimeAlignBatchReadTs(const SSDataBlock* pBlock, int32_t tsSlotId, int32_t row,
                                          int64_t* pTs) {
  if (pBlock == NULL || pTs == NULL || tsSlotId < 0 || row < 0 || row >= pBlock->info.rows) {
    return TSDB_CODE_INVALID_PARA;
  }
  const SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, tsSlotId);
  if (pCol == NULL || pCol->info.type != TSDB_DATA_TYPE_TIMESTAMP || colDataIsNull_s(pCol, row)) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  *pTs = *(const int64_t*)colDataGetData(pCol, row);
  return TSDB_CODE_SUCCESS;
}

static int32_t streamTimeAlignBatchValidateNewBlock(SStreamTimeAlignBatchSlice* pSlice,
                                                    const SSDataBlock* pAligned) {
  int64_t lastTs = pSlice->lastInputTs;
  for (int32_t row = 0; row < pAligned->info.rows; ++row) {
    int64_t ts = 0;
    int32_t code = streamTimeAlignBatchReadTs(pAligned, pSlice->tsSlotId, row, &ts);
    if (code != TSDB_CODE_SUCCESS) return code;
    if ((pSlice->hasLastInputTs || row > 0) && ts <= lastTs) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    lastTs = ts;
  }
  if (pAligned->info.rows > 0) {
    pSlice->lastInputTs = lastTs;
    pSlice->hasLastInputTs = true;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t streamTimeAlignBatchFindRange(const SStreamTimeAlignBatchSlice* pSlice, const SSDataBlock* pBlock,
                                             int32_t firstRow, const STimeWindow* pWindow, int32_t* pOutStart,
                                             int32_t* pOutEnd) {
  int32_t rows = pBlock->info.rows;
  int32_t start = firstRow;
  int32_t end = firstRow;
  int64_t prevTs = 0;

  while (start < rows) {
    int64_t ts = 0;
    int32_t code = streamTimeAlignBatchReadTs(pBlock, pSlice->tsSlotId, start, &ts);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (start > firstRow && ts < prevTs) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    prevTs = ts;
    if (ts >= pWindow->skey) break;
    ++start;
  }

  end = start;
  while (end < rows) {
    int64_t ts = 0;
    int32_t code = streamTimeAlignBatchReadTs(pBlock, pSlice->tsSlotId, end, &ts);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (end > start && ts < prevTs) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    prevTs = ts;
    if (ts > pWindow->ekey) break;
    ++end;
  }

  *pOutStart = start;
  *pOutEnd = end;
  return TSDB_CODE_SUCCESS;
}

static int32_t streamTimeAlignBatchTakeCarry(SStreamTimeAlignBatchSlice* pSlice, const STimeWindow* pWindow,
                                             SSDataBlock** ppOut, bool* pWindowDone) {
  if (pSlice->pCarry == NULL || pSlice->carryRow >= pSlice->carryRows) {
    pSlice->carryRow = 0;
    pSlice->carryRows = 0;
    return TSDB_CODE_SUCCESS;
  }

  int32_t outStart = 0;
  int32_t outEnd = 0;
  int32_t code = streamTimeAlignBatchFindRange(pSlice, pSlice->pCarry, pSlice->carryRow, pWindow, &outStart,
                                               &outEnd);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (outEnd > outStart) {
    code = streamTimeAlignBatchCopyRows(&pSlice->pOut, pSlice->pCarry, outStart, outEnd - outStart);
    if (code != TSDB_CODE_SUCCESS) return code;
    *ppOut = pSlice->pOut;
  }

  pSlice->carryRow = outEnd;
  if (outEnd >= pSlice->carryRows) {
    pSlice->carryRow = 0;
    pSlice->carryRows = 0;
  } else {
    pSlice->windowDone = true;
    *pWindowDone = true;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t streamTimeAlignBatchSaveCarry(SStreamTimeAlignBatchSlice* pSlice, const SSDataBlock* pAligned,
                                             int32_t keepStart) {
  int32_t rows = pAligned->info.rows - keepStart;
  if (rows <= 0) return TSDB_CODE_SUCCESS;

  uint64_t bytes = 0;
  int32_t code = streamTimeAlignBatchCarryCapacity(pSlice, pAligned, keepStart, rows, &bytes);
  if (code == TSDB_CODE_QRY_NOT_ENOUGH_BUFFER) {
    pSlice->stopAfterWindow = true;
    return TSDB_CODE_SUCCESS;
  }
  if (code != TSDB_CODE_SUCCESS) return code;

  code = streamTimeAlignBatchCopyRows(&pSlice->pCarry, pAligned, keepStart, rows);
  if (code != TSDB_CODE_SUCCESS) return code;
  pSlice->carryRow = 0;
  pSlice->carryRows = rows;
  pSlice->carryPeakBytes = TMAX(pSlice->carryPeakBytes, bytes);
  return TSDB_CODE_SUCCESS;
}

static int32_t streamTimeAlignBatchTakeBlock(SStreamTimeAlignBatchSlice* pSlice, SSDataBlock* pAligned,
                                             const STimeWindow* pWindow, SSDataBlock** ppOut,
                                             bool* pWindowDone) {
  int32_t rows = pAligned->info.rows;
  if (rows <= 0) return TSDB_CODE_SUCCESS;

  int32_t outStart = 0;
  int32_t outEnd = 0;
  int32_t code = streamTimeAlignBatchFindRange(pSlice, pAligned, 0, pWindow, &outStart, &outEnd);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (outEnd > outStart) {
    code = streamTimeAlignBatchCopyRows(&pSlice->pOut, pAligned, outStart, outEnd - outStart);
    if (code != TSDB_CODE_SUCCESS) return code;
    *ppOut = pSlice->pOut;
  }

  if (outEnd < rows) {
    code = streamTimeAlignBatchSaveCarry(pSlice, pAligned, outEnd);
    if (code != TSDB_CODE_SUCCESS) return code;
    pSlice->windowDone = true;
    *pWindowDone = true;
  }
  return TSDB_CODE_SUCCESS;
}

void streamTimeAlignBatchSliceInit(SStreamTimeAlignBatchSlice* pSlice, int32_t tsSlotId) {
  if (pSlice == NULL) return;
  memset(pSlice, 0, sizeof(*pSlice));
  pSlice->tsSlotId = tsSlotId;
}

void streamTimeAlignBatchSliceDestroy(SStreamTimeAlignBatchSlice* pSlice) {
  if (pSlice == NULL) return;
  blockDataDestroy(pSlice->pCarry);
  blockDataDestroy(pSlice->pOut);
  memset(pSlice, 0, sizeof(*pSlice));
  pSlice->tsSlotId = -1;
}

void streamTimeAlignBatchSliceReset(SStreamTimeAlignBatchSlice* pSlice) {
  if (pSlice == NULL) return;
  int32_t tsSlotId = pSlice->tsSlotId;
  streamTimeAlignBatchSliceDestroy(pSlice);
  pSlice->tsSlotId = tsSlotId;
}

int32_t streamTimeAlignBatchSliceStep(SStreamTimeAlignBatchSlice* pSlice, SSDataBlock* pAligned, bool sourceEof,
                                      const STimeWindow* pWindow, SSDataBlock** ppOut, bool* pWindowDone) {
  if (pSlice == NULL || pWindow == NULL || ppOut == NULL || pWindowDone == NULL || pSlice->tsSlotId < 0) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pWindow->skey > pWindow->ekey) return TSDB_CODE_INVALID_PARA;

  *ppOut = NULL;
  *pWindowDone = false;
  if (!pSlice->windowValid || pSlice->window.skey != pWindow->skey || pSlice->window.ekey != pWindow->ekey) {
    pSlice->window = *pWindow;
    pSlice->windowValid = true;
    pSlice->windowDone = false;
  }
  if (pSlice->windowDone) {
    *pWindowDone = true;
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = streamTimeAlignBatchTakeCarry(pSlice, pWindow, ppOut, pWindowDone);
  if (code != TSDB_CODE_SUCCESS || *ppOut != NULL || *pWindowDone) return code;

  if (pAligned != NULL) {
    code = streamTimeAlignBatchValidateNewBlock(pSlice, pAligned);
    if (code != TSDB_CODE_SUCCESS) return code;
    code = streamTimeAlignBatchTakeBlock(pSlice, pAligned, pWindow, ppOut, pWindowDone);
    if (code != TSDB_CODE_SUCCESS) return code;
  }

  if (sourceEof && *ppOut == NULL && pSlice->carryRows == 0) {
    pSlice->windowDone = true;
    *pWindowDone = true;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t streamTimeAlignBatchPlaceholderKind(const SNode* pNode) {
  if (pNode == NULL || nodeType(pNode) != QUERY_NODE_FUNCTION) return 0;
  const SFunctionNode* pFunc = (const SFunctionNode*)pNode;
  if (strcasecmp(pFunc->functionName, "_twstart") == 0) return 1;
  if (strcasecmp(pFunc->functionName, "_twend") == 0) return 2;
  return 0;
}

static bool streamTimeAlignBatchIsPrimaryTs(const SNode* pNode) {
  if (pNode == NULL || nodeType(pNode) != QUERY_NODE_COLUMN) return false;
  const SColumnNode* pCol = (const SColumnNode*)pNode;
  return pCol->isPrimTs || pCol->colId == PRIMARYKEY_TIMESTAMP_COL_ID;
}

static EDealRes streamTimeAlignBatchCheckExpr(SNode* pNode, void* pContext) {
  STimeAlignBatchExprCtx* pCtx = pContext;
  if (pNode == NULL) return DEAL_RES_CONTINUE;
  if (nodeType(pNode) == QUERY_NODE_CORRELATED_SUBQUERY) {
    pCtx->forbidden = true;
    return DEAL_RES_END;
  }
  if (nodeType(pNode) != QUERY_NODE_FUNCTION) return DEAL_RES_CONTINUE;

  const SFunctionNode* pFunc = (const SFunctionNode*)pNode;
  const char*          pName = pFunc->functionName;
  if (strncasecmp(pName, "_tprev_", 7) == 0 || strncasecmp(pName, "_tnext_", 7) == 0 ||
      strncasecmp(pName, "_tpre_", 6) == 0 || fmIsUserDefinedFunc(pFunc->funcId) ||
      fmIsVolatileFunc(pFunc->funcId) || fmIsRepeatScanFunc(pFunc->funcId) || fmIsCumulativeFunc(pFunc->funcId) ||
      fmIsMultiRowsFunc(pFunc->funcId)) {
    pCtx->forbidden = true;
    return DEAL_RES_END;
  }
  if (fmIsPlaceHolderFunc(pFunc->funcId) && streamTimeAlignBatchPlaceholderKind(pNode) == 0) {
    pCtx->forbidden = true;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

static bool streamTimeAlignBatchExprsAllowed(SNodeList* pList, STimeAlignBatchPlanCtx* pCtx) {
  SNode* pNode = NULL;
  FOREACH(pNode, pList) {
    STimeAlignBatchExprCtx expr = {0};
    nodesWalkExpr(pNode, streamTimeAlignBatchCheckExpr, &expr);
    if (expr.forbidden) {
      pCtx->forbiddenFunc = true;
      return false;
    }
  }
  return true;
}

static bool streamTimeAlignBatchRangeComparison(SNode* pNode, STimeAlignBatchPlanCtx* pCtx) {
  if (pNode == NULL || nodeType(pNode) != QUERY_NODE_OPERATOR) return false;
  SOperatorNode* pOp = (SOperatorNode*)pNode;
  int32_t        leftKind = streamTimeAlignBatchPlaceholderKind(pOp->pLeft);
  int32_t        rightKind = streamTimeAlignBatchPlaceholderKind(pOp->pRight);
  bool           leftTs = streamTimeAlignBatchIsPrimaryTs(pOp->pLeft);
  bool           rightTs = streamTimeAlignBatchIsPrimaryTs(pOp->pRight);

  if (leftTs && rightKind == 1 && pOp->opType == OP_TYPE_GREATER_EQUAL) {
    if (pCtx->hasLower) return false;
    pCtx->hasLower = true;
    return true;
  }
  if (leftTs && rightKind == 2 && pOp->opType == OP_TYPE_LOWER_EQUAL) {
    if (pCtx->hasUpper) return false;
    pCtx->hasUpper = true;
    return true;
  }
  if (rightTs && leftKind == 1 && pOp->opType == OP_TYPE_LOWER_EQUAL) {
    if (pCtx->hasLower) return false;
    pCtx->hasLower = true;
    return true;
  }
  if (rightTs && leftKind == 2 && pOp->opType == OP_TYPE_GREATER_EQUAL) {
    if (pCtx->hasUpper) return false;
    pCtx->hasUpper = true;
    return true;
  }
  return false;
}

static bool streamTimeAlignBatchRangeCondition(SNode* pNode, STimeAlignBatchPlanCtx* pCtx) {
  if (pNode == NULL) return false;
  if (nodeType(pNode) == QUERY_NODE_LOGIC_CONDITION) {
    SLogicConditionNode* pCond = (SLogicConditionNode*)pNode;
    if (pCond->condType != LOGIC_COND_TYPE_AND) return false;
    SNode* pChild = NULL;
    FOREACH(pChild, pCond->pParameterList) {
      if (!streamTimeAlignBatchRangeCondition(pChild, pCtx)) return false;
    }
    return true;
  }
  return streamTimeAlignBatchRangeComparison(pNode, pCtx);
}

static bool streamTimeAlignBatchCommonAllowed(SOperatorInfo* pOper, STimeAlignBatchPlanCtx* pCtx,
                                              bool isHost) {
  if (pOper == NULL || pOper->pPhyNode == NULL) return false;
  const SPhysiNode* pNode = (const SPhysiNode*)pOper->pPhyNode;
  if (pNode->pLimit != NULL || pNode->pSlimit != NULL) return false;
  if (isHost) {
    STimeAlignBatchPlanCtx range = {.hasLower = false, .hasUpper = false};
    if (!streamTimeAlignBatchRangeCondition(pNode->pConditions, &range) || !range.hasLower || !range.hasUpper) {
      return false;
    }
    pCtx->hasLower = range.hasLower;
    pCtx->hasUpper = range.hasUpper;
  } else if (pNode->pConditions != NULL) {
    return false;
  }

  switch (nodeType(pNode)) {
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT: {
      const SProjectPhysiNode* pProject = (const SProjectPhysiNode*)pNode;
      return !pProject->timeAlignProject &&
             streamTimeAlignBatchExprsAllowed(pProject->pProjections, pCtx);
    }
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG: {
      const SAggPhysiNode* pAgg = (const SAggPhysiNode*)pNode;
      return streamTimeAlignBatchExprsAllowed(pAgg->pExprs, pCtx) &&
             streamTimeAlignBatchExprsAllowed(pAgg->pGroupKeys, pCtx) &&
             streamTimeAlignBatchExprsAllowed(pAgg->pAggFuncs, pCtx);
    }
    case QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN: {
      const SVirtualScanPhysiNode* pScan = (const SVirtualScanPhysiNode*)pNode;
      return !pScan->twoPassMode && pScan->scan.node.inputTsOrder != ORDER_DESC &&
             pScan->scan.node.outputTsOrder != ORDER_DESC &&
             streamTimeAlignBatchExprsAllowed(pScan->pAlignCols, pCtx) &&
             streamTimeAlignBatchExprsAllowed(pScan->pTargets, pCtx) &&
             streamTimeAlignBatchExprsAllowed(pScan->scan.pScanCols, pCtx);
    }
    case QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL: {
      const SDynQueryCtrlPhysiNode* pDyn = (const SDynQueryCtrlPhysiNode*)pNode;
      if (pDyn->qType != DYN_QTYPE_VTB_SCAN) return false;
      // A virtual supertable can span multiple children in one scan. Reuse is
      // safe only when dynTbname binds each request to one fixed virtual child.
      if (pDyn->vtbScan.isSuperTable && !pDyn->dynTbname) return false;
      pCtx->hasVirtualSuperTable = pCtx->hasVirtualSuperTable || pDyn->vtbScan.isSuperTable;
      return LIST_LENGTH(pDyn->vtbScan.pRefTagCols) == 0 &&
             pDyn->vtbScan.pTagFilterCond == NULL && !pDyn->vtbScan.hasLocalTag &&
             pDyn->vtbScan.tagRefSourceSuid == 0 &&
             streamTimeAlignBatchExprsAllowed(pDyn->vtbScan.pScanCols, pCtx);
    }
    case QUERY_NODE_PHYSICAL_PLAN_EXCHANGE: {
      const SExchangePhysiNode* pExchange = (const SExchangePhysiNode*)pNode;
      if (pExchange->localBlockExchange) return false;
      if (LIST_LENGTH(pExchange->pSrcEndPoints) == 0 && !pExchange->node.dynamicOp) {
        return false;
      }
      SNode* pSourceNode = NULL;
      FOREACH(pSourceNode, pExchange->pSrcEndPoints) {
        if (nodeType(pSourceNode) != QUERY_NODE_DOWNSTREAM_SOURCE) return false;
        const SDownstreamSourceNode* pSource = (const SDownstreamSourceNode*)pSourceNode;
        if (pSource->localExec || pSource->fetchMsgType != TDMT_STREAM_FETCH) return false;
      }
      pCtx->hasExchange = true;
      return true;
    }
    default:
      return false;
  }
}

static bool streamTimeAlignBatchOperatorContains(const SOperatorInfo* pOper, const SOperatorInfo* pTarget) {
  if (pOper == NULL) return false;
  if (pOper == pTarget) return true;
  for (int32_t i = 0; i < pOper->numOfDownstream; ++i) {
    if (streamTimeAlignBatchOperatorContains(pOper->pDownstream[i], pTarget)) return true;
  }
  return false;
}

static void streamTimeAlignBatchFindHost(SOperatorInfo* pOper, STimeAlignBatchPlanCtx* pCtx) {
  if (pOper == NULL) return;
  const SPhysiNode* pNode = pOper->pPhyNode;
  if (pNode != NULL && nodeType(pNode) == QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN &&
      LIST_LENGTH(((const SVirtualScanPhysiNode*)pNode)->pAlignCols) > 0) {
    int32_t tsSlotId = -1;
    ++pCtx->hostCount;
    if (!virtualScanTimeAlignBatchProbe(pOper, &tsSlotId) || tsSlotId < 0) {
      pCtx->invalid = true;
    } else if (pCtx->pHost == NULL) {
      pCtx->pHost = pOper;
    }
  }
  for (int32_t i = 0; i < pOper->numOfDownstream; ++i) {
    streamTimeAlignBatchFindHost(pOper->pDownstream[i], pCtx);
  }
}

static bool streamTimeAlignBatchValidatePipeline(SOperatorInfo* pOper, STimeAlignBatchPlanCtx* pCtx) {
  if (pOper == NULL || pOper->pPhyNode == NULL) return false;
  if (nodeType(pOper->pPhyNode) == QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN) return false;
  if (!streamTimeAlignBatchCommonAllowed(pOper, pCtx, false)) return false;
  for (int32_t i = 0; i < pOper->numOfDownstream; ++i) {
    if (!streamTimeAlignBatchValidatePipeline(pOper->pDownstream[i], pCtx)) return false;
  }
  return true;
}

static bool streamTimeAlignBatchValidateTree(SOperatorInfo* pOper, STimeAlignBatchPlanCtx* pCtx) {
  if (pOper == NULL || pCtx->pHost == NULL) return false;
  if (pOper == pCtx->pHost) {
    if (!streamTimeAlignBatchCommonAllowed(pOper, pCtx, true)) return false;
    for (int32_t i = 0; i < pOper->numOfDownstream; ++i) {
      if (!streamTimeAlignBatchValidatePipeline(pOper->pDownstream[i], pCtx)) return false;
    }
    return true;
  }

  if (!streamTimeAlignBatchOperatorContains(pOper, pCtx->pHost) || pOper->pPhyNode == NULL) {
    return false;
  }
  ENodeType type = nodeType(pOper->pPhyNode);
  if (type != QUERY_NODE_PHYSICAL_PLAN_PROJECT && type != QUERY_NODE_PHYSICAL_PLAN_HASH_AGG &&
      type != QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL) {
    return false;
  }
  if (!streamTimeAlignBatchCommonAllowed(pOper, pCtx, false)) return false;
  if (type != QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL) {
    return pOper->numOfDownstream == 1 && streamTimeAlignBatchValidateTree(pOper->pDownstream[0], pCtx);
  }

  // VTB_SCAN owns one aligned data branch and may own one metadata Exchange.
  // The latter is fully reset on every Advance; only the host branch survives.
  if (pOper->numOfDownstream != 1 && pOper->numOfDownstream != 2) return false;
  for (int32_t i = 0; i < pOper->numOfDownstream; ++i) {
    SOperatorInfo* pChild = pOper->pDownstream[i];
    if (streamTimeAlignBatchOperatorContains(pChild, pCtx->pHost)) {
      if (!streamTimeAlignBatchValidateTree(pChild, pCtx)) return false;
    } else if (pChild == NULL || pChild->operatorType != QUERY_NODE_PHYSICAL_PLAN_EXCHANGE ||
               !streamTimeAlignBatchValidatePipeline(pChild, pCtx)) {
      return false;
    }
  }
  return true;
}

bool streamTimeAlignBatchPlanEligible(SExecTaskInfo* pTaskInfo) {
  if (pTaskInfo == NULL || pTaskInfo->pRoot == NULL || pTaskInfo->pStreamRuntimeInfo == NULL ||
      pTaskInfo->pSubJobCtx != NULL || pTaskInfo->pRoot->operatorType == QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN) {
    return false;
  }

  pTaskInfo->timeAlignBatchHost = NULL;
  pTaskInfo->timeAlignBatchSuperTable = false;
  STimeAlignBatchPlanCtx ctx = {0};
  streamTimeAlignBatchFindHost(pTaskInfo->pRoot, &ctx);
  if (ctx.invalid || ctx.hostCount != 1 || ctx.pHost == NULL) return false;
  if (!streamTimeAlignBatchValidateTree(pTaskInfo->pRoot, &ctx)) return false;
  if (ctx.forbiddenFunc || !ctx.hasLower || !ctx.hasUpper || !ctx.hasExchange) return false;
  pTaskInfo->timeAlignBatchHost = ctx.pHost;
  pTaskInfo->timeAlignBatchSuperTable = ctx.hasVirtualSuperTable;
  return true;
}

static bool streamTimeAlignBatchHasFixedTbname(const SStreamRuntimeFuncInfo* pRuntime) {
  if (pRuntime == NULL || pRuntime->isMultiGroupCalc || !pRuntime->stbPartByTbname ||
      pRuntime->pStreamPartColVals == NULL) {
    return false;
  }

  // A virtual supertable may still span multiple children even when the
  // trigger is partitioned by tbname. Shared-scan reuse is safe only after
  // the request binds to one child with a non-null tbname uid; otherwise an
  // empty child can be mistaken for the window boundary and drop later rows.
  int32_t tbnameCount = 0;
  for (int32_t i = 0; i < taosArrayGetSize(pRuntime->pStreamPartColVals); ++i) {
    const SStreamGroupValue* pValue = taosArrayGet(pRuntime->pStreamPartColVals, i);
    if (pValue == NULL || !pValue->isTbname) continue;
    if (pValue->isNull || pValue->uid == 0) return false;
    ++tbnameCount;
  }
  return tbnameCount == 1;
}

bool streamTimeAlignBatchRequestEligible(const SExecTaskInfo* pTaskInfo) {
  if (pTaskInfo == NULL) return false;
  if (!pTaskInfo->timeAlignBatchSuperTable) return true;
  if (pTaskInfo->pStreamRuntimeInfo == NULL) return false;
  return streamTimeAlignBatchHasFixedTbname(&pTaskInfo->pStreamRuntimeInfo->funcInfo);
}

int32_t streamTimeAlignBatchBuildFetchView(const SStreamRuntimeFuncInfo* pSrc, const STimeWindow* pEnvelope,
                                           SArray** ppParams, SStreamRuntimeFuncInfo* pView) {
  if (pSrc == NULL || pEnvelope == NULL || ppParams == NULL || pView == NULL ||
      pSrc->pStreamPesudoFuncVals == NULL || pSrc->isMultiGroupCalc || pEnvelope->skey > pEnvelope->ekey) {
    return TSDB_CODE_INVALID_PARA;
  }

  *ppParams = NULL;
  int32_t nParams = taosArrayGetSize(pSrc->pStreamPesudoFuncVals);
  SArray* pParams = taosArrayInit(nParams + 1, sizeof(SSTriggerCalcParam));
  if (pParams == NULL) return terrno;
  if (taosArrayAddAll(pParams, pSrc->pStreamPesudoFuncVals) == NULL) {
    taosArrayDestroy(pParams);
    return terrno;
  }

  SSTriggerCalcParam envelope = {.wstart = pEnvelope->skey,
                                 .wend = pEnvelope->ekey,
                                 .wduration = pEnvelope->ekey - pEnvelope->skey};
  if (taosArrayPush(pParams, &envelope) == NULL) {
    taosArrayDestroy(pParams);
    return terrno;
  }

  *pView = *pSrc;
  pView->pStreamPesudoFuncVals = pParams;
  pView->curIdx = nParams;
  *ppParams = pParams;
  return TSDB_CODE_SUCCESS;
}

void streamTimeAlignBatchFreeFetchView(SArray* pParams) { taosArrayDestroy(pParams); }

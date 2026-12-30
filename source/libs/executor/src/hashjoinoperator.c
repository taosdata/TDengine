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

#include "executorInt.h"
#include "filter.h"
#include "function.h"
#include "functionMgt.h"
#include "hashjoin.h"
#include "joinUtil.h"
#include "operator.h"
#include "os.h"
#include "querynodes.h"
#include "querytask.h"
#include "tcompare.h"
#include "tdatablock.h"
#include "thash.h"
#include "tmsg.h"
#include "ttime.h"
#include "ttypes.h"

static const uint16_t HJOIN_INVALID_PAGE_ID = UINT16_MAX;

#if defined(BUILD_TEST)
typedef struct SHJoinTestFailureHooks {
  bool failHashInitOnce;
  bool failPagePushOnce;
  bool failAfterPageGrowthOnce;
} SHJoinTestFailureHooks;

static SHJoinTestFailureHooks gHJoinTestFailureHooks = {0};

void hJoinTestFailHashInitOnce(void) { gHJoinTestFailureHooks.failHashInitOnce = true; }

void hJoinTestFailPagePushOnce(void) { gHJoinTestFailureHooks.failPagePushOnce = true; }

void hJoinTestFailAfterPageGrowthOnce(void) { gHJoinTestFailureHooks.failAfterPageGrowthOnce = true; }

void hJoinTestResetFailureHooks(void) { gHJoinTestFailureHooks = (SHJoinTestFailureHooks){0}; }

static bool hJoinTestTakeFailure(bool* pFailure) {
  bool fail = *pFailure;
  *pFailure = false;
  if (fail) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
  }
  return fail;
}
#endif

static SSHashObj* hJoinCreateKeyHash(const SHJoinOperatorInfo* join,
                                    size_t capacity) {
#if defined(BUILD_TEST)
  if (hJoinTestTakeFailure(&gHJoinTestFailureHooks.failHashInitOnce)) {
    return NULL;
  }
#endif
  return tSimpleHashInit(capacity, join->compactKeys ? taosCompactKeyHash
                                                    : MurmurHash3_32);
}

bool hJoinBlkReachThreshold(SHJoinOperatorInfo* pInfo, int64_t blkRows) {
  if (INT64_MAX == pInfo->ctx.limit || pInfo->pFinFilter != NULL) {
    return blkRows >= pInfo->blkThreshold;
  }

  return blkRows >= pInfo->finBlk->info.capacity ||
         (pInfo->execInfo.resRows + blkRows) >= pInfo->ctx.limit;
}

int32_t hJoinHandleMidRemains(SHJoinOperatorInfo* pJoin, SHJoinCtx* pCtx) {
  TSWAP(pJoin->midBlk, pJoin->finBlk);

  pCtx->midRemains = false;

  return TSDB_CODE_SUCCESS;
}

int32_t hJoinCopyMergeMidBlk(SHJoinOperatorInfo* pJoin, SSDataBlock** ppMid, SSDataBlock** ppFin) {
  SHJoinCtx*    pCtx = &pJoin->ctx;
  SSDataBlock* pLess = *ppMid;
  SSDataBlock* pMore = *ppFin;

/*
  if ((*ppMid)->info.rows < (*ppFin)->info.rows) {
    pLess = (*ppMid);
    pMore = (*ppFin);
  } else {
    pLess = (*ppFin);
    pMore = (*ppMid);
  }
*/

  int32_t mergeRows = pLess->info.rows;
  if (pJoin->ctx.limit != INT64_MAX && pJoin->pFinFilter == NULL) {
    mergeRows = TMIN(mergeRows, pJoin->ctx.limit - pJoin->execInfo.resRows);
  }
  if (mergeRows <= 0) {
    pCtx->midRemains = false;
    return TSDB_CODE_SUCCESS;
  }

  int32_t totalRows = pMore->info.rows + mergeRows;
  if (totalRows <= pMore->info.capacity) {
    HJ_ERR_RET(blockDataMergeNRows(pMore, pLess, pLess->info.rows - mergeRows, mergeRows));
    if (mergeRows == pLess->info.rows) {
      blockDataCleanup(pLess);
    } else {
      blockDataShrinkNRows(pLess, mergeRows);
    }
    pCtx->midRemains = false;
  } else {
    int32_t copyRows = pMore->info.capacity - pMore->info.rows;
    HJ_ERR_RET(blockDataMergeNRows(pMore, pLess, pLess->info.rows - copyRows, copyRows));
    blockDataShrinkNRows(pLess, copyRows);
    pCtx->midRemains = true;
    mergeRows = copyRows;
  }
  pJoin->execInfo.resRows += mergeRows;

/*
  if (pMore != (*ppFin)) {
    TSWAP(*ppMid, *ppFin);
  }
*/

  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinProbeEndFull(SHJoinOperatorInfo* pJoin, bool* needBreak, bool* needContinue) {
  *needBreak = false;
  *needContinue = false;

  if (pJoin->ctx.buildNMatchDone) {
    return TSDB_CODE_SUCCESS;
  }

  if (pJoin->ctx.limit != INT64_MAX && pJoin->pFinFilter == NULL && pJoin->execInfo.resRows >= pJoin->ctx.limit) {
    pJoin->ctx.buildNMatchDone = true;
    pJoin->ctx.rowRemains = false;
    return TSDB_CODE_SUCCESS;
  }

  HJ_ERR_RET(hJoinEmitBuildNMatchRows(pJoin));
  pJoin->ctx.rowRemains = false;

  if (pJoin->finBlk->info.rows > 0) {
    *needBreak = true;
    return TSDB_CODE_SUCCESS;
  }

  if (!pJoin->ctx.buildNMatchDone) {
    *needContinue = true;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinGetNextDownstreamBlock(SOperatorInfo* pOperator, int32_t idx, SSDataBlock** ppBlock) {
  QRY_PARAM_CHECK(ppBlock);
  *ppBlock = NULL;
  if (isTaskKilled(pOperator->pTaskInfo)) {
    return pOperator->pTaskInfo->code;
  }

  return getNextBlockFromDownstreamChecked(pOperator, idx, true, ppBlock);
}

int32_t hJoinSetImplFp(SHJoinOperatorInfo* pJoin) {
  pJoin->buildFp = hJoinBuildHash;
  pJoin->probeEndFp = NULL;

  switch (pJoin->joinType) {
    case JOIN_TYPE_INNER:
      pJoin->joinFp = hInnerJoinDo;
      break;
    case JOIN_TYPE_LEFT:
    case JOIN_TYPE_RIGHT: {
      switch (pJoin->subType) {
        case JOIN_STYPE_OUTER:          
          pJoin->joinFp = hLeftJoinDo;
          break;
        case JOIN_STYPE_SEMI:
          pJoin->joinFp = hSemiJoinDo;
          break;
        case JOIN_STYPE_ANTI:
          pJoin->joinFp = hAntiJoinDo;
          break;
        default:
          break;
      }
      break;
    }
    case JOIN_TYPE_FULL:
      if (JOIN_STYPE_OUTER == pJoin->subType) {
        pJoin->joinFp = hFullJoinDo;
        pJoin->buildFp = hFullJoinBuildHash;
        pJoin->probeEndFp = hJoinProbeEndFull;
      }
      break;
    default:
      break;
  }

  if (NULL == pJoin->joinFp) {
    qError("hash join type is not supported yet, joinType:%d, subType:%d", pJoin->joinType, pJoin->subType);
    return TSDB_CODE_OPS_NOT_SUPPORT;
  }

  return TSDB_CODE_SUCCESS;
}


int32_t hJoinLaunchPrimExpr(SSDataBlock* pBlock, SHJoinTableCtx* pTable, int32_t startIdx, int32_t endIdx) {
  if (NULL == pTable->primExpr) {
    return TSDB_CODE_SUCCESS;
  }

  SHJoinPrimExprCtx* pCtx = &pTable->primCtx;
  SColumnInfoData* pPrimOut = taosArrayGet(pBlock->pDataBlock, pTable->primCtx.targetSlotId);
  if (NULL == pPrimOut) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (HJ_PRIM_VALUE == pCtx->type) {
    int64_t ts = 0;
    HJ_ERR_RET(convertTimePrecisionChecked(pCtx->constTs, pCtx->precision, pPrimOut->info.precision, &ts));
    return colDataSetNItems(pPrimOut, startIdx, (char*)&ts,
                            endIdx - startIdx + 1, 1, false);
  }

  SColumnInfoData* pPrimIn = taosArrayGet(pBlock->pDataBlock, pTable->primCol->srcSlot);
  if (NULL == pPrimIn) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  int8_t srcPrec = pPrimIn->info.precision;
  if (HJ_PRIM_TIMESTAMP_SCALE == pCtx->type) {
    for (int32_t i = startIdx; i <= endIdx; ++i) {
      if (colDataIsNull_s(pPrimIn, i)) {
        HJ_ERR_RET(colDataSetVal(pPrimOut, i, NULL, true));
        continue;
      }
      int64_t ts = ((int64_t*)pPrimIn->pData)[i];
      HJ_ERR_RET(convertTimePrecisionChecked(ts, srcPrec, pCtx->targetPrec, &ts));
      HJ_ERR_RET(colDataSetVal(pPrimOut, i, (const char*)&ts, false));
    }
    return TSDB_CODE_SUCCESS;
  }

  int8_t targetPrec = pCtx->precision;
  if (srcPrec != TSDB_TIME_PRECISION_MILLI && srcPrec != TSDB_TIME_PRECISION_MICRO &&
      srcPrec != TSDB_TIME_PRECISION_NANO) {
    srcPrec = targetPrec;
  }

  if (pCtx->tz != NULL) {
    for (int32_t i = startIdx; i <= endIdx; ++i) {
      if (colDataIsNull_s(pPrimIn, i)) {
        HJ_ERR_RET(colDataSetVal(pPrimOut, i, NULL, true));
        continue;
      }
      int64_t ts = ((int64_t*)pPrimIn->pData)[i];
      if (srcPrec != targetPrec) {
        HJ_ERR_RET(convertTimePrecisionChecked(ts, srcPrec, targetPrec, &ts));
      }
      ts = taosTimeTruncateIANA(ts, pCtx->truncateUnit, pCtx->fdow, pCtx->precision, pCtx->tz);
      HJ_ERR_RET(colDataSetVal(pPrimOut, i, (const char*)&ts, false));
    }
  } else {
    int64_t factor = TSDB_TICK_PER_SECOND(pCtx->precision);
    int64_t weekShift = (pCtx->truncateUnit == 604800LL * factor) ?
                        ((int64_t)pCtx->fdow - UNIX_EPOCH_WDAY) * 86400LL * factor : 0;
    if (0 != pCtx->timezoneUnit || 0 != weekShift) {
      for (int32_t i = startIdx; i <= endIdx; ++i) {
        if (colDataIsNull_s(pPrimIn, i)) {
          HJ_ERR_RET(colDataSetVal(pPrimOut, i, NULL, true));
          continue;
        }
        int64_t ts = ((int64_t*)pPrimIn->pData)[i];
        if (srcPrec != targetPrec) {
          HJ_ERR_RET(convertTimePrecisionChecked(ts, srcPrec, targetPrec, &ts));
        }
        int64_t rem = (ts + pCtx->timezoneUnit - weekShift) % pCtx->truncateUnit;
        if (rem < 0) {
          rem += pCtx->truncateUnit;
        }
        ts -= rem;
        HJ_ERR_RET(colDataSetVal(pPrimOut, i, (const char*)&ts, false));
      }
    } else {
      for (int32_t i = startIdx; i <= endIdx; ++i) {
        if (colDataIsNull_s(pPrimIn, i)) {
          HJ_ERR_RET(colDataSetVal(pPrimOut, i, NULL, true));
          continue;
        }
        int64_t ts = ((int64_t*)pPrimIn->pData)[i];
        if (srcPrec != targetPrec) {
          HJ_ERR_RET(convertTimePrecisionChecked(ts, srcPrec, targetPrec, &ts));
        }
        ts = ts / pCtx->truncateUnit * pCtx->truncateUnit;
        HJ_ERR_RET(colDataSetVal(pPrimOut, i, (const char*)&ts, false));
      }
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinLaunchKeyExprs(SSDataBlock* pBlock, SHJoinTableCtx* pTable) {
  SExprSupp* pSup = &pTable->keyExprSupp;
  if (0 == pSup->numOfExprs) return TSDB_CODE_SUCCESS;
  return projectApplyFunctions(pSup->pExprInfo, pBlock, pBlock, pSup->pCtx, pSup->numOfExprs, NULL,
                               GET_STM_RTINFO(pTable->taskInfo), pTable->taskInfo);
}


static int64_t hJoinGetSingleKeyRowsNum(SBufRowInfo* pRow) {
  int64_t rows = 0;
  while (pRow) {
    rows++;
    pRow = pRow->next;
  }
  return rows;
}

static int64_t hJoinGetRowsNumOfKeyHash(SSHashObj* pHash) {
  SGroupData* pGroup = NULL;
  int32_t iter = 0;
  int64_t rowsNum = 0;
  
  while (NULL != (pGroup = tSimpleHashIterate(pHash, pGroup, &iter))) {
    int32_t* pKey = tSimpleHashGetKey(pGroup, NULL);
    int64_t rows = hJoinGetSingleKeyRowsNum(pGroup->rows);
    //qTrace("build_key:%d, rows:%" PRId64, *pKey, rows);
    rowsNum += rows;
  }

  return rowsNum;
}

static int32_t hJoinInitKeyColsInfo(SHJoinTableCtx* pTable, SNodeList* pList, SNodeList* pPeerList) {
  pTable->keyNum = LIST_LENGTH(pList);
  
  pTable->keyCols = taosMemoryCalloc(pTable->keyNum, sizeof(SHJoinColInfo));
  if (NULL == pTable->keyCols) {
    return terrno;
  }

  int64_t bufSize = 0;
  bool needKeyBuf = pTable->keyNum > 1;
  int32_t i = 0;
  SNode* pNode = NULL;
  SListCell* pPeerCell = NULL != pPeerList ? pPeerList->pHead : NULL;
  FOREACH(pNode, pList) {
    SExprNode* pExpr = QUERY_NODE_TARGET == nodeType(pNode) ? (SExprNode*)((STargetNode*)pNode)->pExpr : (SExprNode*)pNode;
    int32_t slotId = QUERY_NODE_TARGET == nodeType(pNode) ? ((STargetNode*)pNode)->slotId : ((SColumnNode*)pNode)->slotId;
    pTable->keyCols[i].srcSlot = slotId;
    SNode* pPeer = NULL != pPeerCell ? pPeerCell->pNode : NULL;
    if (NULL != pPeerCell) {
      pPeerCell = pPeerCell->pNext;
    }
    pTable->keyCols[i].isExpr = QUERY_NODE_TARGET == nodeType(pNode) ||
                                (NULL != pPeer && QUERY_NODE_TARGET == nodeType(pPeer));
    pTable->keyCols[i].type = pExpr->resType.type;
    pTable->keyCols[i].precision = pExpr->resType.precision;
    pTable->keyCols[i].sourcePrecision = pExpr->resType.precision;
    if (pPeer != NULL) {
      SExprNode* pPeerExpr = QUERY_NODE_TARGET == nodeType(pPeer) ?
          (SExprNode*)((STargetNode*)pPeer)->pExpr : (SExprNode*)pPeer;
      if (pExpr->resType.type != pPeerExpr->resType.type) {
        if (!IS_NUMERIC_TYPE(pExpr->resType.type) ||
            !IS_NUMERIC_TYPE(pPeerExpr->resType.type)) {
          return TSDB_CODE_PLAN_NOT_SUPPORT_JOIN_COND;
        }
        int32_t commonType = vectorGetConvertType(pExpr->resType.type,
                                                 pPeerExpr->resType.type);
        if (commonType < TSDB_DATA_TYPE_NULL ||
            commonType >= TSDB_DATA_TYPE_MAX) {
          return TSDB_CODE_PLAN_NOT_SUPPORT_JOIN_COND;
        }
        pTable->keyCols[i].type = commonType;
      }
      if (pExpr->resType.type == TSDB_DATA_TYPE_TIMESTAMP &&
          pPeerExpr->resType.type == TSDB_DATA_TYPE_TIMESTAMP &&
          pPeerExpr->resType.precision != pExpr->resType.precision) {
        pTable->keyCols[i].timestampKey = true;
        pTable->hasTimestampKeys = true;
      }
      if (pExpr->resType.type == TSDB_DATA_TYPE_TIMESTAMP &&
          pPeerExpr->resType.type == TSDB_DATA_TYPE_TIMESTAMP &&
          pPeerExpr->resType.precision > pTable->keyCols[i].precision) {
        pTable->keyCols[i].precision = pPeerExpr->resType.precision;
      }
    }
    int8_t keyType = pTable->keyCols[i].type;
    pTable->keyCols[i].vardata = IS_VAR_DATA_TYPE(keyType);
    pTable->keyCols[i].bytes = keyType == pExpr->resType.type
                                 ? pExpr->resType.bytes
                                 : tDataTypes[keyType].bytes;
    pTable->keyCols[i].bufOffset = bufSize;
    bufSize += pTable->keyCols[i].timestampKey ? sizeof(STimestampKey) : pTable->keyCols[i].bytes;
    if (pExpr->resType.type == TSDB_DATA_TYPE_TIMESTAMP) {
      needKeyBuf = true;
    }
    ++i;
  }

  if (pTable->multiGroupJoin) {
    bufSize += sizeof(pTable->baseGId);
  }

  if (needKeyBuf || pTable->multiGroupJoin || pTable->keyNum > 1) {
    pTable->keyBuf = taosMemoryMalloc(bufSize);
    if (NULL == pTable->keyBuf) {
      return terrno;
    }
    pTable->keyBufCap = bufSize;
  }

  return TSDB_CODE_SUCCESS;
}

static void hJoinNormalizeTimestampKeyPrecision(SHJoinTableCtx* pLeft, SHJoinTableCtx* pRight) {
  int32_t keyNum = TMIN(pLeft->keyNum, pRight->keyNum);
  for (int32_t i = 0; i < keyNum; ++i) {
    if (pLeft->keyCols[i].type != TSDB_DATA_TYPE_TIMESTAMP ||
        pRight->keyCols[i].type != TSDB_DATA_TYPE_TIMESTAMP) {
      continue;
    }

    int8_t precision = TMAX(pLeft->keyCols[i].precision, pRight->keyCols[i].precision);
    pLeft->keyCols[i].precision = precision;
    pRight->keyCols[i].precision = precision;
  }
}

static void hJoinGetValColsNum(SNodeList* pList, int64_t blkId, int32_t* colNum) {
  *colNum = 0;
  
  SNode* pNode = NULL;
  FOREACH(pNode, pList) {
    STargetNode* pTarget = (STargetNode*)pNode;
    SColumnNode* pCol = (SColumnNode*)pTarget->pExpr;
    if (pCol->dataBlockId == blkId) {
      (*colNum)++;
    }
  }
}

static bool hJoinIsValColInKeyCols(int16_t slotId, int32_t keyNum, SHJoinColInfo* pKeys, int32_t* pKeyIdx) {
  for (int32_t i = 0; i < keyNum; ++i) {
    if (!pKeys[i].isExpr && !pKeys[i].timestampKey && pKeys[i].srcSlot == slotId) {
      *pKeyIdx = i;
      return true;
    }
  }

  *pKeyIdx = -1;
  return false;
}

static int32_t hJoinInitValColsInfo(SHJoinTableCtx* pTable, SNodeList* pList) {
  hJoinGetValColsNum(pList, pTable->blkId, &pTable->valNum);
  if (pTable->valNum == 0) {
    return TSDB_CODE_SUCCESS;
  }
  
  pTable->valCols = taosMemoryCalloc(pTable->valNum, sizeof(SHJoinColInfo));
  if (NULL == pTable->valCols) {
    return terrno;
  }

  int32_t i = 0;
  int32_t colNum = 0;
  SNode* pNode = NULL;
  FOREACH(pNode, pList) {
    STargetNode* pTarget = (STargetNode*)pNode;
    SColumnNode* pColNode = (SColumnNode*)pTarget->pExpr;
    if (pColNode->dataBlockId == pTable->blkId) {
      if (!hJoinIsValColInKeyCols(pColNode->slotId, pTable->keyNum, pTable->keyCols, &pTable->valCols[i].keyColIdx)) {
        pTable->valColExist = true;
        colNum++;
      } else {
        pTable->keyCols[pTable->valCols[i].keyColIdx].isProjected = true;
      }
      pTable->valCols[i].srcSlot = pColNode->slotId;
      pTable->valCols[i].dstSlot = pTarget->slotId;
      pTable->valCols[i].type = pColNode->node.resType.type;
      pTable->valCols[i].precision = pColNode->node.resType.precision;
      pTable->valCols[i].vardata = IS_VAR_DATA_TYPE(pColNode->node.resType.type);
      if (pTable->valCols[i].vardata && !IS_HASH_JOIN_KEY_COL(pTable->valCols[i].keyColIdx)) {
        if (NULL == pTable->valVarCols) {
          pTable->valVarCols = taosArrayInit(pTable->valNum, sizeof(int32_t));
          if (NULL == pTable->valVarCols) {
            return terrno;
          }
        }
        if (NULL == taosArrayPush(pTable->valVarCols, &i)) {
          return terrno;
        }
      }
      pTable->valCols[i].bytes = pColNode->node.resType.bytes;
      if (!IS_HASH_JOIN_KEY_COL(pTable->valCols[i].keyColIdx) && !pTable->valCols[i].vardata) {
        pTable->valBufSize += pColNode->node.resType.bytes;
      }
      i++;
    }
  }

  pTable->valBitMapSize = BitmapLen(colNum);
  pTable->valBufSize += pTable->valBitMapSize;

  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinInitPrimKeyInfo(SHJoinTableCtx* pTable, int32_t slotId) {
  pTable->primCol = taosMemoryMalloc(sizeof(SHJoinColMap));
  if (NULL == pTable->primCol) {
    return terrno;
  }

  pTable->primCol->srcSlot = slotId;

  return TSDB_CODE_SUCCESS;
}


static int32_t hJoinInitPrimExprCtx(SNode* pNode, SHJoinPrimExprCtx* pCtx, SHJoinTableCtx* pTable) {
  if (NULL == pNode) {
    pCtx->type = HJ_PRIM_NONE;
    pCtx->targetSlotId = pTable->primCol->srcSlot;
    return TSDB_CODE_SUCCESS;
  }
  
  if (QUERY_NODE_TARGET != nodeType(pNode)) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }  

  STargetNode* pTarget = (STargetNode*)pNode;
  if (QUERY_NODE_VALUE == nodeType(pTarget->pExpr)) {
    SValueNode* pValue = (SValueNode*)pTarget->pExpr;
    if (TSDB_DATA_TYPE_TIMESTAMP != pValue->node.resType.type) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    pCtx->type = HJ_PRIM_VALUE;
    pCtx->targetSlotId = pTarget->slotId;
    pCtx->constTs = pValue->datum.i;
    pCtx->precision = pValue->node.resType.precision;
    return TSDB_CODE_SUCCESS;
  }
  if (QUERY_NODE_FUNCTION != nodeType(pTarget->pExpr)) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  SFunctionNode* pFunc = (SFunctionNode*)pTarget->pExpr;
  if (FUNCTION_TYPE_TIMESTAMP_SCALE == pFunc->funcType) {
    if (2 != pFunc->pParameterList->length) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    SValueNode* pPrec = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 1);
    if (NULL == pPrec) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    pCtx->type = HJ_PRIM_TIMESTAMP_SCALE;
    pCtx->targetPrec = (uint8_t)pPrec->datum.i;
    pCtx->targetSlotId = pTarget->slotId;
    return TSDB_CODE_SUCCESS;
  }
  if (FUNCTION_TYPE_TIMETRUNCATE != pFunc->funcType) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  if (pFunc->pParameterList->length != 7) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  SValueNode* pUnit     = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 1);
  SValueNode* pCurrTz   = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 2);
  SValueNode* pTimeZone = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 4);
  if (NULL == pUnit || NULL == pTimeZone) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  pCtx->truncateUnit = pUnit->typeData;
  pCtx->type = HJ_PRIM_TIMETRUNCATE;
  pCtx->precision = pFunc->node.resType.precision;
  {
    SValueNode* pFdow = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 5);
    pCtx->fdow = pFdow ? (int8_t)(pFdow->typeData & 0x07) : 0;
  }
  HJ_ERR_RET(joinResolveTruncateTimezone(pCurrTz, pTimeZone, pCtx->truncateUnit,
                                         pCtx->precision, &pCtx->tz, &pCtx->timezoneUnit));

  pCtx->targetSlotId = pTarget->slotId;

  return TSDB_CODE_SUCCESS;
}


static int32_t hJoinInitTableInfo(SHJoinOperatorInfo* pJoin, SHashJoinPhysiNode* pJoinNode,
                                  SOperatorInfo** pDownstream, int32_t idx, SQueryStat* pStat,
                                  SExecTaskInfo* pTaskInfo) {
  SNodeList* pKeyList = NULL;
  SHJoinTableCtx* pTable = &pJoin->tbs[idx];
  pTable->downStream = pDownstream[idx];
  pTable->blkId = pDownstream[idx]->resultDataBlockId;
  pTable->taskInfo = pTaskInfo;
  pTable->multiGroupJoin = pJoin->multiGroupJoin;
  const SPhysiNode* pInputNode = (const SPhysiNode*)nodesListGetNode(pJoinNode->node.pChildren, idx);
  pTable->pInputDesc = pInputNode != NULL ? pInputNode->pOutputDataBlockDesc : NULL;
  pKeyList = idx == 0 ? pJoinNode->pOnLeft : pJoinNode->pOnRight;
  int32_t side = idx == 0 ? HASH_JOIN_TIME_RANGE_LEFT :
                            HASH_JOIN_TIME_RANGE_RIGHT;
  pTable->hasTimeRange = pJoin->matchRangeOnly ||
                         (pJoinNode->timeRangeTarget & side);

  HJ_ERR_RET(hJoinInitPrimKeyInfo(pTable, (0 == idx) ? pJoinNode->leftPrimSlotId : pJoinNode->rightPrimSlotId));
  
  SNodeList* pPeerKeyList = 0 == idx ? pJoinNode->pOnRight : pJoinNode->pOnLeft;
  int32_t code = hJoinInitKeyColsInfo(pTable, pKeyList, pPeerKeyList);
  if (code) {
    return code;
  }
  SNodeList* pExprTargets = NULL;
  SNode* pKey = NULL;
  FOREACH(pKey, pKeyList) {
    if (QUERY_NODE_TARGET == nodeType(pKey)) {
      code = nodesListMakeAppend(&pExprTargets, pKey);
      if (code) {
        nodesClearList(pExprTargets);
        return code;
      }
    }
  }
  SExprInfo* pExprInfo = NULL;
  int32_t numOfExprs = 0;
  code = createExprInfo(pExprTargets, NULL, &pExprInfo, &numOfExprs);
  nodesClearList(pExprTargets);
  if (code) return code;
  code = initExprSupp(&pTable->keyExprSupp, pExprInfo, numOfExprs, &pTaskInfo->storageAPI.functionStore);
  if (code) return code;
  code = hJoinInitValColsInfo(pTable, pJoinNode->pTargets);
  if (code) {
    return code;
  }
  TAOS_MEMCPY(&pTable->inputStat, pStat, sizeof(*pStat));

  return TSDB_CODE_SUCCESS;
}

static void hJoinSetBuildAndProbeTable(SHJoinOperatorInfo* pInfo, SHashJoinPhysiNode* pJoinNode) {
  int32_t buildIdx = 0;
  int32_t probeIdx = 1;

  pInfo->joinType = pJoinNode->joinType;
  pInfo->subType = pJoinNode->subType;
  
  switch (pInfo->joinType) {
    case JOIN_TYPE_INNER:
    case JOIN_TYPE_FULL:
      if (pInfo->tbs[0].inputStat.inputRowNum <= pInfo->tbs[1].inputStat.inputRowNum) {
        buildIdx = 0;
        probeIdx = 1;
      } else {
        buildIdx = 1;
        probeIdx = 0;
      }
      break;
    case JOIN_TYPE_LEFT:
      buildIdx = 1;
      probeIdx = 0;
      break;
    case JOIN_TYPE_RIGHT:
      buildIdx = 0;
      probeIdx = 1;
      break;
    default:
      break;
  } 
  
  pInfo->pBuild = &pInfo->tbs[buildIdx];
  pInfo->pProbe = &pInfo->tbs[probeIdx];
  
  pInfo->pBuild->downStreamIdx = buildIdx;
  pInfo->pProbe->downStreamIdx = probeIdx;

  if (0 == buildIdx) {
    pInfo->pBuild->primExpr = pJoinNode->leftPrimExpr;
    pInfo->pProbe->primExpr = pJoinNode->rightPrimExpr;
  } else {
    pInfo->pBuild->primExpr = pJoinNode->rightPrimExpr;
    pInfo->pProbe->primExpr = pJoinNode->leftPrimExpr;
  }
}

static int32_t hJoinBuildResColsMap(SHJoinOperatorInfo* pInfo, SHashJoinPhysiNode* pJoinNode) {
  pInfo->pResColNum = pJoinNode->pTargets->length;
  pInfo->pResColMap = taosMemoryCalloc(pJoinNode->pTargets->length, sizeof(int8_t));
  if (NULL == pInfo->pResColMap) {
    return terrno;
  }

  pInfo->resPrimSlotId = -1;
  
  SNode* pNode = NULL;
  int32_t i = 0;
  FOREACH(pNode, pJoinNode->pTargets) {
    STargetNode* pTarget = (STargetNode*)pNode;
    SColumnNode* pCol = (SColumnNode*)pTarget->pExpr;
    if (pCol->dataBlockId == pInfo->pBuild->blkId) {
      pInfo->pResColMap[i] = 1;
    }

    if (pInfo->resPrimSlotId < 0 && pCol->node.resType.type == TSDB_DATA_TYPE_TIMESTAMP &&
        ((pCol->dataBlockId == pInfo->tbs[0].blkId && pCol->slotId == pInfo->tbs[0].primCol->srcSlot) ||
         (pCol->dataBlockId == pInfo->tbs[1].blkId && pCol->slotId == pInfo->tbs[1].primCol->srcSlot))) {
      pInfo->resPrimSlotId = pTarget->slotId;
    }
    
    i++;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinUpdateResTsWindow(SHJoinOperatorInfo* pJoin, SSDataBlock* pRes) {
  if (pRes == NULL || pRes->info.rows <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  pRes->info.dataLoad = 1;
  if (pJoin->resPrimSlotId < 0) {
    return TSDB_CODE_SUCCESS;
  }

  SColumnInfoData* pCol = taosArrayGet(pRes->pDataBlock, pJoin->resPrimSlotId);
  if (pCol == NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  if (pCol->info.type != TSDB_DATA_TYPE_TIMESTAMP || pCol->pData == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  TSKEY skey = INT64_MAX;
  TSKEY ekey = INT64_MIN;
  bool  found = false;
  for (int32_t i = 0; i < pRes->info.rows; ++i) {
    if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
      continue;
    }

    TSKEY ts = *(TSKEY*)colDataGetData(pCol, i);
    skey = TMIN(skey, ts);
    ekey = TMAX(ekey, ts);
    found = true;
  }

  if (found) {
    pRes->info.window.skey = skey;
    pRes->info.window.ekey = ekey;
  }

  return TSDB_CODE_SUCCESS;
}

static void hJoinUpdateHashMemPeak(SHJoinOperatorInfo* pJoin);

static FORCE_INLINE void* hJoinArrayPush(SArray* pArray, const void* pData) {
#if defined(BUILD_TEST)
  if (hJoinTestTakeFailure(&gHJoinTestFailureHooks.failPagePushOnce)) {
    return NULL;
  }
#endif
  return taosArrayPush(pArray, pData);
}

static FORCE_INLINE int32_t hJoinAddPageToBufs(SHJoinOperatorInfo* pJoin) {
  SArray*      pRowBufs = pJoin->pRowBufs;
  if (taosArrayGetSize(pRowBufs) >= HJOIN_INVALID_PAGE_ID) {
    qError("hash join row page limit reached: %u",
           (unsigned)HJOIN_INVALID_PAGE_ID);
    return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
  }

  SBufPageInfo page;
  page.pageSize = HASH_JOIN_DEFAULT_PAGE_SIZE;
  page.offset = 0;
  page.data = taosMemoryMalloc(page.pageSize);
  if (NULL == page.data) {
    return terrno;
  }

  if (NULL == hJoinArrayPush(pRowBufs, &page)) {
    int32_t code = terrno;
    taosMemoryFree(page.data);
    return code;
  }
  hJoinUpdateHashMemPeak(pJoin);
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinInitBufPages(SHJoinOperatorInfo* pInfo) {
  pInfo->pRowBufs = taosArrayInit(32, sizeof(SBufPageInfo));
  if (NULL == pInfo->pRowBufs) {
    return terrno;
  }

  if (pInfo->countRowOnly) {
    // Pure count mode stores only per-key row counts; no build row data is copied, so no row
    // page is needed.
    return TSDB_CODE_SUCCESS;
  }
  return hJoinAddPageToBufs(pInfo);
}

static void hJoinFreeKeyColConversions(SHJoinTableCtx* pTable) {
  if (NULL == pTable->keyCols) {
    return;
  }
  for (int32_t i = 0; i < pTable->keyNum; ++i) {
    sclFreeParam(&pTable->keyCols[i].converted);
  }
}

static void hJoinFreeTableInfo(SHJoinTableCtx* pTable) {
  if (pTable->primCtx.tz != NULL) {
    tzfree(pTable->primCtx.tz);
    pTable->primCtx.tz = NULL;
  }
  hJoinFreeKeyColConversions(pTable);
  taosMemoryFreeClear(pTable->keyCols);
  taosMemoryFreeClear(pTable->keyBuf);
  taosMemoryFreeClear(pTable->valCols);
  taosArrayDestroy(pTable->valVarCols);
  taosMemoryFree(pTable->primCol);
  cleanupExprSuppWithoutFilter(&pTable->keyExprSupp);
}

static void hJoinFreeBufPage(void* param) {
  SBufPageInfo* pInfo = (SBufPageInfo*)param;
  taosMemoryFree(pInfo->data);
}

static void hJoinDestroyKeyHash(SHJoinOperatorInfo* pJoin) {
  SSHashObj** ppHash = &pJoin->pKeyHash;
  if (NULL == ppHash || NULL == (*ppHash)) {
    return;
  }

  if (!pJoin->countRowOnly) {
    // count-only groups carry no payload: bitmap, key offsets and the row list are never set.
    void*   pIte = NULL;
    int32_t iter = 0;
    while ((pIte = tSimpleHashIterate(*ppHash, pIte, &iter)) != NULL) {
      SGroupData* pGroup = pIte;
      taosMemoryFreeClear(pGroup->bitmap);
      taosMemoryFreeClear(pGroup->keyOffsets);
      SBufRowInfo* pRow = pGroup->rows;
      SBufRowInfo* pNext = NULL;
      while (pRow) {
        pNext = pRow->next;
        taosMemoryFree(pRow);
        pRow = pNext;
      }
    }
  }

  tSimpleHashCleanup(*ppHash);
  *ppHash = NULL;
}

static void hJoinFreeUnmatchedBuildRows(SHJoinOperatorInfo* pJoin) {
  SBufRowInfo* pRow = pJoin->ctx.pBuildNullRows;
  while (pRow != NULL) {
    SBufRowInfo* pNext = pRow->next;
    taosMemoryFree(pRow);
    pRow = pNext;
  }

  pJoin->ctx.pBuildNullRows = NULL;
  tSimpleHashCleanup(pJoin->pUnmatchedVarKeys);
  pJoin->pUnmatchedVarKeys = NULL;
}

static int32_t hJoinEnsureLineageArray(SArray** ppLineage) {
  if (*ppLineage == NULL) {
    *ppLineage = taosArrayInit(4, sizeof(int64_t));
    if (*ppLineage == NULL) {
      return terrno;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static void hJoinDecodeLineageSegment(const int64_t* pValue, int32_t* pWinOutIdx, int32_t* pRowStartIdx) {
  const int32_t* pPair = (const int32_t*)pValue;
  *pWinOutIdx = pPair[0];
  *pRowStartIdx = pPair[1];
}

static int32_t hJoinAppendLineageSegment(SArray* pLineage, int32_t winOutIdx, int32_t rowStartIdx) {
  int32_t size = taosArrayGetSize(pLineage);
  if (size > 0) {
    int64_t* pLast = taosArrayGet(pLineage, size - 1);
    if (pLast == NULL) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    int32_t lastWinOutIdx = 0;
    int32_t lastRowStartIdx = 0;
    hJoinDecodeLineageSegment(pLast, &lastWinOutIdx, &lastRowStartIdx);
    if (lastWinOutIdx == winOutIdx) {
      return TSDB_CODE_SUCCESS;
    }
    if (rowStartIdx <= lastRowStartIdx) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
  }

  int64_t  value = 0;
  int32_t* pPair = (int32_t*)&value;
  pPair[0] = winOutIdx;
  pPair[1] = rowStartIdx;
  return taosArrayPush(pLineage, &value) == NULL ? terrno : TSDB_CODE_SUCCESS;
}

static int32_t hJoinValidateLineage(const SArray* pLineage, int32_t rows) {
  if (rows < 0 || (rows == 0 && pLineage != NULL && taosArrayGetSize(pLineage) != 0) ||
      (rows > 0 && (pLineage == NULL || taosArrayGetSize(pLineage) == 0))) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (rows == 0) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t previousStart = -1;
  int32_t size = taosArrayGetSize(pLineage);
  for (int32_t i = 0; i < size; ++i) {
    int64_t* pValue = taosArrayGet(pLineage, i);
    if (pValue == NULL) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    int32_t winOutIdx = 0;
    int32_t rowStartIdx = 0;
    hJoinDecodeLineageSegment(pValue, &winOutIdx, &rowStartIdx);
    if ((i == 0 && rowStartIdx != 0) || rowStartIdx <= previousStart || rowStartIdx >= rows) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    previousStart = rowStartIdx;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinSnapshotProbeLineage(SHJoinOperatorInfo* pJoin, const SArray* pChildLineage, int32_t rows) {
  HJ_ERR_RET(hJoinValidateLineage(pChildLineage, rows));
  HJ_ERR_RET(hJoinEnsureLineageArray(&pJoin->pProbeWinIdx));
  taosArrayClear(pJoin->pProbeWinIdx);
  int32_t size = taosArrayGetSize(pChildLineage);
  if (size > 0 && taosArrayAddBatch(pJoin->pProbeWinIdx, TARRAY_DATA(pChildLineage), size) == NULL) {
    taosArrayClear(pJoin->pProbeWinIdx);
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinGetProbeWinOutIdx(const SHJoinOperatorInfo* pJoin, int32_t probeRow, int32_t* pWinOutIdx) {
  if (pJoin->pProbeWinIdx == NULL || pJoin->ctx.pProbeData == NULL || probeRow < 0 ||
      probeRow >= pJoin->ctx.pProbeData->info.rows) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  int32_t segmentCount = taosArrayGetSize(pJoin->pProbeWinIdx);
  for (int32_t i = segmentCount - 1; i >= 0; --i) {
    int64_t* pValue = taosArrayGet(pJoin->pProbeWinIdx, i);
    int32_t  winOutIdx = 0;
    int32_t  rowStartIdx = 0;
    hJoinDecodeLineageSegment(pValue, &winOutIdx, &rowStartIdx);
    if (rowStartIdx <= probeRow) {
      *pWinOutIdx = winOutIdx;
      return TSDB_CODE_SUCCESS;
    }
  }
  return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
}

static FORCE_INLINE int32_t hJoinRetrieveColDataFromRowBufs(SArray* pRowBufs, SBufRowInfo* pRow, char** ppData) {
  *ppData = NULL;
  
  if (HJOIN_INVALID_PAGE_ID == pRow->pageId) {
    return TSDB_CODE_SUCCESS;
  }
  SBufPageInfo *pPage = taosArrayGet(pRowBufs, pRow->pageId);
  if (NULL == pPage) {
    qError("fail to get %d page, total:%d", pRow->pageId, (int32_t)taosArrayGetSize(pRowBufs));
    QRY_ERR_RET(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
  }
  
  *ppData = pPage->data + pRow->offset;

  return TSDB_CODE_SUCCESS;
}

static FORCE_INLINE int32_t hJoinRetrieveKeyDataFromRowBufs(SArray* pRowBufs, SBufRowInfo* pRow, char** ppData) {
  *ppData = NULL;

  if (HJOIN_INVALID_PAGE_ID == pRow->keyPageId) {
    return TSDB_CODE_SUCCESS;
  }
  SBufPageInfo* pPage = taosArrayGet(pRowBufs, pRow->keyPageId);
  if (NULL == pPage) {
    qError("fail to get %d page, total:%d", pRow->keyPageId, (int32_t)taosArrayGetSize(pRowBufs));
    QRY_ERR_RET(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
  }

  *ppData = pPage->data + pRow->keyOffset;

  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinCopyTimestampCell(SColumnInfoData* pDst, uint32_t rowIdx, const char* pData,
                                      int8_t srcPrecision, bool isNull) {
  if (NULL == pDst) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (isNull || NULL == pData) {
    return colDataSetVal(pDst, rowIdx, NULL, true);
  }

  if (TSDB_DATA_TYPE_TIMESTAMP == pDst->info.type && srcPrecision != pDst->info.precision) {
    int64_t ts = 0;
    TAOS_MEMCPY(&ts, pData, sizeof(ts));
    HJ_ERR_RET(convertTimePrecisionChecked(ts, srcPrecision, pDst->info.precision, &ts));
    return colDataSetVal(pDst, rowIdx, (const char*)&ts, false);
  }

  return colDataSetVal(pDst, rowIdx, pData, false);
}

static int32_t hJoinCopyProbeRows(SColumnInfoData* pDst, int32_t dstIdx,
                                 const SColumnInfoData* pSrc, int32_t srcIdx,
                                 int32_t rows, bool allowShared) {
  if (NULL == pDst || NULL == pSrc) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (pDst->info.type != TSDB_DATA_TYPE_TIMESTAMP ||
      pSrc->info.type != TSDB_DATA_TYPE_TIMESTAMP ||
      pDst->info.precision == pSrc->info.precision) {
    return colDataAssignNRowsExt(pDst, dstIdx, pSrc, srcIdx, rows, allowShared);
  }

  for (int32_t i = 0; i < rows; ++i) {
    int32_t code = hJoinCopyTimestampCell(pDst, dstIdx + i, colDataGetData(pSrc, srcIdx + i),
                                          pSrc->info.precision, colDataIsNull_s(pSrc, srcIdx + i));
    if (code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

// Variable data can start at any byte offset in the input or the row page.
static FORCE_INLINE int32_t hJoinVarDataSize(const char* pData) {
  VarDataLenT len = 0;
  TAOS_MEMCPY(&len, pData, sizeof(len));
  return VARSTR_HEADER_SIZE + len;
}

static void hJoinSetStoredKeyOffsets(SHJoinTableCtx* pBuild,
                                     const char* pKeyData) {
  // Probe keys use a separate table context. Reuse the build key offsets here.
  int32_t offset = BitmapLen(pBuild->keyNum);
  for (int32_t i = 0; i < pBuild->keyNum; ++i) {
    SHJoinColInfo* pKey = &pBuild->keyCols[i];
    if (!pKey->isProjected) {
      continue;
    }
    if (BMIsNull(pKeyData, i)) {
      pKey->bufOffset = -1;
      continue;
    }
    pKey->bufOffset = offset;
    offset += pKey->vardata ? sizeof(const char*) : pKey->bytes;
  }
}

static int32_t hJoinCopyResRowsToBlock(SHJoinOperatorInfo* pJoin, int32_t rowNum, SBufRowInfo* pStart, SSDataBlock* pRes) {
  if (pJoin->countRowOnly) {
    pRes->info.rows += rowNum;
    return TSDB_CODE_SUCCESS;
  }

  SHJoinTableCtx* pBuild = pJoin->pBuild;
  SHJoinTableCtx* pProbe = pJoin->pProbe;
  int32_t buildIdx = 0, buildValIdx = 0;
  int32_t probeIdx = 0;
  SBufRowInfo* pRow = pStart;
  int32_t code = 0;
  char* pData = NULL;

  for (int32_t r = 0; r < rowNum; ++r) {
    HJ_ERR_RET(hJoinRetrieveColDataFromRowBufs(pJoin->pRowBufs, pRow, &pData));
    
    char* pValData = pData + pBuild->valBitMapSize;
    char* pKeyData = pProbe->keyData;
    buildIdx = buildValIdx = probeIdx = 0;
    for (int32_t i = 0; i < pJoin->pResColNum; ++i) {
      if (pJoin->pResColMap[i]) {
        SColumnInfoData* pDst = taosArrayGet(pRes->pDataBlock, pBuild->valCols[buildIdx].dstSlot);
        if (IS_HASH_JOIN_KEY_COL(pBuild->valCols[buildIdx].keyColIdx)) {
          SHJoinColInfo* pKeyCol = &pProbe->keyCols[pBuild->valCols[buildIdx].keyColIdx];
          code = hJoinCopyTimestampCell(pDst, pRes->info.rows + r, pKeyData + pKeyCol->bufOffset,
                                        pKeyCol->precision, false);
          if (code) {
            return code;
          }
        } else {
          if (BMIsNull(pData, buildValIdx)) {
            code = colDataSetVal(pDst, pRes->info.rows + r, NULL, true);
            if (code) {
              return code;
            }
          } else {
            code = hJoinCopyTimestampCell(pDst, pRes->info.rows + r, pValData,
                                          pBuild->valCols[buildIdx].precision, false);
            if (code) {
              return code;
            }
            pValData += pBuild->valCols[buildIdx].vardata ? varDataTLen(pValData) : pBuild->valCols[buildIdx].bytes;
          }
          buildValIdx++;
        }
        buildIdx++;
      } else if (0 == r) {
        SColumnInfoData* pSrc = taosArrayGet(pJoin->ctx.pProbeData->pDataBlock, pProbe->valCols[probeIdx].srcSlot);
        SColumnInfoData* pDst = taosArrayGet(pRes->pDataBlock, pProbe->valCols[probeIdx].dstSlot);

        if (colDataIsNull_s(pSrc, pJoin->ctx.probeStartIdx)) {
          code = colDataCopyNItems(pDst, pRes->info.rows, NULL, rowNum, true);
        } else if (TSDB_DATA_TYPE_TIMESTAMP == pSrc->info.type && TSDB_DATA_TYPE_TIMESTAMP == pDst->info.type &&
                   pSrc->info.precision != pDst->info.precision) {
          for (int32_t j = 0; j < rowNum; ++j) {
            code = hJoinCopyTimestampCell(pDst, pRes->info.rows + j,
                                          colDataGetData(pSrc, pJoin->ctx.probeStartIdx),
                                          pSrc->info.precision, false);
            if (code) {
              return code;
            }
          }
        } else if (IS_VAR_DATA_TYPE(pDst->info.type) && rowNum > 1) {
          const char* pSrcData = colDataGetData(pSrc, pJoin->ctx.probeStartIdx);
          for (int32_t j = 0; j < rowNum; ++j) {
            code = colDataSetVal(pDst, pRes->info.rows + j, pSrcData, false);
            if (code) {
              return code;
            }
          }
        } else {
          code = colDataCopyNItems(pDst, pRes->info.rows, colDataGetData(pSrc, pJoin->ctx.probeStartIdx), rowNum, false);
        }
        if (code) {
          return code;
        }
        probeIdx++;
      }
    }
    pRow = pRow->next;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t hJoinCopyNMatchRowsToBlock(SHJoinOperatorInfo* pJoin, SSDataBlock* pRes, int32_t startIdx, int32_t rows) {
  SHJoinTableCtx* pBuild = pJoin->pBuild;
  SHJoinTableCtx* pProbe = pJoin->pProbe;
  int32_t buildIdx = 0;
  int32_t probeIdx = 0;
  int32_t code = 0;

  if (pJoin->ctx.limit != INT64_MAX && pJoin->pFinFilter == NULL) {
    rows = TMIN(rows, pJoin->ctx.limit - pJoin->execInfo.resRows);
  }
  if (rows <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  if (startIdx < 0 || startIdx > pJoin->ctx.pProbeData->info.rows - rows ||
      pRes->info.rows > (int64_t)pRes->info.capacity - rows) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (pJoin->countRowOnly) {
    // The rows are only counted; the probe/build column copies are not needed.
    pRes->info.rows += rows;
    pJoin->execInfo.resRows += rows;
    return TSDB_CODE_SUCCESS;
  }
  // Only a complete output batch can retain a broadcast across emitters.
  bool allowShared = pRes->info.rows == 0 && pJoin->pFinFilter == NULL &&
                     hJoinBlkReachThreshold(pJoin, rows);

  for (int32_t i = 0; i < pJoin->pResColNum; ++i) {
    if (pJoin->pResColMap[i]) {
      SColumnInfoData* pDst = taosArrayGet(pRes->pDataBlock, pBuild->valCols[buildIdx].dstSlot);
      colDataSetNItemsNull(pDst, pRes->info.rows, rows);

      buildIdx++;
    } else {
      SColumnInfoData* pSrc = taosArrayGet(pJoin->ctx.pProbeData->pDataBlock, pProbe->valCols[probeIdx].srcSlot);
      SColumnInfoData* pDst = taosArrayGet(pRes->pDataBlock, pProbe->valCols[probeIdx].dstSlot);

      code = hJoinCopyProbeRows(pDst, pRes->info.rows, pSrc, startIdx, rows,
                                allowShared);
      QRY_ERR_RET(code);

      probeIdx++;
    }
  }

  pRes->info.rows += rows;
  pJoin->execInfo.resRows += rows;

  return TSDB_CODE_SUCCESS;
}

static void hJoinBuildKeyOffsets(const SHJoinTableCtx* pBuild, const char* pKeyData, int32_t* pKeyOffsets) {
  int32_t offset = 0;
  for (int32_t i = 0; i < pBuild->keyNum; ++i) {
    pKeyOffsets[i] = offset;
    if (pBuild->keyCols[i].vardata) {
      offset += varDataTLen(pKeyData + offset);
    } else {
      offset += pBuild->keyCols[i].timestampKey ? sizeof(STimestampKey) : pBuild->keyCols[i].bytes;
    }
  }
}

static int32_t hJoinEnsureGroupKeyOffsets(const SHJoinTableCtx* pBuild, SGroupData* pGroup, const char* pKeyData) {
  if (NULL == pBuild || NULL == pGroup || NULL == pKeyData || pBuild->keyNum <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (pGroup->keyOffsets != NULL && pGroup->keyOffsetNum == pBuild->keyNum) {
    return TSDB_CODE_SUCCESS;
  }

  taosMemoryFreeClear(pGroup->keyOffsets);
  pGroup->keyOffsets = taosMemoryCalloc(pBuild->keyNum, sizeof(int32_t));
  if (NULL == pGroup->keyOffsets) {
    return terrno;
  }

  hJoinBuildKeyOffsets(pBuild, pKeyData, pGroup->keyOffsets);
  pGroup->keyOffsetNum = pBuild->keyNum;
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinCopyBuildNMatchRowsToBlock(SHJoinOperatorInfo* pJoin, SSDataBlock* pRes, SBufRowInfo** pRows,
                                               int32_t rowNum, const char* pKeyData, const int32_t* pKeyOffsets) {
  SHJoinTableCtx* pBuild = pJoin->pBuild;
  SHJoinTableCtx* pProbe = pJoin->pProbe;
  int32_t buildIdx = 0;
  int32_t probeIdx = 0;
  int32_t startRow = pRes->info.rows;

  if (pJoin->ctx.limit != INT64_MAX && pJoin->pFinFilter == NULL) {
    rowNum = TMIN(rowNum, pJoin->ctx.limit - pJoin->execInfo.resRows);
  }
  if (rowNum <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < pJoin->pResColNum; ++i) {
    if (pJoin->pResColMap[i]) {
      SColumnInfoData* pDst = taosArrayGet(pRes->pDataBlock, pBuild->valCols[buildIdx].dstSlot);
      if (IS_HASH_JOIN_KEY_COL(pBuild->valCols[buildIdx].keyColIdx)) {
        int32_t keyColIdx = pBuild->valCols[buildIdx].keyColIdx;
        if (pKeyData != NULL && pKeyOffsets != NULL) {
          if (TSDB_DATA_TYPE_TIMESTAMP == pDst->info.type &&
              pBuild->keyCols[keyColIdx].precision != pDst->info.precision) {
            for (int32_t r = 0; r < rowNum; ++r) {
              HJ_ERR_RET(hJoinCopyTimestampCell(pDst, startRow + r, pKeyData + pKeyOffsets[keyColIdx],
                                               pBuild->keyCols[keyColIdx].precision, false));
            }
          } else {
            HJ_ERR_RET(colDataCopyNItems(pDst, startRow, pKeyData + pKeyOffsets[keyColIdx], rowNum, false));
          }
        } else {
          colDataSetNItemsNull(pDst, startRow, rowNum);
        }
      }
      buildIdx++;
    } else {
      SColumnInfoData* pDst = taosArrayGet(pRes->pDataBlock, pProbe->valCols[probeIdx].dstSlot);
      colDataSetNItemsNull(pDst, startRow, rowNum);
      probeIdx++;
    }
  }

  for (int32_t r = 0; r < rowNum; ++r) {
    char* pData = NULL;
    HJ_ERR_RET(hJoinRetrieveColDataFromRowBufs(pJoin->pRowBufs, pRows[r], &pData));
    char* pValData = pData ? (pData + pBuild->valBitMapSize) : NULL;
    char* pStoredKeyData = NULL;
    if (pKeyData == NULL) {
      HJ_ERR_RET(hJoinRetrieveKeyDataFromRowBufs(pJoin->pRowBufs, pRows[r], &pStoredKeyData));
      if (pStoredKeyData != NULL) {
        hJoinSetStoredKeyOffsets(pBuild, pStoredKeyData);
      }
    }

    int32_t buildValIdx = 0;
    buildIdx = 0;
    for (int32_t i = 0; i < pJoin->pResColNum; ++i) {
      if (!pJoin->pResColMap[i]) {
        continue;
      }

      SColumnInfoData* pDst = taosArrayGet(pRes->pDataBlock, pBuild->valCols[buildIdx].dstSlot);
      if (IS_HASH_JOIN_KEY_COL(pBuild->valCols[buildIdx].keyColIdx)) {
        if (pKeyData == NULL && pStoredKeyData != NULL) {
          const SHJoinColInfo* pKey =
              &pBuild->keyCols[pBuild->valCols[buildIdx].keyColIdx];
          if (pKey->bufOffset < 0) {
            HJ_ERR_RET(colDataSetVal(pDst, startRow + r, NULL, true));
          } else {
            const char* pKeyValue = pStoredKeyData + pKey->bufOffset;
            if (pKey->vardata) {
              const char* pShared = NULL;
              TAOS_MEMCPY(&pShared, pKeyValue, sizeof(pShared));
              pKeyValue = pShared;
            }
            HJ_ERR_RET(hJoinCopyTimestampCell(pDst, startRow + r, pKeyValue,
                                              pKey->precision, false));
          }
        }
      } else {
        if (pData == NULL || BMIsNull(pData, buildValIdx)) {
          HJ_ERR_RET(colDataSetVal(pDst, startRow + r, NULL, true));
        } else {
          HJ_ERR_RET(colDataSetVal(pDst, startRow + r, pValData, false));
          const SHJoinColInfo* pVal = &pBuild->valCols[buildIdx];
          pValData += pVal->vardata ? hJoinVarDataSize(pValData) : pVal->bytes;
        }
        buildValIdx++;
      }
      buildIdx++;
    }
  }

  pRes->info.rows += rowNum;
  pJoin->execInfo.resRows += rowNum;
  return TSDB_CODE_SUCCESS;
}

static bool hJoinIsBuildRowMatched(const SGroupData* pGroup, const SBufRowInfo* pRow) {
  if (pGroup->rowsMatchNum >= pGroup->rowsNum) {
    return true;
  }

  if (pGroup->bitmap == NULL || pRow->grpRowIdx >= pGroup->rowsNum) {
    return false;
  }

  return BMIsNull(pGroup->bitmap, pRow->grpRowIdx);
}

int32_t hJoinEmitBuildNMatchRows(SHJoinOperatorInfo* pJoin) {
  if (JOIN_TYPE_FULL != pJoin->joinType || pJoin->ctx.buildNMatchDone) {
    pJoin->ctx.buildNMatchDone = true;
    pJoin->ctx.rowRemains = false;
    return TSDB_CODE_SUCCESS;
  }

  SHJoinCtx* pCtx = &pJoin->ctx;
  if (pJoin->countRowOnly) {
    // Add every build row that no probe row matched: per-group matched flags plus the
    // null-key/out-of-range rows kept on the unmatched list.
    SGroupData* pGrp = NULL;
    int32_t     iter = 0;
    while ((pGrp = tSimpleHashIterate(pJoin->pKeyHash, pGrp, &iter)) != NULL) {
      if (pGrp->rowsMatchNum < pGrp->rowsNum) {
        pJoin->countRows += (int64_t)(pGrp->rowsNum - pGrp->rowsMatchNum);
      }
    }
    pJoin->countRows += pJoin->buildNullRowCount;
    for (SBufRowInfo* pRow = pCtx->pBuildNullRows; pRow != NULL; pRow = pRow->next) {
      ++pJoin->countRows;
    }
    pCtx->buildNMatchDone = true;
    pCtx->rowRemains = false;
    return TSDB_CODE_SUCCESS;
  }
  SSDataBlock* pRes = pJoin->finBlk;

  while (pCtx->pBuildNullRows != NULL && !hJoinBlkReachThreshold(pJoin, pRes->info.rows) &&
         pRes->info.rows < pRes->info.capacity) {
    SBufRowInfo* rows[HJOIN_NMATCH_BATCH_SIZE];
    int32_t rowNum = 0;
    while (pCtx->pBuildNullRows != NULL && rowNum < HJOIN_NMATCH_BATCH_SIZE &&
           !hJoinBlkReachThreshold(pJoin, pRes->info.rows + rowNum) &&
           pRes->info.rows + rowNum < pRes->info.capacity) {
      rows[rowNum++] = pCtx->pBuildNullRows;
      pCtx->pBuildNullRows = pCtx->pBuildNullRows->next;
    }
    int32_t code = hJoinCopyBuildNMatchRowsToBlock(pJoin, pRes, rows, rowNum, NULL, NULL);
    for (int32_t i = 0; i < rowNum; ++i) {
      taosMemoryFree(rows[i]);
    }
    HJ_ERR_RET(code);
  }

  if (pCtx->pBuildNullRows != NULL) {
    pCtx->rowRemains = true;
    return TSDB_CODE_SUCCESS;
  }

  if (!pCtx->buildNMatchInited) {
    pCtx->pBuildNMatchGrp = NULL;
    pCtx->pBuildNMatchRow = NULL;
    pCtx->buildNMatchIter = 0;
    pCtx->buildNMatchInited = true;
  }

  while (!hJoinBlkReachThreshold(pJoin, pRes->info.rows) && pRes->info.rows < pRes->info.capacity) {
    if (pCtx->pBuildNMatchGrp == NULL) {
      pCtx->pBuildNMatchGrp = tSimpleHashIterate(pJoin->pKeyHash, pCtx->pBuildNMatchGrp, &pCtx->buildNMatchIter);
      if (pCtx->pBuildNMatchGrp == NULL) {
        pCtx->buildNMatchDone = true;
        pCtx->rowRemains = false;
        return TSDB_CODE_SUCCESS;
      }
      pCtx->pBuildNMatchRow = ((SGroupData*)pCtx->pBuildNMatchGrp)->rows;
    }

    SGroupData* pGroup = (SGroupData*)pCtx->pBuildNMatchGrp;
    if (pGroup->rowsMatchNum >= pGroup->rowsNum) {
      pCtx->pBuildNMatchRow = NULL;
      pCtx->pBuildNMatchGrp = tSimpleHashIterate(pJoin->pKeyHash, pCtx->pBuildNMatchGrp, &pCtx->buildNMatchIter);
      if (pCtx->pBuildNMatchGrp == NULL) {
        pCtx->buildNMatchDone = true;
        pCtx->rowRemains = false;
        return TSDB_CODE_SUCCESS;
      }
      pCtx->pBuildNMatchRow = ((SGroupData*)pCtx->pBuildNMatchGrp)->rows;
      continue;
    }

    size_t keyLen = 0;
    const char* pKeyData = tSimpleHashGetKey(pGroup, &keyLen);
    (void)keyLen;
    HJ_ERR_RET(hJoinEnsureGroupKeyOffsets(pJoin->pBuild, pGroup, pKeyData));

    while (pCtx->pBuildNMatchRow != NULL && !hJoinBlkReachThreshold(pJoin, pRes->info.rows) &&
           pRes->info.rows < pRes->info.capacity) {
      SBufRowInfo* rows[HJOIN_NMATCH_BATCH_SIZE];
      int32_t rowNum = 0;
      while (pCtx->pBuildNMatchRow != NULL && rowNum < HJOIN_NMATCH_BATCH_SIZE &&
             !hJoinBlkReachThreshold(pJoin, pRes->info.rows + rowNum) &&
             pRes->info.rows + rowNum < pRes->info.capacity) {
        SBufRowInfo* pRow = pCtx->pBuildNMatchRow;
        pCtx->pBuildNMatchRow = pRow->next;
        if (hJoinIsBuildRowMatched(pGroup, pRow)) {
          // The group owns this node until hJoinDestroyKeyHash frees the list.
          continue;
        }
        rows[rowNum++] = pRow;
      }

      if (rowNum == 0) {
        continue;
      }
      HJ_ERR_RET(hJoinCopyBuildNMatchRowsToBlock(pJoin, pRes, rows, rowNum, pKeyData, pGroup->keyOffsets));
    }

    if (pCtx->pBuildNMatchRow == NULL) {
      pCtx->pBuildNMatchGrp = tSimpleHashIterate(pJoin->pKeyHash, pCtx->pBuildNMatchGrp, &pCtx->buildNMatchIter);
      if (pCtx->pBuildNMatchGrp != NULL) {
        pCtx->pBuildNMatchRow = ((SGroupData*)pCtx->pBuildNMatchGrp)->rows;
      }
    }
  }

  pCtx->rowRemains = !pCtx->buildNMatchDone;
  return TSDB_CODE_SUCCESS;
}



int32_t hJoinAppendResRowsToBlock(struct SOperatorInfo* pOperator, SSDataBlock* pRes, int32_t maxRows,
                                  SBufRowInfo** ppStart, bool* allFetched) {
  SHJoinOperatorInfo* pJoin = pOperator->info;
  SHJoinCtx* pCtx = &pJoin->ctx;
  SBufRowInfo* pStart = pCtx->pBuildRow;
  int32_t rowNum = 0;
  int32_t resNum = pRes->info.rows;
  int32_t rowsLeft = pRes->info.capacity - pRes->info.rows;
  int32_t rowsLimit = TMIN(rowsLeft, maxRows);
  bool countResultRows = (pRes == pJoin->finBlk);
  if (countResultRows && pJoin->ctx.limit != INT64_MAX && pJoin->pFinFilter == NULL) {
    rowsLimit = TMIN(rowsLimit, pJoin->ctx.limit - pJoin->execInfo.resRows);
  }

  while (pCtx->pBuildRow && rowNum < rowsLimit) {
    rowNum++;
    resNum++;
    pCtx->pBuildRow = pCtx->pBuildRow->next;
  }

  if (rowNum > 0 && pJoin->pProbeWinIdx != NULL) {
    int32_t winOutIdx = 0;
    HJ_ERR_RET(hJoinGetProbeWinOutIdx(pJoin, pCtx->probeStartIdx, &winOutIdx));
    HJ_ERR_RET(hJoinEnsureLineageArray(&pJoin->pOutputWinIdx));
    HJ_ERR_RET(hJoinAppendLineageSegment(pJoin->pOutputWinIdx, winOutIdx, pRes->info.rows));
  }

  if (countResultRows) {
    pJoin->execInfo.resRows += rowNum;
  }

  HJ_ERR_RET(hJoinCopyResRowsToBlock(pJoin, rowNum, pStart, pRes));

  pRes->info.rows = resNum;
  if (ppStart != NULL) {
    *ppStart = pStart;
  }
  *allFetched = pCtx->pBuildRow ? false : true;

  return TSDB_CODE_SUCCESS;
}

int32_t hJoinAppendResToBlock(struct SOperatorInfo* pOperator, SSDataBlock* pRes, bool* allFetched) {
  int32_t code = hJoinAppendResRowsToBlock(pOperator, pRes, pRes->info.capacity - pRes->info.rows, NULL, allFetched);
  if (code) {
    return code;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinCopyTimestampKeysToBuf(SHJoinTableCtx* pTable, int32_t rowIdx, size_t* pBufLen,
                                          bool* pNullKey) {
  size_t length = pTable->multiGroupJoin ? sizeof(pTable->baseGId) : 0;
  for (int32_t index = 0; index < pTable->keyNum; ++index) {
    SHJoinColInfo* pKey = &pTable->keyCols[index];
    if (colDataIsNull_s(pKey->colData, rowIdx)) {
      *pNullKey = true;
      return TSDB_CODE_SUCCESS;
    }
    length += pKey->vardata ? varDataTLen(pKey->data + pKey->offset[rowIdx])
                            : (pKey->timestampKey ? sizeof(STimestampKey) : pKey->bytes);
  }
  if (length > pTable->keyBufCap) {
    char* buffer = taosMemoryRealloc(pTable->keyBuf, length);
    if (NULL == buffer) return terrno;
    pTable->keyBuf = buffer;
    pTable->keyBufCap = length;
  }
  size_t offset = 0;
  if (pTable->multiGroupJoin) {
    TAOS_MEMCPY(pTable->keyBuf, &pTable->baseGId, sizeof(pTable->baseGId));
    offset = sizeof(pTable->baseGId);
  }
  for (int32_t index = 0; index < pTable->keyNum; ++index) {
    SHJoinColInfo* pKey = &pTable->keyCols[index];
    const char* data = pKey->vardata ? pKey->data + pKey->offset[rowIdx] : pKey->data + pKey->bytes * rowIdx;
    pKey->bufOffset = offset;
    if (pKey->timestampKey) {
      int64_t timestamp = 0;
      STimestampKey key = {0};
      TAOS_MEMCPY(&timestamp, data, sizeof(timestamp));
      HJ_ERR_RET(makeTimestampKey(timestamp, pKey->sourcePrecision, &key));
      TAOS_MEMCPY(pTable->keyBuf + offset, &key, sizeof(key));
      offset += sizeof(key);
    } else {
      size_t bytes = pKey->vardata ? varDataTLen(data) : pKey->bytes;
      TAOS_MEMCPY(pTable->keyBuf + offset, data, bytes);
      offset += bytes;
    }
  }
  pTable->keyData = pTable->keyBuf;
  if (NULL != pBufLen) *pBufLen = offset;
  return TSDB_CODE_SUCCESS;
}

int32_t hJoinCopyKeyColsDataToBuf(SHJoinTableCtx* pTable, int32_t rowIdx, size_t* pBufLen, bool* pNullKey) {
  char*  pData = NULL;
  size_t bufLen = 0;

  *pNullKey = false;

  if (pTable->hasTimestampKeys) {
    return hJoinCopyTimestampKeysToBuf(pTable, rowIdx, pBufLen, pNullKey);
  }

  if (pTable->multiGroupJoin) {
    for (int32_t i = 0; i < pTable->keyNum; ++i) {
      if (colDataIsNull_s(pTable->keyCols[i].colData, rowIdx)) {
        *pNullKey = true;
        return TSDB_CODE_SUCCESS;
      }
    }

    size_t newTotal = sizeof(pTable->baseGId);
    for (int32_t i = 0; i < pTable->keyNum; ++i) {
      if (pTable->keyCols[i].vardata) {
        pData = pTable->keyCols[i].data + pTable->keyCols[i].offset[rowIdx];
        newTotal += varDataTLen(pData);
      } else {
        newTotal += pTable->keyCols[i].bytes;
      }
    }

    // a virtual table column may carry a value wider than the plan-declared
    // width, so the key buffer grows on demand
    if (newTotal > pTable->keyBufCap) {
      char* tmp = taosMemoryRealloc(pTable->keyBuf, newTotal);
      if (NULL == tmp) {
        return terrno;
      }
      pTable->keyBuf = tmp;
      pTable->keyBufCap = newTotal;
    }

    TAOS_MEMCPY(pTable->keyBuf, &pTable->baseGId, sizeof(pTable->baseGId));
    bufLen = sizeof(pTable->baseGId);
    for (int32_t i = 0; i < pTable->keyNum; ++i) {
      pTable->keyCols[i].bufOffset = bufLen;
      if (pTable->keyCols[i].vardata) {
        pData = pTable->keyCols[i].data + pTable->keyCols[i].offset[rowIdx];
        TAOS_MEMCPY(pTable->keyBuf + bufLen, pData, varDataTLen(pData));
        bufLen += varDataTLen(pData);
      } else {
        pData = pTable->keyCols[i].data + pTable->keyCols[i].bytes * rowIdx;
        if (pTable->keyCols[i].type == TSDB_DATA_TYPE_TIMESTAMP &&
            pTable->keyCols[i].sourcePrecision != pTable->keyCols[i].precision) {
          int64_t timestampKey = 0;
          HJ_ERR_RET(convertTimePrecisionChecked(*(int64_t*)pData, pTable->keyCols[i].sourcePrecision,
                                                  pTable->keyCols[i].precision, &timestampKey));
          TAOS_MEMCPY(pTable->keyBuf + bufLen, &timestampKey, sizeof(timestampKey));
        } else {
          TAOS_MEMCPY(pTable->keyBuf + bufLen, pData, pTable->keyCols[i].bytes);
        }
        bufLen += pTable->keyCols[i].bytes;
      }
    }
    pTable->keyData = pTable->keyBuf;
  } else if (1 == pTable->keyNum) {
    if (colDataIsNull_s(pTable->keyCols[0].colData, rowIdx)) {
      *pNullKey = true;
      return TSDB_CODE_SUCCESS;
    }
    if (pTable->keyCols[0].vardata) {
      pData = pTable->keyCols[0].data + pTable->keyCols[0].offset[rowIdx];
      bufLen = varDataTLen(pData);
    } else {
      pData = pTable->keyCols[0].data + pTable->keyCols[0].bytes * rowIdx;
      if (pTable->keyCols[0].type == TSDB_DATA_TYPE_TIMESTAMP &&
          pTable->keyCols[0].sourcePrecision != pTable->keyCols[0].precision) {
        int64_t timestampKey = 0;
        HJ_ERR_RET(convertTimePrecisionChecked(*(int64_t*)pData, pTable->keyCols[0].sourcePrecision,
                                                pTable->keyCols[0].precision, &timestampKey));
        TAOS_MEMCPY(pTable->keyBuf, &timestampKey, sizeof(timestampKey));
        pData = pTable->keyBuf;
      }
      bufLen = pTable->keyCols[0].bytes;
    }
    pTable->keyData = pData;
  } else {
    for (int32_t i = 0; i < pTable->keyNum; ++i) {
      if (colDataIsNull_s(pTable->keyCols[i].colData, rowIdx)) {
        *pNullKey = true;
        return TSDB_CODE_SUCCESS;
      }
    }

    size_t newTotal = 0;
    for (int32_t i = 0; i < pTable->keyNum; ++i) {
      if (pTable->keyCols[i].vardata) {
        pData = pTable->keyCols[i].data + pTable->keyCols[i].offset[rowIdx];
        newTotal += varDataTLen(pData);
      } else {
        newTotal += pTable->keyCols[i].bytes;
      }
    }

    // a virtual table column may carry a value wider than the plan-declared
    // width, so the key buffer grows on demand
    if (newTotal > pTable->keyBufCap) {
      char* tmp = taosMemoryRealloc(pTable->keyBuf, newTotal);
      if (NULL == tmp) {
        return terrno;
      }
      pTable->keyBuf = tmp;
      pTable->keyBufCap = newTotal;
    }

    for (int32_t i = 0; i < pTable->keyNum; ++i) {
      pTable->keyCols[i].bufOffset = bufLen;

      if (pTable->keyCols[i].vardata) {
        pData = pTable->keyCols[i].data + pTable->keyCols[i].offset[rowIdx];
        TAOS_MEMCPY(pTable->keyBuf + bufLen, pData, varDataTLen(pData));
        bufLen += varDataTLen(pData);
      } else {
        pData = pTable->keyCols[i].data + pTable->keyCols[i].bytes * rowIdx;
        if (pTable->keyCols[i].type == TSDB_DATA_TYPE_TIMESTAMP &&
            pTable->keyCols[i].sourcePrecision != pTable->keyCols[i].precision) {
          int64_t timestampKey = 0;
          HJ_ERR_RET(convertTimePrecisionChecked(*(int64_t*)pData, pTable->keyCols[i].sourcePrecision,
                                                  pTable->keyCols[i].precision, &timestampKey));
          TAOS_MEMCPY(pTable->keyBuf + bufLen, &timestampKey, sizeof(timestampKey));
        } else {
          TAOS_MEMCPY(pTable->keyBuf + bufLen, pData, pTable->keyCols[i].bytes);
        }
        bufLen += pTable->keyCols[i].bytes;
      }
    }
    pTable->keyData = pTable->keyBuf;
  }

  if (pBufLen) {
    *pBufLen = bufLen;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinSetKeyColsData(SSDataBlock* pBlock, SHJoinTableCtx* pTable) {
  for (int32_t i = 0; i < pTable->keyNum; ++i) {
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, pTable->keyCols[i].srcSlot);
    if (NULL == pCol) {
      qError("fail to get %d col, total:%d", pTable->keyCols[i].srcSlot, (int32_t)taosArrayGetSize(pBlock->pDataBlock));
      QRY_ERR_RET(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
    }

    sclFreeParam(&pTable->keyCols[i].converted);
    if (pTable->keyCols[i].type != pCol->info.type) {
      SScalarParam input = {.numOfRows = pBlock->info.rows, .columnData = pCol};
      int32_t code = vectorConvertSingleCol(&input, &pTable->keyCols[i].converted, pTable->keyCols[i].type, 0,
                                            0, pBlock->info.rows);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      pCol = pTable->keyCols[i].converted.columnData;
    }

    if (pTable->keyCols[i].vardata != IS_VAR_DATA_TYPE(pCol->info.type))  {
      qError("column type mismatch, idx:%d, slotId:%d, type:%d, vardata:%d", i, pTable->keyCols[i].srcSlot, pCol->info.type, pTable->keyCols[i].vardata);
      return TSDB_CODE_INVALID_PARA;
    }
    if (pTable->keyCols[i].bytes != pCol->info.bytes)  {
      qError("column bytes mismatch, idx:%d, slotId:%d, bytes:%d, %d", i, pTable->keyCols[i].srcSlot, pCol->info.bytes, pTable->keyCols[i].bytes);
      return TSDB_CODE_INVALID_PARA;
    }
    if (pCol->info.type == TSDB_DATA_TYPE_TIMESTAMP) {
      pTable->keyCols[i].sourcePrecision = pCol->info.precision;
    }
    pTable->keyCols[i].data = pCol->pData;
    if (pTable->keyCols[i].vardata) {
      pTable->keyCols[i].offset = pCol->varmeta.offset;
    }
    pTable->keyCols[i].colData = pCol;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinSetValColsData(SSDataBlock* pBlock, SHJoinTableCtx* pTable) {
  if (!pTable->valColExist) {
    return TSDB_CODE_SUCCESS;
  }
  for (int32_t i = 0; i < pTable->valNum; ++i) {
    if (IS_HASH_JOIN_KEY_COL(pTable->valCols[i].keyColIdx)) {
      continue;
    }
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, pTable->valCols[i].srcSlot);
    if (NULL == pCol) {
      qError("fail to get %d col, total:%d", pTable->valCols[i].srcSlot, (int32_t)taosArrayGetSize(pBlock->pDataBlock));
      QRY_ERR_RET(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
    }
    if (pTable->valCols[i].vardata != IS_VAR_DATA_TYPE(pCol->info.type))  {
      qError("column type mismatch, idx:%d, slotId:%d, type:%d, vardata:%d", i, pTable->valCols[i].srcSlot, pCol->info.type, pTable->valCols[i].vardata);
      return TSDB_CODE_INVALID_PARA;
    }
    if (pTable->valCols[i].bytes != pCol->info.bytes)  {
      qError("column bytes mismatch, idx:%d, slotId:%d, bytes:%d, %d", i, pTable->valCols[i].srcSlot, pCol->info.bytes, pTable->valCols[i].bytes);
      return TSDB_CODE_INVALID_PARA;
    }
    if (!pTable->valCols[i].vardata) {
      pTable->valCols[i].bitMap = pCol->nullbitmap;
    }
    pTable->valCols[i].data = pCol->pData;
    if (pTable->valCols[i].vardata) {
      pTable->valCols[i].offset = pCol->varmeta.offset;
    }
  }

  return TSDB_CODE_SUCCESS;
}



static FORCE_INLINE void hJoinCopyValColsDataToBuf(SHJoinTableCtx* pTable, int32_t rowIdx) {
  if (!pTable->valColExist) {
    return;
  }

  char *pData = NULL;
  size_t bufLen = pTable->valBitMapSize;
  TAOS_MEMSET(pTable->valData, 0, pTable->valBitMapSize);
  for (int32_t i = 0, m = 0; i < pTable->valNum; ++i) {
    if (IS_HASH_JOIN_KEY_COL(pTable->valCols[i].keyColIdx)) {
      continue;
    }
    if (pTable->valCols[i].vardata) {
      if (-1 == pTable->valCols[i].offset[rowIdx]) {
        colDataSetNull_f(pTable->valData, m);
      } else {
        pData = pTable->valCols[i].data + pTable->valCols[i].offset[rowIdx];
        TAOS_MEMCPY(pTable->valData + bufLen, pData, varDataTLen(pData));
        bufLen += varDataTLen(pData);
      }
    } else {
      if (BMIsNull(pTable->valCols[i].bitMap, rowIdx)) {
        colDataSetNull_f(pTable->valData, m);
      } else {
        pData = pTable->valCols[i].data + pTable->valCols[i].bytes * rowIdx;
        TAOS_MEMCPY(pTable->valData + bufLen, pData, pTable->valCols[i].bytes);
        bufLen += pTable->valCols[i].bytes;
      }
    }
    m++;
  }
}

static FORCE_INLINE int32_t hJoinGetValBufFromPages(SHJoinOperatorInfo* pJoin, int32_t bufSize, char** pBuf,
                                                    SBufRowInfo* pRow);

static int32_t hJoinShareUnmatchedVarKey(SHJoinOperatorInfo* pJoin,
                                         const char* pData, char* pDest) {
  if (pJoin->pUnmatchedVarKeys == NULL) {
    pJoin->pUnmatchedVarKeys = tSimpleHashInit(0, MurmurHash3_32);
    if (pJoin->pUnmatchedVarKeys == NULL) {
      return terrno;
    }
  }

  size_t len = hJoinVarDataSize(pData);
  const void* pShared = NULL;
  bool inserted = false;
  HJ_ERR_RET(tSimpleHashGetOrPutKey(pJoin->pUnmatchedVarKeys, pData, len,
                                    &pShared, &inserted));
  if (inserted) pJoin->hashOwnedBytes += len;
  TAOS_MEMCPY(pDest, &pShared, sizeof(pShared));
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinStoreOutputKeys(SHJoinOperatorInfo* pJoin, int32_t rowIdx,
                                   SBufRowInfo* pRow) {
  SHJoinTableCtx* pTable = pJoin->pBuild;
  size_t dataLen = 0;
  for (int32_t i = 0; i < pTable->keyNum; ++i) {
    const SHJoinColInfo* pKey = &pTable->keyCols[i];
    if (pKey->isProjected && !colDataIsNull_s(pKey->colData, rowIdx)) {
      dataLen += pKey->vardata ? sizeof(const char*) : pKey->bytes;
    }
  }
  if (dataLen == 0) {
    return TSDB_CODE_SUCCESS;
  }

  size_t bitmapSize = BitmapLen(pTable->keyNum);
  SBufRowInfo keyRow = {.pageId = HJOIN_INVALID_PAGE_ID};
  char*       pKeyData = NULL;
  HJ_ERR_RET(hJoinGetValBufFromPages(pJoin, bitmapSize + dataLen, &pKeyData,
                                    &keyRow));

  TAOS_MEMSET(pKeyData, 0, bitmapSize);
  size_t offset = bitmapSize;
  for (int32_t i = 0; i < pTable->keyNum; ++i) {
    const SHJoinColInfo* pKey = &pTable->keyCols[i];
    if (!pKey->isProjected) {
      continue;
    }
    if (colDataIsNull_s(pKey->colData, rowIdx)) {
      colDataSetNull_f(pKeyData, i);
      continue;
    }

    if (pKey->vardata) {
      const char* pData = pKey->data + pKey->offset[rowIdx];
      HJ_ERR_RET(hJoinShareUnmatchedVarKey(pJoin, pData, pKeyData + offset));
      offset += sizeof(const char*);
      continue;
    }
    const char* pData = pKey->data + pKey->bytes * rowIdx;
    if (TSDB_DATA_TYPE_TIMESTAMP == pKey->type &&
        pKey->sourcePrecision != pKey->precision) {
      int64_t timestampKey = 0;
      TAOS_MEMCPY(&timestampKey, pData, sizeof(timestampKey));
      HJ_ERR_RET(convertTimePrecisionChecked(timestampKey, pKey->sourcePrecision,
                                              pKey->precision, &timestampKey));
      TAOS_MEMCPY(pKeyData + offset, &timestampKey, sizeof(timestampKey));
    } else {
      TAOS_MEMCPY(pKeyData + offset, pData, pKey->bytes);
    }
    offset += pKey->bytes;
  }

  pRow->keyPageId = keyRow.pageId;
  pRow->keyOffset = keyRow.offset;

  return TSDB_CODE_SUCCESS;
}


static FORCE_INLINE int32_t hJoinGetValBufFromPages(SHJoinOperatorInfo* pJoin, int32_t bufSize, char** pBuf,
                                                    SBufRowInfo* pRow) {
  SArray* pPages = pJoin->pRowBufs;
  if (0 == bufSize) {
    pRow->pageId = HJOIN_INVALID_PAGE_ID;
    return TSDB_CODE_SUCCESS;
  }

  if (bufSize > HASH_JOIN_DEFAULT_PAGE_SIZE) {
    qError("invalid join value buf size:%d", bufSize);
    return TSDB_CODE_INVALID_PARA;
  }
  
  do {
    SBufPageInfo* page = taosArrayGetLast(pPages);
    if ((page->pageSize - page->offset) >= bufSize) {
      *pBuf = page->data + page->offset;
      pRow->pageId = taosArrayGetSize(pPages) - 1;
      pRow->offset = page->offset;
      page->offset += bufSize;
      return TSDB_CODE_SUCCESS;
    }

    int32_t code = hJoinAddPageToBufs(pJoin);
    if (code) {
      return code;
    }
#if defined(BUILD_TEST)
    if (hJoinTestTakeFailure(&gHJoinTestFailureHooks.failAfterPageGrowthOnce)) {
      return terrno;
    }
#endif
  } while (true);
}

static FORCE_INLINE int32_t hJoinGetValBufSize(SHJoinTableCtx* pTable, int32_t rowIdx) {
  if (NULL == pTable->valVarCols) {
    return pTable->valBufSize;
  }

  int32_t* varColIdx = NULL;
  int32_t bufLen = pTable->valBufSize;
  int32_t varColNum = taosArrayGetSize(pTable->valVarCols);
  for (int32_t i = 0; i < varColNum; ++i) {
    varColIdx = taosArrayGet(pTable->valVarCols, i);
    if (-1 == pTable->valCols[*varColIdx].offset[rowIdx]) {
      continue;
    }
    char* pData = pTable->valCols[*varColIdx].data + pTable->valCols[*varColIdx].offset[rowIdx];
    bufLen += varDataTLen(pData);
  }

  return bufLen;
}

static void hJoinUpdateHashMemPeak(SHJoinOperatorInfo* pJoin) {
  uint64_t pages =
      pJoin->pRowBufs == NULL ? 0 : (uint64_t)taosArrayGetSize(pJoin->pRowBufs) * HASH_JOIN_DEFAULT_PAGE_SIZE;
  uint64_t tsBytes = 0;
  if (pJoin->tsSetMode) {
    tsBytes = (uint64_t)pJoin->tsSlotCap * sizeof(int64_t);
    if (pJoin->tsSetCounted) {
      tsBytes += (uint64_t)pJoin->tsSlotCap * sizeof(uint32_t);
    }
    if (pJoin->tsMatched != NULL) {
      tsBytes += (uint64_t)pJoin->tsSlotCap;
    }
  }
  uint64_t bytes = pages + pJoin->hashOwnedBytes + tsBytes +
      tSimpleHashGetMemSize(pJoin->pKeyHash) +
      tSimpleHashGetMemSize(pJoin->pUnmatchedVarKeys);
  if (bytes > pJoin->execInfo.hashMemPeakBytes) {
    pJoin->execInfo.hashMemPeakBytes = bytes;
  }
}

static int32_t hJoinAddRowToHashImpl(SHJoinOperatorInfo* pJoin,
                                     SGroupData* pGroup, SHJoinTableCtx* pTable,
                                     const SCompactHashKey* key,
                                     int32_t rowIdx) {
  SGroupData   group = {0};
  SBufRowInfo* pRow = NULL;

  if (NULL == pGroup) {
    group.rows = taosMemoryMalloc(sizeof(SBufRowInfo));
    if (NULL == group.rows) {
      return terrno;
    }
    pRow = group.rows;
  } else {
    pRow = taosMemoryMalloc(sizeof(SBufRowInfo));
    if (NULL == pRow) {
      return terrno;
    }
  }

  int32_t code = hJoinGetValBufFromPages(pJoin, hJoinGetValBufSize(pTable, rowIdx), &pTable->valData, pRow);
  if (code) {
    taosMemoryFree(pRow);
    return code;
  }

  if (NULL == pGroup) {
    pRow->grpRowIdx = 0;
    pRow->next = NULL;
    pRow->keyPageId = HJOIN_INVALID_PAGE_ID;
    pRow->keyOffset = 0;
    group.rowsNum = 1;
    code = tSimpleHashPut(pJoin->pKeyHash, key->data, key->len, &group,
                          sizeof(group));
    if (code) {
      hJoinUpdateHashMemPeak(pJoin);
      taosMemoryFree(pRow);
      return code;
    }
    pJoin->hashOwnedBytes += key->len + sizeof(group);
  } else {
    pRow->grpRowIdx = pGroup->rowsNum;
    pRow->next = pGroup->rows;
    pRow->keyPageId = HJOIN_INVALID_PAGE_ID;
    pRow->keyOffset = 0;
    pGroup->rows = pRow;
    ++pGroup->rowsNum;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinAddUnmatchedBuildRow(SHJoinOperatorInfo* pJoin,
                                         int32_t rowIdx) {
  SHJoinTableCtx* pBuild = pJoin->pBuild;

  if (pJoin->countRowOnly) {
    // NULL keys and out-of-range build rows of a FULL count join are only counted.
    ++pJoin->buildNullRowCount;
    return TSDB_CODE_SUCCESS;
  }

  SBufRowInfo* pRow = NULL;
  pRow = taosMemoryMalloc(sizeof(SBufRowInfo));
  if (NULL == pRow) {
    return terrno;
  }
  pRow->keyPageId = HJOIN_INVALID_PAGE_ID;
  pRow->keyOffset = 0;

  int32_t code = hJoinStoreOutputKeys(pJoin, rowIdx, pRow);
  if (code) {
    taosMemoryFree(pRow);
    return code;
  }

  code = hJoinGetValBufFromPages(pJoin, hJoinGetValBufSize(pBuild, rowIdx), &pBuild->valData, pRow);
  if (code) {
    taosMemoryFree(pRow);
    return code;
  }

  hJoinCopyValColsDataToBuf(pBuild, rowIdx);
  pRow->grpRowIdx = 0;
  pRow->next = pJoin->ctx.pBuildNullRows;
  pJoin->ctx.pBuildNullRows = pRow;
  pJoin->hashOwnedBytes += sizeof(*pRow);
  hJoinUpdateHashMemPeak(pJoin);

  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinAddRowToHash(SHJoinOperatorInfo* pJoin, size_t keyLen,
                                int32_t rowIdx) {
  SHJoinTableCtx* pBuild = pJoin->pBuild;

  SCompactHashKey key;
  HJ_ERR_RET(hJoinIndexKey(pJoin, pBuild, keyLen, &key));

  if (pJoin->countRowOnly) {
    // The build side of a pure count join keeps only key -> row count. No row data, key offsets
    // or value pages are stored; the probe reads pGroup->rowsNum. One get-or-insert search per
    // row replaces the separate Get and Put (each of which hashes and walks the chain).
    void*   pData = NULL;
    bool    inserted = false;
    int32_t code = tSimpleHashGetOrPut(pJoin->pKeyHash, key.data, key.len, NULL, sizeof(SGroupData),
                                       &pData, &inserted);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    SGroupData* pGroup = pData;
    if (inserted) {
      memset(pGroup, 0, sizeof(SGroupData));
      pGroup->rowsNum = 1;
      pJoin->hashOwnedBytes += key.len + sizeof(SGroupData);
    } else {
      ++pGroup->rowsNum;
    }
    return TSDB_CODE_SUCCESS;
  }

  SGroupData* pGroup = tSimpleHashGet(pJoin->pKeyHash, key.data, key.len);
  int32_t code = hJoinAddRowToHashImpl(pJoin, pGroup, pBuild, &key, rowIdx);
  if (code) {
    return code;
  }
  
  hJoinCopyValColsDataToBuf(pBuild, rowIdx);

  return TSDB_CODE_SUCCESS;
}

static bool hJoinFilterTimeRange(SSDataBlock* pBlock, STimeWindow* pRange, int32_t primSlot, int32_t* startIdx, int32_t* endIdx) {
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, primSlot);
  if (NULL == pCol) {
    qError("hash join cannot get prim col, slot:%d, slotNum:%d", primSlot, (int32_t)taosArrayGetSize(pBlock->pDataBlock));
    return false;
  }

  TSKEY skey = *(TSKEY*)colDataGetData(pCol, 0);
  TSKEY ekey = *(TSKEY*)colDataGetData(pCol, (pBlock->info.rows - 1));

  if (ekey < pRange->skey || skey > pRange->ekey) {
    return false;
  }

  if (skey >= pRange->skey && ekey <= pRange->ekey) {
    *startIdx = 0;
    *endIdx = pBlock->info.rows - 1;
    return true;
  }

  if (skey < pRange->skey && ekey > pRange->ekey) {
    TSKEY *pStart = (TSKEY*)taosbsearch(&pRange->skey, pCol->pData, pBlock->info.rows, sizeof(TSKEY), compareInt64Val, TD_GE);
    TSKEY *pEnd = (TSKEY*)taosbsearch(&pRange->ekey, pCol->pData, pBlock->info.rows, sizeof(TSKEY), compareInt64Val, TD_LE);
    *startIdx = ((uint64_t)pStart - (uint64_t)pCol->pData) / sizeof(int64_t);
    *endIdx = ((uint64_t)pEnd - (uint64_t)pCol->pData) / sizeof(int64_t);
    return true;
  }

  if (skey >= pRange->skey) {
    TSKEY *pEnd = (TSKEY*)taosbsearch(&pRange->ekey, pCol->pData, pBlock->info.rows, sizeof(TSKEY), compareInt64Val, TD_LE);
    *startIdx = 0;
    *endIdx = ((uint64_t)pEnd - (uint64_t)pCol->pData) / sizeof(int64_t);
    return true;
  }

  TSKEY* pStart =
      (TSKEY*)taosbsearch(&pRange->skey, pCol->pData, pBlock->info.rows, sizeof(TSKEY), compareInt64Val, TD_GE);
  *startIdx = ((uint64_t)pStart - (uint64_t)pCol->pData) / sizeof(int64_t);
  *endIdx = pBlock->info.rows - 1;

  return true;
}

static bool hJoinCanFilterTimeRange(const SHJoinTableCtx* pTable, const SSDataBlock* pBlock) {
  if (!pTable->hasTimeRange || NULL == pTable->primCol) {
    return false;
  }

  SColumnInfoData* pPrimCol = taosArrayGet(pBlock->pDataBlock, pTable->primCol->srcSlot);
  if (NULL == pPrimCol || TSDB_DATA_TYPE_TIMESTAMP != pPrimCol->info.type) {
    return false;
  }

  for (int32_t i = 0; i < pTable->keyNum; ++i) {
    if (TSDB_DATA_TYPE_TIMESTAMP == pTable->keyCols[i].type && pTable->keyCols[i].isExpr) {
      return false;
    }
    if (TSDB_DATA_TYPE_TIMESTAMP == pTable->keyCols[i].type &&
        pTable->keyCols[i].precision != pPrimCol->info.precision) {
      return false;
    }
  }
  return true;
}

static bool hJoinTimestampCanMatch(const SColumnInfoData* pCol, int32_t row,
                                  const STimeWindow* pRange) {
  if (colDataIsNull_s(pCol, row)) {
    return false;
  }
  TSKEY ts = taosGetInt64Aligned((TSKEY*)colDataGetData(pCol, row));
  return ts >= pRange->skey && ts <= pRange->ekey;
}

static bool hJoinGetMatchRows(SHJoinOperatorInfo* pJoin, SHJoinTableCtx* pTable,
                              SSDataBlock* pBlock, int32_t* startIdx,
                              int32_t* endIdx) {
  if (!hJoinCanFilterTimeRange(pTable, pBlock)) {
    return true;
  }
  if (!pJoin->matchRangeOnly) {
    return hJoinFilterTimeRange(pBlock, &pJoin->tblTimeRange,
                                pTable->primCol->srcSlot, startIdx, endIdx);
  }
  if (HJ_PRIM_NONE != pTable->primCtx.type) {
    return true;
  }

  // Hash inputs need not be ordered. Trim only a prefix and suffix that
  // cannot match, leaving the residual ON filter to check the middle.
  const STimeWindow* pRange = &pJoin->tblTimeRange;
  if (pRange->skey > pRange->ekey) {
    return false;
  }
  const SColumnInfoData* pCol =
      taosArrayGet(pBlock->pDataBlock, pTable->primCol->srcSlot);
  while (*startIdx <= *endIdx &&
         !hJoinTimestampCanMatch(pCol, *startIdx, pRange)) {
    ++*startIdx;
  }
  while (*endIdx > *startIdx &&
         !hJoinTimestampCanMatch(pCol, *endIdx, pRange)) {
    --*endIdx;
  }
  return *startIdx <= *endIdx;
}

static int32_t hJoinBindLegacyMultiGroupBlock(SHJoinOperatorInfo* pJoin, SHJoinTableCtx* pTable,
                                              const SSDataBlock* pBlock) {
  if (!pJoin->multiGroupJoin || pBlock->info.rows <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  const SBlockID* pId = &pBlock->info.id;
  if (pId->baseGId == 0 || (pId->groupId != 0 && pId->groupId != pId->baseGId)) {
    qError("invalid multi-group hash join block identity, uid:%" PRIu64 ", blockId:%" PRId64 ", groupId:%" PRIu64
           ", baseGId:%" PRIu64,
           pId->uid, pId->blockId, pId->groupId, pId->baseGId);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  pTable->baseGId = pId->baseGId;
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinBindMultiGroupBlock(SHJoinTableCtx* pTable, const SSDataBlock* pBlock, uint64_t expectedGid) {
  const SBlockID* pId = &pBlock->info.id;
  if (expectedGid == 0 || pId->baseGId != expectedGid || pId->groupId != expectedGid) {
    qError("invalid ordered multi-group hash join block identity, expected:%" PRIu64 ", uid:%" PRIu64
           ", blockId:%" PRId64 ", groupId:%" PRIu64 ", baseGId:%" PRIu64,
           expectedGid, pId->uid, pId->blockId, pId->groupId, pId->baseGId);
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  pTable->baseGId = expectedGid;
  return TSDB_CODE_SUCCESS;
}

static const SSlotDescNode* hJoinStreamFilterSlot(const SHJoinTableCtx* pTable, int32_t slot) {
  if (pTable->pInputDesc == NULL) return NULL;
  SNode* pEntry = NULL;
  FOREACH(pEntry, pTable->pInputDesc->pSlots) {
    const SSlotDescNode* pSlot = (const SSlotDescNode*)pEntry;
    if (pSlot->slotId == slot) return pSlot;
  }
  return NULL;
}

static bool hJoinStreamFilterKeyCompatible(const SHJoinTableCtx* pTable, int32_t index, const SDataType* pType) {
  const SHJoinColInfo* pKey = &pTable->keyCols[index];
  if (pKey->isExpr || pKey->type != pType->type || pKey->bytes != pType->bytes || pType->type == TSDB_DATA_TYPE_NULL ||
      !isValidDataType(pType->type))
    return false;
  // Bytewise prefiltering could discard rows that satisfy floating-point equality.
  if (IS_FLOAT_TYPE(pType->type)) return false;
  // The primary expression can overwrite this input slot before ordinary key binding.
  if (pTable->primExpr != NULL && pKey->srcSlot == pTable->primCtx.targetSlotId) return false;
  if (pType->type == TSDB_DATA_TYPE_TIMESTAMP) {
    if (pType->precision > TSDB_TIME_PRECISION_NANO || pKey->precision > TSDB_TIME_PRECISION_NANO) return false;
    if (pTable->primExpr == NULL && pTable->primCol != NULL) {
      const SSlotDescNode* pPrimary = hJoinStreamFilterSlot(pTable, pTable->primCol->srcSlot);
      // hJoinSetKeyColsData uses primary precision even for another timestamp key.
      if (pPrimary == NULL ||
          (pPrimary->dataType.type == TSDB_DATA_TYPE_TIMESTAMP && pPrimary->dataType.precision != pType->precision))
        return false;
    }
  }
  return true;
}

static int32_t hJoinInitStreamFilterSpec(SOperatorInfo* pOperator) {
  SHJoinOperatorInfo* pJoin = pOperator->info;
  if (pJoin->streamFilterResolved) return TSDB_CODE_SUCCESS;
  if (!pJoin->multiGroupJoin || !IS_INNER_NONE_JOIN(pJoin->joinType, pJoin->subType) ||
      pOperator->pTaskInfo->execModel != OPTR_EXEC_MODEL_STREAM) {
    pJoin->streamFilterResolved = true;
    return TSDB_CODE_SUCCESS;
  }
  SHJoinTableCtx* pBuild = pJoin->pBuild;
  SHJoinTableCtx* pProbe = pJoin->pProbe;
  if (pBuild->pInputDesc == NULL || pProbe->pInputDesc == NULL) {
    pJoin->streamFilterResolved = true;
    return TSDB_CODE_SUCCESS;
  }
  if (pBuild->pInputDesc->dataBlockId != pBuild->blkId || pProbe->pInputDesc->dataBlockId != pProbe->blkId ||
      pBuild->keyNum != pProbe->keyNum)
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  int32_t                code = TSDB_CODE_SUCCESS, lino = 0;
  SStreamJoinFilterSpec* pSpec = &pJoin->streamFilterSpec;
  pSpec->probeBlockId = pProbe->blkId;
  pSpec->pColumns = taosArrayInit(pBuild->keyNum, sizeof(SStreamJoinFilterColumn));
  if (pSpec->pColumns == NULL) return terrno;
  for (int32_t i = 0; i < pBuild->keyNum; ++i) {
    const SHJoinColInfo* pBuildKey = &pBuild->keyCols[i];
    const SHJoinColInfo* pProbeKey = &pProbe->keyCols[i];
    if (pBuildKey->isExpr || pProbeKey->isExpr || pBuildKey->timestampKey || pProbeKey->timestampKey) continue;
    const SSlotDescNode* pBuildSlot = hJoinStreamFilterSlot(pBuild, pBuildKey->srcSlot);
    const SSlotDescNode* pProbeSlot = hJoinStreamFilterSlot(pProbe, pProbeKey->srcSlot);
    if (pBuildSlot == NULL || pProbeSlot == NULL) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _exit;
    }
    if (!hJoinStreamFilterKeyCompatible(pBuild, i, &pBuildSlot->dataType) ||
        !hJoinStreamFilterKeyCompatible(pProbe, i, &pProbeSlot->dataType) ||
        pBuildSlot->dataType.type != pProbeSlot->dataType.type ||
        pBuildSlot->dataType.scale != pProbeSlot->dataType.scale || pBuildKey->precision != pProbeKey->precision)
      continue;
    SStreamJoinFilterColumn column = {.joinKeyIndex = i,
                                      .buildSlot = pBuildKey->srcSlot,
                                      .probeSlot = pProbeKey->srcSlot,
                                      .buildType = pBuildSlot->dataType,
                                      .probeType = pProbeSlot->dataType,
                                      .keyPrecision = pBuildKey->precision};
    if (taosArrayPush(pSpec->pColumns, &column) == NULL) {
      code = terrno;
      goto _exit;
    }
  }
  if (taosArrayGetSize(pSpec->pColumns) > 0) {
    TAOS_CHECK_EXIT(optrResolveStreamJoinFilter(pProbe->downStream, pSpec, &pJoin->streamFilterEligible));
  }
  pJoin->streamFilterResolved = true;
_exit:
  if (code != TSDB_CODE_SUCCESS || !pJoin->streamFilterEligible) streamJoinFilterSpecClear(pSpec);
  return code;
}

static int32_t hJoinBeginStreamFilterGroup(SOperatorInfo* pOperator) {
  SHJoinOperatorInfo* pJoin = pOperator->info;
  HJ_ERR_RET(hJoinInitStreamFilterSpec(pOperator));
  if (!pJoin->streamFilterEligible) return TSDB_CODE_SUCCESS;
  if (pJoin->pStreamFilter != NULL || pJoin->streamFilterFallback != STREAM_JOIN_FILTER_NO_FALLBACK)
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  HJ_ERR_RET(streamJoinFilterCreate(&pJoin->streamFilterSpec, pOperator->pTaskInfo->pStreamRuntimeInfo->execId,
                                    pJoin->currentBaseGId, &pJoin->pStreamFilter));
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinCollectStreamFilterRow(SHJoinOperatorInfo* pJoin, const SSDataBlock* pBlock, int32_t row) {
  SStreamJoinFilter* pFilter = pJoin->pStreamFilter;
  if (pFilter == NULL) return TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < taosArrayGetSize(pFilter->spec.pColumns); ++i) {
    const SStreamJoinFilterColumn* pDesc = taosArrayGet(pFilter->spec.pColumns, i);
    const SHJoinColInfo*           pKey = &pJoin->pBuild->keyCols[pDesc->joinKeyIndex];
    const SColumnInfoData*         pRaw = taosArrayGet(pBlock->pDataBlock, pDesc->buildSlot);
    // hJoinStreamFilterKeyCompatible admits only matching physical/key types, so
    // hJoinSetKeyColsData must bind the raw column without a converted replacement.
    if (pRaw == NULL || pKey->colData != pRaw ||
        (pKey->type == TSDB_DATA_TYPE_TIMESTAMP &&
         (pKey->sourcePrecision != pRaw->info.precision || pRaw->info.precision != pDesc->buildType.precision)))
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  HJ_ERR_RET(streamJoinFilterAddRow(pFilter, pBlock, row, &pJoin->streamFilterFallback));
  pJoin->execInfo.streamFilterKeyPeak = TMAX(pJoin->execInfo.streamFilterKeyPeak, pFilter->keyCount);
  pJoin->execInfo.streamFilterBytePeak = TMAX(pJoin->execInfo.streamFilterBytePeak, pFilter->keyBytes);
  if (pJoin->streamFilterFallback != STREAM_JOIN_FILTER_NO_FALLBACK) streamJoinFilterDestroy(&pJoin->pStreamFilter);
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinInstallStreamFilter(SOperatorInfo* pOperator) {
  SHJoinOperatorInfo* pJoin = pOperator->info;
  if (pJoin->pStreamFilter == NULL) return TSDB_CODE_SUCCESS;
  HJ_ERR_RET(optrInstallStreamJoinFilter(pJoin->pProbe->downStream, &pJoin->pStreamFilter));
  return TSDB_CODE_SUCCESS;
}

/*
 * Primary-ts set used by the countOnlyTsSet build. Slots hold the ts itself: the low bits locate
 * the home slot, an empty slot is INT64_MIN (timestamps are never negative in practice; a NULL
 * key is rejected before insertion), and probing resolves collisions. Values are not stored:
 * both sides scan the same sub-table, so each build key has multiplicity one.
 *
 * Probing is quadratic, not linear. Real timestamps are affine sequences (a fixed sampling
 * interval), so masking the raw value maps consecutive ts to consecutive slots and the table
 * fills in long contiguous runs. Linear probing then walks an entire run on every collision --
 * measured at 254-721 probe steps per row on a super-table self-join (7 s between child tables).
 * The triangular sequence h0, h0+1, h0+3, h0+6, ... visits every slot of a power-of-two table
 * exactly once, so a key that collides inside a run jumps out of it within a probe or two, while
 * the dense case (1 ms sampling) still lands at the home slot immediately and stays
 * cache-friendly. A full-value hash mix would also spread the runs, but it turns that dense
 * sequential access into random accesses and measurably slows the single-table count joins.
 */
#define HJOIN_TS_SET_EMPTY INT64_MIN
#define HJOIN_TS_SET_MIN_CAP 4096

static int32_t hJoinTsSetRowKey(SHJoinTableCtx* pTable, int32_t rowIdx, bool* pNull, int64_t* pTs) {
  /*
   * A NULL in ANY join key column makes the key non-matching, exactly like the generic hash
   * build/probe (hJoinCopyKeyColsDataToBuf). The set stores ts only, but the id (or any other
   * key column) must still turn the row into an unmatched key, not into a ts hit.
   */
  for (int32_t i = 0; i < pTable->keyNum; ++i) {
    SColumnInfoData* pKeyCol = pTable->keyCols[i].colData;
    if (NULL == pKeyCol) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    if (colDataIsNull_s(pKeyCol, rowIdx)) {
      *pNull = true;
      return TSDB_CODE_SUCCESS;
    }
  }

  SHJoinColInfo*   pKey = &pTable->keyCols[0];
  SColumnInfoData* pCol = pKey->colData;
  if (NULL == pKey->data) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  int64_t ts = *(int64_t*)(pKey->data + (int64_t)pKey->bytes * rowIdx);
  if (pKey->type == TSDB_DATA_TYPE_TIMESTAMP && pKey->sourcePrecision != pKey->precision) {
    ts = convertTimePrecision(ts, pKey->sourcePrecision, pKey->precision);
  }
  *pNull = false;
  *pTs = ts;
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinTsSetGrow(SHJoinOperatorInfo* pJoin) {
  int32_t  newCap = pJoin->tsSlotCap > 0 ? pJoin->tsSlotCap * 2 : HJOIN_TS_SET_MIN_CAP;
  int64_t* pSlots = taosMemoryMalloc(sizeof(int64_t) * newCap);
  if (NULL == pSlots) {
    return terrno;
  }
  // FULL needs a matched mark per key to count unmatched build rows at probe end.
  bool     needMatched = (pJoin->tsMatched != NULL) || JOIN_TYPE_FULL == pJoin->joinType;
  uint8_t* pMatched = NULL;
  if (needMatched) {
    pMatched = taosMemoryCalloc(newCap, 1);
    if (NULL == pMatched) {
      taosMemoryFree(pSlots);
      return terrno;
    }
  }
  uint32_t* pCounts = NULL;
  if (pJoin->tsSetCounted) {
    pCounts = taosMemoryCalloc(newCap, sizeof(uint32_t));
    if (NULL == pCounts) {
      taosMemoryFree(pMatched);
      taosMemoryFree(pSlots);
      return terrno;
    }
  }
  for (int32_t i = 0; i < newCap; ++i) {
    pSlots[i] = HJOIN_TS_SET_EMPTY;
  }

  int32_t mask = newCap - 1;
  for (int32_t i = 0; i < pJoin->tsSlotCap; ++i) {
    int64_t ts = pJoin->tsSlots[i];
    if (HJOIN_TS_SET_EMPTY == ts) {
      continue;
    }
    int32_t slot = (int32_t)((uint64_t)ts & (uint64_t)mask);
    int32_t step = 1;
    while (HJOIN_TS_SET_EMPTY != pSlots[slot]) {
      slot = (slot + step) & mask;
      ++step;
    }
    pSlots[slot] = ts;
    if (pCounts != NULL) {
      pCounts[slot] = pJoin->tsCounts[i];
    }
    if (pMatched != NULL && pJoin->tsMatched[i]) {
      pMatched[slot] = 1;
    }
  }

  taosMemoryFree(pJoin->tsSlots);
  taosMemoryFree(pJoin->tsMatched);
  taosMemoryFree(pJoin->tsCounts);
  pJoin->tsSlots = pSlots;
  pJoin->tsMatched = pMatched;
  pJoin->tsCounts = pCounts;
  pJoin->tsSlotCap = newCap;
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinTsSetInsert(SHJoinOperatorInfo* pJoin, int64_t ts) {
  if (0 == pJoin->tsSlotCap || (pJoin->tsSlotUsed + 1) * 4 >= (int64_t)pJoin->tsSlotCap * 3) {
    int32_t code = hJoinTsSetGrow(pJoin);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  int32_t mask = pJoin->tsSlotCap - 1;
  int32_t slot = (int32_t)((uint64_t)ts & (uint64_t)mask);
  int32_t step = 1;
  while (HJOIN_TS_SET_EMPTY != pJoin->tsSlots[slot]) {
    if (pJoin->tsSlots[slot] == ts) {
      if (!pJoin->tsSetCounted) {
        return TSDB_CODE_SUCCESS;  // the plan proof rules this out; tolerate it defensively
      }
      // Same-stable proof: duplicate ts values are expected (different child tables); the slot
      // remembers how many build rows carry this ts. A ts repeated more than 2^32 times cannot be
      // represented and would silently under-count the join, so reject it.
      if (pJoin->tsCounts[slot] == UINT32_MAX) {
        qError("hash join ts-count set overflow, ts:%" PRId64, ts);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      ++pJoin->tsCounts[slot];
      return TSDB_CODE_SUCCESS;
    }
    slot = (slot + step) & mask;
    ++step;
  }
  pJoin->tsSlots[slot] = ts;
  if (pJoin->tsSetCounted) {
    pJoin->tsCounts[slot] = 1;
  }
  ++pJoin->tsSlotUsed;
  return TSDB_CODE_SUCCESS;
}

/*
 * Returns the number of build rows that carry ts (0 = no match). The plain set mode has
 * multiplicity one; the counted mode returns the slot's row count.
 */
static int64_t hJoinTsSetProbe(SHJoinOperatorInfo* pJoin, int64_t ts, bool markMatched) {
  if (0 == pJoin->tsSlotCap || 0 == pJoin->tsSlotUsed) {
    return 0;
  }
  int32_t mask = pJoin->tsSlotCap - 1;
  int32_t slot = (int32_t)((uint64_t)ts & (uint64_t)mask);
  int32_t steps = 0;
  int32_t step = 1;
  while (HJOIN_TS_SET_EMPTY != pJoin->tsSlots[slot]) {
    if (pJoin->tsSlots[slot] == ts) {
      if (markMatched && pJoin->tsMatched != NULL) {
        pJoin->tsMatched[slot] = 1;
      }
      return pJoin->tsSetCounted ? (int64_t)pJoin->tsCounts[slot] : 1;
    }
    slot = (slot + step) & mask;
    ++step;
    if (++steps >= pJoin->tsSlotCap) {
      break;
    }
  }
  return 0;
}

static void hJoinTsSetRelease(SHJoinOperatorInfo* pJoin) {
  taosMemoryFreeClear(pJoin->tsSlots);
  taosMemoryFreeClear(pJoin->tsCounts);
  taosMemoryFreeClear(pJoin->tsMatched);
  pJoin->tsSlotCap = 0;
  pJoin->tsSlotUsed = 0;
  pJoin->tsBuildRows = 0;
}

static int64_t hJoinTsSetMatchedCount(const SHJoinOperatorInfo* pJoin) {
  int64_t matched = 0;
  if (NULL == pJoin->tsMatched) {
    return 0;
  }
  for (int32_t i = 0; i < pJoin->tsSlotCap; ++i) {
    matched += pJoin->tsMatched[i] != 0;
  }
  return matched;
}

static int32_t hJoinAddBlockRowsToHash(SSDataBlock* pBlock, SHJoinOperatorInfo* pJoin) {
  if (pBlock->info.rows <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  SHJoinTableCtx* pBuild = pJoin->pBuild;
  int32_t startIdx = 0, endIdx = pBlock->info.rows - 1;
  if (!hJoinGetMatchRows(pJoin, pBuild, pBlock, &startIdx, &endIdx)) {
    if (!pJoin->matchRangeOnly || pJoin->joinType != JOIN_TYPE_FULL) {
      return TSDB_CODE_SUCCESS;
    }
    startIdx = 0;
    endIdx = -1;
  }

  HJ_ERR_RET(hJoinLaunchPrimExpr(pBlock, pBuild, startIdx, endIdx));
  HJ_ERR_RET(hJoinLaunchKeyExprs(pBlock, pBuild));
  HJ_ERR_RET(hJoinSetKeyColsData(pBlock, pBuild));
  if (!pJoin->countRowOnly) {
    HJ_ERR_RET(hJoinSetValColsData(pBlock, pBuild));
  }

  if (pJoin->matchRangeOnly && pJoin->joinType == JOIN_TYPE_FULL) {
    for (int32_t i = 0; i < startIdx; ++i) {
      HJ_ERR_RET(hJoinAddUnmatchedBuildRow(pJoin, i));
    }
    for (int32_t i = endIdx + 1; i < pBlock->info.rows; ++i) {
      HJ_ERR_RET(hJoinAddUnmatchedBuildRow(pJoin, i));
    }
  }

  if (pJoin->tsSetMode) {
    // countOnlyTsSet: the hash key reduces to the unique primary ts of a single sub-table scan,
    // so the build keeps a set of ts values and never copies keys or allocates hash nodes.
    for (int32_t i = startIdx; i <= endIdx; ++i) {
      bool    nullKey = false;
      int64_t ts = 0;
      HJ_ERR_RET(hJoinTsSetRowKey(pBuild, i, &nullKey, &ts));
      if (nullKey) {
        if (JOIN_TYPE_FULL == pJoin->joinType) {
          HJ_ERR_RET(hJoinAddUnmatchedBuildRow(pJoin, i));
        }
        continue;
      }
      HJ_ERR_RET(hJoinCollectStreamFilterRow(pJoin, pBlock, i));
      HJ_ERR_RET(hJoinTsSetInsert(pJoin, ts));
      ++pJoin->tsBuildRows;
    }
    return TSDB_CODE_SUCCESS;
  }

  size_t bufLen = 0;
  for (int32_t i = startIdx; i <= endIdx; ++i) {
    bool nullKey = false;
    HJ_ERR_RET(hJoinCopyKeyColsDataToBuf(pBuild, i, &bufLen, &nullKey));
    if (nullKey) {
      if (JOIN_TYPE_FULL == pJoin->joinType) {
        HJ_ERR_RET(hJoinAddUnmatchedBuildRow(pJoin, i));
      }
      continue;
    }
    HJ_ERR_RET(hJoinCollectStreamFilterRow(pJoin, pBlock, i));
    HJ_ERR_RET(hJoinAddRowToHash(pJoin, bufLen, i));
  }

  return TSDB_CODE_SUCCESS;
}

int32_t hJoinBuildHash(struct SOperatorInfo* pOperator, bool* queryDone) {
  SHJoinOperatorInfo* pJoin = pOperator->info;
  SSDataBlock*        pBlock = NULL;
  int32_t             code = TSDB_CODE_SUCCESS;

  while (true) {
    if (isTaskKilled(pOperator->pTaskInfo)) {
      return pOperator->pTaskInfo->code;
    }

    code = hJoinGetNextDownstreamBlock(pOperator, pJoin->pBuild->downStreamIdx, &pBlock);
    if (code) {
      return code;
    }
    if (NULL == pBlock) {
      break;
    }

    code = hJoinBindLegacyMultiGroupBlock(pJoin, pJoin->pBuild, pBlock);
    if (code) {
      return code;
    }

    pJoin->execInfo.buildBlkNum++;
    pJoin->execInfo.buildBlkRows += pBlock->info.rows;

    code = hJoinAddBlockRowsToHash(pBlock, pJoin);
    if (code) {
      return code;
    }
  }

  if (pJoin->countRowOnly) {
    hJoinUpdateHashMemPeak(pJoin);
  }

  int64_t buildKeys = pJoin->tsSetMode ? pJoin->tsSlotUsed : tSimpleHashGetSize(pJoin->pKeyHash);
  if (IS_INNER_NONE_JOIN(pJoin->joinType, pJoin->subType) && buildKeys <= 0) {
    hJoinSetDone(pOperator);
    *queryDone = true;
  }
  
  //qTrace("build table rows:%" PRId64, hJoinGetRowsNumOfKeyHash(pJoin->pKeyHash));

  return TSDB_CODE_SUCCESS;
}

int32_t hFullJoinBuildHash(struct SOperatorInfo* pOperator, bool* queryDone) {
  return hJoinBuildHash(pOperator, queryDone);
}

static void hJoinReleaseHashMemory(SHJoinOperatorInfo* pJoin) {
  hJoinDestroyKeyHash(pJoin);
  hJoinTsSetRelease(pJoin);
  taosArrayDestroyEx(pJoin->pRowBufs, hJoinFreeBufPage);
  pJoin->pRowBufs = NULL;
  pJoin->hashOwnedBytes = 0;
}

static int32_t hJoinInitCurrentGroupHash(SHJoinOperatorInfo* pJoin) {
  if (pJoin->pKeyHash != NULL || pJoin->pRowBufs != NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  pJoin->pKeyHash = hJoinCreateKeyHash(pJoin, 0);
  if (pJoin->pKeyHash == NULL) {
    return terrno;
  }
  hJoinUpdateHashMemPeak(pJoin);

  int32_t code = hJoinInitBufPages(pJoin);
  if (code != TSDB_CODE_SUCCESS) {
    hJoinReleaseHashMemory(pJoin);
  }
  return code;
}

static int32_t hJoinBuildCurrentGroup(SOperatorInfo* pOperator, bool* pBuildComplete) {
  SHJoinOperatorInfo* pJoin = pOperator->info;
  *pBuildComplete = false;
  while (!pJoin->buildEogSeen) {
    SSDataBlock* pBlock = getNextBlockFromDownstream(pOperator, pJoin->pBuild->downStreamIdx);
    if (pBlock == NULL) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }

    HJ_ERR_RET(hJoinBindMultiGroupBlock(pJoin->pBuild, pBlock, pJoin->currentBaseGId));
    pJoin->execInfo.buildBlkNum++;
    pJoin->execInfo.buildBlkRows += pBlock->info.rows;
    if (qIsMultiGroupEogBlock(pBlock)) {
      pJoin->buildEogSeen = true;
      *pBuildComplete = true;
      return TSDB_CODE_SUCCESS;
    }
    if (pBlock->info.rows <= 0) {
      continue;
    }

    if (pJoin->pKeyHash == NULL) {
      HJ_ERR_RET(hJoinInitCurrentGroupHash(pJoin));
    }
    HJ_ERR_RET(hJoinAddBlockRowsToHash(pBlock, pJoin));
  }

  return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
}

static int32_t hJoinPrepareStart(struct SOperatorInfo* pOperator, SSDataBlock* pBlock) {
  SHJoinOperatorInfo* pJoin = pOperator->info;
  SHJoinTableCtx* pProbe = pJoin->pProbe;
  int32_t startIdx = 0, endIdx = pBlock->info.rows - 1;
  if (!hJoinGetMatchRows(pJoin, pProbe, pBlock, &startIdx, &endIdx)) {
    if (!IS_INNER_NONE_JOIN(pJoin->joinType, pJoin->subType)) {
      pJoin->ctx.probeEndIdx = -1;
      pJoin->ctx.probePostIdx = 0;
      pJoin->ctx.pProbeData = pBlock;
      pJoin->ctx.rowRemains = true;
      pJoin->ctx.probePhase = E_JOIN_PHASE_POST;
      
      HJ_ERR_RET((*pJoin->joinFp)(pOperator));
    }
    
    return TSDB_CODE_SUCCESS;
  }

  HJ_ERR_RET(hJoinLaunchPrimExpr(pBlock, pProbe, startIdx, endIdx));
  HJ_ERR_RET(hJoinLaunchKeyExprs(pBlock, pProbe));

  int32_t code = hJoinSetKeyColsData(pBlock, pProbe);
  if (code) {
    return code;
  }
  code = hJoinSetValColsData(pBlock, pProbe);
  if (code) {
    return code;
  }

  pJoin->ctx.probeStartIdx = startIdx;
  pJoin->ctx.probeEndIdx = endIdx;
  pJoin->ctx.pBuildRow = NULL;
  pJoin->ctx.pProbeData = pBlock;
  pJoin->ctx.rowRemains = true;
  pJoin->ctx.probePreIdx = 0;
  pJoin->ctx.probePostIdx = endIdx + 1;

  if (!IS_INNER_NONE_JOIN(pJoin->joinType, pJoin->subType) && startIdx > 0) {
    pJoin->ctx.probePhase = E_JOIN_PHASE_PRE;
  } else {
    pJoin->ctx.probePhase = E_JOIN_PHASE_CUR;
  }

  HJ_ERR_RET((*pJoin->joinFp)(pOperator));

  return TSDB_CODE_SUCCESS;
}

void hJoinSetDone(struct SOperatorInfo* pOperator) {
  setOperatorCompleted(pOperator);

  SHJoinOperatorInfo* pInfo = pOperator->info;
  hJoinDestroyKeyHash(pInfo);
  hJoinTsSetRelease(pInfo);
  hJoinFreeUnmatchedBuildRows(pInfo);

  qDebug("hash Join done");
}

static bool hJoinBlockIdEqual(const SBlockID* pLeft, const SBlockID* pRight) {
  return pLeft->uid == pRight->uid && pLeft->blockId == pRight->blockId && pLeft->groupId == pRight->groupId &&
         pLeft->baseGId == pRight->baseGId;
}

static bool hJoinHasCurrentGroupState(const SHJoinOperatorInfo* pJoin) {
  return pJoin->finBlk->info.rows > 0 || (pJoin->midBlk != NULL && pJoin->midBlk->info.rows > 0) ||
         pJoin->ctx.rowRemains || pJoin->ctx.midRemains || pJoin->ctx.pBuildRow != NULL || pJoin->pPendingProbe != NULL;
}

static int32_t hJoinReplaceLineage(SArray* pDest, SArray* pSource) {
  taosArrayClear(pDest);
  int32_t size = taosArrayGetSize(pSource);
  if (size > 0 && taosArrayAddBatch(pDest, TARRAY_DATA(pSource), size) == NULL) {
    taosArrayClear(pDest);
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinRebuildLineageByFilter(SHJoinOperatorInfo* pJoin, int32_t rowsBefore,
                                           const SColumnInfoData* pFilterResult) {
  if (pJoin->pOutputWinIdx == NULL || pFilterResult == NULL || rowsBefore <= 0) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  HJ_ERR_RET(hJoinValidateLineage(pJoin->pOutputWinIdx, rowsBefore));

  SArray* pRebuilt = taosArrayInit(taosArrayGetSize(pJoin->pOutputWinIdx), sizeof(int64_t));
  if (pRebuilt == NULL) {
    return terrno;
  }

  int32_t       code = TSDB_CODE_SUCCESS;
  int32_t       outputRow = 0;
  const int8_t* pIndicator = (const int8_t*)pFilterResult->pData;
  int32_t       segmentCount = taosArrayGetSize(pJoin->pOutputWinIdx);
  for (int32_t i = 0; i < segmentCount && code == TSDB_CODE_SUCCESS; ++i) {
    int64_t* pCurrent = taosArrayGet(pJoin->pOutputWinIdx, i);
    int32_t  winOutIdx = 0;
    int32_t  rowStartIdx = 0;
    hJoinDecodeLineageSegment(pCurrent, &winOutIdx, &rowStartIdx);
    int32_t rowEndIdx = rowsBefore;
    if (i + 1 < segmentCount) {
      int64_t* pNext = taosArrayGet(pJoin->pOutputWinIdx, i + 1);
      int32_t  nextWinOutIdx = 0;
      hJoinDecodeLineageSegment(pNext, &nextWinOutIdx, &rowEndIdx);
    }
    for (int32_t row = rowStartIdx; row < rowEndIdx; ++row) {
      if (pIndicator[row]) {
        code = hJoinAppendLineageSegment(pRebuilt, winOutIdx, outputRow++);
        if (code != TSDB_CODE_SUCCESS) {
          break;
        }
      }
    }
  }

  if (code == TSDB_CODE_SUCCESS) {
    code = hJoinReplaceLineage(pJoin->pOutputWinIdx, pRebuilt);
  }
  taosArrayDestroy(pRebuilt);
  return code;
}

static int32_t hJoinPublishLineage(SOperatorInfo* pOperator, int32_t rows) {
  SHJoinOperatorInfo*     pJoin = pOperator->info;
  SStreamRuntimeFuncInfo* pRuntime = GET_STM_RTINFO(pOperator->pTaskInfo);
  if (pRuntime == NULL || pJoin->pOutputWinIdx == NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  HJ_ERR_RET(hJoinValidateLineage(pJoin->pOutputWinIdx, rows));
  pRuntime->pStreamBlkWinIdx = pJoin->pOutputWinIdx;
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinFinalizeMultiGroupBlock(SOperatorInfo* pOperator, bool* pHasOutput) {
  SHJoinOperatorInfo* pJoin = pOperator->info;
  SColumnInfoData*    pFilterResult = NULL;
  int32_t             code = TSDB_CODE_SUCCESS;
  *pHasOutput = false;
  if (pJoin->finBlk->info.rows > 0 && pJoin->pFinFilter != NULL) {
    int32_t rowsBefore = pJoin->finBlk->info.rows;
    code = doFilterWithTaskCorrelation(pJoin->finBlk, pJoin->pFinFilter, NULL, &pFilterResult,
                                       pOperator->pTaskInfo);
    if (code == TSDB_CODE_SUCCESS && pJoin->finBlk->info.rows < rowsBefore) {
      code = hJoinRebuildLineageByFilter(pJoin, rowsBefore, pFilterResult);
    }
    colDataDestroy(pFilterResult);
    taosMemoryFree(pFilterResult);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  if (pJoin->finBlk->info.rows > 0) {
    if (!pJoin->probeIdSet || pJoin->probeId.baseGId != pJoin->currentBaseGId) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    pJoin->finBlk->info.id = pJoin->probeId;
    pJoin->finBlk->info.id.blockId = pJoin->outBlkId;
    pJoin->finBlk->info.dataLoad = 1;
    HJ_ERR_RET(hJoinPublishLineage(pOperator, pJoin->finBlk->info.rows));
    *pHasOutput = true;
  } else if (pJoin->pOutputWinIdx != NULL) {
    taosArrayClear(pJoin->pOutputWinIdx);
  }
  return TSDB_CODE_SUCCESS;
}

static void hJoinReleaseCompletedPendingProbe(SHJoinOperatorInfo* pJoin) {
  if (pJoin->pPendingProbe != NULL && pJoin->ctx.pProbeData == pJoin->pPendingProbe && !pJoin->ctx.rowRemains &&
      pJoin->ctx.pBuildRow == NULL) {
    blockDataDestroy(pJoin->pPendingProbe);
    pJoin->pPendingProbe = NULL;
    pJoin->ctx.pProbeData = NULL;
  }
}

static int32_t hJoinDrainMultiGroupRemains(SOperatorInfo* pOperator, bool* pHasOutput) {
  SHJoinOperatorInfo* pJoin = pOperator->info;
  *pHasOutput = false;
  while (pJoin->ctx.rowRemains || pJoin->ctx.pBuildRow != NULL) {
    HJ_ERR_RET((*pJoin->joinFp)(pOperator));
    if (!hJoinBlkReachThreshold(pJoin, pJoin->finBlk->info.rows)) {
      continue;
    }

    HJ_ERR_RET(hJoinFinalizeMultiGroupBlock(pOperator, pHasOutput));
    if (*pHasOutput) {
      return TSDB_CODE_SUCCESS;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinFinishCurrentGroup(SHJoinOperatorInfo* pJoin) {
  if (!pJoin->buildEogSeen || !pJoin->probeEogSeen || hJoinHasCurrentGroupState(pJoin)) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  HJ_ERR_RET(hJoinEnsureLineageArray(&pJoin->pOutputWinIdx));
  HJ_ERR_RET(qSetMultiGroupEogBlock(pJoin->finBlk, pJoin->currentBaseGId));
  taosArrayClear(pJoin->pOutputWinIdx);
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinValidateChildrenExhausted(SOperatorInfo* pOperator) {
  SHJoinOperatorInfo* pJoin = pOperator->info;
  if (getNextBlockFromDownstream(pOperator, pJoin->pBuild->downStreamIdx) != NULL ||
      getNextBlockFromDownstream(pOperator, pJoin->pProbe->downStreamIdx) != NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  return TSDB_CODE_SUCCESS;
}

static void hJoinReleaseCurrentGroup(SHJoinOperatorInfo* pJoin) {
  int64_t limit = pJoin->ctx.limit;
  streamJoinFilterDestroy(&pJoin->pStreamFilter);
  pJoin->streamFilterFallback = STREAM_JOIN_FILTER_NO_FALLBACK;
  hJoinReleaseHashMemory(pJoin);
  hJoinFreeUnmatchedBuildRows(pJoin);
  blockDataDestroy(pJoin->pPendingProbe);
  pJoin->pPendingProbe = NULL;
  pJoin->ctx = (SHJoinCtx){0};
  pJoin->ctx.limit = limit;
  pJoin->buildNullRowCount = 0;
  blockDataCleanup(pJoin->midBlk);
  taosArrayDestroy(pJoin->pProbeWinIdx);
  pJoin->pProbeWinIdx = NULL;
  if (pJoin->pOutputWinIdx != NULL) {
    taosArrayClear(pJoin->pOutputWinIdx);
  }
  pJoin->keyHashBuilt = false;
  pJoin->probeId = (SBlockID){0};
  pJoin->probeIdSet = false;
  pJoin->pBuild->baseGId = 0;
  pJoin->pProbe->baseGId = 0;
  pJoin->currentBaseGId = 0;
  pJoin->buildEogSeen = false;
  pJoin->probeEogSeen = false;
}

static int32_t hJoinResolveCurrentGroup(SOperatorInfo* pOperator) {
  SHJoinOperatorInfo*     pJoin = pOperator->info;
  SStreamRuntimeFuncInfo* pRuntime = GET_STM_RTINFO(pOperator->pTaskInfo);
  if (pRuntime == NULL || !pRuntime->isMultiGroupCalc || pRuntime->pGroupCalcOrder == NULL ||
      taosArrayGetSize(pRuntime->pGroupCalcOrder) <= 0 || pJoin->groupOrderIdx < 0 ||
      pJoin->groupOrderIdx >= taosArrayGetSize(pRuntime->pGroupCalcOrder)) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  uint64_t* pGid = taosArrayGet(pRuntime->pGroupCalcOrder, pJoin->groupOrderIdx);
  if (pGid == NULL || *pGid == 0) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  pJoin->currentBaseGId = *pGid;
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinMultiGroupMainProcess(SOperatorInfo* pOperator, SSDataBlock** pResBlock) {
  SHJoinOperatorInfo* pJoin = pOperator->info;
  SExecTaskInfo*      pTaskInfo = pOperator->pTaskInfo;
  SSDataBlock*        pRes = pJoin->finBlk;
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  bool                hasOutput = false;

  QRY_PARAM_CHECK(pResBlock);
  *pResBlock = NULL;
  if (pJoin->multiGroupPhase == HJOIN_MULTI_GROUP_DONE || pOperator->status == OP_EXEC_DONE) {
    pRes->info.rows = 0;
    return TSDB_CODE_SUCCESS;
  }

  SStreamRuntimeFuncInfo* pRuntime = GET_STM_RTINFO(pOperator->pTaskInfo);
  if (pRuntime == NULL || !pRuntime->isMultiGroupCalc || pRuntime->pGroupCalcOrder == NULL ||
      taosArrayGetSize(pRuntime->pGroupCalcOrder) <= 0) {
    code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    QUERY_CHECK_CODE(code, lino, _end);
  }

  blockDataCleanup(pRes);
  if (pJoin->pOutputWinIdx != NULL) {
    taosArrayClear(pJoin->pOutputWinIdx);
  }
  code = hJoinDrainMultiGroupRemains(pOperator, &hasOutput);
  QUERY_CHECK_CODE(code, lino, _end);
  hJoinReleaseCompletedPendingProbe(pJoin);
  if (hasOutput) {
    *pResBlock = pRes;
    return TSDB_CODE_SUCCESS;
  }

  while (true) {
    switch (pJoin->multiGroupPhase) {
      case HJOIN_MULTI_GROUP_BUILD: {
        if (pJoin->currentBaseGId == 0) {
          code = hJoinResolveCurrentGroup(pOperator);
          QUERY_CHECK_CODE(code, lino, _end);
          code = hJoinBeginStreamFilterGroup(pOperator);
          QUERY_CHECK_CODE(code, lino, _end);
        }
        bool buildComplete = false;
        code = hJoinBuildCurrentGroup(pOperator, &buildComplete);
        QUERY_CHECK_CODE(code, lino, _end);
        if (!buildComplete) {
          code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
          QUERY_CHECK_CODE(code, lino, _end);
        }
        code = hJoinInstallStreamFilter(pOperator);
        QUERY_CHECK_CODE(code, lino, _end);
        pJoin->multiGroupPhase = HJOIN_MULTI_GROUP_PROBE;
        continue;
      }
      case HJOIN_MULTI_GROUP_PROBE: {
        bool         pending = pJoin->pPendingProbe != NULL;
        SSDataBlock* pBlock =
            pending ? pJoin->pPendingProbe : getNextBlockFromDownstream(pOperator, pJoin->pProbe->downStreamIdx);
        if (pBlock == NULL) {
          code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
          QUERY_CHECK_CODE(code, lino, _end);
        }

        if (!pending) {
          pJoin->execInfo.probeBlkNum++;
          pJoin->execInfo.probeBlkRows += pBlock->info.rows;
        }
        code = hJoinBindMultiGroupBlock(pJoin->pProbe, pBlock, pJoin->currentBaseGId);
        QUERY_CHECK_CODE(code, lino, _end);
        if (qIsMultiGroupEogBlock(pBlock)) {
          if (pending || pJoin->probeEogSeen) {
            code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
            QUERY_CHECK_CODE(code, lino, _end);
          }
          pJoin->probeEogSeen = true;
          pJoin->multiGroupPhase = HJOIN_MULTI_GROUP_EMIT_EOG;
          code = hJoinFinalizeMultiGroupBlock(pOperator, &hasOutput);
          QUERY_CHECK_CODE(code, lino, _end);
          if (hasOutput) {
            *pResBlock = pRes;
            return TSDB_CODE_SUCCESS;
          }
          continue;
        }
        if (pBlock->info.rows <= 0) {
          if (pending) {
            blockDataDestroy(pJoin->pPendingProbe);
            pJoin->pPendingProbe = NULL;
          }
          continue;
        }

        if (!pending) {
          code = hJoinSnapshotProbeLineage(pJoin, pRuntime->pStreamBlkWinIdx, pBlock->info.rows);
          QUERY_CHECK_CODE(code, lino, _end);
        }
        if (pJoin->probeIdSet && !hJoinBlockIdEqual(&pJoin->probeId, &pBlock->info.id) && pRes->info.rows > 0) {
          if (pending) {
            code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
            QUERY_CHECK_CODE(code, lino, _end);
          }
          code = blockDataExtractBlock(pBlock, 0, pBlock->info.rows, &pJoin->pPendingProbe);
          QUERY_CHECK_CODE(code, lino, _end);
          code = hJoinFinalizeMultiGroupBlock(pOperator, &hasOutput);
          QUERY_CHECK_CODE(code, lino, _end);
          if (hasOutput) {
            *pResBlock = pRes;
            return TSDB_CODE_SUCCESS;
          }
          continue;
        }

        pJoin->probeId = pBlock->info.id;
        pJoin->probeIdSet = true;
        if (pJoin->pKeyHash == NULL) {
          if (pending) {
            blockDataDestroy(pJoin->pPendingProbe);
            pJoin->pPendingProbe = NULL;
          }
          continue;
        }

        code = hJoinPrepareStart(pOperator, pBlock);
        QUERY_CHECK_CODE(code, lino, _end);
        if (hJoinBlkReachThreshold(pJoin, pRes->info.rows)) {
          code = hJoinFinalizeMultiGroupBlock(pOperator, &hasOutput);
          QUERY_CHECK_CODE(code, lino, _end);
          if (hasOutput) {
            hJoinReleaseCompletedPendingProbe(pJoin);
            *pResBlock = pRes;
            return TSDB_CODE_SUCCESS;
          }
        }

        code = hJoinDrainMultiGroupRemains(pOperator, &hasOutput);
        QUERY_CHECK_CODE(code, lino, _end);
        hJoinReleaseCompletedPendingProbe(pJoin);
        if (hasOutput) {
          *pResBlock = pRes;
          return TSDB_CODE_SUCCESS;
        }
        continue;
      }
      case HJOIN_MULTI_GROUP_EMIT_EOG: {
        bool finalGroup = pJoin->groupOrderIdx + 1 >= taosArrayGetSize(pRuntime->pGroupCalcOrder);
        if (finalGroup) {
          code = hJoinValidateChildrenExhausted(pOperator);
          QUERY_CHECK_CODE(code, lino, _end);
        }
        code = hJoinFinishCurrentGroup(pJoin);
        QUERY_CHECK_CODE(code, lino, _end);
        hJoinReleaseCurrentGroup(pJoin);
        ++pJoin->groupOrderIdx;
        if (finalGroup) {
          pJoin->multiGroupPhase = HJOIN_MULTI_GROUP_DONE;
          setOperatorCompleted(pOperator);
        } else {
          pJoin->multiGroupPhase = HJOIN_MULTI_GROUP_BUILD;
        }
        code = hJoinPublishLineage(pOperator, 0);
        QUERY_CHECK_CODE(code, lino, _end);
        *pResBlock = pRes;
        return TSDB_CODE_SUCCESS;
      }
      case HJOIN_MULTI_GROUP_DONE:
        return TSDB_CODE_SUCCESS;
      default:
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        QUERY_CHECK_CODE(code, lino, _end);
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return code;
}

static int32_t hJoinSingleGroupMainProcess(struct SOperatorInfo* pOperator, SSDataBlock** pResBlock) {
  SHJoinOperatorInfo* pJoin = pOperator->info;
  SExecTaskInfo*      pTaskInfo = pOperator->pTaskInfo;
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  SSDataBlock*        pRes = pJoin->finBlk;

  QRY_PARAM_CHECK(pResBlock);
  *pResBlock = NULL;

  if (isTaskKilled(pTaskInfo)) {
    code = pTaskInfo->code;
    QUERY_CHECK_CODE(code, lino, _end);
  }

  if (pOperator->status == OP_EXEC_DONE) {
    pRes->info.rows = 0;
    goto _end;
  }

  if (!pJoin->keyHashBuilt) {
    pJoin->keyHashBuilt = true;

    bool queryDone = false;
    code = pJoin->buildFp(pOperator, &queryDone);
    QUERY_CHECK_CODE(code, lino, _end);
    if (queryDone) {
      goto _end;
    }
  }

  blockDataCleanup(pRes);
  if (pJoin->pFinFilter == NULL &&
      pJoin->execInfo.resRows >= pJoin->ctx.limit) {
    hJoinSetDone(pOperator);
    goto _end;
  }

  while (true) {
    if (isTaskKilled(pTaskInfo)) {
      code = pTaskInfo->code;
      QUERY_CHECK_CODE(code, lino, _end);
    }

    if (pJoin->ctx.rowRemains) {
      code = (*pJoin->joinFp)(pOperator);
      QUERY_CHECK_CODE(code, lino, _end);
    } else {
      SSDataBlock* pBlock = NULL;
      code = hJoinGetNextDownstreamBlock(pOperator,
                                         pJoin->pProbe->downStreamIdx, &pBlock);
      QUERY_CHECK_CODE(code, lino, _end);
      if (pBlock != NULL) {
        pJoin->execInfo.probeBlkNum++;
        pJoin->execInfo.probeBlkRows += pBlock->info.rows;
        code = hJoinPrepareStart(pOperator, pBlock);
        QUERY_CHECK_CODE(code, lino, _end);
        if (!hJoinBlkReachThreshold(pJoin, pRes->info.rows)) {
          continue;
        }
      } else {
        bool needBreak = false;
        bool needContinue = false;
        if (pJoin->probeEndFp != NULL) {
          code = pJoin->probeEndFp(pJoin, &needBreak, &needContinue);
          QUERY_CHECK_CODE(code, lino, _end);
        }
        if (needContinue) {
          continue;
        }
        if (!needBreak) {
          hJoinSetDone(pOperator);
        }
      }
    }

    if (pRes->info.rows > 0 && pJoin->pFinFilter != NULL) {
      code = doFilterWithTaskCorrelation(pRes, pJoin->pFinFilter, NULL, NULL,
                                         pTaskInfo);
      QUERY_CHECK_CODE(code, lino, _end);
    }

    if (pRes->info.rows > 0 || pOperator->status == OP_EXEC_DONE) {
      break;
    }
  }

_end:
  if (code == TSDB_CODE_SUCCESS && pRes->info.rows > 0) {
    code = hJoinUpdateResTsWindow(pJoin, pRes);
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  if (pRes->info.rows > 0) {
    *pResBlock = pRes;
    qDebug("%s %s output %" PRId64 " rows final res", GET_TASKID(pTaskInfo), __func__, pRes->info.rows);
  }

  return code;
}

static int32_t hJoinEmitCountBlock(SHJoinOperatorInfo* pJoin, SSDataBlock** ppRes) {
  SSDataBlock* pBlk = pJoin->pCountBlk;
  if (NULL == pBlk) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  int32_t      numCols = taosArrayGetSize(pBlk->pDataBlock);
  if (pJoin->countSlotId < 0 || pJoin->countSlotId >= numCols) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  blockDataCleanup(pBlk);
  for (int32_t i = 0; i < numCols; ++i) {
    SColumnInfoData* pCol = taosArrayGet(pBlk->pDataBlock, i);
    colDataSetNItemsNull(pCol, 0, 1);
  }

  SColumnInfoData* pCnt = taosArrayGet(pBlk->pDataBlock, pJoin->countSlotId);
  int64_t          cnt = pJoin->countRows;
  HJ_ERR_RET(colDataSetVal(pCnt, 0, (const char*)&cnt, false));

  pBlk->info.rows = 1;
  pBlk->info.id.blockId = pJoin->outBlkId;
  pBlk->info.dataLoad = 1;
  *ppRes = pBlk;
  return TSDB_CODE_SUCCESS;
}

/*
 * Count-only variant of the single-group process: run the ordinary build/probe/join state
 * machine, but count every block the join would have returned instead of handing it out.
 * When no filter is present the strategies count matched groups directly (countRowOnly), so
 * finBlk only accumulates one row per unmatched probe/build row; otherwise finBlk holds the
 * process rows the pre/post filters need, and is cleared right after they are counted.
 */
static int32_t hJoinCountOnlyMainProcess(struct SOperatorInfo* pOperator, SSDataBlock** pResBlock) {
  SHJoinOperatorInfo* pJoin = pOperator->info;
  SExecTaskInfo*      pTaskInfo = pOperator->pTaskInfo;
  SSDataBlock*        pRes = pJoin->finBlk;
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;

  QRY_PARAM_CHECK(pResBlock);
  *pResBlock = NULL;

  if (isTaskKilled(pTaskInfo)) {
    code = pTaskInfo->code;
    QUERY_CHECK_CODE(code, lino, _end);
  }
  if (pOperator->status == OP_EXEC_DONE) {
    pRes->info.rows = 0;
    goto _end;
  }

  if (!pJoin->keyHashBuilt) {
    pJoin->keyHashBuilt = true;
    bool queryDone = false;
    code = pJoin->buildFp(pOperator, &queryDone);
    QUERY_CHECK_CODE(code, lino, _end);
    if (queryDone) {
      code = hJoinEmitCountBlock(pJoin, pResBlock);
      QUERY_CHECK_CODE(code, lino, _end);
      goto _end;
    }
  }

  while (true) {
    if (isTaskKilled(pTaskInfo)) {
      code = pTaskInfo->code;
      QUERY_CHECK_CODE(code, lino, _end);
    }

    if (pJoin->ctx.rowRemains) {
      code = (*pJoin->joinFp)(pOperator);
      QUERY_CHECK_CODE(code, lino, _end);
    } else {
      SSDataBlock* pBlock = NULL;
      code = hJoinGetNextDownstreamBlock(pOperator, pJoin->pProbe->downStreamIdx, &pBlock);
      QUERY_CHECK_CODE(code, lino, _end);
      if (pBlock != NULL) {
        pJoin->execInfo.probeBlkNum++;
        pJoin->execInfo.probeBlkRows += pBlock->info.rows;
        code = hJoinPrepareStart(pOperator, pBlock);
        QUERY_CHECK_CODE(code, lino, _end);
        if (!hJoinBlkReachThreshold(pJoin, pRes->info.rows)) {
          continue;
        }
      } else {
        bool needBreak = false;
        bool needContinue = false;
        if (pJoin->probeEndFp != NULL) {
          code = pJoin->probeEndFp(pJoin, &needBreak, &needContinue);
          QUERY_CHECK_CODE(code, lino, _end);
        }
        if (needContinue) {
          continue;
        }
        if (!needBreak) {
          hJoinSetDone(pOperator);
        }
      }
    }

    if (pRes->info.rows > 0 && pJoin->pFinFilter != NULL) {
      code = doFilterWithTaskCorrelation(pRes, pJoin->pFinFilter, NULL, NULL, pTaskInfo);
      QUERY_CHECK_CODE(code, lino, _end);
    }
    pJoin->countRows += pRes->info.rows;
    blockDataCleanup(pRes);

    if (pOperator->status == OP_EXEC_DONE) {
      break;
    }
  }

  code = hJoinEmitCountBlock(pJoin, pResBlock);
  QUERY_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return code;
}

/*
 * Count a probe block against the primary-ts set. Mirrors the no-filter count strategies:
 * INNER/SEMI count in-range hits; ANTI counts every row without a hit (out-of-range rows are
 * unmatched); LEFT OUTER and FULL count every probe row once because the set carries
 * multiplicity one.
 */
static int32_t hJoinTsSetCountProbeBlock(SHJoinOperatorInfo* pJoin, SSDataBlock* pBlock) {
  int32_t rows = (int32_t)pBlock->info.rows;
  if (rows <= 0) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t startIdx = 0;
  int32_t endIdx = rows - 1;
  bool    hasRange = hJoinGetMatchRows(pJoin, pJoin->pProbe, pBlock, &startIdx, &endIdx);

  EJoinType jt = pJoin->joinType;
  bool inner = (JOIN_TYPE_INNER == jt);
  bool semi = (JOIN_TYPE_LEFT == jt && JOIN_STYPE_SEMI == pJoin->subType);
  bool anti = (JOIN_TYPE_LEFT == jt && JOIN_STYPE_ANTI == pJoin->subType);
  bool keepAll = (JOIN_TYPE_LEFT == jt && JOIN_STYPE_OUTER == pJoin->subType) || JOIN_TYPE_FULL == jt;
  bool mark = (JOIN_TYPE_FULL == jt);

  int64_t hits = 0;
  if (hasRange) {
    for (int32_t i = startIdx; i <= endIdx; ++i) {
      bool    nullKey = false;
      int64_t ts = 0;
      HJ_ERR_RET(hJoinTsSetRowKey(pJoin->pProbe, i, &nullKey, &ts));
      if (nullKey) {
        continue;
      }
      hits += hJoinTsSetProbe(pJoin, ts, mark);
    }
  }

  if (inner || semi) {
    pJoin->countRows += hits;
  } else if (anti) {
    pJoin->countRows += (int64_t)rows - hits;
  } else if (keepAll) {
    pJoin->countRows += rows;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t hJoinTsSetMainProcess(struct SOperatorInfo* pOperator, SSDataBlock** pResBlock) {
  SHJoinOperatorInfo* pJoin = pOperator->info;
  SExecTaskInfo*      pTaskInfo = pOperator->pTaskInfo;
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;

  QRY_PARAM_CHECK(pResBlock);
  *pResBlock = NULL;

  if (isTaskKilled(pTaskInfo)) {
    code = pTaskInfo->code;
    QUERY_CHECK_CODE(code, lino, _end);
  }
  if (pOperator->status == OP_EXEC_DONE) {
    goto _end;
  }

  if (!pJoin->keyHashBuilt) {
    pJoin->keyHashBuilt = true;
    bool queryDone = false;
    code = pJoin->buildFp(pOperator, &queryDone);
    QUERY_CHECK_CODE(code, lino, _end);
    if (queryDone) {
      code = hJoinEmitCountBlock(pJoin, pResBlock);
      QUERY_CHECK_CODE(code, lino, _end);
      goto _end;
    }
  }

  while (true) {
    if (isTaskKilled(pTaskInfo)) {
      code = pTaskInfo->code;
      QUERY_CHECK_CODE(code, lino, _end);
    }

    SSDataBlock* pBlock = NULL;
    code = hJoinGetNextDownstreamBlock(pOperator, pJoin->pProbe->downStreamIdx, &pBlock);
    QUERY_CHECK_CODE(code, lino, _end);
    if (NULL == pBlock) {
      break;
    }

    pJoin->execInfo.probeBlkNum++;
    pJoin->execInfo.probeBlkRows += pBlock->info.rows;
    code = hJoinSetKeyColsData(pBlock, pJoin->pProbe);
    QUERY_CHECK_CODE(code, lino, _end);
    code = hJoinTsSetCountProbeBlock(pJoin, pBlock);
    QUERY_CHECK_CODE(code, lino, _end);
  }

  if (JOIN_TYPE_FULL == pJoin->joinType && !pJoin->ctx.buildNMatchDone) {
    pJoin->ctx.buildNMatchDone = true;
    // Each build key has multiplicity one: unmatched = inserted - matched distinct keys.
    pJoin->countRows += pJoin->tsBuildRows - hJoinTsSetMatchedCount(pJoin);
    pJoin->countRows += pJoin->buildNullRowCount;
  }

  hJoinSetDone(pOperator);
  code = hJoinEmitCountBlock(pJoin, pResBlock);
  QUERY_CHECK_CODE(code, lino, _end);

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    pTaskInfo->code = code;
    T_LONG_JMP(pTaskInfo->env, code);
  }
  return code;
}

static int32_t hJoinMainProcess(struct SOperatorInfo* pOperator, SSDataBlock** pResBlock) {
  SHJoinOperatorInfo* pJoin = pOperator->info;
  SStreamRuntimeFuncInfo* pRuntime = pOperator->pTaskInfo == NULL ? NULL : GET_STM_RTINFO(pOperator->pTaskInfo);
  bool                    runtimeMultiGroup = pRuntime != NULL && pRuntime->isMultiGroupCalc;
  if (pJoin->multiGroupJoin != runtimeMultiGroup) {
    pOperator->pTaskInfo->code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (pJoin->multiGroupJoin && runtimeMultiGroup) {
    return hJoinMultiGroupMainProcess(pOperator, pResBlock);
  }
  if (pJoin->countOnly) {
    if (pJoin->tsSetMode) {
      return hJoinTsSetMainProcess(pOperator, pResBlock);
    }
    return hJoinCountOnlyMainProcess(pOperator, pResBlock);
  }
  return hJoinSingleGroupMainProcess(pOperator, pResBlock);
}

static void destroyHashJoinOperator(void* param) {
  SHJoinOperatorInfo* pJoinOperator = (SHJoinOperatorInfo*)param;
  qDebug("hashJoin exec info, buildBlk:%" PRId64 ", buildRows:%" PRId64 ", probeBlk:%" PRId64 ", probeRows:%" PRId64
         ", resRows:%" PRId64 ", hashMemPeakBytes:%" PRIu64,
         pJoinOperator->execInfo.buildBlkNum, pJoinOperator->execInfo.buildBlkRows, pJoinOperator->execInfo.probeBlkNum,
         pJoinOperator->execInfo.probeBlkRows, pJoinOperator->execInfo.resRows,
         pJoinOperator->execInfo.hashMemPeakBytes);

  streamJoinFilterDestroy(&pJoinOperator->pStreamFilter);
  streamJoinFilterSpecClear(&pJoinOperator->streamFilterSpec);
  hJoinReleaseHashMemory(pJoinOperator);
  hJoinFreeUnmatchedBuildRows(pJoinOperator);

  hJoinFreeTableInfo(&pJoinOperator->tbs[0]);
  hJoinFreeTableInfo(&pJoinOperator->tbs[1]);
  filterFreeInfo(pJoinOperator->pPreFilter);
  pJoinOperator->pPreFilter = NULL;
  filterFreeInfo(pJoinOperator->pFinFilter);
  pJoinOperator->pFinFilter = NULL;
  blockDataDestroy(pJoinOperator->pPendingProbe);
  pJoinOperator->pPendingProbe = NULL;
  blockDataDestroy(pJoinOperator->midBlk);
  pJoinOperator->midBlk = NULL;
  blockDataDestroy(pJoinOperator->finBlk);
  pJoinOperator->finBlk = NULL;
  blockDataDestroy(pJoinOperator->pCountBlk);
  pJoinOperator->pCountBlk = NULL;
  taosMemoryFreeClear(pJoinOperator->pResColMap);
  taosArrayDestroy(pJoinOperator->pProbeWinIdx);
  pJoinOperator->pProbeWinIdx = NULL;
  taosArrayDestroy(pJoinOperator->pOutputWinIdx);
  pJoinOperator->pOutputWinIdx = NULL;

  taosMemoryFreeClear(param);
}

int32_t hJoinHandleConds(SHJoinOperatorInfo* pJoin, SHashJoinPhysiNode* pJoinNode, SExecTaskInfo* pTaskInfo) {
  switch (pJoin->joinType) {
    case JOIN_TYPE_INNER: {
      SNode* pCond = NULL;
      if (pJoinNode->pFullOnCond != NULL) {
        if (pJoinNode->node.pConditions != NULL) {
          HJ_ERR_RET(mergeJoinConds(&pJoinNode->pFullOnCond, &pJoinNode->node.pConditions));
        }
        pCond = pJoinNode->pFullOnCond;
      } else if (pJoinNode->node.pConditions != NULL) {
        pCond = pJoinNode->node.pConditions;
      }

      HJ_ERR_RET(filterInitFromNode(pCond, &pJoin->pFinFilter, 0, pTaskInfo->pStreamRuntimeInfo));
      filterSetExecContext(pJoin->pFinFilter, pTaskInfo, isTaskKilled);
      break;
    }
    case JOIN_TYPE_LEFT:
    case JOIN_TYPE_RIGHT:
    case JOIN_TYPE_FULL:
      if (pJoinNode->pFullOnCond != NULL) {
        HJ_ERR_RET(filterInitFromNode(pJoinNode->pFullOnCond, &pJoin->pPreFilter, 0,
                                      pTaskInfo->pStreamRuntimeInfo));
        filterSetExecContext(pJoin->pPreFilter, pTaskInfo, isTaskKilled);
      }
      if (pJoinNode->node.pConditions != NULL) {
        HJ_ERR_RET(filterInitFromNode(pJoinNode->node.pConditions, &pJoin->pFinFilter, 0,
                                      pTaskInfo->pStreamRuntimeInfo));
        filterSetExecContext(pJoin->pFinFilter, pTaskInfo, isTaskKilled);
      }
      break;
    default:
      break;
  }

  return TSDB_CODE_SUCCESS;
}

static uint32_t hJoinGetFinBlkCapacity(SHJoinOperatorInfo* pJoin, SHashJoinPhysiNode* pJoinNode) {
  uint32_t maxRows = TMAX(HJOIN_DEFAULT_BLK_ROWS_NUM, HJOIN_BLK_SIZE_LIMIT/pJoinNode->node.pOutputDataBlockDesc->totalRowSize);
  if (INT64_MAX != pJoin->ctx.limit && NULL == pJoin->pFinFilter) {
    uint32_t limitMaxRows = pJoin->ctx.limit / HJOIN_BLK_THRESHOLD_RATIO + 1;
    return (maxRows > limitMaxRows) ? limitMaxRows : maxRows;
  }

  return maxRows;
}


int32_t hJoinInitResBlocks(SHJoinOperatorInfo* pJoin, SHashJoinPhysiNode* pJoinNode) {
  pJoin->outBlkId = pJoinNode->node.pOutputDataBlockDesc->dataBlockId;
  pJoin->finBlk = createDataBlockFromDescNode(pJoinNode->node.pOutputDataBlockDesc);
  if (NULL == pJoin->finBlk) {
    QRY_ERR_RET(terrno);
  }

  int32_t code = TSDB_CODE_SUCCESS;
  if (pJoin->countRowOnly) {
    // The strategies only add to finBlk->info.rows (no column is written), so the block is a row
    // counter, not a data buffer. Keep a fixed chunk size and skip the column allocations.
    pJoin->finBlk->info.capacity = HJOIN_DEFAULT_BLK_ROWS_NUM;
  } else {
    code = blockDataEnsureCapacity(pJoin->finBlk, hJoinGetFinBlkCapacity(pJoin, pJoinNode));
    if (TSDB_CODE_SUCCESS != code) {
      QRY_ERR_RET(code);
    }
  }
  
  if (NULL != pJoin->pPreFilter) {
    pJoin->midBlk = NULL;
    code = createOneDataBlock(pJoin->finBlk, false, &pJoin->midBlk);
    if (code) {
      QRY_ERR_RET(code);
    }

    code = blockDataEnsureCapacity(pJoin->midBlk, pJoin->finBlk->info.capacity);
    if (TSDB_CODE_SUCCESS != code) {
      QRY_ERR_RET(code);
    }
  }

  pJoin->blkThreshold = pJoin->finBlk->info.capacity * HJOIN_BLK_THRESHOLD_RATIO;
  return TSDB_CODE_SUCCESS;
}

static int32_t resetHashJoinOperState(SOperatorInfo* pOper) {
  SHJoinOperatorInfo* pHjOper = pOper->info;
  SStreamRuntimeFuncInfo* pRuntime = GET_STM_RTINFO(pOper->pTaskInfo);
  int64_t                 limit = pHjOper->ctx.limit;
  streamJoinFilterDestroy(&pHjOper->pStreamFilter);
  streamJoinFilterSpecClear(&pHjOper->streamFilterSpec);
  pHjOper->streamFilterResolved = false;
  pHjOper->streamFilterEligible = false;
  pHjOper->streamFilterFallback = STREAM_JOIN_FILTER_NO_FALLBACK;
  hJoinFreeUnmatchedBuildRows(pHjOper);
  pHjOper->ctx = (SHJoinCtx){0};
  pHjOper->ctx.limit = limit;
  pHjOper->keyHashBuilt = false;
  pOper->status = OP_EXEC_DONE;
  blockDataDestroy(pHjOper->pPendingProbe);
  pHjOper->pPendingProbe = NULL;
  blockDataCleanup(pHjOper->midBlk);
  blockDataCleanup(pHjOper->finBlk);
  pHjOper->countRows = 0;
  pHjOper->buildNullRowCount = 0;
  blockDataCleanup(pHjOper->pCountBlk);
  if (pHjOper->midBlk != NULL) {
    pHjOper->midBlk->info.id = (SBlockID){0};
    pHjOper->midBlk->info.id.blockId = pHjOper->outBlkId;
  }
  pHjOper->finBlk->info.id = (SBlockID){0};
  pHjOper->finBlk->info.id.blockId = pHjOper->outBlkId;

  pHjOper->execInfo = (SHJoinExecInfo){0};
  hJoinFreeKeyColConversions(&pHjOper->tbs[0]);
  hJoinFreeKeyColConversions(&pHjOper->tbs[1]);
  pHjOper->hashOwnedBytes = 0;
  pHjOper->probeId = (SBlockID){0};
  pHjOper->probeIdSet = false;
  pHjOper->pBuild->baseGId = 0;
  pHjOper->pProbe->baseGId = 0;
  pHjOper->multiGroupPhase = HJOIN_MULTI_GROUP_BUILD;
  pHjOper->groupOrderIdx = 0;
  pHjOper->currentBaseGId = 0;
  pHjOper->buildEogSeen = false;
  pHjOper->probeEogSeen = false;

  if (pRuntime != NULL &&
      (pRuntime->pStreamBlkWinIdx == pHjOper->pProbeWinIdx || pRuntime->pStreamBlkWinIdx == pHjOper->pOutputWinIdx)) {
    pRuntime->pStreamBlkWinIdx = NULL;
  }
  taosArrayDestroy(pHjOper->pProbeWinIdx);
  pHjOper->pProbeWinIdx = NULL;
  taosArrayDestroy(pHjOper->pOutputWinIdx);
  pHjOper->pOutputWinIdx = NULL;

  hJoinReleaseHashMemory(pHjOper);

  if (pHjOper->multiGroupJoin) {
    pOper->status = OP_NOT_OPENED;
    return TSDB_CODE_SUCCESS;
  }
  size_t hashCap = pHjOper->pBuild->inputStat.inputRowNum > 0 ? (pHjOper->pBuild->inputStat.inputRowNum * 1.5) : 1024;
  pHjOper->pKeyHash = hJoinCreateKeyHash(pHjOper, hashCap);
  if (pHjOper->pKeyHash == NULL) {
    return terrno;
  }
  if (pHjOper->countOnly) {
    int32_t arenaCode = tSimpleHashEnableArena(pHjOper->pKeyHash, 1 << 20);
    if (TSDB_CODE_SUCCESS != arenaCode) {
      return arenaCode;
    }
  }
  hJoinUpdateHashMemPeak(pHjOper);

  int32_t code = hJoinInitBufPages(pHjOper);
  if (code == TSDB_CODE_SUCCESS) {
    pOper->status = OP_NOT_OPENED;
  }
  return code;
}

int32_t createHashJoinOperatorInfo(SOperatorInfo** pDownstream, int32_t numOfDownstream,
                                           SHashJoinPhysiNode* pJoinNode, SExecTaskInfo* pTaskInfo, SOperatorInfo** pOptrInfo) {
  QRY_PARAM_CHECK(pOptrInfo);

  int32_t             code = TSDB_CODE_SUCCESS;
  SHJoinOperatorInfo* pInfo = taosMemoryCalloc(1, sizeof(SHJoinOperatorInfo));
  SOperatorInfo*      pOperator = taosMemoryCalloc(1, sizeof(SOperatorInfo));
  if (pOperator == NULL || pInfo == NULL) {
    code = terrno;
    goto _return;
  }
  initOperatorCostInfo(pOperator);

  pInfo->tblTimeRange.skey = pJoinNode->timeRange.skey;
  pInfo->tblTimeRange.ekey = pJoinNode->timeRange.ekey;
  pInfo->matchRangeOnly =
      pJoinNode->timeRangeTarget == HASH_JOIN_TIME_RANGE_MATCH_ONLY;
  pInfo->multiGroupJoin = pJoinNode->multiGroupJoin;
  // FULL reconstructs unmatched build rows from the keys in this table.
  pInfo->compactKeys = pTaskInfo->execModel == OPTR_EXEC_MODEL_BATCH &&
                       !pInfo->multiGroupJoin && !pJoinNode->timeRangeTarget &&
                       pJoinNode->joinType != JOIN_TYPE_FULL;
  pInfo->multiGroupPhase = HJOIN_MULTI_GROUP_BUILD;

  pInfo->ctx.limit = (pJoinNode->node.pLimit && ((SLimitNode*)pJoinNode->node.pLimit)->limit)
                         ? ((SLimitNode*)pJoinNode->node.pLimit)->limit->datum.i
                         : INT64_MAX;

  setOperatorInfo(pOperator, "HashJoinOperator", QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN, false, OP_NOT_OPENED, pInfo,
                  pTaskInfo);

  HJ_ERR_JRET(hJoinInitTableInfo(pInfo, pJoinNode, pDownstream, 0, &pJoinNode->inputStat[0], pTaskInfo));
  HJ_ERR_JRET(hJoinInitTableInfo(pInfo, pJoinNode, pDownstream, 1, &pJoinNode->inputStat[1], pTaskInfo));
  hJoinNormalizeTimestampKeyPrecision(&pInfo->tbs[0], &pInfo->tbs[1]);

  hJoinSetBuildAndProbeTable(pInfo, pJoinNode);

  HJ_ERR_JRET(hJoinInitPrimExprCtx(pInfo->pBuild->primExpr, &pInfo->pBuild->primCtx, pInfo->pBuild));
  HJ_ERR_JRET(hJoinInitPrimExprCtx(pInfo->pProbe->primExpr, &pInfo->pProbe->primCtx, pInfo->pProbe));

  HJ_ERR_JRET(hJoinBuildResColsMap(pInfo, pJoinNode));

  if (!pInfo->multiGroupJoin) {
    HJ_ERR_JRET(hJoinInitBufPages(pInfo));

    size_t hashCap = pInfo->pBuild->inputStat.inputRowNum > 0 ? (pInfo->pBuild->inputStat.inputRowNum * 1.5) : 1024;
    pInfo->pKeyHash = hJoinCreateKeyHash(pInfo, hashCap);
    if (pInfo->pKeyHash == NULL) {
      code = terrno;
      goto _return;
    }
    if (pJoinNode->countOnly) {
      // Count-only groups are tiny and uniform and never removed, so the per-node malloc/free
      // dominates. Arena pages make every insert a bump and the teardown a page release.
      code = tSimpleHashEnableArena(pInfo->pKeyHash, 1 << 20);
      if (TSDB_CODE_SUCCESS != code) {
        goto _return;
      }
    }
    hJoinUpdateHashMemPeak(pInfo);
  }

  HJ_ERR_JRET(hJoinHandleConds(pInfo, pJoinNode, pTaskInfo));

  pInfo->countOnly = pJoinNode->countOnly;
  pInfo->countRowOnly = pInfo->countOnly && pInfo->pPreFilter == NULL && pInfo->pFinFilter == NULL;
  if (pInfo->countOnly) {
    if (pInfo->multiGroupJoin) {
      code = TSDB_CODE_OPS_NOT_SUPPORT;
      goto _return;
    }
    pInfo->countSlotId = pJoinNode->countSlotId;
    int32_t numCols = pJoinNode->node.pOutputDataBlockDesc == NULL
                          ? 0
                          : (int32_t)LIST_LENGTH(pJoinNode->node.pOutputDataBlockDesc->pSlots);
    if (pInfo->countSlotId < 0 || pInfo->countSlotId >= numCols) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _return;
    }
    pInfo->pCountBlk = createDataBlockFromDescNode(pJoinNode->node.pOutputDataBlockDesc);
    if (NULL == pInfo->pCountBlk) {
      code = terrno;
      goto _return;
    }
    HJ_ERR_JRET(blockDataEnsureCapacity(pInfo->pCountBlk, 1));
  }

  /*
   * countOnlyTsSet: the planner proved both inputs are the same sub-table with the same bounded
   * range and the first hash key is that table's plain primary timestamp. Equal ts then means the
   * same physical row, so a pure count join can build a set of ts values (multiplicity one, the
   * other key columns implied) instead of a key -> rows hash. Only countRowOnly is handled here:
   * with filters the join needs actual build rows to test them.
   */
  if (pInfo->countRowOnly && pJoinNode->countOnlyTsSet && !pInfo->multiGroupJoin &&
      pInfo->pStreamFilter == NULL &&
      (JOIN_TYPE_INNER == pInfo->joinType || JOIN_TYPE_LEFT == pInfo->joinType ||
       JOIN_TYPE_FULL == pInfo->joinType)) {
    SHJoinTableCtx* pBuild = pInfo->pBuild;
    SHJoinTableCtx* pProbe = pInfo->pProbe;
    bool plainKeys = pBuild->keyNum >= 1 && pProbe->keyNum >= 1;
    for (int32_t i = 0; plainKeys && i < pBuild->keyNum; ++i) {
      plainKeys = !pBuild->keyCols[i].isExpr;
    }
    for (int32_t i = 0; plainKeys && i < pProbe->keyNum; ++i) {
      plainKeys = !pProbe->keyCols[i].isExpr;
    }
    /*
     * The same-stable counted form only makes sense when ts equality is the entire match
     * condition, so the build and probe each hash exactly one key column and the join is INNER.
     * If the plan flag arrives with a wider shape, keep the generic key hash: a set keyed on ts
     * alone would ignore the remaining key columns.
     */
    bool countedOk = !pJoinNode->countOnlyTsCounted ||
                     (JOIN_TYPE_INNER == pInfo->joinType && 1 == pBuild->keyNum && 1 == pProbe->keyNum);
    if (plainKeys && countedOk && TSDB_DATA_TYPE_TIMESTAMP == pBuild->keyCols[0].type &&
        8 == pBuild->keyCols[0].bytes && TSDB_DATA_TYPE_TIMESTAMP == pProbe->keyCols[0].type &&
        8 == pProbe->keyCols[0].bytes) {
      pInfo->tsSetMode = true;
      pInfo->tsSetCounted = pJoinNode->countOnlyTsCounted;
      pInfo->tsMatched = NULL;
      pInfo->tsSlots = NULL;
      pInfo->tsCounts = NULL;
      pInfo->tsSlotCap = 0;
      pInfo->tsSlotUsed = 0;
      pInfo->tsBuildRows = 0;
      qDebug("hash join count-only primary-ts set mode, joinType:%d subType:%d counted:%d", pInfo->joinType,
             pInfo->subType, (int)pInfo->tsSetCounted);
    }
  }

  HJ_ERR_JRET(hJoinInitResBlocks(pInfo, pJoinNode));

  HJ_ERR_JRET(hJoinSetImplFp(pInfo));

  HJ_ERR_JRET(appendDownstream(pOperator, pDownstream, numOfDownstream));

  pOperator->fpSet = createOperatorFpSet(optrDummyOpenFn, hJoinMainProcess, NULL, destroyHashJoinOperator, optrDefaultBufFn,
                                         NULL, optrDefaultGetNextExtFn, NULL);
  setOperatorResetStateFn(pOperator, resetHashJoinOperState);
  // The join hands out whichever of its two result blocks currently holds rows; hJoinHandleMidRemains
  // swaps them, so both addresses must be tracked and only the one still holding the handed-off
  // pointer is replaced.
  if (pInfo->countOnly) {
    optrRegisterResField(pOperator, &pInfo->pCountBlk);
  } else {
    optrRegisterResField(pOperator, &pInfo->finBlk);
    optrRegisterResField(pOperator, &pInfo->midBlk);
  }

  qDebug("create hash Join operator done");

  *pOptrInfo = pOperator;
  return TSDB_CODE_SUCCESS;

_return:

  if (pInfo != NULL) {
    destroyHashJoinOperator(pInfo);
  }
  destroyOperatorAndDownstreams(pOperator, pDownstream, numOfDownstream);
  pTaskInfo->code = code;
  return code;
}

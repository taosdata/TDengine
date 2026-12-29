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

#include "filter.h"
#include "function.h"
#include "functionMgt.h"
#include "../../function/inc/functionResInfoInt.h"
#include "os.h"
#include "querynodes.h"
#include "tfill.h"
#include "tname.h"

#include "tdatablock.h"
#include "tmsg.h"
#include "ttime.h"

#include "executorInt.h"
#include "index.h"
#include "operator.h"
#include "query.h"
#include "querytask.h"
#include "storageapi.h"
#include "tcompare.h"
#include "thash.h"
#include "ttypes.h"
#include "tpagedbuf.h"

#define SET_REVERSE_SCAN_FLAG(runtime)    ((runtime)->scanFlag = REVERSE_SCAN)
#define GET_FORWARD_DIRECTION_FACTOR(ord) (((ord) != TSDB_ORDER_DESC) ? QUERY_ASC_FORWARD_STEP : QUERY_DESC_FORWARD_STEP)

#if 0
static UNUSED_FUNC void *u_malloc (size_t __size) {
  uint32_t v = taosRand();

  if (v % 1000 <= 0) {
    return NULL;
  } else {
    return taosMemoryMalloc(__size);
  }
}

static UNUSED_FUNC void* u_calloc(size_t num, size_t __size) {
  uint32_t v = taosRand();
  if (v % 1000 <= 0) {
    return NULL;
  } else {
    return taosMemoryCalloc(num, __size);
  }
}

static UNUSED_FUNC void* u_realloc(void* p, size_t __size) {
  uint32_t v = taosRand();
  if (v % 5 <= 1) {
    return NULL;
  } else {
    return taosMemoryRealloc(p, __size);
  }
}

#define calloc  u_calloc
#define malloc  u_malloc
#define realloc u_realloc
#endif

static int32_t setBlockSMAInfo(SqlFunctionCtx* pCtx, SExprInfo* pExpr, SSDataBlock* pBlock);

static int32_t initCtxOutputBuffer(SqlFunctionCtx* pCtx, int32_t size);
static void    doApplyScalarCalculation(SOperatorInfo* pOperator, SSDataBlock* pBlock, int32_t order, int32_t scanFlag);

static int32_t doSetInputDataBlock(SExprSupp* pExprSup, SSDataBlock* pBlock, int32_t order, int32_t scanFlag,
                                   bool createDummyCol);

SResultRow* getNewResultRow(SDiskbasedBuf* pResultBuf, SAggSupporter* pSup, int32_t interBufSize) {
  SFilePage* pData = (SFilePage*)pSup->currentPage;
  int32_t    pageId = pSup->currentPageId;
  int32_t    pageSize = getBufPageSize(pResultBuf);
  if (interBufSize < (int32_t)sizeof(SResultRow) ||
      !resultRowFitsPage(sizeof(SFilePage), interBufSize, pageSize)) {
    terrno = TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
    return NULL;
  }

  if (NULL == pData) {
    if (-1 == pageId) {
      pData = getNewBufPage(pResultBuf, &pageId);
      if (pData == NULL) {
        qError("failed to get buffer, code:%s", tstrerror(terrno));
        return NULL;
      }
      pData->num = sizeof(SFilePage);
    } else {
      pData = getBufPage(pResultBuf, pageId);
      if (pData == NULL) {
        qError("failed to get buffer, code:%s", tstrerror(terrno));
        return NULL;
      }
    }
    pSup->currentPage = pData;
  } else if (!resultRowFitsPage(pData->num, interBufSize, pageSize)) {
    // Release the full page and prepare the next one.
    releaseBufPage(pResultBuf, pData);
    pSup->currentPage = NULL;

    pData = getNewBufPage(pResultBuf, &pageId);
    if (pData == NULL) {
      qError("failed to get buffer, code:%s", tstrerror(terrno));
      return NULL;
    }
    pData->num = sizeof(SFilePage);
    pSup->currentPage = pData;
  }

  setBufPageDirty(pData, true);

  // set the number of rows in current disk page
  SResultRow* pResultRow = (SResultRow*)((char*)pData + pData->num);

  memset((char*)pResultRow, 0, interBufSize);
  pResultRow->pageId = pageId;
  pResultRow->offset = (int32_t)pData->num;

  pSup->currentPageId = pageId;
  pData->num += interBufSize;
  return pResultRow;
}

/**
 * the struct of key in hash table
 * +----------+---------------+
 * | group id |   key data    |
 * | 8 bytes  | actual length |
 * +----------+---------------+
 */
SResultRow* doSetResultOutBufByKey(SDiskbasedBuf* pResultBuf, SResultRowInfo* pResultRowInfo, char* pData,
                                   int32_t bytes, bool masterscan, uint64_t groupId, SExecTaskInfo* pTaskInfo,
                                   bool isIntervalQuery, SAggSupporter* pSup, bool keepGroup) {
  if (bytes < 0 || bytes > INT32_MAX - (int32_t)sizeof(groupId)) {
    pTaskInfo->code = TSDB_CODE_INVALID_PARA;
    return NULL;
  }
  SET_RES_WINDOW_KEY(pSup->keyBuf, pData, bytes, groupId);
  SCompactHashKey key;
  key.data = pSup->keyBuf;
  key.len = GET_RES_WINDOW_KEY_LEN(bytes);
  const bool wide = pSup->indexMode != AGG_INDEX_RAW &&
                    bytes >= TAOS_COMPACT_KEY_BYTES;
  if (wide) {
    // Use U || XXH3(U || K) only for ordinary GroupAggregate.
    int32_t code = taosEncodeHashKey(pSup->keyBuf, key.len, sizeof(uint64_t),
                                     &key);
    if (code != TSDB_CODE_SUCCESS) {
      pTaskInfo->code = code;
      return NULL;
    }
  } else if (pSup->indexMode == AGG_INDEX_RAW && !keepGroup) {
    *(uint64_t*)pSup->keyBuf = calcGroupId(pSup->keyBuf, key.len);
  }

  const bool useKeyPos = pSup->indexMode == AGG_INDEX_PARTITION_GROUP ||
                         (wide && pSup->indexMode == AGG_INDEX_GROUP);
  const size_t valueLen = useKeyPos ? sizeof(SResKeyPos) : sizeof(SResultRowPosition);
  void*   slot = NULL;
  bool    inserted = false;
  int32_t code = tSimpleHashGetOrInsert(pSup->pResultRowHashTable, key.data, key.len, valueLen,
                                        &slot, &inserted);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
    pTaskInfo->code = code;
    return NULL;
  }
  SResultRowPosition* p1 = inserted ? NULL : (SResultRowPosition*)slot;

  SResultRow* pResult = NULL;

  // in case of repeat scan/reverse scan, no new time window added.
  if (isIntervalQuery) {
    if (p1 != NULL) {  // the *p1 may be NULL in case of sliding+offset exists.
      pResult = getResultRowByPos(pResultBuf, p1, true);
      if (pResult == NULL) {
        pTaskInfo->code = terrno;
        return NULL;
      }

      if (pResult->pageId != p1->pageId || pResult->offset != p1->offset) {
        terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        pTaskInfo->code = terrno;
        return NULL;
      }
    }
  } else {
    // In case of group by column query, the required SResultRow object must be existInCurrentResusltRowInfo in the
    // pResultRowInfo object.
    if (p1 != NULL) {
      // todo
      pResult = getResultRowByPos(pResultBuf, p1, true);
      if (NULL == pResult) {
        pTaskInfo->code = terrno;
        return NULL;
      }

      if (pResult->pageId != p1->pageId || pResult->offset != p1->offset) {
        terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        pTaskInfo->code = terrno;
        return NULL;
      }
    }
  }

  // 1. close current opened time window (the current write page stays pinned by its cache)
  if (pResultRowInfo->cur.pageId != -1 && pResultRowInfo->cur.pageId != pSup->currentPageId &&
      ((pResult == NULL) || (pResult->pageId != pResultRowInfo->cur.pageId))) {
    SResultRowPosition pos = pResultRowInfo->cur;
    SFilePage*         pPage = getBufPage(pResultBuf, pos.pageId);
    if (pPage == NULL) {
      qError("failed to get buffer, code:%s, %s", tstrerror(terrno), GET_TASKID(pTaskInfo));
      pTaskInfo->code = terrno;
      return NULL;
    }
    releaseBufPage(pResultBuf, pPage);
  }

  // allocate a new buffer page
  if (pResult == NULL) {
    pResult = getNewResultRow(pResultBuf, pSup, pSup->resultRowSize);
    if (pResult == NULL) {
      pTaskInfo->code = terrno;
      if (tSimpleHashRemove(pSup->pResultRowHashTable, key.data, key.len) != TSDB_CODE_SUCCESS) {
        qError("%s failed to drop the reserved result-row key", __func__);
      }
      return NULL;
    }

    // record the new result set position in the reserved hash slot
    SResKeyPos row = {.pos = {pResult->pageId, pResult->offset}};
    if (pSup->indexMode == AGG_INDEX_PARTITION_GROUP) {
      // The group columns travel with the row. Keep the outer partition
      // in the block ID so the merge can still distinguish equal keys.
      row.groupId = groupId;
    } else if (wide && pSup->indexMode == AGG_INDEX_GROUP) {
      // Only unmerged output needs the original group boundary.
      row.groupId = calcGroupId(pData, bytes);
    }
    memcpy(slot, &row, valueLen);
  }

  // 2. set the new time window to be the new active time window
  pResultRowInfo->cur = (SResultRowPosition){.pageId = pResult->pageId, .offset = pResult->offset};

  // too many time window in query
  if (pTaskInfo->execModel == OPTR_EXEC_MODEL_BATCH &&
      tSimpleHashGetSize(pSup->pResultRowHashTable) > MAX_INTERVAL_TIME_WINDOW) {
    pTaskInfo->code = TSDB_CODE_QRY_TOO_MANY_TIMEWINDOW;
    return NULL;
  }

  return pResult;
}

//  query_range_start, query_range_end, window_duration, window_start, window_end
int32_t initExecTimeWindowInfo(SColumnInfoData* pColData, STimeWindow* pQueryWindow) {
  pColData->info.type = TSDB_DATA_TYPE_TIMESTAMP;
  pColData->info.bytes = sizeof(int64_t);

  int32_t code = colInfoDataEnsureCapacity(pColData, 6, false);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  colDataSetInt64(pColData, 0, &pQueryWindow->skey);
  colDataSetInt64(pColData, 1, &pQueryWindow->ekey);

  int64_t interval = 0;
  colDataSetInt64(pColData, 2, &interval);  // this value may be variable in case of 'n' and 'y'.
  colDataSetInt64(pColData, 3, &pQueryWindow->skey);
  colDataSetInt64(pColData, 4, &pQueryWindow->ekey);

  interval = -1;
  colDataSetInt64(pColData, 5,  &interval);
  return TSDB_CODE_SUCCESS;
}

// Describe only the current filtered, single-table input. The ordinary AVG/SUM/
// COUNT implementations can then consume these statistics without new merge states.
static int32_t bindConstTagInput(SqlFunctionCtx* pCtx, const SExprInfo* pExpr, SSDataBlock* pBlock) {
  // A block without a table UID has no negotiated per-table value.
  if (pBlock->info.id.uid == 0) {
    return TSDB_CODE_SUCCESS;
  }
  if (pBlock->pConstTagCols != NULL && fmGetFuncTypeFromId(pCtx->functionId) == FUNCTION_TYPE_GROUP_KEY &&
      pExpr->base.numOfParams == 1 && pExpr->base.pParam != NULL &&
      pExpr->base.pParam[0].type == FUNC_PARAM_TYPE_COLUMN && pExpr->base.pParam[0].pCol != NULL) {
    int32_t slotId = pExpr->base.pParam[0].pCol->slotId;
    if (pBlock->pDataBlock == NULL || slotId < 0 || slotId >= taosArrayGetSize(pBlock->pDataBlock)) {
      return TSDB_CODE_SUCCESS;
    }
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
    SConstTagColumn* pConst = blockDataGetConstTagColumn(pBlock, slotId);
    if (pCol != NULL && pCol->info.noData && pConst != NULL) {
      if (pConst->uid != pBlock->info.id.uid || pConst->uid == 0) {
        qError("constant group key uid mismatch, slot:%d blockUid:%" PRIu64 " valueUid:%" PRIu64,
               slotId, pBlock->info.id.uid, pConst->uid);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      if (pConst->column.info.type != pCol->info.type || pConst->column.info.bytes != pCol->info.bytes) {
        qError("constant group key type mismatch, slot:%d constType:%d constBytes:%d inputType:%d inputBytes:%d",
               slotId, pConst->column.info.type, pConst->column.info.bytes, pCol->info.type, pCol->info.bytes);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      // groupConstValueFunction reads the owned value directly and preserves its
      // one-row semantics; the generic stats binding below serves other aggregates.
      return TSDB_CODE_SUCCESS;
    }
  }
  if (pBlock->pConstTagCols == NULL || pExpr->base.numOfParams != 1 || pExpr->base.pParam == NULL ||
      pExpr->base.pParam[0].type != FUNC_PARAM_TYPE_COLUMN || pExpr->base.pParam[0].pCol == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t slotId = pExpr->base.pParam[0].pCol->slotId;
  if (pBlock->pDataBlock == NULL || slotId < 0 || slotId >= taosArrayGetSize(pBlock->pDataBlock)) {
    return TSDB_CODE_SUCCESS;
  }
  SConstTagColumn* pConst = blockDataGetConstTagColumn(pBlock, slotId);
  if (pConst == NULL) return TSDB_CODE_SUCCESS;
  SColumnInfoData* pSourceCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (pSourceCol == NULL || !pSourceCol->info.noData) return TSDB_CODE_SUCCESS;
  if (pBlock->info.id.uid == 0 || pConst->uid != pBlock->info.id.uid) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData* pCol = &pConst->column;
  int64_t rows = pBlock->pBlockAgg != NULL && pBlock->info.smaSourceRows > 0
                     ? pBlock->info.smaSourceRows : pBlock->info.rows;
  if (pBlock->info.blankFill) rows = 0;
  int32_t type = pCol->info.type;
  bool isNull = colDataIsNull_s(pCol, 0);
  bool useStats = rows <= INT32_MAX && (!isNull || rows <= INT16_MAX);
  SColumnDataAgg* pAgg = &pInput->constColumnAgg;
  *pAgg = (SColumnDataAgg){.colId = pCol->info.colId};

  if (useStats && isNull) {
    pAgg->numOfNull = rows;
  } else if (useStats && rows > 0 && fmGetFuncTypeFromId(pCtx->functionId) != FUNCTION_TYPE_COUNT) {
    if (IS_SIGNED_NUMERIC_TYPE(type)) {
      int64_t value = 0;
      GET_TYPED_DATA(value, int64_t, type, pCol->pData, 0);
      useStats = value <= INT64_MAX / rows && value >= INT64_MIN / rows;
      if (useStats) pAgg->sum = value * rows;
    } else if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
      uint64_t value = 0;
      GET_TYPED_DATA(value, uint64_t, type, pCol->pData, 0);
      useStats = value <= UINT64_MAX / rows;
      if (useStats) {
        uint64_t sum = value * rows;
        memcpy(&pAgg->sum, &sum, sizeof(sum));
      }
    } else if (IS_FLOAT_TYPE(type)) {
      double value = 0;
      GET_TYPED_DATA(value, double, type, pCol->pData, 0);
      double sum = value * rows;
      memcpy(&pAgg->sum, &sum, sizeof(sum));
    } else {
      useStats = false;
    }
  }

  pInput->uid = pConst->uid;
  pInput->pData[0] = pCol;
  pInput->startRowIndex = 0;
  pInput->numOfRows = rows;
  pInput->totalRows = rows;
  pInput->blankFill = pBlock->info.blankFill;
  pInput->colDataSMAIsSet = useStats;
  pInput->smaSourceRows = useStats ? rows : 0;
  pInput->pColumnDataAgg[0] = useStats ? pAgg : NULL;
  if (useStats || rows == 0) return TSDB_CODE_SUCCESS;

  // A wide sum or NULL count may not fit SColumnDataAgg. Expand only this
  // input and retain the original function's accumulation/overflow semantics.
  char value[sizeof(uint64_t)] = {0};
  if (!isNull) {
    if (IS_VAR_DATA_TYPE(type) || pCol->info.bytes > sizeof(value)) {
      return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
    }
    memcpy(value, pCol->pData, pCol->info.bytes);
  }
  int32_t code = colInfoDataEnsureCapacity(pCol, rows, false);
  if (code != TSDB_CODE_SUCCESS) return code;
  colInfoDataCleanup(pCol, rows);
  if (isNull) {
    colDataSetNNULL(pCol, 0, rows);
    return TSDB_CODE_SUCCESS;
  }
  return colDataSetNItems(pCol, 0, value, rows, 1, false);
}

static int32_t doSetInputDataBlockInfo(SExprSupp* pExprSup, SSDataBlock* pBlock, int32_t order, int32_t scanFlag) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  SqlFunctionCtx* pCtx = pExprSup->pCtx;
  for (int32_t i = 0; i < pExprSup->numOfExprs; ++i) {
    pCtx[i].order = order;
    pCtx[i].input.numOfRows = pBlock->info.rows;
    code = setBlockSMAInfo(&pCtx[i], &pExprSup->pExprInfo[i], pBlock);
    QUERY_CHECK_CODE(code, lino, _end);
    pCtx[i].pSrcBlock = pBlock;
    pCtx[i].scanFlag = scanFlag;
    code = bindConstTagInput(&pCtx[i], &pExprSup->pExprInfo[i], pBlock);
    QUERY_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t setInputDataBlock(SExprSupp* pExprSup, SSDataBlock* pBlock, int32_t order, int32_t scanFlag,
                          bool createDummyCol) {
  if (pBlock->pBlockAgg != NULL) {
    return doSetInputDataBlockInfo(pExprSup, pBlock, order, scanFlag);
  } else {
    return doSetInputDataBlock(pExprSup, pBlock, order, scanFlag, createDummyCol);
  }
}

static int32_t doCreateConstantValColumnInfo(SInputColumnInfoData* pInput, SFunctParam* pFuncParam, int32_t paramIndex,
                                             int32_t numOfRows) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          lino = 0;
  SColumnInfoData* pColInfo = pInput->pData[paramIndex];
  int8_t           type = pFuncParam->param.nType;

  if (pColInfo == NULL) {
    pColInfo = taosMemoryCalloc(1, sizeof(SColumnInfoData));
    QUERY_CHECK_NULL(pColInfo, code, lino, _end, terrno);
    pInput->pData[paramIndex] = pColInfo;
  }

  // The column is reused for every block; restate the type and drop the previous
  // offsets/payload before filling the new rows.
  pColInfo->info.type = type;
  pColInfo->info.bytes = pFuncParam->param.nLen;
  pColInfo->info.scale = pFuncParam->scale;
  pColInfo->info.precision = pFuncParam->precision;

  code = colInfoDataEnsureCapacity(pColInfo, numOfRows, false);
  QUERY_CHECK_CODE(code, lino, _end);
  colInfoDataCleanup(pColInfo, numOfRows);

  if (numOfRows == 0) {
    goto _end;
  }

  // A blank-fill block carries no input rows (empty input). A constant argument must not
  // turn it into one row of data, otherwise SUM/AVG/MIN/MAX would stop returning NULL.
  if (pInput->blankFill || IS_NULL_TYPE(type)) {
    colDataSetNNULL(pColInfo, 0, numOfRows);
    goto _end;
  }

  const char* value = IS_VAR_DATA_TYPE(type) ? pFuncParam->param.pz : taosVariantGet(&pFuncParam->param, type);
  if (value == NULL) {
    code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    qError("%s invalid constant parameter, type:%d", __func__, type);
    goto _end;
  }
  for (int32_t i = 0; i < numOfRows; ++i) {
    code = colDataSetVal(pColInfo, i, value, false);
    QUERY_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t doSetInputDataBlock(SExprSupp* pExprSup, SSDataBlock* pBlock, int32_t order, int32_t scanFlag,
                                   bool createDummyCol) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  SqlFunctionCtx* pCtx = pExprSup->pCtx;

  for (int32_t i = 0; i < pExprSup->numOfExprs; ++i) {
    pCtx[i].order = order;
    pCtx[i].input.numOfRows = pBlock->info.rows;

    pCtx[i].pSrcBlock = pBlock;
    pCtx[i].scanFlag = scanFlag;

    SInputColumnInfoData* pInput = &pCtx[i].input;
    pInput->uid = pBlock->info.id.uid;
    pInput->colDataSMAIsSet = false;
    pInput->smaSourceRows = 0;
    pInput->pPTS = NULL;
    pInput->pPrimaryKey = NULL;

    SExprInfo* pOneExpr = &pExprSup->pExprInfo[i];
    bool       hasPk = pOneExpr->pExpr->nodeType == QUERY_NODE_FUNCTION && pOneExpr->pExpr->_function.pFunctNode->hasPk;
    pCtx[i].hasPrimaryKey = hasPk;

    int16_t tsParamIdx = (!hasPk) ? pOneExpr->base.numOfParams - 1 : pOneExpr->base.numOfParams - 2;
    int16_t pkParamIdx = pOneExpr->base.numOfParams - 1;

    for (int32_t j = 0; j < pOneExpr->base.numOfParams; ++j) {
      SFunctParam* pFuncParam = &pOneExpr->base.pParam[j];
      if (pFuncParam->type == FUNC_PARAM_TYPE_COLUMN) {
        int32_t slotId = pFuncParam->pCol->slotId;
        QUERY_CHECK_NULL(pBlock->pDataBlock, code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
        QUERY_CHECK_CONDITION(slotId >= 0 && slotId < (int32_t)taosArrayGetSize(pBlock->pDataBlock),
                              code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
        pInput->pData[j] = taosArrayGet(pBlock->pDataBlock, slotId);
        QUERY_CHECK_NULL(pInput->pData[j], code, lino, _end, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
        pInput->totalRows = pBlock->info.rows;
        pInput->numOfRows = pBlock->info.rows;
        pInput->startRowIndex = 0;
        pInput->blankFill = pBlock->info.blankFill;

        // NOTE: the last parameter is the primary timestamp column
        // todo: refactor this

        if (fmIsImplicitTsFunc(pCtx[i].functionId) && (j == tsParamIdx) &&
            IS_TIMESTAMP_TYPE(pInput->pData[j]->info.type)) {
          pInput->pPTS = pInput->pData[j];  // in case of merge function, this is not always the ts column data.
        }
        if (hasPk && (j == pkParamIdx)) {
          pInput->pPrimaryKey = pInput->pData[j];
        }
      } else if (pFuncParam->type == FUNC_PARAM_TYPE_VALUE) {
        // A constant argument that is a data input must be expanded into a per-row column.
        // Fixed parameters (top's K, percentile's pct, ...) are marked notReserved and are
        // read from the function context, so they are not materialized here.
        bool needDummyCol = createDummyCol && (pOneExpr->base.numOfParams == 1 || !pFuncParam->notReserved);
        // For indefinite-rows functions (e.g. mavg, csum, diff), the first parameter
        // is the data-input column.  When that argument is a constant we must expand
        // it into a per-row column so the function implementation can iterate over it.
        if (!needDummyCol && j == 0 &&
            pOneExpr->pExpr->nodeType == QUERY_NODE_FUNCTION &&
            fmIsIndefiniteRowsFunc(pOneExpr->pExpr->_function.functionId)) {
          needDummyCol = true;
        }
        if (needDummyCol) {
          pInput->totalRows = pBlock->info.rows;
          pInput->numOfRows = pBlock->info.rows;
          pInput->startRowIndex = 0;
          pInput->blankFill = pBlock->info.blankFill;

          code = doCreateConstantValColumnInfo(pInput, pFuncParam, j, pBlock->info.rows);
          QUERY_CHECK_CODE(code, lino, _end);
        }
      }
    }
    code = bindConstTagInput(&pCtx[i], pOneExpr, pBlock);
    QUERY_CHECK_CODE(code, lino, _end);
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

bool functionNeedToExecute(SqlFunctionCtx* pCtx) {
  struct SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);

  // in case of timestamp column, always generated results.
  int32_t functionId = pCtx->functionId;
  if (functionId == -1) {
    return false;
  }

  if (pCtx->scanFlag == PRE_SCAN) {
    return fmIsRepeatScanFunc(pCtx->functionId);
  }

  if (isRowEntryCompleted(pResInfo)) {
    return false;
  }

  return true;
}

static int32_t doCreateConstantValColumnSMAInfo(SInputColumnInfoData* pInput, SFunctParam* pFuncParam, int32_t type,
                                                int32_t paramIndex, int32_t numOfRows) {
  if (pInput->pData[paramIndex] == NULL) {
    pInput->pData[paramIndex] = taosMemoryCalloc(1, sizeof(SColumnInfoData));
    if (pInput->pData[paramIndex] == NULL) {
      return terrno;
    }
  }
  pInput->pData[paramIndex]->info.type = type;
  pInput->pData[paramIndex]->info.bytes = pFuncParam->param.nLen;
  pInput->pData[paramIndex]->info.scale = pFuncParam->scale;
  pInput->pData[paramIndex]->info.precision = pFuncParam->precision;

  SColumnDataAgg* da = NULL;
  if (pInput->pColumnDataAgg[paramIndex] == NULL) {
    da = taosMemoryCalloc(1, sizeof(SColumnDataAgg));
    if (!da) {
      return terrno;
    }
    pInput->pColumnDataAgg[paramIndex] = da;
  } else {
    da = pInput->pColumnDataAgg[paramIndex];
  }

  // A constant parameter has the same value in every physical row of the block. Build the
  // block statistics the function layer consumes on the SMA path: min/max/sum describe
  // numOfRows copies of the value and numOfNull stays zero.
  *da = (SColumnDataAgg){0};
  switch (type) {
    case TSDB_DATA_TYPE_NULL:
      da->numOfNull = numOfRows;
      break;
    case TSDB_DATA_TYPE_BOOL:
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT: {
      int64_t v = pFuncParam->param.i;
      da->min = v;
      da->max = v;
      da->sum = v * (int64_t)numOfRows;
      break;
    }
    case TSDB_DATA_TYPE_TIMESTAMP: {
      int64_t v = pFuncParam->param.i;
      da->min = v;
      da->max = v;
      break;
    }
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT: {
      uint64_t u = pFuncParam->param.u;
      uint64_t sum = u * (uint64_t)numOfRows;
      memcpy(&da->sum, &sum, sizeof(sum));
      memcpy(&da->min, &u, sizeof(u));
      memcpy(&da->max, &u, sizeof(u));
      break;
    }
    case TSDB_DATA_TYPE_FLOAT: {
      double v = (double)pFuncParam->param.f;
      *(double*)&da->min = v;
      *(double*)&da->max = v;
      *(double*)&da->sum = v * (double)numOfRows;
      break;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      double v = pFuncParam->param.d;
      *(double*)&da->min = v;
      *(double*)&da->max = v;
      *(double*)&da->sum = v * (double)numOfRows;
      break;
    }
    default:
      // Decimal constants are kept on the data path by the planner and string constants
      // never select the SMA path, so no other type should reach here.
      qError("%s unsupported constant type:%d for sma info", __func__, type);
      da->numOfNull = numOfRows;
      break;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t setBlockSMAInfo(SqlFunctionCtx* pCtx, SExprInfo* pExprInfo, SSDataBlock* pBlock) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t numOfRows = pBlock->info.rows;

  SInputColumnInfoData* pInput = &pCtx->input;
  pInput->numOfRows = numOfRows;
  pInput->totalRows = numOfRows;
  // The SMA-only entry point replaces the generic per-row setup, so it must reset every per-block
  // input field the function layer reads. A stale blankFill/startRowIndex left over from an earlier
  // block otherwise turns a one-row SMA block into a "blank fill" row and count() returns 0.
  pInput->startRowIndex = 0;
  pInput->blankFill = pBlock->info.blankFill;
  pInput->smaSourceRows = pBlock->info.smaSourceRows;
  pInput->blankFill = pBlock->info.blankFill;
  pInput->startRowIndex = 0;

  if (pBlock->pBlockAgg != NULL) {
    pInput->colDataSMAIsSet = true;

    for (int32_t j = 0; j < pExprInfo->base.numOfParams; ++j) {
      SFunctParam* pFuncParam = &pExprInfo->base.pParam[j];

      if (pFuncParam->type == FUNC_PARAM_TYPE_COLUMN) {
        int32_t slotId = pFuncParam->pCol->slotId;
        pInput->pColumnDataAgg[j] = &pBlock->pBlockAgg[slotId];
        if (pInput->pColumnDataAgg[j]->colId == -1) {
          pInput->colDataSMAIsSet = false;
        }

        // Here we set the column info data since the data type for each column data is required, but
        // the data in the corresponding SColumnInfoData will not be used.
        pInput->pData[j] = taosArrayGet(pBlock->pDataBlock, slotId);
      } else if (pFuncParam->type == FUNC_PARAM_TYPE_VALUE) {
        // Materialize the single materialized block row as well: statistics-based readers use
        // only the aggregate below, but the column must remain a valid one-row input for any
        // row-based path (and for its null bitmap).
        code = doCreateConstantValColumnInfo(pInput, pFuncParam, j, numOfRows);
        QUERY_CHECK_CODE(code, lino, _end);
        code = doCreateConstantValColumnSMAInfo(pInput, pFuncParam, pFuncParam->param.nType, j,
                                                pInput->smaSourceRows);
        QUERY_CHECK_CODE(code, lino, _end);
      }
    }
  } else {
    pInput->colDataSMAIsSet = false;
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

#if defined(BUILD_TEST)
int32_t execTestSetBlockSMAInfo(SqlFunctionCtx* pCtx, SExprInfo* pExprInfo, SSDataBlock* pBlock) {
  return setBlockSMAInfo(pCtx, pExprInfo, pBlock);
}
#endif

/////////////////////////////////////////////////////////////////////////////////////////////
STimeWindow getAlignQueryTimeWindow(const SInterval* pInterval, int64_t key) {
  STimeWindow win = {0};
  win.skey = taosTimeTruncate(key, pInterval);

  /*
   * if the realSkey > INT64_MAX - pInterval->interval, the query duration between
   * realSkey and realEkey must be less than one interval.Therefore, no need to adjust the query ranges.
   */
  win.ekey = taosTimeGetIntervalEnd(win.skey, pInterval);
  if (win.ekey < win.skey) {
    win.ekey = INT64_MAX;
  }

  return win;
}

int32_t setResultRowInitCtx(SResultRow* pResult, SqlFunctionCtx* pCtx, int32_t numOfOutput,
                            int32_t* rowEntryInfoOffset) {
  bool init = false;
  for (int32_t i = 0; i < numOfOutput; ++i) {
    pCtx[i].resultInfo = getResultEntryInfo(pResult, i, rowEntryInfoOffset);
    if (init) {
      continue;
    }

    struct SResultRowEntryInfo* pResInfo = pCtx[i].resultInfo;
    
    if (isRowEntryCompleted(pResInfo) && isRowEntryInitialized(pResInfo)) {
      continue;
    }

    if (pCtx[i].isPseudoFunc) {
      continue;
    }

    if (!pResInfo->initialized) {
      if (pCtx[i].functionId != -1) {
        int32_t code = pCtx[i].fpSet.init(&pCtx[i], pResInfo);
        if (code != TSDB_CODE_SUCCESS && fmIsUserDefinedFunc(pCtx[i].functionId)) {
          pResInfo->initialized = false;
          qError("failed to initialize udf, funcId:%d error:%s", pCtx[i].functionId, tstrerror(code));
          return TSDB_CODE_UDF_FUNC_EXEC_FAILURE;
        } else if (code != TSDB_CODE_SUCCESS) {
          qError("failed to initialize function context, funcId:%d error:%s", pCtx[i].functionId, tstrerror(code));
          return code;
        }
      } else {
        pResInfo->initialized = true;
      }
    } else {
      init = true;
    }
  }
  return TSDB_CODE_SUCCESS;
}

void clearResultRowInitFlag(SqlFunctionCtx* pCtx, int32_t numOfOutput) {
  for (int32_t i = 0; i < numOfOutput; ++i) {
    SResultRowEntryInfo* pResInfo = pCtx[i].resultInfo;
    if (pResInfo == NULL) {
      continue;
    }

    pResInfo->initialized = false;
    pResInfo->numOfRes = 0;
    pResInfo->isNullRes = 0;
    pResInfo->complete = false;
  }
}

static void resetResultRowFunctions(SExprSupp* pSup, SResultRow* pRow,
                                    bool reuseWindow) {
  if (pSup == NULL || pRow == NULL) {
    return;
  }

  for (int32_t i = 0; i < pSup->numOfExprs; ++i) {
    SqlFunctionCtx* pCtx = &pSup->pCtx[i];
    // Point the ctx at this row's entry just long enough to release the function's state, then put
    // back whatever was there. Leaving it NULL breaks callers that keep using the same ctx array
    // afterwards: clearResultRowInitFlag() skips NULL entries, so the stale initialized/numOfRes
    // flags survive into the next result row (this silently corrupted RSMA rollup output).
    SResultRowEntryInfo* pSaved = pCtx->resultInfo;
    pCtx->resultInfo = getResultEntryInfo(pRow, i, pSup->rowEntryInfoOffset);
    if (pCtx->fpSet.cleanup != NULL) {
      pCtx->fpSet.cleanup(pCtx);
    }
    // The result-row storage is reused by reset paths. Mark the entry uninitialized after
    // releasing any heap-backed state so a later cleanup cannot revisit a stale handle.
    SResultRowEntryInfo* pEntry = pCtx->resultInfo;
    if (reuseWindow && pCtx->sampleRuntime && pCtx->saveHandle.pBuf) {
      sampleReuseWindowTuples(pEntry);
    }
    pEntry->initialized = false;
    pEntry->numOfRes = 0;
    pEntry->isNullRes = 0;
    pEntry->complete = false;
    pCtx->resultInfo = pSaved;
  }
}

void cleanupResultRowFunctionState(SExprSupp* sup, SResultRow* row) {
  resetResultRowFunctions(sup, row, false);
}

void resetReusableWindowRow(SExprSupp* sup, SResultRow* row) {
  if (!sup || !row) return;
  resetResultRowFunctions(sup, row, true);
  row->numOfRows = 0;
  row->nOrigRows = 0;
}

int32_t cleanupResultRowByPosition(SExprSupp* pSup, SDiskbasedBuf* pBuf, SResultRowPosition* pPos) {
  SFilePage* pPage = getBufPage(pBuf, pPos->pageId);
  int32_t code = TSDB_CODE_SUCCESS;
  if (pPage != NULL) {
    cleanupResultRowFunctionState(pSup, (SResultRow*)((char*)pPage + pPos->offset));
    releaseBufPage(pBuf, pPage);
  } else {
    code = terrno;
  }
  for (int32_t i = 0; i < pSup->numOfExprs; ++i) {
    pSup->pCtx[i].resultInfo = NULL;
  }
  return code;
}

static int32_t taskCorrelationBeforeBlocking(void* pContext) {
  SExecTaskInfo* pTaskInfo = pContext;
  if (NULL == pTaskInfo->pWorkerCb) {
    return TSDB_CODE_SUCCESS;
  }
  return pTaskInfo->pWorkerCb->beforeBlocking(pTaskInfo->pWorkerCb->pPool);
}

static void taskCorrelationAfterBlocking(void* pContext) {
  SExecTaskInfo* pTaskInfo = pContext;
  if (NULL != pTaskInfo->pWorkerCb) {
    int32_t code = pTaskInfo->pWorkerCb->afterRecoverFromBlocking(pTaskInfo->pWorkerCb->pPool);
    if (TSDB_CODE_SUCCESS != code) {
      pTaskInfo->code = code;
      qError("%s failed since %s", __func__, tstrerror(code));
    }
  }
}

static int32_t recordTaskCorrelationStats(void* pContext, int32_t templateId, bool called, int64_t elapsedUs) {
  int32_t        code = TSDB_CODE_SUCCESS;
  int32_t        lino = 0;
  SExecTaskInfo* pTaskInfo = pContext;
  QUERY_CHECK_NULL(pTaskInfo, code, lino, _return, TSDB_CODE_INVALID_PARA);
  if (NULL == pTaskInfo->pCorrelationStats) {
    pTaskInfo->pCorrelationStats = taosArrayInit(2, sizeof(SExplainCorrelationStat));
    QUERY_CHECK_NULL(pTaskInfo->pCorrelationStats, code, lino, _return, terrno);
  }
  SExplainCorrelationStat* pStat = NULL;
  for (int32_t i = 0; i < taosArrayGetSize(pTaskInfo->pCorrelationStats); ++i) {
    SExplainCorrelationStat* pEntry = taosArrayGet(pTaskInfo->pCorrelationStats, i);
    if (pEntry->templateId == templateId) {
      pStat = pEntry;
      break;
    }
  }
  if (NULL == pStat) {
    SExplainCorrelationStat entry = {.templateId = templateId};
    pStat = taosArrayPush(pTaskInfo->pCorrelationStats, &entry);
    QUERY_CHECK_NULL(pStat, code, lino, _return, terrno);
  }
  ++pStat->inputRows;
  if (called) {
    ++pStat->calls;
    pStat->elapsedUs += elapsedUs;
  }

_return:
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

const SCorrelationEvalContext* initTaskCorrelationEvalContext(SExecTaskInfo* pTaskInfo,
                                                              SCorrelationEvalContext* pCorrelation,
                                                              SCorrelationWaitHooks* pWait) {
  if (NULL == pTaskInfo || NULL == pTaskInfo->pCorrelationSession || NULL == pTaskInfo->pCorrelationOps) {
    return NULL;
  }
  *pWait = (SCorrelationWaitHooks){.pContext = pTaskInfo,
                                   .beforeBlocking = taskCorrelationBeforeBlocking,
                                   .afterRecoverFromBlocking = taskCorrelationAfterBlocking};
  *pCorrelation = (SCorrelationEvalContext){.pSession = pTaskInfo->pCorrelationSession,
                                            .pOps = pTaskInfo->pCorrelationOps,
                                            .pWait = pWait,
                                            .pSubquerySources = NULL == pTaskInfo->pSubJobCtx
                                                                    ? NULL
                                                                    : pTaskInfo->pSubJobCtx->subEndPoints,
                                            .pStatsContext = pTaskInfo->enableExplain ? pTaskInfo : NULL,
                                            .recordStats = pTaskInfo->enableExplain ? recordTaskCorrelationStats : NULL};
  return pCorrelation;
}

int32_t doFilterWithTaskCorrelation(SSDataBlock* pBlock, SFilterInfo* pFilterInfo,
                                    SColMatchInfo* pColMatchInfo, SColumnInfoData** pRet,
                                    SExecTaskInfo* pTaskInfo) {
  int32_t                        code = TSDB_CODE_SUCCESS;
  int32_t                        lino = 0;
  SCorrelationEvalContext        correlation = {0};
  SCorrelationWaitHooks          wait = {0};
  const SCorrelationEvalContext* pCorrelation = initTaskCorrelationEvalContext(pTaskInfo, &correlation, &wait);
  code = doFilterWithCorrelation(pBlock, pFilterInfo, pColMatchInfo, pRet, pCorrelation);
  QUERY_CHECK_CODE(code, lino, _return);

_return:
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t filterExecuteWithTaskCorrelation(SFilterInfo* pFilterInfo, SSDataBlock* pBlock,
                                         SColumnInfoData** ppResult, SColumnDataAgg* pStatis,
                                         int16_t numOfCols, int32_t* pResultStatus,
                                         SExecTaskInfo* pTaskInfo) {
  int32_t                        code = TSDB_CODE_SUCCESS;
  int32_t                        lino = 0;
  SCorrelationEvalContext        correlation = {0};
  SCorrelationWaitHooks          wait = {0};
  const SCorrelationEvalContext* pCorrelation = initTaskCorrelationEvalContext(pTaskInfo, &correlation, &wait);
  code = filterExecuteWithCorrelation(pFilterInfo, pBlock, ppResult, pStatis, numOfCols, pResultStatus, pCorrelation);
  QUERY_CHECK_CODE(code, lino, _return);

_return:
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

int32_t doFilterWithCorrelation(SSDataBlock* pBlock, SFilterInfo* pFilterInfo, SColMatchInfo* pColMatchInfo,
                                SColumnInfoData** pRet, const SCorrelationEvalContext* pCorrelation) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  if (pFilterInfo == NULL || pBlock->info.rows == 0) {
    return TSDB_CODE_SUCCESS;
  }

  SFilterColumnParam param1 = {.numOfCols = taosArrayGetSize(pBlock->pDataBlock), .pDataBlock = pBlock->pDataBlock};
  SColumnInfoData*   p = NULL;

  code = filterSetDataFromSlotId(pFilterInfo, &param1);
  QUERY_CHECK_CODE(code, lino, _err);

  int32_t status = 0;
  code = filterExecuteWithCorrelation(pFilterInfo, pBlock, pRet != NULL ? pRet : &p, NULL, param1.numOfCols,
                                      &status, pCorrelation);
  QUERY_CHECK_CODE(code, lino, _err);

  code = extractQualifiedTupleByFilterResult(pBlock, pRet != NULL ? *pRet : p, status);
  QUERY_CHECK_CODE(code, lino, _err);

  if (pColMatchInfo != NULL) {
    size_t size = taosArrayGetSize(pColMatchInfo->pList);
    for (int32_t i = 0; i < size; ++i) {
      SColMatchItem* pInfo = taosArrayGet(pColMatchInfo->pList, i);
      QUERY_CHECK_NULL(pInfo, code, lino, _err, terrno);
      if (pInfo->colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
        SColumnInfoData* pColData = taosArrayGet(pBlock->pDataBlock, pInfo->dstSlotId);
        QUERY_CHECK_NULL(pColData, code, lino, _err, terrno);
        if (pColData->info.type == TSDB_DATA_TYPE_TIMESTAMP) {
          code = blockDataUpdateTsWindow(pBlock, pInfo->dstSlotId);
          QUERY_CHECK_CODE(code, lino, _err);
          break;
        }
      }
    }
  }
  code = blockDataCheck(pBlock);
  QUERY_CHECK_CODE(code, lino, _err);
_err:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  colDataDestroy(p);
  taosMemoryFree(p);
  return code;
}

int32_t doFilter(SSDataBlock* pBlock, SFilterInfo* pFilterInfo, SColMatchInfo* pColMatchInfo, SColumnInfoData** pRet) {
  return doFilterWithCorrelation(pBlock, pFilterInfo, pColMatchInfo, pRet, NULL);
}

int32_t extractQualifiedTupleByFilterResult(SSDataBlock* pBlock, const SColumnInfoData* p, int32_t status) {
  int32_t code = TSDB_CODE_SUCCESS;
  int8_t* pIndicator = (int8_t*)p->pData;
  if (status == FILTER_RESULT_ALL_QUALIFIED) {
    // here nothing needs to be done
  } else if (status == FILTER_RESULT_NONE_QUALIFIED) {
    code = trimDataBlock(pBlock, pBlock->info.rows, NULL);
    pBlock->info.rows = 0;
  } else if (status == FILTER_RESULT_PARTIAL_QUALIFIED) {
    code = trimDataBlock(pBlock, pBlock->info.rows, (bool*)pIndicator);
  } else {
    qError("unknown filter result type: %d", status);
  }
  return code;
}

void doUpdateNumOfRows(SqlFunctionCtx* pCtx, SResultRow* pRow, int32_t numOfExprs, const int32_t* rowEntryOffset) {
  bool returnNotNull = false;
  for (int32_t j = 0; j < numOfExprs; ++j) {
    if (pCtx[j].ignoreResultRowCount) {
      continue;
    }
    if (pCtx[j].isNotNullFunc) {
      returnNotNull = true;
    }

    SResultRowEntryInfo* pResInfo = getResultEntryInfo(pRow, j, rowEntryOffset);
    // Window keys can have a value even when SAMPLE_M4 selected no source rows.
    if (pCtx[j].definesResultRowCount) {
      pRow->numOfRows =
          isRowEntryInitialized(pResInfo) ? pResInfo->numOfRes : 0;
      return;
    }
    if (!isRowEntryInitialized(pResInfo)) {
      continue;
    }

    if (pRow->numOfRows < pResInfo->numOfRes) {
      pRow->numOfRows = pResInfo->numOfRes;
    }
  }
  // if all expr skips all blocks, e.g. all null inputs for max function, output one row in final result.
  //  except for first/last, which require not null output, output no rows
  if (pRow->numOfRows == 0 && !returnNotNull) {
    pRow->numOfRows = 1;
  }
}

int32_t copyResultrowToDataBlock(SExprInfo* pExprInfo, int32_t numOfExprs, SResultRow* pRow, SqlFunctionCtx* pCtx,
                                 SSDataBlock* pBlock, const int32_t* rowEntryOffset, SExecTaskInfo* pTaskInfo) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t groupKeyIdx = 0;
  // A window can emit multiple samples into the same output block.
  int64_t rows = (int64_t)pBlock->info.rows + pRow->numOfRows;
  if (rows > pBlock->info.capacity) {
    if (rows > INT32_MAX) return TSDB_CODE_OUT_OF_RANGE;
    int64_t capacity = TMAX(rows, (int64_t)pBlock->info.capacity * 2);
    code = blockDataEnsureCapacity(pBlock, TMIN(capacity, INT32_MAX));
    QUERY_CHECK_CODE(code, lino, _end);
  }
  for (int32_t j = 0; j < numOfExprs; ++j) {
    int32_t slotId = pExprInfo[j].base.resSchema.slotId;

    pCtx[j].resultInfo = getResultEntryInfo(pRow, j, rowEntryOffset);
    if (pCtx[j].fpSet.finalize) {
      if (pRow->numOfRows > 1 &&
          pCtx[j].resultInfo->numOfRes < pRow->numOfRows &&
          !pCtx[j].definesResultRowCount &&
          fmGetFuncTypeFromId(pCtx[j].functionId) == FUNCTION_TYPE_SAMPLE) {
        SColumnInfoData* col = taosArrayGet(pBlock->pDataBlock, slotId);
        QUERY_CHECK_NULL(col, code, lino, _end, terrno);
        // The reservoir finalizer writes its first NULL for an empty sample.
        int32_t written = TMAX(1, (int32_t)pCtx[j].resultInfo->numOfRes);
        colDataSetNNULL(col, pBlock->info.rows + written,
                        pRow->numOfRows - written);
      }
      if (strcmp(pCtx[j].pExpr->pExpr->_function.functionName, "_group_key") == 0 ||
          strcmp(pCtx[j].pExpr->pExpr->_function.functionName, "_group_const_value") == 0) {
        // for groupkey along with functions that output multiple lines(e.g. Histogram)
        if (strcmp(pCtx[j].pExpr->pExpr->_function.functionName, "_group_key") == 0 &&
            pCtx[j].resultInfo->numOfRes == 0 && pTaskInfo->pStreamRuntimeInfo != NULL) {
          SArray* pVals = pTaskInfo->pStreamRuntimeInfo->funcInfo.pStreamPartColVals;
          if (pVals != NULL && groupKeyIdx < taosArrayGetSize(pVals)) {
            SStreamGroupValue* pValue = taosArrayGet(pVals, groupKeyIdx);
            if (pValue != NULL) {
              SGroupKeyInfo* pInfo = GET_ROWCELL_INTERBUF(pCtx[j].resultInfo);
              if (!pValue->isNull &&
                  (IS_VAR_DATA_TYPE(pValue->data.type) || pValue->data.type == TSDB_DATA_TYPE_DECIMAL) &&
                  pValue->data.pData != NULL && pValue->data.nData > 0) {
                int32_t bufCap = pCtx[j].resDataInfo.interBufSize - (int32_t)sizeof(SGroupKeyInfo);
                if (bufCap < 0 || pValue->data.nData > (uint32_t)bufCap) {
                  qError("group key value needs %u bytes, interbuf capacity is %d",
                         pValue->data.nData, bufCap);
                  return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
                }
              }
              pInfo->hasResult = true;
              pInfo->isNull = pValue->isNull;
              if (!pValue->isNull) {
                if (IS_VAR_DATA_TYPE(pValue->data.type) || pValue->data.type == TSDB_DATA_TYPE_DECIMAL) {
                  if (pValue->data.pData != NULL && pValue->data.nData > 0) {
                    memcpy(pInfo->data, pValue->data.pData, pValue->data.nData);
                  }
                } else {
                  memcpy(pInfo->data, &pValue->data.val, pExprInfo[j].base.resSchema.bytes);
                }
              }
              pCtx[j].resultInfo->numOfRes = 1;
            }
          }
        }

        if (strcmp(pCtx[j].pExpr->pExpr->_function.functionName, "_group_key") == 0) {
          ++groupKeyIdx;
        }

        // need to match groupkey result for each output row of that function.
        if (pCtx[j].resultInfo->numOfRes != 0) {
          pCtx[j].resultInfo->numOfRes = pRow->numOfRows;
        }
      }

      code = pCtx[j].fpSet.finalize(&pCtx[j], pBlock);
      if (TSDB_CODE_SUCCESS != code) {
        qError("%s build result data block error, code %s", GET_TASKID(pTaskInfo), tstrerror(code));
        QUERY_CHECK_CODE(code, lino, _end);
      }
    } else if (strcmp(pCtx[j].pExpr->pExpr->_function.functionName, "_select_value") == 0) {
      // do nothing
    } else {
      // expand the result into multiple rows. E.g., _wstart, top(k, 20)
      // the _wstart needs to copy to 20 following rows, since the results of top-k expands to 20 different rows.
      SColumnInfoData* pColInfoData = taosArrayGet(pBlock->pDataBlock, slotId);
      QUERY_CHECK_NULL(pColInfoData, code, lino, _end, terrno);
      char*            in = GET_ROWCELL_INTERBUF(pCtx[j].resultInfo);
      for (int32_t k = 0; k < pRow->numOfRows; ++k) {        
        code = colDataSetValOrCover(pColInfoData, pBlock->info.rows + k, in, pCtx[j].resultInfo->isNullRes);
        QUERY_CHECK_CODE(code, lino, _end);
      }
    }
  }

_end:
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

bool resultRowGetGroupKeyResult(const SResultRow* pRow, int32_t index, const int32_t* rowEntryOffset,
                                const void** ppData, bool* pIsNull) {
  if (pRow == NULL) {
    return false;
  }

  SResultRowEntryInfo* pEntryInfo = getResultEntryInfo(pRow, index, rowEntryOffset);
  SGroupKeyInfo*       pGroupKey = GET_ROWCELL_INTERBUF(pEntryInfo);

  if (ppData != NULL) {
    *ppData = pGroupKey->data;
  }
  if (pIsNull != NULL) {
    *pIsNull = pGroupKey->isNull;
  }

  return pGroupKey->hasResult;
}

bool resultRowCopyGroupKeyResult(SResultRow* pDstRow, int32_t dstIndex, const SResultRow* pSrcRow, int32_t srcIndex,
                                 const int32_t* rowEntryOffset, int32_t interBufSize) {
  if (pDstRow == NULL || pSrcRow == NULL) {
    return false;
  }

  SResultRowEntryInfo* pSrcEntry = getResultEntryInfo(pSrcRow, srcIndex, rowEntryOffset);
  SGroupKeyInfo*       pSrcGroupKey = GET_ROWCELL_INTERBUF(pSrcEntry);
  if (!pSrcGroupKey->hasResult) {
    return false;
  }

  SResultRowEntryInfo* pDstEntry = getResultEntryInfo(pDstRow, dstIndex, rowEntryOffset);
  memcpy(GET_ROWCELL_INTERBUF(pDstEntry), pSrcGroupKey, interBufSize);
  pDstEntry->numOfRes = 1;
  pDstEntry->isNullRes = pSrcGroupKey->isNull ? 1 : 0;

  return true;
}

// todo refactor. SResultRow has direct pointer in miainfo
void finalizeResultRowDirect(SResultRow* pRow, SExprSupp* pSup, SSDataBlock* pBlock, SExecTaskInfo* pTaskInfo) {
  SqlFunctionCtx* pCtx = pSup->pCtx;
  SExprInfo*      pExprInfo = pSup->pExprInfo;
  const int32_t*  rowEntryOffset = pSup->rowEntryInfoOffset;

  doUpdateNumOfRows(pCtx, pRow, pSup->numOfExprs, rowEntryOffset);
  int32_t numOfRows = pRow->numOfRows;
  if (numOfRows == 0) {
    return;
  }

  int32_t size = pBlock->info.capacity;
  while (pBlock->info.rows + numOfRows > size) {
    size = size * 1.25;
  }

  int32_t code = blockDataEnsureCapacity(pBlock, size);
  if (TAOS_FAILED(code)) {
    qError("%s ensure result data capacity failed, code %s", GET_TASKID(pTaskInfo), tstrerror(code));
    T_LONG_JMP(pTaskInfo->env, code);
  }

  code = copyResultrowToDataBlock(pExprInfo, pSup->numOfExprs, pRow, pCtx, pBlock, rowEntryOffset, pTaskInfo);
  if (TAOS_FAILED(code)) {
    qError("%s copy result row to datablock failed, code %s", GET_TASKID(pTaskInfo), tstrerror(code));
    T_LONG_JMP(pTaskInfo->env, code);
  }

  pBlock->info.rows += numOfRows;
}

void finalizeResultRows(SDiskbasedBuf* pBuf, SResultRowPosition* resultRowPosition, SExprSupp* pSup,
                        SSDataBlock* pBlock, SExecTaskInfo* pTaskInfo) {
  SFilePage* page = getBufPage(pBuf, resultRowPosition->pageId);
  if (page == NULL) {
    qError("failed to get buffer, code:%s, %s", tstrerror(terrno), GET_TASKID(pTaskInfo));
    T_LONG_JMP(pTaskInfo->env, terrno);
  }

  SResultRow* pRow = (SResultRow*)((char*)page + resultRowPosition->offset);
  finalizeResultRowDirect(pRow, pSup, pBlock, pTaskInfo);
  cleanupResultRowFunctionState(pSup, pRow);
  releaseBufPage(pBuf, page);
}

static bool resultBufferHasTuplePages(const SExprSupp* pSup, const SDiskbasedBuf* pBuf) {
  if (pSup == NULL || pSup->pCtx == NULL) {
    return false;
  }
  for (int32_t i = 0; i < pSup->numOfExprs; ++i) {
    const SqlFunctionCtx* pCtx = &pSup->pCtx[i];
    if (pCtx->saveHandle.pBuf == pBuf && pCtx->saveHandle.currentPage != -1) {
      return true;
    }
  }
  return false;
}

void doCopyToSDataBlockByHash(SExecTaskInfo* pTaskInfo, SSDataBlock* pBlock, SExprSupp* pSup, SDiskbasedBuf* pBuf,
                              SGroupResInfo* pGroupResInfo, SSHashObj* pHashmap, int32_t threshold, bool ignoreGroup,
                              int32_t resultRowSize) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  SExprInfo*      pExprInfo = pSup->pExprInfo;
  int32_t         numOfExprs = pSup->numOfExprs;
  int32_t*        rowEntryOffset = pSup->rowEntryInfoOffset;
  SqlFunctionCtx* pCtx = pSup->pCtx;
  SFilePage*      curPage = NULL;

  /*
   * A multi-group result block carries no group boundary, so rows may be emitted in any order.
   * Result rows are appended sequentially to the paged buffer, so walking its pages in allocation
   * order visits every group once with sequential memory access and one page lookup per page
   * instead of a hash-table lookup plus LRU update for every group. Functions that save
   * selectivity tuples allocate their pages from the same buffer, so fall back to the hash walk
   * when tuple pages are present instead of treating those pages as result rows.
   */
  if (ignoreGroup && resultRowSize > 0 && !resultBufferHasTuplePages(pSup, pBuf)) {
    pGroupResInfo->pageIterUsed = true;
    SArray* pPages = getDataBufPagesIdList(pBuf);
    int32_t pageCount = pPages != NULL ? (int32_t)taosArrayGetSize(pPages) : 0;
    int32_t totalRows = tSimpleHashGetSize(pHashmap);
    bool    stop = false;

    while (pGroupResInfo->index < totalRows && pGroupResInfo->pageIndex < pageCount && !stop) {
      SPageInfo* pPageInfo = (SPageInfo*)taosArrayGetP(pPages, pGroupResInfo->pageIndex);
      if (pPageInfo == NULL) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        goto _end;
      }
      int32_t    pageId = getPageId(pPageInfo);
      SFilePage* page = getBufPage(pBuf, pageId);
      if (page == NULL) {
        qError("failed to get buffer, code:%s, %s", tstrerror(terrno), GET_TASKID(pTaskInfo));
        code = terrno;
        goto _end;
      }
      curPage = page;

      int32_t startOff = pGroupResInfo->pageOffset;
      if (startOff == 0) {
        startOff = (int32_t)sizeof(SFilePage);
      }
      int32_t endOff = page->num;
      while (startOff + resultRowSize <= endOff) {
        SResultRow* pRow = (SResultRow*)((char*)page + startOff);

        doUpdateNumOfRows(pCtx, pRow, numOfExprs, rowEntryOffset);

        if (pRow->numOfRows == 0) {
          pGroupResInfo->pageOffset = startOff + resultRowSize;
          pGroupResInfo->index += 1;
          cleanupResultRowFunctionState(pSup, pRow);
          startOff += resultRowSize;
          continue;
        }

        if (pBlock->info.rows + pRow->numOfRows > pBlock->info.capacity) {
          uint32_t newSize = pBlock->info.rows + pRow->numOfRows +
                             ((totalRows - pGroupResInfo->index) > 1 ? 1 : 0);
          code = blockDataEnsureCapacity(pBlock, newSize);
          QUERY_CHECK_CODE(code, lino, _end);
          qDebug("datablock capacity not sufficient, expand to required:%d, current capacity:%d, %s", newSize,
                 pBlock->info.capacity, GET_TASKID(pTaskInfo));
        }

        pGroupResInfo->pageOffset = startOff + resultRowSize;
        pGroupResInfo->index += 1;
        int32_t resultRows = pRow->numOfRows;
        code = copyResultrowToDataBlock(pExprInfo, numOfExprs, pRow, pCtx, pBlock, rowEntryOffset, pTaskInfo);
        cleanupResultRowFunctionState(pSup, pRow);
        QUERY_CHECK_CODE(code, lino, _end);
        pBlock->info.rows += resultRows;
        startOff += resultRowSize;
        if (pBlock->info.rows >= threshold) {
          stop = true;
          break;
        }
      }

      releaseBufPage(pBuf, curPage);
      curPage = NULL;
      if (!stop) {
        pGroupResInfo->pageIndex += 1;
        pGroupResInfo->pageOffset = 0;
      }
    }

    pBlock->info.dataLoad = 1;
    code = blockDataUpdateTsWindow(pBlock, 0);
    QUERY_CHECK_CODE(code, lino, _end);
    goto _end;
  }

  int32_t numOfRows = tSimpleHashGetSize(pHashmap);

  // begin from last iter
  void*   pData = pGroupResInfo->dataPos;
  int32_t iter = pGroupResInfo->iter;
  while ((pData = tSimpleHashIterate(pHashmap, pData, &iter)) != NULL) {
    SResultRowPosition* pos = pData;

    SFilePage* page = getBufPage(pBuf, pos->pageId);
    if (page == NULL) {
      qError("failed to get buffer, code:%s, %s", tstrerror(terrno), GET_TASKID(pTaskInfo));
      code = terrno;
      goto _end;
    }
    curPage = page;

    SResultRow* pRow = (SResultRow*)((char*)page + pos->offset);

    doUpdateNumOfRows(pCtx, pRow, numOfExprs, rowEntryOffset);

    // no results, continue to check the next one
    if (pRow->numOfRows == 0) {
      pGroupResInfo->index += 1;
      pGroupResInfo->iter = iter;
      pGroupResInfo->dataPos = pData;

      cleanupResultRowFunctionState(pSup, pRow);
      releaseBufPage(pBuf, page);
      curPage = NULL;
      continue;
    }

    if (!ignoreGroup) {
      // A raw key can be as long as a digest. Only the value tells us
      // whether the output group ID was saved at insertion.
      uint64_t groupId = 0;
      if (tSimpleHashGetDataLen(pData) == sizeof(SResKeyPos)) {
        groupId = ((SResKeyPos*)pData)->groupId;
      } else {
        size_t keyLen = 0;
        char* key = tSimpleHashGetKey(pData, &keyLen);
        groupId = calcGroupId(key + sizeof(uint64_t),
                              keyLen - sizeof(uint64_t));
      }
      if (pBlock->info.id.groupId == 0) {
        pBlock->info.id.groupId = groupId;
      } else {
        // current value belongs to different group, it can't be packed into one datablock
        if (pBlock->info.id.groupId != groupId) {
          releaseBufPage(pBuf, page);
          curPage = NULL;
          break;
        }
      }
    }

    if (pBlock->info.rows + pRow->numOfRows > pBlock->info.capacity) {
      uint32_t newSize = pBlock->info.rows + pRow->numOfRows + ((numOfRows - iter) > 1 ? 1 : 0);
      code = blockDataEnsureCapacity(pBlock, newSize);
      QUERY_CHECK_CODE(code, lino, _end);
      qDebug("datablock capacity not sufficient, expand to required:%d, current capacity:%d, %s", newSize,
             pBlock->info.capacity, GET_TASKID(pTaskInfo));
      // todo set the pOperator->resultInfo size
    }

    pGroupResInfo->index += 1;
    pGroupResInfo->iter = iter;
    pGroupResInfo->dataPos = pData;

    int32_t resultRows = pRow->numOfRows;
    code = copyResultrowToDataBlock(pExprInfo, numOfExprs, pRow, pCtx, pBlock, rowEntryOffset, pTaskInfo);
    cleanupResultRowFunctionState(pSup, pRow);
    releaseBufPage(pBuf, page);
    curPage = NULL;
    QUERY_CHECK_CODE(code, lino, _end);
    pBlock->info.rows += resultRows;
    if (pBlock->info.rows >= threshold) {
      break;
    }
  }

  qDebug("%s result generated, rows:%" PRId64 ", groupId:%" PRIu64, GET_TASKID(pTaskInfo), pBlock->info.rows,
         pBlock->info.id.groupId);
  pBlock->info.dataLoad = 1;
  code = blockDataUpdateTsWindow(pBlock, 0);
  QUERY_CHECK_CODE(code, lino, _end);

_end:
  if (curPage != NULL) {
    releaseBufPage(pBuf, curPage);
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    T_LONG_JMP(pTaskInfo->env, code);
  }
}

void doCopyToSDataBlock(SExecTaskInfo* pTaskInfo, SSDataBlock* pBlock, SExprSupp* pSup, SDiskbasedBuf* pBuf,
                        SGroupResInfo* pGroupResInfo, int32_t threshold, bool ignoreGroup, STrueForInfo *pTrueForInfo) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  SExprInfo*      pExprInfo = pSup->pExprInfo;
  int32_t         numOfExprs = pSup->numOfExprs;
  int32_t*        rowEntryOffset = pSup->rowEntryInfoOffset;
  SqlFunctionCtx* pCtx = pSup->pCtx;
  SFilePage*      pCachedPage = NULL;
  int32_t         cachedPageId = -1;

  int32_t numOfRows = getNumOfTotalRes(pGroupResInfo);

  for (int32_t i = pGroupResInfo->index; i < numOfRows; i += 1) {
    SResKeyPos* pPos = taosArrayGetP(pGroupResInfo->pRows, i);
    if (pPos->pos.pageId != cachedPageId) {
      if (pCachedPage != NULL) {
        releaseBufPage(pBuf, pCachedPage);
        pCachedPage = NULL;
      }
      pCachedPage = getBufPage(pBuf, pPos->pos.pageId);
      if (pCachedPage == NULL) {
        qError("failed to get buffer, code:%s, %s", tstrerror(terrno), GET_TASKID(pTaskInfo));
        T_LONG_JMP(pTaskInfo->env, terrno);
      }
      cachedPageId = pPos->pos.pageId;
    }

    SResultRow* pRow = (SResultRow*)((char*)pCachedPage + pPos->pos.offset);

    doUpdateNumOfRows(pCtx, pRow, numOfExprs, rowEntryOffset);

    // no results, continue to check the next one
    if (pRow->numOfRows == 0) {
      pGroupResInfo->index += 1;
      cleanupResultRowFunctionState(pSup, pRow);
      continue;
    }
    // skip the window which is less than the windowMinSize
    if (!isTrueForSatisfied(pTrueForInfo, pRow->win.skey, pRow->win.ekey, pRow->nOrigRows)) {
      qDebug("skip small window, groupId: %" PRId64 ", skey: %" PRId64 ", ekey: %" PRId64 ", nrows: %u", pPos->groupId,
             pRow->win.skey, pRow->win.ekey, pRow->nOrigRows);
      pGroupResInfo->index += 1;
      cleanupResultRowFunctionState(pSup, pRow);
      continue;
    }

    if (!ignoreGroup) {
      if (pBlock->info.id.groupId == 0) {
        pBlock->info.id.groupId = pPos->groupId;
      } else {
        // current value belongs to different group, it can't be packed into one datablock
        if (pBlock->info.id.groupId != pPos->groupId) {
          break;
        }
      }
    }

    if (pBlock->info.rows + pRow->numOfRows > pBlock->info.capacity) {
      uint32_t newSize = pBlock->info.rows + pRow->numOfRows + ((numOfRows - i) > 1 ? 1 : 0);
      code = blockDataEnsureCapacity(pBlock, newSize);
      QUERY_CHECK_CODE(code, lino, _end);
      qDebug("datablock capacity not sufficient, expand to required:%d, current capacity:%d, %s", newSize,
             pBlock->info.capacity, GET_TASKID(pTaskInfo));
      // todo set the pOperator->resultInfo size
    }

    pGroupResInfo->index += 1;
    int32_t resultRows = pRow->numOfRows;
    code = copyResultrowToDataBlock(pExprInfo, numOfExprs, pRow, pCtx, pBlock, rowEntryOffset, pTaskInfo);
    cleanupResultRowFunctionState(pSup, pRow);
    QUERY_CHECK_CODE(code, lino, _end);

    pBlock->info.rows += resultRows;
    if (pBlock->info.rows >= threshold) {
      break;
    }
  }

  qDebug("%s result generated, rows:%" PRId64 ", groupId:%" PRIu64, GET_TASKID(pTaskInfo), pBlock->info.rows,
         pBlock->info.id.groupId);
  pBlock->info.dataLoad = 1;
  code = blockDataUpdateTsWindow(pBlock, 0);
  QUERY_CHECK_CODE(code, lino, _end);

_end:
  if (pCachedPage != NULL) {
    releaseBufPage(pBuf, pCachedPage);
  }
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    T_LONG_JMP(pTaskInfo->env, code);
  }
}

void doBuildResultDatablock(SOperatorInfo* pOperator, SOptrBasicInfo* pbInfo, SGroupResInfo* pGroupResInfo,
                            SDiskbasedBuf* pBuf) {
  SExecTaskInfo* pTaskInfo = pOperator->pTaskInfo;
  SSDataBlock*   pBlock = pbInfo->pRes;

  // set output datablock version
  pBlock->info.version = pTaskInfo->version;

  blockDataCleanup(pBlock);
  if (!hasRemainResults(pGroupResInfo)) {
    return;
  }

  // clear the existed group id
  pBlock->info.id.groupId = 0;
  if (!pbInfo->mergeResultBlock) {
    doCopyToSDataBlock(pTaskInfo, pBlock, &pOperator->exprSupp, pBuf, pGroupResInfo, pOperator->resultInfo.threshold,
                       false, getTrueForInfo(pOperator));
  } else {
    while (hasRemainResults(pGroupResInfo)) {
      doCopyToSDataBlock(pTaskInfo, pBlock, &pOperator->exprSupp, pBuf, pGroupResInfo, pOperator->resultInfo.threshold,
                         true, getTrueForInfo(pOperator));
      if (pBlock->info.rows >= pOperator->resultInfo.threshold) {
        break;
      }

      // clearing group id to continue to merge data that belong to different groups
      pBlock->info.id.groupId = 0;
    }

    // clear the group id info in SSDataBlock, since the client does not need it
    pBlock->info.id.groupId = 0;
  }
}

void destroyExprInfo(SExprInfo* pExpr, int32_t numOfExprs) {
  for (int32_t i = 0; i < numOfExprs; ++i) {
    SExprInfo* pExprInfo = &pExpr[i];
    for (int32_t j = 0; j < pExprInfo->base.numOfParams; ++j) {
      if (pExprInfo->base.pParam[j].type == FUNC_PARAM_TYPE_COLUMN) {
        taosMemoryFreeClear(pExprInfo->base.pParam[j].pCol);
      } else if (pExprInfo->base.pParam[j].type == FUNC_PARAM_TYPE_VALUE) {
        taosVariantDestroy(&pExprInfo->base.pParam[j].param);
      }
    }

    taosMemoryFree(pExprInfo->base.pParam);
    taosMemoryFree(pExprInfo->pExpr);
  }
}

int32_t getBufferPgSize(int32_t rowSize, uint32_t* defaultPgsz, int64_t* defaultBufsz) {
  if (rowSize < 0) return TSDB_CODE_INVALID_PARA;
  /*
   * Start result pages at 64KB: glibc grows per-thread arena heaps a page at a time through
   * mprotect, so one 4KB result page per allocation serialises many query threads on the
   * process mmap lock. Larger pages hold the same bytes in 16x fewer allocations.
   */
  int64_t pageSize = 64 * 1024;
  while (pageSize < (int64_t)rowSize * 4) {
    pageSize *= 2;
    if (pageSize > INT32_MAX) return TSDB_CODE_INVALID_PARA;
  }
  // The disk buffer computes its two-page minimum with a signed page size.
  if (pageSize * 2 > INT32_MAX) return TSDB_CODE_INVALID_PARA;
  *defaultPgsz = (uint32_t)pageSize;

  // The default buffer for each operator in query is 24MB.
  // at least four pages need to be in buffer
  // TODO: make this variable to be configurable.
  *defaultBufsz = 4096 * 6144;
  if (*defaultBufsz <= pageSize) {
    *defaultBufsz = pageSize * 4;
  }

  return 0;
}

void initResultSizeInfo(SResultInfo* pResultInfo, int32_t numOfRows) {
  if (numOfRows == 0) {
    numOfRows = 4096;
  }

  pResultInfo->capacity = numOfRows;
  pResultInfo->threshold = numOfRows * 0.75;

  if (pResultInfo->threshold == 0) {
    pResultInfo->threshold = numOfRows;
  }
  pResultInfo->totalRows = 0;
}

void initBasicInfo(SOptrBasicInfo* pInfo, SSDataBlock* pBlock) {
  pInfo->pRes = pBlock;
  initResultRowInfo(&pInfo->resultRowInfo);
}

void destroySqlFunctionCtx(SqlFunctionCtx* pCtx, SExprInfo* pExpr, int32_t numOfOutput) {
  if (pCtx == NULL) {
    return;
  }

  for (int32_t i = 0; i < numOfOutput; ++i) {
    if (pExpr != NULL) {
      SExprInfo* pExprInfo = &pExpr[i];
      for (int32_t j = 0; j < pExprInfo->base.numOfParams; ++j) {
        if (pExprInfo->base.pParam[j].type == FUNC_PARAM_TYPE_VALUE) {
          colDataDestroy(pCtx[i].input.pData[j]);
          taosMemoryFree(pCtx[i].input.pData[j]);
          taosMemoryFree(pCtx[i].input.pColumnDataAgg[j]);
        }
      }
    }
    for (int32_t j = 0; j < pCtx[i].numOfParams; ++j) {
      taosVariantDestroy(&pCtx[i].param[j].param);
    }

    if(pCtx[i].fpSet.cleanup) {
      pCtx[i].fpSet.cleanup(&pCtx[i]);
    }

    funcInputRowIterCleanup(&pCtx[i].rowIter);

    if (pCtx[i].pDistinctBuf != NULL) {
      destroyDiskbasedBuf(pCtx[i].pDistinctBuf);
      pCtx[i].pDistinctBuf = NULL;
    }

    taosMemoryFreeClear(pCtx[i].subsidiaries.pCtx);
    taosMemoryFreeClear(pCtx[i].subsidiaries.buf);
    taosMemoryFreeClear(pCtx[i].sampleRuntime);
    taosMemoryFree(pCtx[i].input.pData);
    taosMemoryFree(pCtx[i].input.pColumnDataAgg);

    if (pCtx[i].udfName != NULL) {
      taosMemoryFree(pCtx[i].udfName);
    }
  }

  taosMemoryFreeClear(pCtx);
  return;
}

int32_t initExprSupp(SExprSupp* pSup, SExprInfo* pExprInfo, int32_t numOfExpr, SFunctionStateStore* pStore) {
  pSup->pExprInfo = pExprInfo;
  pSup->numOfExprs = numOfExpr;
  if (pSup->pExprInfo != NULL) {
    pSup->pCtx = createSqlFunctionCtx(pExprInfo, numOfExpr, &pSup->rowEntryInfoOffset, pStore);
    if (pSup->pCtx == NULL) {
      return terrno;
    }
  }

  return TSDB_CODE_SUCCESS;
}

void checkIndefRowsFuncs(SExprSupp* pSup) {
  for (int32_t i = 0; i < pSup->numOfExprs; ++i) {
    if (fmIsIndefiniteRowsFunc(pSup->pCtx[i].functionId)) {
      pSup->hasIndefRowsFunc = true;
      break;
    }
  }
}

static void cleanupIndefRowsResultRow(SOperatorInfo* pOperator, SResultRow* pRow) {
  if (NULL == pOperator || NULL == pRow) {
    return;
  }

  SExprSupp* pSup = &pOperator->exprSupp;
  for (int32_t i = 0; i < pSup->numOfExprs; ++i) {
    pSup->pCtx[i].resultInfo = getResultEntryInfo(pRow, i, pSup->rowEntryInfoOffset);
    if (pSup->pCtx[i].fpSet.cleanup != NULL) {
      pSup->pCtx[i].fpSet.cleanup(&pSup->pCtx[i]);
    }
    pSup->pCtx[i].resultInfo = NULL;
  }
}

static void destroyIndefRowsBlockList(SList** ppList) {
  if (NULL == ppList || NULL == *ppList) {
    return;
  }
  SListNode* pNode = NULL;
  while ((pNode = tdListPopHead(*ppList)) != NULL) {
    SSDataBlock* pBlock = *(SSDataBlock**)pNode->data;
    blockDataDestroy(pBlock);
    taosMemoryFree(pNode);
  }
  *ppList = tdListFree(*ppList);
}

static void destroyIndefRowsWindowState(SOperatorInfo* pOperator, SIndefRowsWindowState* pState) {
  if (NULL == pState) {
    return;
  }

  cleanupIndefRowsResultRow(pOperator, pState->pRow);
  taosMemoryFreeClear(pState->pRow);

  destroyIndefRowsBlockList(&pState->pSealedBlocks);
  destroyIndefRowsBlockList(&pState->pSealedSrcBlocks);

  blockDataDestroy(pState->pCurBlock);
  blockDataDestroy(pState->pCurSrcBlock);
  taosMemoryFreeClear(pState);
}

static void removeIndefRowsOpenState(SSHashObj* pOpenStatesMap, SIndefRowsWindowState* pState) {
  if (NULL == pOpenStatesMap || NULL == pState) {
    return;
  }

  SIndefRowsStateKey key = {.groupId = pState->groupId, .skey = pState->win.skey};
  int32_t  code = tSimpleHashRemove(pOpenStatesMap, &key, sizeof(key));
  if (code != TSDB_CODE_SUCCESS) {
    qError("failed to remove open state for groupId:%" PRIu64 ", skey:%" PRId64 ", code:%s", pState->groupId, pState->win.skey,
           tstrerror(code));
  }
}

static int32_t createIndefRowsWindowState(SIndefRowsRuntime* pRuntime, SSDataBlock* pResultTemplate, uint64_t groupId,
                                          const STimeWindow* pWin, int32_t resultRowSize,
                                          SIndefRowsWindowState** ppState) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  SIndefRowsWindowState* pState = taosMemoryCalloc(1, sizeof(SIndefRowsWindowState));
  TSDB_CHECK_NULL(pState, code, lino, _return, terrno);

  pState->pRow = taosMemoryCalloc(1, resultRowSize);
  QUERY_CHECK_NULL(pState->pRow, code, lino, _return, terrno);

  pState->pSealedBlocks = tdListNew(POINTER_BYTES);
  QUERY_CHECK_NULL(pState->pSealedBlocks, code, lino, _return, terrno);

  if (pRuntime->pRecomputeExprIdx != NULL) {
    pState->pSealedSrcBlocks = tdListNew(POINTER_BYTES);
    QUERY_CHECK_NULL(pState->pSealedSrcBlocks, code, lino, _return, terrno);
  }

  code = createOneDataBlock(pResultTemplate, false, &pState->pCurBlock);
  QUERY_CHECK_CODE(code, lino, _return);

  pState->groupId = groupId;
  pState->win = *pWin;
  TAOS_SET_POBJ_ALIGNED(&pState->pRow->win, pWin);

  SIndefRowsStateKey key = {.groupId = groupId, .skey = pWin->skey};
  code = tSimpleHashPut(pRuntime->pOpenStatesMap, &key, sizeof(key), &pState, POINTER_BYTES);
  QUERY_CHECK_CODE(code, lino, _return);

  *ppState = pState;
  return code;

_return:
  if (NULL != pState) {
    taosMemoryFree(pState->pRow);
    pState->pSealedBlocks = tdListFree(pState->pSealedBlocks);
    pState->pSealedSrcBlocks = tdListFree(pState->pSealedSrcBlocks);
    blockDataDestroy(pState->pCurBlock);
    blockDataDestroy(pState->pCurSrcBlock);
    taosMemoryFree(pState);
  }

  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }

  return code;
}

static bool isWindowTimePseudoFunc(const SFunctionNode* pFunc) {
  if (NULL == pFunc) {
    return false;
  }
  return FUNCTION_TYPE_WSTART == pFunc->funcType || FUNCTION_TYPE_WEND == pFunc->funcType ||
         FUNCTION_TYPE_WDURATION == pFunc->funcType;
}

static SNode* getIndefRowsScalarExprRoot(const SExprInfo* pExpr, bool* pIsScalarExpr) {
  if (NULL == pIsScalarExpr) {
    return NULL;
  }
  *pIsScalarExpr = false;
  if (NULL == pExpr || NULL == pExpr->pExpr) {
    return NULL;
  }

  tExprNode* pTe = pExpr->pExpr;
  if (QUERY_NODE_OPERATOR == pTe->nodeType) {
    *pIsScalarExpr = true;
    return pTe->_optrRoot.pRootNode;
  }
  if (QUERY_NODE_FUNCTION == pTe->nodeType && fmIsScalarFunc(pTe->_function.functionId)) {
    *pIsScalarExpr = true;
    return (SNode*)pTe->_function.pFunctNode;
  }
  return NULL;
}

typedef struct SWinPseudoScanCtx {
  SNode* pRoot;
  bool   found;
} SWinPseudoScanCtx;

static EDealRes scanNestedWinPseudoColumn(SNode* pNode, void* pCtx) {
  SWinPseudoScanCtx* pScan = (SWinPseudoScanCtx*)pCtx;
  if (pNode == pScan->pRoot) {
    return DEAL_RES_CONTINUE;
  }
  if (QUERY_NODE_FUNCTION == nodeType(pNode) && isWindowTimePseudoFunc((const SFunctionNode*)pNode)) {
    pScan->found = true;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

// A projection expression such as cast(_wend as bigint) or TIMEDIFF(_wend, _wstart)
// carries a window pseudo column inside a scalar expression tree. The scalar engine
// evaluates those nodes itself, so the IndefRows path must (1) feed the window range
// to scalar execution and (2) re-evaluate the result once the final window range is
// known (dynamic windows may still grow while rows are being appended).
static int32_t collectIndefRowsRecomputeExprs(SIndefRowsRuntime* pRuntime) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SExprSupp* pSupp = &pRuntime->projSupp;
  if (pSupp->numOfExprs <= 0 || pSupp->pExprInfo == NULL) {
    return code;
  }

  SArray* pExprIdx = taosArrayInit(4, sizeof(int32_t));
  QUERY_CHECK_NULL(pExprIdx, code, lino, _return, terrno);
  for (int32_t i = 0; i < pSupp->numOfExprs; ++i) {
    bool   isScalar = false;
    SNode* pRoot = getIndefRowsScalarExprRoot(&pSupp->pExprInfo[i], &isScalar);
    if (!isScalar || NULL == pRoot) {
      continue;
    }
    SWinPseudoScanCtx scan = {.pRoot = pRoot, .found = false};
    nodesWalkExpr(pRoot, scanNestedWinPseudoColumn, &scan);
    if (scan.found) {
      QUERY_CHECK_NULL(taosArrayPush(pExprIdx, &i), code, lino, _return, terrno);
    }
  }

  if (taosArrayGetSize(pExprIdx) > 0) {
    pRuntime->pRecomputeExprIdx = pExprIdx;
    return code;
  }

  taosArrayDestroy(pExprIdx);
  return code;

_return:
  taosArrayDestroy(pExprIdx);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t recomputeIndefRowsProjection(SOperatorInfo* pOperator, SIndefRowsRuntime* pRuntime,
                                            SSDataBlock* pOutBlock, SSDataBlock* pSrcBlock,
                                            const STimeWindow* pWin) {
  int32_t    code = TSDB_CODE_SUCCESS;
  int32_t    lino = 0;
  SExprSupp* pSupp = &pRuntime->projSupp;
  if (NULL == pRuntime->pRecomputeExprIdx || taosArrayGetSize(pRuntime->pRecomputeExprIdx) == 0 ||
      NULL == pOutBlock || NULL == pSrcBlock) {
    return code;
  }

  SArray* pBlockList = taosArrayInit(4, POINTER_BYTES);
  QUERY_CHECK_NULL(pBlockList, code, lino, _return, terrno);
  QUERY_CHECK_NULL(taosArrayPush(pBlockList, &pSrcBlock), code, lino, _return, terrno);

  SScalarExtraInfo extra = gTaskScalarExtra;
  extra.pStreamInfo = NULL;
  extra.pStreamRange = NULL;
  extra.pTaskInfo = pOperator->pTaskInfo;
  extra.isTaskKilled = isTaskKilled;
  extra.pCorrelation = NULL;
  extra.partitionEval = NULL;
  extra.hasWinInfo = (NULL != pWin);
  if (NULL != pWin) {
    extra.winStartTs = pWin->skey;
    extra.winEndTs = pWin->ekey;
  }

  int32_t numOfExprs = (int32_t)taosArrayGetSize(pRuntime->pRecomputeExprIdx);
  for (int32_t i = 0; i < numOfExprs; ++i) {
    int32_t* pExprIdx = taosArrayGet(pRuntime->pRecomputeExprIdx, i);
    TSDB_CHECK_NULL(pExprIdx, code, lino, _return, TSDB_CODE_INVALID_PARA);
    SExprInfo* pExpr = &pSupp->pExprInfo[*pExprIdx];
    bool       isScalar = false;
    SNode*     pRoot = getIndefRowsScalarExprRoot(pExpr, &isScalar);
    if (!isScalar || NULL == pRoot) {
      continue;
    }

    int32_t          outputSlotId = pExpr->base.resSchema.slotId;
    SColumnInfoData* pResColData = taosArrayGet(pOutBlock->pDataBlock, outputSlotId);
    TSDB_CHECK_NULL(pResColData, code, lino, _return, TSDB_CODE_INVALID_PARA);

    SColumnInfoData idata = {.info = pResColData->info, .hasNull = true};
    SScalarParam    dest = {.columnData = &idata};
    code = scalarCalculate(pRoot, pBlockList, &dest, &extra);
    if (TSDB_CODE_SUCCESS != code) {
      colDataDestroy(&idata);
      QUERY_CHECK_CODE(code, lino, _return);
    }
    if (dest.numOfRows != pOutBlock->info.rows) {
      qError("%s expr:%d rows mismatch, computed:%d expected:%d", __func__, *pExprIdx, dest.numOfRows,
             (int32_t)pOutBlock->info.rows);
      colDataDestroy(&idata);
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _return;
    }

    SColumnInfo oriInfo = pResColData->info;
    code = colInfoDataEnsureCapacity(pResColData, dest.numOfRows, false);
    if (TSDB_CODE_SUCCESS == code) {
      code = colDataAssign(pResColData, &idata, dest.numOfRows, &pOutBlock->info);
    }
    if (TSDB_CODE_SUCCESS == code) {
      pResColData->info = oriInfo;
    }
    colDataDestroy(&idata);
    QUERY_CHECK_CODE(code, lino, _return);
  }

_return:
  taosArrayDestroy(pBlockList);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t fillPseudoColsInExprSupp(SExprSupp* pSupp, SSDataBlock* pBlock, const STimeWindow* pWin,
                                        int32_t startOffset, int32_t rows) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  for (int32_t i = 0; i < pSupp->numOfExprs; ++i) {
    SqlFunctionCtx* pCtx = &pSupp->pCtx[i];
    if (!fmIsPseudoColumnFunc(pCtx->functionId)) {
      continue;
    }

    const char* pFuncName = pCtx->pExpr->pExpr->_function.functionName;
    int64_t     val = 0;
    if (strcmp(pFuncName, "_wstart") == 0) {
      val = pWin->skey;
    } else if (strcmp(pFuncName, "_wend") == 0) {
      val = pWin->ekey;
    } else if (strcmp(pFuncName, "_wduration") == 0) {
      val = pWin->ekey - pWin->skey;
    } else {
      continue;
    }

    int32_t slotId = pSupp->pExprInfo[i].base.resSchema.slotId;
    SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
    QUERY_CHECK_NULL(pCol, code, lino, _return, terrno);

    for (int32_t row = 0; row < rows; ++row) {
      code = colDataSetVal(pCol, startOffset + row, (const char*)&val, false);
      QUERY_CHECK_CODE(code, lino, _return);
    }
  }

  return code;

_return:
  qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  return code;
}

static int32_t fillIndefRowsWindowPseudoCols(SOperatorInfo* pOperator, SIndefRowsRuntime* pRuntime,
                                             SSDataBlock* pBlock, const STimeWindow* pWin,
                                             int32_t startOffset, int32_t rows) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  if (rows <= 0) {
    return code;
  }
  code = fillPseudoColsInExprSupp(&pOperator->exprSupp, pBlock, pWin, startOffset, rows);
  QUERY_CHECK_CODE(code, lino, _return);
  if (pRuntime != NULL && pRuntime->projSupp.numOfExprs > 0) {
    code = fillPseudoColsInExprSupp(&pRuntime->projSupp, pBlock, pWin, startOffset, rows);
    QUERY_CHECK_CODE(code, lino, _return);
  }
  return code;
_return:
  qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  return code;
}

int32_t initIndefRowsRuntime(SIndefRowsRuntime* pRuntime, SqlFunctionCtx* pCtx, int32_t numOfExprs, int32_t blockCapacity,
                             SNodeList* pProjs, SFunctionStateStore* pFuncStore) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  if (NULL == pRuntime) {
    return TSDB_CODE_INVALID_PARA;
  }

  pRuntime->blockCapacity = blockCapacity > 0 ? blockCapacity : 4096;

  pRuntime->pOpenStatesMap = tSimpleHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  QUERY_CHECK_NULL(pRuntime->pOpenStatesMap, code, lino, _return, terrno);

  pRuntime->pReadyBlocks = tdListNew(POINTER_BYTES);
  QUERY_CHECK_NULL(pRuntime->pReadyBlocks, code, lino, _return, terrno);

  code = setRowTsColumnOutputInfo(pCtx, numOfExprs, &pRuntime->pPseudoColInfo);
  QUERY_CHECK_CODE(code, lino, _return);

  // Initialize projection support if projection list is provided
  if (pProjs != NULL && LIST_LENGTH(pProjs) > 0) {
    int32_t    numProjs = 0;
    SExprInfo* pProjExprInfo = NULL;
    code = createExprInfo(pProjs, NULL, &pProjExprInfo, &numProjs);
    QUERY_CHECK_CODE(code, lino, _return);
    code = initExprSupp(&pRuntime->projSupp, pProjExprInfo, numProjs, pFuncStore);
    QUERY_CHECK_CODE(code, lino, _return);
    code = collectIndefRowsRecomputeExprs(pRuntime);
    QUERY_CHECK_CODE(code, lino, _return);
  }

  return code;

_return:
  qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  taosArrayDestroy(pRuntime->pRecomputeExprIdx);
  pRuntime->pRecomputeExprIdx = NULL;
  cleanupExprSupp(&pRuntime->projSupp);
  pRuntime->pReadyBlocks = tdListFree(pRuntime->pReadyBlocks);
  tSimpleHashCleanup(pRuntime->pOpenStatesMap);
  pRuntime->pOpenStatesMap = NULL;
  return code;
}

void resetIndefRowsRuntime(SIndefRowsRuntime* pRuntime, SOperatorInfo* pOperator) {
  if (NULL == pRuntime) {
    return;
  }

  if (pRuntime->pReturnedBlock != NULL) {
    blockDataDestroy(pRuntime->pReturnedBlock);
    pRuntime->pReturnedBlock = NULL;
  }

  if (pRuntime->pReadyBlocks != NULL) {
    SListNode* pNode = NULL;
    while ((pNode = tdListPopHead(pRuntime->pReadyBlocks)) != NULL) {
      SSDataBlock* pBlock = *(SSDataBlock**)pNode->data;
      blockDataDestroy(pBlock);
      taosMemoryFree(pNode);
    }
  }

  if (pRuntime->pOpenStatesMap != NULL) {
    int32_t iter = 0;
    void*   pData = NULL;
    while ((pData = tSimpleHashIterate(pRuntime->pOpenStatesMap, pData, &iter)) != NULL) {
      SIndefRowsWindowState* pState = *(SIndefRowsWindowState**)pData;
      destroyIndefRowsWindowState(pOperator, pState);
    }
    tSimpleHashClear(pRuntime->pOpenStatesMap);
  }

  if (pRuntime->pTmpBlock != NULL) {
    blockDataCleanup(pRuntime->pTmpBlock);
  }
}

void cleanupIndefRowsRuntime(SIndefRowsRuntime* pRuntime, SOperatorInfo* pOperator) {
  if (NULL == pRuntime) {
    return;
  }

  resetIndefRowsRuntime(pRuntime, pOperator);
  tSimpleHashCleanup(pRuntime->pOpenStatesMap);
  pRuntime->pOpenStatesMap = NULL;
  pRuntime->pReadyBlocks = tdListFree(pRuntime->pReadyBlocks);
  taosArrayDestroy(pRuntime->pPseudoColInfo);
  pRuntime->pPseudoColInfo = NULL;
  taosArrayDestroy(pRuntime->pRecomputeExprIdx);
  pRuntime->pRecomputeExprIdx = NULL;
  cleanupExprSupp(&pRuntime->projSupp);
  blockDataDestroy(pRuntime->pTmpBlock);
  pRuntime->pTmpBlock = NULL;
}

SIndefRowsWindowState* findIndefRowsWindowState(const SIndefRowsRuntime* pRuntime, uint64_t groupId, TSKEY winSKey) {
  if (NULL == pRuntime || NULL == pRuntime->pOpenStatesMap) {
    return NULL;
  }

  SIndefRowsStateKey key = {.groupId = groupId, .skey = winSKey};
  SIndefRowsWindowState** ppState = tSimpleHashGet(pRuntime->pOpenStatesMap, &key, sizeof(key));
  return ppState ? *ppState : NULL;
}

int32_t applyIndefRowsFuncOnWindowState(SOperatorInfo* pOperator, SIndefRowsRuntime* pRuntime,
                                        SIndefRowsWindowState** ppState, SSDataBlock* pResultTemplate,
                                        uint64_t groupId, const STimeWindow* pWin, SSDataBlock* pInputBlock,
                                        int32_t startRow, int32_t numRows, int32_t inputTsOrder,
                                        int32_t resultRowSize) {
  int32_t                code = TSDB_CODE_SUCCESS;
  int32_t                lino = 0;
  SIndefRowsWindowState* pState = NULL;

  QRY_PARAM_CHECK(ppState);
  if (numRows <= 0) {
    return code;
  }

  if (NULL == pRuntime || NULL == pRuntime->pPseudoColInfo) {
    qError("%s invalid parameter, pRuntime:%p, pPseudoColInfo:%p", __func__, pRuntime, pRuntime ? pRuntime->pPseudoColInfo : NULL);
    return TSDB_CODE_INVALID_PARA;
  }

  // Window pseudo columns referenced inside scalar expressions read the current
  // window range from the thread-local scalar context.
  bool    savedHasWin = gTaskScalarExtra.hasWinInfo;
  int64_t savedWinStart = gTaskScalarExtra.winStartTs;
  int64_t savedWinEnd = gTaskScalarExtra.winEndTs;
  gTaskScalarExtra.hasWinInfo = true;
  gTaskScalarExtra.winStartTs = pWin->skey;
  gTaskScalarExtra.winEndTs = pWin->ekey;

  pState = findIndefRowsWindowState(pRuntime, groupId, pWin->skey);
  if (NULL == pState) {
    code = createIndefRowsWindowState(pRuntime, pResultTemplate, groupId, pWin, resultRowSize, &pState);
    QUERY_CHECK_CODE(code, lino, _return);
    for (int32_t i = 0; i < pOperator->exprSupp.numOfExprs; ++i) {
      pOperator->exprSupp.pCtx[i].pOutput = NULL;
    }
  } else {
    // Only update ekey  -  groupId and skey already matched by find
    pState->win.ekey = pWin->ekey;
    pState->pRow->win.ekey = pWin->ekey;
  }

  code = setResultRowInitCtx(pState->pRow, pOperator->exprSupp.pCtx, pOperator->exprSupp.numOfExprs,
                             pOperator->exprSupp.rowEntryInfoOffset);
  QUERY_CHECK_CODE(code, lino, _return);

  if (NULL == pRuntime->pTmpBlock) {
    code = createOneDataBlock(pInputBlock, false, &pRuntime->pTmpBlock);
    QUERY_CHECK_CODE(code, lino, _return);
  } else {
    blockDataCleanup(pRuntime->pTmpBlock);
  }

  SSDataBlock* pWindowBlock = pRuntime->pTmpBlock;
  code = blockDataEnsureCapacity(pWindowBlock, TMAX(1, numRows));
  QUERY_CHECK_CODE(code, lino, _return);
  code = blockDataMergeNRows(pWindowBlock, pInputBlock, startRow, numRows);
  QUERY_CHECK_CODE(code, lino, _return);

  if (pRuntime->pRecomputeExprIdx != NULL) {
    if (NULL == pState->pCurSrcBlock) {
      code = createOneDataBlock(pWindowBlock, false, &pState->pCurSrcBlock);
      QUERY_CHECK_CODE(code, lino, _return);
    }
    code = blockDataEnsureCapacity(pState->pCurSrcBlock,
                                   (uint32_t)(pState->pCurSrcBlock->info.rows + numRows));
    QUERY_CHECK_CODE(code, lino, _return);
    code = blockDataMergeNRows(pState->pCurSrcBlock, pWindowBlock, 0, numRows);
    QUERY_CHECK_CODE(code, lino, _return);
  }

  pWindowBlock->info.id = pInputBlock->info.id;
  pWindowBlock->info.window = *pWin;
  pWindowBlock->info.scanFlag = pInputBlock->info.scanFlag;
  pWindowBlock->info.dataLoad = pInputBlock->info.dataLoad;

  // Choose exprSupp or projSupp based on projection mode
  if (pRuntime->projSupp.numOfExprs > 0) {
    code = setInputDataBlock(&pRuntime->projSupp, pWindowBlock, inputTsOrder, pWindowBlock->info.scanFlag, false);
  } else {
    code = setInputDataBlock(&pOperator->exprSupp, pWindowBlock, inputTsOrder, pWindowBlock->info.scanFlag, false);
  }
  QUERY_CHECK_CODE(code, lino, _return);

  pState->pCurBlock->info.id = pInputBlock->info.id;
  pState->pCurBlock->info.window = *pWin;
  pState->pCurBlock->info.scanFlag = pInputBlock->info.scanFlag;
  pState->pCurBlock->info.dataLoad = 1;
  code = blockDataEnsureCapacity(pState->pCurBlock, pState->pCurBlock->info.rows + pWindowBlock->info.rows);
  QUERY_CHECK_CODE(code, lino, _return);

  if (pRuntime->projSupp.numOfExprs > 0) {
    // Projection path: evaluate scalar/column/pseudo-column expressions directly.
    // Expressions with nested window pseudo columns are deferred until the window
    // closes (see closeIndefRowsWindowState) so they never run against a temporary
    // window range that may still change or fail validation.
    code = projectApplyFunctionsWithSelect(
        pRuntime->projSupp.pExprInfo, pState->pCurBlock, pWindowBlock,
        pRuntime->projSupp.pCtx, pRuntime->projSupp.numOfExprs,
        NULL, GET_STM_RTINFO(pOperator->pTaskInfo),
        true,   // doSelectFunc = true
        false, // hasIndefRowsFunc = false
        pOperator->pTaskInfo, pRuntime->pRecomputeExprIdx);
  } else {
    // Existing function execution path
    code = projectApplyFunctions(pOperator->exprSupp.pExprInfo, pState->pCurBlock, pWindowBlock,
                               pOperator->exprSupp.pCtx, pOperator->exprSupp.numOfExprs,
                               pRuntime->pPseudoColInfo,
                               GET_STM_RTINFO(pOperator->pTaskInfo), pOperator->pTaskInfo);
  }
  QUERY_CHECK_CODE(code, lino, _return);

  pState->pRow->nOrigRows += numRows;

  // Seal current block if it reached capacity
  if (pState->pCurBlock->info.rows >= pRuntime->blockCapacity) {
    code = tdListAppend(pState->pSealedBlocks, &pState->pCurBlock);
    QUERY_CHECK_CODE(code, lino, _return);
    pState->pCurBlock = NULL;
    if (pState->pCurSrcBlock != NULL) {
      code = tdListAppend(pState->pSealedSrcBlocks, &pState->pCurSrcBlock);
      QUERY_CHECK_CODE(code, lino, _return);
      pState->pCurSrcBlock = NULL;
    }
    code = createOneDataBlock(pResultTemplate, false, &pState->pCurBlock);
    QUERY_CHECK_CODE(code, lino, _return);
  }

  *ppState = pState;

_return:
  gTaskScalarExtra.hasWinInfo = savedHasWin;
  gTaskScalarExtra.winStartTs = savedWinStart;
  gTaskScalarExtra.winEndTs = savedWinEnd;
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }

  return code;
}

int32_t closeIndefRowsWindowState(SOperatorInfo* pOperator, SIndefRowsRuntime* pRuntime, SIndefRowsWindowState* pState) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  if (NULL == pRuntime || NULL == pState) {
    return code;
  }

  STimeWindow win = pState->win;
  if (pOperator->operatorType == QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL) {
    // Convert the internal closed range for all pseudo expressions; preserve the maximum timestamp sentinel.
    if (win.ekey < INT64_MAX) ++win.ekey;
    qDebug("%s INTERVAL pseudo range:[%" PRId64 ",%" PRId64 ") internal end:%" PRId64,
           __func__, win.skey, win.ekey, pState->win.ekey);
  }

  bool    savedHasWin = gTaskScalarExtra.hasWinInfo;
  int64_t savedWinStart = gTaskScalarExtra.winStartTs;
  int64_t savedWinEnd = gTaskScalarExtra.winEndTs;
  gTaskScalarExtra.hasWinInfo = true;
  gTaskScalarExtra.winStartTs = win.skey;
  gTaskScalarExtra.winEndTs = win.ekey;

  // Phase 1: Seal current block into sealed list (so all blocks are in one place)
  if (pState->pCurBlock != NULL && pState->pCurBlock->info.rows > 0) {
    code = tdListAppend(pState->pSealedBlocks, &pState->pCurBlock);
    QUERY_CHECK_CODE(code, lino, _error);
    pState->pCurBlock = NULL;
    if (pState->pCurSrcBlock != NULL) {
      code = tdListAppend(pState->pSealedSrcBlocks, &pState->pCurSrcBlock);
      QUERY_CHECK_CODE(code, lino, _error);
      pState->pCurSrcBlock = NULL;
    }
  } else {
    blockDataDestroy(pState->pCurBlock);
    pState->pCurBlock = NULL;
    blockDataDestroy(pState->pCurSrcBlock);
    pState->pCurSrcBlock = NULL;
  }

  // Phase 2: Process each block  -  fill pseudo cols, filter, push to readyBlocks
  SListNode* pNode = NULL;
  while ((pNode = tdListPopHead(pState->pSealedBlocks)) != NULL) {
    SSDataBlock* pBlock = *(SSDataBlock**)pNode->data;
    taosMemoryFree(pNode);

    SSDataBlock* pSrcBlock = NULL;
    if (pState->pSealedSrcBlocks != NULL) {
      SListNode* pSrcNode = tdListPopHead(pState->pSealedSrcBlocks);
      if (pSrcNode != NULL) {
        pSrcBlock = *(SSDataBlock**)pSrcNode->data;
        taosMemoryFree(pSrcNode);
      }
    }
    if (pSrcBlock != NULL) {
      code = recomputeIndefRowsProjection(pOperator, pRuntime, pBlock, pSrcBlock, &win);
      blockDataDestroy(pSrcBlock);
      if (code != TSDB_CODE_SUCCESS) {
        blockDataDestroy(pBlock);
        qError("%s recompute projection failed since %s", __func__, tstrerror(code));
        goto _cleanup;
      }
    }

    code = fillIndefRowsWindowPseudoCols(pOperator, pRuntime, pBlock, &win, 0, pBlock->info.rows);
    if (code != TSDB_CODE_SUCCESS) {
      blockDataDestroy(pBlock);
      qError("%s fillPseudoCols failed since %s", __func__, tstrerror(code));
      goto _cleanup;
    }

    if (pOperator->exprSupp.pFilterInfo != NULL) {
      code = doFilter(pBlock, pOperator->exprSupp.pFilterInfo, NULL, NULL);
      if (code != TSDB_CODE_SUCCESS) {
        blockDataDestroy(pBlock);
        qError("%s doFilter failed since %s", __func__, tstrerror(code));
        goto _cleanup;
      }
    }

    if (pBlock->info.rows > 0) {
      code = tdListAppend(pRuntime->pReadyBlocks, &pBlock);
      if (code != TSDB_CODE_SUCCESS) {
        blockDataDestroy(pBlock);
        qError("%s append readyBlocks failed since %s", __func__, tstrerror(code));
        goto _cleanup;
      }
    } else {
      blockDataDestroy(pBlock);
    }
  }

  // Phase 3: All succeeded  -  remove from open states and destroy the state shell
  removeIndefRowsOpenState(pRuntime->pOpenStatesMap, pState);
  cleanupIndefRowsResultRow(pOperator, pState->pRow);
  taosMemoryFreeClear(pState->pRow);
  pState->pSealedBlocks = tdListFree(pState->pSealedBlocks);
  destroyIndefRowsBlockList(&pState->pSealedSrcBlocks);
  taosMemoryFreeClear(pState);

  gTaskScalarExtra.hasWinInfo = savedHasWin;
  gTaskScalarExtra.winStartTs = savedWinStart;
  gTaskScalarExtra.winEndTs = savedWinEnd;
  return TSDB_CODE_SUCCESS;

_error:
  // Seal failed  -  state still intact in openStates, let dropAll clean up
  qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  gTaskScalarExtra.hasWinInfo = savedHasWin;
  gTaskScalarExtra.winStartTs = savedWinStart;
  gTaskScalarExtra.winEndTs = savedWinEnd;
  return code;

_cleanup:
  // Some blocks already pushed to readyBlocks (they'll be consumed normally).
  // Remaining blocks still in pSealedBlocks  -  destroy them along with state.
  removeIndefRowsOpenState(pRuntime->pOpenStatesMap, pState);
  destroyIndefRowsWindowState(pOperator, pState);
  gTaskScalarExtra.hasWinInfo = savedHasWin;
  gTaskScalarExtra.winStartTs = savedWinStart;
  gTaskScalarExtra.winEndTs = savedWinEnd;
  return code;
}

static int32_t indefRowsStateCmpAsc(const void* a, const void* b) {
  const SIndefRowsWindowState* s1 = *(const SIndefRowsWindowState* const*)a;
  const SIndefRowsWindowState* s2 = *(const SIndefRowsWindowState* const*)b;
  if (s1->groupId != s2->groupId) {
    return s1->groupId < s2->groupId ? -1 : 1;
  }
  if (s1->win.skey != s2->win.skey) {
    return s1->win.skey < s2->win.skey ? -1 : 1;
  }
  return 0;
}

int32_t closeAllIndefRowsWindowStates(SOperatorInfo* pOperator, SIndefRowsRuntime* pRuntime) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  if (NULL == pRuntime || NULL == pRuntime->pOpenStatesMap) {
    return code;
  }

  // Collect all states first since closeIndefRowsWindowState removes from the map
  int32_t numOpen = tSimpleHashGetSize(pRuntime->pOpenStatesMap);
  if (numOpen == 0) {
    return code;
  }

  SArray* pStates = taosArrayInit(numOpen, POINTER_BYTES);
  QUERY_CHECK_NULL(pStates, code, lino, _return, terrno);

  int32_t iter = 0;
  void*   pData = NULL;
  while ((pData = tSimpleHashIterate(pRuntime->pOpenStatesMap, pData, &iter)) != NULL) {
    SIndefRowsWindowState* pState = *(SIndefRowsWindowState**)pData;
    QUERY_CHECK_NULL(taosArrayPush(pStates, &pState), code, lino, _return, terrno);
  }

  taosSort(pStates->pData, taosArrayGetSize(pStates), POINTER_BYTES, indefRowsStateCmpAsc);

  for (int32_t i = 0; i < taosArrayGetSize(pStates); ++i) {
    SIndefRowsWindowState* pState = taosArrayGetP(pStates, i);
    code = closeIndefRowsWindowState(pOperator, pRuntime, pState);
    QUERY_CHECK_CODE(code, lino, _return);
  }

_return:
  taosArrayDestroy(pStates);
  if (code != TSDB_CODE_SUCCESS) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

void dropIndefRowsWindowState(SOperatorInfo* pOperator, SIndefRowsRuntime* pRuntime, SIndefRowsWindowState* pState) {
  if (NULL == pRuntime || NULL == pState) {
    return;
  }

  removeIndefRowsOpenState(pRuntime->pOpenStatesMap, pState);
  destroyIndefRowsWindowState(pOperator, pState);
}

void dropAllIndefRowsWindowStates(SOperatorInfo* pOperator, SIndefRowsRuntime* pRuntime) {
  if (NULL == pRuntime || NULL == pRuntime->pOpenStatesMap) {
    return;
  }

  int32_t openCount = tSimpleHashGetSize(pRuntime->pOpenStatesMap);
  if (openCount > 0) {
    qDebug("%s dropping %d unclosed indefRows window state(s)", GET_TASKID(pOperator->pTaskInfo), openCount);
  }

  int32_t iter = 0;
  void*   pData = NULL;
  while ((pData = tSimpleHashIterate(pRuntime->pOpenStatesMap, pData, &iter)) != NULL) {
    SIndefRowsWindowState* pState = *(SIndefRowsWindowState**)pData;
    destroyIndefRowsWindowState(pOperator, pState);
  }
  tSimpleHashClear(pRuntime->pOpenStatesMap);
}

SSDataBlock* getNextIndefRowsResultBlock(SIndefRowsRuntime* pRuntime, SOperatorInfo* pOperator) {
  if (NULL == pRuntime) {
    return NULL;
  }

  if (pRuntime->pReturnedBlock != NULL) {
    blockDataDestroy(pRuntime->pReturnedBlock);
    pRuntime->pReturnedBlock = NULL;
  }

  if (NULL == pRuntime->pReadyBlocks) {
    return NULL;
  }

  while (listNEles(pRuntime->pReadyBlocks) > 0) {
    SListNode* pNode = tdListPopHead(pRuntime->pReadyBlocks);
    if (NULL == pNode) {
      return NULL;
    }

    SSDataBlock* pBlock = *(SSDataBlock**)pNode->data;
    taosMemoryFree(pNode);
    if (NULL == pBlock) {
      continue;
    }

    if (pBlock->info.rows > 0) {
      pBlock->info.version = pOperator->pTaskInfo->version;
      pBlock->info.dataLoad = 1;
      pRuntime->pReturnedBlock = pBlock;
      return pBlock;
    }

    blockDataDestroy(pBlock);
  }

  return NULL;
}

void cleanupExprSupp(SExprSupp* pSupp) {
  destroySqlFunctionCtx(pSupp->pCtx, pSupp->pExprInfo, pSupp->numOfExprs);
  if (pSupp->pExprInfo != NULL) {
    destroyExprInfo(pSupp->pExprInfo, pSupp->numOfExprs);
    taosMemoryFreeClear(pSupp->pExprInfo);
  }

  if (pSupp->pFilterInfo != NULL) {
    filterFreeInfo(pSupp->pFilterInfo);
    pSupp->pFilterInfo = NULL;
  }

  taosMemoryFree(pSupp->rowEntryInfoOffset);
  memset(pSupp, 0, sizeof(SExprSupp));
}

void cleanupExprSuppWithoutFilter(SExprSupp* pSupp) {
  destroySqlFunctionCtx(pSupp->pCtx, pSupp->pExprInfo, pSupp->numOfExprs);
  if (pSupp->pExprInfo != NULL) {
    destroyExprInfo(pSupp->pExprInfo, pSupp->numOfExprs);
    taosMemoryFreeClear(pSupp->pExprInfo);
  }

  taosMemoryFreeClear(pSupp->rowEntryInfoOffset);
  pSupp->numOfExprs = 0;
  pSupp->hasWindowOrGroup = false;
  pSupp->pCtx = NULL;
}

void cleanupBasicInfo(SOptrBasicInfo* pInfo) {
  blockDataDestroy(pInfo->pRes);
  pInfo->pRes = NULL;
}

bool groupbyTbname(SNodeList* pGroupList) {
  bool   bytbname = false;
  SNode* pNode = NULL;
  FOREACH(pNode, pGroupList) {
    if (pNode->type == QUERY_NODE_FUNCTION) {
      bytbname = (strcmp(((struct SFunctionNode*)pNode)->functionName, "tbname") == 0);
      break;
    }
  }
  return bytbname;
}

int32_t createDataSinkParam(SDataSinkNode* pNode, void** pParam, SExecTaskInfo* pTask, SReadHandle* readHandle) {
  switch (pNode->type) {
    case QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT: {
      SInserterParam* pInserterParam = taosMemoryCalloc(1, sizeof(SInserterParam));
      if (NULL == pInserterParam) {
        return terrno;
      }
      pInserterParam->readHandle = readHandle;

      *pParam = pInserterParam;
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_DELETE: {
      SDeleterParam* pDeleterParam = taosMemoryCalloc(1, sizeof(SDeleterParam));
      if (NULL == pDeleterParam) {
        return terrno;
      }

      SArray* pInfoList = NULL;
      int32_t code = getTableListInfo(pTask, &pInfoList);
      if (code != TSDB_CODE_SUCCESS || pInfoList == NULL) {
        taosMemoryFree(pDeleterParam);
        return code;
      }

      STableListInfo* pTableListInfo = taosArrayGetP(pInfoList, 0);
      taosArrayDestroy(pInfoList);

      pDeleterParam->suid = tableListGetSuid(pTableListInfo);

      // TODO extract uid list
      int32_t numOfTables = 0;
      code = tableListGetSize(pTableListInfo, &numOfTables);
      if (code != TSDB_CODE_SUCCESS) {
        qError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
        taosMemoryFree(pDeleterParam);
        return code;
      }

      pDeleterParam->pUidList = taosArrayInit(numOfTables, sizeof(uint64_t));
      if (NULL == pDeleterParam->pUidList) {
        taosMemoryFree(pDeleterParam);
        return terrno;
      }

      for (int32_t i = 0; i < numOfTables; ++i) {
        STableKeyInfo* pTable = tableListGetInfo(pTableListInfo, i);
        if (!pTable) {
          taosArrayDestroy(pDeleterParam->pUidList);
          taosMemoryFree(pDeleterParam);
          return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        }
        void* tmp = taosArrayPush(pDeleterParam->pUidList, &pTable->uid);
        if (!tmp) {
          taosArrayDestroy(pDeleterParam->pUidList);
          taosMemoryFree(pDeleterParam);
          return terrno;
        }
      }

      *pParam = pDeleterParam;
      break;
    }
    default:
      break;
  }

  return TSDB_CODE_SUCCESS;
}

void streamOpReleaseState(SOperatorInfo* pOperator) {
  SOperatorInfo* downstream = pOperator->pDownstream[0];
  if (downstream->fpSet.releaseStreamStateFn) {
    downstream->fpSet.releaseStreamStateFn(downstream);
  }
}

void streamOpReloadState(SOperatorInfo* pOperator) {
  SOperatorInfo* downstream = pOperator->pDownstream[0];
  if (downstream->fpSet.reloadStreamStateFn) {
    downstream->fpSet.reloadStreamStateFn(downstream);
  }
}

void freeOperatorParamImpl(SOperatorParam* pParam, SOperatorParamType type) {
  int32_t childrenNum = taosArrayGetSize(pParam->pChildren);
  for (int32_t i = 0; i < childrenNum; ++i) {
    SOperatorParam* pChild = taosArrayGetP(pParam->pChildren, i);
    freeOperatorParam(pChild, type);
  }

  taosArrayDestroy(pParam->pChildren);
  pParam->pChildren = NULL;

  taosMemoryFreeClear(pParam->value);

  taosMemoryFree(pParam);
}

void freeExchangeGetBasicOperatorParam(void* pParam) {
  SExchangeOperatorBasicParam* pBasic = (SExchangeOperatorBasicParam*)pParam;
  if (pBasic->uidList) {
    taosArrayDestroy(pBasic->uidList);
    pBasic->uidList = NULL;
  }
  if (pBasic->orgTbInfo) {
    taosArrayDestroy(pBasic->orgTbInfo->colMap);
    taosMemoryFreeClear(pBasic->orgTbInfo);
  }
  if (pBasic->batchOrgTbInfo) {
    taosArrayDestroyEx(pBasic->batchOrgTbInfo, destroySOrgTbInfo);
    pBasic->batchOrgTbInfo = NULL;
  }
  if (pBasic->tagList) {
    taosArrayDestroyEx(pBasic->tagList, destroyTagVal);
    pBasic->tagList = NULL;
  }
  if (pBasic->sysScanReqs) {
    taosArrayDestroy(pBasic->sysScanReqs);
    pBasic->sysScanReqs = NULL;
  }
}

void freeExchangeGetOperatorParam(SOperatorParam* pParam) {
  SExchangeOperatorParam* pExcParam = (SExchangeOperatorParam*)pParam->value;
  if (pExcParam->multiParams) {
    SExchangeOperatorBatchParam* pExcBatch = (SExchangeOperatorBatchParam*)pParam->value;
    tSimpleHashSetFreeFp(pExcBatch->pBatchs, freeExchangeGetBasicOperatorParam);
    tSimpleHashCleanup(pExcBatch->pBatchs);
  } else {
    freeExchangeGetBasicOperatorParam(&pExcParam->basic);
  }

  freeOperatorParamImpl(pParam, OP_GET_PARAM);
}

void freeExchangeNotifyOperatorParam(SOperatorParam* pParam) { freeOperatorParamImpl(pParam, OP_NOTIFY_PARAM); }

void freeGroupCacheGetOperatorParam(SOperatorParam* pParam) { freeOperatorParamImpl(pParam, OP_GET_PARAM); }

void freeGroupCacheNotifyOperatorParam(SOperatorParam* pParam) { freeOperatorParamImpl(pParam, OP_NOTIFY_PARAM); }

void freeMergeJoinGetOperatorParam(SOperatorParam* pParam) { freeOperatorParamImpl(pParam, OP_GET_PARAM); }

void freeMergeJoinNotifyOperatorParam(SOperatorParam* pParam) { freeOperatorParamImpl(pParam, OP_NOTIFY_PARAM); }

void freeTagScanGetOperatorParam(SOperatorParam* pParam) { freeOperatorParamImpl(pParam, OP_GET_PARAM); }

void freeSysTableScanGetOperatorParam(SOperatorParam* pParam) {
  SSysTableScanOperatorParam* pSysScan = (SSysTableScanOperatorParam*)pParam->value;
  if (pSysScan != NULL) {
    taosArrayDestroy(pSysScan->pVtbRefReqs);
    pSysScan->pVtbRefReqs = NULL;
  }
  freeOperatorParamImpl(pParam, OP_GET_PARAM);
}

void freeMergeGetOperatorParam(SOperatorParam* pParam) { freeOperatorParamImpl(pParam, OP_GET_PARAM); }

void freeDynQueryCtrlGetOperatorParam(SOperatorParam* pParam) { freeOperatorParamImpl(pParam, OP_GET_PARAM); }

void freeDynQueryCtrlNotifyOperatorParam(SOperatorParam* pParam) { freeOperatorParamImpl(pParam, OP_NOTIFY_PARAM); }

void freeInterpFuncGetOperatorParam(SOperatorParam* pParam) {
  freeOperatorParamImpl(pParam, OP_GET_PARAM);
}

void freeInterpFuncNotifyOperatorParam(SOperatorParam* pParam) {
  freeOperatorParamImpl(pParam, OP_NOTIFY_PARAM);
}

void freeTableScanGetOperatorParam(SOperatorParam* pParam) {
  STableScanOperatorParam* pTableScanParam =
    (STableScanOperatorParam*)pParam->value;
  taosArrayDestroy(pTableScanParam->pUidList);
  if (pTableScanParam->pOrgTbInfo) {
    taosArrayDestroy(pTableScanParam->pOrgTbInfo->colMap);
    taosMemoryFreeClear(pTableScanParam->pOrgTbInfo);
  }
  if (pTableScanParam->pBatchTbInfo) {
    for (int32_t i = 0;
      i < taosArrayGetSize(pTableScanParam->pBatchTbInfo); ++i) {
      SOrgTbInfo* pOrgTbInfo =
        (SOrgTbInfo*)taosArrayGet(pTableScanParam->pBatchTbInfo, i);
      taosArrayDestroy(pOrgTbInfo->colMap);
    }
    taosArrayDestroy(pTableScanParam->pBatchTbInfo);
    pTableScanParam->pBatchTbInfo = NULL;
  }
  if (pTableScanParam->pTagList) {
    for (int32_t i = 0;
      i < taosArrayGetSize(pTableScanParam->pTagList); ++i) {
      STagVal* pTagVal =
        (STagVal*)taosArrayGet(pTableScanParam->pTagList, i);
      if (IS_VAR_DATA_TYPE(pTagVal->type)) {
        taosMemoryFreeClear(pTagVal->pData);
      }
    }
    taosArrayDestroy(pTableScanParam->pTagList);
    pTableScanParam->pTagList = NULL;
  }
  freeOperatorParamImpl(pParam, OP_GET_PARAM);
}

void freeTableScanNotifyOperatorParam(SOperatorParam* pParam) { freeOperatorParamImpl(pParam, OP_NOTIFY_PARAM); }

void freeTagScanNotifyOperatorParam(SOperatorParam* pParam) { freeOperatorParamImpl(pParam, OP_NOTIFY_PARAM); }

void freeMergeNotifyOperatorParam(SOperatorParam* pParam) { freeOperatorParamImpl(pParam, OP_NOTIFY_PARAM); }

void freeSysScanNotifyOperatorParam(SOperatorParam* pParam) { freeOperatorParamImpl(pParam, OP_NOTIFY_PARAM); }

void freeOpParamItem(void* pItem) {
  SOperatorParam* pParam = *(SOperatorParam**)pItem;
  if (pParam == NULL) return;
  pParam->reUse = false;
  freeOperatorParam(pParam, OP_GET_PARAM);
}

static void destroyRefColIdGroupParam(void* info) {
  SRefColIdGroup* pGroup = (SRefColIdGroup*)info;
  if (pGroup && pGroup->pSlotIdList) {
    taosArrayDestroy(pGroup->pSlotIdList);
    pGroup->pSlotIdList = NULL;
  }
}

void freeExternalWindowGetOperatorParam(SOperatorParam* pParam) {
  SExternalWindowOperatorParam *pExtParam = (SExternalWindowOperatorParam*)pParam->value;
  taosArrayDestroy(pExtParam->ExtWins);
  taosArrayDestroy(pExtParam->pNullOutputSlots);
  for (int32_t i = 0; i < taosArrayGetSize(pParam->pChildren); i++) {
    SOperatorParam* pChild = *(SOperatorParam**)taosArrayGet(pParam->pChildren, i);
    pChild->reUse = false;
  }
  freeOperatorParamImpl(pParam, OP_GET_PARAM);
}

void freeVirtualTableScanGetOperatorParam(SOperatorParam* pParam) {
  SVTableScanOperatorParam* pVTableScanParam = (SVTableScanOperatorParam*)pParam->value;
  taosArrayDestroyEx(pVTableScanParam->pOpParamArray, freeOpParamItem);
  taosArrayDestroyEx(pVTableScanParam->pForeignParamArray, freeOpParamItem);
  if (pVTableScanParam->pRefColGroups) {
    taosArrayDestroyEx(pVTableScanParam->pRefColGroups, destroyRefColIdGroupParam);
    pVTableScanParam->pRefColGroups = NULL;
  }
  if (pVTableScanParam->pResolvedTags) {
    taosArrayDestroyEx(pVTableScanParam->pResolvedTags, destroyTagVal);
    pVTableScanParam->pResolvedTags = NULL;
  }
  if (pVTableScanParam->pTagScanOp) {
    pVTableScanParam->pTagScanOp->reUse = false;
    freeOperatorParam(pVTableScanParam->pTagScanOp, OP_GET_PARAM);
    pVTableScanParam->pTagScanOp = NULL;
  }
  freeOperatorParamImpl(pParam, OP_GET_PARAM);
}

void freeVTableScanNotifyOperatorParam(SOperatorParam* pParam) { freeOperatorParamImpl(pParam, OP_NOTIFY_PARAM); }

void freeExternalWindowNotifyOperatorParam(SOperatorParam* pParam) { freeOperatorParamImpl(pParam, OP_NOTIFY_PARAM); }

void freeOperatorParam(SOperatorParam* pParam, SOperatorParamType type) {
  if (NULL == pParam || pParam->reUse) {
    return;
  }

  // Decoding publishes the outer parameter before its operator-specific value
  // is allocated. A nested OOM can therefore hand us a zero-initialized object
  // with value == NULL. No operator-specific resources exist in that state, but
  // already-decoded children still need to be released.
  if (pParam->value == NULL) {
    freeOperatorParamImpl(pParam, type);
    return;
  }

  switch (pParam->opType) {
    case QUERY_NODE_PHYSICAL_PLAN_EXCHANGE:
      type == OP_GET_PARAM ? freeExchangeGetOperatorParam(pParam) : freeExchangeNotifyOperatorParam(pParam);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE:
      type == OP_GET_PARAM ? freeGroupCacheGetOperatorParam(pParam) : freeGroupCacheNotifyOperatorParam(pParam);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN:
      type == OP_GET_PARAM ? freeMergeJoinGetOperatorParam(pParam) : freeMergeJoinNotifyOperatorParam(pParam);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
      type == OP_GET_PARAM ? freeTableScanGetOperatorParam(pParam) : freeTableScanNotifyOperatorParam(pParam);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN:
      type == OP_GET_PARAM ? freeVirtualTableScanGetOperatorParam(pParam) : freeVTableScanNotifyOperatorParam(pParam);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN:
      type == OP_GET_PARAM ? freeTagScanGetOperatorParam(pParam) : freeTagScanNotifyOperatorParam(pParam);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TAG_REF_SOURCE:
      // TagRefSource uses the same param free function as TagScan
      type == OP_GET_PARAM ? freeTagScanGetOperatorParam(pParam) : freeTagScanNotifyOperatorParam(pParam);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN:
      type == OP_GET_PARAM ? freeSysTableScanGetOperatorParam(pParam) : freeSysScanNotifyOperatorParam(pParam);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
      type == OP_GET_PARAM ? freeMergeGetOperatorParam(pParam) : freeMergeNotifyOperatorParam(pParam);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL:
      type == OP_GET_PARAM ? freeExternalWindowGetOperatorParam(pParam) : freeExternalWindowNotifyOperatorParam(pParam);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL:
      type == OP_GET_PARAM ? freeDynQueryCtrlGetOperatorParam(pParam) : freeDynQueryCtrlNotifyOperatorParam(pParam);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN: {
      // External-window range dispatch stores SDynQueryCtrlOperatorParam in a
      // childless sentinel whose downstreamIdx stays -1.  Other childless
      // forms own SForeignScanOperatorParam deeply.
      if (pParam->downstreamIdx == -1 || pParam->pChildren != NULL) {
        freeOperatorParamImpl(pParam, type);
        break;
      }
      SForeignScanOperatorParam* pFsParam = (SForeignScanOperatorParam*)pParam->value;
      if (pFsParam) {
        taosArrayDestroy(pFsParam->colMap);
        taosMemoryFreeClear(pFsParam->tagCond);
        taosMemoryFreeClear(pFsParam->filterCondJson);
        nodesDestroyNode(pFsParam->pPushedCond);
        if (pFsParam->pBatchTables) {
          for (int32_t i = 0; i < taosArrayGetSize(pFsParam->pBatchTables); ++i) {
            SForeignTableInfo* pTable = taosArrayGet(pFsParam->pBatchTables, i);
            taosArrayDestroy(pTable->colMap);
            taosMemoryFreeClear(pTable->tagCond);
            taosMemoryFreeClear(pTable->filterCondJson);
            taosMemoryFreeClear(pTable->pPushedCondJson);
            nodesDestroyNode(pTable->pPushedCond);
            taosArrayDestroyEx(pTable->pVtbTagList, destroyTagVal);
          }
          taosArrayDestroy(pFsParam->pBatchTables);
        }
      }
      freeOperatorParamImpl(pParam, type);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC:
      type == OP_GET_PARAM ? freeInterpFuncGetOperatorParam(pParam) : freeInterpFuncNotifyOperatorParam(pParam);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION:
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
      freeOperatorParamImpl(pParam, type);
      break;
    default:
      qError("%s unsupported op %d param, param type %d, param:%p value:%p children:%p reuse:%d",
             __func__, pParam->opType, type, pParam, pParam->value, pParam->pChildren, pParam->reUse);
      break;
  }
}

void freeResetOperatorParams(struct SOperatorInfo* pOperator, SOperatorParamType type, bool allFree) {
  SOperatorParam**  ppParam = NULL;
  SOperatorParam*** pppDownstramParam = NULL;
  switch (type) {
    case OP_GET_PARAM:
      ppParam = &pOperator->pOperatorGetParam;
      pppDownstramParam = &pOperator->pDownstreamGetParams;
      break;
    case OP_NOTIFY_PARAM:
      ppParam = &pOperator->pOperatorNotifyParam;
      pppDownstramParam = &pOperator->pDownstreamNotifyParams;
      break;
    default:
      return;
  }

  if (*ppParam) {
    if (allFree) (*ppParam)->reUse = false;

    // Before freeing VTableScan param (which owns exchange params in pOpParamArray),
    // null out downstream operators' stale pOperatorGetParam references to those
    // exchange params.  This prevents double-free when downstream operators are
    // destroyed in the next phase of destroyOperator.
    if (allFree && type == OP_GET_PARAM &&
        (*ppParam)->opType == QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN &&
        pOperator->pDownstream) {
      for (int32_t d = 0; d < pOperator->numOfDownstream; ++d) {
        if (pOperator->pDownstream[d]) {
          pOperator->pDownstream[d]->pOperatorGetParam = NULL;
        }
      }
    }

    qDebug("%s free self param, operator:%s type:%d paramType:%d param:%p", __func__, pOperator->name,
           pOperator->operatorType, type, *ppParam);
    freeOperatorParam(*ppParam, type);
    *ppParam = NULL;
  }

  if (*pppDownstramParam) {
    for (int32_t i = 0; i < pOperator->numOfDownstream; ++i) {
      if ((*pppDownstramParam)[i]) {
        if (allFree) (*pppDownstramParam)[i]->reUse = false;
        qDebug("%s free downstream param, operator:%s type:%d idx:%d downstream:%s paramType:%d param:%p", __func__,
               pOperator->name, pOperator->operatorType, i, pOperator->pDownstream[i]->name, type,
               (*pppDownstramParam)[i]);
        freeOperatorParam((*pppDownstramParam)[i], type);
        (*pppDownstramParam)[i] = NULL;
      }
    }
    if (allFree) {
      taosMemoryFreeClear(*pppDownstramParam);
    }
  }
}

FORCE_INLINE int32_t getNextBlockFromDownstreamImpl(struct SOperatorInfo* pOperator, int32_t idx, bool clearParam,
                                                    SSDataBlock** pResBlock) {
  QRY_PARAM_CHECK(pResBlock);

  int32_t code = 0;
  if (pOperator->pDownstreamGetParams && pOperator->pDownstreamGetParams[idx]) {
    SOperatorParam* pGetParam = pOperator->pDownstreamGetParams[idx];
    bool            detachedOneShot = isDetachedScanTimeRangeParam(pGetParam);
    if (detachedOneShot) {
      pOperator->pDownstreamGetParams[idx] = NULL;
    }
    qDebug("DynOp: op %s start to get block from downstream %s", pOperator->name, pOperator->pDownstream[idx]->name);
    code = pOperator->pDownstream[idx]->fpSet.getNextExtFn(pOperator->pDownstream[idx], pGetParam, pResBlock);
    if (!detachedOneShot && clearParam && (code == 0)) {
      qDebug("%s clear downstream param, operator:%s type:%d idx:%d downstream:%s param:%p", __func__,
             pOperator->name, pOperator->operatorType, idx, pOperator->pDownstream[idx]->name,
             pOperator->pDownstreamGetParams[idx]);
      freeOperatorParam(pOperator->pDownstreamGetParams[idx], OP_GET_PARAM);
      pOperator->pDownstreamGetParams[idx] = NULL;
    }

    if (code) {
      qError("failed to get next data block from upstream at %s, line:%d code:%s", __func__, __LINE__, tstrerror(code));
    }
    return code;
  }

  code = pOperator->pDownstream[idx]->fpSet.getNextFn(pOperator->pDownstream[idx], pResBlock);
  if (code) {
    qError("failed to get next data block from upstream at %s, %d code:%s", __func__, __LINE__, tstrerror(code));
  }
  return code;
}

bool compareVal(const char* v, const SStateKeys* pKey) {
  if (IS_VAR_DATA_TYPE(pKey->type)) {
    if (IS_STR_DATA_BLOB(pKey->type)) {
      if (blobDataLen(v) != blobDataLen(pKey->pData)) {
        return false;
      } else {
        return memcmp(blobDataVal(v), blobDataVal(pKey->pData), blobDataLen(v)) == 0;
      }
    } else {
      if (varDataLen(v) != varDataLen(pKey->pData)) {
        return false;
      } else {
        return memcmp(varDataVal(v), varDataVal(pKey->pData), varDataLen(v)) == 0;
      }
    }
  } else {
    return memcmp(pKey->pData, v, pKey->bytes) == 0;
  }
}

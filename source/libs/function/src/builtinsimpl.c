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

#include "builtinsimpl.h"
#include "cJSON.h"
#include "decimal.h"
#include "function.h"
#include "functionMgt.h"
#include "functionResInfoInt.h"
#include "geosWrapper.h"
#include "query.h"
#include "querynodes.h"
#include "scalar.h"
#include "tanalytics.h"
#include "tarray.h"
#include "tcompare.h"
#include "tdataformat.h"
#include "tdatablock.h"
#include "tdigest.h"
#include "tfunctionInt.h"
#include "tglobal.h"
#include "thash.h"
#include "thistogram.h"
#include "tpercentile.h"
#include "spillDistinctSet.h"
#include "tsimplehash.h"
#include "ttime.h"
#include "ttypes.h"
#include "wideInteger.h"

bool ignoreNegative(int8_t ignoreOption) { return (ignoreOption & 0x1) == 0x1; }
bool ignoreNull(int8_t ignoreOption) { return (ignoreOption & 0x2) == 0x2; }

typedef enum {
  APERCT_ALGO_UNKNOWN = 0,
  APERCT_ALGO_DEFAULT,
  APERCT_ALGO_TDIGEST,
} EAPerctAlgoType;

typedef enum { UNKNOWN_BIN = 0, USER_INPUT_BIN, LINEAR_BIN, LOG_BIN } EHistoBinType;

typedef enum {
  STATE_OPER_INVALID = 0,
  STATE_OPER_LT,
  STATE_OPER_GT,
  STATE_OPER_LE,
  STATE_OPER_GE,
  STATE_OPER_NE,
  STATE_OPER_EQ,
} EStateOperType;

#define SET_VAL(_info, numOfElem, res) \
  do {                                 \
    if ((numOfElem) <= 0) {            \
      break;                           \
    }                                  \
    (_info)->numOfRes = (res);         \
  } while (0)

#define GET_TS_LIST(x)    ((TSKEY*)((x)->ptsList))
#define GET_TS_DATA(x, y) (GET_TS_LIST(x)[(y)])

#define DO_UPDATE_SUBSID_RES(ctx, ts)                          \
  do {                                                         \
    for (int32_t _i = 0; _i < (ctx)->subsidiaries.num; ++_i) { \
      SqlFunctionCtx* __ctx = (ctx)->subsidiaries.pCtx[_i];    \
      if (__ctx->functionId == FUNCTION_TS_DUMMY) {            \
        __ctx->tag.i = (ts);                                   \
        __ctx->tag.nType = TSDB_DATA_TYPE_BIGINT;              \
      }                                                        \
      __ctx->fpSet.process(__ctx);                             \
    }                                                          \
  } while (0)

#define UPDATE_DATA(ctx, left, right, num, sign, _ts) \
  do {                                                \
    if (((left) < (right)) ^ (sign)) {                \
      (left) = (right);                               \
      DO_UPDATE_SUBSID_RES(ctx, _ts);                 \
      (num) += 1;                                     \
    }                                                 \
  } while (0)

#define LOOPCHECK_N(val, _col, ctx, _t, _nrow, _start, sign, num)        \
  do {                                                                   \
    _t* d = (_t*)((_col)->pData);                                        \
    for (int32_t i = (_start); i < (_nrow) + (_start); ++i) {            \
      if (((_col)->hasNull) && colDataIsNull_f((_col)->nullbitmap, i)) { \
        continue;                                                        \
      }                                                                  \
      TSKEY ts = (ctx)->ptsList != NULL ? GET_TS_DATA(ctx, i) : 0;       \
      UPDATE_DATA(ctx, val, d[i], num, sign, ts);                        \
    }                                                                    \
  } while (0)

#define LIST_ADD_N(_res, _col, _start, _rows, _t, numOfElem)                  \
  do {                                                                        \
    _t*        d = (_t*)(_col->pData);                                        \
    int32_t    start_ = (_start);                                             \
    int32_t    end_ = start_ + (_rows);                                       \
    bool       hasNull_ = (_col)->hasNull;                                    \
    if (!hasNull_) {                                                          \
      for (int32_t i = start_; i < end_; ++i) {                               \
        (_res) += (d)[i];                                                     \
        (numOfElem)++;                                                        \
      }                                                                       \
    } else {                                                                  \
      for (int32_t i = start_; i < end_; ++i) {                               \
        if (colDataIsNull_f(_col, i)) {                                       \
          continue;                                                           \
        }                                                                     \
        (_res) += (d)[i];                                                     \
        (numOfElem)++;                                                        \
      }                                                                       \
    }                                                                         \
  } while (0)

#define LIST_ADD_DECIMAL_N(_res, _col, _start, _rows, _t, numOfElem)                                  \
  do {                                                                                                \
    _t*                d = (_t*)(_col->pData);                                                        \
    const SDecimalOps* pOps = getDecimalOps(TSDB_DATA_TYPE_DECIMAL);                                  \
    for (int32_t i = (_start); i < (_rows) + (_start); ++i) {                                         \
      if (((_col)->hasNull) && colDataIsNull_f(_col, i)) {                                            \
        continue;                                                                                     \
      };                                                                                              \
      overflow = overflow || decimal128AddCheckOverflow((Decimal*)_res, d + i, DECIMAL_WORD_NUM(_t)); \
      if (overflow) break;                                                                            \
      pOps->add(_res, d + i, DECIMAL_WORD_NUM(_t));                                                   \
      (numOfElem)++;                                                                                  \
    }                                                                                                 \
  } while (0)

#define LIST_SUB_N(_res, _col, _start, _rows, _t, numOfElem)  \
  do {                                                        \
    _t* d = (_t*)(_col->pData);                               \
    for (int32_t i = (_start); i < (_rows) + (_start); ++i) { \
      if (((_col)->hasNull) && colDataIsNull_f(_col, i)) {    \
        continue;                                             \
      };                                                      \
      (_res) -= (d)[i];                                       \
      (numOfElem)++;                                          \
    }                                                         \
  } while (0)

#define LIST_STDDEV_SUB_N(sumT, T)                                 \
  do {                                                             \
    T* plist = (T*)pCol->pData;                                    \
    for (int32_t i = start; i < numOfRows + start; ++i) {          \
      if (pCol->hasNull && colDataIsNull_f(pCol, i)) {             \
        continue;                                                  \
      }                                                            \
      numOfElem += 1;                                              \
      pStddevRes->count -= 1;                                      \
      sumT -= plist[i];                                            \
      pStddevRes->quadraticISum -= (int64_t)(plist[i] * plist[i]); \
    }                                                              \
  } while (0)

#define LEASTSQR_CAL(p, x, y, index, step) \
  do {                                     \
    (p)[0][0] += (double)(x) * (x);        \
    (p)[0][1] += (double)(x);              \
    (p)[0][2] += (double)(x) * (y)[index]; \
    (p)[1][2] += (y)[index];               \
    (x) += step;                           \
  } while (0)

#define STATE_COMP(_op, _lval, _param) STATE_COMP_IMPL(_op, _lval, GET_STATE_VAL(_param))

#define GET_STATE_VAL(param) ((param.nType == TSDB_DATA_TYPE_BIGINT) ? (param.i) : (param.d))

#define STATE_COMP_IMPL(_op, _lval, _rval) \
  do {                                     \
    switch (_op) {                         \
      case STATE_OPER_LT:                  \
        return ((_lval) < (_rval));        \
        break;                             \
      case STATE_OPER_GT:                  \
        return ((_lval) > (_rval));        \
        break;                             \
      case STATE_OPER_LE:                  \
        return ((_lval) <= (_rval));       \
        break;                             \
      case STATE_OPER_GE:                  \
        return ((_lval) >= (_rval));       \
        break;                             \
      case STATE_OPER_NE:                  \
        return ((_lval) != (_rval));       \
        break;                             \
      case STATE_OPER_EQ:                  \
        return ((_lval) == (_rval));       \
        break;                             \
      default:                             \
        break;                             \
    }                                      \
  } while (0)

#define INIT_INTP_POINT(_p, _k, _v) \
  do {                              \
    (_p).key = (_k);                \
    (_p).val = (_v);                \
  } while (0)

void funcInputUpdate(SqlFunctionCtx* pCtx) {
  SFuncInputRowIter* pIter = &pCtx->rowIter;

  if (!pCtx->bInputFinished) {
    pIter->pInput = &pCtx->input;
    pIter->tsList = (pIter->pInput->pPTS != NULL) ? (TSKEY*)pIter->pInput->pPTS->pData : NULL;
    pIter->pDataCol = pIter->pInput->pData[0];
    pIter->pPkCol = pIter->pInput->pPrimaryKey;
    pIter->rowIndex = pIter->pInput->startRowIndex;
    pIter->inputEndIndex = pIter->rowIndex + pIter->pInput->numOfRows - 1;
    pIter->pSrcBlock = pCtx->pSrcBlock;
    if (!pIter->hasGroupId || pIter->groupId != pIter->pSrcBlock->info.id.groupId) {
      pIter->hasGroupId = true;
      pIter->groupId = pIter->pSrcBlock->info.id.groupId;
      pIter->hasPrev = false;
    }
  } else {
    pIter->finalRow = true;
  }
}

void funcInputRowIterCleanup(SFuncInputRowIter* pIter) {
  if (pIter == NULL) {
    return;
  }
  /* Releases cached PK state and clears the owner identity with the entire iterator. */
  if (pIter->pPrevRowBlock != NULL) {
    blockDataDestroy(pIter->pPrevRowBlock);
  }
  taosMemoryFreeClear(pIter->pPrevData);
  taosMemoryFreeClear(pIter->pPrevPk);
  *pIter = (SFuncInputRowIter){0};
}

// Copy one cell out of a column for cross-block "previous row" bookkeeping.  Var-length
// cells must be copied by their actual value length: the declared width both under-reads
// short values (heap over-read past the cell) and truncates wide values while keeping the
// original length prefix (a virtual table column may carry a value wider than declared --
// the full source value is returned by design -- which downstream varDataTLen would then
// use to walk off the copy).
static int32_t dupInputRowCell(char** pDst, SColumnInfoData* pCol, int32_t rowIndex) {
  char*   src = colDataGetData(pCol, rowIndex);
  int32_t len = IS_VAR_DATA_TYPE(pCol->info.type) ? calcStrBytesByType(pCol->info.type, src) : pCol->info.bytes;
  *pDst = taosMemoryMalloc(TMAX(len, 1));
  if (NULL == *pDst) {
    qError("out of memory when function get input row.");
    return terrno;
  }
  (void)memcpy(*pDst, src, len);
  return TSDB_CODE_SUCCESS;
}

int32_t funcInputGetNextRowDescPk(SFuncInputRowIter* pIter, SFuncInputRow* pRow, bool* res) {
  if (pIter->finalRow) {
    if (pIter->hasPrev) {
      pRow->ts = pIter->prevBlockTsEnd;
      pRow->isDataNull = pIter->prevIsDataNull;
      pRow->pData = pIter->pPrevData;
      pRow->block = pIter->pPrevRowBlock;
      pRow->rowIndex = 0;

      pIter->hasPrev = false;
      *res = true;
      return TSDB_CODE_SUCCESS;
    } else {
      *res = false;
      return TSDB_CODE_SUCCESS;
    }
  }
  if (pIter->hasPrev) {
    if (pIter->prevBlockTsEnd == pIter->tsList[pIter->inputEndIndex]) {
      SSDataBlock* pNewBlock = NULL;
      char* pNewData = NULL;
      char* pNewPk = NULL;
      int32_t code = blockDataExtractBlock(pIter->pSrcBlock, pIter->inputEndIndex, 1,
                                           &pNewBlock);
      if (code != TSDB_CODE_SUCCESS) {
        blockDataDestroy(pNewBlock);
        return code;
      }

      code = dupInputRowCell(&pNewData, pIter->pDataCol, pIter->inputEndIndex);
      if (TSDB_CODE_SUCCESS != code) {
        blockDataDestroy(pNewBlock);
        return code;
      }

      code = dupInputRowCell(&pNewPk, pIter->pPkCol, pIter->inputEndIndex);
      if (TSDB_CODE_SUCCESS != code) {
        taosMemoryFree(pNewData);
        blockDataDestroy(pNewBlock);
        return code;
      }

      blockDataDestroy(pIter->pPrevRowBlock);
      taosMemoryFree(pIter->pPrevData);
      taosMemoryFree(pIter->pPrevPk);
      pIter->pPrevRowBlock = pNewBlock;
      pIter->pPrevData = pNewData;
      pIter->pPrevPk = pNewPk;
      pIter->prevIsDataNull = colDataIsNull_s(pIter->pDataCol, pIter->inputEndIndex);
      *res = false;
      return TSDB_CODE_SUCCESS;
    } else {
      int32_t idx = pIter->rowIndex;
      while (pIter->tsList[idx] == pIter->prevBlockTsEnd) {
        ++idx;
      }
      pRow->ts = pIter->prevBlockTsEnd;
      if (idx == pIter->pInput->startRowIndex) {
        pRow->isDataNull = pIter->prevIsDataNull;
        pRow->pData = pIter->pPrevData;
        pRow->block = pIter->pPrevRowBlock;
        pRow->rowIndex = 0;
      } else {
        pRow->ts = pIter->tsList[idx - 1];
        pRow->isDataNull = colDataIsNull_s(pIter->pDataCol, idx - 1);
        pRow->pData = colDataGetData(pIter->pDataCol, idx - 1);
        pRow->pPk = colDataGetData(pIter->pPkCol, idx - 1);
        pRow->block = pIter->pSrcBlock;
        pRow->rowIndex = idx - 1;
      }
      pIter->hasPrev = false;
      pIter->rowIndex = idx;
      *res = true;
      return TSDB_CODE_SUCCESS;
    }
  } else {
    TSKEY tsEnd = pIter->tsList[pIter->inputEndIndex];
    if (pIter->tsList[pIter->rowIndex] != tsEnd) {
      int32_t idx = pIter->rowIndex;
      while (pIter->tsList[idx + 1] == pIter->tsList[pIter->rowIndex]) {
        ++idx;
      }
      pRow->ts = pIter->tsList[idx];
      pRow->isDataNull = colDataIsNull_s(pIter->pDataCol, idx);
      pRow->pData = colDataGetData(pIter->pDataCol, idx);
      pRow->pPk = colDataGetData(pIter->pPkCol, idx);
      pRow->block = pIter->pSrcBlock;

      pIter->rowIndex = idx + 1;
      *res = true;
      return TSDB_CODE_SUCCESS;
    } else {
      pIter->hasPrev = true;
      pIter->prevBlockTsEnd = tsEnd;
      pIter->prevIsDataNull = colDataIsNull_s(pIter->pDataCol, pIter->inputEndIndex);
      int32_t code = dupInputRowCell(&pIter->pPrevData, pIter->pDataCol, pIter->inputEndIndex);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      code = dupInputRowCell(&pIter->pPrevPk, pIter->pPkCol, pIter->inputEndIndex);
      if (TSDB_CODE_SUCCESS != code) {
        taosMemoryFree(pIter->pPrevData);
        pIter->pPrevData = NULL;
        return code;
      }

      code = blockDataExtractBlock(pIter->pSrcBlock, pIter->inputEndIndex, 1, &pIter->pPrevRowBlock);
      *res = false;
      return code;
    }
  }
}

static void forwardToNextDiffTsRow(SFuncInputRowIter* pIter, int32_t rowIndex) {
  int32_t idx = rowIndex + 1;
  while (idx <= pIter->inputEndIndex && pIter->tsList[idx] == pIter->tsList[rowIndex]) {
    ++idx;
  }
  pIter->rowIndex = idx;
}

static void setInputRowInfo(SFuncInputRow* pRow, SFuncInputRowIter* pIter, int32_t rowIndex, bool setPk) {
  pRow->ts = (pIter->tsList != NULL) ? pIter->tsList[rowIndex] : 0;
  pRow->isDataNull = colDataIsNull_s(pIter->pDataCol, rowIndex);
  pRow->pData = colDataGetData(pIter->pDataCol, rowIndex);
  pRow->pPk = setPk ? colDataGetData(pIter->pPkCol, rowIndex) : NULL;
  pRow->block = pIter->pSrcBlock;
  pRow->rowIndex = rowIndex;
}

bool funcInputGetNextRowAscPk(SFuncInputRowIter* pIter, SFuncInputRow* pRow) {
  if (pIter->hasPrev) {
    if (pIter->prevBlockTsEnd == pIter->tsList[pIter->inputEndIndex]) {
      pIter->hasPrev = true;
      return false;
    } else {
      int32_t idx = pIter->rowIndex;
      while (pIter->tsList[idx] == pIter->prevBlockTsEnd) {
        ++idx;
      }
      pIter->hasPrev = false;
      setInputRowInfo(pRow, pIter, idx, true);
      forwardToNextDiffTsRow(pIter, idx);
      return true;
    }
  } else {
    if (pIter->rowIndex <= pIter->inputEndIndex) {
      setInputRowInfo(pRow, pIter, pIter->rowIndex, true);

      TSKEY tsEnd = pIter->tsList[pIter->inputEndIndex];
      if (pIter->tsList[pIter->rowIndex] != tsEnd) {
        forwardToNextDiffTsRow(pIter, pIter->rowIndex);
      } else {
        pIter->rowIndex = pIter->inputEndIndex + 1;
      }
      return true;
    } else {
      TSKEY tsEnd = pIter->tsList[pIter->inputEndIndex];
      pIter->hasPrev = true;
      pIter->prevBlockTsEnd = tsEnd;
      return false;
    }
  }
}

bool funcInputGetNextRowNoPk(SFuncInputRowIter* pIter, SFuncInputRow* pRow) {
  if (pIter->rowIndex <= pIter->inputEndIndex) {
    setInputRowInfo(pRow, pIter, pIter->rowIndex, false);
    ++pIter->rowIndex;
    return true;
  } else {
    return false;
  }
}

int32_t funcInputGetNextRow(SqlFunctionCtx* pCtx, SFuncInputRow* pRow, bool* res) {
  SFuncInputRowIter* pIter = &pCtx->rowIter;
  if (pCtx->hasPrimaryKey) {
    if (pCtx->order == TSDB_ORDER_DESC) {
      return funcInputGetNextRowDescPk(pIter, pRow, res);
      return TSDB_CODE_SUCCESS;
    } else {
      *res = funcInputGetNextRowAscPk(pIter, pRow);
    }
  } else {
    *res = funcInputGetNextRowNoPk(pIter, pRow);
    return TSDB_CODE_SUCCESS;
  }
  return TSDB_CODE_SUCCESS;
}

// This function append the selectivity to subsidiaries function context directly, without fetching data
// from intermediate disk based buf page
int32_t appendSelectivityCols(SqlFunctionCtx* pCtx, SSDataBlock* pSrcBlock, int32_t rowIndex, int32_t pos) {
  if (pCtx->subsidiaries.num <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t j = 0; j < pCtx->subsidiaries.num; ++j) {
    SqlFunctionCtx* pc = pCtx->subsidiaries.pCtx[j];

    // get data from source col
    SFunctParam* pFuncParam = &pc->pExpr->base.pParam[0];
    int32_t      srcSlotId = pFuncParam->pCol->slotId;

    SColumnInfoData* pSrcCol = taosArrayGet(pSrcBlock->pDataBlock, srcSlotId);
    if (NULL == pSrcCol) {
      return TSDB_CODE_OUT_OF_RANGE;
    }

    char* pData = colDataGetData(pSrcCol, rowIndex);

    // append to dest col
    int32_t dstSlotId = pc->pExpr->base.resSchema.slotId;

    SColumnInfoData* pDstCol = taosArrayGet(pCtx->pDstBlock->pDataBlock, dstSlotId);
    if (NULL == pDstCol) {
      return TSDB_CODE_OUT_OF_RANGE;
    }
    if (colDataIsNull_s(pSrcCol, rowIndex) == true) {
      colDataSetNULL(pDstCol, pos);
    } else {
      int32_t code = colDataSetVal(pDstCol, pos, pData, false);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

bool funcInputGetNextRowIndex(SInputColumnInfoData* pInput, int32_t from, bool firstOccur, int32_t* pRowIndex,
                              int32_t* nextFrom);

static int32_t getFuncFirstParamColBytes(SqlFunctionCtx* pCtx);

static int32_t firstLastTransferInfoImpl(SFirstLastRes* pInput, SFirstLastRes* pOutput, bool isFirst,
                                         bool preferNonNullOnTsTie, int32_t destCap, bool* pTransferred);

// COUNT(DISTINCT) state. The count is only authoritative while the set is resident; once the set
// spills it is recomputed by countDistinctFinalize() replaying the spilled values.
typedef struct SDistinctCountState {
  int64_t                   count;
  struct SSpillDistinctSet* pSet;
} SDistinctCountState;

// Width of one dedup key. BLOB/MEDIUMBLOB satisfy IS_VAR_DATA_TYPE but carry a 32-bit length
// header, so varDataTLen() would read the low 16 bits and truncate the key -- two blobs differing
// only past that point would collapse into one value.
static int32_t distinctKeyLen(const SColumnInfoData* pCol, const char* pData) {
  if (IS_STR_DATA_BLOB(pCol->info.type)) {
    return (int32_t)blobDataTLen(pData);
  }
  if (IS_VAR_DATA_TYPE(pCol->info.type)) {
    return (int32_t)varDataTLen(pData);
  }
  return pCol->info.bytes;
}

#define DISTINCT_PER_ROW_MEM_THRESHOLD (64 * 1024)

// Shared DISTINCT dedup helpers. Declared in builtinsimpl.h so aggregates in other translation
// units (AVG lives in detail/tavgfunction.c) use the same set layout and lifecycle.
int32_t distinctValueSetExtraSize(const SFunctionNode* pFunc) {
  return (pFunc != NULL && pFunc->isDistinct) ? (int32_t)sizeof(SDistinctValueSet) : 0;
}

SDistinctValueSet* distinctValueSetGet(SqlFunctionCtx* pCtx, int32_t baseSize) {
  if (pCtx == NULL || pCtx->resultInfo == NULL) {
    return NULL;
  }
  // Use the flag cached on the ctx, never the buffer size. sizeof(SDecimalSumRes) happens to equal
  // sizeof(SSumRes) + sizeof(SDistinctValueSet) exactly (40 == 32 + 8), and the AVG pair collides
  // too (72 >= 56 + 8), so a size-based test declares a plain SUM/AVG(decimal) to be a DISTINCT
  // variant, reads the result struct's own tail as a set handle and dedups a non-DISTINCT
  // aggregate -- it silently returned a too-small sum. The same collision is possible for any
  // future result struct, so size must never be the discriminator.
  //
  // The flag is cached rather than read from pFunctNode here because this function is also called
  // from the cleanup path, which can run after the plan node has been freed.
  if (!pCtx->isDistinctFunc) {
    return NULL;
  }
  // The set is appended after the function's own state; baseSize guards against a buffer that is
  // somehow too small to hold both.
  if (pCtx->resDataInfo.interBufSize < baseSize + (int32_t)sizeof(SDistinctValueSet)) {
    return NULL;
  }
  char* pBuf = GET_ROWCELL_INTERBUF(pCtx->resultInfo);
  return (SDistinctValueSet*)(pBuf + pCtx->resDataInfo.interBufSize - sizeof(SDistinctValueSet));
}

bool distinctValueSetNeedsReplay(const SDistinctValueSet* pSet) {
  return pSet != NULL && spillDistinctSetSpilled(pSet->pSet) && !spillDistinctSetFinalized(pSet->pSet);
}

// Returns true only when the caller should accumulate this row now. On allocation failure *pCode is
// set; the caller propagates it.
int32_t distinctValueSetCheckAdd(SDistinctValueSet* pSet, SColumnInfoData* pCol, int32_t rowIdx,
                                 SqlFunctionCtx* pCtx, bool* pAccumulate) {
  if (pAccumulate == NULL || pCol == NULL || pCtx == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pAccumulate = false;
  if (pSet == NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  char*   pData = colDataGetData(pCol, rowIdx);
  if (IS_VAR_DATA_TYPE(pCol->info.type) || IS_STR_DATA_BLOB(pCol->info.type)) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }
  int32_t keyLen = distinctKeyLen(pCol, pData);

  if (pSet->pSet == NULL) {
    // One set per result row, so keep the pages small when the query has windows or groups.
    bool    perResultRow = pCtx->hasWindowOrGroup;
    int64_t threshold = pCtx->hasWindowOrGroup ? DISTINCT_PER_ROW_MEM_THRESHOLD : 0;
    int32_t code = spillDistinctSetCreateWithBuf(&pSet->pSet, pCol->info.type, pCol->info.bytes,
                                                 threshold, perResultRow, "aggDistinct",
                                                 &pCtx->pDistinctBuf);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pCtx->needCleanup = true;
  }

  bool    isNew = false;
  int32_t code = spillDistinctSetAdd(pSet->pSet, pData, keyLen, &isNew);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  // Once spilled, membership is unknown here; finalize replays instead.
  *pAccumulate = isNew;
  return TSDB_CODE_SUCCESS;
}

// Adapts the aggregate's accumulator to the set's callback signature.
typedef struct SDistinctReplayCtx {
  SqlFunctionCtx*  pCtx;
  FDistinctAccumFn fn;
} SDistinctReplayCtx;

static int32_t distinctReplayTrampoline(void* param, const char* pData, int32_t UNUSED_PARAM(len)) {
  SDistinctReplayCtx* p = (SDistinctReplayCtx*)param;
  // The length is dropped deliberately: the set knows each value's stored width, but the
  // accumulators derive it from pCtx->inputType so the resident and replayed paths cannot diverge.
  return p->fn(p->pCtx, pData);
}

int32_t distinctValueSetReplay(SqlFunctionCtx* pCtx, SDistinctValueSet* pSet, FDistinctAccumFn fn) {
  if (pSet == NULL || pSet->pSet == NULL || fn == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  if (pCtx == NULL || IS_VAR_DATA_TYPE(pCtx->inputType) || IS_STR_DATA_BLOB(pCtx->inputType)) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }
  SDistinctReplayCtx ctx = {.pCtx = pCtx, .fn = fn};
  return spillDistinctSetFinalize(pSet->pSet, distinctReplayTrampoline, &ctx);
}

void distinctValueSetCleanup(SqlFunctionCtx* pCtx, int32_t baseSize) {
  SDistinctValueSet* pSet = distinctValueSetGet(pCtx, baseSize);
  if (pSet != NULL && pSet->pSet != NULL) {
    spillDistinctSetDestroy(pSet->pSet);
    pSet->pSet = NULL;
  }
}


static bool isCountDistinctCtx(SqlFunctionCtx* pCtx) {
  if (pCtx == NULL || fmGetFuncTypeFromId(pCtx->functionId) != FUNCTION_TYPE_COUNT) {
    return false;
  }
  // Use the cached flag rather than inferring from the buffer size: an exact size match happens to
  // be unambiguous for COUNT today, but the equivalent test for SUM collided with the decimal
  // result struct and silently deduped a non-DISTINCT aggregate.
  if (!pCtx->isDistinctFunc) {
    return false;
  }
  return pCtx->resDataInfo.interBufSize >= (int32_t)sizeof(SDistinctCountState);
}

static void cleanupDistinctCountState(SqlFunctionCtx* pCtx) {
  if (!isCountDistinctCtx(pCtx) || pCtx->resultInfo == NULL) {
    return;
  }

  SDistinctCountState* pState = (SDistinctCountState*)GET_ROWCELL_INTERBUF(pCtx->resultInfo);
  if (pState->pSet != NULL) {
    spillDistinctSetDestroy(pState->pSet);
    pState->pSet = NULL;
  }
  pState->count = 0;
}

static void cleanupDistinctStateBeforeInit(SqlFunctionCtx* pCtx) {
  if (pCtx == NULL) {
    return;
  }
  switch (fmGetFuncTypeFromId(pCtx->functionId)) {
    case FUNCTION_TYPE_COUNT:
      cleanupDistinctCountState(pCtx);
      break;
    case FUNCTION_TYPE_SUM:
      distinctValueSetCleanup(pCtx, (int32_t)sizeof(SSumRes));
      break;
    case FUNCTION_TYPE_AVG:
      distinctValueSetCleanup(pCtx, (int32_t)sizeof(SAvgRes));
      break;
    default:
      break;
  }
}

int32_t functionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;  // already initialized
  }

  if (pCtx->pOutput != NULL) {
    (void)memset(pCtx->pOutput, 0, (size_t)pCtx->resDataInfo.bytes);
  }

  // Release any DISTINCT set left by a previous use of this result row. This must run BEFORE
  // initResultRowEntry(), which memsets the whole inter-buffer: zeroing first would erase the set
  // handle and leak it. Reading the handle here is safe because the entry area is zeroed when the
  // result row is allocated (see executil.c memset of pEntryInfo), so an unused slot holds NULL
  // rather than garbage, and cleanupDistinctCountState() tolerates NULL.
  cleanupDistinctStateBeforeInit(pCtx);
  initResultRowEntry(pResultInfo, pCtx->resDataInfo.interBufSize);
  return TSDB_CODE_SUCCESS;
}

int32_t functionFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          slotId = pCtx->pExpr->base.resSchema.slotId;
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  pResInfo->isNullRes = (pResInfo->numOfRes == 0) ? 1 : 0;

  char* in = GET_ROWCELL_INTERBUF(pResInfo);
  code = colDataSetVal(pCol, pBlock->info.rows, in, pResInfo->isNullRes);

  return code;
}

int32_t firstCombine(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx) {
  SResultRowEntryInfo* pDResInfo = GET_RES_INFO(pDestCtx);
  SFirstLastRes*       pDBuf = GET_ROWCELL_INTERBUF(pDResInfo);
  int32_t              bytes = pDBuf->bytes;

  SResultRowEntryInfo* pSResInfo = GET_RES_INFO(pSourceCtx);
  SFirstLastRes*       pSBuf = GET_ROWCELL_INTERBUF(pSResInfo);

  bool    transferred = false;
  int32_t destCap = pDestCtx->resDataInfo.interBufSize - (int32_t)sizeof(SFirstLastRes);
  int32_t code = firstLastTransferInfoImpl(pSBuf, pDBuf, true, false, destCap, &transferred);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  pDBuf->hasResult = transferred;

  pDResInfo->numOfRes = TMAX(pDResInfo->numOfRes, pSResInfo->numOfRes);
  pDResInfo->isNullRes &= pSResInfo->isNullRes;
  return TSDB_CODE_SUCCESS;
}

int32_t functionFinalizeWithResultBuf(SqlFunctionCtx* pCtx, SSDataBlock* pBlock, char* finalResult) {
  int32_t          slotId = pCtx->pExpr->base.resSchema.slotId;
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  pResInfo->isNullRes = (pResInfo->numOfRes == 0) ? 1 : 0;

  char*   in = finalResult;
  int32_t code = colDataSetVal(pCol, pBlock->info.rows, in, pResInfo->isNullRes);

  return code;
}

// A constant decimal argument keeps the data path: the executor's constant SMA statistics
// do not describe decimal sums, so the argument must be materialized per row instead of
// being answered from a one-row SMA block.
static bool funcHasDecimalConstParam(const SFunctionNode* pFunc) {
  if (pFunc == NULL || pFunc->pParameterList == NULL) {
    return false;
  }
  SNode* pParam = NULL;
  FOREACH(pParam, pFunc->pParameterList) {
    if (QUERY_NODE_VALUE == nodeType(pParam) &&
        IS_DECIMAL_TYPE(((const SValueNode*)pParam)->node.resType.type)) {
      return true;
    }
  }
  return false;
}

EFuncDataRequired countDataRequired(SFunctionNode* pFunc, STimeWindow* pTimeWindow) {
  if (pFunc != NULL && pFunc->isDistinct) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }
  if (funcHasDecimalConstParam(pFunc)) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }

  SNode* pParam = nodesListGetNode(pFunc->pParameterList, 0);
  if (QUERY_NODE_COLUMN == nodeType(pParam) && PRIMARYKEY_TIMESTAMP_COL_ID == ((SColumnNode*)pParam)->colId) {
    return FUNC_DATA_REQUIRED_NOT_LOAD;
  }
  return FUNC_DATA_REQUIRED_SMA_LOAD;
}

bool getCountFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = (pFunc != NULL && pFunc->isDistinct) ? sizeof(SDistinctCountState) : sizeof(int64_t);
  return true;
}

void countFunctionCleanup(SqlFunctionCtx* pCtx) { cleanupDistinctCountState(pCtx); }

static int64_t getNumOfElems(SqlFunctionCtx* pCtx) {
  int64_t numOfElem = 0;

  /*
   * 1. column data missing (schema modified) causes pInputCol->hasNull == true. pInput->colDataSMAIsSet == true;
   * 2. for general non-primary key columns, pInputCol->hasNull may be true or false, pInput->colDataSMAIsSet == true;
   * 3. for primary key column, pInputCol->hasNull always be false, pInput->colDataSMAIsSet == false;
   */
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pInputCol = pInput->pData[0];
  if (1 == pInput->numOfRows && pInput->blankFill) {
    return 0;
  }
  if (pInput->colDataSMAIsSet) {
    numOfElem = pInput->smaSourceRows - pInput->pColumnDataAgg[0]->numOfNull;
  } else {
    if (pInputCol->hasNull) {
      for (int32_t i = pInput->startRowIndex; i < pInput->startRowIndex + pInput->numOfRows; ++i) {
        if (colDataIsNull(pInputCol, pInput->totalRows, i, NULL)) {
          continue;
        }
        numOfElem += 1;
      }
    } else {
      // when counting on the primary time stamp column and no statistics data is presented, use the size value
      // directly.
      numOfElem = pInput->numOfRows;
    }
  }
  return numOfElem;
}

static int32_t countDistinctRows(SqlFunctionCtx* pCtx) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pCol = pInput->pData[0];
  if (pCol == NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  // Empty-table scans use one blank-fill row to carry tag values. It is not a
  // real input row and must not enter the DISTINCT set.
  if (pInput->numOfRows == 1 && pInput->blankFill) {
    SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
    SET_VAL(pResInfo, 0, 1);
    if (tsCountAlwaysReturnValue) {
      pResInfo->numOfRes = 1;
    }
    return TSDB_CODE_SUCCESS;
  }

  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SDistinctCountState* pState = (SDistinctCountState*)GET_ROWCELL_INTERBUF(pResInfo);
  if (pState->pSet == NULL) {
    // One set per result row, so keep pages small when the query has windows or groups.
    int64_t threshold = pCtx->hasWindowOrGroup ? DISTINCT_PER_ROW_MEM_THRESHOLD : 0;
    int32_t code = spillDistinctCountSetCreate(&pState->pSet, pCol->info.type,
                                               pCol->info.bytes, threshold,
                                               pCtx->hasWindowOrGroup,
                                               &pCtx->pDistinctBuf);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pCtx->needCleanup = true;
  }

  for (int32_t i = pInput->startRowIndex; i < pInput->startRowIndex + pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pCol, i)) {
      continue;
    }

    char*   pData = colDataGetData(pCol, i);
    int32_t keyLen = distinctKeyLen(pCol, pData);
    bool    isNew = false;
    SCompactHashKey key;
    int32_t code = taosEncodeHashKey(pData, keyLen, 0, &key);
    if (code == TSDB_CODE_SUCCESS) {
      code = spillDistinctSetAdd(pState->pSet, key.data, (int32_t)key.len,
                                 &isNew);
    }
    if (code != TSDB_CODE_SUCCESS) {
      spillDistinctSetDestroy(pState->pSet);
      pState->pSet = NULL;
      pState->count = 0;
      return code;
    }
    // Once spilled, isNew is always false and the running count stops being meaningful; the true
    // count is recomputed in countDistinctFinalize().
    if (isNew) {
      ++pState->count;
    }
  }

  if (tsCountAlwaysReturnValue) {
    pResInfo->numOfRes = 1;
  } else {
    SET_VAL(pResInfo, pState->count, 1);  // SET_VAL is a no-op at count 0; matches plain count()
  }
  return TSDB_CODE_SUCCESS;
}

// Recount by replaying the spilled values. Used only when the set spilled. The value itself is
// irrelevant here -- being called at all means one more distinct value exists.
static int32_t countDistinctReplayFn(void* param, const char* UNUSED_PARAM(pData),
                                     int32_t UNUSED_PARAM(len)) {
  ++(*(int64_t*)param);
  return TSDB_CODE_SUCCESS;
}

// COUNT(DISTINCT) finalize: fold in the spilled values before emitting.
int32_t countDistinctFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  if (isCountDistinctCtx(pCtx)) {
    SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
    SDistinctCountState* pState = (SDistinctCountState*)GET_ROWCELL_INTERBUF(pResInfo);
    // pSet is NULL when no non-NULL value was ever seen (the set is created lazily on first add).
    // Check it explicitly rather than relying on spillDistinctSetSpilled() tolerating NULL, matching
    // distinctValueSetNeedsReplay().
    if (pState->pSet != NULL && spillDistinctSetSpilled(pState->pSet) &&
        !spillDistinctSetFinalized(pState->pSet)) {
      int64_t total = 0;
      int32_t code = spillDistinctSetFinalize(pState->pSet, countDistinctReplayFn, &total);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      pState->count = total;
      SET_VAL(pResInfo, total, 1);  // ditto: no row is produced when total is 0
      if (tsCountAlwaysReturnValue) {
        pResInfo->numOfRes = 1;
      }
    }
  }
  return functionFinalize(pCtx, pBlock);
}

/*
 * count function does need the finalize, if data is missing, the default value, which is 0, is used
 * count function does not use the pCtx->interResBuf to keep the intermediate buffer
 */
int32_t countFunction(SqlFunctionCtx* pCtx) {
  if (isCountDistinctCtx(pCtx)) {
    return countDistinctRows(pCtx);
  }

  int64_t numOfElem = 0;

  SResultRowEntryInfo*  pResInfo = GET_RES_INFO(pCtx);
  SInputColumnInfoData* pInput = &pCtx->input;

  int32_t type = pInput->pData[0]->info.type;

  char*   buf = GET_ROWCELL_INTERBUF(pResInfo);
  int64_t val = *((int64_t*)buf);
  if (IS_NULL_TYPE(type)) {
    // select count(NULL) returns 0
    numOfElem = 1;
    val += 0;
  } else {
    numOfElem = getNumOfElems(pCtx);
    val += numOfElem;
  }
  taosSetInt64Aligned((int64_t*)buf, val);

  if (tsCountAlwaysReturnValue) {
    pResInfo->numOfRes = 1;
  } else {
    SET_VAL(pResInfo, val, 1);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t combineFunction(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx) {
  if (pDestCtx == NULL || pSourceCtx == NULL || pDestCtx->isDistinctFunc || pSourceCtx->isDistinctFunc) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  SResultRowEntryInfo* pDResInfo = GET_RES_INFO(pDestCtx);
  char*                pDBuf = GET_ROWCELL_INTERBUF(pDResInfo);

  SResultRowEntryInfo* pSResInfo = GET_RES_INFO(pSourceCtx);
  char*                pSBuf = GET_ROWCELL_INTERBUF(pSResInfo);
  *((int64_t*)pDBuf) += *((int64_t*)pSBuf);

  SET_VAL(pDResInfo, *((int64_t*)pDBuf), 1);
  return TSDB_CODE_SUCCESS;
}

// DISTINCT variant of SUM. Kept separate from sumFunctionImpl() because the SMA fast path is
// unusable here: block pre-aggregates are already summed, so duplicate values cannot be identified.
// Always walk the real rows and skip values already seen for this result row.
static int32_t sumFunctionImpl(SqlFunctionCtx* pCtx);
static int32_t sumAccumOneValue(SqlFunctionCtx* pCtx, const char* pData);

static int32_t sumDistinctRows(SqlFunctionCtx* pCtx, SDistinctValueSet* pSet) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pCol = pInput->pData[0];
  if (pCol == NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  int32_t type = pCol->info.type;
  pCtx->inputType = type;

  void* pSumRes = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  SUM_RES_SET_TYPE(pSumRes, pCtx->inputType, type);

  if (IS_NULL_TYPE(type)) {
    SET_VAL(GET_RES_INFO(pCtx), 0, 1);
    return TSDB_CODE_SUCCESS;
  }
  if (IS_DECIMAL_TYPE(type)) {
    SUM_RES_SET_TYPE(pSumRes, pCtx->inputType, TSDB_DATA_TYPE_DECIMAL);
  }

  int32_t numOfElem = 0;
  for (int32_t i = pInput->startRowIndex; i < pInput->startRowIndex + pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pCol, i)) {
      continue;
    }
    bool    accumulate = false;
    int32_t code = distinctValueSetCheckAdd(pSet, pCol, i, pCtx, &accumulate);
    if (code != TSDB_CODE_SUCCESS) {
      spillDistinctSetDestroy(pSet->pSet);
      pSet->pSet = NULL;
      return code;
    }
    if (!accumulate) {
      continue;
    }

    // Same helper the spilled replay uses, so the two paths cannot drift.
    char* pData = colDataGetData(pCol, i);
    code = sumAccumOneValue(pCtx, pData);
    if (code != TSDB_CODE_SUCCESS) {
      spillDistinctSetDestroy(pSet->pSet);
      pSet->pSet = NULL;
      return code;
    }
    ++numOfElem;
  }

  // Mirror sumFunctionImpl(): a float sum that overflowed to Inf/NaN emits no row, so plain SUM
  // and SUM(DISTINCT) agree when accumulation of finite inputs is not finite.
  if (IS_FLOAT_TYPE(type) && (isinf(SUM_RES_GET_DSUM(pSumRes)) || isnan(SUM_RES_GET_DSUM(pSumRes)))) {
    numOfElem = 0;
  }

  SET_VAL(GET_RES_INFO(pCtx), numOfElem, 1);
  return TSDB_CODE_SUCCESS;
}

// Folds one value into the running sum. Shared by the inline accumulate loop and the spilled
// replay, so both paths cannot drift.
static int32_t sumAccumOneValue(SqlFunctionCtx* pCtx, const char* pData) {
  int32_t type = pCtx->inputType;
  void*   pSumRes = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));

  if (IS_DECIMAL_TYPE(type)) {
    // SUM_RES_INC_DECIMAL_SUM picks the word count from the input type and checks for overflow
    // before adding; it assigns to a local named `overflow` that must be in scope.
    bool overflow = false;
    SUM_RES_INC_DECIMAL_SUM(pSumRes, (const void*)pData, type);
    if (overflow) {
      return TSDB_CODE_DECIMAL_OVERFLOW;
    }
    return TSDB_CODE_SUCCESS;
  }

  if (IS_SIGNED_NUMERIC_TYPE(type) || type == TSDB_DATA_TYPE_BOOL) {
    int64_t v = 0;
    GET_TYPED_DATA(v, int64_t, type, pData, 0);
    SUM_RES_INC_ISUM(pSumRes, v);
  } else if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
    uint64_t v = 0;
    GET_TYPED_DATA(v, uint64_t, type, pData, 0);
    SUM_RES_INC_USUM(pSumRes, v);
  } else if (IS_FLOAT_TYPE(type)) {
    double v = 0;
    GET_TYPED_DATA(v, double, type, pData, 0);
    SUM_RES_INC_DSUM(pSumRes, v);
  } else {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }
  return TSDB_CODE_SUCCESS;
}

// SUM(DISTINCT) finalize: when the set spilled the inline sum is incomplete, so reset the
// accumulator and refold the true distinct values.
int32_t sumDistinctFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SDistinctValueSet* pSet = distinctValueSetGet(pCtx, (int32_t)sizeof(SSumRes));
  if (distinctValueSetNeedsReplay(pSet)) {
    SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
    void*                pSumRes = GET_ROWCELL_INTERBUF(pResInfo);
    int16_t              savedType = SUM_RES_GET_TYPE(pSumRes, pCtx->inputType);

    // Clear only the function's own state, never the trailing set handle. The decimal variant is
    // the wider struct, so pick the size from the input type rather than assuming SSumRes.
    memset(pSumRes, 0, (size_t)(SUM_RES_GET_SIZE(pCtx->inputType)));
    SUM_RES_SET_TYPE(pSumRes, pCtx->inputType, savedType);

    int32_t code = distinctValueSetReplay(pCtx, pSet, sumAccumOneValue);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    // Same non-finite suppression as the resident path and plain SUM: an overflowed float sum
    // emits no row rather than Inf.
    int16_t sumType = SUM_RES_GET_TYPE(pSumRes, pCtx->inputType);
    if (IS_FLOAT_TYPE(sumType) &&
        (isinf(SUM_RES_GET_DSUM(pSumRes)) || isnan(SUM_RES_GET_DSUM(pSumRes)))) {
      SET_VAL(pResInfo, 0, 1);
    } else {
      SET_VAL(pResInfo, 1, 1);
    }
  }
  return functionFinalize(pCtx, pBlock);
}

int32_t sumFunction(SqlFunctionCtx* pCtx) {
  if (pCtx == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  SDistinctValueSet* pDistinctSet = distinctValueSetGet(pCtx, (int32_t)sizeof(SSumRes));
  if (pCtx->isDistinctFunc && pDistinctSet == NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (pDistinctSet != NULL) {
    return sumDistinctRows(pCtx, pDistinctSet);
  }
  return sumFunctionImpl(pCtx);
}

static int32_t sumFunctionImpl(SqlFunctionCtx* pCtx) {
  int32_t numOfElem = 0;

  // Only the pre-computing information loaded and actual data does not loaded
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnDataAgg*       pAgg = pInput->pColumnDataAgg[0];
  int32_t               type = pInput->pData[0]->info.type;
  pCtx->inputType = type;

  void* pSumRes = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  SUM_RES_SET_TYPE(pSumRes, pCtx->inputType, type);

  if (IS_NULL_TYPE(type)) {
    numOfElem = 0;
    goto _sum_over;
  }

  if (pInput->colDataSMAIsSet) {
    numOfElem = pInput->smaSourceRows - pAgg->numOfNull;

    if (IS_SIGNED_NUMERIC_TYPE(type)) {
      SUM_RES_INC_ISUM(pSumRes, pAgg->sum);
    } else if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
      SUM_RES_INC_USUM(pSumRes, pAgg->sum);
    } else if (IS_FLOAT_TYPE(type)) {
      SUM_RES_INC_DSUM(pSumRes, GET_DOUBLE_VAL((const char*)&(pAgg->sum)));
    } else if (IS_DECIMAL_TYPE(type)) {
      SUM_RES_SET_TYPE(pSumRes, pCtx->inputType, TSDB_DATA_TYPE_DECIMAL);
      const SDecimalOps* pOps = getDecimalOps(TSDB_DATA_TYPE_DECIMAL);
      if (pAgg->overflow || decimal128AddCheckOverflow((Decimal*)&SUM_RES_GET_DECIMAL_SUM(pSumRes),
                                                       &pAgg->decimal128Sum, DECIMAL_WORD_NUM(Decimal))) {
        return TSDB_CODE_DECIMAL_OVERFLOW;
      }
      pOps->add(&SUM_RES_GET_DECIMAL_SUM(pSumRes), &pAgg->decimal128Sum, DECIMAL_WORD_NUM(Decimal));
    }
  } else {  // computing based on the true data block
    SColumnInfoData* pCol = pInput->pData[0];

    int32_t start = pInput->startRowIndex;
    int32_t numOfRows = pInput->numOfRows;

    if (IS_SIGNED_NUMERIC_TYPE(type) || type == TSDB_DATA_TYPE_BOOL) {
      if (type == TSDB_DATA_TYPE_TINYINT || type == TSDB_DATA_TYPE_BOOL) {
        LIST_ADD_N(SUM_RES_GET_ISUM(pSumRes), pCol, start, numOfRows, int8_t, numOfElem);
      } else if (type == TSDB_DATA_TYPE_SMALLINT) {
        LIST_ADD_N(SUM_RES_GET_ISUM(pSumRes), pCol, start, numOfRows, int16_t, numOfElem);
      } else if (type == TSDB_DATA_TYPE_INT) {
        LIST_ADD_N(SUM_RES_GET_ISUM(pSumRes), pCol, start, numOfRows, int32_t, numOfElem);
      } else if (type == TSDB_DATA_TYPE_BIGINT) {
        LIST_ADD_N(SUM_RES_GET_ISUM(pSumRes), pCol, start, numOfRows, int64_t, numOfElem);
      }
    } else if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
      if (type == TSDB_DATA_TYPE_UTINYINT) {
        LIST_ADD_N(SUM_RES_GET_USUM(pSumRes), pCol, start, numOfRows, uint8_t, numOfElem);
      } else if (type == TSDB_DATA_TYPE_USMALLINT) {
        LIST_ADD_N(SUM_RES_GET_USUM(pSumRes), pCol, start, numOfRows, uint16_t, numOfElem);
      } else if (type == TSDB_DATA_TYPE_UINT) {
        LIST_ADD_N(SUM_RES_GET_USUM(pSumRes), pCol, start, numOfRows, uint32_t, numOfElem);
      } else if (type == TSDB_DATA_TYPE_UBIGINT) {
        LIST_ADD_N(SUM_RES_GET_USUM(pSumRes), pCol, start, numOfRows, uint64_t, numOfElem);
      }
    } else if (type == TSDB_DATA_TYPE_DOUBLE) {
      LIST_ADD_N(SUM_RES_GET_DSUM(pSumRes), pCol, start, numOfRows, double, numOfElem);
    } else if (type == TSDB_DATA_TYPE_FLOAT) {
      LIST_ADD_N(SUM_RES_GET_DSUM(pSumRes), pCol, start, numOfRows, float, numOfElem);
    } else if (IS_DECIMAL_TYPE(type)) {
      SUM_RES_SET_TYPE(pSumRes, pCtx->inputType, TSDB_DATA_TYPE_DECIMAL);
      int32_t overflow = false;
      if (TSDB_DATA_TYPE_DECIMAL64 == type) {
        LIST_ADD_DECIMAL_N(&SUM_RES_GET_DECIMAL_SUM(pSumRes), pCol, start, numOfRows, Decimal64, numOfElem);
      } else if (TSDB_DATA_TYPE_DECIMAL == type) {
        LIST_ADD_DECIMAL_N(&SUM_RES_GET_DECIMAL_SUM(pSumRes), pCol, start, numOfRows, Decimal128, numOfElem);
      }
      if (overflow) return TSDB_CODE_DECIMAL_OVERFLOW;
    }
  }

  // check for overflow
  if (IS_FLOAT_TYPE(type) && (isinf(SUM_RES_GET_DSUM(pSumRes)) || isnan(SUM_RES_GET_DSUM(pSumRes)))) {
    numOfElem = 0;
  }

_sum_over:
  if (numOfElem == 0) {
    if (tsCountAlwaysReturnValue && pCtx->pExpr->pExpr->_function.pFunctNode->hasOriginalFunc &&
        fmIsCountLikeFunc(pCtx->pExpr->pExpr->_function.pFunctNode->originalFuncId)) {
      numOfElem = 1;
    }
  }
  // data in the check operation are all null, not output
  SET_VAL(GET_RES_INFO(pCtx), numOfElem, 1);
  return TSDB_CODE_SUCCESS;
}

int32_t sumCombine(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx) {
  if (pDestCtx == NULL || pSourceCtx == NULL || pDestCtx->isDistinctFunc || pSourceCtx->isDistinctFunc) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  SResultRowEntryInfo* pDResInfo = GET_RES_INFO(pDestCtx);
  void*                pDBuf = GET_ROWCELL_INTERBUF(pDResInfo);
  int16_t              type = SUM_RES_GET_TYPE(pDBuf, pDestCtx->inputType);

  SResultRowEntryInfo* pSResInfo = GET_RES_INFO(pSourceCtx);
  void*                pSBuf = GET_ROWCELL_INTERBUF(pSResInfo);
  type = (type == TSDB_DATA_TYPE_NULL) ? SUM_RES_GET_TYPE(pSBuf, pDestCtx->inputType) : type;

  if (IS_SIGNED_NUMERIC_TYPE(type) || type == TSDB_DATA_TYPE_BOOL) {
    SUM_RES_INC_ISUM(pDBuf, SUM_RES_GET_ISUM(pSBuf));
  } else if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
    SUM_RES_INC_USUM(pDBuf, SUM_RES_GET_USUM(pSBuf));
  } else if (IS_DECIMAL_TYPE(type)) {
    bool overflow = false;
    SUM_RES_INC_DECIMAL_SUM(pDBuf, &SUM_RES_GET_DECIMAL_SUM(pSBuf), type);
  } else if (type == TSDB_DATA_TYPE_DOUBLE || type == TSDB_DATA_TYPE_FLOAT) {
    SUM_RES_INC_DSUM(pDBuf, SUM_RES_GET_DSUM(pSBuf));
  }
  pDResInfo->numOfRes = TMAX(pDResInfo->numOfRes, pSResInfo->numOfRes);
  pDResInfo->isNullRes &= pSResInfo->isNullRes;
  return TSDB_CODE_SUCCESS;
}

bool getSumFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  // SUM_RES_GET_SIZE expands to a bare ternary, so the parentheses are required: without them the
  // added bytes would bind to the non-decimal branch only and a DISTINCT sum over a decimal column
  // would overrun its inter-buffer.
  pEnv->calcMemSize =
      (int32_t)(SUM_RES_GET_SIZE(pFunc->node.resType.type)) + distinctValueSetExtraSize(pFunc);
  return true;
}

void sumFunctionCleanup(SqlFunctionCtx* pCtx) {
  // The set is addressed from the end of the inter-buffer, so baseSize is only a lower bound used
  // to reject non-DISTINCT ctxs. SSumRes is the smaller of the two result structs, so it is the
  // safe bound for both the plain and decimal variants.
  distinctValueSetCleanup(pCtx, (int32_t)sizeof(SSumRes));
}

static bool funcNotSupportStringSma(SFunctionNode* pFunc) {
  SNode* pParam;
  switch (pFunc->funcType) {
    case FUNCTION_TYPE_MAX:
    case FUNCTION_TYPE_MIN:
    case FUNCTION_TYPE_SUM:
    case FUNCTION_TYPE_AVG:
    case FUNCTION_TYPE_AVG_PARTIAL:
    case FUNCTION_TYPE_PERCENTILE:
    case FUNCTION_TYPE_SPREAD:
    case FUNCTION_TYPE_SPREAD_PARTIAL:
    case FUNCTION_TYPE_SPREAD_MERGE:
    case FUNCTION_TYPE_TWA:
    case FUNCTION_TYPE_TWAVG_LINEAR:
    case FUNCTION_TYPE_TWAVG_LOCF:
    case FUNCTION_TYPE_TWSUM_LINEAR:
    case FUNCTION_TYPE_TWSUM_LOCF:
    case FUNCTION_TYPE_TWVAR_LINEAR:
    case FUNCTION_TYPE_TWVAR_LOCF:
    case FUNCTION_TYPE_ELAPSED:
      pParam = nodesListGetNode(pFunc->pParameterList, 0);
      if (pParam && nodesIsExprNode(pParam) && (IS_VAR_DATA_TYPE(((SExprNode*)pParam)->resType.type))) {
        return true;
      }
      break;
    default:
      break;
  }
  return false;
}

EFuncDataRequired statisDataRequired(SFunctionNode* pFunc, STimeWindow* pTimeWindow) {
  if (funcNotSupportStringSma(pFunc) || funcHasDecimalConstParam(pFunc)) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }
  return FUNC_DATA_REQUIRED_SMA_LOAD;
}

EFuncDataRequired distinctStatisDataRequired(SFunctionNode* pFunc, STimeWindow* pTimeWindow) {
  if (pFunc != NULL && pFunc->isDistinct) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }
  return statisDataRequired(pFunc, pTimeWindow);
}

int32_t minmaxFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;  // not initialized since it has been initialized
  }

  SMinmaxResInfo* buf = GET_ROWCELL_INTERBUF(pResultInfo);
  buf->assign = false;
  buf->tuplePos.pageId = -1;

  buf->nullTupleSaved = false;
  buf->nullTuplePos.pageId = -1;
  buf->str = NULL;
  return TSDB_CODE_SUCCESS;
}

bool getMinmaxFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  COMPILE_TIME_ASSERT(sizeof(SMinmaxResInfo) == sizeof(SOldMinMaxResInfo));
  pEnv->calcMemSize = sizeof(SMinmaxResInfo);
  return true;
}

int32_t minFunction(SqlFunctionCtx* pCtx) {
  int32_t numOfElems = 0;
  int32_t code = doMinMaxHelper(pCtx, 1, &numOfElems);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  SET_VAL(GET_RES_INFO(pCtx), numOfElems, 1);
  return TSDB_CODE_SUCCESS;
}

int32_t maxFunction(SqlFunctionCtx* pCtx) {
  int32_t numOfElems = 0;
  int32_t code = doMinMaxHelper(pCtx, 0, &numOfElems);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  SET_VAL(GET_RES_INFO(pCtx), numOfElems, 1);
  return TSDB_CODE_SUCCESS;
}

static int32_t setNullSelectivityValue(SqlFunctionCtx* pCtx, SSDataBlock* pBlock, int32_t rowIndex);
static int32_t setSelectivityValue(SqlFunctionCtx* pCtx, SSDataBlock* pBlock, const STuplePos* pTuplePos,
                                   int32_t rowIndex);

int32_t minmaxFunctionFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  int32_t code = TSDB_CODE_SUCCESS;

  SResultRowEntryInfo* pEntryInfo = GET_RES_INFO(pCtx);
  SMinmaxResInfo*      pRes = GET_ROWCELL_INTERBUF(pEntryInfo);

  int32_t slotId = pCtx->pExpr->base.resSchema.slotId;
  int32_t currentRow = pBlock->info.rows;

  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  if (pEntryInfo->numOfRes > 0 &&
      (pRes->type < TSDB_DATA_TYPE_NULL || pRes->type >= TSDB_DATA_TYPE_MAX || pCol->info.type != pRes->type)) {
    if (IS_VAR_DATA_TYPE(pRes->type)) {
      taosMemoryFreeClear(pRes->str);
    }
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  pEntryInfo->isNullRes = (pEntryInfo->numOfRes == 0) ? 1 : 0;

  // NOTE: do nothing change it, for performance issue
  if (!pEntryInfo->isNullRes) {
    switch (pCol->info.type) {
      case TSDB_DATA_TYPE_UBIGINT:
      case TSDB_DATA_TYPE_BIGINT:
      case TSDB_DATA_TYPE_TIMESTAMP:
        ((int64_t*)pCol->pData)[currentRow] = pRes->v;
        break;
      case TSDB_DATA_TYPE_UINT:
      case TSDB_DATA_TYPE_INT:
        colDataSetInt32(pCol, currentRow, (int32_t*)&pRes->v);
        break;
      case TSDB_DATA_TYPE_USMALLINT:
      case TSDB_DATA_TYPE_SMALLINT:
        colDataSetInt16(pCol, currentRow, (int16_t*)&pRes->v);
        break;
      case TSDB_DATA_TYPE_BOOL:
      case TSDB_DATA_TYPE_UTINYINT:
      case TSDB_DATA_TYPE_TINYINT:
        colDataSetInt8(pCol, currentRow, (int8_t*)&pRes->v);
        break;
      case TSDB_DATA_TYPE_DOUBLE:
        colDataSetDouble(pCol, currentRow, (double*)&pRes->v);
        break;
      case TSDB_DATA_TYPE_FLOAT: {
        float v = GET_FLOAT_VAL(&pRes->v);
        colDataSetFloat(pCol, currentRow, &v);
        break;
      }
      case TSDB_DATA_TYPE_VARBINARY:
      case TSDB_DATA_TYPE_VARCHAR:
      case TSDB_DATA_TYPE_NCHAR: {
        code = colDataSetVal(pCol, currentRow, pRes->str, false);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
        break;
      }
      case TSDB_DATA_TYPE_DECIMAL64:
        code = colDataSetVal(pCol, currentRow, (const char*)&pRes->v, false);
        break;
      case TSDB_DATA_TYPE_DECIMAL:
        code = colDataSetVal(pCol, currentRow, (void*)pRes->dec, false);
        break;
    }
  } else {
    colDataSetNULL(pCol, currentRow);
  }

  if (IS_VAR_DATA_TYPE(pRes->type)) taosMemoryFreeClear(pRes->str);
  if (pCtx->subsidiaries.num > 0) {
    if (pEntryInfo->numOfRes > 0) {
      code = setSelectivityValue(pCtx, pBlock, &pRes->tuplePos, currentRow);
    } else {
      code = setNullSelectivityValue(pCtx, pBlock, currentRow);
    }
  }

  return code;
}

int32_t setNullSelectivityValue(SqlFunctionCtx* pCtx, SSDataBlock* pBlock, int32_t rowIndex) {
  if (pCtx->subsidiaries.num <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t j = 0; j < pCtx->subsidiaries.num; ++j) {
    SqlFunctionCtx* pc = pCtx->subsidiaries.pCtx[j];
    int32_t         dstSlotId = pc->pExpr->base.resSchema.slotId;

    SColumnInfoData* pDstCol = taosArrayGet(pBlock->pDataBlock, dstSlotId);
    if (NULL == pDstCol) {
      return terrno;
    }
    colDataSetNULL(pDstCol, rowIndex);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t setSelectivityValue(SqlFunctionCtx* pCtx, SSDataBlock* pBlock, const STuplePos* pTuplePos, int32_t rowIndex) {
  if (pCtx->subsidiaries.num <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  if ((pCtx->saveHandle.pBuf != NULL && pTuplePos->pageId != -1) ||
      (pCtx->saveHandle.pState && pTuplePos->streamTupleKey.ts > 0)) {
    int32_t numOfCols = pCtx->subsidiaries.num;
    char*   p = NULL;
    int32_t code = loadTupleData(pCtx, pTuplePos, &p);
    if (p == NULL || TSDB_CODE_SUCCESS != code) {
      qError("Load tuple data failed since %s, groupId:%" PRIu64 ", ts:%" PRId64, terrstr(),
             pTuplePos->streamTupleKey.groupId, pTuplePos->streamTupleKey.ts);
      return TSDB_CODE_NOT_FOUND;
    }

    bool* nullList = (bool*)p;
    char* pStart = (char*)(nullList + numOfCols * sizeof(bool));

    // todo set the offset value to optimize the performance.
    for (int32_t j = 0; j < numOfCols; ++j) {
      SqlFunctionCtx* pc = pCtx->subsidiaries.pCtx[j];
      int32_t         dstSlotId = pc->pExpr->base.resSchema.slotId;

      SColumnInfoData* pDstCol = taosArrayGet(pBlock->pDataBlock, dstSlotId);
      if (NULL == pDstCol) {
        return terrno;
      }
      if (nullList[j]) {
        colDataSetNULL(pDstCol, rowIndex);
      } else {
        code = colDataSetValOrCover(pDstCol, rowIndex, pStart, false);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
      }
      pStart += pDstCol->info.bytes;
    }
  }

  return TSDB_CODE_SUCCESS;
}

// This function append the selectivity to subsidiaries function context directly, without fetching data
// from intermediate disk based buf page
int32_t appendSelectivityValue(SqlFunctionCtx* pCtx, int32_t rowIndex, int32_t pos) {
  if (pCtx->subsidiaries.num <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t j = 0; j < pCtx->subsidiaries.num; ++j) {
    SqlFunctionCtx* pc = pCtx->subsidiaries.pCtx[j];

    // get data from source col
    SFunctParam* pFuncParam = &pc->pExpr->base.pParam[0];
    int32_t      srcSlotId = pFuncParam->pCol->slotId;

    SColumnInfoData* pSrcCol = taosArrayGet(pCtx->pSrcBlock->pDataBlock, srcSlotId);
    if (NULL == pSrcCol) {
      return TSDB_CODE_OUT_OF_RANGE;
    }

    char* pData = colDataGetData(pSrcCol, rowIndex);

    // append to dest col
    int32_t dstSlotId = pc->pExpr->base.resSchema.slotId;

    SColumnInfoData* pDstCol = taosArrayGet(pCtx->pDstBlock->pDataBlock, dstSlotId);
    if (NULL == pDstCol) {
      return TSDB_CODE_OUT_OF_RANGE;
    }

    if (colDataIsNull_s(pSrcCol, rowIndex) == true) {
      colDataSetNULL(pDstCol, pos);
    } else {
      code = colDataSetVal(pDstCol, pos, pData, false);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
  }
  return code;
}

void replaceTupleData(STuplePos* pDestPos, STuplePos* pSourcePos) { *pDestPos = *pSourcePos; }

#define COMPARE_MINMAX_DATA(type) (((*(type*)&pDBuf->v) < (*(type*)&pSBuf->v)) ^ isMinFunc)
int32_t minMaxCombine(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx, int32_t isMinFunc) {
  SResultRowEntryInfo* pDResInfo = GET_RES_INFO(pDestCtx);
  SMinmaxResInfo*      pDBuf = GET_ROWCELL_INTERBUF(pDResInfo);

  SResultRowEntryInfo* pSResInfo = GET_RES_INFO(pSourceCtx);
  SMinmaxResInfo*      pSBuf = GET_ROWCELL_INTERBUF(pSResInfo);
  int16_t              type = pDBuf->type == TSDB_DATA_TYPE_NULL ? pSBuf->type : pDBuf->type;

  switch (type) {
    case TSDB_DATA_TYPE_UBIGINT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
      if (pSBuf->assign && (COMPARE_MINMAX_DATA(int64_t) || !pDBuf->assign)) {
        pDBuf->v = pSBuf->v;
        replaceTupleData(&pDBuf->tuplePos, &pSBuf->tuplePos);
        pDBuf->assign = true;
      }
      break;
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_INT:
      if (pSBuf->assign && (COMPARE_MINMAX_DATA(int32_t) || !pDBuf->assign)) {
        pDBuf->v = pSBuf->v;
        replaceTupleData(&pDBuf->tuplePos, &pSBuf->tuplePos);
        pDBuf->assign = true;
      }
      break;
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_SMALLINT:
      if (pSBuf->assign && (COMPARE_MINMAX_DATA(int16_t) || !pDBuf->assign)) {
        pDBuf->v = pSBuf->v;
        replaceTupleData(&pDBuf->tuplePos, &pSBuf->tuplePos);
        pDBuf->assign = true;
      }
      break;
    case TSDB_DATA_TYPE_BOOL:
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_TINYINT:
      if (pSBuf->assign && (COMPARE_MINMAX_DATA(int8_t) || !pDBuf->assign)) {
        pDBuf->v = pSBuf->v;
        replaceTupleData(&pDBuf->tuplePos, &pSBuf->tuplePos);
        pDBuf->assign = true;
      }
      break;
    case TSDB_DATA_TYPE_DOUBLE:
    case TSDB_DATA_TYPE_FLOAT: {
      if (pSBuf->assign && (COMPARE_MINMAX_DATA(double) || !pDBuf->assign)) {
        pDBuf->v = pSBuf->v;
        replaceTupleData(&pDBuf->tuplePos, &pSBuf->tuplePos);
        pDBuf->assign = true;
      }
      break;
    }
    case TSDB_DATA_TYPE_DECIMAL64: {
      const SDecimalOps* pOps = getDecimalOps(type);
      if (pSBuf->assign &&
          ((pOps->lt(&pDBuf->v, &pSBuf->v, DECIMAL_WORD_NUM(Decimal64)) ^ isMinFunc) || !pDBuf->assign)) {
        pDBuf->v = pSBuf->v;
        replaceTupleData(&pDBuf->tuplePos, &pSBuf->tuplePos);
        pDBuf->assign = true;
      }
    } break;
    case TSDB_DATA_TYPE_DECIMAL: {
      const SDecimalOps* pOps = getDecimalOps(type);
      if (pSBuf->assign && (pOps->lt(pDBuf->dec, pSBuf->dec, DECIMAL_WORD_NUM(Decimal)) ^ isMinFunc) ||
          !pDBuf->assign) {
        memcpy(pDBuf->dec, pSBuf->dec, DECIMAL128_BYTES);
        replaceTupleData(&pDBuf->tuplePos, &pSBuf->tuplePos);
        pDBuf->assign = true;
      }
    } break;
    default:
      if (pSBuf->assign && (strcmp(pDBuf->str, pSBuf->str) || !pDBuf->assign)) {
        // The dest buffer was malloc'd at the first parameter's planned width (see
        // doMinMaxHelper and getFuncFirstParamColBytes); a virtual table column may carry a
        // wider value (full source value by design) -- refuse to overrun it.  Copy the whole
        // varData (length prefix included) so the dest length prefix stays consistent with
        // the payload, as doExtractVal writes it.
        int32_t dataLen = varDataTLen(pSBuf->str);
        // The dest buffer was malloc'd at the runtime input column's width (see
        // doMinMaxHelper), which is the authoritative bound; fall back to the planned
        // parameter width when the merge ctx has no input bound yet.
        int32_t bufWidth = (NULL != pDestCtx->input.pData && NULL != pDestCtx->input.pData[0])
                               ? pDestCtx->input.pData[0]->info.bytes
                               : getFuncFirstParamColBytes(pDestCtx);
        if (dataLen > bufWidth) {
          qError("min/max combined value needs %d bytes, buffer width is %d", dataLen, bufWidth);
          return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
        }
        memcpy(pDBuf->str, pSBuf->str, dataLen);
        replaceTupleData(&pDBuf->tuplePos, &pSBuf->tuplePos);
        pDBuf->assign = true;
      }
      break;
  }
  pDResInfo->numOfRes = TMAX(pDResInfo->numOfRes, pSResInfo->numOfRes);
  pDResInfo->isNullRes &= pSResInfo->isNullRes;
  return TSDB_CODE_SUCCESS;
}

int32_t minCombine(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx) {
  return minMaxCombine(pDestCtx, pSourceCtx, 1);
}
int32_t maxCombine(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx) {
  return minMaxCombine(pDestCtx, pSourceCtx, 0);
}

int32_t getStdInfoSize() { return (int32_t)sizeof(SStdRes); }

bool getStdFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SStdRes);
  return true;
}

int32_t stdFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SStdRes* pRes = GET_ROWCELL_INTERBUF(pResultInfo);
  (void)memset(pRes, 0, sizeof(SStdRes));
  return TSDB_CODE_SUCCESS;
}

int32_t stdFunction(SqlFunctionCtx* pCtx) {
  int32_t numOfElem = 0;

  // Only the pre-computing information loaded and actual data does not loaded
  SInputColumnInfoData* pInput = &pCtx->input;
  int32_t               type = pInput->pData[0]->info.type;

  SStdRes* pStdRes = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));

  // computing based on the true data block
  SColumnInfoData* pCol = pInput->pData[0];

  int32_t start = pInput->startRowIndex;
  int32_t numOfRows = pInput->numOfRows;

  if (IS_NULL_TYPE(type)) {
    numOfElem = 0;
    goto _stddev_over;
  }
  pStdRes->type = type;

  switch (type) {
    case TSDB_DATA_TYPE_TINYINT: {
      int8_t* plist = (int8_t*)pCol->pData;
      for (int32_t i = start; i < numOfRows + start; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem += 1;
        pStdRes->count += 1;
        double nr = (double)plist[i];
        if (pStdRes->count == 1) {
          pStdRes->dsum = nr;
        } else {
          double          s_kminusone = pStdRes->dsum;
          volatile double diff = nr - s_kminusone;
          pStdRes->dsum = s_kminusone + diff / (double)pStdRes->count;
          pStdRes->quadraticDSum += diff * (nr - pStdRes->dsum);
        }
      }

      break;
    }

    case TSDB_DATA_TYPE_SMALLINT: {
      int16_t* plist = (int16_t*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem += 1;
        pStdRes->count += 1;
        double nr = (double)plist[i];
        if (pStdRes->count == 1) {
          pStdRes->dsum = nr;
        } else {
          double          s_kminusone = pStdRes->dsum;
          volatile double diff = nr - s_kminusone;
          pStdRes->dsum = s_kminusone + diff / (double)pStdRes->count;
          pStdRes->quadraticDSum += diff * (nr - pStdRes->dsum);
        }
      }
      break;
    }

    case TSDB_DATA_TYPE_INT: {
      int32_t* plist = (int32_t*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem += 1;
        pStdRes->count += 1;
        double nr = (double)plist[i];
        if (pStdRes->count == 1) {
          pStdRes->dsum = nr;
        } else {
          double          s_kminusone = pStdRes->dsum;
          volatile double diff = nr - s_kminusone;
          pStdRes->dsum = s_kminusone + diff / (double)pStdRes->count;
          pStdRes->quadraticDSum += diff * (nr - pStdRes->dsum);
        }
      }

      break;
    }

    case TSDB_DATA_TYPE_BIGINT: {
      int64_t* plist = (int64_t*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem += 1;
        pStdRes->count += 1;
        double nr = (double)plist[i];
        if (pStdRes->count == 1) {
          pStdRes->dsum = nr;
        } else {
          double          s_kminusone = pStdRes->dsum;
          volatile double diff = nr - s_kminusone;
          pStdRes->dsum = s_kminusone + diff / (double)pStdRes->count;
          pStdRes->quadraticDSum += diff * (nr - pStdRes->dsum);
        }
      }
      break;
    }

    case TSDB_DATA_TYPE_UTINYINT: {
      uint8_t* plist = (uint8_t*)pCol->pData;
      for (int32_t i = start; i < numOfRows + start; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem += 1;
        pStdRes->count += 1;
        double nr = (double)plist[i];
        if (pStdRes->count == 1) {
          pStdRes->dsum = nr;
        } else {
          double          s_kminusone = pStdRes->dsum;
          volatile double diff = nr - s_kminusone;
          pStdRes->dsum = s_kminusone + diff / (double)pStdRes->count;
          pStdRes->quadraticDSum += diff * (nr - pStdRes->dsum);
        }
      }

      break;
    }

    case TSDB_DATA_TYPE_USMALLINT: {
      uint16_t* plist = (uint16_t*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem += 1;
        pStdRes->count += 1;
        double nr = (double)plist[i];
        if (pStdRes->count == 1) {
          pStdRes->dsum = nr;
        } else {
          double          s_kminusone = pStdRes->dsum;
          volatile double diff = nr - s_kminusone;
          pStdRes->dsum = s_kminusone + diff / (double)pStdRes->count;
          pStdRes->quadraticDSum += diff * (nr - pStdRes->dsum);
        }
      }
      break;
    }

    case TSDB_DATA_TYPE_UINT: {
      uint32_t* plist = (uint32_t*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem += 1;
        pStdRes->count += 1;
        double nr = (double)plist[i];
        if (pStdRes->count == 1) {
          pStdRes->dsum = nr;
        } else {
          double          s_kminusone = pStdRes->dsum;
          volatile double diff = nr - s_kminusone;
          pStdRes->dsum = s_kminusone + diff / (double)pStdRes->count;
          pStdRes->quadraticDSum += diff * (nr - pStdRes->dsum);
        }
      }

      break;
    }

    case TSDB_DATA_TYPE_UBIGINT: {
      uint64_t* plist = (uint64_t*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem += 1;
        pStdRes->count += 1;
        double nr = (double)plist[i];
        if (pStdRes->count == 1) {
          pStdRes->dsum = nr;
        } else {
          double          s_kminusone = pStdRes->dsum;
          volatile double diff = nr - s_kminusone;
          pStdRes->dsum = s_kminusone + diff / (double)pStdRes->count;
          pStdRes->quadraticDSum += diff * (nr - pStdRes->dsum);
        }
      }
      break;
    }

    case TSDB_DATA_TYPE_FLOAT: {
      float* plist = (float*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem += 1;
        pStdRes->count += 1;
        double nr = (double)plist[i];
        if (pStdRes->count == 1) {
          pStdRes->dsum = nr;
        } else {
          double          s_kminusone = pStdRes->dsum;
          volatile double diff = nr - s_kminusone;
          pStdRes->dsum = s_kminusone + diff / (double)pStdRes->count;
          pStdRes->quadraticDSum += diff * (nr - pStdRes->dsum);
        }
      }
      break;
    }

    case TSDB_DATA_TYPE_DOUBLE: {
      double* plist = (double*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem += 1;
        pStdRes->count += 1;
        double nr = (double)plist[i];
        if (pStdRes->count == 1) {
          pStdRes->dsum = nr;
        } else {
          double          s_kminusone = pStdRes->dsum;
          volatile double diff = nr - s_kminusone;
          pStdRes->dsum = s_kminusone + diff / (double)pStdRes->count;
          pStdRes->quadraticDSum += diff * (nr - pStdRes->dsum);
        }
      }
      break;
    }

    default:
      break;
  }

_stddev_over:
  // data in the check operation are all null, not output
  SET_VAL(GET_RES_INFO(pCtx), numOfElem, 1);
  return TSDB_CODE_SUCCESS;
}

static void stdTransferInfo(SStdRes* pInput, SStdRes* pOutput) {
  if (IS_NULL_TYPE(pInput->type)) {
    return;
  }
  pOutput->type = pInput->type;
  if (pOutput->count == 0) {
    pOutput->quadraticDSum += pInput->quadraticDSum;
    pOutput->dsum += pInput->dsum;
    pOutput->count = pInput->count;
  } else if (pInput->count > 0) {
    double totalCount = pOutput->count + pInput->count;
    double totalSum = pInput->count * pInput->dsum + pOutput->count * pOutput->dsum;
    double mean = totalSum / totalCount;

    /*
    pOutput->quadraticDSum += pInput->quadraticDSum + pInput->count * pInput->dsum * pInput->dsum +
                              pOutput->count * pOutput->dsum * pOutput->dsum - totalSum * mean;
    */

    double diff = pInput->dsum - pOutput->dsum;
    pOutput->quadraticDSum += pInput->quadraticDSum + pInput->count * pOutput->count * (diff * diff) / totalCount;
    pOutput->dsum = mean;
    pOutput->count += pInput->count;
  }
}

int32_t stdFunctionMerge(SqlFunctionCtx* pCtx) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pCol = pInput->pData[0];

  if (IS_NULL_TYPE(pCol->info.type)) {
    SET_VAL(GET_RES_INFO(pCtx), 0, 1);
    return TSDB_CODE_SUCCESS;
  }

  if (pCol->info.type != TSDB_DATA_TYPE_BINARY) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  SStdRes* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));

  for (int32_t i = pInput->startRowIndex; i < pInput->startRowIndex + pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pCol, i)) continue;
    char*    data = colDataGetData(pCol, i);
    if (data == NULL || varDataLen(data) != sizeof(SStdRes)) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    SStdRes* pInputInfo = (SStdRes*)varDataVal(data);
    stdTransferInfo(pInputInfo, pInfo);
  }

  SET_VAL(GET_RES_INFO(pCtx), 1, 1);
  return TSDB_CODE_SUCCESS;
}

int32_t stddevFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SStdRes*              pStddevRes = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  int32_t               type = pStddevRes->type;
  double                avg;

  if (pStddevRes->count == 0) {
    GET_RES_INFO(pCtx)->numOfRes = 0;

    return functionFinalize(pCtx, pBlock);
  }

  if (pStddevRes->count == 1) {
    pStddevRes->result = 0.0;
  } else {
    pStddevRes->result = sqrt(pStddevRes->quadraticDSum / pStddevRes->count);
  }

  // check for overflow
  if (isinf(pStddevRes->result) || isnan(pStddevRes->result)) {
    GET_RES_INFO(pCtx)->numOfRes = 0;
  }

  return functionFinalize(pCtx, pBlock);
}

int32_t stdvarFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SStdRes*              pStdvarRes = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  int32_t               type = pStdvarRes->type;
  double                avg;

  if (pStdvarRes->count == 0) {
    GET_RES_INFO(pCtx)->numOfRes = 0;
    return functionFinalize(pCtx, pBlock);
  }

  if (pStdvarRes->count == 1) {
    pStdvarRes->result = 0.0;
  } else {
    pStdvarRes->result = pStdvarRes->quadraticDSum / pStdvarRes->count;
  }

  // check for overflow
  if (isinf(pStdvarRes->result) || isnan(pStdvarRes->result)) {
    GET_RES_INFO(pCtx)->numOfRes = 0;
  }

  return functionFinalize(pCtx, pBlock);
}

int32_t stdPartialFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SStdRes*             pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  int32_t              resultBytes = getStdInfoSize();
  char*                res = taosMemoryCalloc(resultBytes + VARSTR_HEADER_SIZE, sizeof(char));

  if (NULL == res) {
    return terrno;
  }
  (void)memcpy(varDataVal(res), pInfo, resultBytes);
  varDataSetLen(res, resultBytes);

  int32_t          slotId = pCtx->pExpr->base.resSchema.slotId;
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    taosMemoryFree(res);
    return TSDB_CODE_OUT_OF_RANGE;
  }

  int32_t code = colDataSetVal(pCol, pBlock->info.rows, res, false);

  taosMemoryFree(res);
  return code;
}

int32_t stdCombine(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx) {
  SResultRowEntryInfo* pDResInfo = GET_RES_INFO(pDestCtx);
  SStdRes*             pDBuf = GET_ROWCELL_INTERBUF(pDResInfo);

  SResultRowEntryInfo* pSResInfo = GET_RES_INFO(pSourceCtx);
  SStdRes*             pSBuf = GET_ROWCELL_INTERBUF(pSResInfo);
  int16_t              type = pDBuf->type == TSDB_DATA_TYPE_NULL ? pSBuf->type : pDBuf->type;

  stdTransferInfo(pSBuf, pDBuf);

  pDResInfo->numOfRes = TMAX(pDResInfo->numOfRes, pSResInfo->numOfRes);
  pDResInfo->isNullRes &= pSResInfo->isNullRes;
  return TSDB_CODE_SUCCESS;
}

int32_t stddevsampFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SStdRes*              pStddevRes = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  double                avg;

  if (pStddevRes->count == 0) {
    GET_RES_INFO(pCtx)->numOfRes = 0;
    return functionFinalize(pCtx, pBlock);
  }

  if (pStddevRes->count == 1) {
    pStddevRes->result = 0.0;
  } else {
    pStddevRes->result = sqrt(pStddevRes->quadraticDSum / (pStddevRes->count - 1));
  }

  // check for overflow
  if (isinf(pStddevRes->result) || isnan(pStddevRes->result)) {
    GET_RES_INFO(pCtx)->numOfRes = 0;
  }

  return functionFinalize(pCtx, pBlock);
}

int32_t stdvarsampFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SStdRes*              pStddevRes = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  double                avg;

  if (pStddevRes->count == 0) {
    GET_RES_INFO(pCtx)->numOfRes = 0;
    return functionFinalize(pCtx, pBlock);
  }

  if (pStddevRes->count == 1) {
    pStddevRes->result = 0.0;
  } else {
    pStddevRes->result = pStddevRes->quadraticDSum / (pStddevRes->count - 1);
  }

  // check for overflow
  if (isinf(pStddevRes->result) || isnan(pStddevRes->result)) {
    GET_RES_INFO(pCtx)->numOfRes = 0;
  }

  return functionFinalize(pCtx, pBlock);
}

bool gconcatGetFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SGconcatRes);
  return true;
}

int32_t gconcatFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SGconcatRes* pRes = GET_ROWCELL_INTERBUF(pResultInfo);
  (void)memset(pRes, 0, sizeof(SGconcatRes));

  // pRes->separator = varDataVal(pCtx->param[0].param.pz);

  int32_t sepParamIdx = pCtx->numOfParams - 1;
  pRes->separator = pCtx->param[sepParamIdx].param.pz;
  pRes->type = pCtx->param[sepParamIdx].param.nType;

  /*
  SInputColumnInfoData* pInput = &pCtx->input;
  int32_t               type = pInput->pData[0]->info.type;

  pRes->nchar = (type == TSDB_DATA_TYPE_NCHAR);
  */

  return TSDB_CODE_SUCCESS;
}

static int32_t gconcatHelper(const char* input, char* output, bool hasNchar, int32_t type, VarDataLenT* dataLen,
                             int32_t maxPayload, void* charsetCxt) {
  if (input == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  // maxPayload follows the result buffer (a fixed TSDB_MAX_FIELD_LEN block, see gconcatFunction)
  // and the declared result column, whichever is narrower, so a long group (a virtual table
  // column carrying full source values makes each term wider) can never overrun either.
  if (hasNchar && type == TSDB_DATA_TYPE_VARCHAR) {
    TdUcs4* newBuf = taosMemoryCalloc((varDataLen(input) + 1) * TSDB_NCHAR_SIZE, 1);
    if (NULL == newBuf) {
      return terrno;
    }
    int32_t len = varDataLen(input);
    bool    ret =
        taosMbsToUcs4(varDataVal(input), len, newBuf, (varDataLen(input) + 1) * TSDB_NCHAR_SIZE, &len, charsetCxt);
    if (!ret) {
      taosMemoryFree(newBuf);
      return TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
    }
    if ((int32_t)*dataLen + len > maxPayload) {
      taosMemoryFree(newBuf);
      qError("concat result needs %d bytes, buffer capacity is %d", (int32_t)*dataLen + len, maxPayload);
      return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
    }
    (void)memcpy(varDataVal(output) + *dataLen, newBuf, len);
    *dataLen += len;
    taosMemoryFree(newBuf);
  } else {
    if ((int32_t)*dataLen + (int32_t)varDataLen(input) > maxPayload) {
      qError("concat result needs %d bytes, buffer capacity is %d", (int32_t)*dataLen + (int32_t)varDataLen(input),
             maxPayload);
      return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
    }
    (void)memcpy(varDataVal(output) + *dataLen, varDataVal(input), varDataLen(input));
    *dataLen += varDataLen(input);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t gconcatFunction(SqlFunctionCtx* pCtx) {
  int32_t               code = 0, numOfElem = 0;
  SInputColumnInfoData* pInput = &pCtx->input;
  int32_t               rowStart = pInput->startRowIndex;
  int32_t               numOfRows = pInput->numOfRows;
  int32_t               numOfCols = pInput->numOfInputCols;
  SResultRowEntryInfo*  pResInfo = GET_RES_INFO(pCtx);
  SGconcatRes*          pRes = GET_ROWCELL_INTERBUF(pResInfo);
  char*                 sep = pRes->separator;
  bool                  hasNchar = pRes->nchar;
  VarDataLenT           dataLen = 0;
  bool                  hasResultValue = (pResInfo->numOfRes > 0);

  if (!pRes->result) {
    pRes->result = taosMemoryCalloc(1, TSDB_MAX_FIELD_LEN);
    if (!pRes->result) {
      return terrno;
    }
    pCtx->needCleanup = true;

    pCtx->pendingCleanup += 1;

    varDataSetLen(pRes->result, 0);

    for (int c = 0; c < numOfCols - 1; ++c) {
      SColumnInfoData* pCol = pInput->pData[c];
      int32_t          type = pCol->info.type;

      if (TSDB_DATA_TYPE_NCHAR == type) {
        pRes->nchar = true;
      }
    }
  } else {
    dataLen = varDataLen(pRes->result);
  }

  hasNchar = pRes->nchar;

  // the declared result width is the hard limit: a stream may narrow its output column, and a
  // value that does not fit it could be written into a row that cannot be read back
  int32_t maxPayload = TSDB_MAX_FIELD_LEN - (int32_t)VARSTR_HEADER_SIZE;
  if (pCtx->pExpr != NULL && pCtx->pExpr->base.resSchema.bytes > (int32_t)VARSTR_HEADER_SIZE) {
    maxPayload = TMIN(maxPayload, pCtx->pExpr->base.resSchema.bytes - (int32_t)VARSTR_HEADER_SIZE);
  }

  // computing based on the true data block
  char*            buf = pRes->result;
  SColumnInfoData* pCol = pInput->pData[numOfCols - 1];

  sep = colDataGetData(pCol, 0);
  pRes->type = pCol->info.type;
  for (int r = rowStart; r < rowStart + numOfRows; ++r) {
    bool rowHasValue = false;

    for (int c = 0; c < numOfCols - 1; ++c) {
      SColumnInfoData* pCol = pInput->pData[c];
      int32_t          type = pCol->info.type;

      if (IS_NULL_TYPE(type) || colDataIsNull_s(pCol, r)) {
        continue;
      }

      if (!rowHasValue && hasResultValue) {
        // concat the separator before the first non-null value of this row
        code = gconcatHelper(sep, buf, hasNchar, pRes->type, &dataLen, maxPayload, NULL);
        if (code) {
          goto _over;
        }
      }

      // concat this row's all columns
      code =
          gconcatHelper(colDataGetData(pCol, r), buf, hasNchar, pInput->pData[c]->info.type, &dataLen, maxPayload,
                        NULL);
      if (code) {
        goto _over;
      }

      rowHasValue = true;
    }

    hasResultValue |= rowHasValue;
  }

  varDataSetLen(buf, dataLen);
  if (hasResultValue) {
    numOfElem += 1;
  }

_over:
  // data in the check operation are all null, not output
  SET_VAL(GET_RES_INFO(pCtx), numOfElem, 1);
  return code;
}

int32_t gconcatFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  int32_t               code = 0;
  SInputColumnInfoData* pInput = &pCtx->input;
  SGconcatRes*          pRes = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  SResultRowEntryInfo*  pResInfo = GET_RES_INFO(pCtx);
  int32_t               slotId = pCtx->pExpr->base.resSchema.slotId;
  SColumnInfoData*      pCol = taosArrayGet(pBlock->pDataBlock, slotId);

  if (NULL == pCol) {
    gconcatFunctionCleanup(pCtx);
    return TSDB_CODE_OUT_OF_RANGE;
  }

  pResInfo->isNullRes = (pResInfo->numOfRes == 0) ? 1 : 0;
  code = colDataSetVal(pCol, pBlock->info.rows, pRes->result, pResInfo->isNullRes);

  gconcatFunctionCleanup(pCtx);

  return code;
}

void gconcatFunctionCleanup(SqlFunctionCtx* pCtx) {
  if (pCtx == NULL || GET_RES_INFO(pCtx) == NULL) {
    return;
  }
  SGconcatRes* pRes = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  if (pRes->result != NULL) {
    taosMemoryFreeClear(pRes->result);
    pCtx->pendingCleanup -= 1;
    pCtx->needCleanup = pCtx->pendingCleanup > 0;
  }
}

bool getLeastSQRFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SLeastSQRInfo);
  return true;
}

int32_t leastSQRFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SLeastSQRInfo* pInfo = GET_ROWCELL_INTERBUF(pResultInfo);

  GET_TYPED_DATA(pInfo->startVal, double, pCtx->param[1].param.nType, &pCtx->param[1].param.i,
                 typeGetTypeModFromCol(pCtx->param[1].pCol));
  GET_TYPED_DATA(pInfo->stepVal, double, pCtx->param[2].param.nType, &pCtx->param[2].param.i,
                 typeGetTypeModFromCol(pCtx->param[2].pCol));
  return TSDB_CODE_SUCCESS;
}

int32_t leastSQRFunction(SqlFunctionCtx* pCtx) {
  int32_t numOfElem = 0;

  SInputColumnInfoData* pInput = &pCtx->input;
  int32_t               type = pInput->pData[0]->info.type;

  SLeastSQRInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));

  SColumnInfoData* pCol = pInput->pData[0];

  double(*param)[3] = pInfo->matrix;
  double x = pInfo->startVal;

  int32_t start = pInput->startRowIndex;
  int32_t numOfRows = pInput->numOfRows;

  switch (type) {
    case TSDB_DATA_TYPE_TINYINT: {
      int8_t* plist = (int8_t*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }
        numOfElem++;
        LEASTSQR_CAL(param, x, plist, i, pInfo->stepVal);
      }
      break;
    }
    case TSDB_DATA_TYPE_SMALLINT: {
      int16_t* plist = (int16_t*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem++;
        LEASTSQR_CAL(param, x, plist, i, pInfo->stepVal);
      }
      break;
    }

    case TSDB_DATA_TYPE_INT: {
      int32_t* plist = (int32_t*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem++;
        LEASTSQR_CAL(param, x, plist, i, pInfo->stepVal);
      }
      break;
    }

    case TSDB_DATA_TYPE_BIGINT: {
      int64_t* plist = (int64_t*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem++;
        LEASTSQR_CAL(param, x, plist, i, pInfo->stepVal);
      }
      break;
    }

    case TSDB_DATA_TYPE_UTINYINT: {
      uint8_t* plist = (uint8_t*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }
        numOfElem++;
        LEASTSQR_CAL(param, x, plist, i, pInfo->stepVal);
      }
      break;
    }
    case TSDB_DATA_TYPE_USMALLINT: {
      uint16_t* plist = (uint16_t*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem++;
        LEASTSQR_CAL(param, x, plist, i, pInfo->stepVal);
      }
      break;
    }

    case TSDB_DATA_TYPE_UINT: {
      uint32_t* plist = (uint32_t*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem++;
        LEASTSQR_CAL(param, x, plist, i, pInfo->stepVal);
      }
      break;
    }

    case TSDB_DATA_TYPE_UBIGINT: {
      uint64_t* plist = (uint64_t*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem++;
        LEASTSQR_CAL(param, x, plist, i, pInfo->stepVal);
      }
      break;
    }

    case TSDB_DATA_TYPE_FLOAT: {
      float* plist = (float*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem++;
        LEASTSQR_CAL(param, x, plist, i, pInfo->stepVal);
      }
      break;
    }

    case TSDB_DATA_TYPE_DOUBLE: {
      double* plist = (double*)pCol->pData;
      for (int32_t i = start; i < numOfRows + pInput->startRowIndex; ++i) {
        if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
          continue;
        }

        numOfElem++;
        LEASTSQR_CAL(param, x, plist, i, pInfo->stepVal);
      }
      break;
    }
    case TSDB_DATA_TYPE_NULL: {
      GET_RES_INFO(pCtx)->isNullRes = 1;
      numOfElem = 1;
      break;
    }

    default:
      break;
  }

  pInfo->startVal = x;
  pInfo->num += numOfElem;

  SET_VAL(GET_RES_INFO(pCtx), numOfElem, 1);

  return TSDB_CODE_SUCCESS;
}

int32_t leastSQRFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SLeastSQRInfo*       pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  int32_t              slotId = pCtx->pExpr->base.resSchema.slotId;
  SColumnInfoData*     pCol = taosArrayGet(pBlock->pDataBlock, slotId);

  if (NULL == pCol) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  int32_t currentRow = pBlock->info.rows;

  if (0 == pInfo->num) {
    colDataSetNULL(pCol, currentRow);
    return TSDB_CODE_SUCCESS;
  }

  double(*param)[3] = pInfo->matrix;

  param[1][1] = (double)pInfo->num;
  param[1][0] = param[0][1];

  double param00 = param[0][0] - param[1][0] * (param[0][1] / param[1][1]);
  double param02 = param[0][2] - param[1][2] * (param[0][1] / param[1][1]);

  if (0 == param00) {
    colDataSetNULL(pCol, currentRow);
    return TSDB_CODE_SUCCESS;
  }

  // param[0][1] = 0;
  double param12 = param[1][2] - param02 * (param[1][0] / param00);
  // param[1][0] = 0;
  param02 /= param00;

  param12 /= param[1][1];

  char buf[LEASTSQUARES_BUFF_LENGTH] = {0};
  char slopBuf[64] = {0};
  char interceptBuf[64] = {0};
  int  n = snprintf(slopBuf, 64, "%.6lf", param02);
  if (n > LEASTSQUARES_DOUBLE_ITEM_LENGTH) {
    (void)snprintf(slopBuf, 64, "%." DOUBLE_PRECISION_DIGITS, param02);
  }
  n = snprintf(interceptBuf, 64, "%.6lf", param12);
  if (n > LEASTSQUARES_DOUBLE_ITEM_LENGTH) {
    (void)snprintf(interceptBuf, 64, "%." DOUBLE_PRECISION_DIGITS, param12);
  }
  size_t len =
      snprintf(varDataVal(buf), sizeof(buf) - VARSTR_HEADER_SIZE, "{slop:%s, intercept:%s}", slopBuf, interceptBuf);
  varDataSetLen(buf, len);

  int32_t code = colDataSetVal(pCol, currentRow, buf, pResInfo->isNullRes);

  return code;
}

int32_t leastSQRCombine(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx) {
  SResultRowEntryInfo* pDResInfo = GET_RES_INFO(pDestCtx);
  SLeastSQRInfo*       pDBuf = GET_ROWCELL_INTERBUF(pDResInfo);
  int32_t              type = pDestCtx->input.pData[0]->info.type;
  double(*pDparam)[3] = pDBuf->matrix;

  SResultRowEntryInfo* pSResInfo = GET_RES_INFO(pSourceCtx);
  SLeastSQRInfo*       pSBuf = GET_ROWCELL_INTERBUF(pSResInfo);
  double(*pSparam)[3] = pSBuf->matrix;
  for (int32_t i = 0; i < pSBuf->num; i++) {
    pDparam[0][0] += pDBuf->startVal * pDBuf->startVal;
    pDparam[0][1] += pDBuf->startVal;
    pDBuf->startVal += pDBuf->stepVal;
  }
  pDparam[0][2] += pSparam[0][2] + pDBuf->num * pDBuf->stepVal * pSparam[1][2];
  pDparam[1][2] += pSparam[1][2];
  pDBuf->num += pSBuf->num;
  pDResInfo->numOfRes = TMAX(pDResInfo->numOfRes, pSResInfo->numOfRes);
  pDResInfo->isNullRes &= pSResInfo->isNullRes;
  return TSDB_CODE_SUCCESS;
}

bool getPercentileFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SPercentileInfo);
  return true;
}

int32_t percentileFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  // in the first round, get the min-max value of all involved data
  SPercentileInfo* pInfo = GET_ROWCELL_INTERBUF(pResultInfo);
  SET_DOUBLE_VAL(&pInfo->minval, DBL_MAX);
  SET_DOUBLE_VAL(&pInfo->maxval, -DBL_MAX);
  pInfo->numOfElems = 0;

  return TSDB_CODE_SUCCESS;
}

void percentileFunctionCleanupExt(SqlFunctionCtx* pCtx) {
  if (pCtx == NULL || GET_RES_INFO(pCtx) == NULL || GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx)) == NULL) {
    return;
  }
  SPercentileInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  if (pInfo->pMemBucket != NULL) {
    tMemBucketDestroy(&(pInfo->pMemBucket));
    pInfo->pMemBucket = NULL;
  }
}

int32_t percentileFunction(SqlFunctionCtx* pCtx) {
  int32_t              code = TSDB_CODE_SUCCESS;
  int32_t              numOfElems = 0;
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);

  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnDataAgg*       pAgg = pInput->pColumnDataAgg[0];

  SColumnInfoData* pCol = pInput->pData[0];
  SPercentileInfo* pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  if (pCtx->scanFlag == MAIN_SCAN && pInfo->stage == 0 && pInfo->numOfElems == 0) {
    pInfo->stage = 1;
    pResInfo->complete = true;
    return TSDB_CODE_SUCCESS;
  }

  int32_t          type = pCol->info.type;
  if (type <= TSDB_DATA_TYPE_NULL || type >= TSDB_DATA_TYPE_MAX || !IS_NUMERIC_TYPE(type) ||
      pCol->info.bytes != tDataTypes[type].bytes) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  if (pCtx->scanFlag == MAIN_SCAN && pInfo->stage == 0) {
    pInfo->stage += 1;
    code = tMemBucketCreate(pCol->info.bytes, type, typeGetTypeModFromColInfo(&pCol->info), pInfo->minval,
                            pInfo->maxval, pCtx->hasWindowOrGroup, &pInfo->pMemBucket, pInfo->numOfElems);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  // the first stage, only acquire the min/max value
  if (pInfo->stage == 0) {
    if (pCtx->input.colDataSMAIsSet) {
      double tmin = 0.0, tmax = 0.0;
      if (IS_SIGNED_NUMERIC_TYPE(type)) {
        tmin = (double)GET_INT64_VAL(&pAgg->min);
        tmax = (double)GET_INT64_VAL(&pAgg->max);
      } else if (IS_FLOAT_TYPE(type)) {
        tmin = GET_DOUBLE_VAL(&pAgg->min);
        tmax = GET_DOUBLE_VAL(&pAgg->max);
      } else if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
        tmin = (double)GET_UINT64_VAL(&pAgg->min);
        tmax = (double)GET_UINT64_VAL(&pAgg->max);
      }

      if (GET_DOUBLE_VAL(&pInfo->minval) > tmin) {
        SET_DOUBLE_VAL(&pInfo->minval, tmin);
      }

      if (GET_DOUBLE_VAL(&pInfo->maxval) < tmax) {
        SET_DOUBLE_VAL(&pInfo->maxval, tmax);
      }

      pInfo->numOfElems += (pInput->smaSourceRows - pAgg->numOfNull);
    } else {
      // check the valid data one by one
      int32_t start = pInput->startRowIndex;
      for (int32_t i = start; i < pInput->numOfRows + start; ++i) {
        if (colDataIsNull_f(pCol, i)) {
          continue;
        }

        char* data = colDataGetData(pCol, i);

        double v = 0;
        GET_TYPED_DATA(v, double, type, data, typeGetTypeModFromColInfo(&pCol->info));
        if (v < GET_DOUBLE_VAL(&pInfo->minval)) {
          SET_DOUBLE_VAL(&pInfo->minval, v);
        }

        if (v > GET_DOUBLE_VAL(&pInfo->maxval)) {
          SET_DOUBLE_VAL(&pInfo->maxval, v);
        }

        pInfo->numOfElems += 1;
      }
    }
  } else {
    // the second stage, calculate the true percentile value
    int32_t start = pInput->startRowIndex;
    for (int32_t i = start; i < pInput->numOfRows + start; ++i) {
      if (colDataIsNull_f(pCol, i)) {
        continue;
      }

      char* data = colDataGetData(pCol, i);
      numOfElems += 1;
      code = tMemBucketPut(pInfo->pMemBucket, data, 1);
      if (code != TSDB_CODE_SUCCESS) {
        tMemBucketDestroy(&(pInfo->pMemBucket));
        return code;
      }
    }

    SET_VAL(pResInfo, numOfElems, 1);
  }

  pCtx->needCleanup = true;
  return TSDB_CODE_SUCCESS;
}

int32_t percentileFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SPercentileInfo*     ppInfo = (SPercentileInfo*)GET_ROWCELL_INTERBUF(pResInfo);

  int32_t code = 0;
  double  v = 0;

  tMemBucket** pMemBucket = &ppInfo->pMemBucket;
  if ((*pMemBucket) != NULL && (*pMemBucket)->total > 0) {  // check for null
    if (pCtx->numOfParams > 2) {
      char buf[3200] = {0};
      // max length of double num is 317, e.g. use %.6lf to print -1.0e+308, consider the comma and bracket, 3200 is
      // enough.
      size_t len = 1;

      varDataVal(buf)[0] = '[';
      for (int32_t i = 1; i < pCtx->numOfParams; ++i) {
        SVariant* pVal = &pCtx->param[i].param;

        GET_TYPED_DATA(v, double, pVal->nType, &pVal->i, typeGetTypeModFromCol(pCtx->param[i].pCol));

        code = getPercentile((*pMemBucket), v, &ppInfo->result);
        if (code != TSDB_CODE_SUCCESS) {
          goto _fin_error;
        }

        size_t remaining = sizeof(buf) - VARSTR_HEADER_SIZE - len;
        int32_t written = snprintf(varDataVal(buf) + len, remaining,
                                   i == pCtx->numOfParams - 1 ? "%.6lf]" : "%.6lf, ", ppInfo->result);
        if (written < 0 || (size_t)written >= remaining) {
          code = TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
          goto _fin_error;
        }
        len += written;
      }

      int32_t          slotId = pCtx->pExpr->base.resSchema.slotId;
      SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
      if (NULL == pCol) {
        code = terrno;
        goto _fin_error;
      }

      varDataSetLen(buf, len);
      code = colDataSetVal(pCol, pBlock->info.rows, buf, false);
      if (code != TSDB_CODE_SUCCESS) {
        goto _fin_error;
      }

      tMemBucketDestroy(pMemBucket);
      return TSDB_CODE_SUCCESS;
    } else {
      SVariant* pVal = &pCtx->param[1].param;

      GET_TYPED_DATA(v, double, pVal->nType, &pVal->i, typeGetTypeModFromCol(pCtx->param[1].pCol));

      code = getPercentile((*pMemBucket), v, &ppInfo->result);
      if (code != TSDB_CODE_SUCCESS) {
        goto _fin_error;
      }

      tMemBucketDestroy(pMemBucket);
      return functionFinalize(pCtx, pBlock);
    }
  } else {
    return functionFinalize(pCtx, pBlock);
  }

_fin_error:

  tMemBucketDestroy(pMemBucket);
  return code;
}

bool getApercentileFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  int32_t bytesHist =
      (int32_t)(sizeof(SAPercentileInfo) + sizeof(SHistogramInfo) + sizeof(SHistBin) * (MAX_HISTOGRAM_BIN + 1));
  int32_t bytesDigest = (int32_t)(sizeof(SAPercentileInfo) + TDIGEST_SIZE(COMPRESSION));
  pEnv->calcMemSize = TMAX(bytesHist, bytesDigest);
  return true;
}

int32_t getApercentileMaxSize() {
  int32_t bytesHist =
      (int32_t)(sizeof(SAPercentileInfo) + sizeof(SHistogramInfo) + sizeof(SHistBin) * (MAX_HISTOGRAM_BIN + 1));
  int32_t bytesDigest = (int32_t)(sizeof(SAPercentileInfo) + TDIGEST_SIZE(COMPRESSION));
  return TMAX(bytesHist, bytesDigest);
}

static int8_t getApercentileAlgo(char* algoStr) {
  int8_t algoType;
  if (strcasecmp(algoStr, "default") == 0) {
    algoType = APERCT_ALGO_DEFAULT;
  } else if (strcasecmp(algoStr, "t-digest") == 0) {
    algoType = APERCT_ALGO_TDIGEST;
  } else {
    algoType = APERCT_ALGO_UNKNOWN;
  }

  return algoType;
}

static void buildHistogramInfo(SAPercentileInfo* pInfo) {
  pInfo->pHisto = (SHistogramInfo*)((char*)pInfo + sizeof(SAPercentileInfo));
  pInfo->pHisto->elems = (SHistBin*)((char*)pInfo->pHisto + sizeof(SHistogramInfo));
}

static void buildTDigestInfo(SAPercentileInfo* pInfo) {
  pInfo->pTDigest = (TDigest*)((char*)pInfo + sizeof(SAPercentileInfo));
}

static bool isValidApercentilePartial(SAPercentileInfo* pInfo, int8_t expectedAlgo) {
  if (pInfo == NULL || pInfo->algo != expectedAlgo) {
    return false;
  }

  if (pInfo->algo == APERCT_ALGO_TDIGEST) {
    const TDigest* pDigest = (const TDigest*)((const char*)pInfo + sizeof(SAPercentileInfo));
    return pDigest->compression == COMPRESSION && pDigest->threshold == (int32_t)GET_THRESHOLD(COMPRESSION) &&
           pDigest->size == (int64_t)GET_CENTROID(COMPRESSION) && pDigest->num_buffered_pts >= 0 &&
           pDigest->num_buffered_pts <= pDigest->threshold && pDigest->num_centroids >= 0 &&
           pDigest->num_centroids <= pDigest->size;
  }

  if (pInfo->algo == APERCT_ALGO_DEFAULT) {
    const SHistogramInfo* pHisto = (const SHistogramInfo*)((const char*)pInfo + sizeof(SAPercentileInfo));
    return pHisto->numOfElems >= 0 && pHisto->numOfEntries >= 0 && pHisto->numOfEntries <= MAX_HISTOGRAM_BIN &&
           pHisto->maxEntries == MAX_HISTOGRAM_BIN;
  }
  return false;
}

int32_t apercentileFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SAPercentileInfo* pInfo = GET_ROWCELL_INTERBUF(pResultInfo);

  SVariant* pVal = &pCtx->param[1].param;
  pInfo->percent = 0;
  GET_TYPED_DATA(pInfo->percent, double, pVal->nType, &pVal->i, typeGetTypeModFromCol(pCtx->param[1].pCol));

  if (pCtx->numOfParams == 2) {
    pInfo->algo = APERCT_ALGO_DEFAULT;
  } else if (pCtx->numOfParams == 3) {
    pInfo->algo = getApercentileAlgo(varDataVal(pCtx->param[2].param.pz));
    if (pInfo->algo == APERCT_ALGO_UNKNOWN) {
      return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    }
  }

  char* tmp = (char*)pInfo + sizeof(SAPercentileInfo);
  if (pInfo->algo == APERCT_ALGO_TDIGEST) {
    pInfo->pTDigest = tdigestNewFrom(tmp, COMPRESSION);
  } else {
    buildHistogramInfo(pInfo);
    pInfo->pHisto = tHistogramCreateFrom(tmp, MAX_HISTOGRAM_BIN);
    qDebug("%s set up histogram, numOfElems:%" PRId64 ", numOfEntry:%d, pHisto:%p, elems:%p", __FUNCTION__,
           pInfo->pHisto->numOfElems, pInfo->pHisto->numOfEntries, pInfo->pHisto, pInfo->pHisto->elems);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t apercentileFunction(SqlFunctionCtx* pCtx) {
  int32_t               numOfElems = 0;
  SResultRowEntryInfo*  pResInfo = GET_RES_INFO(pCtx);
  SInputColumnInfoData* pInput = &pCtx->input;

  SColumnInfoData* pCol = pInput->pData[0];
  int32_t          type = pCol->info.type;

  SAPercentileInfo* pInfo = GET_ROWCELL_INTERBUF(pResInfo);

  int32_t start = pInput->startRowIndex;
  if (pInfo->algo == APERCT_ALGO_TDIGEST) {
    buildTDigestInfo(pInfo);
    tdigestAutoFill(pInfo->pTDigest, COMPRESSION);
    for (int32_t i = start; i < pInput->numOfRows + start; ++i) {
      if (colDataIsNull_f(pCol, i)) {
        continue;
      }
      numOfElems += 1;
      char* data = colDataGetData(pCol, i);

      double  v = 0;  // value
      int64_t w = 1;  // weigth
      GET_TYPED_DATA(v, double, type, data, typeGetTypeModFromColInfo(&pCol->info));
      int32_t code = tdigestAdd(pInfo->pTDigest, v, w);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
    }
  } else {
    // might be a race condition here that pHisto can be overwritten or setup function
    // has not been called, need to relink the buffer pHisto points to.
    buildHistogramInfo(pInfo);
    qDebug("%s before add %d elements into histogram, total:%" PRId64 ", numOfEntry:%d, pHisto:%p, elems: %p",
           __FUNCTION__, numOfElems, pInfo->pHisto->numOfElems, pInfo->pHisto->numOfEntries, pInfo->pHisto,
           pInfo->pHisto->elems);
    for (int32_t i = start; i < pInput->numOfRows + start; ++i) {
      if (colDataIsNull_f(pCol, i)) {
        continue;
      }
      numOfElems += 1;
      char* data = colDataGetData(pCol, i);

      double v = 0;
      GET_TYPED_DATA(v, double, type, data, typeGetTypeModFromColInfo(&pCol->info));
      int32_t code = tHistogramAdd(&pInfo->pHisto, v);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
    }

    qDebug("%s after add %d elements into histogram, total:%" PRId64 ", numOfEntry:%d, pHisto:%p, elems: %p",
           __FUNCTION__, numOfElems, pInfo->pHisto->numOfElems, pInfo->pHisto->numOfEntries, pInfo->pHisto,
           pInfo->pHisto->elems);
  }

  SET_VAL(pResInfo, numOfElems, 1);
  return TSDB_CODE_SUCCESS;
}

static int32_t apercentileTransferInfo(SAPercentileInfo* pInput, SAPercentileInfo* pOutput, bool* hasRes) {
  pOutput->percent = pInput->percent;
  pOutput->algo = pInput->algo;
  if (pOutput->algo == APERCT_ALGO_TDIGEST) {
    buildTDigestInfo(pInput);
    tdigestAutoFill(pInput->pTDigest, COMPRESSION);

    if (pInput->pTDigest->num_centroids == 0 && pInput->pTDigest->num_buffered_pts == 0) {
      return TSDB_CODE_SUCCESS;
    }

    if (hasRes) {
      *hasRes = true;
    }

    buildTDigestInfo(pOutput);
    TDigest* pTDigest = pOutput->pTDigest;
    tdigestAutoFill(pTDigest, COMPRESSION);

    if (pTDigest->num_centroids <= 0 && pTDigest->num_buffered_pts == 0) {
      (void)memcpy(pTDigest, pInput->pTDigest, (size_t)TDIGEST_SIZE(COMPRESSION));
      tdigestAutoFill(pTDigest, COMPRESSION);
    } else {
      int32_t code = tdigestMerge(pTDigest, pInput->pTDigest);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
  } else {
    buildHistogramInfo(pInput);
    if (pInput->pHisto->numOfElems <= 0) {
      return TSDB_CODE_SUCCESS;
    }

    if (hasRes) {
      *hasRes = true;
    }

    buildHistogramInfo(pOutput);
    SHistogramInfo* pHisto = pOutput->pHisto;

    if (pHisto->numOfElems <= 0) {
      (void)memcpy(pHisto, pInput->pHisto, sizeof(SHistogramInfo) + sizeof(SHistBin) * (MAX_HISTOGRAM_BIN + 1));
      pHisto->elems = (SHistBin*)((char*)pHisto + sizeof(SHistogramInfo));

      qDebug("%s merge histo, total:%" PRId64 ", entry:%d, %p", __FUNCTION__, pHisto->numOfElems, pHisto->numOfEntries,
             pHisto);
    } else {
      pHisto->elems = (SHistBin*)((char*)pHisto + sizeof(SHistogramInfo));
      qDebug("%s input histogram, elem:%" PRId64 ", entry:%d, %p", __FUNCTION__, pHisto->numOfElems,
             pHisto->numOfEntries, pInput->pHisto);

      SHistogramInfo* pRes = NULL;
      int32_t         code = tHistogramMerge(pHisto, pInput->pHisto, MAX_HISTOGRAM_BIN, &pRes);
      if (TSDB_CODE_SUCCESS != code) {
        tHistogramDestroy(&pRes);
        return code;
      }
      (void)memcpy(pHisto, pRes, sizeof(SHistogramInfo) + sizeof(SHistBin) * MAX_HISTOGRAM_BIN);
      pHisto->elems = (SHistBin*)((char*)pHisto + sizeof(SHistogramInfo));

      qDebug("%s merge histo, total:%" PRId64 ", entry:%d, %p", __FUNCTION__, pHisto->numOfElems, pHisto->numOfEntries,
             pHisto);
      tHistogramDestroy(&pRes);
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t apercentileFunctionMerge(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);

  SInputColumnInfoData* pInput = &pCtx->input;

  SColumnInfoData* pCol = pInput->pData[0];
  if (pCol->info.type != TSDB_DATA_TYPE_BINARY) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  SAPercentileInfo* pInfo = GET_ROWCELL_INTERBUF(pResInfo);

  qDebug("%s total %" PRId64 " rows will merge, %p", __FUNCTION__, pInput->numOfRows, pInfo->pHisto);

  bool    hasRes = false;
  int32_t start = pInput->startRowIndex;
  for (int32_t i = start; i < start + pInput->numOfRows; ++i) {
    char* data = colDataGetData(pCol, i);
    if (data == NULL || varDataLen(data) != getApercentileMaxSize()) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }

    SAPercentileInfo* pInputInfo = (SAPercentileInfo*)varDataVal(data);
    if (!isValidApercentilePartial(pInputInfo, pInfo->algo) || pInputInfo->percent != pInfo->percent) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    int32_t           code = apercentileTransferInfo(pInputInfo, pInfo, &hasRes);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  if (pInfo->algo != APERCT_ALGO_TDIGEST) {
    buildHistogramInfo(pInfo);
    qDebug("%s after merge, total:%" PRId64 ", numOfEntry:%d, %p", __FUNCTION__, pInfo->pHisto->numOfElems,
           pInfo->pHisto->numOfEntries, pInfo->pHisto);
  }

  SET_VAL(pResInfo, hasRes ? 1 : 0, 1);
  return TSDB_CODE_SUCCESS;
}

int32_t apercentileFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SAPercentileInfo*    pInfo = (SAPercentileInfo*)GET_ROWCELL_INTERBUF(pResInfo);

  if (pInfo->algo == APERCT_ALGO_TDIGEST) {
    buildTDigestInfo(pInfo);
    tdigestAutoFill(pInfo->pTDigest, COMPRESSION);
    if (pInfo->pTDigest->size > 0) {
      pInfo->result = tdigestQuantile(pInfo->pTDigest, pInfo->percent / 100);
    } else {  // no need to free
      // setNull(pCtx->pOutput, pCtx->outputType, pCtx->outputBytes);
      return TSDB_CODE_SUCCESS;
    }
  } else {
    buildHistogramInfo(pInfo);
    if (pInfo->pHisto->numOfElems > 0) {
      qDebug("%s get the final res, elements:%" PRId64 ", numOfEntry:%d, pHisto:%p, elems:%p", __FUNCTION__,
             pInfo->pHisto->numOfElems, pInfo->pHisto->numOfEntries, pInfo->pHisto, pInfo->pHisto->elems);

      double  ratio[] = {pInfo->percent};
      double* res = NULL;
      int32_t code = tHistogramUniform(pInfo->pHisto, ratio, 1, &res);
      if (TSDB_CODE_SUCCESS != code) {
        taosMemoryFree(res);
        return code;
      }
      pInfo->result = *res;
      // memcpy(pCtx->pOutput, res, sizeof(double));
      taosMemoryFree(res);
    } else {  // no need to free
      // setNull(pCtx->pOutput, pCtx->outputType, pCtx->outputBytes);
      // return TSDB_CODE_SUCCESS;
      qDebug("%s get the final res, elements:%" PRId64 ", numOfEntry:%d. result is null", __FUNCTION__,
             pInfo->pHisto->numOfElems, pInfo->pHisto->numOfEntries);
    }
  }

  return functionFinalize(pCtx, pBlock);
}

int32_t apercentilePartialFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SAPercentileInfo*    pInfo = (SAPercentileInfo*)GET_ROWCELL_INTERBUF(pResInfo);

  int32_t resultBytes = getApercentileMaxSize();
  char*   res = taosMemoryCalloc(resultBytes + VARSTR_HEADER_SIZE, sizeof(char));
  if (NULL == res) {
    return terrno;
  }

  if (pInfo->algo == APERCT_ALGO_TDIGEST) {
    (void)memcpy(varDataVal(res), pInfo, resultBytes);
    varDataSetLen(res, resultBytes);
  } else {
    (void)memcpy(varDataVal(res), pInfo, resultBytes);
    varDataSetLen(res, resultBytes);
  }

  int32_t          slotId = pCtx->pExpr->base.resSchema.slotId;
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    taosMemoryFree(res);
    return TSDB_CODE_OUT_OF_RANGE;
  }

  int32_t code = colDataSetVal(pCol, pBlock->info.rows, res, false);

  taosMemoryFree(res);
  return code;
}

int32_t apercentileCombine(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx) {
  SResultRowEntryInfo* pDResInfo = GET_RES_INFO(pDestCtx);
  SAPercentileInfo*    pDBuf = GET_ROWCELL_INTERBUF(pDResInfo);

  SResultRowEntryInfo* pSResInfo = GET_RES_INFO(pSourceCtx);
  SAPercentileInfo*    pSBuf = GET_ROWCELL_INTERBUF(pSResInfo);

  qDebug("%s start to combine apercentile, %p", __FUNCTION__, pDBuf->pHisto);

  int32_t code = apercentileTransferInfo(pSBuf, pDBuf, NULL);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  pDResInfo->numOfRes = TMAX(pDResInfo->numOfRes, pSResInfo->numOfRes);
  pDResInfo->isNullRes &= pSResInfo->isNullRes;
  return TSDB_CODE_SUCCESS;
}

// TODO: change this function when block data info pks changed
static int32_t comparePkDataWithSValue(int8_t pkType, char* pkData, SValue* pVal, int32_t order) {
  char numVal[8] = {0};
  bool isScalarPk = IS_NUMERIC_TYPE(pkType) || pkType == TSDB_DATA_TYPE_TIMESTAMP;

  switch (pkType) {
    case TSDB_DATA_TYPE_INT:
      *(int32_t*)numVal = (int32_t)VALUE_GET_TRIVIAL_DATUM(pVal);
      break;
    case TSDB_DATA_TYPE_UINT:
      *(uint32_t*)numVal = (uint32_t)VALUE_GET_TRIVIAL_DATUM(pVal);
      break;
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
      *(int64_t*)numVal = (int64_t)VALUE_GET_TRIVIAL_DATUM(pVal);
      break;
    case TSDB_DATA_TYPE_UBIGINT:
      *(uint64_t*)numVal = (uint64_t)VALUE_GET_TRIVIAL_DATUM(pVal);
      break;
    default:
      break;
  }
  char*         blockData = isScalarPk ? (char*)numVal : (char*)pVal->pData;
  __compar_fn_t fn = getKeyComparFunc(pkType, order);
  return fn(pkData, blockData);
}

EFuncDataRequired maxDynDataReq(void* pRes, SDataBlockInfo* pBlockInfo) {
  SResultRowEntryInfo* pEntry = (SResultRowEntryInfo*)pRes;
  if (NULL == pEntry || NULL == pBlockInfo || NULL == pBlockInfo->pBlockAgg ||
      pBlockInfo->pBlockAgg->colId == -1) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }

  const SColumnDataAgg* pAgg = pBlockInfo->pBlockAgg;
  SMinmaxResInfo* pResult = GET_ROWCELL_INTERBUF(pEntry);
  if (pBlockInfo->rows > 0 && pAgg->numOfNull == pBlockInfo->rows) {
    return FUNC_DATA_REQUIRED_NOT_LOAD;
  }
  if (!pResult->assign) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }

  switch (pResult->type) {
    case TSDB_DATA_TYPE_BOOL:
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
      return pResult->v >= pAgg->max ? FUNC_DATA_REQUIRED_NOT_LOAD : FUNC_DATA_REQUIRED_DATA_LOAD;
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
      return (uint64_t)pResult->v >= (uint64_t)pAgg->max ? FUNC_DATA_REQUIRED_NOT_LOAD
                                                        : FUNC_DATA_REQUIRED_DATA_LOAD;
    case TSDB_DATA_TYPE_FLOAT:
      return GET_FLOAT_VAL(&pResult->v) >= GET_DOUBLE_VAL(&pAgg->max) ? FUNC_DATA_REQUIRED_NOT_LOAD
                                                                      : FUNC_DATA_REQUIRED_DATA_LOAD;
    case TSDB_DATA_TYPE_DOUBLE:
      return GET_DOUBLE_VAL(&pResult->v) >= GET_DOUBLE_VAL(&pAgg->max) ? FUNC_DATA_REQUIRED_NOT_LOAD
                                                                       : FUNC_DATA_REQUIRED_DATA_LOAD;
    case TSDB_DATA_TYPE_DECIMAL64: {
      const SDecimalOps* pOps = getDecimalOps(TSDB_DATA_TYPE_DECIMAL64);
      return !pOps->lt(&pResult->v, pAgg->decimal128Max, DECIMAL_WORD_NUM(Decimal64))
                 ? FUNC_DATA_REQUIRED_NOT_LOAD
                 : FUNC_DATA_REQUIRED_DATA_LOAD;
    }
    case TSDB_DATA_TYPE_DECIMAL: {
      const SDecimalOps* pOps = getDecimalOps(TSDB_DATA_TYPE_DECIMAL);
      return !pOps->lt(pResult->dec, pAgg->decimal128Max, DECIMAL_WORD_NUM(Decimal128))
                 ? FUNC_DATA_REQUIRED_NOT_LOAD
                 : FUNC_DATA_REQUIRED_DATA_LOAD;
    }
    default:
      return FUNC_DATA_REQUIRED_DATA_LOAD;
  }
}

EFuncDataRequired firstDynDataReq(void* pRes, SDataBlockInfo* pBlockInfo) {
  SResultRowEntryInfo* pEntry = (SResultRowEntryInfo*)pRes;

  // not initialized yet, data is required
  if (pEntry == NULL) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }

  SFirstLastRes* pResult = GET_ROWCELL_INTERBUF(pEntry);
  if (pResult->hasResult) {
    if (!pResult->hasTsOrder) {
      return FUNC_DATA_REQUIRED_DATA_LOAD;
    }
    if (pResult->pkBytes > 0) {
      pResult->pkData = pResult->buf + pResult->bytes;
    } else {
      pResult->pkData = NULL;
    }
    if (pResult->ts < pBlockInfo->window.skey) {
      return FUNC_DATA_REQUIRED_NOT_LOAD;
    } else if (pResult->ts == pBlockInfo->window.skey) {
      if (NULL == pResult->pkData) {
        return FUNC_DATA_REQUIRED_NOT_LOAD;
      }
      if (comparePkDataWithSValue(pResult->pkType, pResult->pkData, pBlockInfo->pks + 0, TSDB_ORDER_ASC) < 0) {
        return FUNC_DATA_REQUIRED_NOT_LOAD;
      }
    }
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  } else {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }
}

static EFuncDataRequired lastVariablePkDataReq(SFirstLastRes* result,
                                                 const SValue* candidate) {
  if (candidate->type != result->pkType || candidate->pData == NULL ||
      candidate->nData > TSDB_MAX_FIELD_LEN ||
      result->pkBytes < VARSTR_HEADER_SIZE) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }
  SValue resultPk = {.type = result->pkType};
  VarDataLenT resultLength = 0;
  memcpy(&resultLength, result->pkData, sizeof(resultLength));
  resultPk.pData = (uint8_t*)varDataVal(result->pkData);
  resultPk.nData = resultLength;
  if (resultPk.nData > TSDB_MAX_FIELD_LEN || resultPk.nData >
      (uint32_t)(result->pkBytes - VARSTR_HEADER_SIZE)) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }
  if (result->pkType == TSDB_DATA_TYPE_NCHAR &&
      (resultPk.nData % sizeof(TdUcs4) != 0 ||
       candidate->nData % sizeof(TdUcs4) != 0)) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }
  return tValueCompare(&resultPk, candidate) > 0
             ? FUNC_DATA_REQUIRED_NOT_LOAD : FUNC_DATA_REQUIRED_DATA_LOAD;
}

EFuncDataRequired lastDynDataReq(void* pRes, SDataBlockInfo* pBlockInfo) {
  SResultRowEntryInfo* pEntry = (SResultRowEntryInfo*)pRes;

  // not initialized yet, data is required
  if (pEntry == NULL) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }

  SFirstLastRes* pResult = GET_ROWCELL_INTERBUF(pEntry);
  if (pResult->hasResult) {
    if (!pResult->hasTsOrder) {
      return FUNC_DATA_REQUIRED_DATA_LOAD;
    }
    if (pBlockInfo->lastScanCandidate && pResult->bytes < 0) {
      return FUNC_DATA_REQUIRED_DATA_LOAD;
    }
    if (pResult->pkBytes > 0) {
      pResult->pkData = pResult->buf + pResult->bytes;
    } else {
      pResult->pkData = NULL;
    }
    if (pResult->ts > pBlockInfo->window.ekey) {
      return FUNC_DATA_REQUIRED_NOT_LOAD;
    } else if (pResult->ts == pBlockInfo->window.ekey && pResult->pkData) {
      if (pBlockInfo->lastScanCandidate) {
        SValue* candidate = &pBlockInfo->pks[1];
        if (candidate->type != pResult->pkType) {
          return FUNC_DATA_REQUIRED_DATA_LOAD;
        }
        if (pResult->pkType == TSDB_DATA_TYPE_VARCHAR) {
          return lastVariablePkDataReq(pResult, candidate);
        }
        if (pResult->pkType != TSDB_DATA_TYPE_INT &&
            pResult->pkType != TSDB_DATA_TYPE_UINT &&
            pResult->pkType != TSDB_DATA_TYPE_BIGINT &&
            pResult->pkType != TSDB_DATA_TYPE_UBIGINT &&
            pResult->pkType != TSDB_DATA_TYPE_TIMESTAMP) {
          return FUNC_DATA_REQUIRED_DATA_LOAD;
        }
        int32_t size = pResult->pkType == TSDB_DATA_TYPE_INT ||
                               pResult->pkType == TSDB_DATA_TYPE_UINT
                           ? sizeof(int32_t) : sizeof(int64_t);
        if (pResult->pkBytes != size) {
          return FUNC_DATA_REQUIRED_DATA_LOAD;
        }
      }
      if (comparePkDataWithSValue(pResult->pkType, pResult->pkData, pBlockInfo->pks + 1, TSDB_ORDER_DESC) < 0) {
        return FUNC_DATA_REQUIRED_NOT_LOAD;
      }
    }
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  } else {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }
}

EFuncDataRequired lastRowDynDataReq(void* pRes, SDataBlockInfo* pBlockInfo) {
  if (pRes == NULL || pBlockInfo == NULL) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }

  SFirstLastRes* pResult = GET_ROWCELL_INTERBUF(pRes);
  if (!pResult->hasResult || !pResult->hasTsOrder) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }
  if (pResult->ts != pBlockInfo->window.ekey) {
    return lastDynDataReq(pRes, pBlockInfo);
  }
  if (pResult->bytes < 0 || pResult->pkBytes < 0) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }
  if (pResult->pkBytes > 0) {
    pResult->pkData = pResult->buf + pResult->bytes;
    SValue* pBlockPk = &pBlockInfo->pks[1];
    if (pBlockPk->type != pResult->pkType) {
      return FUNC_DATA_REQUIRED_DATA_LOAD;
    }
    if (pResult->pkType == TSDB_DATA_TYPE_VARCHAR ||
        pResult->pkType == TSDB_DATA_TYPE_NCHAR ||
        pResult->pkType == TSDB_DATA_TYPE_VARBINARY) {
      return lastVariablePkDataReq(pResult, pBlockPk);
    }
    if (pResult->pkType != TSDB_DATA_TYPE_INT &&
        pResult->pkType != TSDB_DATA_TYPE_UINT &&
        pResult->pkType != TSDB_DATA_TYPE_BIGINT &&
        pResult->pkType != TSDB_DATA_TYPE_UBIGINT &&
        pResult->pkType != TSDB_DATA_TYPE_TIMESTAMP) {
      return FUNC_DATA_REQUIRED_DATA_LOAD;
    }
    return lastDynDataReq(pRes, pBlockInfo);
  }

  return pBlockInfo->lastScanCandidate && !pResult->preferNonNullOnTsTie
             ? FUNC_DATA_REQUIRED_NOT_LOAD
             : FUNC_DATA_REQUIRED_DATA_LOAD;
}

int32_t getFirstLastInfoSize(int32_t resBytes, int32_t pkBytes) {
  int64_t totalBytes = (int64_t)sizeof(SFirstLastRes) + resBytes + pkBytes;
  return resBytes < 0 || pkBytes < 0 || totalBytes > INT32_MAX ? -1 : (int32_t)totalBytes;
}

// Maximum number of bytes one complete value of this type needs in memory, including its
// length header.  A BLOB column's declared width is only the 4-byte length-header
// placeholder (tDataTypes[BLOB].bytes) and SResultDataInfo.bytes is a uint16_t, so the real
// upper bound cannot be carried in the schema: every buffer that has to hold a whole value
// must ask for it explicitly here.  For all other types the declared width already is a
// true upper bound.  blobDataTLen(v) == BLOBSTR_HEADER_SIZE + payload and the engine limit
// is blobDataTLen(v) <= TSDB_MAX_BLOB_LEN, so TSDB_MAX_BLOB_LEN covers the largest value.
int32_t getMaxValueBytes(int32_t type, int32_t bytes) {
  return IS_STR_DATA_BLOB(type) ? TSDB_MAX_BLOB_LEN : bytes;
}

static const tExprNode* getFuncExpr(const SqlFunctionCtx* ctx) {
  if (ctx == NULL || ctx->pExpr == NULL || ctx->pExpr->pExpr == NULL ||
      ctx->pExpr->pExpr->nodeType != QUERY_NODE_FUNCTION) {
    return NULL;
  }
  return ctx->pExpr->pExpr;
}

static SNodeList* getFuncParamList(const SqlFunctionCtx* ctx) {
  const tExprNode* expr = getFuncExpr(ctx);
  if (expr == NULL) return NULL;
  const SFunctionNode* func = expr->_function.pFunctNode;
  return func != NULL ? func->pParameterList : ctx->pExpr->base.pParamList;
}

static const SColumnNode* getFuncParamCol(const SqlFunctionCtx* ctx,
                                          int32_t index) {
  SNodeList* params = getFuncParamList(ctx);
  if (index < 0 || index >= LIST_LENGTH(params)) return NULL;
  SNode* param = nodesListGetNode(params, index);
  return param != NULL && nodeType(param) == QUERY_NODE_COLUMN
             ? (const SColumnNode*)param : NULL;
}

// Env sizing follows the first parameter, including virtual source widening.
// In incomplete contexts, retain the result-width fallback.
static int32_t getFuncFirstParamColBytes(SqlFunctionCtx* ctx) {
  const SColumnNode* col = getFuncParamCol(ctx, 0);
  if (col != NULL && getFuncExpr(ctx)->_function.pFunctNode != NULL) {
    return col->node.resType.bytes;
  }
  return ctx != NULL ? ctx->resDataInfo.bytes : 0;
}

static FORCE_INLINE bool isSchemaBoundedVarType(int32_t type) {
  return IS_STR_DATA_TYPE(type) || type == TSDB_DATA_TYPE_GEOMETRY;
}

static bool isPhysicalSchemaColumn(const SColumnNode* col) {
  return col != NULL && !col->isVirtualTable && !col->hasRef &&
         (col->colType == COLUMN_TYPE_COLUMN ||
          col->colType == COLUMN_TYPE_TAG) &&
         (col->tableType == TSDB_NORMAL_TABLE ||
          col->tableType == TSDB_CHILD_TABLE ||
          col->tableType == TSDB_SUPER_TABLE);
}

bool getFirstLastFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  SColumnNode* pNode = (SColumnNode*)nodesListGetNode(pFunc->pParameterList, 0);
  // TODO: change SFunctionNode to add pk info
  int32_t pkBytes = (pFunc->hasPk) ? pFunc->pkBytes : 0;
  pEnv->calcMemSize =
      getFirstLastInfoSize(getMaxValueBytes(pNode->node.resType.type, pNode->node.resType.bytes), pkBytes);
  if (pEnv->calcMemSize <= 0) {
    terrno = TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    return false;
  }
  return true;
}

bool getSelectivityFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  SColumnNode* pNode = (SColumnNode*)nodesListGetNode(pFunc->pParameterList, 0);
  pEnv->calcMemSize = pNode->node.resType.bytes;
  return true;
}


bool getHasNullFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = pFunc->node.resType.bytes;
  return true;
}

bool getGroupKeyFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  SColumnNode* pNode = (SColumnNode*)nodesListGetNode(pFunc->pParameterList, 0);
  pEnv->calcMemSize = sizeof(SGroupKeyInfo) + pNode->node.resType.bytes;
  return true;
}

static FORCE_INLINE TSKEY getRowPTs(SColumnInfoData* pTsColInfo, int32_t rowIndex) {
  if (pTsColInfo == NULL || pTsColInfo->pData == NULL) {
    return 0;
  }

  return *(TSKEY*)colDataGetData(pTsColInfo, rowIndex);
}

int32_t firstLastFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResInfo) {
  if (pResInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SFirstLastRes* pRes = GET_ROWCELL_INTERBUF(pResInfo);
  pRes->nullTupleSaved = false;
  pRes->nullTuplePos.pageId = -1;
  return TSDB_CODE_SUCCESS;
}

static int32_t prepareBuf(SqlFunctionCtx* pCtx) {
  if (pCtx->subsidiaries.rowLen == 0) {
    int32_t rowLen = 0;
    for (int32_t j = 0; j < pCtx->subsidiaries.num; ++j) {
      SqlFunctionCtx* pc = pCtx->subsidiaries.pCtx[j];
      rowLen += pc->pExpr->base.resSchema.bytes;
    }

    pCtx->subsidiaries.rowLen = rowLen + pCtx->subsidiaries.num * sizeof(bool);
    pCtx->subsidiaries.buf = taosMemoryMalloc(pCtx->subsidiaries.rowLen);
    if (NULL == pCtx->subsidiaries.buf) {
      return terrno;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t firstlastSaveTupleData(const SSDataBlock* pSrcBlock, int32_t rowIndex, SqlFunctionCtx* pCtx,
                                      SFirstLastRes* pInfo, bool noElements) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (pCtx->subsidiaries.num <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  if (!pInfo->hasResult) {
    code = saveTupleData(pCtx, rowIndex, pSrcBlock, &pInfo->pos);
  } else if (!noElements) {
    code = updateTupleData(pCtx, rowIndex, pSrcBlock, &pInfo->pos);
  } else {
  }  // dothing

  return code;
}

static int32_t columnBufferError(SqlFunctionCtx* ctx, const SColumnNode* col,
                                 int32_t valueBytes) {
  if (!isPhysicalSchemaColumn(col)) {
    return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
  }
  // Physical strings must fit the planned column, even if a block can grow.
  if (isSchemaBoundedVarType(col->node.resType.type) &&
      valueBytes > col->node.resType.bytes) {
    int32_t code = TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER;
    qError("function input column exceeds planned width, functionId:%d, "
           "colId:%d, tableId:%" PRIu64 ", bytes:%d, planned:%d, "
           "code:0x%x(%s)", ctx->functionId, col->colId, col->tableId,
           valueBytes, col->node.resType.bytes, (uint32_t)code,
           tstrerror(code));
    return TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER;
  }
  return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
}

int32_t getFuncInputBufferError(SqlFunctionCtx* ctx, int32_t valueBytes,
                                int32_t pkBytes) {
  const SColumnNode* col = getFuncParamCol(ctx, 0);
  if (!isPhysicalSchemaColumn(col)) return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
  int32_t err = columnBufferError(ctx, col, valueBytes);
  if (err != TSDB_CODE_QRY_NOT_ENOUGH_BUFFER) return err;
  SNodeList* params = getFuncParamList(ctx);
  const SColumnNode* pkCol = ctx->hasPrimaryKey && LIST_LENGTH(params) > 1
                                ? getFuncParamCol(ctx, LIST_LENGTH(params) - 1)
                                : NULL;
  const SColumnInfoData* pk = ctx->input.pPrimaryKey;
  if (pk != NULL && isPhysicalSchemaColumn(pkCol) && pkCol->isPk &&
      isSchemaBoundedVarType(pkCol->node.resType.type) &&
      pkBytes > pkCol->node.resType.bytes) {
    int32_t code = TSDB_CODE_TDB_INVALID_TABLE_SCHEMA_VER;
    qError("function primary key exceeds planned width, functionId:%d, "
           "colId:%d, tableId:%" PRIu64 ", bytes:%d, planned:%d, input:%d, "
           "code:0x%x(%s)", ctx->functionId, pkCol->colId, pkCol->tableId,
           pkBytes, pkCol->node.resType.bytes, pk->info.bytes, (uint32_t)code,
           tstrerror(code));
    return code;
  }
  return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
}

static int32_t doSaveCurrentVal(SqlFunctionCtx* pCtx, int32_t rowIndex, int64_t currentTs, char* pkData, int32_t type,
                                char* pData, bool hasTsOrder) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SFirstLastRes*       pInfo = GET_ROWCELL_INTERBUF(pResInfo);

  if (IS_VAR_DATA_TYPE(type)) {
    pInfo->bytes = calcStrBytesByType(type, pData);
    // if (type == TSDB_DATA_TYPE_JSON) {
    //   pInfo->bytes = getJsonValueLen(pData);
    // } else {
    //   pInfo->bytes = varDataTLen(pData);
    // }
  }
  if (pkData != NULL && IS_VAR_DATA_TYPE(pInfo->pkType)) {
    pInfo->pkBytes = calcStrBytesByType(pInfo->pkType, pkData);
    // if (pInfo->pkType == TSDB_DATA_TYPE_JSON) {
    //   pInfo->pkBytes = getJsonValueLen(pkData);
    // } else {
    //   pInfo->pkBytes = varDataTLen(pkData);
    // }
  }
  if (pkData == NULL) {
    pInfo->pkBytes = 0;
    pInfo->pkData = NULL;
  }

  // A virtual table column may carry a value wider than the declared width this interbuf
  // cell was sized from (the full source value is returned by design); refuse to overrun.
  int32_t needBytes = pInfo->bytes + ((pkData != NULL) ? pInfo->pkBytes : 0);
  int32_t bufCap = pCtx->resDataInfo.interBufSize - (int32_t)sizeof(SFirstLastRes);
  if (needBytes > bufCap) {
    int32_t code = getFuncInputBufferError(pCtx, pInfo->bytes, pInfo->pkBytes);
    qError("first/last value needs %d bytes, interbuf capacity is %d, "
           "value:%d, pk:%d, code:0x%x(%s)", needBytes, bufCap, pInfo->bytes,
           pInfo->pkBytes, (uint32_t)code, tstrerror(code));
    return code;
  }

  (void)memcpy(pInfo->buf, pData, pInfo->bytes);
  if (pkData != NULL) {
    (void)memcpy(pInfo->buf + pInfo->bytes, pkData, pInfo->pkBytes);
    pInfo->pkData = pInfo->buf + pInfo->bytes;
  }

  pInfo->ts = currentTs;
  pInfo->hasTsOrder = hasTsOrder;
  int32_t code = firstlastSaveTupleData(pCtx->pSrcBlock, rowIndex, pCtx, pInfo, false);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  pInfo->hasResult = true;
  return TSDB_CODE_SUCCESS;
}

// This ordinary first function does not care if current scan is ascending order or descending order scan
// the OPTIMIZED version of first function will only handle the ascending order scan
int32_t firstFunction(SqlFunctionCtx* pCtx) {
  int32_t numOfElems = 0;

  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SFirstLastRes*       pInfo = GET_ROWCELL_INTERBUF(pResInfo);

  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pInputCol = pInput->pData[0];

  if (IS_NULL_TYPE(pInputCol->info.type)) {
    return TSDB_CODE_SUCCESS;
  }
  if (!pInfo->hasResult) {
    pInfo->bytes = pInputCol->info.bytes;
  }

  SColumnInfoData* pkCol = pInput->pPrimaryKey;
  pInfo->pkType = -1;
  __compar_fn_t pkCompareFn = NULL;
  if (pCtx->hasPrimaryKey) {
    pInfo->pkType = pkCol->info.type;
    if (!pInfo->hasResult) {
      pInfo->pkBytes = pkCol->info.bytes;
    }
    pkCompareFn = getKeyComparFunc(pInfo->pkType, TSDB_ORDER_ASC);
  }

  // All null data column, return directly.
  if (pInput->colDataSMAIsSet && (pInput->pColumnDataAgg[0]->numOfNull == pInput->totalRows) &&
      pInputCol->hasNull == true) {
    // save selectivity value for column consisted of all null values
    int32_t code = firstlastSaveTupleData(pCtx->pSrcBlock, pInput->startRowIndex, pCtx, pInfo, true);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pInfo->nullTupleSaved = true;
    return TSDB_CODE_SUCCESS;
  }

  SColumnDataAgg* pColAgg = (pInput->colDataSMAIsSet) ? pInput->pColumnDataAgg[0] : NULL;

  // No timestamp column available: return the first non-NULL row in input order.
  // Once found, skip all subsequent blocks.
  if (pInput->pPTS == NULL) {
    if (pResInfo->numOfRes > 0) {
      return TSDB_CODE_SUCCESS;
    }
    for (int32_t i = pInput->startRowIndex; i < pInput->startRowIndex + pInput->numOfRows; ++i) {
      if (pInputCol->hasNull && colDataIsNull(pInputCol, pInput->totalRows, i, pColAgg)) {
        continue;
      }
      numOfElems++;
      char*   data = colDataGetData(pInputCol, i);
      int32_t code = doSaveCurrentVal(pCtx, i, 0, NULL, pInputCol->info.type, data, false);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      pResInfo->numOfRes = 1;
      break;
    }
    if (numOfElems == 0) {
      int32_t code = firstlastSaveTupleData(pCtx->pSrcBlock, pInput->startRowIndex, pCtx, pInfo, true);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      pInfo->nullTupleSaved = true;
    }
    SET_VAL(pResInfo, numOfElems, 1);
    return TSDB_CODE_SUCCESS;
  }

  TSKEY startKey = getRowPTs(pInput->pPTS, 0);
  TSKEY endKey = getRowPTs(pInput->pPTS, pInput->totalRows - 1);

  int32_t blockDataOrder = (startKey <= endKey) ? TSDB_ORDER_ASC : TSDB_ORDER_DESC;

  //  please ref. to the comment in lastRowFunction for the reason why disabling the opt version of last/first
  //  function. we will use this opt implementation in an new version that is only available in scan subplan
#if 0
  if (blockDataOrder == TSDB_ORDER_ASC) {
    // filter according to current result firstly
    if (pResInfo->numOfRes > 0) {
      if (pInfo->ts < startKey) {
        return TSDB_CODE_SUCCESS;
      }
    }

    for (int32_t i = pInput->startRowIndex; i < pInput->startRowIndex + pInput->numOfRows; ++i) {
      if (pInputCol->hasNull && colDataIsNull(pInputCol, pInput->totalRows, i, pColAgg)) {
        continue;
      }

      numOfElems++;

      char* data = colDataGetData(pInputCol, i);
      TSKEY cts = getRowPTs(pInput->pPTS, i);
      if (pResInfo->numOfRes == 0 || pInfo->ts > cts) {
        doSaveCurrentVal(pCtx, i, cts, pInputCol->info.type, data);
        break;
      }
    }
  } else {
    // in case of descending order time stamp serial, which usually happens as the results of the nest query,
    // all data needs to be check.
    if (pResInfo->numOfRes > 0) {
      if (pInfo->ts < endKey) {
        return TSDB_CODE_SUCCESS;
      }
    }

    for (int32_t i = pInput->numOfRows + pInput->startRowIndex - 1; i >= pInput->startRowIndex; --i) {
      if (pInputCol->hasNull && colDataIsNull(pInputCol, pInput->totalRows, i, pColAgg)) {
        continue;
      }

      numOfElems++;

      char* data = colDataGetData(pInputCol, i);
      TSKEY cts = getRowPTs(pInput->pPTS, i);

      if (pResInfo->numOfRes == 0 || pInfo->ts > cts) {
        doSaveCurrentVal(pCtx, i, cts, pInputCol->info.type, data);
        break;
      }
    }
  }
#else
  int64_t* pts = (int64_t*)pInput->pPTS->pData;

  int     from = -1;
  int32_t i = -1;
  while (funcInputGetNextRowIndex(pInput, from, true, &i, &from)) {
    if (pInputCol->hasNull && colDataIsNull(pInputCol, pInput->totalRows, i, pColAgg)) {
      continue;
    }
    // Skip rows where the timeline column is NULL
    if (pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, i)) {
      continue;
    }

    numOfElems++;
    char* data = colDataGetData(pInputCol, i);
    char* pkData = NULL;
    if (pCtx->hasPrimaryKey) {
      pkData = colDataGetData(pkCol, i);
    }
    TSKEY cts = pts[i];
    if (pResInfo->numOfRes == 0 || pInfo->ts > cts ||
        (pInfo->ts == cts && pkCompareFn && pkCompareFn(pkData, pInfo->pkData) < 0)) {
      int32_t code = doSaveCurrentVal(pCtx, i, cts, pkData, pInputCol->info.type, data, true);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      pResInfo->numOfRes = 1;
    }
  }
#endif

  if (numOfElems == 0) {
    // save selectivity value for column consisted of all null values
    int32_t code = firstlastSaveTupleData(pCtx->pSrcBlock, pInput->startRowIndex, pCtx, pInfo, true);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pInfo->nullTupleSaved = true;
  }
  SET_VAL(pResInfo, numOfElems, 1);
  return TSDB_CODE_SUCCESS;
}

int32_t lastFunction(SqlFunctionCtx* pCtx) {
  int32_t numOfElems = 0;

  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SFirstLastRes*       pInfo = GET_ROWCELL_INTERBUF(pResInfo);

  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pInputCol = pInput->pData[0];

  int32_t type = pInputCol->info.type;
  int32_t bytes = pInputCol->info.bytes;

  if (IS_NULL_TYPE(type)) {
    return TSDB_CODE_SUCCESS;
  }
  if (!pInfo->hasResult) {
    pInfo->bytes = bytes;
  }

  SColumnInfoData* pkCol = pInput->pPrimaryKey;
  pInfo->pkType = -1;
  __compar_fn_t pkCompareFn = NULL;
  if (pCtx->hasPrimaryKey) {
    pInfo->pkType = pkCol->info.type;
    if (!pInfo->hasResult) {
      pInfo->pkBytes = pkCol->info.bytes;
    }
    pkCompareFn = getKeyComparFunc(pInfo->pkType, TSDB_ORDER_DESC);
  }

  // All null data column, return directly.
  if (pInput->colDataSMAIsSet && (pInput->pColumnDataAgg[0]->numOfNull == pInput->totalRows) &&
      pInputCol->hasNull == true) {
    // save selectivity value for column consisted of all null values
    int32_t code = firstlastSaveTupleData(pCtx->pSrcBlock, pInput->startRowIndex, pCtx, pInfo, true);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pInfo->nullTupleSaved = true;
    return TSDB_CODE_SUCCESS;
  }

  SColumnDataAgg* pColAgg = (pInput->colDataSMAIsSet) ? pInput->pColumnDataAgg[0] : NULL;

  // No timestamp column available: return the last non-NULL row in input order.
  if (pInput->pPTS == NULL) {
    for (int32_t i = pInput->numOfRows + pInput->startRowIndex - 1; i >= pInput->startRowIndex; --i) {
      if (pInputCol->hasNull && colDataIsNull(pInputCol, pInput->totalRows, i, pColAgg)) {
        continue;
      }
      numOfElems++;
      char*   data = colDataGetData(pInputCol, i);
      int32_t code = doSaveCurrentVal(pCtx, i, 0, NULL, type, data, false);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      pResInfo->numOfRes = 1;
      break;
    }
    if (numOfElems == 0 && pResInfo->numOfRes == 0) {
      int32_t code = firstlastSaveTupleData(pCtx->pSrcBlock, pInput->startRowIndex, pCtx, pInfo, true);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      pInfo->nullTupleSaved = true;
    }
    return TSDB_CODE_SUCCESS;
  }

  TSKEY startKey = getRowPTs(pInput->pPTS, 0);
  TSKEY endKey = getRowPTs(pInput->pPTS, pInput->totalRows - 1);

  int32_t blockDataOrder = (startKey <= endKey) ? TSDB_ORDER_ASC : TSDB_ORDER_DESC;

  //  please ref. to the comment in lastRowFunction for the reason why disabling the opt version of last/first function.
#if 0
  if (blockDataOrder == TSDB_ORDER_ASC) {
    for (int32_t i = pInput->numOfRows + pInput->startRowIndex - 1; i >= pInput->startRowIndex; --i) {
      if (pInputCol->hasNull && colDataIsNull(pInputCol, pInput->totalRows, i, pColAgg)) {
        continue;
      }

      numOfElems++;

      char* data = colDataGetData(pInputCol, i);
      TSKEY cts = getRowPTs(pInput->pPTS, i);
      if (pResInfo->numOfRes == 0 || pInfo->ts < cts) {
        doSaveCurrentVal(pCtx, i, cts, type, data);
      }

      break;
    }
  } else {  // descending order
    for (int32_t i = pInput->startRowIndex; i < pInput->numOfRows + pInput->startRowIndex; ++i) {
      if (pInputCol->hasNull && colDataIsNull(pInputCol, pInput->totalRows, i, pColAgg)) {
        continue;
      }

      numOfElems++;

      char* data = colDataGetData(pInputCol, i);
      TSKEY cts = getRowPTs(pInput->pPTS, i);
      if (pResInfo->numOfRes == 0 || pInfo->ts < cts) {
        doSaveCurrentVal(pCtx, i, cts, type, data);
      }
      break;
    }
  }
#else
  int64_t* pts = (int64_t*)pInput->pPTS->pData;

#if 0
    for (int32_t i = pInput->startRowIndex; i < pInput->numOfRows + pInput->startRowIndex; ++i) {
      if (pInputCol->hasNull && colDataIsNull(pInputCol, pInput->totalRows, i, pColAgg)) {
        continue;
      }

      numOfElems++;
      if (pResInfo->numOfRes == 0 || pInfo->ts < pts[i]) {
        char* data = colDataGetData(pInputCol, i);
        doSaveCurrentVal(pCtx, i, pts[i], type, data);
        pResInfo->numOfRes = 1;
      }
    }
#else

  // todo refactor
  if (!pInputCol->hasNull && !pCtx->hasPrimaryKey) {
    numOfElems = 1;

    int32_t round = pInput->numOfRows >> 2;
    int32_t reminder = pInput->numOfRows & 0x03;

    for (int32_t i = pInput->startRowIndex, tick = 0; tick < round; i += 4, tick += 1) {
      int64_t cts = pts[i];
      int32_t chosen = i;

      if (cts < pts[i + 1]) {
        cts = pts[i + 1];
        chosen = i + 1;
      }

      if (cts < pts[i + 2]) {
        cts = pts[i + 2];
        chosen = i + 2;
      }

      if (cts < pts[i + 3]) {
        cts = pts[i + 3];
        chosen = i + 3;
      }

      if (pResInfo->numOfRes == 0 || pInfo->ts < cts) {
        char*   data = colDataGetData(pInputCol, chosen);
        int32_t code = doSaveCurrentVal(pCtx, chosen, cts, NULL, type, data, true);
        if (code != TSDB_CODE_SUCCESS) {
          return code;
        }
        pResInfo->numOfRes = 1;
      }
    }

    for (int32_t i = pInput->startRowIndex + round * 4; i < pInput->startRowIndex + pInput->numOfRows; ++i) {
      if (pResInfo->numOfRes == 0 || pInfo->ts < pts[i]) {
        char*   data = colDataGetData(pInputCol, i);
        int32_t code = doSaveCurrentVal(pCtx, i, pts[i], NULL, type, data, true);
        if (code != TSDB_CODE_SUCCESS) {
          return code;
        }
        pResInfo->numOfRes = 1;
      }
    }
  } else {
    int     from = -1;
    int32_t i = -1;
    while (funcInputGetNextRowIndex(pInput, from, false, &i, &from)) {
      if (colDataIsNull(pInputCol, pInput->totalRows, i, pColAgg)) {
        continue;
      }
      // Skip rows where the timeline column is NULL
      if (pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, i)) {
        continue;
      }

      numOfElems++;
      char* pkData = NULL;
      if (pCtx->hasPrimaryKey && !colDataIsNull_s(pkCol, i)) {
        // pkCol[i] might be null when using cachemodel
        // however, if using cachemodel, we don't need pk to determine the order
        // because ts is enough
        pkData = colDataGetData(pkCol, i);
      }
      if (pResInfo->numOfRes == 0 || pInfo->ts < pts[i] ||
          (pInfo->ts == pts[i] && pkCompareFn && pkCompareFn(pkData, pInfo->pkData) < 0)) {
        char*   data = colDataGetData(pInputCol, i);
        int32_t code = doSaveCurrentVal(pCtx, i, pts[i], pkData, type, data, true);
        if (code != TSDB_CODE_SUCCESS) {
          return code;
        }
        pResInfo->numOfRes = 1;
      }
    }
  }
#endif

#endif

  // save selectivity value for column consisted of all null values
  if (numOfElems == 0) {
    int32_t code = firstlastSaveTupleData(pCtx->pSrcBlock, pInput->startRowIndex, pCtx, pInfo, true);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pInfo->nullTupleSaved = true;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t firstLastTransferInfoImpl(SFirstLastRes* pInput, SFirstLastRes* pOutput, bool isFirst,
                                         bool preferNonNullOnTsTie, int32_t destCap, bool* pTransferred) {
  *pTransferred = false;
  if (pInput->bytes < 0 || pInput->pkBytes < 0 || destCap < 0 ||
      (int64_t)pInput->bytes + pInput->pkBytes > destCap) {
    qError("invalid first/last state widths, value:%d pk:%d capacity:%d", pInput->bytes,
           pInput->pkBytes, destCap);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (!pInput->hasResult) {
    return TSDB_CODE_SUCCESS;
  }
  __compar_fn_t pkCompareFn = NULL;
  if (pInput->pkData && pOutput->pkData) {
    pkCompareFn = getKeyComparFunc(pInput->pkType, (isFirst) ? TSDB_ORDER_ASC : TSDB_ORDER_DESC);
  }
  if (pOutput->hasResult) {
    if (!pInput->hasTsOrder || !pOutput->hasTsOrder) {
      // Without a timestamp ordering key, preserve the incoming stream merge order.
      if (isFirst) {
        return TSDB_CODE_SUCCESS;
      }
    } else if (isFirst) {
      if (pInput->ts > pOutput->ts ||
          (pInput->ts == pOutput->ts && (!pkCompareFn || pkCompareFn(pInput->pkData, pOutput->pkData) >= 0))) {
        return TSDB_CODE_SUCCESS;
      }
    } else if (pInput->ts < pOutput->ts) {
      return TSDB_CODE_SUCCESS;
    } else if (pInput->ts == pOutput->ts) {
      int32_t pkCompare = NULL != pkCompareFn ? pkCompareFn(pInput->pkData, pOutput->pkData) : 0;
      if ((NULL != pkCompareFn && pkCompare > 0) ||
          (preferNonNullOnTsTie && (NULL == pkCompareFn || 0 == pkCompare) && pInput->isNull &&
           !pOutput->isNull)) {
        return TSDB_CODE_SUCCESS;
      }
    }
  }

  // A virtual table column may carry a value wider than the declared width the destination
  // interbuf cell was sized from (the full source value is returned by design); refuse to
  // overrun it.
  int32_t needBytes = pInput->bytes + ((pInput->pkData != NULL) ? pInput->pkBytes : 0);
  if (needBytes > destCap) {
    qError("first/last transferred value needs %d bytes, interbuf capacity is %d", needBytes, destCap);
    return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
  }

  pOutput->isNull = pInput->isNull;
  pOutput->preferNonNullOnTsTie = pInput->preferNonNullOnTsTie;
  pOutput->hasTsOrder = pInput->hasTsOrder;
  pOutput->ts = pInput->ts;
  pOutput->bytes = pInput->bytes;
  pOutput->pkType = pInput->pkType;
  pOutput->pkBytes = pInput->pkBytes;

  (void)memcpy(pOutput->buf, pInput->buf, pOutput->bytes);
  if (pInput->pkData) {
    (void)memcpy(pOutput->buf + pOutput->bytes, pInput->pkData, pOutput->pkBytes);
    pOutput->pkData = pOutput->buf + pOutput->bytes;
  } else {
    pOutput->pkData = NULL;
  }
  *pTransferred = true;
  return TSDB_CODE_SUCCESS;
}

static int32_t firstLastTransferInfo(SqlFunctionCtx* pCtx, SFirstLastRes* pInput, SFirstLastRes* pOutput, bool isFirst,
                                     bool preferNonNullOnTsTie, int32_t rowIndex) {
  bool    transferred = false;
  int32_t destCap = pCtx->resDataInfo.interBufSize - (int32_t)sizeof(SFirstLastRes);
  int32_t code =
      firstLastTransferInfoImpl(pInput, pOutput, isFirst, preferNonNullOnTsTie, destCap, &transferred);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (transferred) {
    code = firstlastSaveTupleData(pCtx->pSrcBlock, rowIndex, pCtx, pOutput, false);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    pOutput->hasResult = true;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t firstLastFunctionMergeImpl(SqlFunctionCtx* pCtx, bool isFirstQuery) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pCol = pInput->pData[0];

  if (IS_NULL_TYPE(pCol->info.type)) {
    SET_VAL(GET_RES_INFO(pCtx), 0, 1);
    return TSDB_CODE_SUCCESS;
  }

  if (pCol->info.type != TSDB_DATA_TYPE_BINARY) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  SFirstLastRes* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));

  int32_t start = pInput->startRowIndex;
  int32_t numOfElems = 0;

  for (int32_t i = start; i < start + pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pCol, i)) {
      continue;
    }
    char* data = colDataGetData(pCol, i);
    if (data == NULL) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    int32_t stateBytes = varDataLen(data);
    if (stateBytes < (int32_t)sizeof(SFirstLastRes)) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    SFirstLastRes* pInputInfo = (SFirstLastRes*)varDataVal(data);
    int32_t        destCap = pCtx->resDataInfo.interBufSize - (int32_t)sizeof(SFirstLastRes);
    if (pInputInfo->bytes < 0 || pInputInfo->pkBytes < 0 || destCap < 0 ||
        (int64_t)pInputInfo->bytes + pInputInfo->pkBytes > destCap ||
        (int64_t)sizeof(SFirstLastRes) + pInputInfo->bytes + pInputInfo->pkBytes != stateBytes) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    if (!pInputInfo->hasResult) {
      pInputInfo->pkData = NULL;
    } else if (pCtx->hasPrimaryKey && pInputInfo->hasTsOrder) {
      if (pInputInfo->pkBytes <= 0 || pInputInfo->pkType <= TSDB_DATA_TYPE_NULL ||
          pInputInfo->pkType >= TSDB_DATA_TYPE_MAX) {
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
      pInputInfo->pkData = pInputInfo->buf + pInputInfo->bytes;
      int32_t pkHeaderBytes = IS_STR_DATA_BLOB(pInputInfo->pkType) ? BLOBSTR_HEADER_SIZE : VARSTR_HEADER_SIZE;
      if ((IS_VAR_DATA_TYPE(pInputInfo->pkType) &&
           (pInputInfo->pkBytes < pkHeaderBytes ||
            calcStrBytesByType(pInputInfo->pkType, pInputInfo->pkData) != pInputInfo->pkBytes)) ||
          (!IS_VAR_DATA_TYPE(pInputInfo->pkType) &&
           tDataTypes[pInputInfo->pkType].bytes != pInputInfo->pkBytes)) {
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
    } else {
      if (pInputInfo->pkBytes != 0) {
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
      pInputInfo->pkData = NULL;
    }

    int32_t code = firstLastTransferInfo(pCtx, pInputInfo, pInfo, isFirstQuery,
                                         pInputInfo->preferNonNullOnTsTie, i);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    if (!numOfElems) {
      numOfElems = pInputInfo->hasResult ? 1 : 0;
    }
  }

  if (numOfElems == 0) {
    int32_t code = firstlastSaveTupleData(pCtx->pSrcBlock, pInput->startRowIndex, pCtx, pInfo, true);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pInfo->nullTupleSaved = true;
  }

  SET_VAL(GET_RES_INFO(pCtx), numOfElems, 1);
  return TSDB_CODE_SUCCESS;
}

int32_t firstFunctionMerge(SqlFunctionCtx* pCtx) { return firstLastFunctionMergeImpl(pCtx, true); }

int32_t lastFunctionMerge(SqlFunctionCtx* pCtx) { return firstLastFunctionMergeImpl(pCtx, false); }

int32_t firstLastFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          slotId = pCtx->pExpr->base.resSchema.slotId;
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    return TSDB_CODE_OUT_OF_RANGE;
  }

  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  pResInfo->isNullRes = (pResInfo->numOfRes == 0) ? 1 : 0;

  SFirstLastRes* pRes = GET_ROWCELL_INTERBUF(pResInfo);

  if (pResInfo->isNullRes) {
    colDataSetNULL(pCol, pBlock->info.rows);
    return setNullSelectivityValue(pCtx, pBlock, pBlock->info.rows);
  }
  code = colDataSetVal(pCol, pBlock->info.rows, pRes->buf, pRes->isNull || pResInfo->isNullRes);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  qDebug("firstLastFinalize: func=%s slotId=%d subsidiaries=%d val=%" PRId64,
         pCtx->pExpr->pExpr->_function.functionName, slotId,
         pCtx->subsidiaries.num, *(int64_t*)pRes->buf);

  // handle selectivity
  code = setSelectivityValue(pCtx, pBlock, &pRes->pos, pBlock->info.rows);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at %d, msg:%s", __func__, __LINE__, tstrerror(code));
  }

  return code;
}

int32_t firstLastPartialFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  int32_t code = TSDB_CODE_SUCCESS;

  SResultRowEntryInfo* pEntryInfo = GET_RES_INFO(pCtx);
  SFirstLastRes*       pRes = GET_ROWCELL_INTERBUF(pEntryInfo);

  int32_t          slotId = pCtx->pExpr->base.resSchema.slotId;
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    return TSDB_CODE_OUT_OF_RANGE;
  }

  if (pEntryInfo->numOfRes == 0) {
    colDataSetNULL(pCol, pBlock->info.rows);
    return setNullSelectivityValue(pCtx, pBlock, pBlock->info.rows);
  }

  int32_t stateCap = pCtx->resDataInfo.interBufSize - (int32_t)sizeof(SFirstLastRes);
  if (pRes->bytes < 0 || pRes->pkBytes < 0 || stateCap < 0 ||
      (int64_t)pRes->bytes + pRes->pkBytes > stateCap) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  int64_t resultBytes64 = (int64_t)sizeof(SFirstLastRes) + pRes->bytes + pRes->pkBytes;
  // VarDataLenT is 16-bit; reject states that would be truncated on serialize.
  if (resultBytes64 <= 0 || resultBytes64 > pCtx->resDataInfo.interBufSize || resultBytes64 > INT32_MAX ||
      resultBytes64 > UINT16_MAX) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  int32_t resultBytes = (int32_t)resultBytes64;

  // todo check for failure
  char* res = taosMemoryCalloc(resultBytes + VARSTR_HEADER_SIZE, sizeof(char));
  if (NULL == res) {
    return terrno;
  }
  (void)memcpy(varDataVal(res), pRes, resultBytes);

  varDataSetLen(res, resultBytes);

  code = colDataSetVal(pCol, pBlock->info.rows, res, false);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(res);
    return code;
  }
  code = setSelectivityValue(pCtx, pBlock, &pRes->pos, pBlock->info.rows);
  taosMemoryFree(res);
  return code;
}

int32_t lastCombine(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx) {
  SResultRowEntryInfo* pDResInfo = GET_RES_INFO(pDestCtx);
  SFirstLastRes*       pDBuf = GET_ROWCELL_INTERBUF(pDResInfo);
  int32_t              bytes = pDBuf->bytes;

  SResultRowEntryInfo* pSResInfo = GET_RES_INFO(pSourceCtx);
  SFirstLastRes*       pSBuf = GET_ROWCELL_INTERBUF(pSResInfo);

  bool    transferred = false;
  int32_t destCap = pDestCtx->resDataInfo.interBufSize - (int32_t)sizeof(SFirstLastRes);
  int32_t code = firstLastTransferInfoImpl(pSBuf, pDBuf, false, pSBuf->preferNonNullOnTsTie, destCap, &transferred);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  pDBuf->hasResult = transferred;
  pDResInfo->numOfRes = TMAX(pDResInfo->numOfRes, pSResInfo->numOfRes);
  pDResInfo->isNullRes &= pSResInfo->isNullRes;
  return TSDB_CODE_SUCCESS;
}

static int32_t doSaveLastrow(SqlFunctionCtx* pCtx, char* pData, int32_t rowIndex, int64_t cts, SFirstLastRes* pInfo) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pInputCol = pInput->pData[0];
  SColumnInfoData*      pkCol = pInput->pPrimaryKey;

  bool   hasPk = pCtx->hasPrimaryKey && !colDataIsNull_s(pkCol, rowIndex);
  char*  pkData = NULL;
  if (hasPk) {
    pkData = colDataGetData(pkCol, rowIndex);
    if (IS_VAR_DATA_TYPE(pInfo->pkType)) {
      pInfo->pkBytes = calcStrBytesByType(pInfo->pkType, pkData);
    }
  }

  if (colDataIsNull_s(pInputCol, rowIndex)) {
    pInfo->isNull = true;
  } else {
    pInfo->isNull = false;

    if (IS_VAR_DATA_TYPE(pInputCol->info.type)) {
      pInfo->bytes = calcStrBytesByType(pInputCol->info.type, pData);
      // if (pInputCol->info.type == TSDB_DATA_TYPE_JSON) {
      //   pInfo->bytes = getJsonValueLen(pData);
      // } else {
      //   pInfo->bytes = varDataTLen(pData);
      // }
    }
  }

  // A virtual table column may carry a value wider than the declared width this interbuf
  // cell was sized from (the full source value is returned by design); refuse to overrun.
  int32_t needBytes = pInfo->bytes + (hasPk ? pInfo->pkBytes : 0);
  int32_t bufCap = pCtx->resDataInfo.interBufSize - (int32_t)sizeof(SFirstLastRes);
  if (needBytes > bufCap) {
    int32_t code = getFuncInputBufferError(pCtx, pInfo->bytes,
                                          hasPk ? pInfo->pkBytes : 0);
    qError("last/last_row value needs %d bytes, interbuf capacity is %d, "
           "value:%d, pk:%d, code:0x%x(%s)", needBytes, bufCap, pInfo->bytes,
           hasPk ? pInfo->pkBytes : 0, (uint32_t)code, tstrerror(code));
    return code;
  }

  if (!pInfo->isNull) {
    (void)memcpy(pInfo->buf, pData, pInfo->bytes);
  }

  if (hasPk) {
    (void)memcpy(pInfo->buf + pInfo->bytes, pkData, pInfo->pkBytes);
    pInfo->pkData = pInfo->buf + pInfo->bytes;
  } else {
    pInfo->pkData = NULL;
  }
  pInfo->ts = cts;
  pInfo->hasTsOrder = true;
  int32_t code = firstlastSaveTupleData(pCtx->pSrcBlock, rowIndex, pCtx, pInfo, false);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  pInfo->hasResult = true;

  return TSDB_CODE_SUCCESS;
}

int32_t lastRowFunction(SqlFunctionCtx* pCtx) {
  int32_t numOfElems = 0;

  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SFirstLastRes*       pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  pInfo->preferNonNullOnTsTie =
      FUNC_RELATED_TO_VSTABLE_LAST_ROW_PARTIAL == pCtx->pExpr->pExpr->relatedTo;

  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pInputCol = pInput->pData[0];

  int32_t type = pInputCol->info.type;
  int32_t bytes = pInputCol->info.bytes;

  if (IS_NULL_TYPE(type)) {
    return TSDB_CODE_SUCCESS;
  }
  if (!pInfo->hasResult) {
    pInfo->bytes = bytes;
  }
  SColumnInfoData* pkCol = pInput->pPrimaryKey;
  pInfo->pkType = -1;
  __compar_fn_t pkCompareFn = NULL;
  if (pCtx->hasPrimaryKey) {
    pInfo->pkType = pkCol->info.type;
    if (!pInfo->hasResult) {
      pInfo->pkBytes = pkCol->info.bytes;
    }
    pkCompareFn = getKeyComparFunc(pInfo->pkType, TSDB_ORDER_DESC);
  }

  // No timestamp column available: return the last row in input order.
  if (pInput->pPTS == NULL) {
    for (int32_t i = pInput->numOfRows + pInput->startRowIndex - 1; i >= pInput->startRowIndex; --i) {
      bool  isNull = colDataIsNull(pInputCol, pInput->numOfRows, i, NULL);
      char* data = isNull ? NULL : colDataGetData(pInputCol, i);
      int32_t code = doSaveLastrow(pCtx, data, i, 0, pInfo);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      pInfo->hasTsOrder = false;
      pResInfo->numOfRes = 1;
      numOfElems++;
      break;
    }

    SET_VAL(pResInfo, numOfElems, 1);
    return TSDB_CODE_SUCCESS;
  }

  TSKEY startKey = getRowPTs(pInput->pPTS, 0);
  TSKEY endKey = getRowPTs(pInput->pPTS, pInput->totalRows - 1);

  // Only use optimized ASC/DESC paths when data is guaranteed ordered by pPTS.
  // For degraded timeline (non-primary TS col), data may not be ordered,
  // so always use the general path that compares all rows.
  bool ptsOrdered = (startKey <= endKey) && (startKey != endKey || pInput->totalRows <= 1);
  if (ptsOrdered && pCtx->order == TSDB_ORDER_ASC && !pCtx->hasPrimaryKey) {
    for (int32_t i = pInput->numOfRows + pInput->startRowIndex - 1; i >= pInput->startRowIndex; --i) {
      if (pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, i)) {
        continue;
      }
      bool  isNull = colDataIsNull(pInputCol, pInput->numOfRows, i, NULL);
      char* data = isNull ? NULL : colDataGetData(pInputCol, i);
      TSKEY cts = getRowPTs(pInput->pPTS, i);
      numOfElems++;

      if (pResInfo->numOfRes == 0 || pInfo->ts < cts) {
        int32_t code = doSaveLastrow(pCtx, data, i, cts, pInfo);
        if (code != TSDB_CODE_SUCCESS) return code;
      }

      break;
    }
  } else if (ptsOrdered && pCtx->order == TSDB_ORDER_DESC && !pCtx->hasPrimaryKey) {
    // the optimized version only valid if all tuples in one block are monotonious increasing or descreasing.
    // this assumption is NOT always works if project operator exists in downstream.
    for (int32_t i = pInput->startRowIndex; i < pInput->numOfRows + pInput->startRowIndex; ++i) {
      if (pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, i)) {
        continue;
      }
      bool  isNull = colDataIsNull(pInputCol, pInput->numOfRows, i, NULL);
      char* data = isNull ? NULL : colDataGetData(pInputCol, i);
      TSKEY cts = getRowPTs(pInput->pPTS, i);
      numOfElems++;

      if (pResInfo->numOfRes == 0 || pInfo->ts < cts) {
        int32_t code = doSaveLastrow(pCtx, data, i, cts, pInfo);
        if (code != TSDB_CODE_SUCCESS) return code;
      }
      break;
    }
  } else {
    int64_t* pts = (int64_t*)pInput->pPTS->pData;
    int      from = -1;
    int32_t  i = -1;
    while (funcInputGetNextRowIndex(pInput, from, false, &i, &from)) {
      if (pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, i)) {
        continue;
      }
      bool  isNull = colDataIsNull(pInputCol, pInput->numOfRows, i, NULL);
      char* data = isNull ? NULL : colDataGetData(pInputCol, i);
      TSKEY cts = pts[i];

      numOfElems++;
      char* pkData = NULL;
      if (pCtx->hasPrimaryKey) {
        pkData = colDataGetData(pkCol, i);
      }
      if (pResInfo->numOfRes == 0 || pInfo->ts < cts ||
          (pInfo->ts == pts[i] && pkCompareFn && pkCompareFn(pkData, pInfo->pkData) < 0)) {
        int32_t code = doSaveLastrow(pCtx, data, i, cts, pInfo);
        if (code != TSDB_CODE_SUCCESS) {
          return code;
        }
        pResInfo->numOfRes = 1;
      }
    }
  }

  SET_VAL(pResInfo, numOfElems, 1);
  return TSDB_CODE_SUCCESS;
}

bool getDiffFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SDiffInfo);
  return true;
}

int32_t diffFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResInfo) {
  if (pResInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }
  SDiffInfo* pDiffInfo = GET_ROWCELL_INTERBUF(pResInfo);
  pDiffInfo->hasPrev = false;
  pDiffInfo->isFirstRow = true;
  pDiffInfo->prev.i64 = 0;
  if (pCtx->numOfParams > 1) {
    pDiffInfo->ignoreOption = pCtx->param[1].param.i;  // TODO set correct param
  } else {
    pDiffInfo->ignoreOption = 0;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t doSetPrevVal(SDiffInfo* pDiffInfo, int32_t type, const char* pv) {
  switch (type) {
    case TSDB_DATA_TYPE_BOOL:
      pDiffInfo->prev.i64 = *(bool*)pv ? 1 : 0;
      break;
    case TSDB_DATA_TYPE_TINYINT:
      pDiffInfo->prev.i64 = *(int8_t*)pv;
      break;
    case TSDB_DATA_TYPE_UTINYINT:
      pDiffInfo->prev.i64 = *(uint8_t*)pv;
      break;
    case TSDB_DATA_TYPE_INT:
      pDiffInfo->prev.i64 = *(int32_t*)pv;
      break;
    case TSDB_DATA_TYPE_UINT:
      pDiffInfo->prev.i64 = *(uint32_t*)pv;
      break;
    case TSDB_DATA_TYPE_SMALLINT:
      pDiffInfo->prev.i64 = *(int16_t*)pv;
      break;
    case TSDB_DATA_TYPE_USMALLINT:
      pDiffInfo->prev.i64 = *(uint16_t*)pv;
      break;
    case TSDB_DATA_TYPE_TIMESTAMP:
    case TSDB_DATA_TYPE_UBIGINT:
    case TSDB_DATA_TYPE_BIGINT:
      pDiffInfo->prev.i64 = *(int64_t*)pv;
      break;
    case TSDB_DATA_TYPE_FLOAT:
      pDiffInfo->prev.d64 = *(float*)pv;
      break;
    case TSDB_DATA_TYPE_DOUBLE:
      pDiffInfo->prev.d64 = *(double*)pv;
      break;
    default:
      return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }
  pDiffInfo->hasPrev = true;
  return TSDB_CODE_SUCCESS;
}

static bool diffIsNegtive(SDiffInfo* pDiffInfo, int32_t type, const char* pv) {
  switch (type) {
    case TSDB_DATA_TYPE_UINT: {
      int64_t v = *(uint32_t*)pv;
      return v < pDiffInfo->prev.i64;
    }
    case TSDB_DATA_TYPE_INT: {
      int64_t v = *(int32_t*)pv;
      return v < pDiffInfo->prev.i64;
    }
    case TSDB_DATA_TYPE_BOOL: {
      int64_t v = *(bool*)pv;
      return v < pDiffInfo->prev.i64;
    }
    case TSDB_DATA_TYPE_UTINYINT: {
      int64_t v = *(uint8_t*)pv;
      return v < pDiffInfo->prev.i64;
    }
    case TSDB_DATA_TYPE_TINYINT: {
      int64_t v = *(int8_t*)pv;
      return v < pDiffInfo->prev.i64;
    }
    case TSDB_DATA_TYPE_USMALLINT: {
      int64_t v = *(uint16_t*)pv;
      return v < pDiffInfo->prev.i64;
    }
    case TSDB_DATA_TYPE_SMALLINT: {
      int64_t v = *(int16_t*)pv;
      return v < pDiffInfo->prev.i64;
    }
    case TSDB_DATA_TYPE_UBIGINT: {
      uint64_t v = *(uint64_t*)pv;
      return v < (uint64_t)pDiffInfo->prev.i64;
    }
    case TSDB_DATA_TYPE_TIMESTAMP:
    case TSDB_DATA_TYPE_BIGINT: {
      int64_t v = *(int64_t*)pv;
      return v < pDiffInfo->prev.i64;
    }
    case TSDB_DATA_TYPE_FLOAT: {
      float v = *(float*)pv;
      return v < pDiffInfo->prev.d64;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      double v = *(double*)pv;
      return v < pDiffInfo->prev.d64;
    }
    default:
      return false;
  }

  return false;
}

static void tryToSetInt64(SDiffInfo* pDiffInfo, int32_t type, SColumnInfoData* pOutput, int64_t v, int32_t pos) {
  bool isNegative = v < pDiffInfo->prev.i64;
  if (type == TSDB_DATA_TYPE_UBIGINT) {
    isNegative = (uint64_t)v < (uint64_t)pDiffInfo->prev.i64;
  }
  int64_t delta = v - pDiffInfo->prev.i64;
  if (isNegative && ignoreNegative(pDiffInfo->ignoreOption)) {
    colDataSetNull_f_s(pOutput, pos);
    pOutput->hasNull = true;
  } else {
    colDataSetInt64(pOutput, pos, &delta);
  }
  pDiffInfo->prev.i64 = v;
}

static void tryToSetDouble(SDiffInfo* pDiffInfo, SColumnInfoData* pOutput, double v, int32_t pos) {
  double delta = v - pDiffInfo->prev.d64;
  if (delta < 0 && ignoreNegative(pDiffInfo->ignoreOption)) {
    colDataSetNull_f_s(pOutput, pos);
  } else {
    colDataSetDouble(pOutput, pos, &delta);
  }
  pDiffInfo->prev.d64 = v;
}

static int32_t doHandleDiff(SDiffInfo* pDiffInfo, int32_t type, const char* pv, SColumnInfoData* pOutput, int32_t pos) {
  if (!pDiffInfo->hasPrev) {
    colDataSetNull_f_s(pOutput, pos);
    return doSetPrevVal(pDiffInfo, type, pv);
  }
  switch (type) {
    case TSDB_DATA_TYPE_UINT: {
      int64_t v = *(uint32_t*)pv;
      tryToSetInt64(pDiffInfo, type, pOutput, v, pos);
      break;
    }
    case TSDB_DATA_TYPE_INT: {
      int64_t v = *(int32_t*)pv;
      tryToSetInt64(pDiffInfo, type, pOutput, v, pos);
      break;
    }
    case TSDB_DATA_TYPE_BOOL: {
      int64_t v = *(bool*)pv;
      tryToSetInt64(pDiffInfo, type, pOutput, v, pos);
      break;
    }
    case TSDB_DATA_TYPE_UTINYINT: {
      int64_t v = *(uint8_t*)pv;
      tryToSetInt64(pDiffInfo, type, pOutput, v, pos);
      break;
    }
    case TSDB_DATA_TYPE_TINYINT: {
      int64_t v = *(int8_t*)pv;
      tryToSetInt64(pDiffInfo, type, pOutput, v, pos);
      break;
    }
    case TSDB_DATA_TYPE_USMALLINT: {
      int64_t v = *(uint16_t*)pv;
      tryToSetInt64(pDiffInfo, type, pOutput, v, pos);
      break;
    }
    case TSDB_DATA_TYPE_SMALLINT: {
      int64_t v = *(int16_t*)pv;
      tryToSetInt64(pDiffInfo, type, pOutput, v, pos);
      break;
    }
    case TSDB_DATA_TYPE_TIMESTAMP:
    case TSDB_DATA_TYPE_UBIGINT:
    case TSDB_DATA_TYPE_BIGINT: {
      int64_t v = *(int64_t*)pv;
      tryToSetInt64(pDiffInfo, type, pOutput, v, pos);
      break;
    }
    case TSDB_DATA_TYPE_FLOAT: {
      double v = *(float*)pv;
      tryToSetDouble(pDiffInfo, pOutput, v, pos);
      break;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      double v = *(double*)pv;
      tryToSetDouble(pDiffInfo, pOutput, v, pos);
      break;
    }
    default:
      return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }
  pDiffInfo->hasPrev = true;
  return TSDB_CODE_SUCCESS;
}

// TODO: the primary key compare can be skipped for ordered pk if knonwn before
// TODO: for desc ordered, pk shall select the smallest one for one ts. if across block boundaries.
bool funcInputGetNextRowIndex(SInputColumnInfoData* pInput, int32_t from, bool firstOccur, int32_t* pRowIndex,
                              int32_t* nextFrom) {
  if (pInput->pPrimaryKey == NULL) {
    if (pInput->numOfRows == 0) {
      return false;
    }
    if (from == -1) {
      from = pInput->startRowIndex;
    } else if (from >= pInput->numOfRows + pInput->startRowIndex) {
      return false;
    }
    *pRowIndex = from;
    *nextFrom = from + 1;
    return true;
  } else {
    if (from == -1) {
      from = pInput->startRowIndex;
    } else if (from >= pInput->numOfRows + pInput->startRowIndex) {
      return false;
    }
    TSKEY*           tsList = (int64_t*)pInput->pPTS->pData;
    SColumnInfoData* pkCol = pInput->pPrimaryKey;
    int8_t           pkType = pkCol->info.type;
    int32_t          order = (firstOccur) ? TSDB_ORDER_ASC : TSDB_ORDER_DESC;
    __compar_fn_t    compareFunc = getKeyComparFunc(pkType, order);
    int32_t          select = from;
    char*            val = colDataGetData(pkCol, select);
    while (from < pInput->numOfRows + pInput->startRowIndex - 1 && tsList[from + 1] == tsList[from]) {
      char* val1 = colDataGetData(pkCol, from + 1);
      if (compareFunc(val1, val) < 0) {
        select = from + 1;
        val = val1;
      }
      from = from + 1;
    }
    *pRowIndex = select;
    *nextFrom = from + 1;
    return true;
  }
}

bool getForecastConfEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(double);
  return true;
}

int32_t diffResultIsNull(SqlFunctionCtx* pCtx, SFuncInputRow* pRow) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SDiffInfo*           pDiffInfo = GET_ROWCELL_INTERBUF(pResInfo);

  if (pRow->isDataNull || !pDiffInfo->hasPrev) {
    return true;
  } else if (ignoreNegative(pDiffInfo->ignoreOption)) {
    return diffIsNegtive(pDiffInfo, pCtx->input.pData[0]->info.type, pRow->pData);
  }
  return false;
}

bool isFirstRow(SqlFunctionCtx* pCtx, SFuncInputRow* pRow) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SDiffInfo*           pDiffInfo = GET_ROWCELL_INTERBUF(pResInfo);
  return pDiffInfo->isFirstRow;
}

int32_t trySetPreVal(SqlFunctionCtx* pCtx, SFuncInputRow* pRow) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SDiffInfo*           pDiffInfo = GET_ROWCELL_INTERBUF(pResInfo);
  pDiffInfo->isFirstRow = false;
  if (pRow->isDataNull) {
    return TSDB_CODE_SUCCESS;
  }
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pInputCol = pInput->pData[0];
  int8_t                inputType = pInputCol->info.type;

  char* pv = pRow->pData;
  return doSetPrevVal(pDiffInfo, inputType, pv);
}

int32_t setDoDiffResult(SqlFunctionCtx* pCtx, SFuncInputRow* pRow, int32_t pos) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SDiffInfo*           pDiffInfo = GET_ROWCELL_INTERBUF(pResInfo);

  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pInputCol = pInput->pData[0];
  int8_t                inputType = pInputCol->info.type;
  SColumnInfoData*      pOutput = (SColumnInfoData*)pCtx->pOutput;
  int32_t               code = TSDB_CODE_SUCCESS;
  if (pRow->isDataNull) {
    colDataSetNull_f_s(pOutput, pos);
    pOutput->hasNull = true;

    // handle selectivity
    if (pCtx->subsidiaries.num > 0) {
      code = appendSelectivityCols(pCtx, pRow->block, pRow->rowIndex, pos);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
    }
    return TSDB_CODE_SUCCESS;
  }

  char* pv = pRow->pData;
  code = doHandleDiff(pDiffInfo, inputType, pv, pOutput, pos);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  // handle selectivity
  if (pCtx->subsidiaries.num > 0) {
    code = appendSelectivityCols(pCtx, pRow->block, pRow->rowIndex, pos);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t diffFunction(SqlFunctionCtx* pCtx) { return TSDB_CODE_SUCCESS; }

// Keep small blocks on the row path to avoid block-path dispatch overhead.
static const int32_t DIFF_INTEGER_BLOCK_MIN_ROWS = 128;

static int32_t diffIntegerByBlock(SqlFunctionCtx* pCtx) {
  funcInputUpdate(pCtx);
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SDiffInfo*           pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*     pColumn = pInput->pData[0];
  SColumnInfoData*     pOutput = (SColumnInfoData*)pCtx->pOutput;
  int32_t             count = 0;
  bool                keepNull = !ignoreNull(pInfo->ignoreOption);
  bool                dropNegative = ignoreNegative(pInfo->ignoreOption);
  int32_t             end = pInput->startRowIndex + pInput->numOfRows;
  int8_t              type = pColumn->info.type;

  for (int32_t i = pInput->startRowIndex; i < end; ++i) {
    bool isNull = colDataIsNull_s(pColumn, i);
    if (pInfo->isFirstRow) {
      pInfo->isFirstRow = false;
      if (!isNull) {
        int32_t code = doSetPrevVal(pInfo, type, colDataGetData(pColumn, i));
        if (code != TSDB_CODE_SUCCESS) return code;
      }
      continue;
    }

    if (isNull) {
      if (!keepNull) continue;
      colDataSetNull_f_s(pOutput, pCtx->offset + count);
      pOutput->hasNull = true;
    } else {
      const char* data = colDataGetData(pColumn, i);
      if (!pInfo->hasPrev) {
        int32_t code = doSetPrevVal(pInfo, type, data);
        if (code != TSDB_CODE_SUCCESS) return code;
        if (!keepNull) continue;
        colDataSetNull_f_s(pOutput, pCtx->offset + count);
        pOutput->hasNull = true;
      } else {
        int64_t value = 0;
        if (type == TSDB_DATA_TYPE_UBIGINT) {
          // Preserve the unsigned value's bits, as the row path does.
          memcpy(&value, data, sizeof(value));
        } else {
          GET_TYPED_DATA(value, int64_t, type, data, 0);
        }
        bool negative = type == TSDB_DATA_TYPE_UBIGINT
                            ? (uint64_t)value < (uint64_t)pInfo->prev.i64
                            : value < pInfo->prev.i64;
        uint64_t deltaBits = (uint64_t)value - (uint64_t)pInfo->prev.i64;
        int64_t delta;
        memcpy(&delta, &deltaBits, sizeof(delta));
        pInfo->prev.i64 = value;
        if (negative && dropNegative) {
          if (!keepNull) continue;
          colDataSetNull_f_s(pOutput, pCtx->offset + count);
          pOutput->hasNull = true;
        } else {
          colDataSetInt64(pOutput, pCtx->offset + count, &delta);
        }
      }
    }
    ++count;
  }
  pResInfo->numOfRes = count;
  return TSDB_CODE_SUCCESS;
}

int32_t diffFunctionByRow(SArray* pCtxArray) {
  int32_t code = TSDB_CODE_SUCCESS;
  int     diffColNum = pCtxArray->size;
  if (diffColNum == 0) {
    return TSDB_CODE_SUCCESS;
  }
  if (diffColNum == 1) {
    SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, 0);
    if (pCtx != NULL && pCtx->pOutput != NULL && pCtx->pSrcBlock != NULL && pCtx->subsidiaries.num == 0 &&
        pCtx->input.pData != NULL && pCtx->input.pData[0] != NULL &&
        !pCtx->hasPrimaryKey && !pCtx->bInputFinished && !pCtx->input.colDataSMAIsSet &&
        pCtx->input.numOfRows >= DIFF_INTEGER_BLOCK_MIN_ROWS &&
        IS_INTEGER_TYPE(pCtx->input.pData[0]->info.type)) {
      return diffIntegerByBlock(pCtx);
    }
  }
  int32_t numOfElems = 0;

  SArray* pRows = taosArrayInit_s(sizeof(SFuncInputRow), diffColNum);
  if (NULL == pRows) {
    return terrno;
  }

  bool keepNull = false;
  for (int i = 0; i < diffColNum; ++i) {
    SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
    if (NULL == pCtx) {
      code = terrno;
      goto _exit;
    }
    funcInputUpdate(pCtx);
    SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
    SDiffInfo*           pDiffInfo = GET_ROWCELL_INTERBUF(pResInfo);
    if (!ignoreNull(pDiffInfo->ignoreOption)) {
      keepNull = true;
    }
  }

  SqlFunctionCtx* pCtx0 = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, 0);
  SFuncInputRow*  pRow0 = (SFuncInputRow*)taosArrayGet(pRows, 0);
  if (NULL == pCtx0 || NULL == pRow0) {
    code = terrno;
    goto _exit;
  }
  int32_t startOffset = pCtx0->offset;
  bool    result = false;
  while (1) {
    code = funcInputGetNextRow(pCtx0, pRow0, &result);
    if (TSDB_CODE_SUCCESS != code) {
      goto _exit;
    }
    if (!result) {
      break;
    }
    bool hasNotNullValue = !diffResultIsNull(pCtx0, pRow0);
    for (int i = 1; i < diffColNum; ++i) {
      SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
      SFuncInputRow*  pRow = (SFuncInputRow*)taosArrayGet(pRows, i);
      if (NULL == pCtx || NULL == pRow) {
        code = terrno;
        goto _exit;
      }
      code = funcInputGetNextRow(pCtx, pRow, &result);
      if (TSDB_CODE_SUCCESS != code) {
        goto _exit;
      }
      if (!result) {
        // rows are not equal
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        goto _exit;
      }
      if (!diffResultIsNull(pCtx, pRow)) {
        hasNotNullValue = true;
      }
    }
    int32_t pos = startOffset + numOfElems;

    bool newRow = false;
    for (int i = 0; i < diffColNum; ++i) {
      SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
      SFuncInputRow*  pRow = (SFuncInputRow*)taosArrayGet(pRows, i);
      if (NULL == pCtx || NULL == pRow) {
        code = terrno;
        goto _exit;
      }
      if ((keepNull || hasNotNullValue) && !isFirstRow(pCtx, pRow)) {
        code = setDoDiffResult(pCtx, pRow, pos);
        if (code != TSDB_CODE_SUCCESS) {
          goto _exit;
        } else {
          newRow = true;
        }
      } else {
        code = trySetPreVal(pCtx, pRow);
        if (code != TSDB_CODE_SUCCESS) {
          goto _exit;
        }
      }
    }
    if (newRow) ++numOfElems;
  }

  for (int i = 0; i < diffColNum; ++i) {
    SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
    if (NULL == pCtx) {
      code = terrno;
      goto _exit;
    }
    SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
    pResInfo->numOfRes = numOfElems;
  }

_exit:
  if (pRows) {
    taosArrayDestroy(pRows);
    pRows = NULL;
  }
  return code;
}

typedef struct {
  SArray* pLagTail;
  SArray* pLeadPending;
} SLagLeadState;

bool getLagFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SLagLeadState);
  return true;
}

int32_t lagFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResInfo) {
  if (pResInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SLagLeadState* pState = GET_ROWCELL_INTERBUF(pResInfo);
  if (pState != NULL) {
    pState->pLagTail = NULL;
    pState->pLeadPending = NULL;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t lagFunction(SqlFunctionCtx* UNUSED_PARAM(pCtx)) { return TSDB_CODE_SUCCESS; }

typedef struct {
  bool        isDataNull;
  char*       pData;
  int32_t     dataLen;
  SSDataBlock* block;
  int32_t     rowIndex;
} SLagLeadRowValue;

typedef struct {
  int32_t outputPos;
  int64_t needIdx;
} SLeadPendingItem;

static void cleanupLagLeadRowValueArray(SArray* pValues) {
  if (pValues == NULL) {
    return;
  }

  int32_t size = taosArrayGetSize(pValues);
  for (int32_t i = 0; i < size; ++i) {
    SLagLeadRowValue* pValue = (SLagLeadRowValue*)taosArrayGet(pValues, i);
    if (pValue != NULL && pValue->pData != NULL) {
      taosMemoryFree(pValue->pData);
      pValue->pData = NULL;
    }
  }

  taosArrayDestroy(pValues);
}

static void cleanupLagLeadValueArrays(SArray* pValueArrays) {
  if (pValueArrays == NULL) {
    return;
  }

  int32_t size = taosArrayGetSize(pValueArrays);
  for (int32_t i = 0; i < size; ++i) {
    SArray** ppValues = (SArray**)taosArrayGet(pValueArrays, i);
    if (ppValues != NULL && *ppValues != NULL) {
      cleanupLagLeadRowValueArray(*ppValues);
    }
  }

  taosArrayDestroy(pValueArrays);
}

static int32_t copyLagLeadRowValue(SqlFunctionCtx* pCtx, SFuncInputRow* pRow, SLagLeadRowValue* pValue) {
  pValue->isDataNull = pRow->isDataNull;
  pValue->pData = NULL;
  pValue->dataLen = 0;
  pValue->block = pRow->block;
  pValue->rowIndex = pRow->rowIndex;

  if (pRow->isDataNull) {
    return TSDB_CODE_SUCCESS;
  }

  SColumnInfoData* pInputCol = pCtx->input.pData[0];
  int32_t          dataLen = pInputCol->info.bytes;
  if (IS_VAR_DATA_TYPE(pInputCol->info.type)) {
    dataLen = IS_STR_DATA_BLOB(pInputCol->info.type) ? blobDataTLen(pRow->pData) : varDataTLen(pRow->pData);
  }
  pValue->dataLen = dataLen;
  pValue->pData = taosMemoryMalloc(dataLen);
  if (pValue->pData == NULL) {
    return terrno;
  }

  (void)memcpy(pValue->pData, pRow->pData, dataLen);
  return TSDB_CODE_SUCCESS;
}

int32_t setLagLeadDefaultValueToCol(SColumnInfoData* pOutput, int32_t pos, SFunctParam* pDefaultParam, void *charsetCxt) {
  SVariant* pDefault = &pDefaultParam->param;
  uint8_t   type = pOutput->info.type;
  STypeMod  inputTypeMod = pDefaultParam->pCol == NULL ? 0 : typeGetTypeModFromCol(pDefaultParam->pCol);
  int32_t   retCode = TSDB_CODE_SUCCESS;

  switch (type) {
    case TSDB_DATA_TYPE_BOOL: {
      bool v = false;
      GET_TYPED_DATA(v, bool, pDefault->nType, &pDefault->i, inputTypeMod);
      retCode = colDataSetVal(pOutput, pos, (const char*)&v, false);
      break;
    }
    case TSDB_DATA_TYPE_TINYINT: {
      int8_t v = 0;
      GET_TYPED_DATA(v, int8_t, pDefault->nType, &pDefault->i, inputTypeMod);
      retCode = colDataSetVal(pOutput, pos, (const char*)&v, false);
      break;
    }
    case TSDB_DATA_TYPE_UTINYINT: {
      uint8_t v = 0;
      GET_TYPED_DATA(v, uint8_t, pDefault->nType, &pDefault->i, inputTypeMod);
      retCode = colDataSetVal(pOutput, pos, (const char*)&v, false);
      break;
    }
    case TSDB_DATA_TYPE_SMALLINT: {
      int16_t v = 0;
      GET_TYPED_DATA(v, int16_t, pDefault->nType, &pDefault->i, inputTypeMod);
      retCode = colDataSetVal(pOutput, pos, (const char*)&v, false);
      break;
    }
    case TSDB_DATA_TYPE_USMALLINT: {
      uint16_t v = 0;
      GET_TYPED_DATA(v, uint16_t, pDefault->nType, &pDefault->i, inputTypeMod);
      retCode = colDataSetVal(pOutput, pos, (const char*)&v, false);
      break;
    }
    case TSDB_DATA_TYPE_INT: {
      int32_t v = 0;
      GET_TYPED_DATA(v, int32_t, pDefault->nType, &pDefault->i, inputTypeMod);
      retCode = colDataSetVal(pOutput, pos, (const char*)&v, false);
      break;
    }
    case TSDB_DATA_TYPE_UINT: {
      uint32_t v = 0;
      GET_TYPED_DATA(v, uint32_t, pDefault->nType, &pDefault->i, inputTypeMod);
      retCode = colDataSetVal(pOutput, pos, (const char*)&v, false);
      break;
    }
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP: {
      if (type == TSDB_DATA_TYPE_TIMESTAMP && IS_STR_DATA_TYPE(pDefault->nType)) {
        int64_t tsVal = 0;
        int32_t cvtCode =
            convertStringToTimestamp(pDefault->nType, pDefault->pz, pOutput->info.precision, &tsVal, NULL, NULL);
        if (cvtCode != TSDB_CODE_SUCCESS) {
          retCode = cvtCode;
          break;
        }
        retCode = colDataSetVal(pOutput, pos, (const char*)&tsVal, false);
        break;
      }

      int64_t v = 0;
      GET_TYPED_DATA(v, int64_t, pDefault->nType, &pDefault->i, inputTypeMod);
      retCode = colDataSetVal(pOutput, pos, (const char*)&v, false);
      break;
    }
    case TSDB_DATA_TYPE_UBIGINT: {
      uint64_t v = 0;
      GET_TYPED_DATA(v, uint64_t, pDefault->nType, &pDefault->i, inputTypeMod);
      retCode = colDataSetVal(pOutput, pos, (const char*)&v, false);
      break;
    }
    case TSDB_DATA_TYPE_FLOAT: {
      float v = 0;
      GET_TYPED_DATA(v, float, pDefault->nType, &pDefault->i, inputTypeMod);
      retCode = colDataSetVal(pOutput, pos, (const char*)&v, false);
      break;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      double v = 0;
      GET_TYPED_DATA(v, double, pDefault->nType, &pDefault->i, inputTypeMod);
      retCode = colDataSetVal(pOutput, pos, (const char*)&v, false);
      break;
    }
    case TSDB_DATA_TYPE_DECIMAL64: {
      Decimal64 v = {0};
      switch (pDefault->nType) {
        case TSDB_DATA_TYPE_BOOL:
          retCode =
              TEST_decimal64From_uint64_t(&v, pOutput->info.precision, pOutput->info.scale, (uint64_t)pDefault->i);
          break;
        case TSDB_DATA_TYPE_TINYINT:
        case TSDB_DATA_TYPE_SMALLINT:
        case TSDB_DATA_TYPE_INT:
        case TSDB_DATA_TYPE_BIGINT:
        case TSDB_DATA_TYPE_TIMESTAMP:
          retCode = TEST_decimal64From_int64_t(&v, pOutput->info.precision, pOutput->info.scale, pDefault->i);
          break;
        case TSDB_DATA_TYPE_UTINYINT:
        case TSDB_DATA_TYPE_USMALLINT:
        case TSDB_DATA_TYPE_UINT:
        case TSDB_DATA_TYPE_UBIGINT:
          retCode = TEST_decimal64From_uint64_t(&v, pOutput->info.precision, pOutput->info.scale, pDefault->u);
          break;
        case TSDB_DATA_TYPE_FLOAT:
          retCode = TEST_decimal64From_double(&v, pOutput->info.precision, pOutput->info.scale, pDefault->f);
          break;
        case TSDB_DATA_TYPE_DOUBLE:
          retCode = TEST_decimal64From_double(&v, pOutput->info.precision, pOutput->info.scale, pDefault->d);
          break;
        case TSDB_DATA_TYPE_DECIMAL64: {
          uint8_t inputPrecision = 0, inputScale = 0;
          extractTypeFromTypeMod(pDefault->nType, inputTypeMod, &inputPrecision, &inputScale, NULL);
          retCode = TEST_decimal64FromDecimal64((Decimal64*)&pDefault->i, inputPrecision, inputScale, &v,
                                                pOutput->info.precision, pOutput->info.scale);
          break;
        }
        case TSDB_DATA_TYPE_DECIMAL: {
          uint8_t inputPrecision = 0, inputScale = 0;
          extractTypeFromTypeMod(pDefault->nType, inputTypeMod, &inputPrecision, &inputScale, NULL);
          retCode = TEST_decimal64FromDecimal128((Decimal128*)pDefault->pz, inputPrecision, inputScale, &v,
                                                 pOutput->info.precision, pOutput->info.scale);
          break;
        }
        default:
          retCode = TSDB_CODE_OPS_NOT_SUPPORT;
          break;
      }

      if (retCode == TSDB_CODE_SUCCESS) {
        retCode = colDataSetVal(pOutput, pos, (const char*)&v, false);
      }
      break;
    }
    case TSDB_DATA_TYPE_DECIMAL: {
      Decimal128 v = {0};
      switch (pDefault->nType) {
        case TSDB_DATA_TYPE_BOOL:
          retCode =
              TEST_decimal128From_uint64_t(&v, pOutput->info.precision, pOutput->info.scale, (uint64_t)pDefault->i);
          break;
        case TSDB_DATA_TYPE_TINYINT:
        case TSDB_DATA_TYPE_SMALLINT:
        case TSDB_DATA_TYPE_INT:
        case TSDB_DATA_TYPE_BIGINT:
        case TSDB_DATA_TYPE_TIMESTAMP:
          retCode = TEST_decimal128From_int64_t(&v, pOutput->info.precision, pOutput->info.scale, pDefault->i);
          break;
        case TSDB_DATA_TYPE_UTINYINT:
        case TSDB_DATA_TYPE_USMALLINT:
        case TSDB_DATA_TYPE_UINT:
        case TSDB_DATA_TYPE_UBIGINT:
          retCode = TEST_decimal128From_uint64_t(&v, pOutput->info.precision, pOutput->info.scale, pDefault->u);
          break;
        case TSDB_DATA_TYPE_FLOAT:
          retCode = TEST_decimal128From_double(&v, pOutput->info.precision, pOutput->info.scale, pDefault->f);
          break;
        case TSDB_DATA_TYPE_DOUBLE:
          retCode = TEST_decimal128From_double(&v, pOutput->info.precision, pOutput->info.scale, pDefault->d);
          break;
        case TSDB_DATA_TYPE_DECIMAL64: {
          uint8_t inputPrecision = 0, inputScale = 0;
          extractTypeFromTypeMod(pDefault->nType, inputTypeMod, &inputPrecision, &inputScale, NULL);
          retCode = TEST_decimal128FromDecimal64((Decimal64*)&pDefault->i, inputPrecision, inputScale, &v,
                                                 pOutput->info.precision, pOutput->info.scale);
          break;
        }
        case TSDB_DATA_TYPE_DECIMAL: {
          uint8_t inputPrecision = 0, inputScale = 0;
          extractTypeFromTypeMod(pDefault->nType, inputTypeMod, &inputPrecision, &inputScale, NULL);
          retCode = TEST_decimal128FromDecimal128((Decimal128*)pDefault->pz, inputPrecision, inputScale, &v,
                                                  pOutput->info.precision, pOutput->info.scale);
          break;
        }
        default:
          retCode = TSDB_CODE_OPS_NOT_SUPPORT;
          break;
      }

      if (retCode == TSDB_CODE_SUCCESS) {
        retCode = colDataSetVal(pOutput, pos, (const char*)&v, false);
      }
      break;
    }
    case TSDB_DATA_TYPE_GEOMETRY:
      if (pDefault->pz == NULL) {
        colDataSetNULL(pOutput, pos);
        retCode = TSDB_CODE_SUCCESS;
        break;
      }

      if (pDefault->nType == TSDB_DATA_TYPE_GEOMETRY) {
        retCode = colDataSetVal(pOutput, pos, pDefault->pz, false);
        break;
      }

      if (IS_STR_DATA_TYPE(pDefault->nType)) {
#ifdef USE_GEOS
        size_t         len = 0;
        unsigned char* geom = NULL;
        char*          output = NULL;
        char*          inputWkt = NULL;

        retCode = initCtxGeomFromText();
        if (retCode != TSDB_CODE_SUCCESS) {
          break;
        }

        if (pDefault->nType == TSDB_DATA_TYPE_NCHAR) {
          int32_t charLen = varDataLen(pDefault->pz);
          inputWkt = taosMemoryCalloc(1, charLen + TSDB_NCHAR_SIZE);
          if (inputWkt == NULL) {
            retCode = terrno;
            break;
          }

          int32_t cvtLen =
              taosUcs4ToMbs((TdUcs4*)varDataVal(pDefault->pz),
                                              charLen, inputWkt, charsetCxt);
          if (cvtLen < 0) {
            taosMemoryFree(inputWkt);
            retCode = TSDB_CODE_FAILED;
            break;
          }
          inputWkt[cvtLen] = 0;
        } else {
          int32_t charLen = varDataLen(pDefault->pz);
          inputWkt = taosMemoryCalloc(1, charLen + 1);
          if (inputWkt == NULL) {
            retCode = terrno;
            break;
          }
          (void)memcpy(inputWkt, varDataVal(pDefault->pz), charLen);
        }

        retCode = doGeomFromText(inputWkt, &geom, &len);
        taosMemoryFree(inputWkt);
        if (retCode != TSDB_CODE_SUCCESS) {
          break;
        }

        output = taosMemoryCalloc(1, len + VARSTR_HEADER_SIZE);
        if (output == NULL) {
          geosFreeBuffer(geom);
          retCode = terrno;
          break;
        }

        (void)memcpy(output + VARSTR_HEADER_SIZE, geom, len);
        varDataSetLen(output, len);
        geosFreeBuffer(geom);

        retCode = colDataSetVal(pOutput, pos, output, false);
        taosMemoryFree(output);
        break;
#else
        retCode = TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
        break;
#endif
      }

      retCode = TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
      break;
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_BLOB:
      if (pDefault->pz == NULL) {
        colDataSetNULL(pOutput, pos);
        retCode = TSDB_CODE_SUCCESS;
        break;
      }
      retCode = colDataSetVal(pOutput, pos, pDefault->pz, false);
      break;
    default:
      colDataSetNULL(pOutput, pos);
      retCode = TSDB_CODE_SUCCESS;
      break;
  }

  return retCode;
}

static int32_t setLagLeadDefaultValue(SqlFunctionCtx* pCtx, int32_t pos) {
  SColumnInfoData* pOutput = (SColumnInfoData*)pCtx->pOutput;
  if (pCtx->numOfParams < 3 || pCtx->param[2].type != FUNC_PARAM_TYPE_VALUE) {
    colDataSetNULL(pOutput, pos);
    return TSDB_CODE_SUCCESS;
  }

  SFunctParam* pDefaultParam = &pCtx->param[2];
  if (IS_NULL_TYPE(pDefaultParam->param.nType)) {
    colDataSetNULL(pOutput, pos);
    return TSDB_CODE_SUCCESS;
  }

  return setLagLeadDefaultValueToCol(pOutput, pos, pDefaultParam,
                                       pCtx->pExpr->pExpr->_function.pFunctNode->charsetCxt);
}

static int32_t cloneLagLeadRowValue(const SLagLeadRowValue* pSrc, SLagLeadRowValue* pDst) {
  pDst->isDataNull = pSrc->isDataNull;
  pDst->pData = NULL;
  pDst->dataLen = pSrc->dataLen;
  pDst->block = pSrc->block;
  pDst->rowIndex = pSrc->rowIndex;

  if (pSrc->isDataNull || pSrc->pData == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t dataLen = pSrc->dataLen;

  if (dataLen <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  pDst->pData = taosMemoryMalloc(dataLen);
  if (pDst->pData == NULL) {
    return terrno;
  }

  (void)memcpy(pDst->pData, pSrc->pData, dataLen);
  return TSDB_CODE_SUCCESS;
}

static int32_t setLagLeadOutputFromValue(SqlFunctionCtx* pCtx, int32_t pos, SLagLeadRowValue* pValue) {
  if (pValue->isDataNull) {
    colDataSetNULL((SColumnInfoData*)pCtx->pOutput, pos);
    return TSDB_CODE_SUCCESS;
  }

  return colDataSetVal((SColumnInfoData*)pCtx->pOutput, pos, pValue->pData, false);
}

static int32_t resolveLeadPendingRows(SqlFunctionCtx* pCtx, SLagLeadState* pState, SArray* pCurrValues) {
  if (pState->pLeadPending == NULL || taosArrayGetSize(pState->pLeadPending) == 0) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t currSize = taosArrayGetSize(pCurrValues);
  int32_t pendingSize = taosArrayGetSize(pState->pLeadPending);
  SArray* pRemain = taosArrayInit(TMAX(pendingSize, 1), sizeof(SLeadPendingItem));
  if (pRemain == NULL) {
    return terrno;
  }

  for (int32_t i = 0; i < pendingSize; ++i) {
    SLeadPendingItem* pItem = taosArrayGet(pState->pLeadPending, i);
    if (pItem == NULL) {
      code = terrno;
      goto cleanup;
    }

    if (pItem->needIdx < currSize) {
      SLagLeadRowValue* pTarget = taosArrayGet(pCurrValues, pItem->needIdx);
      if (pTarget == NULL) {
        code = terrno;
        goto cleanup;
      }

      code = setLagLeadOutputFromValue(pCtx, pItem->outputPos, pTarget);
      if (code != TSDB_CODE_SUCCESS) {
        goto cleanup;
      }
    } else {
      pItem->needIdx -= currSize;
      if (NULL == taosArrayPush(pRemain, pItem)) {
        code = terrno;
        goto cleanup;
      }
    }
  }

  taosArrayDestroy(pState->pLeadPending);
  pState->pLeadPending = pRemain;

cleanup:
  if (code != TSDB_CODE_SUCCESS) {
    taosArrayDestroy(pRemain);
  }

  return code;
}

static int32_t refreshLagTailValues(SLagLeadState* pState, SArray* pCurrValues, int64_t offset) {
  int32_t currSize = taosArrayGetSize(pCurrValues);
  if (offset == 0 || currSize <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t oldSize = (pState->pLagTail == NULL) ? 0 : taosArrayGetSize(pState->pLagTail);
  int32_t keep = (int32_t)TMIN(offset, oldSize + currSize);

  SArray* pNewTail = taosArrayInit(TMAX(keep, 1), sizeof(SLagLeadRowValue));
  if (pNewTail == NULL) {
    return terrno;
  }

  int32_t start = oldSize + currSize - keep;
  for (int32_t idx = start; idx < oldSize + currSize; ++idx) {
    SLagLeadRowValue* pSrc = NULL;
    if (idx < oldSize) {
      pSrc = taosArrayGet(pState->pLagTail, idx);
    } else {
      pSrc = taosArrayGet(pCurrValues, idx - oldSize);
    }

    if (pSrc == NULL) {
      cleanupLagLeadRowValueArray(pNewTail);
      return terrno;
    }

    SLagLeadRowValue newVal = {0};
    int32_t          code = cloneLagLeadRowValue(pSrc, &newVal);
    if (code != TSDB_CODE_SUCCESS) {
      cleanupLagLeadRowValueArray(pNewTail);
      return code;
    }

    if (NULL == taosArrayPush(pNewTail, &newVal)) {
      if (newVal.pData != NULL) {
        taosMemoryFree(newVal.pData);
      }
      cleanupLagLeadRowValueArray(pNewTail);
      return terrno;
    }
  }

  if (pState->pLagTail != NULL) {
    cleanupLagLeadRowValueArray(pState->pLagTail);
  }
  pState->pLagTail = pNewTail;
  return TSDB_CODE_SUCCESS;
}

static int64_t getLagLeadOffset(SqlFunctionCtx* pCtx) {
  if (pCtx->numOfParams < 2 || pCtx->param[1].type != FUNC_PARAM_TYPE_VALUE) {
    return 1;
  }

  return pCtx->param[1].param.i;
}

static int32_t lagLeadFunctionByRowImpl(SArray* pCtxArray, bool isLead) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t colNum = pCtxArray->size;
  if (colNum == 0) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t numOfElems = 0;
  SArray* pRows = taosArrayInit_s(sizeof(SFuncInputRow), colNum);
  if (NULL == pRows) {
    return terrno;
  }

  SArray* pValueArrays = taosArrayInit(colNum, sizeof(SArray*));
  if (NULL == pValueArrays) {
    code = terrno;
    goto _exit;
  }

  for (int32_t i = 0; i < colNum; ++i) {
    SArray* pValues = taosArrayInit(32, sizeof(SLagLeadRowValue));
    if (NULL == pValues) {
      code = terrno;
      goto _exit;
    }

    if (NULL == taosArrayPush(pValueArrays, &pValues)) {
      cleanupLagLeadRowValueArray(pValues);
      code = terrno;
      goto _exit;
    }
  }

  for (int32_t i = 0; i < colNum; ++i) {
    SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
    if (NULL == pCtx) {
      code = terrno;
      goto _exit;
    }
    funcInputUpdate(pCtx);
  }

  SqlFunctionCtx* pCtx0 = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, 0);
  SFuncInputRow*  pRow0 = (SFuncInputRow*)taosArrayGet(pRows, 0);
  if (NULL == pCtx0 || NULL == pRow0) {
    code = terrno;
    goto _exit;
  }

  int32_t startOffset = pCtx0->offset;
  bool    result = false;
  while (1) {
    code = funcInputGetNextRow(pCtx0, pRow0, &result);
    if (TSDB_CODE_SUCCESS != code) {
      goto _exit;
    }
    if (!result) {
      break;
    }

    {
      SArray*          pValues0 = *(SArray**)taosArrayGet(pValueArrays, 0);
      SLagLeadRowValue rowValue = {0};
      code = copyLagLeadRowValue(pCtx0, pRow0, &rowValue);
      if (code != TSDB_CODE_SUCCESS) {
        goto _exit;
      }

      if (NULL == taosArrayPush(pValues0, &rowValue)) {
        if (rowValue.pData != NULL) {
          taosMemoryFree(rowValue.pData);
        }
        code = terrno;
        goto _exit;
      }
    }

    for (int32_t i = 1; i < colNum; ++i) {
      SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
      SFuncInputRow*  pRow = (SFuncInputRow*)taosArrayGet(pRows, i);
      if (NULL == pCtx || NULL == pRow) {
        code = terrno;
        goto _exit;
      }

      code = funcInputGetNextRow(pCtx, pRow, &result);
      if (TSDB_CODE_SUCCESS != code) {
        goto _exit;
      }
      if (!result) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        goto _exit;
      }

      SArray*          pValues = *(SArray**)taosArrayGet(pValueArrays, i);
      SLagLeadRowValue rowValue = {0};
      code = copyLagLeadRowValue(pCtx, pRow, &rowValue);
      if (code != TSDB_CODE_SUCCESS) {
        goto _exit;
      }

      if (NULL == taosArrayPush(pValues, &rowValue)) {
        if (rowValue.pData != NULL) {
          taosMemoryFree(rowValue.pData);
        }
        code = terrno;
        goto _exit;
      }
    }

    ++numOfElems;
  }

  for (int32_t i = 0; i < colNum; ++i) {
    SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
    SArray*         pValues = *(SArray**)taosArrayGet(pValueArrays, i);
    if (NULL == pCtx || NULL == pValues) {
      code = terrno;
      goto _exit;
    }

    SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
    SLagLeadState*       pState = GET_ROWCELL_INTERBUF(pResInfo);
    if (pState == NULL) {
      code = terrno;
      goto _exit;
    }

    int64_t offset = getLagLeadOffset(pCtx);
    if (offset < 0) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _exit;
    }

    if (isLead) {
      if (pState->pLeadPending == NULL) {
        pState->pLeadPending = taosArrayInit(8, sizeof(SLeadPendingItem));
        if (pState->pLeadPending == NULL) {
          code = terrno;
          goto _exit;
        }
      }

      code = resolveLeadPendingRows(pCtx, pState, pValues);
      if (code != TSDB_CODE_SUCCESS) {
        goto _exit;
      }
    }

    for (int32_t rowIdx = 0; rowIdx < numOfElems; ++rowIdx) {
      int32_t pos = startOffset + rowIdx;
      SLagLeadRowValue* pCurRowValue = taosArrayGet(pValues, rowIdx);
      if (pCurRowValue == NULL) {
        code = terrno;
        goto _exit;
      }

      if (isLead) {
        int64_t targetIdx = (int64_t)rowIdx + offset;
        if (targetIdx < numOfElems) {
          SLagLeadRowValue* pTargetRowValue = taosArrayGet(pValues, targetIdx);
          if (pTargetRowValue == NULL) {
            code = terrno;
            goto _exit;
          }
          code = setLagLeadOutputFromValue(pCtx, pos, pTargetRowValue);
        } else {
          code = setLagLeadDefaultValue(pCtx, pos);
          if (code == TSDB_CODE_SUCCESS) {
            SLeadPendingItem pending = {.outputPos = pos, .needIdx = targetIdx - numOfElems};
            if (NULL == taosArrayPush(pState->pLeadPending, &pending)) {
              code = terrno;
            }
          }
        }
      } else {
        int64_t targetIdx = (int64_t)rowIdx - offset;
        if (targetIdx >= 0) {
          SLagLeadRowValue* pTargetRowValue = taosArrayGet(pValues, targetIdx);
          if (pTargetRowValue == NULL) {
            code = terrno;
            goto _exit;
          }
          code = setLagLeadOutputFromValue(pCtx, pos, pTargetRowValue);
        } else {
          int32_t tailSize = (pState->pLagTail == NULL) ? 0 : taosArrayGetSize(pState->pLagTail);
          int64_t tailIdx = tailSize + targetIdx;
          if (tailIdx >= 0 && tailIdx < tailSize) {
            SLagLeadRowValue* pTargetRowValue = taosArrayGet(pState->pLagTail, tailIdx);
            if (pTargetRowValue == NULL) {
              code = terrno;
              goto _exit;
            }
            code = setLagLeadOutputFromValue(pCtx, pos, pTargetRowValue);
          } else {
            code = setLagLeadDefaultValue(pCtx, pos);
          }
        }
      }

      if (code != TSDB_CODE_SUCCESS) {
        goto _exit;
      }

      if (pCtx->subsidiaries.num > 0) {
        code = appendSelectivityCols(pCtx, pCurRowValue->block, pCurRowValue->rowIndex, pos);
        if (code != TSDB_CODE_SUCCESS) {
          goto _exit;
        }
      }
    }

    if (!isLead) {
      code = refreshLagTailValues(pState, pValues, offset);
      if (code != TSDB_CODE_SUCCESS) {
        goto _exit;
      }
    }
  }

_exit:
  for (int32_t i = 0; i < colNum; ++i) {
    SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
    if (!pCtx) {
      break;
    }

    if (!code) {
      SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
      pResInfo->numOfRes = numOfElems;
    }
  }

  if (pRows) {
    taosArrayDestroy(pRows);
    pRows = NULL;
  }

  cleanupLagLeadValueArrays(pValueArrays);

  return code;
}

int32_t lagFunctionByRow(SArray* pCtxArray) {
  return lagLeadFunctionByRowImpl(pCtxArray, false);
}

bool getLeadFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SLagLeadState);
  return true;
}

int32_t leadFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResInfo) {
  if (pResInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SLagLeadState* pState = GET_ROWCELL_INTERBUF(pResInfo);
  if (pState != NULL) {
    pState->pLagTail = NULL;
    pState->pLeadPending = NULL;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t leadFunction(SqlFunctionCtx* UNUSED_PARAM(pCtx)) { return TSDB_CODE_SUCCESS; }

int32_t leadFunctionByRow(SArray* pCtxArray) {
  return lagLeadFunctionByRowImpl(pCtxArray, true);
}

void lagLeadFunctionCleanupExt(SqlFunctionCtx* pCtx) {
  if (pCtx == NULL || pCtx->resultInfo == NULL) {
    return;
  }

  SLagLeadState* pState = GET_ROWCELL_INTERBUF(pCtx->resultInfo);
  if (pState == NULL) {
    return;
  }

  if (pState->pLagTail != NULL) {
    cleanupLagLeadRowValueArray(pState->pLagTail);
    pState->pLagTail = NULL;
  }

  if (pState->pLeadPending != NULL) {
    taosArrayDestroy(pState->pLeadPending);
    pState->pLeadPending = NULL;
  }
}

// ---------------------------------------------------------------------------
// TIME_ALIGN optional time-range parameter.
// The 1-parameter form keeps the original unlimited behaviour.  The extended
// form is fill_forward/fill_next(src, ts, spanValue, spanUnit, tzName, orderFlag):
// ts is the time axis column, spanValue+spanUnit the duration, tzName the
// session timezone (calendar units n/y only) and orderFlag bit 0 marks
// monotonic delivery, bit 1 marks descending timestamp order.  In a descending
// stream the host swaps PREV/NEXT before the call, so fill_forward implements
// the time-successor and fill_next the time-predecessor there; the range and
// early-resolution checks follow the delivery direction.
// ---------------------------------------------------------------------------
static int32_t fillSpanSetup(SqlFunctionCtx* pCtx, SFillSpanInfo* pInfo) {
  memset(pInfo, 0, sizeof(*pInfo));

  if (pCtx->numOfParams <= 1) {
    return TSDB_CODE_SUCCESS;
  }
  // The select-clause machinery appends the primary timestamp as an extra
  // trailing argument to indefinite-rows functions, plus the primary key
  // column on composite-key tables.  Those appended arguments are columns, so
  // a source column followed only by column parameters is the legacy form and
  // has no range parameter.
  if (pCtx->param != NULL) {
    bool onlyColumns = true;
    for (int32_t i = 1; i < pCtx->numOfParams; ++i) {
      if (pCtx->param[i].type != FUNC_PARAM_TYPE_COLUMN) {
        onlyColumns = false;
        break;
      }
    }
    if (onlyColumns) {
      return TSDB_CODE_SUCCESS;
    }
  }
  if (pCtx->numOfParams < 6 || pCtx->param == NULL ||
      pCtx->param[2].type != FUNC_PARAM_TYPE_VALUE || pCtx->param[3].type != FUNC_PARAM_TYPE_VALUE ||
      pCtx->param[4].type != FUNC_PARAM_TYPE_VALUE || pCtx->param[5].type != FUNC_PARAM_TYPE_VALUE) {
    return TSDB_CODE_FUNC_FUNTION_PARA_NUM;
  }

  pInfo->range.hasSpan = true;
  pInfo->range.amount = pCtx->param[2].param.i;
  pInfo->range.unit = (int8_t)pCtx->param[3].param.i;
  // Bit 0: monotonic delivery, bit 1: descending timestamp order.
  int8_t orderFlag = (int8_t)pCtx->param[5].param.i;
  pInfo->mono = (orderFlag & 0x1) != 0;
  pInfo->desc = (orderFlag & 0x2) != 0;
  return TSDB_CODE_SUCCESS;
}

// Resolve the precision-dependent parts against the actual time-axis column.
// Called from the process-by-row entry points, after the input block is bound.
static int32_t fillSpanPrepare(SqlFunctionCtx* pCtx, SFillSpanInfo* pInfo) {
  if (!pInfo->range.hasSpan || pInfo->spanReady) {
    return TSDB_CODE_SUCCESS;
  }
  SColumnInfoData* pTsCol = (pCtx->input.pData != NULL) ? pCtx->input.pData[1] : NULL;
  if (pTsCol == NULL || TSDB_DATA_TYPE_TIMESTAMP != pTsCol->info.type) {
    qError("fill function time-range parameter requires a TIMESTAMP column");
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }
  const char* tzName = pCtx->param[4].param.pz == NULL ? NULL : varDataVal(pCtx->param[4].param.pz);
  int32_t     code =
      fillPrevRangeInit(&pInfo->range, true, pInfo->range.amount, pInfo->range.unit, pTsCol->info.precision, tzName);
  if (code == TSDB_CODE_SUCCESS) pInfo->spanReady = true;
  return code;
}

static void fillSpanCleanup(SFillSpanInfo* pInfo) {
  fillPrevRangeDestroy(&pInfo->range);
  pInfo->spanReady = false;
}

// The query follows delivery order, including non-monotonic inputs.
static int32_t fillSpanContains(const SFillSpanInfo* pInfo, int64_t from, int64_t to, bool* contains) {
  int64_t baseTs = pInfo->desc ? to : from;
  int64_t curTs = pInfo->desc ? from : to;
  if (curTs < baseTs) {
    *contains = true;
    return TSDB_CODE_SUCCESS;
  }
  return fillPrevRangeContains(&pInfo->range, baseTs, curTs, contains);
}

static int64_t fillRowTs(SqlFunctionCtx* pCtx, const SFuncInputRow* pRow) {
  SColumnInfoData* pTsCol = (pCtx->input.pData != NULL) ? pCtx->input.pData[1] : NULL;
  if (pTsCol == NULL || pRow->rowIndex < 0) {
    return 0;
  }
  return *(int64_t*)colDataGetData(pTsCol, pRow->rowIndex);
}

bool getFillforwardFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SFillforwardInfo);
  return true;
}

int32_t fillforwardFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResInfo) {
  if (pResInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }
  SFillforwardInfo* pFillforwardInfo = GET_ROWCELL_INTERBUF(pResInfo);
  int32_t code = fillSpanSetup(pCtx, &pFillforwardInfo->span);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t fillforwardFunction(SqlFunctionCtx* pCtx) { return TSDB_CODE_SUCCESS; }

int32_t fillforwardFunctionByRow(SArray* pCtxArray) {
  int32_t code = TSDB_CODE_SUCCESS;
  int     fillforwardColNum = pCtxArray->size;
  if (fillforwardColNum == 0) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t numOfElems = 0;

  SArray* pRows = taosArrayInit_s(sizeof(SFuncInputRow), fillforwardColNum);
  if (NULL == pRows) {
    return terrno;
  }

  for (int i = 0; i < fillforwardColNum; ++i) {
    SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
    if (NULL == pCtx) {
      code = terrno;
      goto _exit;
    }
    funcInputUpdate(pCtx);
  }

  SqlFunctionCtx* pCtx0 = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, 0);
  SFuncInputRow*  pRow0 = (SFuncInputRow*)taosArrayGet(pRows, 0);
  if (NULL == pCtx0 || NULL == pRow0) {
    code = terrno;
    goto _exit;
  }
  int32_t startOffset = pCtx0->offset;
  bool    result = false;
  while (1) {
    code = funcInputGetNextRow(pCtx0, pRow0, &result);
    if (TSDB_CODE_SUCCESS != code) {
      goto _exit;
    }
    if (!result) {
      break;
    }

    for (int i = 1; i < fillforwardColNum; ++i) {
      SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
      SFuncInputRow*  pRow = (SFuncInputRow*)taosArrayGet(pRows, i);
      if (NULL == pCtx || NULL == pRow) {
        code = terrno;
        goto _exit;
      }
      code = funcInputGetNextRow(pCtx, pRow, &result);
      if (TSDB_CODE_SUCCESS != code) {
        goto _exit;
      }
      if (!result) {
        // rows are not equal
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        goto _exit;
      }
    }

    int32_t pos = startOffset + numOfElems;

    for (int i = 0; i < fillforwardColNum; ++i) {
      SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
      SFuncInputRow*  pRow = (SFuncInputRow*)taosArrayGet(pRows, i);
      if (NULL == pCtx || NULL == pRow) {
        code = terrno;
        goto _exit;
      }

      SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
      SFillforwardInfo*    pFillforwardInfo = GET_ROWCELL_INTERBUF(pResInfo);
      code = fillSpanPrepare(pCtx, &pFillforwardInfo->span);
      if (code != TSDB_CODE_SUCCESS) {
        goto _exit;
      }
      bool    srcNull = colDataIsNull_s(pCtx->input.pData[0], pCtx->rowIter.rowIndex - 1);
      int64_t rowTs = pFillforwardInfo->span.range.hasSpan ? fillRowTs(pCtx, pRow) : 0;

      if (!srcNull) {
        const SColumnInfo* pCol = &pCtx->input.pData[0]->info;
        SDataType type = {.type = pCol->type, .precision = pCol->precision, .scale = pCol->scale, .bytes = pCol->bytes};
        code = fillPrevValueSet(&pFillforwardInfo->value, &type, pRow->pData, rowTs);
        if (code == TSDB_CODE_QRY_NOT_ENOUGH_BUFFER) {
          code = getFuncInputBufferError(pCtx, calcStrBytesByType(type.type, pRow->pData), 0);
        }
        if (code != TSDB_CODE_SUCCESS) goto _exit;
      }

      bool valid = pFillforwardInfo->value.nonnull;
      if (valid && pFillforwardInfo->span.range.hasSpan) {
        int64_t sourceTs = pFillforwardInfo->value.sourceTs;
        code = fillSpanContains(&pFillforwardInfo->span, sourceTs, rowTs, &valid);
        if (code) goto _exit;
      }
      SColumnInfoData* output = (SColumnInfoData*)pCtx->pOutput;
      if (output == NULL) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        goto _exit;
      }
      code = fillPrevValueWrite(&pFillforwardInfo->value, valid, output, pos);
      if (code == TSDB_CODE_SUCCESS && pCtx->subsidiaries.num > 0) {
        code = appendSelectivityCols(pCtx, pRow->block, pRow->rowIndex, pos);
      }
      if (code) {
        goto _exit;
      }
    }

    ++numOfElems;
  }

_exit:
  for (int i = 0; i < fillforwardColNum; ++i) {
    SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
    if (!pCtx) {
      break;
    }
    if (!code) {
      SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
      pResInfo->numOfRes = numOfElems;
    }
  }

  if (pRows) {
    taosArrayDestroy(pRows);
    pRows = NULL;
  }
  return code;
}

void fillforwardFunctionCleanupExt(SqlFunctionCtx* pCtx) {
  if (pCtx == NULL || pCtx->resultInfo == NULL) {
    return;
  }

  SFillforwardInfo* pInfo = GET_ROWCELL_INTERBUF(pCtx->resultInfo);
  if (pInfo == NULL) {
    return;
  }

  fillPrevValueReset(&pInfo->value);
  fillSpanCleanup(&pInfo->span);
}

bool getFillnextFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SFillNextInfo);
  return true;
}

int32_t fillnextFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResInfo) {
  if (pResInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }
  SFillNextInfo* pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  pInfo->pPending = NULL;
  pInfo->pendingHead = 0;
  int32_t code = fillSpanSetup(pCtx, &pInfo->span);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t fillnextFunction(SqlFunctionCtx* UNUSED_PARAM(pCtx)) { return TSDB_CODE_SUCCESS; }

void fillnextFunctionCleanupExt(SqlFunctionCtx* pCtx) {
  if (pCtx == NULL || pCtx->resultInfo == NULL) {
    return;
  }
  SFillNextInfo* pInfo = GET_ROWCELL_INTERBUF(pCtx->resultInfo);
  if (pInfo == NULL) {
    return;
  }
  if (pInfo->pPending != NULL) {
    taosArrayDestroy(pInfo->pPending);
    pInfo->pPending = NULL;
  }
  pInfo->pendingHead = 0;
  fillSpanCleanup(&pInfo->span);
}

bool fillnextHasPending(SqlFunctionCtx* pCtx) {
  if (pCtx == NULL || pCtx->resultInfo == NULL) {
    return false;
  }
  SFillNextInfo* pInfo = GET_ROWCELL_INTERBUF(pCtx->resultInfo);
  return pInfo != NULL && pInfo->pPending != NULL &&
         taosArrayGetSize(pInfo->pPending) > pInfo->pendingHead;
}

static int32_t fillNextWriteValue(SqlFunctionCtx* pCtx, const char* pData, int32_t pos) {
  SColumnInfoData* pOutput = (SColumnInfoData*)pCtx->pOutput;
  if (pOutput == NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (pData == NULL) {
    colDataSetNULL(pOutput, pos);
    return TSDB_CODE_SUCCESS;
  }
  return colDataSetVal(pOutput, pos, pData, false);
}

int32_t fillForwardSeed(SqlFunctionCtx* ctx, const SDataType* type, const char* data, int64_t ts) {
  TAOS_CHECK_RETURN(fillforwardFunctionSetup(ctx, ctx->resultInfo));
  SFillforwardInfo* info = GET_ROWCELL_INTERBUF(ctx->resultInfo);
  return fillPrevValueSet(&info->value, type, data, ts);
}

int32_t fillNextResolveSeed(SqlFunctionCtx* ctx, SColumnInfoData* output, const char* data, int64_t ts) {
  SFillNextInfo* info = GET_ROWCELL_INTERBUF(ctx->resultInfo);
  for (int32_t k = info->pendingHead; k < taosArrayGetSize(info->pPending); ++k) {
    SFillNextPending* pending = taosArrayGet(info->pPending, k);
    bool valid = false;
    TAOS_CHECK_RETURN(fillSpanContains(&info->span, pending->rowTs, info->span.range.hasSpan ? ts : 0, &valid));
    if (valid) TAOS_CHECK_RETURN(colDataSetVal(output, pending->pos, data, false));
  }
  taosArrayClear(info->pPending);
  info->pendingHead = 0;
  return TSDB_CODE_SUCCESS;
}

// NEXT is a forward-looking fill: a row whose source is NULL is written as a
// temporary NULL and its output position is queued in pPending.  The first
// non-NULL value seen later (in this or a later input block) fills every queued
// position.  The host result block retains earlier rows, so positions stay
// valid across input blocks (the same contract as LEAD's deferred output).
int32_t fillnextFunctionByRow(SArray* pCtxArray) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t colNum = taosArrayGetSize(pCtxArray);
  if (colNum == 0) {
    return TSDB_CODE_SUCCESS;
  }

  SArray* pRows = taosArrayInit_s(sizeof(SFuncInputRow), colNum);
  if (NULL == pRows) {
    return terrno;
  }

  for (int32_t i = 0; i < colNum; ++i) {
    SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
    if (NULL == pCtx) {
      code = terrno;
      goto _exit;
    }
    funcInputUpdate(pCtx);
  }

  SqlFunctionCtx* pCtx0 = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, 0);
  SFuncInputRow*  pRow0 = (SFuncInputRow*)taosArrayGet(pRows, 0);
  if (NULL == pCtx0 || NULL == pRow0) {
    code = terrno;
    goto _exit;
  }

  int32_t startOffset = pCtx0->offset;
  int32_t numOfElems = 0;
  bool    result = false;
  while (1) {
    code = funcInputGetNextRow(pCtx0, pRow0, &result);
    if (TSDB_CODE_SUCCESS != code) {
      goto _exit;
    }
    if (!result) {
      break;
    }

    for (int32_t i = 1; i < colNum; ++i) {
      SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
      SFuncInputRow*  pRow = (SFuncInputRow*)taosArrayGet(pRows, i);
      if (NULL == pCtx || NULL == pRow) {
        code = terrno;
        goto _exit;
      }
      code = funcInputGetNextRow(pCtx, pRow, &result);
      if (TSDB_CODE_SUCCESS != code) {
        goto _exit;
      }
      if (!result) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        goto _exit;
      }
    }

    int32_t pos = startOffset + numOfElems;
    for (int32_t i = 0; i < colNum; ++i) {
      SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
      SFuncInputRow*  pRow = (SFuncInputRow*)taosArrayGet(pRows, i);
      if (NULL == pCtx || NULL == pRow) {
        code = terrno;
        goto _exit;
      }

      SFillNextInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
      if (NULL == pInfo) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        goto _exit;
      }
      code = fillSpanPrepare(pCtx, &pInfo->span);
      if (TSDB_CODE_SUCCESS != code) {
        goto _exit;
      }

      bool    isNull = colDataIsNull_s(pCtx->input.pData[0], pCtx->rowIter.rowIndex - 1);
      int64_t rowTs = pInfo->span.range.hasSpan ? fillRowTs(pCtx, pRow) : 0;

      // Descending calendar ends can reverse at month ends or clock changes. Only the elapsed-time
      // upper bound proves a pending row unreachable for every source still to come.
      if (pInfo->span.range.hasSpan && pInfo->span.mono && pInfo->pPending != NULL) {
        int32_t nPending = taosArrayGetSize(pInfo->pPending);
        while (pInfo->pendingHead < nPending) {
          SFillNextPending* pPending = (SFillNextPending*)taosArrayGet(pInfo->pPending, pInfo->pendingHead);
          if (pPending == NULL) break;
          bool reachable;
          if (pInfo->span.desc) {
            reachable =
                rowTs >= pPending->rowTs || (uint64_t)pPending->rowTs - (uint64_t)rowTs <= pInfo->span.range.ticks;
          } else {
            code = fillSpanContains(&pInfo->span, pPending->rowTs, rowTs, &reachable);
            if (code) goto _exit;
          }
          if (reachable) break;
          ++pInfo->pendingHead;
        }
        // Compact amortized-linearly even when the live suffix never becomes empty.
        if (pInfo->pendingHead > 0 && pInfo->pendingHead >= nPending - pInfo->pendingHead) {
          taosArrayPopFrontBatch(pInfo->pPending, pInfo->pendingHead);
          pInfo->pendingHead = 0;
        }
      }

      if (!isNull) {
        if (pInfo->pPending != NULL) {
          int32_t nPending = taosArrayGetSize(pInfo->pPending);
          for (int32_t k = pInfo->pendingHead; k < nPending; ++k) {
            SFillNextPending* pPending = (SFillNextPending*)taosArrayGet(pInfo->pPending, k);
            if (pPending == NULL) {
              code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
              goto _exit;
            }
            // Out-of-range rows stay NULL; a later candidate must not replace
            // them.  Descending streams fill a time-predecessor: the arriving
            // value is the smaller timestamp and the pending row the larger.
            bool inRange;
            code = fillSpanContains(&pInfo->span, pPending->rowTs, rowTs, &inRange);
            if (code) goto _exit;
            if (!inRange) continue;
            code = fillNextWriteValue(pCtx, pRow->pData, pPending->pos);
            if (TSDB_CODE_SUCCESS != code) {
              goto _exit;
            }
          }
          taosArrayClear(pInfo->pPending);
          pInfo->pendingHead = 0;
        }
        code = fillNextWriteValue(pCtx, pRow->pData, pos);
        if (TSDB_CODE_SUCCESS != code) {
          goto _exit;
        }
      } else {
        code = fillNextWriteValue(pCtx, NULL, pos);
        if (TSDB_CODE_SUCCESS != code) {
          goto _exit;
        }
        if (pInfo->pPending == NULL) {
          pInfo->pPending = taosArrayInit(4, sizeof(SFillNextPending));
          if (NULL == pInfo->pPending) {
            code = terrno;
            goto _exit;
          }
        }
        SFillNextPending pending = {.pos = pos, .rowTs = rowTs};
        if (NULL == taosArrayPush(pInfo->pPending, &pending)) {
          code = terrno;
          goto _exit;
        }
      }

      // Keep the implicit-timestamp output (the '_select_value' subsidiary) in
      // sync for every row.  Pending rows keep the timestamp written on their
      // first pass; resolving them later only fills the value.
      if (pCtx->subsidiaries.num > 0) {
        code = appendSelectivityCols(pCtx, pRow->block, pRow->rowIndex, pos);
        if (TSDB_CODE_SUCCESS != code) {
          goto _exit;
        }
      }
    }

    ++numOfElems;
  }

_exit:
  for (int32_t i = 0; i < colNum; ++i) {
    SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
    if (!pCtx) {
      break;
    }
    if (!code) {
      pCtx->resultInfo->numOfRes = numOfElems;
    }
  }

  if (pRows) {
    taosArrayDestroy(pRows);
    pRows = NULL;
  }
  return code;
}

// ---------------------------------------------------------------------------
// TIME_ALIGN LINEAR interpolation.
// Argument layout is fixed: fill_linear(src, ts, spanValue, spanUnit, tzName,
// orderFlag).  spanUnit == 0 means no duration limit; the timestamp argument
// is always present as the interpolation axis.  The function keeps the last
// non-NULL endpoint and queues NULL output positions between two endpoints.
// A new non-NULL endpoint interpolates the queued rows whose timestamps lie
// strictly inside (t1, t2) and satisfy both duration bounds (predecessor from
// t1, successor from the row timestamp).  Rows outside the interval or range
// stay NULL and are dropped from the queue; queued rows without a following
// endpoint stay NULL when the host publishes the held block.
// ---------------------------------------------------------------------------
static bool fillLinearTypeSupported(int8_t type) {
  switch (type) {
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_UBIGINT:
    case TSDB_DATA_TYPE_FLOAT:
    case TSDB_DATA_TYPE_DOUBLE:
    case TSDB_DATA_TYPE_DECIMAL:
    case TSDB_DATA_TYPE_DECIMAL64:
    case TSDB_DATA_TYPE_TIMESTAMP:
      return true;
    default:
      return false;
  }
}

static int32_t fillLinearSpanSetup(SqlFunctionCtx* pCtx, SFillSpanInfo* pInfo) {
  memset(pInfo, 0, sizeof(*pInfo));
  if (pCtx->param == NULL || pCtx->numOfParams < 6 ||
      pCtx->param[1].type != FUNC_PARAM_TYPE_COLUMN || pCtx->param[2].type != FUNC_PARAM_TYPE_VALUE ||
      pCtx->param[3].type != FUNC_PARAM_TYPE_VALUE || pCtx->param[4].type != FUNC_PARAM_TYPE_VALUE ||
      pCtx->param[5].type != FUNC_PARAM_TYPE_VALUE) {
    return TSDB_CODE_FUNC_FUNTION_PARA_NUM;
  }
  int8_t orderFlag = (int8_t)pCtx->param[5].param.i;
  pInfo->mono = (orderFlag & 0x1) != 0;
  pInfo->desc = (orderFlag & 0x2) != 0;
  int8_t unit = (int8_t)pCtx->param[3].param.i;
  if (unit != 0) {
    pInfo->range.hasSpan = true;
    pInfo->range.amount = pCtx->param[2].param.i;
    pInfo->range.unit = unit;
  }
  return TSDB_CODE_SUCCESS;
}

typedef union SFillLinearOutBuf {
  Decimal128 d128;
  Decimal64  d64;
  double     d;
  int64_t    i64[4];
  char       bytes[32];
} SFillLinearOutBuf;

static Int256 fillLinearInt256FromUint64(uint64_t v) {
  UInt128 lo;
  makeUInt128(&lo, 0, v);
  return makeInt256(int128Zero, lo);
}

static Int256 fillLinearInt256FromInt64(int64_t v) {
  if (v >= 0) {
    return fillLinearInt256FromUint64((uint64_t)v);
  }
  Int256 pos = fillLinearInt256FromUint64((uint64_t)(-(v + 1)) + 1);
  return int256Negate(&pos);
}

static Int256 fillLinearInt256FromDecimal64Data(const char* data) {
  Decimal64 dec;
  memcpy(&dec, data, sizeof(dec));
  return fillLinearInt256FromInt64(DECIMAL64_GET_VALUE(&dec));
}

static Int256 fillLinearInt256FromDecimal128Data(const char* data) {
  Decimal128 dec;
  memcpy(&dec, data, sizeof(dec));
  uint64_t low = DECIMAL128_LOW_WORD(&dec);
  uint64_t high = (uint64_t)DECIMAL128_HIGH_WORD(&dec);
  bool     negative = (high & (UINT64_C(1) << 63)) != 0;
  if (negative) {
    uint64_t negLow = ~low + 1;
    uint64_t negHigh = ~high;
    if (negLow == 0) negHigh += 1;
    low = negLow;
    high = negHigh;
  }
  UInt128 mag;
  makeUInt128(&mag, high, low);
  Int256 res = makeInt256(int128Zero, mag);
  if (negative) res = int256Negate(&res);
  return res;
}

static bool fillLinearReadIntegerEndpoint(const char* data, int8_t type, Int256* out) {
  switch (type) {
    case TSDB_DATA_TYPE_TINYINT:
      *out = fillLinearInt256FromInt64(GET_INT8_VAL(data));
      return true;
    case TSDB_DATA_TYPE_UTINYINT:
      *out = fillLinearInt256FromUint64(GET_UINT8_VAL(data));
      return true;
    case TSDB_DATA_TYPE_SMALLINT:
      *out = fillLinearInt256FromInt64(GET_INT16_VAL(data));
      return true;
    case TSDB_DATA_TYPE_USMALLINT:
      *out = fillLinearInt256FromUint64(GET_UINT16_VAL(data));
      return true;
    case TSDB_DATA_TYPE_INT:
      *out = fillLinearInt256FromInt64(GET_INT32_VAL(data));
      return true;
    case TSDB_DATA_TYPE_UINT:
      *out = fillLinearInt256FromUint64(GET_UINT32_VAL(data));
      return true;
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
      *out = fillLinearInt256FromInt64(GET_INT64_VAL(data));
      return true;
    case TSDB_DATA_TYPE_UBIGINT:
      *out = fillLinearInt256FromUint64(GET_UINT64_VAL(data));
      return true;
    case TSDB_DATA_TYPE_DECIMAL64:
      *out = fillLinearInt256FromDecimal64Data(data);
      return true;
    case TSDB_DATA_TYPE_DECIMAL:
      *out = fillLinearInt256FromDecimal128Data(data);
      return true;
    default:
      return false;
  }
}

static bool fillLinearInt256ToInt64(const Int256* v, int64_t* out) {
  Int256 minV = fillLinearInt256FromInt64(INT64_MIN);
  Int256 maxV = fillLinearInt256FromInt64(INT64_MAX);
  if (int256Lt(v, &minV) || int256Gt(v, &maxV)) return false;
  UInt128 lo = int256Lo(v);
  *out = (int64_t)uInt128Lo(&lo);
  return true;
}

static bool fillLinearInt256ToUint64(const Int256* v, uint64_t* out) {
  if (int256Lt(v, &int256Zero)) return false;
  Int256 maxV = fillLinearInt256FromUint64(UINT64_MAX);
  if (int256Gt(v, &maxV)) return false;
  UInt128 lo = int256Lo(v);
  *out = uInt128Lo(&lo);
  return true;
}

static bool fillLinearInt256ToDecimal128(const Int256* v, Decimal128* out) {
  bool   negative = int256Lt(v, &int256Zero);
  Int256 mag = negative ? int256Abs(v) : *v;
  Int128 hiPart = int256Hi(&mag);
  UInt128 loPart = int256Lo(&mag);
  if (!int128Eq(&hiPart, &int128Zero)) return false;
  uint64_t hi64 = uInt128Hi(&loPart);
  uint64_t lo64 = uInt128Lo(&loPart);
  uint64_t limit = negative ? (UINT64_C(1) << 63) : (uint64_t)INT64_MAX;
  if (hi64 > limit) return false;
  if (negative && hi64 == (UINT64_C(1) << 63) && lo64 != 0) return false;
  if (negative) {
    uint64_t negLo = (uint64_t)(0 - lo64);
    uint64_t negHi = (uint64_t)(0 - hi64 - (lo64 != 0 ? 1 : 0));
    makeDecimal128(out, (int64_t)negHi, negLo);
  } else {
    makeDecimal128(out, (int64_t)hi64, lo64);
  }
  return true;
}

static int32_t fillLinearWriteIntegerEndpoint(const Int256* v, int8_t type, SFillLinearOutBuf* out) {
  switch (type) {
    case TSDB_DATA_TYPE_TINYINT: {
      int64_t x = 0;
      if (!fillLinearInt256ToInt64(v, &x) || x < INT8_MIN || x > INT8_MAX) return TSDB_CODE_OUT_OF_RANGE;
      *(int8_t*)out->bytes = (int8_t)x;
      break;
    }
    case TSDB_DATA_TYPE_UTINYINT: {
      uint64_t x = 0;
      if (!fillLinearInt256ToUint64(v, &x) || x > UINT8_MAX) return TSDB_CODE_OUT_OF_RANGE;
      *(uint8_t*)out->bytes = (uint8_t)x;
      break;
    }
    case TSDB_DATA_TYPE_SMALLINT: {
      int64_t x = 0;
      if (!fillLinearInt256ToInt64(v, &x) || x < INT16_MIN || x > INT16_MAX) return TSDB_CODE_OUT_OF_RANGE;
      *(int16_t*)out->bytes = (int16_t)x;
      break;
    }
    case TSDB_DATA_TYPE_USMALLINT: {
      uint64_t x = 0;
      if (!fillLinearInt256ToUint64(v, &x) || x > UINT16_MAX) return TSDB_CODE_OUT_OF_RANGE;
      *(uint16_t*)out->bytes = (uint16_t)x;
      break;
    }
    case TSDB_DATA_TYPE_INT: {
      int64_t x = 0;
      if (!fillLinearInt256ToInt64(v, &x) || x < INT32_MIN || x > INT32_MAX) return TSDB_CODE_OUT_OF_RANGE;
      *(int32_t*)out->bytes = (int32_t)x;
      break;
    }
    case TSDB_DATA_TYPE_UINT: {
      uint64_t x = 0;
      if (!fillLinearInt256ToUint64(v, &x) || x > UINT32_MAX) return TSDB_CODE_OUT_OF_RANGE;
      *(uint32_t*)out->bytes = (uint32_t)x;
      break;
    }
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP: {
      int64_t x = 0;
      if (!fillLinearInt256ToInt64(v, &x)) return TSDB_CODE_OUT_OF_RANGE;
      *(int64_t*)out->bytes = x;
      break;
    }
    case TSDB_DATA_TYPE_UBIGINT: {
      uint64_t x = 0;
      if (!fillLinearInt256ToUint64(v, &x)) return TSDB_CODE_OUT_OF_RANGE;
      *(uint64_t*)out->bytes = x;
      break;
    }
    case TSDB_DATA_TYPE_DECIMAL64: {
      int64_t x = 0;
      if (!fillLinearInt256ToInt64(v, &x)) return TSDB_CODE_DECIMAL_OVERFLOW;
      DECIMAL64_SET_VALUE(&out->d64, x);
      break;
    }
    case TSDB_DATA_TYPE_DECIMAL: {
      Decimal128 dec;
      if (!fillLinearInt256ToDecimal128(v, &dec)) return TSDB_CODE_DECIMAL_OVERFLOW;
      out->d128 = dec;
      break;
    }
    default:
      return TSDB_CODE_OPS_NOT_SUPPORT;
  }
  return TSDB_CODE_SUCCESS;
}

static void fillLinearInterpolateInteger(const Int256* v1, const Int256* v2, uint64_t dt, uint64_t span,
                                         bool roundHalfAway, Int256* out) {
  if (int256Eq(v1, v2)) {
    *out = *v1;
    return;
  }
  Int256 span256 = fillLinearInt256FromUint64(span);
  Int256 dt256 = fillLinearInt256FromUint64(dt);
  Int256 base = int256Multiply(v1, &span256);
  Int256 delta = int256Subtract(v2, v1);
  Int256 step = int256Multiply(&delta, &dt256);
  Int256 num = int256Add(&base, &step);
  Int256 q = int256Divide(&num, &span256);
  if (roundHalfAway) {
    Int256 rem = int256Mod(&num, &span256);
    if (!int256Eq(&rem, &int256Zero)) {
      Int256 absRem = int256Abs(&rem);
      Int256 twice = int256Multiply(&absRem, &int256Two);
      if (!int256Lt(&twice, &span256)) {
        Int256 one = int256Lt(&num, &int256Zero) ? int256Negate(&int256One) : int256One;
        q = int256Add(&q, &one);
      }
    }
  }
  *out = q;
}

static double fillLinearInterpolateDouble(double v1, double v2, uint64_t dt, uint64_t span) {
  double frac = (double)dt / (double)span;
  if ((v1 < 0.0 && v2 > 0.0) || (v1 > 0.0 && v2 < 0.0)) {
    // Opposite-sign endpoints can overflow v2 - v1 for finite doubles close
    // to DBL_MAX; weighted terms stay bounded by DBL_MAX and cancel safely.
    double w1 = (double)(span - dt) / (double)span;
    return v1 * w1 + v2 * frac;
  }
  return v1 + (v2 - v1) * frac;
}

static int32_t fillLinearInterpolateValue(const SFillLinearAlignInfo* pInfo, const char* v1Data, int64_t v1Ts,
                                          const char* v2Data, int64_t v2Ts, int64_t targetTs,
                                          const SDataType* type, bool* filled, SFillLinearOutBuf* out) {
  *filled = false;
  int64_t     t1 = v1Ts;
  int64_t     t2 = v2Ts;
  const char* d1 = v1Data;
  const char* d2 = v2Data;
  if (t1 > t2) {
    int64_t     tmpTs = t1;
    const char* tmpData = d1;
    t1 = t2;
    t2 = tmpTs;
    d1 = d2;
    d2 = tmpData;
  }
  if (!(t1 < targetTs && targetTs < t2)) return TSDB_CODE_SUCCESS;
  if (pInfo->span.range.hasSpan) {
    bool ok = false;
    TAOS_CHECK_RETURN(fillPrevRangeContains(&pInfo->span.range, t1, targetTs, &ok));
    if (!ok) return TSDB_CODE_SUCCESS;
    ok = false;
    TAOS_CHECK_RETURN(fillPrevRangeContains(&pInfo->span.range, targetTs, t2, &ok));
    if (!ok) return TSDB_CODE_SUCCESS;
  }
  uint64_t span = (uint64_t)t2 - (uint64_t)t1;
  uint64_t dt = (uint64_t)targetTs - (uint64_t)t1;

  if (type->type == TSDB_DATA_TYPE_FLOAT || type->type == TSDB_DATA_TYPE_DOUBLE) {
    STypeMod typeMod = typeGetTypeMod(type->type, type->precision, type->scale, type->bytes);
    double   v1 = 0;
    double   v2 = 0;
    GET_TYPED_DATA(v1, double, type->type, d1, typeMod);
    GET_TYPED_DATA(v2, double, type->type, d2, typeMod);
    double r = fillLinearInterpolateDouble(v1, v2, dt, span);
    if (isinf(r) || isnan(r)) {
      // Non-finite endpoints or results are published as NULL rather than
      // propagating inf/nan into the aligned result.
      return TSDB_CODE_SUCCESS;
    }
    SET_TYPED_DATA(out->bytes, type->type, r);
    *filled = true;
    return TSDB_CODE_SUCCESS;
  }

  Int256 v1;
  Int256 v2;
  if (!fillLinearReadIntegerEndpoint(d1, type->type, &v1) ||
      !fillLinearReadIntegerEndpoint(d2, type->type, &v2)) {
    return TSDB_CODE_OPS_NOT_SUPPORT;
  }
  Int256  r;
  bool    roundHalfAway = (type->type == TSDB_DATA_TYPE_DECIMAL || type->type == TSDB_DATA_TYPE_DECIMAL64);
  fillLinearInterpolateInteger(&v1, &v2, dt, span, roundHalfAway, &r);
  int32_t code = fillLinearWriteIntegerEndpoint(&r, type->type, out);
  if (code != TSDB_CODE_SUCCESS) return code;
  *filled = true;
  return TSDB_CODE_SUCCESS;
}

static int32_t fillLinearResolvePending(const SFillLinearAlignInfo* pInfo, SColumnInfoData* output, const char* v2Data,
                                        int64_t v2Ts, const SDataType* type) {
  if (pInfo->pPending == NULL) return TSDB_CODE_SUCCESS;
  int32_t nPending = taosArrayGetSize(pInfo->pPending);
  if (pInfo->anchor.nonnull && nPending > 0) {
    const char* anchorData = IS_VAR_DATA_TYPE(pInfo->anchor.type.type) ? pInfo->anchor.data
                                                                      : (const char*)pInfo->anchor.fixed;
    for (int32_t k = 0; k < nPending; ++k) {
      const SFillNextPending* pPending = taosArrayGet(pInfo->pPending, k);
      if (pPending == NULL) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      SFillLinearOutBuf out;
      bool              filled = false;
      int32_t           stepCode = fillLinearInterpolateValue(pInfo, anchorData, pInfo->anchor.sourceTs, v2Data, v2Ts,
                                                              pPending->rowTs, type, &filled, &out);
      if (stepCode != TSDB_CODE_SUCCESS) {
        qError("fill_linear interpolation failed: code:0x%x type:%d anchorTs:%" PRId64 " v2Ts:%" PRId64
               " targetTs:%" PRId64, (uint32_t)stepCode, (int32_t)type->type, pInfo->anchor.sourceTs, v2Ts,
               pPending->rowTs);
        return stepCode;
      }
      if (!filled) continue;
      stepCode = colDataSetVal(output, pPending->pos, out.bytes, false);
      if (stepCode != TSDB_CODE_SUCCESS) {
        qError("fill_linear write pending failed: code:0x%x type:%d pos:%d", (uint32_t)stepCode, (int32_t)type->type,
               pPending->pos);
        return stepCode;
      }
    }
  }
  taosArrayClear(pInfo->pPending);
  return TSDB_CODE_SUCCESS;
}

bool getFilllinearFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SFillLinearAlignInfo);
  return true;
}

int32_t filllinearFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResInfo) {
  if (pResInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }
  SFillLinearAlignInfo* pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  pInfo->anchor = (SFillPrevValue){0};
  pInfo->pPending = NULL;
  return fillLinearSpanSetup(pCtx, &pInfo->span);
}

int32_t filllinearFunction(SqlFunctionCtx* UNUSED_PARAM(pCtx)) { return TSDB_CODE_SUCCESS; }

void filllinearFunctionCleanupExt(SqlFunctionCtx* pCtx) {
  if (pCtx == NULL || pCtx->resultInfo == NULL) return;
  SFillLinearAlignInfo* pInfo = GET_ROWCELL_INTERBUF(pCtx->resultInfo);
  if (pInfo == NULL) return;
  fillPrevValueReset(&pInfo->anchor);
  if (pInfo->pPending != NULL) {
    taosArrayDestroy(pInfo->pPending);
    pInfo->pPending = NULL;
  }
  fillSpanCleanup(&pInfo->span);
}

bool filllinearHasPending(SqlFunctionCtx* pCtx) {
  if (pCtx == NULL || pCtx->resultInfo == NULL) return false;
  SFillLinearAlignInfo* pInfo = GET_ROWCELL_INTERBUF(pCtx->resultInfo);
  return pInfo != NULL && pInfo->pPending != NULL && taosArrayGetSize(pInfo->pPending) > 0;
}

int32_t fillLinearSeed(SqlFunctionCtx* ctx, const SDataType* type, const char* data, int64_t ts) {
  TAOS_CHECK_RETURN(filllinearFunctionSetup(ctx, ctx->resultInfo));
  if (!fillLinearTypeSupported(type->type)) return TSDB_CODE_SUCCESS;
  SFillLinearAlignInfo* pInfo = GET_ROWCELL_INTERBUF(ctx->resultInfo);
  int32_t code = fillPrevValueSet(&pInfo->anchor, type, data, ts);
  if (code == TSDB_CODE_QRY_NOT_ENOUGH_BUFFER) {
    code = getFuncInputBufferError(ctx, calcStrBytesByType(type->type, (char*)data), 0);
  }
  return code;
}

int32_t fillLinearResolveSeed(SqlFunctionCtx* ctx, SColumnInfoData* output, const char* data, int64_t ts) {
  if (ctx == NULL || ctx->resultInfo == NULL) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  if (!ctx->resultInfo->initialized) {
    TAOS_CHECK_RETURN(filllinearFunctionSetup(ctx, ctx->resultInfo));
  }
  SFillLinearAlignInfo* pInfo = GET_ROWCELL_INTERBUF(ctx->resultInfo);
  if (!pInfo->anchor.nonnull || !fillLinearTypeSupported(pInfo->anchor.type.type)) {
    if (pInfo->pPending != NULL) taosArrayClear(pInfo->pPending);
    return TSDB_CODE_SUCCESS;
  }
  return fillLinearResolvePending(pInfo, output, data, ts, &pInfo->anchor.type);
}

int32_t filllinearFunctionByRow(SArray* pCtxArray) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t colNum = taosArrayGetSize(pCtxArray);
  if (colNum == 0) {
    return TSDB_CODE_SUCCESS;
  }

  SArray* pRows = taosArrayInit_s(sizeof(SFuncInputRow), colNum);
  if (NULL == pRows) {
    return terrno;
  }

  for (int32_t i = 0; i < colNum; ++i) {
    SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
    if (NULL == pCtx) {
      code = terrno;
      goto _exit;
    }
    funcInputUpdate(pCtx);
  }

  SqlFunctionCtx* pCtx0 = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, 0);
  SFuncInputRow*  pRow0 = (SFuncInputRow*)taosArrayGet(pRows, 0);
  if (NULL == pCtx0 || NULL == pRow0) {
    code = terrno;
    goto _exit;
  }

  int32_t startOffset = pCtx0->offset;
  int32_t numOfElems = 0;
  bool    result = false;
  while (1) {
    code = funcInputGetNextRow(pCtx0, pRow0, &result);
    if (TSDB_CODE_SUCCESS != code) {
      goto _exit;
    }
    if (!result) {
      break;
    }

    for (int32_t i = 1; i < colNum; ++i) {
      SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
      SFuncInputRow*  pRow = (SFuncInputRow*)taosArrayGet(pRows, i);
      if (NULL == pCtx || NULL == pRow) {
        code = terrno;
        goto _exit;
      }
      code = funcInputGetNextRow(pCtx, pRow, &result);
      if (TSDB_CODE_SUCCESS != code) {
        goto _exit;
      }
      if (!result) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        goto _exit;
      }
    }

    int32_t pos = startOffset + numOfElems;
    for (int32_t i = 0; i < colNum; ++i) {
      SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
      SFuncInputRow*  pRow = (SFuncInputRow*)taosArrayGet(pRows, i);
      if (NULL == pCtx || NULL == pRow) {
        code = terrno;
        goto _exit;
      }

      SFillLinearAlignInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
      if (NULL == pInfo) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        goto _exit;
      }
      code = fillSpanPrepare(pCtx, &pInfo->span);
      if (TSDB_CODE_SUCCESS != code) {
        goto _exit;
      }

      if (pCtx->input.pData == NULL || pCtx->input.pData[0] == NULL || pCtx->input.pData[1] == NULL ||
          pCtx->input.pData[1]->info.type != TSDB_DATA_TYPE_TIMESTAMP) {
        qError("fill_linear requires a source column and a TIMESTAMP axis column");
        code = TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
        goto _exit;
      }
      SColumnInfoData* output = (SColumnInfoData*)pCtx->pOutput;
      if (NULL == output) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        goto _exit;
      }

      SColumnInfoData* pSrcCol = pCtx->input.pData[0];
      SColumnInfoData* pTsCol = pCtx->input.pData[1];
      const SColumnInfo* pColInfo = &pSrcCol->info;
      SDataType type = {.type = pColInfo->type,
                        .precision = pColInfo->precision,
                        .scale = pColInfo->scale,
                        .bytes = pColInfo->bytes};
      bool    interpolable = fillLinearTypeSupported(type.type);
      bool    isNull = pRow->isDataNull;
      int64_t rowTs = *(int64_t*)colDataGetData(pTsCol, pRow->rowIndex);

      if (!isNull) {
        if (interpolable) {
          if (pInfo->anchor.nonnull) {
            code = fillLinearResolvePending(pInfo, output, pRow->pData, rowTs, &type);
            if (TSDB_CODE_SUCCESS != code) {
              goto _exit;
            }
          }
          code = fillPrevValueSet(&pInfo->anchor, &type, pRow->pData, rowTs);
          if (code == TSDB_CODE_QRY_NOT_ENOUGH_BUFFER) {
            code = getFuncInputBufferError(pCtx, calcStrBytesByType(type.type, pRow->pData), 0);
          }
          if (code != TSDB_CODE_SUCCESS) goto _exit;
          code = fillPrevValueWrite(&pInfo->anchor, true, output, pos);
        } else {
          // Non-interpolable values pass through unchanged.  Schema-bounded
          // string/geometry columns still reject a value wider than the
          // aligned column schema (BLOB has no schema width bound).
          if (isSchemaBoundedVarType(type.type)) {
            int32_t valueBytes = calcStrBytesByType(type.type, pRow->pData);
            if (valueBytes > type.bytes) {
              qError("fill_linear: non-interpolable value exceeds column width, column:%s type:%d valueBytes:%d width:%d",
                     pCtx->pExpr->base.resSchema.name, (int32_t)type.type, valueBytes, type.bytes);
              code = getFuncInputBufferError(pCtx, valueBytes, 0);
              goto _exit;
            }
          }
          code = colDataSetVal(output, pos, pRow->pData, false);
        }
        if (TSDB_CODE_SUCCESS != code) {
          goto _exit;
        }
      } else {
        if (interpolable && pInfo->anchor.nonnull) {
          colDataSetNULL(output, pos);
          if (pInfo->pPending == NULL) {
            pInfo->pPending = taosArrayInit(4, sizeof(SFillNextPending));
            if (NULL == pInfo->pPending) {
              code = terrno;
              goto _exit;
            }
          }
          SFillNextPending pending = {.pos = pos, .rowTs = rowTs};
          if (NULL == taosArrayPush(pInfo->pPending, &pending)) {
            code = terrno;
            goto _exit;
          }
        } else {
          colDataSetNULL(output, pos);
        }
      }

      if (pCtx->subsidiaries.num > 0) {
        code = appendSelectivityCols(pCtx, pRow->block, pRow->rowIndex, pos);
        if (TSDB_CODE_SUCCESS != code) {
          goto _exit;
        }
      }
    }

    ++numOfElems;
  }

_exit:
  if (code != TSDB_CODE_SUCCESS) {
    qError("fill_linear by-row failed: code:0x%x (%s)", (uint32_t)code, tstrerror(code));
  }
  for (int32_t i = 0; i < colNum; ++i) {
    SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
    if (!pCtx) {
      break;
    }
    if (!code) {
      pCtx->resultInfo->numOfRes = numOfElems;
    }
  }

  if (pRows) {
    taosArrayDestroy(pRows);
    pRows = NULL;
  }
  return code;
}

int32_t getTopBotInfoSize(int64_t numOfItems) {
  if (numOfItems < 1 || numOfItems > TOP_BOTTOM_QUERY_LIMIT) {
    return -1;
  }
  return (int32_t)(sizeof(STopBotRes) + numOfItems * sizeof(STopBotResItem));
}

bool getTopBotFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  SNode* pNode = nodesListGetNode(pFunc->pParameterList, 1);
  if (pNode == NULL || nodeType(pNode) != QUERY_NODE_VALUE) {
    terrno = TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    return false;
  }
  SValueNode* pkNode = (SValueNode*)pNode;
  pEnv->calcMemSize = getTopBotInfoSize(pkNode->datum.i);
  if (pEnv->calcMemSize <= 0) {
    terrno = TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    return false;
  }
  return true;
}

int32_t topBotFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResInfo) {
  if (pResInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (pCtx->numOfParams < 2 || pCtx->param[1].type != FUNC_PARAM_TYPE_VALUE || pCtx->param[1].param.i < 1 ||
      pCtx->param[1].param.i > TOP_BOTTOM_QUERY_LIMIT) {
    return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  STopBotRes*           pRes = GET_ROWCELL_INTERBUF(pResInfo);
  SInputColumnInfoData* pInput = &pCtx->input;

  pRes->maxSize = pCtx->param[1].param.i;

  pRes->nullTupleSaved = false;
  pRes->nullTuplePos.pageId = -1;
  return TSDB_CODE_SUCCESS;
}

static STopBotRes* getTopBotOutputInfo(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  STopBotRes*          pRes = GET_ROWCELL_INTERBUF(pResInfo);
  pRes->pItems = (STopBotResItem*)((char*)pRes + sizeof(STopBotRes));

  return pRes;
}

// Decides from the block SMA whether the current block can be skipped. Pruning
// is implemented only for signed/unsigned integer, FLOAT and DOUBLE columns;
// every other type (BOOL, TIMESTAMP, DECIMAL, ...) returns DATA_LOAD even
// though topBotProcessBlock can still aggregate it.
static EFuncDataRequired topBotDynDataReq(void* pRes, SDataBlockInfo* pBlockInfo, bool isTopQuery) {
  SResultRowEntryInfo* pEntry = (SResultRowEntryInfo*)pRes;
  if (NULL == pEntry || !pEntry->initialized || NULL == pBlockInfo || NULL == pBlockInfo->pBlockAgg) {
    // A dynamic callback can run before the first process call initializes the
    // interbuf; there is no heap or column type to compare against yet.
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }

  // SColumnDataAgg::numOfNull is int16_t. For a block above INT16_MAX rows the
  // stored null count cannot represent the row count, so a block whose rows
  // are all NULL could be truncated to a value smaller than rows and then pass
  // the all-null check below; a non-positive row count is not a real block
  // either. Reject both before numOfNull is used. Dynamic pruning only sees
  // DATA_LOAD blocks, where rows is the real row count (smaSourceRows is set
  // only for one-row SMA_LOAD blocks, whose scan path returns before this
  // callback).
  if (pBlockInfo->rows <= 0 || pBlockInfo->rows > INT16_MAX) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }

  if (pBlockInfo->pBlockAgg->colId == -1 || pBlockInfo->pBlockAgg->numOfNull == pBlockInfo->rows) {
    // colId -1 marks a column without block SMA: the LAST_NULL_ONLY read leaves
    // it unknown instead of synthesizing statistics. An all-null aggregate is
    // either a real all-null block or the synthesized one for an SMA-enabled
    // column absent from the block record. TOP/BOTTOM load the block for both
    // rather than prune on statistics.
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }

  if (pBlockInfo->pBlockAgg->numOfNull < 0 || pBlockInfo->pBlockAgg->numOfNull > pBlockInfo->rows) {
    // A real SMA always has numOfNull in [0, rows]. Outside that range the
    // aggregate does not describe this block, so it cannot drive pruning.
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }

  STopBotRes* pResult = GET_ROWCELL_INTERBUF(pEntry);
  if (pResult->maxSize <= 0 || pEntry->numOfRes < pResult->maxSize) {
    return FUNC_DATA_REQUIRED_DATA_LOAD;
  }

  const SColumnDataAgg* pAgg = pBlockInfo->pBlockAgg;
  // Reuse the pointer set by getTopBotOutputInfo() during process instead of
  // recomputing it: reaching numOfRes >= maxSize means process already ran,
  // and any future change to the interbuf layout stays in one place.
  const STopBotResItem* pItems = pResult->pItems;
  bool                  rejectBlock = false;

  // The comparison must be strict: a block whose extreme value equals the
  // current threshold can still hold a row that ties with the kept ones, and
  // TOP/BOTTOM also return the sibling columns of the selected row, so which
  // tied row wins is observable. Loading that block keeps the tie handling
  // identical to the unpruned path.
  //
  // Only reach numOfRes >= maxSize after at least one process call, which sets
  // pResult->type from input.pData[0]. The caller builds pBlockAgg from
  // pBlock->pBlockAgg[slotId] with the same param[0].pCol slotId that binds
  // input.pData[0], and tsdb indexes block SMA by that slot as well, so the
  // aggregate and pItems[0] always describe the same column.
  //
  // Unsigned SMA stores max/min as the bit pattern in the int64_t fields (the
  // same convention as the max-dynamic-prune path), hence the explicit cast.
  //
  // FLOAT SMA stores max/min as double too (tColDataCalcSMAFloat), so
  // GET_DOUBLE_VAL is the right read here, as in the max-dynamic-prune path.
  switch (pResult->type) {
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
      rejectBlock = isTopQuery ? pAgg->max < pItems[0].v.i : pAgg->min > pItems[0].v.i;
      break;
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
      rejectBlock = isTopQuery ? (uint64_t)pAgg->max < pItems[0].v.u : (uint64_t)pAgg->min > pItems[0].v.u;
      break;
    case TSDB_DATA_TYPE_FLOAT:
      rejectBlock = isTopQuery ? GET_DOUBLE_VAL(&pAgg->max) < pItems[0].v.f
                               : GET_DOUBLE_VAL(&pAgg->min) > pItems[0].v.f;
      break;
    case TSDB_DATA_TYPE_DOUBLE:
      rejectBlock = isTopQuery ? GET_DOUBLE_VAL(&pAgg->max) < pItems[0].v.d
                               : GET_DOUBLE_VAL(&pAgg->min) > pItems[0].v.d;
      break;
    default:
      return FUNC_DATA_REQUIRED_DATA_LOAD;
  }

  return rejectBlock ? FUNC_DATA_REQUIRED_NOT_LOAD : FUNC_DATA_REQUIRED_DATA_LOAD;
}

EFuncDataRequired topDynDataReq(void* pRes, SDataBlockInfo* pBlockInfo) {
  return topBotDynDataReq(pRes, pBlockInfo, true);
}

EFuncDataRequired bottomDynDataReq(void* pRes, SDataBlockInfo* pBlockInfo) {
  return topBotDynDataReq(pRes, pBlockInfo, false);
}

static int32_t doAddIntoResult(SqlFunctionCtx* pCtx, void* pData, int32_t rowIndex, SSDataBlock* pSrcBlock,
                               uint16_t type, uint64_t uid, SResultRowEntryInfo* pEntryInfo, bool isTopQuery);

static int32_t addResult(SqlFunctionCtx* pCtx, STopBotResItem* pSourceItem, int16_t type, bool isTopQuery);

// Typed in-block prefilter for TOP/BOTTOM. The heap root is cached once the
// heap is full and refreshed after an accepted row, so non-qualifying rows
// never reach the generic variant conversion, tuple save or heap adjust.
typedef enum {
  TOPBOT_FAST_NONE = 0,
  TOPBOT_FAST_SIGNED,
  TOPBOT_FAST_UNSIGNED,
  TOPBOT_FAST_FLOAT,
  TOPBOT_FAST_DOUBLE,
} ETopBotFastKind;

static FORCE_INLINE ETopBotFastKind topBotFastKind(int16_t type) {
  if (IS_SIGNED_NUMERIC_TYPE(type)) return TOPBOT_FAST_SIGNED;
  if (IS_UNSIGNED_NUMERIC_TYPE(type)) return TOPBOT_FAST_UNSIGNED;
  if (TSDB_DATA_TYPE_FLOAT == type) return TOPBOT_FAST_FLOAT;
  if (TSDB_DATA_TYPE_DOUBLE == type) return TOPBOT_FAST_DOUBLE;
  return TOPBOT_FAST_NONE;
}

static FORCE_INLINE int64_t topBotReadSigned(const char* pData, int16_t type) {
  int8_t  v8 = 0;
  int16_t v16 = 0;
  int32_t v32 = 0;
  int64_t v64 = 0;
  switch (type) {
    case TSDB_DATA_TYPE_TINYINT:
      memcpy(&v8, pData, sizeof(v8));
      return v8;
    case TSDB_DATA_TYPE_SMALLINT:
      memcpy(&v16, pData, sizeof(v16));
      return v16;
    case TSDB_DATA_TYPE_INT:
      memcpy(&v32, pData, sizeof(v32));
      return v32;
    default:
      memcpy(&v64, pData, sizeof(v64));
      return v64;
  }
}

static FORCE_INLINE uint64_t topBotReadUnsigned(const char* pData, int16_t type) {
  uint8_t  v8 = 0;
  uint16_t v16 = 0;
  uint32_t v32 = 0;
  uint64_t v64 = 0;
  switch (type) {
    case TSDB_DATA_TYPE_UTINYINT:
      memcpy(&v8, pData, sizeof(v8));
      return v8;
    case TSDB_DATA_TYPE_USMALLINT:
      memcpy(&v16, pData, sizeof(v16));
      return v16;
    case TSDB_DATA_TYPE_UINT:
      memcpy(&v32, pData, sizeof(v32));
      return v32;
    default:
      memcpy(&v64, pData, sizeof(v64));
      return v64;
  }
}

// Strict comparison, matching the replace gate in doAddIntoResult: equal
// values and NaN comparisons reject the row.
static FORCE_INLINE bool topBotRawBeatsRoot(const char* pData, int16_t type, ETopBotFastKind kind,
                                            const SVariant* pRoot, bool isTopQuery) {
  switch (kind) {
    case TOPBOT_FAST_SIGNED: {
      int64_t v = topBotReadSigned(pData, type);
      return isTopQuery ? v > pRoot->i : v < pRoot->i;
    }
    case TOPBOT_FAST_UNSIGNED: {
      uint64_t v = topBotReadUnsigned(pData, type);
      return isTopQuery ? v > pRoot->u : v < pRoot->u;
    }
    case TOPBOT_FAST_FLOAT: {
      float v = 0;
      memcpy(&v, pData, sizeof(v));
      return isTopQuery ? v > pRoot->f : v < pRoot->f;
    }
    case TOPBOT_FAST_DOUBLE: {
      double v = 0;
      memcpy(&v, pData, sizeof(v));
      return isTopQuery ? v > pRoot->d : v < pRoot->d;
    }
    default:
      return true;
  }
}

static int32_t topBotProcessBlock(SqlFunctionCtx* pCtx, bool isTopQuery) {
  int32_t              numOfElems = 0;
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);

  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pCol = pInput->pData[0];

  STopBotRes* pRes = getTopBotOutputInfo(pCtx);
  pRes->type = pCol->info.type;

  ETopBotFastKind kind = topBotFastKind(pRes->type);
  STopBotResItem* pItems = pRes->pItems;
  int32_t         start = pInput->startRowIndex;
  int32_t         end = start + pInput->numOfRows;
  bool            heapFull = pRes->maxSize > 0 && pResInfo->numOfRes >= pRes->maxSize;
  SVariant        root = {0};
  if (heapFull) {
    // pItems[0] is the heap root: doAddIntoResult sorts and adjusts the heap
    // with maxroot = !isTopQuery, so TOP keeps the maximum (its worst kept
    // value) at the root and BOTTOM the minimum. The prefilter below and the
    // block prune in topBotDynDataReq both compare against this root; keep
    // the invariant if the heap helpers or their maxroot argument change.
    root = pItems[0].v;
  }

#define TOPBOT_PROCESS_ROW(i)                                                                       \
  do {                                                                                              \
    const char* pRow = colDataGetData(pCol, (i));                                                   \
    if (TOPBOT_FAST_NONE != kind && heapFull &&                                                     \
        !topBotRawBeatsRoot(pRow, pRes->type, kind, &root, isTopQuery)) {                           \
      continue;                                                                                     \
    }                                                                                               \
    int32_t rowCode = doAddIntoResult(pCtx, (void*)pRow, (i), pCtx->pSrcBlock, pRes->type,          \
                                      pInput->uid, pResInfo, isTopQuery);                           \
    if (TSDB_CODE_SUCCESS != rowCode) {                                                             \
      return rowCode;                                                                               \
    }                                                                                               \
    if (heapFull || pResInfo->numOfRes >= pRes->maxSize) {                                          \
      heapFull = true;                                                                              \
      root = pItems[0].v;                                                                           \
    }                                                                                               \
  } while (0)

  if (!pCol->hasNull) {
    for (int32_t i = start; i < end; ++i) {
      numOfElems++;
      TOPBOT_PROCESS_ROW(i);
    }
  } else {
    for (int32_t i = start; i < end; ++i) {
      if (colDataIsNull_f(pCol, i)) {
        continue;
      }
      numOfElems++;
      TOPBOT_PROCESS_ROW(i);
    }
  }

#undef TOPBOT_PROCESS_ROW

  if (numOfElems == 0 && pCtx->subsidiaries.num > 0 && !pRes->nullTupleSaved) {
    int32_t code = saveTupleData(pCtx, pInput->startRowIndex, pCtx->pSrcBlock, &pRes->nullTuplePos);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pRes->nullTupleSaved = true;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t topFunction(SqlFunctionCtx* pCtx) { return topBotProcessBlock(pCtx, true); }

int32_t bottomFunction(SqlFunctionCtx* pCtx) { return topBotProcessBlock(pCtx, false); }

static int32_t topBotResComparFn(const void* p1, const void* p2, const void* param) {
  uint16_t type = *(uint16_t*)param;

  STopBotResItem* val1 = (STopBotResItem*)p1;
  STopBotResItem* val2 = (STopBotResItem*)p2;

  if (IS_SIGNED_NUMERIC_TYPE(type)) {
    if (val1->v.i == val2->v.i) {
      return 0;
    }

    return (val1->v.i > val2->v.i) ? 1 : -1;
  } else if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
    if (val1->v.u == val2->v.u) {
      return 0;
    }

    return (val1->v.u > val2->v.u) ? 1 : -1;
  } else if (TSDB_DATA_TYPE_FLOAT == type) {
    if (val1->v.f == val2->v.f) {
      return 0;
    }

    return (val1->v.f > val2->v.f) ? 1 : -1;
  }

  if (val1->v.d == val2->v.d) {
    return 0;
  }

  return (val1->v.d > val2->v.d) ? 1 : -1;
}

int32_t doAddIntoResult(SqlFunctionCtx* pCtx, void* pData, int32_t rowIndex, SSDataBlock* pSrcBlock, uint16_t type,
                        uint64_t uid, SResultRowEntryInfo* pEntryInfo, bool isTopQuery) {
  STopBotRes* pRes = getTopBotOutputInfo(pCtx);
  int32_t     code = TSDB_CODE_SUCCESS;

  SVariant val = {0};
  TAOS_CHECK_RETURN(taosVariantCreateFromBinary(&val, pData, tDataTypes[type].bytes, type));

  STopBotResItem* pItems = pRes->pItems;

  // not full yet
  if (pEntryInfo->numOfRes < pRes->maxSize) {
    STopBotResItem* pItem = &pItems[pEntryInfo->numOfRes];
    pItem->v = val;
    pItem->uid = uid;

    // save the data of this tuple
    if (pCtx->subsidiaries.num > 0) {
      code = saveTupleData(pCtx, rowIndex, pSrcBlock, &pItem->tuplePos);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
    }
#ifdef BUF_PAGE_DEBUG
    qDebug("page_saveTuple i:%" PRIu64 ", item:%p,pageId:%d, offset:%d\n", pEntryInfo->numOfRes, pItem,
           pItem->tuplePos.pageId, pItem->tuplePos.offset);
#endif
    // allocate the buffer and keep the data of this row into the new allocated buffer
    pEntryInfo->numOfRes++;
    code = taosheapsort((void*)pItems, sizeof(STopBotResItem), (int32_t)pEntryInfo->numOfRes, (const void*)&type,
                        topBotResComparFn, !isTopQuery);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  } else {  // replace the minimum value in the result
    if ((isTopQuery && ((IS_SIGNED_NUMERIC_TYPE(type) && val.i > pItems[0].v.i) ||
                        (IS_UNSIGNED_NUMERIC_TYPE(type) && val.u > pItems[0].v.u) ||
                        (TSDB_DATA_TYPE_FLOAT == type && val.f > pItems[0].v.f) ||
                        (TSDB_DATA_TYPE_DOUBLE == type && val.d > pItems[0].v.d))) ||
        (!isTopQuery && ((IS_SIGNED_NUMERIC_TYPE(type) && val.i < pItems[0].v.i) ||
                         (IS_UNSIGNED_NUMERIC_TYPE(type) && val.u < pItems[0].v.u) ||
                         (TSDB_DATA_TYPE_FLOAT == type && val.f < pItems[0].v.f) ||
                         (TSDB_DATA_TYPE_DOUBLE == type && val.d < pItems[0].v.d)))) {
      // replace the old data and the coresponding tuple data
      STopBotResItem* pItem = &pItems[0];
      pItem->v = val;
      pItem->uid = uid;

      // save the data of this tuple by over writing the old data
      if (pCtx->subsidiaries.num > 0) {
        code = updateTupleData(pCtx, rowIndex, pSrcBlock, &pItem->tuplePos);
        if (code != TSDB_CODE_SUCCESS) {
          return code;
        }
      }
#ifdef BUF_PAGE_DEBUG
      qDebug("page_copyTuple pageId:%d, offset:%d", pItem->tuplePos.pageId, pItem->tuplePos.offset);
#endif
      code = taosheapadjust((void*)pItems, sizeof(STopBotResItem), 0, (int32_t)pEntryInfo->numOfRes - 1,
                            (const void*)&type,
                            topBotResComparFn, NULL, !isTopQuery);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
    }
  }

  return TSDB_CODE_SUCCESS;
}


bool hasNullFunc(  SColumnInfoData *pData,   SColumnDataAgg *pAgg, int32_t startIdx, int64_t rows) {
  if (NULL != pAgg) {
    return pAgg->numOfNull > 0 ? true : false;
  }

  if (!pData->hasNull) {
    return false;
  }

  int64_t endIdx = startIdx + rows;
  for (int64_t i = startIdx; i < endIdx; ++i) {
    if (colDataIsNull_s(pData, i)) {
      return true;
    }
  }

  return false;
}


/*
 * +------------------------------------+--------------+--------------+
 * |            null bitmap             |              |              |
 * |(n columns, one bit for each column)| src column #1| src column #2|
 * +------------------------------------+--------------+--------------+
 */
int32_t serializeTupleData(SqlFunctionCtx* pCtx, const SSDataBlock* pSrcBlock, int32_t rowIndex, SSubsidiaryResInfo* pSubsidiaryies,
                           char* buf, char** res) {
  char* nullList = buf;
  char* pStart = (char*)(nullList + sizeof(bool) * pSubsidiaryies->num);

  // The tuple buffer is a fixed-stride row image: each column occupies its declared width
  // (see prepareBuf). A virtual table column may carry a value wider than declared (the
  // full source value is returned by design), which this layout cannot hold -- refuse
  // rather than corrupt the buffer.
  int32_t bufDataCap = pSubsidiaryies->rowLen - (int32_t)(pStart - buf);

  int32_t offset = 0;
  for (int32_t i = 0; i < pSubsidiaryies->num; ++i) {
    SqlFunctionCtx* pc = pSubsidiaryies->pCtx[i];

    // group_key function has its own process function
    // do not process there
    if (fmIsGroupKeyFunc(pc->functionId)) {
      continue;
    }

    if (fmIsSelectValueFunc(pc->functionId)) {
      SFunctParam* pFuncParam = &pc->pExpr->base.pParam[0];
      int32_t      srcSlotId = pFuncParam->pCol->slotId;

      SColumnInfoData* pCol = taosArrayGet(pSrcBlock->pDataBlock, srcSlotId);
      if (NULL == pCol) {
        return TSDB_CODE_OUT_OF_RANGE;
      }
      if ((nullList[i] = colDataIsNull_s(pCol, rowIndex)) == true) {
        offset += pCol->info.bytes;
        continue;
      }

      char*   p = colDataGetData(pCol, rowIndex);
      int32_t copyLen =
          IS_VAR_DATA_TYPE(pCol->info.type) ? calcStrBytesByType(pCol->info.type, p) : pCol->info.bytes;
      if (copyLen > pCol->info.bytes || offset + copyLen > bufDataCap) {
        qError("serializeTupleData: column %d needs %d bytes at offset %d, slot width %d, capacity %d",
               srcSlotId, copyLen, offset, pCol->info.bytes, bufDataCap);
        return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
      }
      (void)memcpy(pStart + offset, p, copyLen);

      offset += pCol->info.bytes;
      continue;
    }
  }

  *res = buf;
  return TSDB_CODE_SUCCESS;
}

static int32_t doSaveTupleData(SSerializeDataHandle* pHandle, const void* pBuf, size_t length, SWinKey* key,
                               STuplePos* pPos, SFunctionStateStore* pStore) {
  STuplePos p = {0};
  if (pHandle->pBuf != NULL) {
    SFilePage* pPage = NULL;

    // A page is allocated once and only rotated when the next value does not fit, so a
    // single value larger than a page would be memcpy'd past the end of it.  The buffer's
    // page size is derived from the largest per-value reservation of the function using
    // this handle (see getMaxValueBytes), so this cannot happen for a correctly sized
    // function; refuse rather than corrupt the heap if some path is ever missed.
    if (length + sizeof(SFilePage) > (size_t)getBufPageSize(pHandle->pBuf)) {
      qError("tuple data length %" PRIu64 " exceeds page size %d", (uint64_t)length,
             getBufPageSize(pHandle->pBuf));
      return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
    }

    if (pHandle->currentPage == -1) {
      pPage = getNewBufPage(pHandle->pBuf, &pHandle->currentPage);
      if (pPage == NULL) {
        return terrno;
      }
      pPage->num = sizeof(SFilePage);
    } else {
      pPage = getBufPage(pHandle->pBuf, pHandle->currentPage);
      if (pPage == NULL) {
        return terrno;
      }
      if (pPage->num + length > getBufPageSize(pHandle->pBuf)) {
        // current page is all used, let's prepare a new buffer page
        releaseBufPage(pHandle->pBuf, pPage);
        pPage = getNewBufPage(pHandle->pBuf, &pHandle->currentPage);
        if (pPage == NULL) {
          return terrno;
        }
        pPage->num = sizeof(SFilePage);
      }
    }

    p = (STuplePos){.pageId = pHandle->currentPage, .offset = pPage->num};
    (void)memcpy(pPage->data + pPage->num, pBuf, length);

    pPage->num += length;
    setBufPageDirty(pPage, true);
    releaseBufPage(pHandle->pBuf, pPage);
  } else {  // other tuple save policy
    if (pStore->streamStateFuncPut(pHandle->pState, key, pBuf, length) >= 0) {
      p.streamTupleKey = *key;
    }
  }

  *pPos = p;
  return TSDB_CODE_SUCCESS;
}

int32_t saveTupleData(SqlFunctionCtx* pCtx, int32_t rowIndex, const SSDataBlock* pSrcBlock, STuplePos* pPos) {
  int32_t code = prepareBuf(pCtx);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  SWinKey key = {0};
  if (pCtx->saveHandle.pBuf == NULL) {
    SColumnInfoData* pColInfo = taosArrayGet(pSrcBlock->pDataBlock, pCtx->saveHandle.pState->tsIndex);
    if (NULL == pColInfo) {
      return TSDB_CODE_OUT_OF_RANGE;
    }
    if (pColInfo->info.type != TSDB_DATA_TYPE_TIMESTAMP) {
      return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
    }
    key.groupId = pSrcBlock->info.id.groupId;
    key.ts = *(int64_t*)colDataGetData(pColInfo, rowIndex);
    key.numInGroup = pCtx->pExpr->pExpr->_function.bindExprID;
  }

  char* buf = NULL;
  code = serializeTupleData(pCtx, pSrcBlock, rowIndex, &pCtx->subsidiaries, pCtx->subsidiaries.buf, &buf);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  return doSaveTupleData(&pCtx->saveHandle, buf, pCtx->subsidiaries.rowLen, &key, pPos, pCtx->pStore);
}

static int32_t doUpdateTupleData(SSerializeDataHandle* pHandle, const void* pBuf, size_t length, STuplePos* pPos,
                                 SFunctionStateStore* pStore) {
  if (pHandle->pBuf != NULL) {
    SFilePage* pPage = getBufPage(pHandle->pBuf, pPos->pageId);
    if (pPage == NULL) {
      return terrno;
    }
    (void)memcpy(pPage->data + pPos->offset, pBuf, length);
    setBufPageDirty(pPage, true);
    releaseBufPage(pHandle->pBuf, pPage);
  } else {
    int32_t code = pStore->streamStateFuncPut(pHandle->pState, &pPos->streamTupleKey, pBuf, length);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t updateTupleData(SqlFunctionCtx* pCtx, int32_t rowIndex, const SSDataBlock* pSrcBlock, STuplePos* pPos) {
  int32_t code = prepareBuf(pCtx);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  char* buf = NULL;
  code = serializeTupleData(pCtx, pSrcBlock, rowIndex, &pCtx->subsidiaries, pCtx->subsidiaries.buf, &buf);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  return doUpdateTupleData(&pCtx->saveHandle, buf, pCtx->subsidiaries.rowLen, pPos, pCtx->pStore);
}

static int32_t doLoadTupleData(SSerializeDataHandle* pHandle, const STuplePos* pPos, SFunctionStateStore* pStore,
                               char** value) {
  if (pHandle->pBuf != NULL) {
    SFilePage* pPage = getBufPage(pHandle->pBuf, pPos->pageId);
    if (pPage == NULL) {
      *value = NULL;
      return terrno;
    }
    *value = pPage->data + pPos->offset;
    releaseBufPage(pHandle->pBuf, pPage);
    return TSDB_CODE_SUCCESS;
  } else {
    *value = NULL;
    int32_t vLen;
    int32_t code = pStore->streamStateFuncGet(pHandle->pState, &pPos->streamTupleKey, (void**)(value), &vLen);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    return TSDB_CODE_SUCCESS;
  }
}

int32_t loadTupleData(SqlFunctionCtx* pCtx, const STuplePos* pPos, char** value) {
  return doLoadTupleData(&pCtx->saveHandle, pPos, pCtx->pStore, value);
}

int32_t topBotFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  int32_t code = TSDB_CODE_SUCCESS;

  SResultRowEntryInfo* pEntryInfo = GET_RES_INFO(pCtx);
  STopBotRes*          pRes = getTopBotOutputInfo(pCtx);

  int16_t type = pCtx->pExpr->base.resSchema.type;
  int32_t slotId = pCtx->pExpr->base.resSchema.slotId;

  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    return TSDB_CODE_OUT_OF_RANGE;
  }

  // todo assign the tag value and the corresponding row data
  int32_t currentRow = pBlock->info.rows;
  if (pEntryInfo->numOfRes <= 0) {
    colDataSetNULL(pCol, currentRow);
    code = setSelectivityValue(pCtx, pBlock, &pRes->nullTuplePos, currentRow);
    return code;
  }
  for (uint64_t i = 0; i < pEntryInfo->numOfRes; ++i) {
    STopBotResItem* pItem = &pRes->pItems[i];
    code = colDataSetVal(pCol, currentRow, (const char*)&pItem->v.i, false);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
#ifdef BUF_PAGE_DEBUG
    qDebug("page_finalize i:%d,item:%p,pageId:%d, offset:%d\n", i, pItem, pItem->tuplePos.pageId,
           pItem->tuplePos.offset);
#endif
    code = setSelectivityValue(pCtx, pBlock, &pRes->pItems[i].tuplePos, currentRow);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    currentRow += 1;
  }

  return code;
}

int32_t addResult(SqlFunctionCtx* pCtx, STopBotResItem* pSourceItem, int16_t type, bool isTopQuery) {
  SResultRowEntryInfo* pEntryInfo = GET_RES_INFO(pCtx);
  STopBotRes*          pRes = getTopBotOutputInfo(pCtx);
  STopBotResItem*      pItems = pRes->pItems;
  int32_t              code = TSDB_CODE_SUCCESS;

  // not full yet
  if (pEntryInfo->numOfRes < pRes->maxSize) {
    STopBotResItem* pItem = &pItems[pEntryInfo->numOfRes];
    pItem->v = pSourceItem->v;
    pItem->uid = pSourceItem->uid;
    pItem->tuplePos.pageId = -1;
    replaceTupleData(&pItem->tuplePos, &pSourceItem->tuplePos);
    pEntryInfo->numOfRes++;
    code = taosheapsort((void*)pItems, sizeof(STopBotResItem), (int32_t)pEntryInfo->numOfRes, (const void*)&type,
                        topBotResComparFn, !isTopQuery);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  } else {  // replace the minimum value in the result
    if ((isTopQuery && ((IS_SIGNED_NUMERIC_TYPE(type) && pSourceItem->v.i > pItems[0].v.i) ||
                        (IS_UNSIGNED_NUMERIC_TYPE(type) && pSourceItem->v.u > pItems[0].v.u) ||
                        (TSDB_DATA_TYPE_FLOAT == type && pSourceItem->v.f > pItems[0].v.f) ||
                        (TSDB_DATA_TYPE_DOUBLE == type && pSourceItem->v.d > pItems[0].v.d))) ||
        (!isTopQuery && ((IS_SIGNED_NUMERIC_TYPE(type) && pSourceItem->v.i < pItems[0].v.i) ||
                         (IS_UNSIGNED_NUMERIC_TYPE(type) && pSourceItem->v.u < pItems[0].v.u) ||
                         (TSDB_DATA_TYPE_FLOAT == type && pSourceItem->v.f < pItems[0].v.f) ||
                         (TSDB_DATA_TYPE_DOUBLE == type && pSourceItem->v.d < pItems[0].v.d)))) {
      // replace the old data and the coresponding tuple data
      STopBotResItem* pItem = &pItems[0];
      pItem->v = pSourceItem->v;
      pItem->uid = pSourceItem->uid;

      // save the data of this tuple by over writing the old data
      replaceTupleData(&pItem->tuplePos, &pSourceItem->tuplePos);
      code = taosheapadjust((void*)pItems, sizeof(STopBotResItem), 0, (int32_t)pEntryInfo->numOfRes - 1,
                            (const void*)&type,
                            topBotResComparFn, NULL, !isTopQuery);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
  }
  return code;
}

int32_t topCombine(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx) {
  SResultRowEntryInfo* pSResInfo = GET_RES_INFO(pSourceCtx);
  STopBotRes*          pSBuf = getTopBotOutputInfo(pSourceCtx);
  int16_t              type = pSBuf->type;
  int32_t              code = TSDB_CODE_SUCCESS;
  for (uint64_t i = 0; i < pSResInfo->numOfRes; ++i) {
    code = addResult(pDestCtx, pSBuf->pItems + i, type, true);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t bottomCombine(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx) {
  SResultRowEntryInfo* pSResInfo = GET_RES_INFO(pSourceCtx);
  STopBotRes*          pSBuf = getTopBotOutputInfo(pSourceCtx);
  int16_t              type = pSBuf->type;
  int32_t              code = TSDB_CODE_SUCCESS;
  for (uint64_t i = 0; i < pSResInfo->numOfRes; ++i) {
    code = addResult(pDestCtx, pSBuf->pItems + i, type, false);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t getSpreadInfoSize() { return (int32_t)sizeof(SSpreadInfo); }

bool getSpreadFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SSpreadInfo);
  return true;
}

int32_t spreadFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SSpreadInfo* pInfo = GET_ROWCELL_INTERBUF(pResultInfo);
  SET_DOUBLE_VAL(&pInfo->min, DBL_MAX);
  SET_DOUBLE_VAL(&pInfo->max, -DBL_MAX);
  pInfo->hasResult = false;
  return TSDB_CODE_SUCCESS;
}

int32_t spreadFunction(SqlFunctionCtx* pCtx) {
  int32_t numOfElems = 0;

  // Only the pre-computing information loaded and actual data does not loaded
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnDataAgg*       pAgg = pInput->pColumnDataAgg[0];
  int32_t               type = pInput->pData[0]->info.type;

  SSpreadInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));

  if (pInput->colDataSMAIsSet) {
    numOfElems = pInput->smaSourceRows - pAgg->numOfNull;
    if (numOfElems == 0) {
      goto _spread_over;
    }
    double tmin = 0.0, tmax = 0.0;
    if (IS_SIGNED_NUMERIC_TYPE(type) || IS_TIMESTAMP_TYPE(type)) {
      tmin = (double)GET_INT64_VAL(&pAgg->min);
      tmax = (double)GET_INT64_VAL(&pAgg->max);
    } else if (IS_FLOAT_TYPE(type)) {
      tmin = GET_DOUBLE_VAL(&pAgg->min);
      tmax = GET_DOUBLE_VAL(&pAgg->max);
    } else if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
      tmin = (double)GET_UINT64_VAL(&pAgg->min);
      tmax = (double)GET_UINT64_VAL(&pAgg->max);
    }

    if (GET_DOUBLE_VAL(&pInfo->min) > tmin) {
      SET_DOUBLE_VAL(&pInfo->min, tmin);
    }

    if (GET_DOUBLE_VAL(&pInfo->max) < tmax) {
      SET_DOUBLE_VAL(&pInfo->max, tmax);
    }

  } else {  // computing based on the true data block
    SColumnInfoData* pCol = pInput->pData[0];

    int32_t start = pInput->startRowIndex;
    // check the valid data one by one
    for (int32_t i = start; i < pInput->numOfRows + start; ++i) {
      if (colDataIsNull_f(pCol, i)) {
        continue;
      }

      char* data = colDataGetData(pCol, i);

      double v = 0;
      GET_TYPED_DATA(v, double, type, data, typeGetTypeModFromColInfo(&pCol->info));
      if (v < GET_DOUBLE_VAL(&pInfo->min)) {
        SET_DOUBLE_VAL(&pInfo->min, v);
      }

      if (v > GET_DOUBLE_VAL(&pInfo->max)) {
        SET_DOUBLE_VAL(&pInfo->max, v);
      }

      numOfElems += 1;
    }
  }

_spread_over:
  // data in the check operation are all null, not output
  SET_VAL(GET_RES_INFO(pCtx), numOfElems, 1);
  if (numOfElems > 0) {
    pInfo->hasResult = true;
  }

  return TSDB_CODE_SUCCESS;
}

static void spreadTransferInfo(SSpreadInfo* pInput, SSpreadInfo* pOutput) {
  pOutput->hasResult = pInput->hasResult;
  if (pInput->max > pOutput->max) {
    pOutput->max = pInput->max;
  }

  if (pInput->min < pOutput->min) {
    pOutput->min = pInput->min;
  }
}

int32_t spreadFunctionMerge(SqlFunctionCtx* pCtx) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pCol = pInput->pData[0];

  if (IS_NULL_TYPE(pCol->info.type)) {
    SET_VAL(GET_RES_INFO(pCtx), 0, 1);
    return TSDB_CODE_SUCCESS;
  }

  if (pCol->info.type != TSDB_DATA_TYPE_BINARY) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  SSpreadInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));

  int32_t start = pInput->startRowIndex;
  for (int32_t i = start; i < start + pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pCol, i)) continue;
    char*        data = colDataGetData(pCol, i);
    if (data == NULL || varDataLen(data) != sizeof(SSpreadInfo)) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    SSpreadInfo* pInputInfo = (SSpreadInfo*)varDataVal(data);
    if (pInputInfo->hasResult) {
      spreadTransferInfo(pInputInfo, pInfo);
    }
  }

  if (pInfo->hasResult) {
    GET_RES_INFO(pCtx)->numOfRes = 1;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t spreadFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SSpreadInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  if (pInfo->hasResult == true) {
    SET_DOUBLE_VAL(&pInfo->result, pInfo->max - pInfo->min);
  } else {
    GET_RES_INFO(pCtx)->isNullRes = 1;
  }
  return functionFinalize(pCtx, pBlock);
}

int32_t spreadPartialFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SSpreadInfo*         pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  int32_t              resultBytes = getSpreadInfoSize();
  char*                res = taosMemoryCalloc(resultBytes + VARSTR_HEADER_SIZE, sizeof(char));

  if (NULL == res) {
    return terrno;
  }
  (void)memcpy(varDataVal(res), pInfo, resultBytes);
  varDataSetLen(res, resultBytes);

  int32_t          slotId = pCtx->pExpr->base.resSchema.slotId;
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    code = terrno;
    goto _exit;
  }

  code = colDataSetVal(pCol, pBlock->info.rows, res, false);
  if (TSDB_CODE_SUCCESS != code) {
    goto _exit;
  }

_exit:
  taosMemoryFree(res);
  return code;
}

int32_t spreadCombine(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx) {
  SResultRowEntryInfo* pDResInfo = GET_RES_INFO(pDestCtx);
  SSpreadInfo*         pDBuf = GET_ROWCELL_INTERBUF(pDResInfo);

  SResultRowEntryInfo* pSResInfo = GET_RES_INFO(pSourceCtx);
  SSpreadInfo*         pSBuf = GET_ROWCELL_INTERBUF(pSResInfo);
  spreadTransferInfo(pSBuf, pDBuf);
  pDResInfo->numOfRes = TMAX(pDResInfo->numOfRes, pSResInfo->numOfRes);
  pDResInfo->isNullRes &= pSResInfo->isNullRes;
  return TSDB_CODE_SUCCESS;
}

int32_t getElapsedInfoSize() { return (int32_t)sizeof(SElapsedInfo); }

bool getElapsedFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SElapsedInfo);
  return true;
}

int32_t elapsedFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SElapsedInfo* pInfo = GET_ROWCELL_INTERBUF(pResultInfo);
  pInfo->result = 0;
  pInfo->min = TSKEY_MAX;
  pInfo->max = 0;

  if (pCtx->numOfParams > 1) {
    pInfo->timeUnit = pCtx->param[1].param.i;
  } else {
    pInfo->timeUnit = 1;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t elapsedFunction(SqlFunctionCtx* pCtx) {
  int32_t numOfElems = 0;

  // Only the pre-computing information loaded and actual data does not loaded
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnDataAgg*       pAgg = pInput->pColumnDataAgg[0];

  SElapsedInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));

  numOfElems = pInput->colDataSMAIsSet ? pInput->smaSourceRows : pInput->numOfRows;
  if (numOfElems == 0) {
    // for stream
    if (pCtx->end.key != INT64_MIN) {
      pInfo->max = pCtx->end.key + 1;
    }
    goto _elapsed_over;
  }

  if (pInput->colDataSMAIsSet) {
    if (pInfo->min == TSKEY_MAX) {
      pInfo->min = GET_INT64_VAL(&pAgg->min);
      pInfo->max = GET_INT64_VAL(&pAgg->max);
    } else {
      if (pCtx->order == TSDB_ORDER_ASC) {
        pInfo->max = GET_INT64_VAL(&pAgg->max);
      } else {
        pInfo->min = GET_INT64_VAL(&pAgg->min);
      }
    }
  } else {  // computing based on the true data block
    if (0 == pInput->numOfRows) {
      if (pCtx->order == TSDB_ORDER_DESC) {
        if (pCtx->end.key != INT64_MIN) {
          pInfo->min = pCtx->end.key;
        }
      } else {
        if (pCtx->end.key != INT64_MIN) {
          pInfo->max = pCtx->end.key + 1;
        }
      }
      goto _elapsed_over;
    }

    SColumnInfoData* pCol = pInput->pData[0];

    int32_t start = pInput->startRowIndex;
    int32_t end = start + pInput->numOfRows - 1;
    TSKEY*  ptsList = (int64_t*)colDataGetData(pCol, 0);

    // Skip NULL timeline rows from both ends
    if (pCol->hasNull) {
      while (start <= end && colDataIsNull_f(pCol, start)) {
        start++;
      }
      while (end >= start && colDataIsNull_f(pCol, end)) {
        end--;
      }
      if (start > end) {
        // All timeline values are NULL
        pInfo->min = 0;
        pInfo->max = 0;
        goto _elapsed_over;
      }
    }

    if (pCtx->order == TSDB_ORDER_DESC) {
      if (pCtx->start.key == INT64_MIN) {
        pInfo->max = (pInfo->max < ptsList[start]) ? ptsList[start] : pInfo->max;
      } else {
        pInfo->max = pCtx->start.key + 1;
      }

      if (pCtx->end.key == INT64_MIN) {
        pInfo->min =
            (pInfo->min > ptsList[end]) ? ptsList[end] : pInfo->min;
      } else {
        pInfo->min = pCtx->end.key;
      }
    } else {
      if (pCtx->start.key == INT64_MIN) {
        pInfo->min = (pInfo->min > ptsList[start]) ? ptsList[start] : pInfo->min;
      } else {
        pInfo->min = pCtx->start.key;
      }

      if (pCtx->end.key == INT64_MIN) {
        pInfo->max =
            (pInfo->max < ptsList[end]) ? ptsList[end] : pInfo->max;
      } else {
        pInfo->max = pCtx->end.key + 1;
      }
    }
  }

_elapsed_over:
  // data in the check operation are all null, not output
  SET_VAL(GET_RES_INFO(pCtx), numOfElems, 1);

  return TSDB_CODE_SUCCESS;
}

static void elapsedTransferInfo(SElapsedInfo* pInput, SElapsedInfo* pOutput) {
  pOutput->timeUnit = pInput->timeUnit;
  if (pOutput->min > pInput->min) {
    pOutput->min = pInput->min;
  }

  if (pOutput->max < pInput->max) {
    pOutput->max = pInput->max;
  }
}

int32_t elapsedFunctionMerge(SqlFunctionCtx* pCtx) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pCol = pInput->pData[0];
  if (pCol->info.type != TSDB_DATA_TYPE_BINARY) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  SElapsedInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));

  int32_t start = pInput->startRowIndex;

  for (int32_t i = start; i < start + pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pCol, i)) {
      continue;
    }
    char*         data = colDataGetData(pCol, i);
    if (data == NULL || varDataLen(data) != sizeof(SElapsedInfo)) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    SElapsedInfo* pInputInfo = (SElapsedInfo*)varDataVal(data);
    if (pInputInfo->timeUnit <= 0) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    elapsedTransferInfo(pInputInfo, pInfo);
  }

  SET_VAL(GET_RES_INFO(pCtx), 1, 1);
  return TSDB_CODE_SUCCESS;
}

int32_t elapsedFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SElapsedInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  double        result = (double)(pInfo->max - pInfo->min);
  pInfo->result = fabs(result) / pInfo->timeUnit;
  return functionFinalize(pCtx, pBlock);
}

int32_t elapsedPartialFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SElapsedInfo*        pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  int32_t              resultBytes = getElapsedInfoSize();
  char*                res = taosMemoryCalloc(resultBytes + VARSTR_HEADER_SIZE, sizeof(char));

  if (NULL == res) {
    return terrno;
  }
  (void)memcpy(varDataVal(res), pInfo, resultBytes);
  varDataSetLen(res, resultBytes);

  int32_t          slotId = pCtx->pExpr->base.resSchema.slotId;
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    code = terrno;
    goto _exit;
  }

  code = colDataSetVal(pCol, pBlock->info.rows, res, false);
  if (TSDB_CODE_SUCCESS != code) {
    goto _exit;
  }
_exit:
  taosMemoryFree(res);
  return code;
}

int32_t elapsedCombine(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx) {
  SResultRowEntryInfo* pDResInfo = GET_RES_INFO(pDestCtx);
  SElapsedInfo*        pDBuf = GET_ROWCELL_INTERBUF(pDResInfo);

  SResultRowEntryInfo* pSResInfo = GET_RES_INFO(pSourceCtx);
  SElapsedInfo*        pSBuf = GET_ROWCELL_INTERBUF(pSResInfo);

  elapsedTransferInfo(pSBuf, pDBuf);
  pDResInfo->numOfRes = TMAX(pDResInfo->numOfRes, pSResInfo->numOfRes);
  pDResInfo->isNullRes &= pSResInfo->isNullRes;
  return TSDB_CODE_SUCCESS;
}

int32_t getHistogramInfoSize() {
  return (int32_t)sizeof(SHistoFuncInfo) + HISTOGRAM_MAX_BINS_NUM * sizeof(SHistoFuncBin);
}

bool getHistogramFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SHistoFuncInfo) + HISTOGRAM_MAX_BINS_NUM * sizeof(SHistoFuncBin);
  return true;
}

static int8_t getHistogramBinType(char* binTypeStr) {
  int8_t binType;
  if (strcasecmp(binTypeStr, "user_input") == 0) {
    binType = USER_INPUT_BIN;
  } else if (strcasecmp(binTypeStr, "linear_bin") == 0) {
    binType = LINEAR_BIN;
  } else if (strcasecmp(binTypeStr, "log_bin") == 0) {
    binType = LOG_BIN;
  } else {
    binType = UNKNOWN_BIN;
  }

  return binType;
}

static int32_t getHistogramBinDesc(SHistoFuncInfo* pInfo, char* binDescStr, int8_t binType, bool normalized) {
  cJSON*  binDesc = cJSON_Parse(binDescStr);
  int32_t numOfBins;
  double* intervals;
  if (cJSON_IsObject(binDesc)) { /* linaer/log bins */
    int32_t numOfParams = cJSON_GetArraySize(binDesc);
    int32_t startIndex;
    if (numOfParams < 3 || numOfParams > 4) {
      cJSON_Delete(binDesc);
      return TSDB_CODE_FAILED;
    }

    cJSON* start = cJSON_GetObjectItem(binDesc, "start");
    cJSON* factor = cJSON_GetObjectItem(binDesc, "factor");
    cJSON* width = cJSON_GetObjectItem(binDesc, "width");
    cJSON* count = cJSON_GetObjectItem(binDesc, "count");
    cJSON* infinity = cJSON_GetObjectItem(binDesc, "infinity");
    /* infinity is optional -- treat absent as false */
    bool infinityVal = (cJSON_IsBool(infinity) && infinity->valueint != 0);

    /* A four-key object without "infinity" carries an unknown key (e.g. "withnull"), which must be
     * rejected instead of silently ignored; the three-key form (infinity omitted) stays valid. */
    if (numOfParams == 4 && infinity == NULL) {
      cJSON_Delete(binDesc);
      return TSDB_CODE_FAILED;
    }

    if (!cJSON_IsNumber(start) || !cJSON_IsNumber(count) ||
        (infinity != NULL && !cJSON_IsBool(infinity))) {
      cJSON_Delete(binDesc);
      return TSDB_CODE_FAILED;
    }

    if (count->valueint <= 0 || count->valueint > 1000) {  // limit count to 1000
      cJSON_Delete(binDesc);
      return TSDB_CODE_FAILED;
    }

    if (isinf(start->valuedouble) || (width != NULL && isinf(width->valuedouble)) ||
        (factor != NULL && isinf(factor->valuedouble)) || (count != NULL && isinf(count->valuedouble))) {
      cJSON_Delete(binDesc);
      return TSDB_CODE_FAILED;
    }

    int32_t counter = (int32_t)count->valueint;
    if (infinityVal == false) {
      startIndex = 0;
      numOfBins = counter + 1;
    } else {
      startIndex = 1;
      numOfBins = counter + 3;
    }

    intervals = taosMemoryCalloc(numOfBins, sizeof(double));
    if (NULL == intervals) {
      cJSON_Delete(binDesc);
      qError("histogram function out of memory");
      return terrno;
    }
    if (cJSON_IsNumber(width) && factor == NULL && binType == LINEAR_BIN) {
      // linear bin process
      if (width->valuedouble == 0) {
        taosMemoryFree(intervals);
        cJSON_Delete(binDesc);
        return TSDB_CODE_FAILED;
      }
      for (int i = 0; i < counter + 1; ++i) {
        intervals[startIndex] = start->valuedouble + i * width->valuedouble;
        if (isinf(intervals[startIndex])) {
          taosMemoryFree(intervals);
          cJSON_Delete(binDesc);
          return TSDB_CODE_FAILED;
        }
        startIndex++;
      }
    } else if (cJSON_IsNumber(factor) && width == NULL && binType == LOG_BIN) {
      // log bin process
      if (start->valuedouble == 0) {
        taosMemoryFree(intervals);
        cJSON_Delete(binDesc);
        return TSDB_CODE_FAILED;
      }
      if (factor->valuedouble < 0 || factor->valuedouble == 0 || factor->valuedouble == 1) {
        taosMemoryFree(intervals);
        cJSON_Delete(binDesc);
        return TSDB_CODE_FAILED;
      }
      for (int i = 0; i < counter + 1; ++i) {
        intervals[startIndex] = start->valuedouble * pow(factor->valuedouble, i * 1.0);
        if (isinf(intervals[startIndex])) {
          taosMemoryFree(intervals);
          cJSON_Delete(binDesc);
          return TSDB_CODE_FAILED;
        }
        startIndex++;
      }
    } else {
      taosMemoryFree(intervals);
      cJSON_Delete(binDesc);
      return TSDB_CODE_FAILED;
    }

    if (infinityVal == true) {
      intervals[0] = -INFINITY;
      intervals[numOfBins - 1] = INFINITY;
      // in case of desc bin orders, -inf/inf should be swapped
      if (numOfBins < 4) {
        return TSDB_CODE_FAILED;
      }
      if (intervals[1] > intervals[numOfBins - 2]) {
        TSWAP(intervals[0], intervals[numOfBins - 1]);
      }
    }
  } else if (cJSON_IsArray(binDesc)) { /* user input bins */
    if (binType != USER_INPUT_BIN) {
      cJSON_Delete(binDesc);
      return TSDB_CODE_FAILED;
    }
    numOfBins = cJSON_GetArraySize(binDesc);
    if (numOfBins < 2 || numOfBins > HISTOGRAM_MAX_BINS_NUM + 1) {
      cJSON_Delete(binDesc);
      return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    }
    intervals = taosMemoryCalloc(numOfBins, sizeof(double));
    if (NULL == intervals) {
      cJSON_Delete(binDesc);
      qError("histogram function out of memory");
      return terrno;
    }
    cJSON* bin = binDesc->child;
    if (bin == NULL) {
      taosMemoryFree(intervals);
      cJSON_Delete(binDesc);
      return TSDB_CODE_FAILED;
    }
    int i = 0;
    while (bin) {
      intervals[i] = bin->valuedouble;
      if (!cJSON_IsNumber(bin)) {
        taosMemoryFree(intervals);
        cJSON_Delete(binDesc);
        return TSDB_CODE_FAILED;
      }
      if (i != 0 && intervals[i] <= intervals[i - 1]) {
        taosMemoryFree(intervals);
        cJSON_Delete(binDesc);
        return TSDB_CODE_FAILED;
      }
      bin = bin->next;
      i++;
    }
  } else {
    cJSON_Delete(binDesc);
    return TSDB_CODE_FAILED;
  }

  // The aggregate interbuf holds HISTOGRAM_MAX_BINS_NUM bins (getHistogramFuncEnv), but the
  // linear/log object form with "infinity":true makes numOfBins = count + 3, so a "count" near
  // the 1000 limit yields up to count + 2 bins and the loop below writes past the fixed buffer
  // (CWE-787). The user_input array form is already bounded above.
  if (numOfBins - 1 > HISTOGRAM_MAX_BINS_NUM) {
    taosMemoryFree(intervals);
    cJSON_Delete(binDesc);
    return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
  }

  pInfo->numOfBins = numOfBins - 1;
  pInfo->normalized = normalized;
  for (int32_t i = 0; i < pInfo->numOfBins; ++i) {
    pInfo->bins[i].lower = intervals[i] < intervals[i + 1] ? intervals[i] : intervals[i + 1];
    pInfo->bins[i].upper = intervals[i + 1] > intervals[i] ? intervals[i + 1] : intervals[i];
    pInfo->bins[i].count = 0;
  }

  taosMemoryFree(intervals);
  cJSON_Delete(binDesc);

  return TSDB_CODE_SUCCESS;
}

int32_t histogramFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SHistoFuncInfo* pInfo = GET_ROWCELL_INTERBUF(pResultInfo);
  pInfo->numOfBins = 0;
  pInfo->totalCount = 0;
  pInfo->normalized = 0;

  char* binTypeStr = taosStrndup(varDataVal(pCtx->param[1].param.pz), varDataLen(pCtx->param[1].param.pz));
  if (binTypeStr == NULL) {
    return terrno;
  }
  int8_t binType = getHistogramBinType(binTypeStr);
  taosMemoryFree(binTypeStr);

  if (binType == UNKNOWN_BIN) {
    return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
  }
  char* binDesc = taosStrndup(varDataVal(pCtx->param[2].param.pz), varDataLen(pCtx->param[2].param.pz));
  if (binDesc == NULL) {
    return terrno;
  }
  int64_t normalized = pCtx->param[3].param.i;
  if (normalized != 0 && normalized != 1) {
    taosMemoryFree(binDesc);
    return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
  }
  int32_t code = getHistogramBinDesc(pInfo, binDesc, binType, (bool)normalized);
  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(binDesc);
    return code;
  }
  taosMemoryFree(binDesc);

  return TSDB_CODE_SUCCESS;
}

static int32_t histogramFunctionImpl(SqlFunctionCtx* pCtx, bool isPartial) {
  SHistoFuncInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));

  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pCol = pInput->pData[0];

  int32_t type = pInput->pData[0]->info.type;

  int32_t start = pInput->startRowIndex;
  int32_t numOfRows = pInput->numOfRows;

  int32_t numOfElems = 0;
  for (int32_t i = start; i < numOfRows + start; ++i) {
    if (pCol->hasNull && colDataIsNull_f(pCol, i)) {
      continue;
    }

    numOfElems++;

    char*  data = colDataGetData(pCol, i);
    double v;
    GET_TYPED_DATA(v, double, type, data, typeGetTypeModFromColInfo(&pCol->info));

    for (int32_t k = 0; k < pInfo->numOfBins; ++k) {
      if (v > pInfo->bins[k].lower && v <= pInfo->bins[k].upper) {
        pInfo->bins[k].count++;
        pInfo->totalCount++;
        break;
      }
    }
  }

  if (!isPartial) {
    GET_RES_INFO(pCtx)->numOfRes = pInfo->numOfBins;
  } else {
    GET_RES_INFO(pCtx)->numOfRes = 1;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t histogramFunction(SqlFunctionCtx* pCtx) { return histogramFunctionImpl(pCtx, false); }

int32_t histogramFunctionPartial(SqlFunctionCtx* pCtx) { return histogramFunctionImpl(pCtx, true); }

static int32_t histogramTransferInfo(SHistoFuncInfo* pInput, SHistoFuncInfo* pOutput) {
  if (pInput->numOfBins < 0 || pInput->numOfBins > HISTOGRAM_MAX_BINS_NUM ||
      (pOutput->numOfBins != 0 &&
       (pOutput->numOfBins != pInput->numOfBins || pOutput->normalized != pInput->normalized))) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  pOutput->normalized = pInput->normalized;
  pOutput->numOfBins = pInput->numOfBins;
  pOutput->totalCount += pInput->totalCount;
  for (int32_t k = 0; k < pOutput->numOfBins; ++k) {
    pOutput->bins[k].lower = pInput->bins[k].lower;
    pOutput->bins[k].upper = pInput->bins[k].upper;
    pOutput->bins[k].count += pInput->bins[k].count;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t histogramFunctionMerge(SqlFunctionCtx* pCtx) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pCol = pInput->pData[0];
  if (pCol->info.type != TSDB_DATA_TYPE_BINARY) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  SHistoFuncInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));

  int32_t start = pInput->startRowIndex;

  for (int32_t i = start; i < start + pInput->numOfRows; ++i) {
    char*           data = colDataGetData(pCol, i);
    if (data == NULL || varDataLen(data) != getHistogramInfoSize()) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    SHistoFuncInfo* pInputInfo = (SHistoFuncInfo*)varDataVal(data);
    int32_t code = histogramTransferInfo(pInputInfo, pInfo);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  SET_VAL(GET_RES_INFO(pCtx), pInfo->numOfBins, pInfo->numOfBins);
  return TSDB_CODE_SUCCESS;
}

int32_t histogramFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SHistoFuncInfo*      pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  int32_t              slotId = pCtx->pExpr->base.resSchema.slotId;
  SColumnInfoData*     pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  int32_t              code = TSDB_CODE_SUCCESS;

  int32_t currentRow = pBlock->info.rows;
  if (NULL == pCol) {
    return TSDB_CODE_OUT_OF_RANGE;
  }

  if (pInfo->normalized) {
    for (uint64_t k = 0; k < pResInfo->numOfRes; ++k) {
      if (pInfo->totalCount != 0) {
        pInfo->bins[k].percentage = pInfo->bins[k].count / (double)pInfo->totalCount;
      } else {
        pInfo->bins[k].percentage = 0;
      }
    }
  }

  for (uint64_t i = 0; i < pResInfo->numOfRes; ++i) {
    int32_t len;
    char    buf[512] = {0};
    if (!pInfo->normalized) {
      len = snprintf(varDataVal(buf), sizeof(buf) - VARSTR_HEADER_SIZE,
                     "{\"lower_bin\":%g, \"upper_bin\":%g, \"count\":%" PRId64 "}", pInfo->bins[i].lower,
                     pInfo->bins[i].upper, pInfo->bins[i].count);
    } else {
      len = snprintf(varDataVal(buf), sizeof(buf) - VARSTR_HEADER_SIZE,
                     "{\"lower_bin\":%g, \"upper_bin\":%g, \"count\":%lf}", pInfo->bins[i].lower, pInfo->bins[i].upper,
                     pInfo->bins[i].percentage);
    }
    if (len < 0 || len >= (int32_t)(sizeof(buf) - VARSTR_HEADER_SIZE)) {
      return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
    }
    varDataSetLen(buf, len);
    code = colDataSetVal(pCol, currentRow, buf, false);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    currentRow++;
  }

  return code;
}

int32_t histogramPartialFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SHistoFuncInfo*      pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  int32_t              resultBytes = getHistogramInfoSize();
  char*                res = taosMemoryCalloc(resultBytes + VARSTR_HEADER_SIZE, sizeof(char));

  if (NULL == res) {
    return terrno;
  }
  (void)memcpy(varDataVal(res), pInfo, resultBytes);
  varDataSetLen(res, resultBytes);

  int32_t          slotId = pCtx->pExpr->base.resSchema.slotId;
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    code = terrno;
    goto _exit;
  }
  code = colDataSetVal(pCol, pBlock->info.rows, res, false);

_exit:
  taosMemoryFree(res);
  return code;
}

int32_t histogramCombine(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx) {
  SResultRowEntryInfo* pDResInfo = GET_RES_INFO(pDestCtx);
  SHistoFuncInfo*      pDBuf = GET_ROWCELL_INTERBUF(pDResInfo);

  SResultRowEntryInfo* pSResInfo = GET_RES_INFO(pSourceCtx);
  SHistoFuncInfo*      pSBuf = GET_ROWCELL_INTERBUF(pSResInfo);

  int32_t code = histogramTransferInfo(pSBuf, pDBuf);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  pDResInfo->numOfRes = TMAX(pDResInfo->numOfRes, pSResInfo->numOfRes);
  pDResInfo->isNullRes &= pSResInfo->isNullRes;
  return TSDB_CODE_SUCCESS;
}

int32_t getHLLInfoSize() { return (int32_t)sizeof(SHLLInfo); }

bool getHLLFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SHLLInfo);
  return true;
}

static uint8_t hllCountNum(void* data, int32_t bytes, int32_t* buk) {
  uint64_t hash = MurmurHash3_64(data, bytes);
  int32_t  index = hash & HLL_BUCKET_MASK;
  hash >>= HLL_BUCKET_BITS;
  hash |= ((uint64_t)1 << HLL_DATA_BITS);
  uint64_t bit = 1;
  uint8_t  count = 1;
  while ((hash & bit) == 0) {
    count++;
    bit <<= 1;
  }
  *buk = index;
  return count;
}

static void hllBucketHisto(uint8_t* buckets, int32_t* bucketHisto) {
  uint64_t* word = (uint64_t*)buckets;
  uint8_t*  bytes;

  for (int32_t j = 0; j < HLL_BUCKETS >> 3; j++) {
    if (*word == 0) {
      bucketHisto[0] += 8;
    } else {
      bytes = (uint8_t*)word;
      bucketHisto[bytes[0]]++;
      bucketHisto[bytes[1]]++;
      bucketHisto[bytes[2]]++;
      bucketHisto[bytes[3]]++;
      bucketHisto[bytes[4]]++;
      bucketHisto[bytes[5]]++;
      bucketHisto[bytes[6]]++;
      bucketHisto[bytes[7]]++;
    }
    word++;
  }
}
static double hllTau(double x) {
  if (x == 0. || x == 1.) return 0.;
  double zPrime;
  double y = 1.0;
  double z = 1 - x;
  do {
    x = sqrt(x);
    zPrime = z;
    y *= 0.5;
    z -= pow(1 - x, 2) * y;
  } while (zPrime != z);
  return z / 3;
}

static double hllSigma(double x) {
  if (x == 1.0) return INFINITY;
  double zPrime;
  double y = 1;
  double z = x;
  do {
    x *= x;
    zPrime = z;
    z += x * y;
    y += y;
  } while (zPrime != z);
  return z;
}

// estimate the cardinality, the algorithm refer this paper: "New cardinality estimation algorithms for HyperLogLog
// sketches"
static uint64_t hllCountCnt(uint8_t* buckets) {
  double  m = HLL_BUCKETS;
  int32_t buckethisto[64] = {0};
  hllBucketHisto(buckets, buckethisto);

  double z = m * hllTau((m - buckethisto[HLL_DATA_BITS + 1]) / (double)m);
  for (int j = HLL_DATA_BITS; j >= 1; --j) {
    z += buckethisto[j];
    z *= 0.5;
  }

  z += m * hllSigma(buckethisto[0] / (double)m);
  double E = (double)llroundl(HLL_ALPHA_INF * m * m / z);

  return (uint64_t)E;
}

int32_t hllFunction(SqlFunctionCtx* pCtx) {
  SHLLInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));

  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pCol = pInput->pData[0];

  int32_t type = pCol->info.type;
  int32_t bytes = pCol->info.bytes;

  int32_t start = pInput->startRowIndex;
  int32_t numOfRows = pInput->numOfRows;

  int32_t numOfElems = 0;
  if (IS_NULL_TYPE(type)) {
    goto _hll_over;
  }

  for (int32_t i = start; i < numOfRows + start; ++i) {
    if (pCol->hasNull && colDataIsNull_s(pCol, i)) {
      continue;
    }

    numOfElems++;

    char* data = colDataGetData(pCol, i);
    if (IS_VAR_DATA_TYPE(type)) {
      if (IS_STR_DATA_BLOB(type)) {
        bytes = blobDataLen(data);
        data = blobDataVal(data);
      } else {
        bytes = varDataLen(data);
        data = varDataVal(data);
      }
    }

    int32_t index = 0;
    uint8_t count = hllCountNum(data, bytes, &index);
    uint8_t oldcount = pInfo->buckets[index];
    if (count > oldcount) {
      pInfo->buckets[index] = count;
    }
  }

_hll_over:
  pInfo->totalCount += numOfElems;

  if (pInfo->totalCount == 0 && !tsCountAlwaysReturnValue) {
    SET_VAL(GET_RES_INFO(pCtx), 0, 1);
  } else {
    SET_VAL(GET_RES_INFO(pCtx), 1, 1);
  }

  return TSDB_CODE_SUCCESS;
}

static void hllTransferInfo(SHLLInfo* pInput, SHLLInfo* pOutput) {
  for (int32_t k = 0; k < HLL_BUCKETS; ++k) {
    if (pOutput->buckets[k] < pInput->buckets[k]) {
      pOutput->buckets[k] = pInput->buckets[k];
    }
  }
  pOutput->totalCount += pInput->totalCount;
}

int32_t hllFunctionMerge(SqlFunctionCtx* pCtx) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pCol = pInput->pData[0];

  if (IS_NULL_TYPE(pCol->info.type)) {
    if (tsCountAlwaysReturnValue) {
      SET_VAL(GET_RES_INFO(pCtx), 1, 1);
    } else {
      SET_VAL(GET_RES_INFO(pCtx), 0, 1);
    }
    return TSDB_CODE_SUCCESS;
  }

  if (pCol->info.type != TSDB_DATA_TYPE_BINARY) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  SHLLInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));

  int32_t start = pInput->startRowIndex;

  for (int32_t i = start; i < start + pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pCol, i)) continue;
    char*     data = colDataGetData(pCol, i);
    if (data == NULL || varDataLen(data) != sizeof(SHLLInfo)) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    SHLLInfo* pInputInfo = (SHLLInfo*)varDataVal(data);
    hllTransferInfo(pInputInfo, pInfo);
  }

  if (pInfo->totalCount == 0 && !tsCountAlwaysReturnValue) {
    SET_VAL(GET_RES_INFO(pCtx), 0, 1);
  } else {
    SET_VAL(GET_RES_INFO(pCtx), 1, 1);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t hllFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pInfo = GET_RES_INFO(pCtx);

  SHLLInfo* pHllInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  pHllInfo->result = hllCountCnt(pHllInfo->buckets);
  if (tsCountAlwaysReturnValue && pHllInfo->result == 0) {
    pInfo->numOfRes = 1;
  }

  return functionFinalize(pCtx, pBlock);
}

int32_t hllPartialFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SHLLInfo*            pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  int32_t              resultBytes = getHLLInfoSize();
  char*                res = taosMemoryCalloc(resultBytes + VARSTR_HEADER_SIZE, sizeof(char));

  if (NULL == res) {
    return terrno;
  }
  (void)memcpy(varDataVal(res), pInfo, resultBytes);
  varDataSetLen(res, resultBytes);

  int32_t          slotId = pCtx->pExpr->base.resSchema.slotId;
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    code = terrno;
    goto _exit;
  }

  code = colDataSetVal(pCol, pBlock->info.rows, res, false);

_exit:
  taosMemoryFree(res);
  return code;
}

int32_t hllCombine(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx) {
  SResultRowEntryInfo* pDResInfo = GET_RES_INFO(pDestCtx);
  SHLLInfo*            pDBuf = GET_ROWCELL_INTERBUF(pDResInfo);

  SResultRowEntryInfo* pSResInfo = GET_RES_INFO(pSourceCtx);
  SHLLInfo*            pSBuf = GET_ROWCELL_INTERBUF(pSResInfo);

  hllTransferInfo(pSBuf, pDBuf);
  pDResInfo->numOfRes = TMAX(pDResInfo->numOfRes, pSResInfo->numOfRes);
  pDResInfo->isNullRes &= pSResInfo->isNullRes;
  return TSDB_CODE_SUCCESS;
}

bool getStateFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SStateInfo);
  return true;
}

static int8_t getStateOpType(char* opStr) {
  int8_t opType;
  if (strncasecmp(opStr, "LT", 2) == 0) {
    opType = STATE_OPER_LT;
  } else if (strncasecmp(opStr, "GT", 2) == 0) {
    opType = STATE_OPER_GT;
  } else if (strncasecmp(opStr, "LE", 2) == 0) {
    opType = STATE_OPER_LE;
  } else if (strncasecmp(opStr, "GE", 2) == 0) {
    opType = STATE_OPER_GE;
  } else if (strncasecmp(opStr, "NE", 2) == 0) {
    opType = STATE_OPER_NE;
  } else if (strncasecmp(opStr, "EQ", 2) == 0) {
    opType = STATE_OPER_EQ;
  } else {
    opType = STATE_OPER_INVALID;
  }

  return opType;
}

static bool checkStateOp(int8_t op, SColumnInfoData* pCol, int32_t index, SVariant param) {
  char* data = colDataGetData(pCol, index);
  switch (pCol->info.type) {
    case TSDB_DATA_TYPE_TINYINT: {
      int8_t v = *(int8_t*)data;
      STATE_COMP(op, v, param);
      break;
    }
    case TSDB_DATA_TYPE_UTINYINT: {
      uint8_t v = *(uint8_t*)data;
      STATE_COMP(op, v, param);
      break;
    }
    case TSDB_DATA_TYPE_SMALLINT: {
      int16_t v = *(int16_t*)data;
      STATE_COMP(op, v, param);
      break;
    }
    case TSDB_DATA_TYPE_USMALLINT: {
      uint16_t v = *(uint16_t*)data;
      STATE_COMP(op, v, param);
      break;
    }
    case TSDB_DATA_TYPE_INT: {
      int32_t v = *(int32_t*)data;
      STATE_COMP(op, v, param);
      break;
    }
    case TSDB_DATA_TYPE_UINT: {
      uint32_t v = *(uint32_t*)data;
      STATE_COMP(op, v, param);
      break;
    }
    case TSDB_DATA_TYPE_BIGINT: {
      int64_t v = *(int64_t*)data;
      STATE_COMP(op, v, param);
      break;
    }
    case TSDB_DATA_TYPE_UBIGINT: {
      uint64_t v = *(uint64_t*)data;
      STATE_COMP(op, v, param);
      break;
    }
    case TSDB_DATA_TYPE_FLOAT: {
      float v = *(float*)data;
      STATE_COMP(op, v, param);
      break;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      double v = *(double*)data;
      STATE_COMP(op, v, param);
      break;
    }
    default: {
      return false;
    }
  }
  return false;
}

int32_t stateCountFunction(SqlFunctionCtx* pCtx) {
  int32_t              code = TSDB_CODE_SUCCESS;
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SStateInfo*          pInfo = GET_ROWCELL_INTERBUF(pResInfo);

  SInputColumnInfoData* pInput = &pCtx->input;

  SColumnInfoData* pInputCol = pInput->pData[0];

  int32_t          numOfElems = 0;
  SColumnInfoData* pOutput = (SColumnInfoData*)pCtx->pOutput;

  int8_t op = getStateOpType(varDataVal(pCtx->param[1].param.pz));
  if (STATE_OPER_INVALID == op) {
    return 0;
  }

  for (int32_t i = pInput->startRowIndex; i < pInput->numOfRows + pInput->startRowIndex; i += 1) {
    numOfElems++;

    if (colDataIsNull_f(pInputCol, i)) {
      // The input index is not the output index: pCtx->offset is the first
      // output slot owned by this call, and numOfElems counts the rows this
      // call has consumed. Marking the NULL at the input index leaves the
      // real output slot uninitialized.
      colDataSetNULL(pOutput, pCtx->offset + numOfElems - 1);
      // handle selectivity
      if (pCtx->subsidiaries.num > 0) {
        code = appendSelectivityValue(pCtx, i, pCtx->offset + numOfElems - 1);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
      }
      continue;
    }

    bool ret = checkStateOp(op, pInputCol, i, pCtx->param[2].param);

    int64_t output = -1;
    if (ret) {
      output = ++pInfo->count;
    } else {
      pInfo->count = 0;
    }
    code = colDataSetVal(pOutput, pCtx->offset + numOfElems - 1, (char*)&output, false);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }

    // handle selectivity
    if (pCtx->subsidiaries.num > 0) {
      code = appendSelectivityValue(pCtx, i, pCtx->offset + numOfElems - 1);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
  }

  pResInfo->numOfRes = numOfElems;
  return TSDB_CODE_SUCCESS;
}

static FORCE_INLINE int32_t validateStrictTimelineTs(TSKEY ts, bool tsIsNull, bool* pSeenPrev, TSKEY* pPrevTs,
                                                     int8_t* pTsOrder) {
  if (tsIsNull) {
    return TSDB_CODE_FUNC_INVALID_TIMELINE;
  }

  if (!(*pSeenPrev)) {
    *pSeenPrev = true;
    *pPrevTs = ts;
    return TSDB_CODE_SUCCESS;
  }

  if (ts == *pPrevTs) {
    return TSDB_CODE_FUNC_DUP_TIMESTAMP;
  }

  if (*pTsOrder == 0) {
    *pTsOrder = (ts > *pPrevTs) ? TSDB_ORDER_ASC : TSDB_ORDER_DESC;
  }

  if ((*pTsOrder == TSDB_ORDER_DESC && ts > *pPrevTs) || (*pTsOrder != TSDB_ORDER_DESC && ts < *pPrevTs)) {
    return TSDB_CODE_FUNC_INVALID_TIMELINE;
  }

  *pPrevTs = ts;
  return TSDB_CODE_SUCCESS;
}

int32_t stateDurationFunction(SqlFunctionCtx* pCtx) {
  int32_t              code = TSDB_CODE_SUCCESS;
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SStateInfo*          pInfo = GET_ROWCELL_INTERBUF(pResInfo);

  SInputColumnInfoData* pInput = &pCtx->input;
  TSKEY*                tsList = (int64_t*)pInput->pPTS->pData;

  SColumnInfoData* pInputCol = pInput->pData[0];

  int32_t          numOfElems = 0;
  SColumnInfoData* pOutput = (SColumnInfoData*)pCtx->pOutput;

  // TODO: process timeUnit for different db precisions
  int32_t timeUnit = 1;
  if (pCtx->numOfParams == 5) {  // TODO: param number incorrect
    timeUnit = pCtx->param[3].param.i;
  }

  int8_t op = getStateOpType(varDataVal(pCtx->param[1].param.pz));
  if (STATE_OPER_INVALID == op) {
    return TSDB_CODE_INVALID_PARA;
  }

  for (int32_t i = pInput->startRowIndex; i < pInput->numOfRows + pInput->startRowIndex; i += 1) {
    bool tsIsNull = pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, i);
    code = validateStrictTimelineTs(tsList[i], tsIsNull, &pInfo->isPrevTsSet, &pInfo->prevTs, &pInfo->tsOrder);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    numOfElems++;

    if (colDataIsNull_f(pInputCol, i)) {
      // See stateCountFunction: the NULL belongs to the output slot for this
      // consumed row, not to the input row index.
      colDataSetNULL(pOutput, pCtx->offset + numOfElems - 1);
      // handle selectivity
      if (pCtx->subsidiaries.num > 0) {
        code = appendSelectivityValue(pCtx, i, pCtx->offset + numOfElems - 1);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
      }
      continue;
    }

    bool    ret = checkStateOp(op, pInputCol, i, pCtx->param[2].param);
    int64_t output = -1;
    if (ret) {
      if (pInfo->durationStart == 0) {
        output = 0;
        pInfo->durationStart = tsList[i];
      } else {
        output = (tsList[i] - pInfo->durationStart) / timeUnit;
      }
    } else {
      pInfo->durationStart = 0;
    }
    code = colDataSetVal(pOutput, pCtx->offset + numOfElems - 1, (char*)&output, false);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }

    // handle selectivity
    if (pCtx->subsidiaries.num > 0) {
      code = appendSelectivityValue(pCtx, i, pCtx->offset + numOfElems - 1);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
  }

  pResInfo->numOfRes = numOfElems;
  return TSDB_CODE_SUCCESS;
}

bool getCsumFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SSumRes);
  return true;
}

static int32_t csumAccumulateInput(SqlFunctionCtx* pCtx, int32_t* pNumOfElems, bool* pOverflow) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pInputCol = pInput->pData[0];
  SColumnInfoData*      pOutput = (SColumnInfoData*)pCtx->pOutput;
  SSumRes*              pSumRes = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  int32_t               type = pInputCol->info.type;
  STypeMod              typeMod = typeGetTypeModFromColInfo(&pInputCol->info);

  *pNumOfElems = 0;
  *pOverflow = pSumRes->overflow;
  for (int32_t i = pInput->startRowIndex; i < pInput->numOfRows + pInput->startRowIndex; ++i) {
    if (colDataIsNull_f(pInputCol, i)) {
      continue;
    }

    char* pResult = NULL;
    char* pData = colDataGetData(pInputCol, i);
    if (!*pOverflow && IS_SIGNED_NUMERIC_TYPE(type)) {
      int64_t value;
      GET_TYPED_DATA(value, int64_t, type, pData, typeMod);
      // Preserve csum's historical two's-complement wraparound semantics for integers.
      pSumRes->isum = (int64_t)((uint64_t)pSumRes->isum + (uint64_t)value);
      pResult = (char*)&pSumRes->isum;
    } else if (!*pOverflow && IS_UNSIGNED_NUMERIC_TYPE(type)) {
      uint64_t value;
      GET_TYPED_DATA(value, uint64_t, type, pData, typeMod);
      pSumRes->usum += value;
      pResult = (char*)&pSumRes->usum;
    } else if (!*pOverflow && IS_FLOAT_TYPE(type)) {
      double value;
      GET_TYPED_DATA(value, double, type, pData, typeMod);
      double newSum = pSumRes->dsum + value;
      if (isinf(newSum) || isnan(newSum)) {
        *pOverflow = true;
        pSumRes->overflow = true;
      } else {
        pSumRes->dsum = newSum;
        pResult = (char*)&pSumRes->dsum;
      }
    }

    if (pResult != NULL) {
      pSumRes->hasResult = true;
    }

    if (pOutput != NULL) {
      int32_t pos = pCtx->offset + *pNumOfElems;
      if (*pOverflow) {
        int32_t code = colDataSetVal(pOutput, pos, NULL, true);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
      } else if (pResult != NULL) {
        int32_t code = colDataSetVal(pOutput, pos, pResult, false);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
      }

      // Subsidiaries are row-wise outputs and only have a destination position
      // in indefinite-row mode. Window output columns are copied by the operator.
      if (pCtx->subsidiaries.num > 0) {
        int32_t code = appendSelectivityValue(pCtx, i, pos);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
      }
    }

    ++*pNumOfElems;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t csumFunction(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SSumRes* pSumRes = GET_ROWCELL_INTERBUF(pResInfo);
  int32_t numOfElems = 0;
  bool    overflow = false;
  int32_t code = csumAccumulateInput(pCtx, &numOfElems, &overflow);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  if (pCtx->pOutput == NULL) {
    // In aggregate/window mode numOfRes is the number of result rows, not the
    // number of consumed inputs. Like SUM via SET_VAL, CSUM produces at most one
    // result row; hasResult separately persists non-NULL input across page calls.
    pResInfo->numOfRes = overflow ? 0 : (pSumRes->hasResult ? 1 : 0);
    pResInfo->isNullRes = overflow || !pSumRes->hasResult;
  } else {
    // Indefinite-row mode writes one output for each non-NULL input row.
    pResInfo->numOfRes = numOfElems;
  }
  return TSDB_CODE_SUCCESS;
}

bool getMavgFuncEnv(SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SMavgInfo) + MAVG_MAX_POINTS_NUM * sizeof(double);
  return true;
}

int32_t mavgFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SMavgInfo* pInfo = GET_ROWCELL_INTERBUF(pResultInfo);
  pInfo->pos = 0;
  pInfo->sum = 0;
  pInfo->prevTs = -1;
  pInfo->isPrevTsSet = false;
  pInfo->numOfPoints = pCtx->param[1].param.i;
  if (pInfo->numOfPoints < 1 || pInfo->numOfPoints > MAVG_MAX_POINTS_NUM) {
    return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
  }
  pInfo->pointsMeet = false;

  return TSDB_CODE_SUCCESS;
}

int32_t mavgFunction(SqlFunctionCtx* pCtx) {
  int32_t              code = TSDB_CODE_SUCCESS;
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SMavgInfo*           pInfo = GET_ROWCELL_INTERBUF(pResInfo);

  SInputColumnInfoData* pInput = &pCtx->input;

  SColumnInfoData* pInputCol = pInput->pData[0];
  SColumnInfoData* pOutput = (SColumnInfoData*)pCtx->pOutput;

  int32_t numOfElems = 0;
  int32_t type = pInputCol->info.type;
  int32_t startOffset = pCtx->offset;
  for (int32_t i = pInput->startRowIndex; i < pInput->numOfRows + pInput->startRowIndex; i += 1) {
    int32_t pos = startOffset + numOfElems;
    if (colDataIsNull_f(pInputCol, i)) {
      // colDataSetNULL(pOutput, i);
      continue;
    }

    char*  data = colDataGetData(pInputCol, i);
    double v;
    GET_TYPED_DATA(v, double, type, data, typeGetTypeModFromColInfo(&pInputCol->info));

    if (!pInfo->pointsMeet && (pInfo->pos < pInfo->numOfPoints - 1)) {
      pInfo->points[pInfo->pos] = v;
      pInfo->sum += v;
    } else {
      if (!pInfo->pointsMeet && (pInfo->pos == pInfo->numOfPoints - 1)) {
        pInfo->sum += v;
        pInfo->pointsMeet = true;
      } else {
        pInfo->sum = pInfo->sum + v - pInfo->points[pInfo->pos];
      }

      pInfo->points[pInfo->pos] = v;
      double result = pInfo->sum / pInfo->numOfPoints;
      // check for overflow
      if (isinf(result) || isnan(result)) {
        colDataSetNULL(pOutput, pos);
      } else {
        code = colDataSetVal(pOutput, pos, (char*)&result, false);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
      }

      // handle selectivity
      if (pCtx->subsidiaries.num > 0) {
        code = appendSelectivityValue(pCtx, i, pos);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
      }

      numOfElems++;
    }

    pInfo->pos++;
    if (pInfo->pos == pInfo->numOfPoints) {
      pInfo->pos = 0;
    }
  }

  pResInfo->numOfRes = numOfElems;
  return TSDB_CODE_SUCCESS;
}

enum {
  SAMPLE_FIRST, SAMPLE_LAST, SAMPLE_MIN, SAMPLE_MAX, SAMPLE_MATCH,
  SAMPLE_REQUIRED
};

typedef struct {
  int64_t   row;
  TSKEY     ts;
  int32_t   blockRow;
  bool      isNull;
  bool      hasKey;
  uint8_t   excluded : 1;
  uint8_t   matches : 1;
} SSamplePoint;

typedef struct {
  STuplePos pos;
  bool      saved;
} SSampleTuple;

typedef struct {
  int32_t       width;
  int32_t       selectors;
  __compar_fn_t compare;
} SSampleMetric;

typedef struct {
  int64_t row;
  int32_t slot;
} SSampleMember;

typedef struct SSampleRuntime {
  int32_t       numMetrics;
  int32_t       tupleOffset;
  int32_t       keyWidth;
  __compar_fn_t keyCompare;
  SSampleMember* members;
  SSampleMetric metrics[];
} SSampleRuntime;

typedef struct {
  int64_t      rows;  // Per-group row ID distinguishes equal timestamps.
  int32_t      width;
  int32_t      keyWidth;
  int32_t      roles;
  int32_t      required;
  bool         reuseTuples;
  bool         matches;
  SSamplePoint points[];
} SSelectedSample;

void sampleReuseWindowTuples(SResultRowEntryInfo* entry) {
  SSelectedSample* state = GET_ROWCELL_INTERBUF(entry);
  state->reuseTuples = true;
}

static SSampleTuple* sampleTuples(SqlFunctionCtx* ctx, SSelectedSample* state) {
  return (SSampleTuple*)((char*)state + ctx->sampleRuntime->tupleOffset);
}

// Extra metrics may have different alignments in the same group buffer.
static size_t sampleValueStride(size_t width) {
  return (width + 7) & ~(size_t)7;
}

static char* selectedSampleValue(SSelectedSample* state, int32_t slot) {
  char* data = (char*)&state->points[state->roles];
  return data + (size_t)slot * sampleValueStride(state->width);
}

static char* selectedSampleKey(SSelectedSample* state, int32_t slot) {
  return selectedSampleValue(state, state->roles) +
         (size_t)slot * sampleValueStride(state->keyWidth);
}

static int32_t saveSamplePoint(SqlFunctionCtx* ctx, SSelectedSample* state,
                               int32_t slot, int32_t i, TSKEY ts, char* value) {
  SSamplePoint* point = &state->points[slot];
  int8_t type = ctx->resDataInfo.type;
  int32_t bytes = 0;
  if (value) {
    bytes = IS_VAR_DATA_TYPE(type) ? calcStrBytesByType(type, value)
                                   : tDataTypes[type].bytes;
    if (bytes > state->width) return getFuncInputBufferError(ctx, bytes, 0);
  }
  if (state->keyWidth) {
    SColumnInfoData* key = ctx->input.pData[ctx->numOfParams - 1];
    point->hasKey = !colDataIsNull_s(key, i);
    if (point->hasKey) {
      char* data = colDataGetData(key, i);
      int32_t len = IS_VAR_DATA_TYPE(key->info.type)
                        ? calcStrBytesByType(key->info.type, data)
                        : tDataTypes[key->info.type].bytes;
      if (len > state->keyWidth) {
        return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
      }
      memcpy(selectedSampleKey(state, slot), data, len);
    }
  }
  point->blockRow = i;
  if (value) memcpy(selectedSampleValue(state, slot), value, bytes);
  point->matches = state->matches;
  point->ts = ts;
  point->row = state->rows;
  point->isNull = value == NULL;
  return TSDB_CODE_SUCCESS;
}

static bool samplePrefersRow(SqlFunctionCtx* ctx, SSelectedSample* state,
                             int32_t slot, int32_t row, TSKEY ts, bool first) {
  const SSamplePoint* point = &state->points[slot];
  if (!point->row) return true;
  if (ts != point->ts) return first ? ts < point->ts : ts > point->ts;
  if (!state->keyWidth) return false;

  SColumnInfoData* key = ctx->input.pData[ctx->numOfParams - 1];
  bool hasKey = !colDataIsNull_s(key, row);
  if (hasKey != point->hasKey) return first ? !hasKey : hasKey;
  if (!hasKey) return false;

  const char* saved = selectedSampleKey(state, slot);
  int32_t order = ctx->sampleRuntime->keyCompare(colDataGetData(key, row),
                                                 saved);
  return first ? order < 0 : order > 0;
}

enum { SAMPLE_METRIC_ARGS = 3 };

static int32_t sampleMetricArg(int32_t metric) {
  return metric * SAMPLE_METRIC_ARGS;
}

static int32_t selectSampleExtrema(SqlFunctionCtx* ctx, SSelectedSample* state,
                                   int32_t base, int32_t row, TSKEY ts,
                                   SColumnInfoData* col, char* primary,
                                   char* saved, int32_t width) {
  char* value = colDataGetData(col, row);
  int8_t type = col->info.type;
  int32_t bytes = IS_VAR_DATA_TYPE(type) ? calcStrBytesByType(type, value)
                                         : tDataTypes[type].bytes;
  int32_t m = base / SAMPLE_REQUIRED;
  if (bytes > width) {
    return columnBufferError(ctx, getFuncParamCol(ctx, sampleMetricArg(m)),
                             bytes);
  }
  const SSampleMetric* metric = &ctx->sampleRuntime->metrics[m];
  __compar_fn_t compare = metric->compare;
  for (int32_t role = SAMPLE_MIN; role <= SAMPLE_MAX; ++role) {
    int32_t flag = role == SAMPLE_MIN ? SAMPLE_SELECT_MIN : SAMPLE_SELECT_MAX;
    if (!(metric->selectors & flag)) continue;
    int32_t slot = base + role;
    size_t offset = (role - SAMPLE_MIN) * sampleValueStride(width);
    char* old = base ? saved + offset : selectedSampleValue(state, slot);
    if (state->points[slot].row) {
      int32_t cmp = compare(value, old);
      if ((role == SAMPLE_MIN && cmp > 0) || (role == SAMPLE_MAX && cmp < 0) ||
          (cmp == 0 && !samplePrefersRow(ctx, state, slot, row, ts, true))) {
        continue;
      }
    }
    QRY_ERR_RET(saveSamplePoint(ctx, state, slot, row, ts, primary));
    if (base) memcpy(old, value, bytes);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t compareSampleMembers(const void* lhs, const void* rhs) {
  const SSampleMember* a = lhs;
  const SSampleMember* b = rhs;
  if (a->row != b->row) return a->row < b->row ? -1 : 1;
  return a->slot - b->slot;
}

static int32_t finishSampleBlock(SqlFunctionCtx* ctx, SSelectedSample* state,
                                 int64_t previousRows) {
  SSampleRuntime* runtime = ctx->sampleRuntime;
  SSampleTuple* tuples = sampleTuples(ctx, state);
  bool changed = false;
  for (int32_t i = 0; i < state->roles; ++i) {
    SSamplePoint* point = &state->points[i];
    if (point->row <= previousRows) continue;
    changed = true;
    if (ctx->subsidiaries.num == 0) continue;
    SSampleTuple* tuple = &tuples[i];
    int32_t row = point->blockRow;
    if (tuple->saved) {
      QRY_ERR_RET(updateTupleData(ctx, row, ctx->pSrcBlock, &tuple->pos));
    } else {
      QRY_ERR_RET(saveTupleData(ctx, row, ctx->pSrcBlock, &tuple->pos));
      tuple->saved = true;
    }
  }
  if (changed) {
    SSampleMember* members = runtime->members;
    int32_t count = 0;
    // A later block can replace a matching extremum or last point.
    // Keep the earliest match available until the final winners are known.
    for (int32_t base = 0; base < state->roles; base += SAMPLE_REQUIRED) {
      bool covered = false;
      for (int32_t role = 0; role < SAMPLE_REQUIRED; ++role) {
        int32_t slot = base + role;
        SSamplePoint* point = &state->points[slot];
        if (!point->row) continue;
        if (role == SAMPLE_MATCH && covered) {
          point->excluded = true;
          continue;
        }
        members[count++] = (SSampleMember){point->row, slot};
        covered |= point->matches;
      }
    }
    taosSort(members, count, sizeof(*members), compareSampleMembers);
    state->required = 0;
    for (int32_t i = 0; i < count; ++i) {
      SSamplePoint* point = &state->points[members[i].slot];
      point->excluded = i > 0 && members[i].row == members[i - 1].row;
      if (!point->excluded) {
        ++state->required;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t initSampleRuntime(SqlFunctionCtx* ctx);

int32_t sampleM4Function(SqlFunctionCtx* ctx) {
  if (!ctx->input.pData || !ctx->input.pData[0]) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (!ctx->sampleRuntime) QRY_ERR_RET(initSampleRuntime(ctx));
  SResultRowEntryInfo* res = GET_RES_INFO(ctx);
  SSelectedSample* state = GET_ROWCELL_INTERBUF(res);
  SInputColumnInfoData* input = &ctx->input;
  int32_t tsArg = ctx->numOfParams - 1 - (state->keyWidth > 0);
  SColumnInfoData* times = input->pData[tsArg];
  if (!times || times->info.type != TSDB_DATA_TYPE_TIMESTAMP) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }
  if (state->keyWidth && !input->pData[tsArg + 1]) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }
  int32_t metrics = state->roles / SAMPLE_REQUIRED;
  SColumnInfoData* col = input->pData[0];
  for (int32_t m = 1; m < metrics; ++m) {
    if (!input->pData[sampleMetricArg(m)]) return TSDB_CODE_QRY_INVALID_INPUT;
  }
  int64_t previousRows = state->rows;
  for (int32_t i = input->startRowIndex;
       i < input->startRowIndex + input->numOfRows; ++i) {
    if (colDataIsNull_s(times, i)) continue;
    ++state->rows;
    TSKEY ts = getRowPTs(times, i);
    char* v = colDataIsNull_s(col, i) ? NULL : colDataGetData(col, i);
    char* saved = selectedSampleKey(state, state->roles);
    for (int32_t m = 0; m < metrics; ++m) {
      int32_t arg = sampleMetricArg(m);
      int32_t base = m * SAMPLE_REQUIRED;
      SColumnInfoData* metric = input->pData[arg];
      SColumnInfoData* pred = input->pData[arg + 2];
      state->matches = pred && pred->info.type == TSDB_DATA_TYPE_BOOL &&
                       !colDataIsNull_s(pred, i) && *colDataGetData(pred, i);
      if (state->matches &&
          samplePrefersRow(ctx, state, base + SAMPLE_MATCH, i, ts, true)) {
        QRY_ERR_RET(saveSamplePoint(ctx, state, base + SAMPLE_MATCH, i, ts, v));
      }
      const SSampleMetric* config = &ctx->sampleRuntime->metrics[m];
      int32_t width = config->width;
      int32_t mask = config->selectors;
      if (mask && !colDataIsNull_s(metric, i)) {
        if ((mask & SAMPLE_SELECT_FIRST) &&
            samplePrefersRow(ctx, state, base, i, ts, true)) {
          QRY_ERR_RET(saveSamplePoint(ctx, state, base, i, ts, v));
        }
        int32_t last = base + SAMPLE_LAST;
        if ((mask & SAMPLE_SELECT_LAST) &&
            samplePrefersRow(ctx, state, last, i, ts, false)) {
          QRY_ERR_RET(saveSamplePoint(ctx, state, last, i, ts, v));
        }
        if (mask & (SAMPLE_SELECT_MIN | SAMPLE_SELECT_MAX)) {
          QRY_ERR_RET(selectSampleExtrema(ctx, state, base, i, ts, metric, v,
                                          saved, width));
        }
      }
      if (m) saved += 2 * sampleValueStride(width);
    }
  }
  QRY_ERR_RET(finishSampleBlock(ctx, state, previousRows));
  res->numOfRes = state->required;
  return TSDB_CODE_SUCCESS;
}

static int32_t emitSamplePoint(SqlFunctionCtx* ctx, SSelectedSample* state,
                               int32_t slot, SColumnInfoData* col,
                               SSDataBlock* block, int32_t row) {
  SSamplePoint* p = &state->points[slot];
  QRY_ERR_RET(colDataSetVal(col, row, selectedSampleValue(state, slot),
                            p->isNull));
  return setSelectivityValue(ctx, block, &sampleTuples(ctx, state)[slot].pos,
                             row);
}

int32_t sampleM4Finalize(SqlFunctionCtx* ctx, SSDataBlock* block) {
  if (!ctx->sampleRuntime) QRY_ERR_RET(initSampleRuntime(ctx));
  SResultRowEntryInfo* res = GET_RES_INFO(ctx);
  SSelectedSample* state = GET_ROWCELL_INTERBUF(res);
  int32_t slotId = ctx->pExpr->base.resSchema.slotId;
  SColumnInfoData* col = taosArrayGet(block->pDataBlock, slotId);
  if (!col) return TSDB_CODE_OUT_OF_RANGE;
  res->complete = true;
  int32_t row = block->info.rows;
  if (!res->numOfRes) return TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < state->roles; ++i) {
    int64_t id = state->points[i].row;
    if (!id || state->points[i].excluded) continue;
    QRY_ERR_RET(emitSamplePoint(ctx, state, i, col, block, row++));
  }
  return TSDB_CODE_SUCCESS;
}

bool getSampleM4FuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  int32_t args = LIST_LENGTH(pFunc->pParameterList) - pFunc->hasPk;
  if (args < 4 || (args - 1) % SAMPLE_METRIC_ARGS) {
    terrno = TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    return false;
  }
  SExprNode* col = (SExprNode*)nodesListGetNode(pFunc->pParameterList, 0);
  if (!col || col->resType.bytes <= 0) {
    terrno = TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    return false;
  }
  int32_t colBytes = getMaxValueBytes(col->resType.type, col->resType.bytes);
  int32_t metrics = (args - 1) / SAMPLE_METRIC_ARGS;
  int64_t roles = (int64_t)metrics * SAMPLE_REQUIRED;
  int64_t calcMemSize = sizeof(SSelectedSample) + roles *
      (sampleValueStride(colBytes) + sizeof(SSamplePoint) +
       sizeof(SSampleTuple));
  if (calcMemSize > INT32_MAX) {
    terrno = TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    return false;
  }
  if (pFunc->hasPk) {
    if (pFunc->pkBytes <= 0) {
      terrno = TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
      return false;
    }
    calcMemSize += (int64_t)roles * sampleValueStride(pFunc->pkBytes);
  }
  for (int32_t m = 1; m < metrics; ++m) {
    SExprNode* expr = (SExprNode*)nodesListGetNode(pFunc->pParameterList,
                                                  sampleMetricArg(m));
    if (expr == NULL || expr->resType.bytes <= 0) {
      terrno = TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
      return false;
    }
    SDataType type = expr->resType;
    int32_t bytes = getMaxValueBytes(type.type, type.bytes);
    calcMemSize += 2LL * sampleValueStride(bytes);
  }
  if (calcMemSize > INT32_MAX) {
    terrno = TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    return false;
  }
  pEnv->calcMemSize = (int32_t)calcMemSize;
  return true;
}

static int32_t initSampleRuntime(SqlFunctionCtx* ctx) {
  const tExprNode* expr = getFuncExpr(ctx);
  SFunctionNode* func = expr ? expr->_function.pFunctNode : NULL;
  if (!func || LIST_LENGTH(func->pParameterList) != ctx->numOfParams) {
    return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
  }
  int32_t args = ctx->numOfParams - func->hasPk;
  SFuncExecEnv env = {0};
  if (!getSampleM4FuncEnv(func, &env) ||
      env.calcMemSize != ctx->resDataInfo.interBufSize) {
    return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
  }
  int32_t metrics = (args - 1) / SAMPLE_METRIC_ARGS;
  int32_t roles = metrics * SAMPLE_REQUIRED;
  size_t offset = sampleValueStride(sizeof(SSampleRuntime) +
                                    metrics * sizeof(SSampleMetric));
  size_t size = offset + roles * sizeof(SSampleMember);
  SSampleRuntime* rt = taosMemoryCalloc(1, size);
  if (!rt) return terrno;
  rt->numMetrics = metrics;
  rt->members = (SSampleMember*)((char*)rt + offset);
  rt->tupleOffset = env.calcMemSize - roles * sizeof(SSampleTuple);
  if (func->hasPk) {
    rt->keyWidth = func->pkBytes;
    const SColumnNode* key = getFuncParamCol(ctx, args);
    if (!key) goto invalid;
    rt->keyCompare = getWindowKeyComparFunc(key->node.resType.type,
                                           TSDB_ORDER_ASC);
  }
  for (int32_t m = 0; m < metrics; ++m) {
    int32_t arg = sampleMetricArg(m);
    SFunctParam* selector = &ctx->param[arg + 1];
    if (selector->type != FUNC_PARAM_TYPE_VALUE ||
        selector->param.nType != TSDB_DATA_TYPE_VARCHAR) {
      taosMemoryFree(rt);
      return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
    }
    SSampleMetric* metric = &rt->metrics[m];
    metric->selectors = fmSampleSelectors(selector->param.pz);
    if (metric->selectors == SAMPLE_SELECT_INVALID) goto invalid;
    const SExprNode* node =
        (const SExprNode*)nodesListGetNode(func->pParameterList, arg);
    SDataType type = node->resType;
    metric->width = getMaxValueBytes(type.type, type.bytes);
    if (metric->selectors & (SAMPLE_SELECT_MIN | SAMPLE_SELECT_MAX)) {
      metric->compare = getWindowKeyComparFunc(type.type, TSDB_ORDER_ASC);
    }
  }
  ctx->sampleRuntime = rt;
  return TSDB_CODE_SUCCESS;

invalid:
  taosMemoryFree(rt);
  return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
}

int32_t sampleM4FunctionSetup(SqlFunctionCtx* pCtx,
                              SResultRowEntryInfo* pResultInfo) {
  if (!pCtx->sampleRuntime) QRY_ERR_RET(initSampleRuntime(pCtx));
  if (pResultInfo->initialized) return TSDB_CODE_SUCCESS;
  SSampleRuntime* rt = pCtx->sampleRuntime;
  SSelectedSample* state = GET_ROWCELL_INTERBUF(pResultInfo);
  if (state->reuseTuples) {
    // A reused window row retains only its own disk tuple slots.
    initResultRowEntry(pResultInfo, rt->tupleOffset);
  } else {
    QRY_ERR_RET(functionSetup(pCtx, pResultInfo));
  }
  state->roles = rt->numMetrics * SAMPLE_REQUIRED;
  state->width = rt->metrics[0].width;
  state->keyWidth = rt->keyWidth;
  return TSDB_CODE_SUCCESS;
}

static SSampleInfo* getSampleOutputInfo(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SSampleInfo*         pInfo = GET_ROWCELL_INTERBUF(pResInfo);

  pInfo->data = (char*)pInfo + sizeof(SSampleInfo);
  pInfo->tuplePos = (STuplePos*)(pInfo->data +
                               pInfo->samples * pInfo->colBytes);

  return pInfo;
}

bool getSampleFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  SColumnNode* pCol = (SColumnNode*)nodesListGetNode(pFunc->pParameterList, 0);
  SValueNode*  pVal = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 1);
  if (pCol == NULL || pVal == NULL || pVal->datum.i < 1 ||
      pVal->datum.i > SAMPLE_QUERY_LIMIT || pCol->node.resType.bytes <= 0) {
    terrno = TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    return false;
  }
  int32_t colBytes = getMaxValueBytes(pCol->node.resType.type,
                                      pCol->node.resType.bytes);
  int64_t calcMemSize = sizeof(SSampleInfo) +
                        pVal->datum.i * ((int64_t)colBytes + sizeof(STuplePos));
  if (calcMemSize > INT32_MAX) {
    terrno = TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    return false;
  }
  pEnv->calcMemSize = (int32_t)calcMemSize;
  return true;
}

int32_t sampleFunctionSetup(SqlFunctionCtx* pCtx,
                            SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (pCtx->numOfParams < 2 || pCtx->param[1].type != FUNC_PARAM_TYPE_VALUE || pCtx->param[1].param.i < 1 ||
      pCtx->param[1].param.i > SAMPLE_QUERY_LIMIT || getFuncFirstParamColBytes(pCtx) <= 0) {
    return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  taosSeedRand(taosSafeRand());

  SSampleInfo* pInfo = GET_ROWCELL_INTERBUF(pResultInfo);
  pInfo->samples = pCtx->param[1].param.i;
  pInfo->totalPoints = 0;
  pInfo->numSampled = 0;
  pInfo->colType = pCtx->resDataInfo.type;
  // The reservoir stride must match the env sizing (getSampleFuncEnv), which follows the
  // first parameter's planned width.  That width may exceed the function result schema for
  // a virtual table column widened to carry full source values.
  int32_t colBytes = getMaxValueBytes(pCtx->resDataInfo.type, getFuncFirstParamColBytes(pCtx));
  if (colBytes <= 0) {
    return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
  }
  pInfo->colBytes = colBytes;
  pInfo->nullTuplePos.pageId = -1;
  pInfo->nullTupleSaved = false;
  pInfo->data = (char*)pInfo + sizeof(SSampleInfo);
  pInfo->tuplePos = (STuplePos*)((char*)pInfo + sizeof(SSampleInfo) + pInfo->samples * pInfo->colBytes);

  return TSDB_CODE_SUCCESS;
}

static int32_t sampleAssignResult(SqlFunctionCtx* pCtx, SSampleInfo* pInfo,
                                  char* data, int32_t index) {
  // Reservoir slots are exactly colBytes wide; a virtual table column may carry a value
  // wider than declared (the full source value is returned by design) -- refuse to overrun.
  if (IS_VAR_DATA_TYPE(pInfo->colType)) {
    int32_t bytes = calcStrBytesByType(pInfo->colType, data);
    if (bytes > pInfo->colBytes) {
      int32_t code = getFuncInputBufferError(pCtx, bytes, 0);
      qError("sample value needs %d bytes, slot width is %d, code:0x%x(%s)",
             bytes, pInfo->colBytes, (uint32_t)code, tstrerror(code));
      return code;
    }
  }
  assignVal(pInfo->data + index * pInfo->colBytes, data, pInfo->colBytes, pInfo->colType);
  return TSDB_CODE_SUCCESS;
}

static int32_t doReservoirSample(SqlFunctionCtx* pCtx, SSampleInfo* pInfo, char* data, int32_t index) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (pInfo->numSampled < pInfo->samples) {
    code = sampleAssignResult(pCtx, pInfo, data, pInfo->numSampled);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    if (pCtx->subsidiaries.num > 0) {
      code = saveTupleData(pCtx, index, pCtx->pSrcBlock, &pInfo->tuplePos[pInfo->numSampled]);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
    }
    pInfo->numSampled++;
    // Count the point only once it is reflected in the reservoir, so a failed assign
    // leaves totalPoints consistent with the stored samples.
    pInfo->totalPoints++;
  } else {
    int32_t j = (int32_t)(taosRand() % (uint64_t)(pInfo->totalPoints + 1));
    if (j < pInfo->samples) {
      code = sampleAssignResult(pCtx, pInfo, data, j);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      if (pCtx->subsidiaries.num > 0) {
        code = updateTupleData(pCtx, index, pCtx->pSrcBlock, &pInfo->tuplePos[j]);
        if (code != TSDB_CODE_SUCCESS) {
          return code;
        }
      }
    }
    pInfo->totalPoints++;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t sampleFunction(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SSampleInfo*         pInfo = getSampleOutputInfo(pCtx);

  SInputColumnInfoData* pInput = &pCtx->input;

  SColumnInfoData* pInputCol = pInput->pData[0];
  for (int32_t i = pInput->startRowIndex; i < pInput->numOfRows + pInput->startRowIndex; i += 1) {
    if (colDataIsNull_s(pInputCol, i)) {
      continue;
    }

    char*   data = colDataGetData(pInputCol, i);
    int32_t code = doReservoirSample(pCtx, pInfo, data, i);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }

  if (pInfo->numSampled == 0 && pCtx->subsidiaries.num > 0 && !pInfo->nullTupleSaved) {
    int32_t code = saveTupleData(pCtx, pInput->startRowIndex, pCtx->pSrcBlock, &pInfo->nullTuplePos);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pInfo->nullTupleSaved = true;
  }

  SET_VAL(pResInfo, pInfo->numSampled, pInfo->numSampled);
  return TSDB_CODE_SUCCESS;
}

int32_t sampleFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  int32_t              code = TSDB_CODE_SUCCESS;
  SResultRowEntryInfo* pEntryInfo = GET_RES_INFO(pCtx);

  SSampleInfo* pInfo = getSampleOutputInfo(pCtx);
  pEntryInfo->complete = true;

  int32_t          slotId = pCtx->pExpr->base.resSchema.slotId;
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    return TSDB_CODE_OUT_OF_RANGE;
  }

  int32_t currentRow = pBlock->info.rows;
  if (pInfo->numSampled == 0) {
    colDataSetNULL(pCol, currentRow);
    code = setSelectivityValue(pCtx, pBlock, &pInfo->nullTuplePos, currentRow);
    return code;
  }
  for (int32_t i = 0; i < pInfo->numSampled; ++i) {
    code = colDataSetVal(pCol, currentRow + i, pInfo->data + i * pInfo->colBytes, false);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    code = setSelectivityValue(pCtx, pBlock, &pInfo->tuplePos[i], currentRow + i);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  return code;
}

bool getTailFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  SColumnNode* pCol = (SColumnNode*)nodesListGetNode(pFunc->pParameterList, 0);
  SValueNode*  pVal = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 1);
  int32_t      numOfPoints = pVal->datum.i;
  // STailItem now includes STuplePos, so sizeof(STailItem) accounts for it
  pEnv->calcMemSize = sizeof(STailInfo) + numOfPoints * (POINTER_BYTES + sizeof(STailItem) + pCol->node.resType.bytes);
  return true;
}

int32_t tailFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  STailInfo* pInfo = GET_ROWCELL_INTERBUF(pResultInfo);
  pInfo->numAdded = 0;
  pInfo->numOfPoints = pCtx->param[1].param.i;
  if (pCtx->numOfParams == 4) {
    pInfo->offset = pCtx->param[2].param.i;
  } else {
    pInfo->offset = 0;
  }
  pInfo->colType = pCtx->resDataInfo.type;
  // The per-item stride must match the env sizing (getTailFuncEnv), which follows the first
  // parameter's planned width; see getFuncFirstParamColBytes.
  pInfo->colBytes = getFuncFirstParamColBytes(pCtx);
  pInfo->nullTuplePos.pageId = -1;
  pInfo->nullTupleSaved = false;

  if ((pInfo->numOfPoints < 1 || pInfo->numOfPoints > TAIL_MAX_POINTS_NUM) ||
      (pInfo->offset < 0 || pInfo->offset > TAIL_MAX_OFFSET)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  pInfo->pItems = (STailItem**)((char*)pInfo + sizeof(STailInfo));
  char*  pItem    = (char*)pInfo->pItems + pInfo->numOfPoints * POINTER_BYTES;
  size_t unitSize = sizeof(STailItem) + pInfo->colBytes;
  for (int32_t i = 0; i < pInfo->numOfPoints; ++i) {
    pInfo->pItems[i]              = (STailItem*)(pItem + i * unitSize);
    pInfo->pItems[i]->isNull      = false;
    pInfo->pItems[i]->tuplePos.pageId = -1;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tailAssignResult(SqlFunctionCtx* pCtx, STailItem* pItem,
                                char* data, int32_t colType, int32_t colBytes,
                                TSKEY ts, bool isNull) {
  pItem->timestamp = ts;
  if (isNull) {
    pItem->isNull = true;
  } else {
    pItem->isNull = false;
    if (IS_VAR_DATA_TYPE(colType)) {
      // Each item's storage is exactly colBytes wide; a virtual table column may carry a
      // value wider than declared (the full source value is returned by design) -- refuse
      // to overrun.  Copy only the real value: the varstr header makes the tail unread.
      int32_t bytes = calcStrBytesByType(colType, data);
      if (bytes > colBytes) {
        int32_t code = getFuncInputBufferError(pCtx, bytes, 0);
        qError("tail value needs %d bytes, slot width is %d, code:0x%x(%s)",
               bytes, colBytes, (uint32_t)code, tstrerror(code));
        return code;
      }
      (void)memcpy(pItem->data, data, bytes);
    } else {
      (void)memcpy(pItem->data, data, colBytes);
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t tailCompFn(const void* p1, const void* p2, const void* param) {
  STailItem* d1 = *(STailItem**)p1;
  STailItem* d2 = *(STailItem**)p2;
  return compareInt64Val(&d1->timestamp, &d2->timestamp);
}

static int32_t doTailAdd(SqlFunctionCtx* pCtx, STailInfo* pInfo, char* data, TSKEY ts, bool isNull, int32_t rowIndex,
                         const SSDataBlock* pSrcBlock) {
  int32_t      code = TSDB_CODE_SUCCESS;
  STailItem** pList = pInfo->pItems;
  if (pInfo->numAdded < pInfo->numOfPoints) {
    code = tailAssignResult(pCtx, pList[pInfo->numAdded], data, pInfo->colType,
                            pInfo->colBytes, ts, isNull);
    if (TSDB_CODE_SUCCESS != code) return code;
    if (pCtx->subsidiaries.num > 0) {
      code = saveTupleData(pCtx, rowIndex, pSrcBlock, &pList[pInfo->numAdded]->tuplePos);
      if (code != TSDB_CODE_SUCCESS) return code;
    }
    taosheapsort((void*)pList, sizeof(STailItem**), pInfo->numAdded + 1, NULL, tailCompFn, 0);
    pInfo->numAdded++;
  } else if (pList[0]->timestamp < ts) {
    code = tailAssignResult(pCtx, pList[0], data, pInfo->colType,
                            pInfo->colBytes, ts, isNull);
    if (TSDB_CODE_SUCCESS != code) return code;
    if (pCtx->subsidiaries.num > 0) {
      code = updateTupleData(pCtx, rowIndex, pSrcBlock, &pList[0]->tuplePos);
      if (code != TSDB_CODE_SUCCESS) return code;
    }
    taosheapadjust((void*)pList, sizeof(STailItem**), 0, pInfo->numOfPoints - 1, NULL, tailCompFn, NULL, 0);
  }
  return TSDB_CODE_SUCCESS;
}

int32_t tailFunction(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  STailInfo*           pInfo    = GET_ROWCELL_INTERBUF(pResInfo);

  SInputColumnInfoData* pInput    = &pCtx->input;
  TSKEY*                tsList    = (int64_t*)pInput->pPTS->pData;
  SColumnInfoData*      pInputCol = pInput->pData[0];

  int32_t endIdx = pInput->numOfRows + pInput->startRowIndex;
  if (pInfo->offset > 0) {
    endIdx = TMAX(pInput->startRowIndex, endIdx - pInfo->offset);
  }

  for (int32_t i = pInput->startRowIndex; i < endIdx; i++) {
    // Skip NULL timeline rows
    if (pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, i)) {
      continue;
    }
    char*   data   = colDataGetData(pInputCol, i);
    bool    isNull = colDataIsNull_s(pInputCol, i);
    int32_t code   = doTailAdd(pCtx, pInfo, data, tsList[i], isNull, i, pCtx->pSrcBlock);
    if (code != TSDB_CODE_SUCCESS) return code;
  }

  if (pInfo->numAdded == 0 && pCtx->subsidiaries.num > 0 && !pInfo->nullTupleSaved) {
    int32_t code = saveTupleData(pCtx, pInput->startRowIndex, pCtx->pSrcBlock, &pInfo->nullTuplePos);
    if (code != TSDB_CODE_SUCCESS) return code;
    pInfo->nullTupleSaved = true;
  }

  SET_VAL(pResInfo, pInfo->numAdded, pInfo->numAdded);
  return TSDB_CODE_SUCCESS;
}

int32_t tailFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  int32_t              code      = TSDB_CODE_SUCCESS;
  SResultRowEntryInfo* pEntryInfo = GET_RES_INFO(pCtx);
  STailInfo*           pInfo     = GET_ROWCELL_INTERBUF(pEntryInfo);
  pEntryInfo->complete = true;

  int32_t          slotId = pCtx->pExpr->base.resSchema.slotId;
  SColumnInfoData* pCol   = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    return TSDB_CODE_OUT_OF_RANGE;
  }

  int32_t currentRow = pBlock->info.rows;
  if (pEntryInfo->numOfRes <= 0) {
    colDataSetNULL(pCol, currentRow);
    code = setSelectivityValue(pCtx, pBlock, &pInfo->nullTuplePos, currentRow);
    return code;
  }

  // sort retained items by timestamp ascending for final output
  taosqsort(pInfo->pItems, pInfo->numAdded, POINTER_BYTES, NULL, tailCompFn);

  for (uint64_t i = 0; i < pEntryInfo->numOfRes; ++i) {
    STailItem* pItem = pInfo->pItems[i];
    code = colDataSetVal(pCol, currentRow, pItem->data, pItem->isNull);
    if (TSDB_CODE_SUCCESS != code) return code;
    code = setSelectivityValue(pCtx, pBlock, &pItem->tuplePos, currentRow);
    if (TSDB_CODE_SUCCESS != code) return code;
    currentRow++;
  }

  return code;
}

bool getUniqueFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
#if 0
  pEnv->calcMemSize = sizeof(SUniqueInfo) + UNIQUE_MAX_RESULT_SIZE;
#endif
  return true;
}

int32_t uniqueFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResInfo) {
#if 0
  if (!functionSetup(pCtx, pResInfo)) {
    return false;
  }

  SUniqueInfo* pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  pInfo->numOfPoints = 0;
  pInfo->colType = pCtx->resDataInfo.type;
  pInfo->colBytes = pCtx->resDataInfo.bytes;
  if (pInfo->pHash != NULL) {
    taosHashClear(pInfo->pHash);
  } else {
    pInfo->pHash = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  }
#endif
  return TSDB_CODE_SUCCESS;
}

#if 0
static void doUniqueAdd(SUniqueInfo* pInfo, char* data, TSKEY ts, bool isNull) {
  // handle null elements
  if (isNull == true) {
    int32_t      size = sizeof(SUniqueItem) + pInfo->colBytes;
    SUniqueItem* pItem = (SUniqueItem*)(pInfo->pItems + pInfo->numOfPoints * size);
    if (pInfo->hasNull == false && pItem->isNull == false) {
      pItem->timestamp = ts;
      pItem->isNull = true;
      pInfo->numOfPoints++;
      pInfo->hasNull = true;
    } else if (pItem->timestamp > ts && pItem->isNull == true) {
      pItem->timestamp = ts;
    }
    return;
  }

  int32_t      hashKeyBytes = IS_VAR_DATA_TYPE(pInfo->colType) ? varDataTLen(data) : pInfo->colBytes;
  SUniqueItem* pHashItem = taosHashGet(pInfo->pHash, data, hashKeyBytes);
  if (pHashItem == NULL) {
    int32_t      size = sizeof(SUniqueItem) + pInfo->colBytes;
    SUniqueItem* pItem = (SUniqueItem*)(pInfo->pItems + pInfo->numOfPoints * size);
    pItem->timestamp = ts;
    memcpy(pItem->data, data, pInfo->colBytes);

    taosHashPut(pInfo->pHash, data, hashKeyBytes, (char*)pItem, sizeof(SUniqueItem*));
    pInfo->numOfPoints++;
  } else if (pHashItem->timestamp > ts) {
    pHashItem->timestamp = ts;
  }
}
#endif

int32_t uniqueFunction(SqlFunctionCtx* pCtx) {
#if 0
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SUniqueInfo*         pInfo = GET_ROWCELL_INTERBUF(pResInfo);

  SInputColumnInfoData* pInput = &pCtx->input;
  TSKEY*                tsList = (int64_t*)pInput->pPTS->pData;

  SColumnInfoData* pInputCol = pInput->pData[0];
  SColumnInfoData* pTsOutput = pCtx->pTsOutput;
  SColumnInfoData* pOutput = (SColumnInfoData*)pCtx->pOutput;

  int32_t startOffset = pCtx->offset;
  for (int32_t i = pInput->startRowIndex; i < pInput->numOfRows + pInput->startRowIndex; ++i) {
    char* data = colDataGetData(pInputCol, i);
    doUniqueAdd(pInfo, data, tsList[i], colDataIsNull_s(pInputCol, i));

    if (sizeof(SUniqueInfo) + pInfo->numOfPoints * (sizeof(SUniqueItem) + pInfo->colBytes) >= UNIQUE_MAX_RESULT_SIZE) {
      taosHashCleanup(pInfo->pHash);
      return 0;
    }
  }

  for (int32_t i = 0; i < pInfo->numOfPoints; ++i) {
    SUniqueItem* pItem = (SUniqueItem*)(pInfo->pItems + i * (sizeof(SUniqueItem) + pInfo->colBytes));
    if (pItem->isNull == true) {
      colDataSetNULL(pOutput, i);
    } else {
      colDataSetVal(pOutput, i, pItem->data, false);
    }
    if (pTsOutput != NULL) {
      colDataSetInt64(pTsOutput, i, &pItem->timestamp);
    }
  }

  return pInfo->numOfPoints;
#endif
  return 0;
}

bool getModeFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  SColumnNode* pCol = (SColumnNode*)nodesListGetNode(pFunc->pParameterList, 0);
  // The interbuf holds SModeInfo plus the scratch buffer that hands one complete value to
  // the tuple store (see saveModeTupleData), so it must be able to hold a whole value.
  // Its size also decides the result-buffer page size used by that store, so sizing it by
  // the declared width would let a large BLOB value overrun both buffers.  Note the column
  // is guaranteed to be a column node (FUNC_PARAM_MUST_HAVE_COLUMN).
  pEnv->calcMemSize =
      sizeof(SModeInfo) + getMaxValueBytes(pCol->node.resType.type, pCol->node.resType.bytes);
  return true;
}

int32_t modeFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResInfo) {
  if (pResInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SModeInfo* pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  pInfo->colType = pCtx->resDataInfo.type;
  pInfo->colBytes = pCtx->resDataInfo.bytes;
  if (pInfo->pHash != NULL) {
    tSimpleHashClear(pInfo->pHash);
  } else {
    pInfo->pHash = tSimpleHashInit(64, taosCompactKeyHash);
    if (NULL == pInfo->pHash) {
      return terrno;
    }
  }
  pInfo->nullTupleSaved = false;
  pInfo->nullTuplePos.pageId = -1;

  // The scratch buffer is the tail of the interbuf (sized for one complete value by
  // getModeFuncEnv), so no separate allocation is needed.
  pInfo->buf = (char*)pInfo + sizeof(SModeInfo);
  pCtx->needCleanup = true;
  return TSDB_CODE_SUCCESS;
}

static void modeFunctionCleanup(SModeInfo* pInfo) {
  tSimpleHashCleanup(pInfo->pHash);
  pInfo->pHash = NULL;
  pInfo->buf = NULL;  // scratch is part of the interbuf, nothing to free
}

void modeFunctionCleanupExt(SqlFunctionCtx* pCtx) {
  if (pCtx == NULL || GET_RES_INFO(pCtx) == NULL || GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx)) == NULL) {
    return;
  }
  modeFunctionCleanup(GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx)));
}

static int32_t saveModeTupleData(SqlFunctionCtx* pCtx, char* data, SModeInfo* pInfo, STuplePos* pPos) {
  size_t saveLen;
  if (IS_VAR_DATA_TYPE(pInfo->colType)) {
    if (pInfo->colType == TSDB_DATA_TYPE_JSON) {
      saveLen = getJsonValueLen(data);
    } else if (IS_STR_DATA_BLOB(pInfo->colType)) {
      saveLen = blobDataTLen(data);
    } else {
      saveLen = varDataTLen(data);
    }
  } else {
    saveLen = pInfo->colBytes;
  }

  // The scratch buffer is sized for one declared-width value (see getModeFuncEnv); a
  // virtual table column may carry a value wider than declared (the full source value is
  // returned by design) -- refuse to overrun it.
  int32_t bufCap = pCtx->resDataInfo.interBufSize - (int32_t)sizeof(SModeInfo);
  if (saveLen > (size_t)bufCap) {
    int32_t code = getFuncInputBufferError(pCtx, (int32_t)saveLen, 0);
    qError("mode value needs %" PRIu64 " bytes, scratch capacity is %d, "
           "code:0x%x(%s)", (uint64_t)saveLen, bufCap, (uint32_t)code,
           tstrerror(code));
    return code;
  }
  (void)memcpy(pInfo->buf, data, saveLen);

  return doSaveTupleData(&pCtx->saveHandle, pInfo->buf, saveLen, NULL, pPos, pCtx->pStore);
}

static int32_t doModeAdd(SModeInfo* pInfo, int32_t rowIndex, SqlFunctionCtx* pCtx, char* data) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t hashKeyBytes;
  if (IS_VAR_DATA_TYPE(pInfo->colType)) {
    hashKeyBytes = calcStrBytesByType(pInfo->colType, data);
  } else {
    hashKeyBytes = pInfo->colBytes;
  }

  // Only the index is compact. Output still reads the original tuple.
  SCompactHashKey key;
  TAOS_CHECK_RETURN(taosEncodeHashKey(data, hashKeyBytes, 0, &key));
  SModeItem initial = {0};
  void*     stored = NULL;
  bool      inserted = false;
  code = tSimpleHashGetOrPut(pInfo->pHash, key.data, key.len, &initial,
                             sizeof(initial), &stored, &inserted);
  TAOS_CHECK_RETURN(code);
  SModeItem* item = stored;
  ++item->count;
  if (inserted) {
    TAOS_CHECK_RETURN(saveModeTupleData(pCtx, data, pInfo, &item->dataPos));
    if (pCtx->subsidiaries.num > 0) {
      code = saveTupleData(pCtx, rowIndex, pCtx->pSrcBlock, &item->tuplePos);
    }
  } else if (pCtx->subsidiaries.num > 0) {
    code = updateTupleData(pCtx, rowIndex, pCtx->pSrcBlock, &item->tuplePos);
  }
  return code;
}

int32_t modeFunction(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SModeInfo*           pInfo = GET_ROWCELL_INTERBUF(pResInfo);

  SInputColumnInfoData* pInput = &pCtx->input;

  SColumnInfoData* pInputCol = pInput->pData[0];
  SColumnInfoData* pOutput = (SColumnInfoData*)pCtx->pOutput;

  int32_t numOfElems = 0;
  int32_t startOffset = pCtx->offset;
  for (int32_t i = pInput->startRowIndex; i < pInput->numOfRows + pInput->startRowIndex; ++i) {
    if (colDataIsNull_s(pInputCol, i)) {
      continue;
    }
    numOfElems++;

    char*   data = colDataGetData(pInputCol, i);
    int32_t code = doModeAdd(pInfo, i, pCtx, data);
    if (code != TSDB_CODE_SUCCESS) {
      modeFunctionCleanup(pInfo);
      return code;
    }
  }

  if (numOfElems == 0 && pCtx->subsidiaries.num > 0 && !pInfo->nullTupleSaved) {
    int32_t code = saveTupleData(pCtx, pInput->startRowIndex, pCtx->pSrcBlock, &pInfo->nullTuplePos);
    if (code != TSDB_CODE_SUCCESS) {
      modeFunctionCleanup(pInfo);
      return code;
    }
    pInfo->nullTupleSaved = true;
  }

  SET_VAL(pResInfo, numOfElems, 1);

  return TSDB_CODE_SUCCESS;
}

int32_t modeFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  int32_t              code = TSDB_CODE_SUCCESS;
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SModeInfo*           pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  int32_t              slotId = pCtx->pExpr->base.resSchema.slotId;
  SColumnInfoData*     pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  int32_t              currentRow = pBlock->info.rows;
  if (NULL == pCol) {
    modeFunctionCleanup(pInfo);
    return TSDB_CODE_OUT_OF_RANGE;
  }

  STuplePos resDataPos, resTuplePos;
  int32_t   maxCount = 0;

  int32_t    iter = 0;
  SModeItem* pItem = NULL;
  while ((pItem = tSimpleHashIterate(pInfo->pHash, pItem, &iter)) != NULL) {
    if (pItem->count >= maxCount) {
      maxCount = pItem->count;
      resDataPos = pItem->dataPos;
      resTuplePos = pItem->tuplePos;
    }
  }

  if (maxCount != 0) {
    char* pData = NULL;
    code = loadTupleData(pCtx, &resDataPos, &pData);
    if (pData == NULL || TSDB_CODE_SUCCESS != code) {
      code = terrno = TSDB_CODE_NOT_FOUND;
      qError("Load tuple data failed since %s, groupId:%" PRIu64 ", ts:%" PRId64, terrstr(),
             resDataPos.streamTupleKey.groupId, resDataPos.streamTupleKey.ts);
      modeFunctionCleanup(pInfo);
      return code;
    }

    code = colDataSetVal(pCol, currentRow, pData, false);
    if (TSDB_CODE_SUCCESS != code) {
      modeFunctionCleanup(pInfo);
      return code;
    }
    code = setSelectivityValue(pCtx, pBlock, &resTuplePos, currentRow);
  } else {
    colDataSetNULL(pCol, currentRow);
    code = setSelectivityValue(pCtx, pBlock, &pInfo->nullTuplePos, currentRow);
  }

  modeFunctionCleanup(pInfo);

  return code;
}

bool getTwaFuncEnv(struct SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(STwaInfo);
  return true;
}

int32_t twaFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  STwaInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  pInfo->numOfElems = 0;
  pInfo->p.key = INT64_MIN;
  pInfo->win = TSWINDOW_INITIALIZER;
  pInfo->tsOrder = 0;
  return TSDB_CODE_SUCCESS;
}

static double twa_get_area(SPoint1 s, SPoint1 e) {
  if (e.key == INT64_MAX || s.key == INT64_MIN) {
    return 0;
  }

  if ((s.val >= 0 && e.val >= 0) || (s.val <= 0 && e.val <= 0)) {
    return (s.val + e.val) * (e.key - s.key) / 2;
  }

  // Calculate the zero crossing relative to s.key. Using absolute epoch
  // timestamps loses precision at nanosecond resolution.
  double duration = (double)(e.key - s.key);
  double zero_offset = -s.val * duration / (e.val - s.val);
  return (s.val * zero_offset + e.val * (duration - zero_offset)) / 2;
}

// Generalized time-weighted area of the segment [s, e]. When locf is true the value is
// held constant at s.val over the whole segment (rectangle); otherwise the value varies
// linearly from s.val to e.val (trapezoid, == twa_get_area).
static double tw_get_area(SPoint1 s, SPoint1 e, bool locf) {
  if (e.key == INT64_MAX || s.key == INT64_MIN) {
    return 0;
  }
  if (locf) {
    return s.val * (double)(e.key - s.key);
  }
  return twa_get_area(s, e);
}

// Time-weighted area of v(t)^2 over the segment [s, e]. locf: rectangle s.val^2*dt;
// linear: INT (v0 + (v1-v0)*u)^2 dt = dt*(v0^2 + v0*v1 + v1^2)/3.
static double tw_get_area_sq(SPoint1 s, SPoint1 e, bool locf) {
  if (e.key == INT64_MAX || s.key == INT64_MIN) {
    return 0;
  }
  double dt = (double)(e.key - s.key);
  if (locf) {
    return s.val * s.val * dt;
  }
  return dt * (s.val * s.val + s.val * e.val + e.val * e.val) / 3.0;
}

int32_t twaFunction(SqlFunctionCtx* pCtx) {
  int32_t               code = TSDB_CODE_SUCCESS;
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pInputCol = pInput->pData[0];

  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  STwaInfo*            pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  SPoint1*             last = &pInfo->p;
  bool                 hasPrevTs = (last->key != INT64_MIN);

  if (IS_NULL_TYPE(pInputCol->info.type)) {
    pInfo->numOfElems = 0;
    goto _twa_over;
  }

  // Defense-in-depth type whitelist. Upstream param validation should already reject
  // non-numeric input, but the value reads below use GET_TYPED_DATA, whose default branch
  // silently reinterprets unexpected types (e.g. varchar length, timestamp as bigint) instead
  // of failing. Guard here so any validation bypass surfaces as an error, not garbage output.
  if (!IS_NUMERIC_TYPE(pInputCol->info.type)) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  funcInputUpdate(pCtx);
  SFuncInputRow row = {0};
  bool          result = false;
  if (pCtx->start.key != INT64_MIN && last->key == INT64_MIN) {
    while (1) {
      code = funcInputGetNextRow(pCtx, &row, &result);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      if (!result) {
        break;
      }
      if (row.isDataNull) {
        continue;
      }
      if (pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, row.rowIndex)) {
        return TSDB_CODE_FUNC_INVALID_TIMELINE;
      }

      last->key = row.ts;

      GET_TYPED_DATA(last->val, double, pInputCol->info.type, row.pData, typeGetTypeModFromColInfo(&pInputCol->info));

      pInfo->dOutput += twa_get_area(pCtx->start, *last);
      pInfo->win.skey = pCtx->start.key;
      pInfo->numOfElems++;
      hasPrevTs = true;
      break;
    }
  } else if (pInfo->p.key == INT64_MIN) {
    while (1) {
      code = funcInputGetNextRow(pCtx, &row, &result);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      if (!result) {
        break;
      }
      if (row.isDataNull) {
        continue;
      }
      if (pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, row.rowIndex)) {
        return TSDB_CODE_FUNC_INVALID_TIMELINE;
      }

      last->key = row.ts;

      GET_TYPED_DATA(last->val, double, pInputCol->info.type, row.pData, typeGetTypeModFromColInfo(&pInputCol->info));

      pInfo->win.skey = last->key;
      pInfo->numOfElems++;
      hasPrevTs = true;
      break;
    }
  }

  SPoint1 st = {0};

  // calculate the value of
  while (1) {
    code = funcInputGetNextRow(pCtx, &row, &result);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    if (!result) {
      break;
    }
    if (row.isDataNull) {
      continue;
    }
    if (pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, row.rowIndex)) {
      return TSDB_CODE_FUNC_INVALID_TIMELINE;
    }
    pInfo->numOfElems++;
    // GET_TYPED_DATA covers every integer/float/double type and additionally converts
    // DECIMAL64/DECIMAL128 to double (via the column's typeMod). twa itself still rejects
    // decimal at param validation; twavg_linear (which reuses this path) allows it.
    st.key = row.ts;
    GET_TYPED_DATA(st.val, double, pInputCol->info.type, row.pData, typeGetTypeModFromColInfo(&pInputCol->info));
    if (hasPrevTs && pInfo->p.key == st.key) {
      return TSDB_CODE_FUNC_DUP_TIMESTAMP;
    }

    if (hasPrevTs) {
      if (pInfo->tsOrder == 0) {
        pInfo->tsOrder = (st.key > pInfo->p.key) ? TSDB_ORDER_ASC : TSDB_ORDER_DESC;
      } else if ((pInfo->tsOrder == TSDB_ORDER_DESC && st.key > pInfo->p.key) ||
                 (pInfo->tsOrder != TSDB_ORDER_DESC && st.key < pInfo->p.key)) {
        return TSDB_CODE_FUNC_INVALID_TIMELINE;
      }
    }

    pInfo->dOutput += twa_get_area(pInfo->p, st);
    pInfo->p = st;
    hasPrevTs = true;
  }

  // the last interpolated time window value
  if (pCtx->end.key != INT64_MIN) {
    pInfo->dOutput += twa_get_area(pInfo->p, pCtx->end);
    pInfo->p = pCtx->end;
    pInfo->numOfElems += 1;
  }

  pInfo->win.ekey = pInfo->p.key;

_twa_over:
  SET_VAL(pResInfo, 1, 1);
  return TSDB_CODE_SUCCESS;
}

/*
 * To copy the input to interResBuf to avoid the input buffer space be over writen
 * by next input data. The TWA function only applies to each table, so no merge procedure
 * is required, we simply copy to the resut ot interResBuffer.
 */
// void twa_function_copy(SQLFunctionCtx *pCtx) {
//   SResultRowEntryInfo *pResInfo = GET_RES_INFO(pCtx);
//
//   memcpy(GET_ROWCELL_INTERBUF(pResInfo), pCtx->pInput, (size_t)pCtx->inputBytes);
//   pResInfo->hasResult = ((STwaInfo *)pCtx->pInput)->hasResult;
// }

int32_t twaFinalize(struct SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);

  STwaInfo* pInfo = (STwaInfo*)GET_ROWCELL_INTERBUF(pResInfo);
  if (pInfo->numOfElems == 0) {
    pResInfo->numOfRes = 0;
  } else {
    if (pInfo->win.ekey == pInfo->win.skey) {
      pInfo->dTwaRes = pInfo->p.val;
    } else if (pInfo->win.ekey == INT64_MAX || pInfo->win.skey == INT64_MIN) {  // no data in timewindow
      pInfo->dTwaRes = 0;
    } else {
      pInfo->dTwaRes = pInfo->dOutput / (pInfo->win.ekey - pInfo->win.skey);
    }

    pResInfo->numOfRes = 1;
  }

  return functionFinalize(pCtx, pBlock);
}

// ------------------------------- value_changes -------------------------------
// Count adjacent value changes on the effective timeline. Equality is delegated to the
// engine's per-type comparator (getComparFunc + OP_TYPE_EQUAL): integers/bool/timestamp
// compare by value, float/double use epsilon equality with NaN==NaN, var types compare
// bytewise. DECIMAL64/DECIMAL128 have no dedicated comparator, so per the FS they are
// converted to DOUBLE (via the column typeMod) and compared with the DOUBLE comparator.
// ignore_null=1 (default) skips NULL rows transparently; ignore_null=0 treats
// NULL<->non-NULL as a change and NULL<->NULL as no change. First row is never counted.
bool getValueChangesFuncEnv(struct SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  SNode* pParam = nodesListGetNode(pFunc->pParameterList, 0);
  int32_t bytes = ((SExprNode*)pParam)->resType.bytes;
  pEnv->calcMemSize = sizeof(SValueChangesInfo) + bytes;
  return true;
}

int32_t valueChangesFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SValueChangesInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  pInfo->count = 0;
  pInfo->numOfElems = 0;
  pInfo->hasPrev = false;
  pInfo->prevIsNull = false;
  pInfo->hasPrevTs = false;
  pInfo->prevTs = 0;
  pInfo->prevBytes = 0;
  // Default ignore_null=1. Only override when a real VALUE param is present: this function is
  // IMPLICIT_TS/PRIMARY_KEY, so the engine appends an implicit (non-VALUE) timestamp param and
  // numOfParams can be >1 even when the user omitted ignore_null (cf. getLagLeadOffset).
  if (pCtx->numOfParams > 1 && pCtx->param[1].type == FUNC_PARAM_TYPE_VALUE) {
    pInfo->ignoreNull = (int8_t)pCtx->param[1].param.i;
  } else {
    pInfo->ignoreNull = 1;
  }
  pInfo->inputType = 0;    // resolved lazily from the input column type on first row
  pInfo->typeMod = 0;
  pInfo->comparFn = NULL;  // resolved lazily from the input column type on first row
  return TSDB_CODE_SUCCESS;
}

// Store the current cell as the "previous compared value". For var-length types the cell is
// varData (length prefix + content); copy the full varData so the comparator can reuse it.
static int32_t valueChangesSetPrev(SqlFunctionCtx* pCtx,
                                   SValueChangesInfo* pInfo,
                                   SColumnInfoData* pCol, const char* pData,
                                   int32_t prevCap) {
  // calcStrBytesByType dispatches the varstr/blob/json headers correctly (varDataTLen
  // misreads the 4-byte blob header as a 2-byte varstr one).
  int32_t bytes = IS_VAR_DATA_TYPE(pCol->info.type) ? calcStrBytesByType(pCol->info.type, (char*)pData)
                                                    : pCol->info.bytes;
  // The interbuf cell is sized by the declared column width (see getValueChangesFuncEnv); a
  // virtual table column may carry a value wider than declared (the full source value is
  // returned by design) -- refuse to overrun it.
  if (bytes > prevCap) {
    int32_t code = getFuncInputBufferError(pCtx, bytes, 0);
    qError("value_changes value needs %d bytes, interbuf capacity is %d, "
           "code:0x%x(%s)", bytes, prevCap, (uint32_t)code, tstrerror(code));
    return code;
  }
  (void)memcpy(pInfo->prevData, pData, bytes);
  pInfo->prevBytes = bytes;
  pInfo->hasPrev = true;
  pInfo->prevIsNull = false;
  return TSDB_CODE_SUCCESS;
}

int32_t valueChangesFunction(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SValueChangesInfo*   pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pCol = pInput->pData[0];

  if (pInfo->inputType == 0) {
    pInfo->inputType = pCol->info.type;
    if (IS_DECIMAL_TYPE(pCol->info.type)) {
      // FS: DECIMAL is compared as DOUBLE. getComparFunc has no decimal branch and would
      // fall through to compareInt32Val (low-4-bytes-only, scale-ignorant) -- wrong for the
      // 8/16-byte decimal storage. Resolve the DOUBLE comparator and convert per row instead.
      pInfo->typeMod = typeGetTypeModFromColInfo(&pCol->info);
      pInfo->comparFn = getComparFunc(TSDB_DATA_TYPE_DOUBLE, OP_TYPE_EQUAL);
    } else {
      pInfo->comparFn = getComparFunc(pCol->info.type, OP_TYPE_EQUAL);
    }
    if (pInfo->comparFn == NULL) {
      return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
    }
  }

  funcInputUpdate(pCtx);  // prime the row iterator (sets up the primary-TS column)

  int32_t prevCap = pCtx->resDataInfo.interBufSize - (int32_t)sizeof(SValueChangesInfo);

  SFuncInputRow row = {0};
  bool          result = false;
  while (1) {
    int32_t code = funcInputGetNextRow(pCtx, &row, &result);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    if (!result) {
      break;
    }
    if (pInput->pPTS != NULL && pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, row.rowIndex)) {
      return TSDB_CODE_FUNC_INVALID_TIMELINE;
    }
    if (pInfo->hasPrevTs && pInfo->prevTs == row.ts) {
      return TSDB_CODE_FUNC_DUP_TIMESTAMP;
    }
    pInfo->prevTs = row.ts;
    pInfo->hasPrevTs = true;
    pInfo->numOfElems++;

    if (row.isDataNull) {
      if (pInfo->ignoreNull) {
        continue;  // NULL is transparent: does not reset prev, does not count
      }
      // ignore_null=0: NULL participates. NULL<->non-NULL is a change; NULL<->NULL is not.
      if (pInfo->hasPrev && !pInfo->prevIsNull) {
        pInfo->count++;
      }
      pInfo->hasPrev = true;
      pInfo->prevIsNull = true;
      continue;
    }

    // non-NULL current row
    if (!pInfo->hasPrev) {
      code = valueChangesSetPrev(pCtx, pInfo, pCol, row.pData, prevCap);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      continue;
    }
    if (pInfo->prevIsNull) {  // only reachable with ignore_null=0
      pInfo->count++;
      code = valueChangesSetPrev(pCtx, pInfo, pCol, row.pData, prevCap);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      continue;
    }
    if (IS_DECIMAL_TYPE(pInfo->inputType)) {
      // Compare decimals as DOUBLE (FS): compareInt32Val on raw bytes ignores scale and the
      // high 4/12 bytes. Convert both operands via typeMod, then use the DOUBLE comparator.
      double prevVal = 0, curVal = 0;
      GET_TYPED_DATA(prevVal, double, pInfo->inputType, pInfo->prevData, pInfo->typeMod);
      GET_TYPED_DATA(curVal, double, pInfo->inputType, row.pData, pInfo->typeMod);
      if (pInfo->comparFn(&prevVal, &curVal) != 0) {
        pInfo->count++;
      }
    } else if (pInfo->comparFn(pInfo->prevData, row.pData) != 0) {
      pInfo->count++;
    }
    code = valueChangesSetPrev(pCtx, pInfo, pCol, row.pData, prevCap);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  SET_VAL(pResInfo, pInfo->numOfElems, 1);
  return TSDB_CODE_SUCCESS;
}

int32_t valueChangesFinalize(struct SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SValueChangesInfo*   pInfo = (SValueChangesInfo*)GET_ROWCELL_INTERBUF(pResInfo);
  // Empty input (no rows at all) -> no result row. Any rows (even all-NULL) -> one count row.
  pResInfo->numOfRes = (pInfo->numOfElems == 0) ? 0 : 1;
  return functionFinalize(pCtx, pBlock);
}

bool getBitChangesFuncEnv(struct SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SBitChangesInfo);
  return true;
}

int32_t bitChangesFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SBitChangesInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  pInfo->count = 0;
  pInfo->numOfElems = 0;
  pInfo->mask = 1;
  pInfo->flag = 0;
  pInfo->inputType = 0;
  pInfo->hasPrev = false;
  pInfo->prevMasked = 0;
  pInfo->prevTs = 0;
  pInfo->hasPrevTs = false;

  // The implicit timestamp parameter is appended after user parameters, so only
  // VALUE parameters at slots 1 and 2 represent mask and flag.
  if (pCtx->numOfParams > 1 && pCtx->param[1].type == FUNC_PARAM_TYPE_VALUE) {
    pInfo->mask = (uint64_t)pCtx->param[1].param.i;
  }
  if (pCtx->numOfParams > 2 && pCtx->param[2].type == FUNC_PARAM_TYPE_VALUE) {
    pInfo->flag = (int8_t)pCtx->param[2].param.i;
  }
  return TSDB_CODE_SUCCESS;
}

static bool bitChangesMatches(uint64_t previous, uint64_t current, int8_t flag) {
  uint64_t rising = (~previous) & current;
  uint64_t falling = previous & (~current);
  if (flag == 0) {
    return rising != 0;
  }
  if (flag == 1) {
    return falling != 0;
  }
  return (rising | falling) != 0;
}

static int32_t bitChangesProcessRow(SqlFunctionCtx* pCtx, SBitChangesInfo* pInfo, SColumnInfoData* pCol,
                                    const SFuncInputRow* pRow) {
  if (pInfo->hasPrevTs && pInfo->prevTs == pRow->ts) {
    return TSDB_CODE_FUNC_DUP_TIMESTAMP;
  }
  pInfo->prevTs = pRow->ts;
  pInfo->hasPrevTs = true;
  pInfo->numOfElems++;

  if (pRow->isDataNull) {
    return TSDB_CODE_SUCCESS;
  }

  uint64_t value = 0;
  GET_TYPED_DATA(value, uint64_t, pInfo->inputType, pRow->pData,
                 typeGetTypeModFromColInfo(&pCol->info));
  uint64_t masked = value & pInfo->mask;
  if (pInfo->hasPrev) {
    uint64_t previous = pInfo->prevMasked;
    uint64_t current = masked;
    if (pCtx->order == TSDB_ORDER_DESC) {
      previous = masked;
      current = pInfo->prevMasked;
    }
    if (bitChangesMatches(previous, current, pInfo->flag)) {
      pInfo->count++;
    }
  }
  pInfo->prevMasked = masked;
  pInfo->hasPrev = true;
  return TSDB_CODE_SUCCESS;
}

int32_t bitChangesFunction(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SBitChangesInfo*     pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pCol = pInput->pData[0];

  if (pInfo->inputType == 0) {
    pInfo->inputType = pCol->info.type;
    if (!(IS_INTEGER_TYPE(pInfo->inputType) || pInfo->inputType == TSDB_DATA_TYPE_BOOL)) {
      return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
    }
  }

  funcInputUpdate(pCtx);
  SFuncInputRow row = {0};
  bool          result = false;
  while (1) {
    int32_t code = funcInputGetNextRow(pCtx, &row, &result);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    if (!result) {
      break;
    }
    if (pInput->pPTS != NULL && pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, row.rowIndex)) {
      return TSDB_CODE_FUNC_INVALID_TIMELINE;
    }
    code = bitChangesProcessRow(pCtx, pInfo, pCol, &row);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  SET_VAL(pResInfo, pInfo->numOfElems, 1);
  return TSDB_CODE_SUCCESS;
}

int32_t bitChangesFinalize(struct SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SBitChangesInfo*     pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  pResInfo->numOfRes = (pInfo->numOfElems == 0) ? 0 : 1;
  return functionFinalize(pCtx, pBlock);
}

bool getBitDurationFuncEnv(struct SFunctionNode* UNUSED_PARAM(pFunc), SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SBitDurationInfo);
  return true;
}

int32_t bitDurationFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pCtx == NULL || pResultInfo == NULL ||
      pCtx->resDataInfo.interBufSize < (int32_t)sizeof(SBitDurationInfo)) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }

  int64_t flag = BIT_DURATION_FLAG_NONZERO;
  if (pCtx->numOfParams > 2 && pCtx->param[2].type == FUNC_PARAM_TYPE_VALUE) {
    flag = pCtx->param[2].param.i;
    if (flag != BIT_DURATION_FLAG_NONZERO && flag != BIT_DURATION_FLAG_ZERO &&
        flag != BIT_DURATION_FLAG_TOTAL) {
      return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    }
  }

  uint64_t mask = 1;
  if (pCtx->numOfParams > 1 && pCtx->param[1].type == FUNC_PARAM_TYPE_VALUE) {
    mask = (uint64_t)pCtx->param[1].param.i;
    if (mask == 0) {
      return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
    }
  }

  // Validate parameters before functionSetup marks the result entry initialized.
  int32_t code = functionSetup(pCtx, pResultInfo);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  SBitDurationInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  memset(pInfo, 0, sizeof(*pInfo));
  pInfo->mask = mask;
  pInfo->mode = (int8_t)flag;
  return TSDB_CODE_SUCCESS;
}

static bool bitDurationMatches(const SBitDurationInfo* pInfo, bool nonZero) {
  return (nonZero && pInfo->mode == BIT_DURATION_FLAG_NONZERO) ||
         (!nonZero && pInfo->mode == BIT_DURATION_FLAG_ZERO);
}

static int32_t bitDurationAdd(SBitDurationInfo* pInfo, uint64_t duration, bool nonZero) {
  if (pInfo->mode == BIT_DURATION_FLAG_TOTAL) {
    return TSDB_CODE_SUCCESS;
  }
  if (duration == 0) {
    return TSDB_CODE_SUCCESS;
  }
  if (bitDurationMatches(pInfo, nonZero)) {
    if (duration > (uint64_t)INT64_MAX) {
      return TSDB_CODE_OUT_OF_RANGE;
    }
    if (pInfo->duration > INT64_MAX - (int64_t)duration) {
      return TSDB_CODE_OUT_OF_RANGE;
    }
    pInfo->duration += (int64_t)duration;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t bitDurationProcessRow(SBitDurationInfo* pInfo, SColumnInfoData* pCol,
                                     SInputColumnInfoData* pInput, const SFuncInputRow* pRow) {
  bool dataIsNull = pRow->isDataNull || (pCol != NULL && pCol->info.type == TSDB_DATA_TYPE_NULL);
  if (pInfo->seedPending && !dataIsNull && pRow->ts < pInfo->segmentStartTs) {
    // A boundary seed defines the first relevant point. Shared source blocks may
    // still expose earlier rows; they are history outside this result window.
    return TSDB_CODE_SUCCESS;
  }
  if (pInput->pPTS != NULL && pInput->pPTS->hasNull &&
      colDataIsNull_f(pInput->pPTS, pRow->rowIndex)) {
    return TSDB_CODE_FUNC_INVALID_TIMELINE;
  }
  if (pInfo->hasPrevTs && pInfo->prevTs == pRow->ts) {
    return TSDB_CODE_FUNC_DUP_TIMESTAMP;
  }
  if (pInfo->hasPrevTs && pRow->ts < pInfo->prevTs) {
    return TSDB_CODE_FUNC_INVALID_TIMELINE;
  }
  pInfo->prevTs = pRow->ts;
  pInfo->hasPrevTs = true;
  pInfo->numOfRows++;
  if (dataIsNull) {
    return TSDB_CODE_SUCCESS;
  }
  if (!pInfo->inputTypeResolved || pCol == NULL || IS_INVALID_TYPE(pInfo->inputType) ||
      pCol->info.type == TSDB_DATA_TYPE_NULL) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  uint64_t value = 0;
  GET_TYPED_DATA(value, uint64_t, pInfo->inputType, pRow->pData,
                 typeGetTypeModFromColInfo(&pCol->info));
  int32_t valueBytes = tDataTypes[pInfo->inputType].bytes;
  if (valueBytes > 0 && valueBytes < sizeof(value)) {
    value &= UINT64_MAX >> ((sizeof(value) - valueBytes) * CHAR_BIT);
  }
  bool nonZero = (value & pInfo->mask) != 0;
  pInfo->seedPending = false;
  if (!pInfo->hasFirstTs) {
    pInfo->firstTs = pRow->ts;
    pInfo->hasFirstTs = true;
  }
  if (!pInfo->hasPrev) {
    pInfo->totalLastTs = pRow->ts;
    pInfo->segmentStartTs = pRow->ts;
    pInfo->prevNonZero = nonZero;
    pInfo->hasPrev = true;
    return TSDB_CODE_SUCCESS;
  }

  uint64_t duration = pRow->ts >= pInfo->segmentStartTs
                          ? (uint64_t)pRow->ts - (uint64_t)pInfo->segmentStartTs
                          : 0;
  int32_t  code = bitDurationAdd(pInfo, duration, pInfo->prevNonZero);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  pInfo->totalLastTs = pRow->ts;
  pInfo->segmentStartTs = pRow->ts;
  pInfo->prevNonZero = nonZero;
  return TSDB_CODE_SUCCESS;
}

int32_t bitDurationFunction(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SBitDurationInfo* pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  SBitDurationInfo state = *pInfo;
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData* pCol = NULL;
  int32_t code = TSDB_CODE_SUCCESS;

  if (pCtx->rowIter.pOwnerResultInfo != pResInfo) {
    funcInputRowIterCleanup(&pCtx->rowIter);
    pCtx->rowIter.pOwnerResultInfo = pResInfo;
  }

  // Degraded-timeline row order permits row-order-preserving subqueries; it does not
  // make duration calculation independent of the input scan direction.
  if (pCtx->order != TSDB_ORDER_ASC) {
    code = TSDB_CODE_FUNC_INVALID_TIMELINE;
    goto _bit_duration_error;
  }

  if (pInput->numOfRows > 0) {
    if (pInput->pData == NULL || pInput->pData[0] == NULL) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _bit_duration_error;
    }
    pCol = pInput->pData[0];
  }

  bool syntheticNullInput = pCol != NULL && pCol->info.type == TSDB_DATA_TYPE_NULL;
  if (pCol != NULL && !syntheticNullInput && !state.inputTypeResolved) {
    if (IS_INVALID_TYPE(pCol->info.type) ||
        !(IS_INTEGER_TYPE(pCol->info.type) || pCol->info.type == TSDB_DATA_TYPE_BOOL)) {
      code = TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
      goto _bit_duration_error;
    }
    state.inputType = pCol->info.type;
    state.inputTypeResolved = true;
  } else if (pCol != NULL && !syntheticNullInput && state.inputType != pCol->info.type) {
    code = TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
    goto _bit_duration_error;
  }

  if (state.mode != BIT_DURATION_FLAG_TOTAL && pCtx->start.key != INT64_MIN && !state.startSeedApplied) {
    // The interpolation seed is a normalized boolean protocol: producers apply
    // the function mask and must store exactly 0.0 or 1.0 here.
    if (pCtx->start.val != 0.0 && pCtx->start.val != 1.0) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _bit_duration_error;
    }
    bool seedNonZero = pCtx->start.val != 0;
    if (!state.hasPrev) {
      state.segmentStartTs = pCtx->start.key;
      state.prevNonZero = seedNonZero;
      state.hasPrev = true;
      state.seedPending = true;
    } else if (state.hasFirstTs) {
      if (pCtx->start.key > state.firstTs) {
        code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        goto _bit_duration_error;
      }
      uint64_t duration = (uint64_t)state.firstTs - (uint64_t)pCtx->start.key;
      code = bitDurationAdd(&state, duration, seedNonZero);
      if (code != TSDB_CODE_SUCCESS) {
        goto _bit_duration_error;
      }
    }
    state.startSeedApplied = true;
  }

  if (syntheticNullInput) {
    state.numOfRows += pInput->numOfRows;
    goto _bit_duration_boundary;
  }

  if (pInput->numOfRows == 0) {
    // Boundary-only calls may finalize an empty external window before any input
    // column establishes inputType. No typed value is read on this path.
    goto _bit_duration_boundary;
  }

  funcInputUpdate(pCtx);
  if (pCtx->hasPrimaryKey) {
    bool restorePending = state.hasPendingPkTs && pCtx->rowIter.hasGroupId &&
                          pCtx->rowIter.groupId == state.pendingPkGroupId;
    pCtx->rowIter.hasPrev = restorePending;
    if (restorePending) {
      pCtx->rowIter.prevBlockTsEnd = state.pendingPkTs;
    }
  }
  SFuncInputRow row = {0};
  bool result = false;
  while (1) {
    code = funcInputGetNextRow(pCtx, &row, &result);
    if (TSDB_CODE_SUCCESS != code) {
      goto _bit_duration_error;
    }
    if (!result) {
      break;
    }
    code = bitDurationProcessRow(&state, pCol, pInput, &row);
    if (code != TSDB_CODE_SUCCESS) {
      goto _bit_duration_error;
    }
  }
  if (pCtx->hasPrimaryKey) {
    state.hasPendingPkTs = pCtx->rowIter.hasPrev;
    state.pendingPkTs = pCtx->rowIter.prevBlockTsEnd;
    state.pendingPkGroupId = pCtx->rowIter.groupId;
  }

_bit_duration_boundary:
  if (state.hasPrev && state.mode != BIT_DURATION_FLAG_TOTAL && pCtx->end.key != INT64_MIN) {
    if (pCtx->end.key >= state.segmentStartTs) {
      // end.key is inclusive. State changes at the next sample, so row-to-row spans use subtraction;
      // the final span includes the last tick and therefore adds one.
      uint64_t duration = (uint64_t)pCtx->end.key - (uint64_t)state.segmentStartTs + 1;
      code = bitDurationAdd(&state, duration, state.prevNonZero);
      if (code != TSDB_CODE_SUCCESS) {
        goto _bit_duration_error;
      }
      if (pCtx->end.key < INT64_MAX) {
        state.segmentStartTs = pCtx->end.key + 1;
      }
    }
  }

  *pInfo = state;
  SET_VAL(pResInfo, state.numOfRows, 1);
  return TSDB_CODE_SUCCESS;

_bit_duration_error:
  // Intentionally leave *pInfo at its last committed state, so a failed block contributes
  // no state increments. Cleaning the transient iterator rolls back this failed block;
  // the executor terminates the result on error.
  funcInputRowIterCleanup(&pCtx->rowIter);
  pCtx->rowIter.pOwnerResultInfo = pResInfo;
  return code;
}

int32_t bitDurationFinalize(struct SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SBitDurationInfo* pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  int32_t code = TSDB_CODE_SUCCESS;
  if (pInfo->mode == BIT_DURATION_FLAG_TOTAL) {
    // TOTAL is the span between the first and last valid samples, not window-boundary coverage.
    pInfo->result = 0;
    if (pInfo->hasFirstTs && pInfo->hasPrev && pInfo->totalLastTs >= pInfo->firstTs) {
      uint64_t duration = (uint64_t)pInfo->totalLastTs - (uint64_t)pInfo->firstTs;
      if (duration > (uint64_t)INT64_MAX) {
        code = TSDB_CODE_OUT_OF_RANGE;
      } else {
        pInfo->result = (int64_t)duration;
      }
    }
  } else {
    pInfo->result = pInfo->duration;
  }
  if (code != TSDB_CODE_SUCCESS) {
    pResInfo->numOfRes = 0;
    return code;
  }
  // Input rows produce a zero duration even when every value is NULL. A seeded
  // boundary-only non-TOTAL window can also produce a result without input rows.
  pResInfo->numOfRes = pInfo->numOfRows != 0 || pInfo->hasPrev ? 1 : 0;
  return functionFinalize(pCtx, pBlock);
}

// ---- MySQL-compatible bitwise aggregates: BIT_AND, BIT_OR, BIT_XOR ----

// State layout. The numeric accumulator is one 64-bit pattern (8 bytes). The binary accumulator is
// a per-group heap buffer allocated on demand with the actual byte length of the group's first
// non-NULL value (FS 16.2) and released by bitsAggFunctionCleanup. Keeping it out of the
// inter-buffer/result row is what keeps wide VARBINARY/BLOB inputs cheap: sizing the state from the
// type maximum would make every group reserve the whole BLOB limit in the result row and in every
// result-buffer page, i.e. "groups x 16 MB" instead of the "groups x length" cost model of FS 5.
// The buffer is accounted for through pCtx->needCleanup/pendingCleanup, so it is reclaimed with the
// rest of the aggregate state instead of leaking.
typedef struct SBitsAggState {
  uint64_t bits;  // numeric mode accumulator, starts at the function's neutral value
  int32_t  len;   // binary mode value length in bytes, -1 until the first non-NULL value arrives
  uint8_t* buf;   // binary mode accumulator, exactly len bytes, allocated with the first value
} SBitsAggState;

bool getBitsAggFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  // The binary accumulator is a separate allocation whose size depends on the data, so the state
  // that lives in the result row is a fixed-size record for every input type.
  pEnv->calcMemSize = sizeof(SBitsAggState);
  return true;
}

int32_t bitsAggFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pCtx == NULL || pResultInfo == NULL ||
      pCtx->resDataInfo.interBufSize < (int32_t)sizeof(SBitsAggState)) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t funcType = fmGetFuncTypeFromId(pCtx->functionId);
  if (!fmBitsAggIsSupported(funcType)) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  int32_t code = functionSetup(pCtx, pResultInfo);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  SBitsAggState* pState = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  pState->bits = fmBitsAggNeutralValue(funcType);
  pState->len = -1;
  pState->buf = NULL;
  return TSDB_CODE_SUCCESS;
}

void bitsAggFunctionCleanup(SqlFunctionCtx* pCtx) {
  if (pCtx == NULL || GET_RES_INFO(pCtx) == NULL) {
    return;
  }

  SBitsAggState* pState = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  if (pState->buf != NULL) {
    taosMemoryFreeClear(pState->buf);
    pCtx->pendingCleanup -= 1;
    pCtx->needCleanup = pCtx->pendingCleanup > 0;
  }
  // No value means no length, so a re-used state starts out as "nothing seen yet" again.
  pState->len = -1;
}

static int32_t bitsAggReportLengthMismatch(SqlFunctionCtx* pCtx, int32_t expected, int32_t actual) {
  SET_ERROR_MSG("%s: binary operands of bitwise operators must be of equal length, lengths %d and %d",
                fmGetFuncName(pCtx->functionId), expected, actual);
  qError("%s: binary operands of bitwise operators must be of equal length, lengths %d and %d",
         fmGetFuncName(pCtx->functionId), expected, actual);
  return TSDB_CODE_FUNC_FUNTION_PARA_VALUE;
}

static int32_t bitsAggProcessBinary(SqlFunctionCtx* pCtx, SBitsAggState* pState, SColumnInfoData* pCol,
                                    int32_t funcType) {
  int32_t type = pCol->info.type;
  int32_t headerSize = IS_STR_DATA_BLOB(type) ? (int32_t)BLOBSTR_HEADER_SIZE : (int32_t)VARSTR_HEADER_SIZE;
  int32_t start = pCtx->input.startRowIndex;
  int32_t end = start + (int32_t)pCtx->input.numOfRows;

  for (int32_t i = start; i < end; ++i) {
    if (colDataIsNull_s(pCol, i)) {
      continue;
    }

    char*    data = colDataGetData(pCol, i);
    int32_t  len = IS_STR_DATA_BLOB(type) ? (int32_t)blobDataLen((void*)data) : (int32_t)varDataLen(data);
    uint8_t* value = (uint8_t*)data + headerSize;

    if (pState->len < 0) {
      // The first non-NULL value fixes the group's length: allocate exactly that many bytes and seed
      // the accumulator with it, so the cost stays "groups x length" (FS 5, FS 16.2).
      if (len > 0) {
        pState->buf = taosMemoryMalloc(len);
        if (pState->buf == NULL) {
          return terrno;
        }
        (void)memcpy(pState->buf, value, len);
        pCtx->needCleanup = true;
        pCtx->pendingCleanup += 1;
      }
      pState->len = len;
      continue;
    }

    if (len != pState->len) {
      return bitsAggReportLengthMismatch(pCtx, pState->len, len);
    }

    for (int32_t j = 0; j < len; ++j) {
      pState->buf[j] = (uint8_t)fmBitsAggCombine(pState->buf[j], value[j], funcType);
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t bitsAggProcessNumeric(SqlFunctionCtx* pCtx, SBitsAggState* pState, SColumnInfoData* pCol,
                                     int32_t funcType) {
  int32_t type = pCol->info.type;
  if (!(IS_INTEGER_TYPE(type) || type == TSDB_DATA_TYPE_BOOL)) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  int32_t typeMod = typeGetTypeModFromColInfo(&pCol->info);
  int32_t start = pCtx->input.startRowIndex;
  int32_t end = start + (int32_t)pCtx->input.numOfRows;
  for (int32_t i = start; i < end; ++i) {
    if (colDataIsNull_s(pCol, i)) {
      continue;
    }

    uint64_t value = 0;
    GET_TYPED_DATA(value, uint64_t, type, colDataGetData(pCol, i), typeMod);
    pState->bits = fmBitsAggCombine(pState->bits, value, funcType);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t bitsAggFunction(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo*  pResInfo = GET_RES_INFO(pCtx);
  SBitsAggState*        pState = GET_ROWCELL_INTERBUF(pResInfo);
  SInputColumnInfoData* pInput = &pCtx->input;

  if (pInput->numOfRows <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  SColumnInfoData* pCol = pInput->pData[0];
  if (pCol == NULL || IS_NULL_TYPE(pCol->info.type)) {
    // A NULL-typed input still yields one result row (neutral value for the numeric mode, NULL for
    // the binary mode). This is the shape used by the synthetic empty-input block, so mirror
    // count-like functions and publish the value unconditionally.
    SET_VAL(pResInfo, 1, 1);
    return TSDB_CODE_SUCCESS;
  }

  int32_t funcType = fmGetFuncTypeFromId(pCtx->functionId);
  int32_t code;
  if (pCol->info.type == TSDB_DATA_TYPE_VARBINARY || IS_STR_DATA_BLOB(pCol->info.type)) {
    code = bitsAggProcessBinary(pCtx, pState, pCol, funcType);
  } else {
    code = bitsAggProcessNumeric(pCtx, pState, pCol, funcType);
  }
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  // Both modes produce a value even when every row is NULL: the numeric accumulator keeps its
  // neutral value and the binary accumulator keeps len == -1 (finalize turns that into NULL).
  SET_VAL(pResInfo, 1, 1);
  return TSDB_CODE_SUCCESS;
}

int32_t bitsAggFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SBitsAggState*       pState = GET_ROWCELL_INTERBUF(pResInfo);
  int32_t              slotId = pCtx->pExpr->base.resSchema.slotId;
  SColumnInfoData*     pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (pCol == NULL) {
    return TSDB_CODE_OUT_OF_RANGE;
  }

  int32_t currentRow = pBlock->info.rows;
  int32_t code = TSDB_CODE_SUCCESS;
  if (IS_VAR_DATA_TYPE(pCol->info.type)) {
    // Binary mode: no non-NULL input means no length, so the result is NULL rather than a
    // zero-filled buffer of arbitrary length. A group of zero-length values has a length but no
    // allocated buffer, so it must publish an empty (non-NULL) value.
    bool        isNull = (pState->len < 0);
    const char* pData = pState->buf != NULL ? (const char*)pState->buf : "";
    pResInfo->isNullRes = isNull ? 1 : 0;
    code = varColSetVarData(pCol, currentRow, pData, isNull ? 0 : pState->len, isNull);
  } else {
    pResInfo->isNullRes = 0;
    code = colDataSetVal(pCol, currentRow, (const char*)&pState->bits, false);
  }

  return code;
}

// Generic time-weighted accumulation core, factored from twaFunction. Accumulates the
// time-integral INT v dt into *pOutput (using linear trapezoid or locf rectangle per `locf`),
// and, when wantSq is true, INT v^2 dt into *pd2Output. All timeline/dedup/order checks and
// the window-boundary interpolation handling are identical to twaFunction. This is used by
// every time-weighted variant except twavg_linear, which keeps calling twaFunction verbatim.
static int32_t doTwGenericFunction(SqlFunctionCtx* pCtx, bool locf, bool wantSq, double* pOutput,
                                   double* pd2Output, int64_t* pNumOfElems, SPoint1* pLast,
                                   STimeWindow* pWin, int8_t* pTsOrder) {
  int32_t               code = TSDB_CODE_SUCCESS;
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pInputCol = pInput->pData[0];
  SResultRowEntryInfo*  pResInfo = GET_RES_INFO(pCtx);
  SPoint1*              last = pLast;
  bool                  hasPrevTs = (last->key != INT64_MIN);

  if (IS_NULL_TYPE(pInputCol->info.type)) {
    *pNumOfElems = 0;
    goto _tw_over;
  }

  // Defense-in-depth type whitelist. Upstream param validation should already reject
  // non-numeric input, but the value reads below use GET_TYPED_DATA, whose default branch
  // silently reinterprets unexpected types (e.g. varchar length, timestamp as bigint) instead
  // of failing. Guard here so any validation bypass surfaces as an error, not garbage output.
  if (!IS_NUMERIC_TYPE(pInputCol->info.type)) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  funcInputUpdate(pCtx);
  SFuncInputRow row = {0};
  bool          result = false;
  if (pCtx->start.key != INT64_MIN && last->key == INT64_MIN) {
    while (1) {
      code = funcInputGetNextRow(pCtx, &row, &result);
      if (TSDB_CODE_SUCCESS != code) return code;
      if (!result) break;
      if (row.isDataNull) continue;
      if (pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, row.rowIndex)) {
        return TSDB_CODE_FUNC_INVALID_TIMELINE;
      }
      last->key = row.ts;
      GET_TYPED_DATA(last->val, double, pInputCol->info.type, row.pData, typeGetTypeModFromColInfo(&pInputCol->info));
      *pOutput += tw_get_area(pCtx->start, *last, locf);
      if (wantSq) *pd2Output += tw_get_area_sq(pCtx->start, *last, locf);
      pWin->skey = pCtx->start.key;
      (*pNumOfElems)++;
      hasPrevTs = true;
      break;
    }
  } else if (last->key == INT64_MIN) {
    while (1) {
      code = funcInputGetNextRow(pCtx, &row, &result);
      if (TSDB_CODE_SUCCESS != code) return code;
      if (!result) break;
      if (row.isDataNull) continue;
      if (pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, row.rowIndex)) {
        return TSDB_CODE_FUNC_INVALID_TIMELINE;
      }
      last->key = row.ts;
      GET_TYPED_DATA(last->val, double, pInputCol->info.type, row.pData, typeGetTypeModFromColInfo(&pInputCol->info));
      pWin->skey = last->key;
      (*pNumOfElems)++;
      hasPrevTs = true;
      break;
    }
  }
  SPoint1 st = {0};
  while (1) {
    code = funcInputGetNextRow(pCtx, &row, &result);
    if (TSDB_CODE_SUCCESS != code) return code;
    if (!result) break;
    if (row.isDataNull) continue;
    if (pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, row.rowIndex)) {
      return TSDB_CODE_FUNC_INVALID_TIMELINE;
    }
    (*pNumOfElems)++;
    // GET_TYPED_DATA covers every integer/float/double type and additionally converts
    // DECIMAL64/DECIMAL128 to double (via the column's typeMod). The value param is validated
    // to NUMERIC|DECIMAL upstream, so no default/error case is needed here.
    st.key = row.ts;
    GET_TYPED_DATA(st.val, double, pInputCol->info.type, row.pData, typeGetTypeModFromColInfo(&pInputCol->info));
    if (hasPrevTs && last->key == st.key) {
      return TSDB_CODE_FUNC_DUP_TIMESTAMP;
    }
    if (hasPrevTs) {
      if (*pTsOrder == 0) {
        *pTsOrder = (st.key > last->key) ? TSDB_ORDER_ASC : TSDB_ORDER_DESC;
      } else if ((*pTsOrder == TSDB_ORDER_DESC && st.key > last->key) ||
                 (*pTsOrder != TSDB_ORDER_DESC && st.key < last->key)) {
        return TSDB_CODE_FUNC_INVALID_TIMELINE;
      }
    }
    *pOutput += tw_get_area(*last, st, locf);
    if (wantSq) *pd2Output += tw_get_area_sq(*last, st, locf);
    *last = st;
    hasPrevTs = true;
  }

  // the last interpolated time window value
  if (pCtx->end.key != INT64_MIN) {
    *pOutput += tw_get_area(*last, pCtx->end, locf);
    if (wantSq) *pd2Output += tw_get_area_sq(*last, pCtx->end, locf);
    *last = pCtx->end;
    (*pNumOfElems)++;
  }
  pWin->ekey = last->key;

_tw_over:
  SET_VAL(pResInfo, 1, 1);
  return TSDB_CODE_SUCCESS;
}

// ---- twavg_locf: time-weighted average, last-observation-carried-forward ----
// Reuses getTwaFuncEnv / twaFunctionSetup / twaFinalize (STwaInfo layout); only the
// accumulation differs (rectangle vs trapezoid), driven by locf=true.
int32_t twavgLocfFunction(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  STwaInfo*            pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  return doTwGenericFunction(pCtx, true, false, &pInfo->dOutput, NULL, &pInfo->numOfElems, &pInfo->p,
                             &pInfo->win, &pInfo->tsOrder);
}

// ---- twsum: time-weighted sum (INT v dt), linear or locf ----
bool getTwsumFuncEnv(struct SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(STwsumInfo);
  return true;
}

int32_t twsumFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }
  STwsumInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  pInfo->dTwsumRes = 0;
  pInfo->dOutput = 0;
  pInfo->numOfElems = 0;
  pInfo->p.key = INT64_MIN;
  pInfo->win = TSWINDOW_INITIALIZER;
  pInfo->tsOrder = 0;
  // Output-unit divisor is not cached here; it is derived from the params at finalize
  // (twsumResolveTimeUnit), which also needs hasPrimaryKey (set per-block, not at setup).
  return TSDB_CODE_SUCCESS;
}

// Resolve the divisor (native ticks per output unit) from the param list. twsum caries
// FUNC_MGT_IMPLICIT_TS_FUNC, so the executor appends an implicit ts column (and a pk column
// on composite-key tables) AFTER the hidden db-precision param added by translateAddPrecOutDouble.
// Layout: [value, (time_unit?), precision, ts, (pk?)]. Precision sits just before ts, so its
// index is numOfParams-2-(hasPrimaryKey?1:0); that index also equals the user-arg count, so a
// user time_unit (already converted to native ticks by the parser) is present at param[1] when
// the index is >= 2.
static int64_t twsumResolveTimeUnit(SqlFunctionCtx* pCtx) {
  int32_t precIdx = pCtx->numOfParams - 2 - (pCtx->hasPrimaryKey ? 1 : 0);
  int64_t timeUnit;
  if (precIdx >= 2) {
    timeUnit = pCtx->param[1].param.i;  // explicit time_unit, in native ticks
  } else if (precIdx >= 0) {
    timeUnit = TSDB_TICK_PER_SECOND((uint8_t)pCtx->param[precIdx].param.i);  // default = 1 second
  } else {
    timeUnit = 1;
  }
  return (timeUnit > 0) ? timeUnit : 1;
}

int32_t twsumFunction(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  STwsumInfo*          pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  bool                 locf = fmIsTwLocfFunc(pCtx->functionId);
  return doTwGenericFunction(pCtx, locf, false, &pInfo->dOutput, NULL, &pInfo->numOfElems, &pInfo->p,
                             &pInfo->win, &pInfo->tsOrder);
}

int32_t twsumFinalize(struct SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  STwsumInfo*          pInfo = (STwsumInfo*)GET_ROWCELL_INTERBUF(pResInfo);
  if (pInfo->numOfElems == 0) {
    pResInfo->numOfRes = 0;
  } else {
    // A single point (or unbounded window) covers zero time span => integral is 0.
    if (pInfo->win.ekey == pInfo->win.skey || pInfo->win.ekey == INT64_MAX ||
        pInfo->win.skey == INT64_MIN) {
      pInfo->dTwsumRes = 0;
    } else {
      int64_t timeUnit = twsumResolveTimeUnit(pCtx);
      pInfo->dTwsumRes = pInfo->dOutput / (double)timeUnit;
    }
    pResInfo->numOfRes = 1;
  }
  return functionFinalize(pCtx, pBlock);
}

// ---- twvar: time-weighted population variance, linear or locf ----
// Var = (1/T)*INT (v-mu)^2 dt = (1/T)*INT v^2 dt - mu^2, where mu = (1/T)*INT v dt (== twa).
bool getTwvarFuncEnv(struct SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(STwvarInfo);
  return true;
}

int32_t twvarFunctionSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }
  STwvarInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  pInfo->dTwvarRes = 0;
  pInfo->dOutput = 0;
  pInfo->d2Output = 0;
  pInfo->numOfElems = 0;
  pInfo->p.key = INT64_MIN;
  pInfo->win = TSWINDOW_INITIALIZER;
  pInfo->tsOrder = 0;
  return TSDB_CODE_SUCCESS;
}

int32_t twvarFunction(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  STwvarInfo*          pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  bool                 locf = fmIsTwLocfFunc(pCtx->functionId);
  return doTwGenericFunction(pCtx, locf, true, &pInfo->dOutput, &pInfo->d2Output, &pInfo->numOfElems,
                             &pInfo->p, &pInfo->win, &pInfo->tsOrder);
}

int32_t twvarFinalize(struct SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  STwvarInfo*          pInfo = (STwvarInfo*)GET_ROWCELL_INTERBUF(pResInfo);
  if (pInfo->numOfElems == 0) {
    pResInfo->numOfRes = 0;
  } else {
    // A single point (or unbounded window) has zero spread.
    if (pInfo->win.ekey == pInfo->win.skey || pInfo->win.ekey == INT64_MAX ||
        pInfo->win.skey == INT64_MIN) {
      pInfo->dTwvarRes = 0;
    } else {
      double   T = (double)(pInfo->win.ekey - pInfo->win.skey);
      double   mu = pInfo->dOutput / T;
      double   var = pInfo->d2Output / T - mu * mu;
      pInfo->dTwvarRes = (var > 0) ? var : 0;  // guard tiny negative from rounding
    }
    pResInfo->numOfRes = 1;
  }
  return functionFinalize(pCtx, pBlock);
}

int32_t blockDistSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  STableBlockDistInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  pInfo->minRows = INT32_MAX;
  return TSDB_CODE_SUCCESS;
}

int32_t blockDistFunction(SqlFunctionCtx* pCtx) {
  const int32_t BLOCK_DIST_RESULT_ROWS = 25;

  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pInputCol = pInput->pData[0];
  SResultRowEntryInfo*  pResInfo = GET_RES_INFO(pCtx);
  STableBlockDistInfo*  pDistInfo = GET_ROWCELL_INTERBUF(pResInfo);

  STableBlockDistInfo p1 = {0};
  if (tDeserializeBlockDistInfo(varDataVal(pInputCol->pData), varDataLen(pInputCol->pData), &p1) < 0) {
    qError("failed to deserialize block dist info");
    return TSDB_CODE_FAILED;
  }
  for (int32_t i = 0; i < tListLen(p1.blockRowsHisto); ++i) {
    if (p1.blockRowsHisto[i] < 0 || (uint32_t)p1.blockRowsHisto[i] > p1.numOfBlocks) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
  }
  for (int32_t i = 0; i < tListLen(p1.blockRowsHistoFixed); ++i) {
    if (p1.blockRowsHistoFixed[i] < 0 || (uint32_t)p1.blockRowsHistoFixed[i] > p1.numOfBlocks) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
  }

  pDistInfo->numOfBlocks += p1.numOfBlocks;
  pDistInfo->numOfTables += p1.numOfTables;
  pDistInfo->numOfInmemRows += p1.numOfInmemRows;
  pDistInfo->numOfSttRows += p1.numOfSttRows;
  pDistInfo->totalSize += p1.totalSize;
  pDistInfo->totalRows += p1.totalRows;
  pDistInfo->numOfFiles += p1.numOfFiles;

  pDistInfo->defMinRows = p1.defMinRows;
  pDistInfo->defMaxRows = p1.defMaxRows;
  pDistInfo->rowSize = p1.rowSize;

  if (pDistInfo->minRows > p1.minRows) {
    pDistInfo->minRows = p1.minRows;
  }
  if (pDistInfo->maxRows < p1.maxRows) {
    pDistInfo->maxRows = p1.maxRows;
  }
  pDistInfo->numOfVgroups += (p1.numOfTables != 0 ? 1 : 0);
  for (int32_t i = 0; i < tListLen(pDistInfo->blockRowsHisto); ++i) {
    pDistInfo->blockRowsHisto[i] += p1.blockRowsHisto[i];
  }
  for (int32_t i = 0; i < tListLen(pDistInfo->blockRowsHistoFixed); ++i) {
    pDistInfo->blockRowsHistoFixed[i] += p1.blockRowsHistoFixed[i];
  }

  pResInfo->numOfRes = BLOCK_DIST_RESULT_ROWS;  // default output rows
  return TSDB_CODE_SUCCESS;
}

int32_t tSerializeBlockDistInfo(void* buf, int32_t bufLen, const STableBlockDistInfo* pInfo) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, pInfo->rowSize));

  TAOS_CHECK_EXIT(tEncodeU16(&encoder, pInfo->numOfFiles));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, pInfo->numOfBlocks));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, pInfo->numOfTables));

  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pInfo->totalSize));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pInfo->totalRows));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pInfo->maxRows));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pInfo->minRows));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pInfo->defMaxRows));
  TAOS_CHECK_EXIT(tEncodeI32(&encoder, pInfo->defMinRows));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, pInfo->numOfInmemRows));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, pInfo->numOfSttRows));
  TAOS_CHECK_EXIT(tEncodeU32(&encoder, pInfo->numOfVgroups));

  for (int32_t i = 0; i < tListLen(pInfo->blockRowsHisto); ++i) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pInfo->blockRowsHisto[i]));
  }

  for (int32_t i = 0; i < tListLen(pInfo->blockRowsHistoFixed); ++i) {
    TAOS_CHECK_EXIT(tEncodeI32(&encoder, pInfo->blockRowsHistoFixed[i]));
  }

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}

int32_t tDeserializeBlockDistInfo(void* buf, int32_t bufLen, STableBlockDistInfo* pInfo) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pInfo->rowSize));

  TAOS_CHECK_EXIT(tDecodeU16(&decoder, &pInfo->numOfFiles));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pInfo->numOfBlocks));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pInfo->numOfTables));

  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pInfo->totalSize));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pInfo->totalRows));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pInfo->maxRows));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pInfo->minRows));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pInfo->defMaxRows));
  TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pInfo->defMinRows));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pInfo->numOfInmemRows));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pInfo->numOfSttRows));
  TAOS_CHECK_EXIT(tDecodeU32(&decoder, &pInfo->numOfVgroups));

  for (int32_t i = 0; i < tListLen(pInfo->blockRowsHisto); ++i) {
    TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pInfo->blockRowsHisto[i]));
  }

  if (!tDecodeIsEnd(&decoder)) {
    for (int32_t i = 0; i < tListLen(pInfo->blockRowsHistoFixed); ++i) {
      TAOS_CHECK_EXIT(tDecodeI32(&decoder, &pInfo->blockRowsHistoFixed[i]));
    }
  }

_exit:
  tDecoderClear(&decoder);
  return code;
}

int32_t blockDistFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  STableBlockDistInfo* pData = GET_ROWCELL_INTERBUF(pResInfo);

  SColumnInfoData* pColInfo = taosArrayGet(pBlock->pDataBlock, 0);
  if (NULL == pColInfo) {
    return TSDB_CODE_OUT_OF_RANGE;
  }

  if (pData->totalRows == 0) {
    pData->minRows = 0;
  }

  int32_t row = 0;
  char    st[256] = {0};
  double  averageSize = 0;
  if (pData->numOfBlocks != 0) {
    averageSize = ((double)pData->totalSize) / pData->numOfBlocks;
  }
  uint64_t totalRawSize = pData->totalRows * pData->rowSize;
  double   compRatio = 0;
  if (totalRawSize != 0) {
    compRatio = pData->totalSize * 100 / (double)totalRawSize;
  }

  int32_t len = snprintf(varDataVal(st), sizeof(st) - VARSTR_HEADER_SIZE,
                         "Total_Blocks=[%d] Total_Size=[%.2f KiB] Average_size=[%.2f KiB] Compression_Ratio=[%.2f %c]",
                         pData->numOfBlocks, pData->totalSize / 1024.0, averageSize / 1024.0, compRatio, '%');

  varDataSetLen(st, len);
  int32_t code = colDataSetVal(pColInfo, row++, st, false);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  int64_t avgRows = 0;
  if (pData->numOfBlocks > 0) {
    avgRows = pData->totalRows / pData->numOfBlocks;
  }

  len = snprintf(varDataVal(st), sizeof(st) - VARSTR_HEADER_SIZE,
                 "Block_Rows=[%" PRId64 "] MinRows=[%d] MaxRows=[%d] AvgRows=[%" PRId64 "]", pData->totalRows,
                 pData->minRows, pData->maxRows, avgRows);
  varDataSetLen(st, len);
  code = colDataSetVal(pColInfo, row++, st, false);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  len = snprintf(varDataVal(st), sizeof(st) - VARSTR_HEADER_SIZE, "Inmem_Rows=[%u] Stt_Rows=[%u] ",
                 pData->numOfInmemRows, pData->numOfSttRows);
  varDataSetLen(st, len);
  code = colDataSetVal(pColInfo, row++, st, false);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  len = snprintf(varDataVal(st), sizeof(st) - VARSTR_HEADER_SIZE,
                 "Total_Tables=[%d] Total_Filesets=[%d] Total_Vgroups=[%d]", pData->numOfTables, pData->numOfFiles,
                 pData->numOfVgroups);

  varDataSetLen(st, len);
  code = colDataSetVal(pColInfo, row++, st, false);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  len = snprintf(varDataVal(st), sizeof(st) - VARSTR_HEADER_SIZE,
                 "--------------------------------------------------------------------------------");
  varDataSetLen(st, len);
  code = colDataSetVal(pColInfo, row++, st, false);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  int32_t maxVal = 0;
  int32_t minVal = INT32_MAX;
  int64_t histogramTotal = 0;
  for (int32_t i = 0; i < tListLen(pData->blockRowsHisto); ++i) {
    if (pData->blockRowsHisto[i] < 0) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    histogramTotal += pData->blockRowsHisto[i];
    if (maxVal < pData->blockRowsHisto[i]) {
      maxVal = pData->blockRowsHisto[i];
    }

    if (minVal > pData->blockRowsHisto[i]) {
      minVal = pData->blockRowsHisto[i];
    }
  }

  if (histogramTotal != pData->numOfBlocks) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  // maximum number of step is 80; use a nonzero factor for an empty histogram
  double factor = pData->numOfBlocks > 0 ? pData->numOfBlocks / 80.0 : 1.0;

  int32_t numOfBuckets = sizeof(pData->blockRowsHisto) / sizeof(pData->blockRowsHisto[0]);
  int32_t bucketRange = ceil(((double)(pData->defMaxRows - pData->defMinRows)) / numOfBuckets);

  for (int32_t i = 0; i < tListLen(pData->blockRowsHisto); ++i) {
    len =
        snprintf(varDataVal(st), sizeof(st) - VARSTR_HEADER_SIZE, "%04d |", pData->defMinRows + bucketRange * (i + 1));

    int32_t num = 0;
    if (pData->blockRowsHisto[i] > 0) {
      num = (pData->blockRowsHisto[i]) / factor;
    }
    num = TMIN(num, 80);

    for (int32_t j = 0; j < num; ++j) {
      if (len >= sizeof(st) - VARSTR_HEADER_SIZE - 1) {
        break;
      }
      varDataVal(st)[len++] = '|';
      varDataVal(st)[len] = '\0';
    }

    if (pData->blockRowsHisto[i] > 0) {
      double v = pData->blockRowsHisto[i] * 100.0 / pData->numOfBlocks;
      size_t remaining = sizeof(st) - VARSTR_HEADER_SIZE - len;
      int32_t written = snprintf(varDataVal(st) + len, remaining, "  %d (%.2f%c)", pData->blockRowsHisto[i], v, '%');
      if (written < 0) {
        return TSDB_CODE_FAILED;
      }
      len += TMIN((size_t)written, remaining - 1);
    }

    varDataSetLen(st, len);
    code = colDataSetVal(pColInfo, row++, st, false);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  return TSDB_CODE_SUCCESS;
}
int32_t blockDBUsageSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SDBBlockUsageInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  return TSDB_CODE_SUCCESS;
}
int32_t blockDBUsageFunction(SqlFunctionCtx* pCtx) {
  const int32_t BLOCK_DISK_USAGE_RESULT_ROWS = 2;

  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pInputCol = pInput->pData[0];
  SResultRowEntryInfo*  pResInfo = GET_RES_INFO(pCtx);
  SDBBlockUsageInfo*    pDistInfo = GET_ROWCELL_INTERBUF(pResInfo);

  SDBBlockUsageInfo p1 = {0};
  if (tDeserializeBlockDbUsage(varDataVal(pInputCol->pData), varDataLen(pInputCol->pData), &p1) < 0) {
    qError("failed to deserialize block dist info");
    return TSDB_CODE_FAILED;
  }

  pDistInfo->dataInDiskSize += p1.dataInDiskSize;
  pDistInfo->walInDiskSize += p1.walInDiskSize;
  pDistInfo->rawDataSize += p1.rawDataSize;
  pResInfo->numOfRes = BLOCK_DISK_USAGE_RESULT_ROWS;  // default output rows
  return TSDB_CODE_SUCCESS;
}

int32_t tSerializeBlockDbUsage(void* buf, int32_t bufLen, const SDBBlockUsageInfo* pInfo) {
  SEncoder encoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  int32_t  tlen;
  tEncoderInit(&encoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartEncode(&encoder));

  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pInfo->dataInDiskSize));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pInfo->walInDiskSize));
  TAOS_CHECK_EXIT(tEncodeU64(&encoder, pInfo->rawDataSize));

  tEndEncode(&encoder);

_exit:
  if (code) {
    tlen = code;
  } else {
    tlen = encoder.pos;
  }
  tEncoderClear(&encoder);
  return tlen;
}
int32_t tDeserializeBlockDbUsage(void* buf, int32_t bufLen, SDBBlockUsageInfo* pInfo) {
  SDecoder decoder = {0};
  int32_t  code = 0;
  int32_t  lino;
  tDecoderInit(&decoder, buf, bufLen);

  TAOS_CHECK_EXIT(tStartDecode(&decoder));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pInfo->dataInDiskSize));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pInfo->walInDiskSize));
  TAOS_CHECK_EXIT(tDecodeU64(&decoder, &pInfo->rawDataSize));

_exit:
  tDecoderClear(&decoder);
  return code;
}
int32_t blockDBUsageFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SDBBlockUsageInfo*   pData = GET_ROWCELL_INTERBUF(pResInfo);

  SColumnInfoData* pColInfo = taosArrayGet(pBlock->pDataBlock, 0);
  if (NULL == pColInfo) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  int32_t len = 0;
  int32_t row = 0;
  char    st[256] = {0};

  uint64_t totalDiskSize = pData->dataInDiskSize;
  uint64_t rawDataSize = pData->rawDataSize;
  double   compressRatio = 0;
  if (rawDataSize != 0) {
    compressRatio = totalDiskSize * 100 / (double)rawDataSize;
    len = tsnprintf(varDataVal(st), sizeof(st) - VARSTR_HEADER_SIZE, "Compress_ratio=[%.2f%%]", compressRatio);
  } else {
    len = tsnprintf(varDataVal(st), sizeof(st) - VARSTR_HEADER_SIZE, "Compress_ratio=[NULL]");
  }

  varDataSetLen(st, len);
  int32_t code = colDataSetVal(pColInfo, row++, st, false);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  len =
      snprintf(varDataVal(st), sizeof(st) - VARSTR_HEADER_SIZE, "Disk_occupied=[%" PRId64 "k]", pData->dataInDiskSize);
  varDataSetLen(st, len);
  code = colDataSetVal(pColInfo, row++, st, false);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  return code;
}

bool getDerivativeFuncEnv(struct SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SDerivInfo);
  return true;
}

int32_t derivativeFuncSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResInfo) {
  if (pResInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SDerivInfo* pDerivInfo = GET_ROWCELL_INTERBUF(pResInfo);

  pDerivInfo->ignoreNegative = pCtx->param[2].param.i;
  pDerivInfo->prevTs = -1;
  pDerivInfo->tsWindow = pCtx->param[1].param.i;
  pDerivInfo->valueSet = false;
  pDerivInfo->tsOrder = 0;
  return TSDB_CODE_SUCCESS;
}

int32_t derivativeFunction(SqlFunctionCtx* pCtx) { return TSDB_CODE_SUCCESS; }

static int32_t DoDerivativeFunction(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SDerivInfo*          pDerivInfo = GET_ROWCELL_INTERBUF(pResInfo);

  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pInputCol = pInput->pData[0];

  int32_t          numOfElems = 0;
  SColumnInfoData* pOutput = (SColumnInfoData*)pCtx->pOutput;
  SColumnInfoData* pTsOutput = pCtx->pTsOutput;
  int32_t          code = TSDB_CODE_SUCCESS;

  funcInputUpdate(pCtx);

  double        v = 0;
  SFuncInputRow row = {0};
  bool          result = false;
  while (1) {
    code = funcInputGetNextRow(pCtx, &row, &result);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    if (!result) {
      break;
    }
    if (row.isDataNull) {
      continue;
    }

    bool tsIsNull = pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, row.rowIndex);
    if (tsIsNull) {
      return TSDB_CODE_FUNC_INVALID_TIMELINE;
    }

    char* d = row.pData;
    GET_TYPED_DATA(v, double, pInputCol->info.type, d, typeGetTypeModFromColInfo(&pInputCol->info));

    int32_t pos = pCtx->offset + numOfElems;
    if (!pDerivInfo->valueSet) {
      pDerivInfo->valueSet = true;
      pDerivInfo->prevValue = v;
      pDerivInfo->prevTs = row.ts;
      continue;
    }

    if (row.ts == pDerivInfo->prevTs) {
      return TSDB_CODE_FUNC_DUP_TIMESTAMP;
    }

    if (pDerivInfo->tsOrder == 0) {
      pDerivInfo->tsOrder = (row.ts > pDerivInfo->prevTs) ? TSDB_ORDER_ASC : TSDB_ORDER_DESC;
    } else if ((pDerivInfo->tsOrder == TSDB_ORDER_ASC && row.ts < pDerivInfo->prevTs) ||
               (pDerivInfo->tsOrder == TSDB_ORDER_DESC && row.ts > pDerivInfo->prevTs)) {
      return TSDB_CODE_FUNC_INVALID_TIMELINE;
    }

    int64_t outTs = row.ts;
    double  r = 0;
    if (pDerivInfo->tsOrder == TSDB_ORDER_DESC) {
      r = ((pDerivInfo->prevValue - v) * pDerivInfo->tsWindow) / (pDerivInfo->prevTs - row.ts);
      outTs = pDerivInfo->prevTs;
    } else {
      r = ((v - pDerivInfo->prevValue) * pDerivInfo->tsWindow) / (row.ts - pDerivInfo->prevTs);
    }

    if (!(pDerivInfo->ignoreNegative && r < 0)) {
      if (isinf(r) || isnan(r)) {
        colDataSetNULL(pOutput, pos);
      } else {
        code = colDataSetVal(pOutput, pos, (const char*)&r, false);
        if (code != TSDB_CODE_SUCCESS) {
          return code;
        }
      }

      if (pTsOutput != NULL) {
        colDataSetInt64(pTsOutput, pos, &outTs);
      }

      if (pCtx->subsidiaries.num > 0) {
        code = appendSelectivityCols(pCtx, row.block, row.rowIndex, pos);
        if (code != TSDB_CODE_SUCCESS) {
          return code;
        }
      }

      numOfElems++;
    }

    pDerivInfo->prevValue = v;
    pDerivInfo->prevTs = row.ts;
  }

  pResInfo->numOfRes = numOfElems;

  return TSDB_CODE_SUCCESS;
}

int32_t derivativeFunctionByRow(SArray* pCtxArray) {
  for (int32_t i = 0; i < taosArrayGetSize(pCtxArray); ++i) {
    SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
    int32_t         code = DoDerivativeFunction(pCtx);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

// The frozen unit is constant for this point's calculation. Reuse the native
// arithmetic and row selection with that unit, including subnormal doubles.
int32_t streamDerivativeFunctionByRow(SArray* pCtxArray) {
  for (int32_t i = 0; i < taosArrayGetSize(pCtxArray); ++i) {
    SqlFunctionCtx* pCtx = *(SqlFunctionCtx**)taosArrayGet(pCtxArray, i);
    SDerivInfo* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
    int32_t precision = pCtx->param[3].param.i;
    int64_t ticks = TSDB_TICK_PER_SECOND(precision);
    const char* data = NULL;
    int8_t type = TSDB_DATA_TYPE_NULL;
    // Placeholder replacement can fold the frozen Tag into a literal. Its
    // variant already owns a varstr for string types and an INT64 for integers.
    SFunctParam* pParam = &pCtx->param[1];
    if (pParam->type == FUNC_PARAM_TYPE_VALUE) {
      type = pParam->param.nType;
      if (IS_INTEGER_TYPE(type)) {
        type = IS_UNSIGNED_NUMERIC_TYPE(type) ? TSDB_DATA_TYPE_UBIGINT : TSDB_DATA_TYPE_BIGINT;
        data = (const char*)&pParam->param.i;
      } else if (type != TSDB_DATA_TYPE_NULL) {
        data = pParam->param.pz;
      }
    } else if (pCtx->input.numOfRows > 0) {
      SColumnInfoData* pUnit = pCtx->input.pData[1];
      if (pUnit == NULL) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      type = pUnit->info.type;
      int32_t row = pCtx->input.startRowIndex;
      if (!colDataIsNull_s(pUnit, row)) data = colDataGetData(pUnit, row);
    }
    // Invalid units are reported and converted to NULL by the outer scalar.
    // Retain the legacy one-second row selection for those configurations.
    if (data != NULL && scalarStreamDerivativeDuration(data, type, precision, &ticks) != NULL) {
      ticks = TSDB_TICK_PER_SECOND(precision);
    }
    pInfo->tsWindow = ticks;
    int32_t code = DoDerivativeFunction(pCtx);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t getIrateInfoSize(int32_t pkBytes) { return (int32_t)sizeof(SRateInfo) + 2 * pkBytes; }

bool getIrateFuncEnv(struct SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  int32_t pkBytes = (pFunc->hasPk) ? pFunc->pkBytes : 0;
  pEnv->calcMemSize = getIrateInfoSize(pkBytes);
  return true;
}

int32_t irateFuncSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResInfo) {
  if (pResInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SRateInfo* pInfo = GET_ROWCELL_INTERBUF(pResInfo);

  pInfo->firstKey = INT64_MIN;
  pInfo->lastKey = INT64_MIN;
  pInfo->firstValue = (double)INT64_MIN;
  pInfo->lastValue = (double)INT64_MIN;

  pInfo->hasResult = 0;
  return TSDB_CODE_SUCCESS;
}

static int32_t doSaveRateInfo(SqlFunctionCtx* pCtx, SRateInfo* pRateInfo,
                              bool isFirst, int64_t ts, char* pk, double v) {
  if (isFirst) {
    pRateInfo->firstValue = v;
    pRateInfo->firstKey = ts;
    if (pRateInfo->firstPk) {
      int32_t pkBytes;
      if (IS_VAR_DATA_TYPE(pRateInfo->pkType)) {
        pkBytes = calcStrBytesByType(pRateInfo->pkType, pk);
        // Each pk slot in the interbuf is pkBytes wide (see initializeRateInfo); a virtual
        // table column may carry a value wider than declared (the full source value is
        // returned by design) -- refuse to overrun the slot.
        if (pkBytes > pRateInfo->pkBytes) {
          int32_t code = getFuncInputBufferError(pCtx, 0, pkBytes);
          qError("irate pk value needs %d bytes, slot width is %d, "
                 "code:0x%x(%s)", pkBytes, pRateInfo->pkBytes,
                 (uint32_t)code, tstrerror(code));
          return code;
        }
      } else {
        pkBytes = pRateInfo->pkBytes;
      }
      (void)memcpy(pRateInfo->firstPk, pk, pkBytes);
    }
  } else {
    pRateInfo->lastValue = v;
    pRateInfo->lastKey = ts;
    if (pRateInfo->lastPk) {
      int32_t pkBytes;
      if (IS_VAR_DATA_TYPE(pRateInfo->pkType)) {
        pkBytes = calcStrBytesByType(pRateInfo->pkType, pk);
        // Same oversized-pk guard as the firstPk slot above.
        if (pkBytes > pRateInfo->pkBytes) {
          int32_t code = getFuncInputBufferError(pCtx, 0, pkBytes);
          qError("irate pk value needs %d bytes, slot width is %d, "
                 "code:0x%x(%s)", pkBytes, pRateInfo->pkBytes,
                 (uint32_t)code, tstrerror(code));
          return code;
        }
      } else {
        pkBytes = pRateInfo->pkBytes;
      }
      (void)memcpy(pRateInfo->lastPk, pk, pkBytes);
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t initializeRateInfo(SqlFunctionCtx* pCtx, SRateInfo* pRateInfo,
                                  const SRateInfo* pInputInfo) {
  if (pCtx->hasPrimaryKey) {
    int8_t pkType = pInputInfo != NULL ? pInputInfo->pkType
                                     : pCtx->input.pPrimaryKey->info.type;
    int32_t pkBytes = pInputInfo != NULL ? pInputInfo->pkBytes
                                       : pCtx->input.pPrimaryKey->info.bytes;
    if (pInputInfo == NULL) {
      const tExprNode* expr = getFuncExpr(pCtx);
      const SFunctionNode* func =
          expr != NULL ? expr->_function.pFunctNode : NULL;
      // The allocated key slots follow the plan, not the current block width.
      if (func != NULL && func->hasPk && IS_VAR_DATA_TYPE(pkType)) {
        pkBytes = func->pkBytes;
      }
    }
    int64_t need = (int64_t)sizeof(SRateInfo) + 2LL * pkBytes;
    if (pkBytes < 0 || need > pCtx->resDataInfo.interBufSize) {
      int32_t code = TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
      qError("irate key slots need %" PRId64 " bytes, interbuf capacity "
             "is %d, code:0x%x(%s)", need, pCtx->resDataInfo.interBufSize,
             (uint32_t)code, tstrerror(code));
      return code;
    }
    pRateInfo->pkType = pkType;
    pRateInfo->pkBytes = pkBytes;
    pRateInfo->firstPk = pRateInfo->pkData;
    pRateInfo->lastPk = pRateInfo->pkData + pkBytes;
  } else {
    pRateInfo->pkType = TSDB_DATA_TYPE_NULL;
    pRateInfo->pkBytes = 0;
    pRateInfo->firstPk = NULL;
    pRateInfo->lastPk = NULL;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t irateFunction(SqlFunctionCtx* pCtx) {
  int32_t              code = TSDB_CODE_SUCCESS;
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SRateInfo*           pRateInfo = GET_ROWCELL_INTERBUF(pResInfo);

  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pInputCol = pInput->pData[0];

  SColumnInfoData* pOutput = (SColumnInfoData*)pCtx->pOutput;

  funcInputUpdate(pCtx);

  code = initializeRateInfo(pCtx, pRateInfo, NULL);
  if (code != TSDB_CODE_SUCCESS) return code;

  int32_t       numOfElems = 0;
  int32_t       type = pInputCol->info.type;
  SFuncInputRow row = {0};
  bool          result = false;
  while (1) {
    code = funcInputGetNextRow(pCtx, &row, &result);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    if (!result) {
      break;
    }
    if (row.isDataNull) {
      continue;
    }
    // Skip NULL timeline rows
    if (pInput->pPTS->hasNull && colDataIsNull_f(pInput->pPTS, row.rowIndex)) {
      continue;
    }

    char*  data = row.pData;
    double v = 0;
    GET_TYPED_DATA(v, double, type, data, typeGetTypeModFromColInfo(&pInputCol->info));

    if (INT64_MIN == pRateInfo->lastKey) {
      code = doSaveRateInfo(pCtx, pRateInfo, false, row.ts, row.pPk, v);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      pRateInfo->hasResult = 1;
      continue;
    }

    if (row.ts > pRateInfo->lastKey) {
      if ((INT64_MIN == pRateInfo->firstKey) || pRateInfo->lastKey > pRateInfo->firstKey) {
        code = doSaveRateInfo(pCtx, pRateInfo, true, pRateInfo->lastKey,
                              pRateInfo->lastPk, pRateInfo->lastValue);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
      }
      code = doSaveRateInfo(pCtx, pRateInfo, false, row.ts, row.pPk, v);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      continue;
    } else if (row.ts == pRateInfo->lastKey) {
      continue;  // skip duplicate timestamp
    }

    if ((INT64_MIN == pRateInfo->firstKey) || row.ts > pRateInfo->firstKey) {
      code = doSaveRateInfo(pCtx, pRateInfo, true, row.ts, row.pPk, v);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    } else if (row.ts == pRateInfo->firstKey) {
      continue;  // skip duplicate timestamp
    }
  }

  numOfElems++;

  SET_VAL(pResInfo, numOfElems, 1);
  return TSDB_CODE_SUCCESS;
}

static double doCalcRate(const SRateInfo* pRateInfo, double tickPerSec) {
  if ((INT64_MIN == pRateInfo->lastKey) || (INT64_MIN == pRateInfo->firstKey) ||
      (pRateInfo->firstKey >= pRateInfo->lastKey)) {
    return 0.0;
  }

  double diff = 0;
  // If the previous value of the last is greater than the last value, only keep the last point instead of the delta
  // value between two values.
  diff = pRateInfo->lastValue;
  if (diff >= pRateInfo->firstValue) {
    diff -= pRateInfo->firstValue;
  }

  int64_t duration = pRateInfo->lastKey - pRateInfo->firstKey;
  if (duration == 0) {
    return 0;
  }

  return (duration > 0) ? ((double)diff) / (duration / tickPerSec) : 0.0;
}

static int32_t irateTransferInfoImpl(TSKEY inputKey, SRateInfo* pInput, SRateInfo* pOutput, bool isFirstKey) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (inputKey > pOutput->lastKey) {
    code = doSaveRateInfo(NULL, pOutput, true, pOutput->lastKey,
                          pOutput->lastPk, pOutput->lastValue);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    if (isFirstKey) {
      code = doSaveRateInfo(NULL, pOutput, false, pInput->firstKey,
                            pInput->firstPk, pInput->firstValue);
    } else {
      code = doSaveRateInfo(NULL, pOutput, false, pInput->lastKey,
                            pInput->lastPk, pInput->lastValue);
    }
  } else if ((inputKey < pOutput->lastKey) && (inputKey > pOutput->firstKey)) {
    if (isFirstKey) {
      code = doSaveRateInfo(NULL, pOutput, true, pInput->firstKey,
                            pInput->firstPk, pInput->firstValue);
    } else {
      code = doSaveRateInfo(NULL, pOutput, true, pInput->lastKey,
                            pInput->lastPk, pInput->lastValue);
    }
  } else {
    // inputKey < pOutput->firstKey
  }
  return code;
}

static int32_t irateCopyInfo(SRateInfo* pInput, SRateInfo* pOutput) {
  int32_t code = doSaveRateInfo(NULL, pOutput, true, pInput->firstKey,
                                pInput->firstPk, pInput->firstValue);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  return doSaveRateInfo(NULL, pOutput, false, pInput->lastKey, pInput->lastPk,
                        pInput->lastValue);
}

static int32_t irateTransferInfo(SRateInfo* pInput, SRateInfo* pOutput) {
  if ((pInput->firstKey != INT64_MIN &&
       (pInput->firstKey == pOutput->firstKey || pInput->firstKey == pOutput->lastKey)) ||
      (pInput->lastKey != INT64_MIN && (pInput->lastKey == pOutput->firstKey || pInput->lastKey == pOutput->lastKey))) {
    return TSDB_CODE_SUCCESS;
  }

  if (pOutput->hasResult == 0) {
    int32_t code = irateCopyInfo(pInput, pOutput);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    pOutput->hasResult = pInput->hasResult;
    return TSDB_CODE_SUCCESS;
  }

  if (pInput->firstKey != INT64_MIN) {
    int32_t code = irateTransferInfoImpl(pInput->firstKey, pInput, pOutput, true);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  if (pInput->lastKey != INT64_MIN) {
    int32_t code = irateTransferInfoImpl(pInput->lastKey, pInput, pOutput, false);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  pOutput->hasResult = pInput->hasResult;
  return TSDB_CODE_SUCCESS;
}

int32_t irateFunctionMerge(SqlFunctionCtx* pCtx) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pCol = pInput->pData[0];
  if (pCol->info.type != TSDB_DATA_TYPE_BINARY) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }
  if (pCtx->pExpr == NULL || pCtx->pExpr->pExpr == NULL ||
      pCtx->pExpr->pExpr->_function.pFunctNode == NULL) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  SFunctionNode* pFunc = pCtx->pExpr->pExpr->_function.pFunctNode;
  int32_t        expectedPkBytes = pFunc->hasPk ? pFunc->pkBytes : 0;
  SRateInfo*     pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));

  int32_t start = pInput->startRowIndex;
  for (int32_t i = start; i < start + pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pCol, i)) {
      continue;
    }
    char*      data = colDataGetData(pCol, i);
    if (data == NULL || varDataLen(data) < sizeof(SRateInfo)) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    SRateInfo* pInputInfo = (SRateInfo*)varDataVal(data);
    int64_t expectedBytes = (int64_t)sizeof(SRateInfo) + 2LL * pInputInfo->pkBytes;
    if (pInputInfo->pkBytes < 0 || pInputInfo->pkBytes != expectedPkBytes ||
        expectedBytes != varDataLen(data) || expectedBytes > INT32_MAX) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    if (pInputInfo->pkBytes > 0) {
      if (pInputInfo->pkType <= TSDB_DATA_TYPE_NULL || pInputInfo->pkType >= TSDB_DATA_TYPE_MAX) {
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
      pInputInfo->firstPk = pInputInfo->pkData;
      pInputInfo->lastPk = pInputInfo->pkData + pInputInfo->pkBytes;
      int32_t pkHeaderBytes = IS_STR_DATA_BLOB(pInputInfo->pkType) ? BLOBSTR_HEADER_SIZE : VARSTR_HEADER_SIZE;
      int32_t firstPkBytes = IS_VAR_DATA_TYPE(pInputInfo->pkType)
                                 ? calcStrBytesByType(pInputInfo->pkType, pInputInfo->firstPk)
                                 : pInputInfo->pkBytes;
      int32_t lastPkBytes = IS_VAR_DATA_TYPE(pInputInfo->pkType)
                                ? calcStrBytesByType(pInputInfo->pkType, pInputInfo->lastPk)
                                : pInputInfo->pkBytes;
      if ((IS_VAR_DATA_TYPE(pInputInfo->pkType) &&
           (pInputInfo->pkBytes < pkHeaderBytes || firstPkBytes < pkHeaderBytes ||
            firstPkBytes > pInputInfo->pkBytes || lastPkBytes < pkHeaderBytes ||
            lastPkBytes > pInputInfo->pkBytes)) ||
          (!IS_VAR_DATA_TYPE(pInputInfo->pkType) &&
           tDataTypes[pInputInfo->pkType].bytes != pInputInfo->pkBytes)) {
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
      if (pInfo->hasResult && pInfo->pkType != pInputInfo->pkType) {
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
    } else {
      pInputInfo->firstPk = NULL;
      pInputInfo->lastPk = NULL;
    }
    int32_t code = initializeRateInfo(pCtx, pInfo, pInputInfo);
    if (code != TSDB_CODE_SUCCESS) return code;
    if (pInputInfo->hasResult) {
      code = irateTransferInfo(pInputInfo, pInfo);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
    }
  }

  if (pInfo->hasResult) {
    GET_RES_INFO(pCtx)->numOfRes = 1;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t iratePartialFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SRateInfo*           pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  int32_t              resultBytes = getIrateInfoSize(pInfo->pkBytes);
  char*                res = taosMemoryCalloc(resultBytes + VARSTR_HEADER_SIZE, sizeof(char));

  if (NULL == res) {
    return terrno;
  }
  (void)memcpy(varDataVal(res), pInfo, resultBytes);
  varDataSetLen(res, resultBytes);

  int32_t          slotId = pCtx->pExpr->base.resSchema.slotId;
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    taosMemoryFree(res);
    return TSDB_CODE_OUT_OF_RANGE;
  }

  int32_t code = colDataSetVal(pCol, pBlock->info.rows, res, false);

  taosMemoryFree(res);
  return code;
}

int32_t irateFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  int32_t          slotId = pCtx->pExpr->base.resSchema.slotId;
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    return TSDB_CODE_OUT_OF_RANGE;
  }

  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  pResInfo->isNullRes = (pResInfo->numOfRes == 0) ? 1 : 0;

  SRateInfo* pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  double     result = doCalcRate(pInfo, (double)TSDB_TICK_PER_SECOND(pCtx->param[1].param.i));
  int32_t    code = colDataSetVal(pCol, pBlock->info.rows, (const char*)&result, pResInfo->isNullRes);

  return code;
}

int32_t groupConstValueFunction(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SGroupKeyInfo*       pInfo = GET_ROWCELL_INTERBUF(pResInfo);
  bool                 isWindow = pCtx->hasWindowOrGroup && pCtx->hasWindow;

  if (pInfo->hasResult && (!isWindow || !pInfo->isNull)) {
    // If already has result for 'group by' or
    // has non-null result for 'window', we can skip left data blocks.
    goto _group_value_over;
  }

  int32_t               valueRowIndex = -1;
  SInputColumnInfoData* pInput = &pCtx->input;
  const SColumnInfoData* pInputCol = pCtx->pWindowStateKey != NULL ? pCtx->pWindowStateKey : pInput->pData[0];
  if (pInputCol == NULL) {
    pInfo->isNull = true;
    pInfo->hasResult = true;
    goto _group_value_over;
  }
  bool                 constGroupKey = pCtx->pWindowStateKey != NULL;
  if (pInputCol->info.noData && pCtx->pSrcBlock != NULL && pCtx->pExpr != NULL &&
      pCtx->pExpr->base.pParam != NULL &&
      fmGetFuncTypeFromId(pCtx->functionId) == FUNCTION_TYPE_GROUP_KEY &&
      pCtx->pExpr->base.numOfParams == 1 && pCtx->pExpr->base.pParam[0].type == FUNC_PARAM_TYPE_COLUMN &&
      pCtx->pExpr->base.pParam[0].pCol != NULL) {
    int32_t slotId = pCtx->pExpr->base.pParam[0].pCol->slotId;
    SConstTagColumn* pConst = blockDataGetConstTagColumn(pCtx->pSrcBlock, slotId);
    if (pConst != NULL) {
      if (pCtx->pSrcBlock->info.id.uid == 0) {
        pInfo->isNull = true;
        pInfo->hasResult = true;
        goto _group_value_over;
      }
      if (pCtx->pSrcBlock->pDataBlock == NULL) {
        qError("constant group key source column missing, slot:%d", slotId);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      SColumnInfoData* pSrcCol = taosArrayGet(pCtx->pSrcBlock->pDataBlock, slotId);
      if (pSrcCol != pInputCol) {
        qError("constant group key source mismatch, slot:%d", slotId);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      if (pConst->uid == 0 || pConst->uid != pCtx->pSrcBlock->info.id.uid) {
        qError("constant group key uid mismatch, slot:%d blockUid:%" PRIu64 " valueUid:%" PRIu64,
               slotId, pCtx->pSrcBlock->info.id.uid, pConst->uid);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      if (pConst->column.info.type != pInputCol->info.type || pConst->column.info.bytes != pInputCol->info.bytes) {
        qError("constant group key type mismatch, slot:%d constType:%d/%d inputType:%d/%d", slotId,
               pConst->column.info.type, pConst->column.info.bytes, pInputCol->info.type, pInputCol->info.bytes);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      pInputCol = &pConst->column;
      constGroupKey = true;
    }
  }

  // try to find a non-null value
  if (pInputCol != NULL && NULL != pInputCol->pData) {
    if (constGroupKey) {
      if (pInput->numOfRows > 0 && !colDataIsNull_s(pInputCol, 0)) {
        valueRowIndex = 0;
      }
    } else if (isWindow) {
      // for 'window', non-null value can appear at any row of any data block
      int64_t startIndex = pInput->startRowIndex;
      int64_t endIndex = pInput->startRowIndex + pInput->numOfRows - 1;
      for (int64_t i = startIndex; i <= endIndex; ++i) {
        if (!colDataIsNull_s(pInputCol, i)) {
          valueRowIndex = i;
          break;
        }
      }
    } else {
      // for 'group by', just take the first row
      if (!colDataIsNull_s(pInputCol, pInput->startRowIndex)) {
        valueRowIndex = pInput->startRowIndex;
      }
    }
  }

  if (valueRowIndex != -1) {
    // found a non-null value
    char*   data = colDataGetData(pInputCol, valueRowIndex);
    int32_t copyLen = IS_VAR_DATA_TYPE(pInputCol->info.type) ? calcStrBytesByType(pInputCol->info.type, data)
                                                             : pInputCol->info.bytes;
    // The interbuf cell is sized by the declared column width (see getGroupKeyFuncEnv); a
    // virtual table column may carry a value wider than declared (the full source value is
    // returned by design) -- refuse to overrun it.
    int32_t bufCap = pCtx->resDataInfo.interBufSize - (int32_t)sizeof(SGroupKeyInfo);
    if (copyLen > bufCap) {
      int32_t code = getFuncInputBufferError(pCtx, copyLen, 0);
      qError("group key value needs %d bytes, interbuf capacity is %d, "
             "code:0x%x(%s)", copyLen, bufCap, (uint32_t)code, tstrerror(code));
      return code;
    }
    (void)memcpy(pInfo->data, data, copyLen);
    pInfo->isNull = false;
  } else {
    // all values are null or first value is null for group by
    pInfo->isNull = true;
  }
  pInfo->hasResult = true;

_group_value_over:
  SET_VAL(pResInfo, 1, 1);
  return TSDB_CODE_SUCCESS;
}

int32_t groupKeyFunction(SqlFunctionCtx* pCtx) { return groupConstValueFunction(pCtx); }

int32_t groupConstValueFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  int32_t          slotId = pCtx->pExpr->base.resSchema.slotId;
  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    return TSDB_CODE_OUT_OF_RANGE;
  }

  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);

  SGroupKeyInfo* pInfo = GET_ROWCELL_INTERBUF(pResInfo);

  if (pInfo->hasResult) {
    int32_t currentRow = pBlock->info.rows;
    for (; currentRow < pBlock->info.rows + pResInfo->numOfRes; ++currentRow) {
      code = colDataSetVal(pCol, currentRow, pInfo->data, pInfo->isNull ? true : false);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
  } else {
    pResInfo->numOfRes = 0;
  }

  return code;
}

int32_t groupKeyFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) { return groupConstValueFinalize(pCtx, pBlock); }

int32_t groupKeyCombine(SqlFunctionCtx* pDestCtx, SqlFunctionCtx* pSourceCtx) {
  SResultRowEntryInfo* pDResInfo = GET_RES_INFO(pDestCtx);
  SGroupKeyInfo*       pDBuf = GET_ROWCELL_INTERBUF(pDResInfo);

  SResultRowEntryInfo* pSResInfo = GET_RES_INFO(pSourceCtx);
  SGroupKeyInfo*       pSBuf = GET_ROWCELL_INTERBUF(pSResInfo);

  // escape rest of data blocks to avoid first entry to be overwritten.
  if (pDBuf->hasResult) {
    goto _group_key_over;
  }

  if (pSBuf->isNull) {
    pDBuf->isNull = true;
    pDBuf->hasResult = true;
    goto _group_key_over;
  }

  int32_t copyLen = IS_VAR_DATA_TYPE(pSourceCtx->resDataInfo.type)
                        ? calcStrBytesByType(pSourceCtx->resDataInfo.type, pSBuf->data)
                        : pSourceCtx->resDataInfo.bytes;
  // Same oversized-virtual-column guard as groupConstValueFunction: refuse to overrun the
  // destination interbuf cell.
  int32_t bufCap = pDestCtx->resDataInfo.interBufSize - (int32_t)sizeof(SGroupKeyInfo);
  if (copyLen > bufCap) {
    qError("group key value needs %d bytes, interbuf capacity is %d", copyLen, bufCap);
    return TSDB_CODE_QRY_NOT_ENOUGH_BUFFER;
  }
  (void)memcpy(pDBuf->data, pSBuf->data, copyLen);

  pDBuf->hasResult = true;

_group_key_over:

  SET_VAL(pDResInfo, 1, 1);
  return TSDB_CODE_SUCCESS;
}

int32_t cachedLastRowFunction(SqlFunctionCtx* pCtx) {
  int32_t numOfElems = 0;

  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SFirstLastRes*       pInfo = GET_ROWCELL_INTERBUF(pResInfo);

  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pInputCol = pInput->pData[0];

  int32_t bytes = pInputCol->info.bytes;
  pInfo->bytes = bytes;

  SColumnInfoData* pkCol = pInput->pPrimaryKey;
  pInfo->pkType = -1;
  __compar_fn_t pkCompareFn = NULL;
  if (pCtx->hasPrimaryKey) {
    pInfo->pkType = pkCol->info.type;
    pInfo->pkBytes = pkCol->info.bytes;
    pkCompareFn = getKeyComparFunc(pInfo->pkType, TSDB_ORDER_DESC);
  }

  // data is guaranteed to be in descending order
  for (int32_t i = pInput->numOfRows + pInput->startRowIndex - 1; i >= pInput->startRowIndex; --i) {
    numOfElems++;

    bool  isNull = colDataIsNull(pInputCol, pInput->numOfRows, i, NULL);
    char* data = isNull ? NULL : colDataGetData(pInputCol, i);

    TSKEY cts = getRowPTs(pInput->pPTS, i);
    if (pResInfo->numOfRes == 0 || pInfo->ts < cts) {
      int32_t code = doSaveLastrow(pCtx, data, i, cts, pInfo);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      pResInfo->numOfRes = 1;
    }
  }

  SET_VAL(pResInfo, numOfElems, 1);
  return TSDB_CODE_SUCCESS;
}

bool getCorrFuncEnv(SFunctionNode* pFunc, SFuncExecEnv* pEnv) {
  pEnv->calcMemSize = sizeof(SCorrRes);
  return true;
}

int32_t corrFuncSetup(SqlFunctionCtx* pCtx, SResultRowEntryInfo* pResultInfo) {
  if (pResultInfo->initialized) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_CODE_SUCCESS != functionSetup(pCtx, pResultInfo)) {
    return TSDB_CODE_FUNC_SETUP_ERROR;
  }

  SCorrRes* pRes = GET_ROWCELL_INTERBUF(pResultInfo);
  (void)memset(pRes, 0, sizeof(SCorrRes));
  return TSDB_CODE_SUCCESS;
}

int32_t corrFunction(SqlFunctionCtx* pCtx) {
  int32_t               numOfElem = 0;
  SInputColumnInfoData* pInput = &pCtx->input;
  int32_t               xType = pInput->pData[0]->info.type;
  int32_t               yType = pInput->pData[1]->info.type;
  SCorrRes*             pCorrRes = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));

  // computing based on the true data block
  SColumnInfoData* pLeft = pInput->pData[0];   // left
  SColumnInfoData* pRight = pInput->pData[1];  // right

  int32_t leftMod = typeGetTypeModFromColInfo(&pLeft->info);
  int32_t rightMod = typeGetTypeModFromColInfo(&pRight->info);
  int32_t start = pInput->startRowIndex;
  int32_t numOfRows = pInput->numOfRows;

  if (IS_NULL_TYPE(xType) || IS_NULL_TYPE(yType)) {
    numOfElem = 0;
    goto _over;
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    double pInputX = 0, pInputY = 0;

    if (colDataIsNull_f(pLeft, i) || colDataIsNull_f(pRight, i)) {
      continue;
    }

    char* pXVal = colDataGetData(pLeft, i);
    char* pYVal = colDataGetData(pRight, i);

    GET_TYPED_DATA(pInputX, double, xType, pXVal, leftMod);
    GET_TYPED_DATA(pInputY, double, yType, pYVal, rightMod);

    pCorrRes->sumLeft += pInputX;
    pCorrRes->sumRight += pInputY;

    pCorrRes->quadLeft += pInputX * pInputX;
    pCorrRes->quadRight += pInputY * pInputY;

    pCorrRes->productVal += pInputX * pInputY;

    pCorrRes->count += 1;
    numOfElem += 1;
  }

_over:
  // data in the check operation are all null, not output
  SET_VAL(GET_RES_INFO(pCtx), numOfElem, 1);
  return TSDB_CODE_SUCCESS;
}

int32_t corrFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SCorrRes*             pRes = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  double                avg;

  if (pRes->count == 0) {
    GET_RES_INFO(pCtx)->numOfRes = 0;
    return functionFinalize(pCtx, pBlock);
  }

  /**
    numerator = sum_xy - (sum_x * sum_y) / n
    denominator_x = math.sqrt(sum_x2 - (sum_x**2) / n)
    denominator_y = math.sqrt(sum_y2 - (sum_y**2) / n)

    if denominator_x == 0 or denominator_y == 0:
        return 0.0
    res = numerator / (denominator_x * denominator_y)
  */

  if (pRes->count == 1) {
    pRes->result = 0.0;
  } else {
    double numerator = pRes->productVal - (pRes->sumLeft * pRes->sumRight) / pRes->count;
    double dnmX = sqrt(pRes->quadLeft - pRes->sumLeft * pRes->sumLeft / pRes->count);
    double dnmY = sqrt(pRes->quadRight - pRes->sumRight * pRes->sumRight / pRes->count);

    if (DBL_EQUAL(dnmX, 0.0) || DBL_EQUAL(dnmY, 0.0)) {
      pRes->result = 0.0;
    } else {
      pRes->result = numerator / (dnmX * dnmY);

      if (pRes->result > 1 || pRes->result < -1) {
        qError("invalid corr results, %.4f, numerator:%.4f, dnmX:%.4f, dnmY:%.4f", pRes->result, numerator, dnmX, dnmY);
        if (pRes->result > 1) {
          pRes->result = 1;
        } else if (pRes->result < -1) {
          pRes->result = -1;
        }
      }
    }
  }

  return functionFinalize(pCtx, pBlock);
}

int32_t getCorrInfoSize() { return sizeof(SCorrRes); }

int32_t corrPartialFinalize(SqlFunctionCtx* pCtx, SSDataBlock* pBlock) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  SStdRes*             pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));
  int32_t              resultBytes = getCorrInfoSize();
  char*                res = taosMemoryCalloc(resultBytes + VARSTR_HEADER_SIZE, sizeof(char));
  int32_t              slotId = pCtx->pExpr->base.resSchema.slotId;
  int32_t              code = 0;

  if (NULL == res) {
    return terrno;
  }

  (void)memcpy(varDataVal(res), pInfo, resultBytes);
  varDataSetLen(res, resultBytes);

  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slotId);
  if (NULL == pCol) {
    taosMemoryFree(res);
    return TSDB_CODE_OUT_OF_RANGE;
  }

  code = colDataSetVal(pCol, pBlock->info.rows, res, false);

  taosMemoryFree(res);
  return code;
}

int32_t corrFuncMerge(SqlFunctionCtx* pCtx) {
  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnInfoData*      pCol = pInput->pData[0];

  if (IS_NULL_TYPE(pCol->info.type)) {
    SET_VAL(GET_RES_INFO(pCtx), 0, 1);
    return TSDB_CODE_SUCCESS;
  }

  if (pCol->info.type != TSDB_DATA_TYPE_BINARY) {
    return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
  }

  SCorrRes* pInfo = GET_ROWCELL_INTERBUF(GET_RES_INFO(pCtx));

  for (int32_t i = pInput->startRowIndex; i < pInput->startRowIndex + pInput->numOfRows; ++i) {
    if (colDataIsNull_s(pCol, i)) {
      continue;
    }

    char*     data = colDataGetData(pCol, i);
    if (data == NULL || varDataLen(data) != sizeof(SCorrRes)) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    SCorrRes* pInputInfo = (SCorrRes*)varDataVal(data);

    if (pInputInfo->count == 0) {
      continue;
    }

    // pOutput->type = pInput->type;
    if (pInfo->count == 0) {
      TAOS_MEMCPY(pInfo, pInputInfo, sizeof(SCorrRes));
    } else if (pInfo->count > 0) {
      pInfo->productVal += pInputInfo->productVal;
      pInfo->quadLeft += pInputInfo->quadLeft;
      pInfo->quadRight += pInputInfo->quadRight;
      pInfo->sumLeft += pInputInfo->sumLeft;
      pInfo->sumRight += pInputInfo->sumRight;
      pInfo->count += pInputInfo->count;
    }
  }

  SET_VAL(GET_RES_INFO(pCtx), pInfo->count, 1);
  return TSDB_CODE_SUCCESS;
}

int32_t hasNullFunction(SqlFunctionCtx* pCtx) {
  SResultRowEntryInfo* pResInfo = GET_RES_INFO(pCtx);
  bool* pRes = GET_ROWCELL_INTERBUF(pResInfo);
  if (*pRes) {
    return TSDB_CODE_SUCCESS;
  }

  SInputColumnInfoData* pInput = &pCtx->input;
  SColumnDataAgg*       pAgg = pInput->pColumnDataAgg[0];
  SColumnInfoData* pCol = pInput->pData[0];

  if (pInput->numOfRows > 0) {
    pResInfo->numOfRes = 1;
  }

  if (IS_NULL_TYPE(pCol->info.type) && pInput->numOfRows > 0) {
    *pRes = true;
    return TSDB_CODE_SUCCESS;
  }

  if (pInput->colDataSMAIsSet) {
    if (pAgg->numOfNull > 0) {
      *pRes = true;
      return TSDB_CODE_SUCCESS;
    }

    if (pInput->numOfRows <= INT16_MAX) {
      return TSDB_CODE_SUCCESS;
    }
  }

  int32_t start = pInput->startRowIndex;
  int32_t end = start + pInput->numOfRows;

  if (pCol->hasNull) {
    for (int32_t i = start; i < end; ++i) {
      if (colDataIsNull_s(pCol, i)) {
        *pRes = true;
        break;
      }
    }
  }  

  return TSDB_CODE_SUCCESS;
}

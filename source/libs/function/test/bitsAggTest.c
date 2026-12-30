/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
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

// Unit tests for the MySQL-compatible bitwise aggregates BIT_AND/BIT_OR/BIT_XOR.
//
// The SQL suite cannot build a merge input whose partial values have different byte lengths: all
// rows of one group live in the same vnode, so a length mismatch is always caught in the partial
// stage. These tests call the aggregate callbacks directly with synthesized partial blocks, which
// is the only way to cover the merge-stage equal-length validation (TS 6.4.2 #10) and the numeric
// partial/merge neutral-value handling. The binary accumulator is a per-group heap buffer sized
// from the first value's length, so the tests also pin down that partial results keep their byte
// length across merges.

#include <stdio.h>
#include <string.h>

#include "builtinsimpl.h"
#include "functionMgt.h"
#include "os.h"
#include "tdataformat.h"
#include "tdatablock.h"

// Large enough for the aggregate state plus every value used below; the real inter-buffer size is
// computed by getBitsAggFuncEnv() at plan time.
#define TEST_INTER_BUF_SIZE 512

static int32_t gFailures = 0;

#define CHECK_TRUE(cond, what)                                             \
  do {                                                                     \
    if (!(cond)) {                                                         \
      (void)fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, what); \
      ++gFailures;                                                         \
    }                                                                      \
  } while (0)

#define CHECK_CODE(actual, expected, what)                                                      \
  do {                                                                                          \
    int32_t _code = (actual);                                                                    \
    if (_code != (expected)) {                                                                   \
      (void)fprintf(stderr, "FAIL %s:%d: %s returned 0x%x (%s), expected 0x%x (%s)\n", __FILE__, \
                    __LINE__, what, (uint32_t)_code, tstrerror(_code), (uint32_t)(expected),      \
                    tstrerror(expected));                                                        \
      ++gFailures;                                                                               \
    }                                                                                            \
  } while (0)

typedef struct STestAgg {
  SqlFunctionCtx  pCtx;
  SExprInfo       expr;      // finalize() reads the result slot from the expression schema
  char*           state;     // SResultRowEntryInfo followed by the function's inter-buffer
  SSDataBlock*    out;       // finalize() destination block
  SColumnInfoData* dataPtrs[1];  // pCtx.input.pData: the parameter column of the current block
} STestAgg;

static void makeVarBinaryCol(SColumnInfoData* pCol, const uint8_t* value, int32_t len, int32_t declaredBytes) {
  (void)memset(pCol, 0, sizeof(*pCol));
  pCol->info.type = TSDB_DATA_TYPE_VARBINARY;
  pCol->info.bytes = declaredBytes + VARSTR_HEADER_SIZE;

  int32_t code = colInfoDataEnsureCapacity(pCol, 1, false);
  CHECK_CODE(code, TSDB_CODE_SUCCESS, "colInfoDataEnsureCapacity(varbinary)");
  if (code != TSDB_CODE_SUCCESS) {
    return;
  }

  char        buf[64] = {0};
  VarDataLenT varLen = (VarDataLenT)len;
  (void)memcpy(buf, &varLen, VARSTR_HEADER_SIZE);
  if (len > 0) {
    (void)memcpy(buf + VARSTR_HEADER_SIZE, value, len);
  }
  CHECK_CODE(colDataSetVal(pCol, 0, buf, false), TSDB_CODE_SUCCESS, "colDataSetVal(varbinary)");
}

static void makeNullCol(SColumnInfoData* pCol, int32_t type, int32_t bytes) {
  (void)memset(pCol, 0, sizeof(*pCol));
  pCol->info.type = type;
  pCol->info.bytes = bytes;

  int32_t code = colInfoDataEnsureCapacity(pCol, 1, false);
  CHECK_CODE(code, TSDB_CODE_SUCCESS, "colInfoDataEnsureCapacity(NULL column)");
  if (code == TSDB_CODE_SUCCESS) {
    CHECK_CODE(colDataSetVal(pCol, 0, NULL, true), TSDB_CODE_SUCCESS, "colDataSetVal(NULL column)");
  }
}

static void makeU64Col(SColumnInfoData* pCol, uint64_t value) {
  (void)memset(pCol, 0, sizeof(*pCol));
  pCol->info.type = TSDB_DATA_TYPE_UBIGINT;
  pCol->info.bytes = tDataTypes[TSDB_DATA_TYPE_UBIGINT].bytes;

  int32_t code = colInfoDataEnsureCapacity(pCol, 1, false);
  CHECK_CODE(code, TSDB_CODE_SUCCESS, "colInfoDataEnsureCapacity(ubigint)");
  if (code == TSDB_CODE_SUCCESS) {
    CHECK_CODE(colDataSetVal(pCol, 0, (const char*)&value, false), TSDB_CODE_SUCCESS, "colDataSetVal(ubigint)");
  }
}

static void resetAgg(STestAgg* pAgg, const char* funcName, int32_t resType, int32_t resBytes) {
  (void)memset(pAgg, 0, sizeof(*pAgg));

  int32_t funcId = fmGetFuncId(funcName);
  CHECK_TRUE(funcId >= 0, "function id lookup");

  pAgg->state = taosMemoryCalloc(1, sizeof(SResultRowEntryInfo) + TEST_INTER_BUF_SIZE);
  CHECK_TRUE(pAgg->state != NULL, "state allocation");
  if (pAgg->state == NULL) {
    return;
  }

  pAgg->expr.base.resSchema.slotId = 0;
  pAgg->expr.base.resSchema.type = resType;
  pAgg->expr.base.resSchema.bytes = resBytes;

  pAgg->pCtx.pExpr = &pAgg->expr;
  pAgg->pCtx.functionId = funcId;
  pAgg->pCtx.resultInfo = (SResultRowEntryInfo*)pAgg->state;
  pAgg->pCtx.resDataInfo.type = resType;
  pAgg->pCtx.resDataInfo.bytes = resBytes;
  pAgg->pCtx.resDataInfo.interBufSize = TEST_INTER_BUF_SIZE;
  pAgg->pCtx.input.numOfInputCols = 1;
  pAgg->pCtx.input.pData = pAgg->dataPtrs;

  CHECK_CODE(bitsAggFunctionSetup(&pAgg->pCtx, pAgg->pCtx.resultInfo), TSDB_CODE_SUCCESS, "bitsAggFunctionSetup");
}

static void destroyAgg(STestAgg* pAgg) {
  blockDataDestroy(pAgg->out);
  pAgg->out = NULL;
  if (pAgg->state != NULL) {
    // Release the per-group heap accumulator the same way the executor does.
    bitsAggFunctionCleanup(&pAgg->pCtx);
    taosMemoryFree(pAgg->state);
    pAgg->state = NULL;
  }
}

// Feeds one partial result (a single row) to the merge stage of the aggregate.
static int32_t mergePartial(STestAgg* pAgg, SColumnInfoData* pCol) {
  pAgg->pCtx.input.pData[0] = pCol;
  pAgg->pCtx.input.startRowIndex = 0;
  pAgg->pCtx.input.numOfRows = 1;
  pAgg->pCtx.input.totalRows = 1;
  return bitsAggFunction(&pAgg->pCtx);
}

// Finalizes into a fresh block and returns the resulting column.
static SColumnInfoData* finalizeAgg(STestAgg* pAgg, int32_t resType, int32_t resBytes) {
  blockDataDestroy(pAgg->out);
  pAgg->out = NULL;
  CHECK_CODE(createDataBlock(&pAgg->out), TSDB_CODE_SUCCESS, "createDataBlock");
  if (pAgg->out == NULL) {
    return NULL;
  }

  SColumnInfoData col = {0};
  col.info.type = resType;
  col.info.bytes = resBytes;
  CHECK_CODE(colInfoDataEnsureCapacity(&col, 1, true), TSDB_CODE_SUCCESS, "colInfoDataEnsureCapacity(output)");
  CHECK_CODE(blockDataAppendColInfo(pAgg->out, &col), TSDB_CODE_SUCCESS, "blockDataAppendColInfo");

  CHECK_CODE(bitsAggFinalize(&pAgg->pCtx, pAgg->out), TSDB_CODE_SUCCESS, "bitsAggFinalize");
  return taosArrayGet(pAgg->out->pDataBlock, 0);
}

static void checkBinaryResult(SColumnInfoData* pOutCol, const uint8_t* expected, int32_t len, bool allowNull) {
  CHECK_TRUE(pOutCol != NULL, "binary result column exists");
  if (pOutCol == NULL) {
    return;
  }

  if (allowNull && colDataIsNull_s(pOutCol, 0)) {
    return;
  }

  CHECK_TRUE(!colDataIsNull_s(pOutCol, 0), "binary result is not NULL");
  if (colDataIsNull_s(pOutCol, 0)) {
    return;
  }

  const char* data = colDataGetData(pOutCol, 0);
  CHECK_TRUE(varDataLen(data) == len, "binary result length");
  if (varDataLen(data) == len) {
    CHECK_TRUE(memcmp(varDataVal(data), expected, len) == 0, "binary result bytes");
  }
}

// ---- merge stage: equal-length validation for the binary mode (TS 6.4.2 #10) ----
static void testBinaryMergeLengthMismatch(void) {
  STestAgg        agg;
  SColumnInfoData partial;
  const uint8_t   twoBytes[] = {0x0A, 0x0B};
  const uint8_t   threeBytes[] = {0x01, 0x02, 0x03};

  resetAgg(&agg, "bit_or", TSDB_DATA_TYPE_VARBINARY, 4 + VARSTR_HEADER_SIZE);

  makeVarBinaryCol(&partial, twoBytes, sizeof(twoBytes), 4);
  CHECK_CODE(mergePartial(&agg, &partial), TSDB_CODE_SUCCESS, "merge first partial");

  makeVarBinaryCol(&partial, threeBytes, sizeof(threeBytes), 4);
  CHECK_CODE(mergePartial(&agg, &partial), TSDB_CODE_FUNC_FUNTION_PARA_VALUE,
             "merge partial with a different length");

  // The error must be diagnosable: function name plus the equal-length rule.
  CHECK_TRUE(terrMsg != NULL && strstr(terrMsg, "bit_or") != NULL, "error message names the function");
  CHECK_TRUE(terrMsg != NULL && strstr(terrMsg, "must be of equal length") != NULL,
             "error message reports the equal-length rule");

  // An equal-length partial after the rejected one still merges into the first partial, i.e. the
  // failed block left the accumulator untouched.
  makeVarBinaryCol(&partial, twoBytes, sizeof(twoBytes), 4);
  CHECK_CODE(mergePartial(&agg, &partial), TSDB_CODE_SUCCESS, "merge after rejected partial");

  SColumnInfoData* pOutCol = finalizeAgg(&agg, TSDB_DATA_TYPE_VARBINARY, 4 + VARSTR_HEADER_SIZE);
  checkBinaryResult(pOutCol, twoBytes, sizeof(twoBytes), false);

  colDataDestroy(&partial);
  destroyAgg(&agg);
}

// ---- merge stage: per-byte combination of equal-length partials ----
static void testBinaryMergeCombine(void) {
  static const struct {
    const char* name;
    uint8_t     expected[2];
  } cases[] = {
      {"bit_or", {0x0E, 0x0F}},
      {"bit_and", {0x08, 0x09}},
      {"bit_xor", {0x06, 0x06}},
  };
  const uint8_t a[] = {0x0A, 0x0B};
  const uint8_t b[] = {0x0C, 0x0D};

  for (int32_t i = 0; i < (int32_t)(sizeof(cases) / sizeof(cases[0])); ++i) {
    STestAgg        agg;
    SColumnInfoData partial;

    resetAgg(&agg, cases[i].name, TSDB_DATA_TYPE_VARBINARY, 2 + VARSTR_HEADER_SIZE);

    makeVarBinaryCol(&partial, a, sizeof(a), 2);
    CHECK_CODE(mergePartial(&agg, &partial), TSDB_CODE_SUCCESS, "merge first binary partial");
    makeVarBinaryCol(&partial, b, sizeof(b), 2);
    CHECK_CODE(mergePartial(&agg, &partial), TSDB_CODE_SUCCESS, "merge second binary partial");

    SColumnInfoData* pOutCol = finalizeAgg(&agg, TSDB_DATA_TYPE_VARBINARY, 2 + VARSTR_HEADER_SIZE);
    checkBinaryResult(pOutCol, cases[i].expected, 2, false);

    colDataDestroy(&partial);
    destroyAgg(&agg);
  }
}

// ---- merge stage: NULL partials ----
static void testBinaryMergeNullPartials(void) {
  const int32_t   declBytes = 2;
  const int32_t   colBytes = declBytes + VARSTR_HEADER_SIZE;
  const uint8_t   value[] = {0x0A, 0x0B};
  STestAgg        onlyNull;
  SColumnInfoData partial;

  resetAgg(&onlyNull, "bit_and", TSDB_DATA_TYPE_VARBINARY, colBytes);
  makeNullCol(&partial, TSDB_DATA_TYPE_VARBINARY, colBytes);
  CHECK_CODE(mergePartial(&onlyNull, &partial), TSDB_CODE_SUCCESS, "merge only NULL partials");

  // Only NULL partials carry no length, so the binary result is NULL.
  SColumnInfoData* pOutCol = finalizeAgg(&onlyNull, TSDB_DATA_TYPE_VARBINARY, colBytes);
  CHECK_TRUE(pOutCol != NULL && colDataIsNull_s(pOutCol, 0), "all-NULL partials produce NULL");
  colDataDestroy(&partial);
  destroyAgg(&onlyNull);

  STestAgg agg;
  resetAgg(&agg, "bit_and", TSDB_DATA_TYPE_VARBINARY, colBytes);

  // A vgroup without any usable value contributes a NULL partial, which the merge must skip.
  makeNullCol(&partial, TSDB_DATA_TYPE_VARBINARY, colBytes);
  CHECK_CODE(mergePartial(&agg, &partial), TSDB_CODE_SUCCESS, "merge NULL partial");

  makeVarBinaryCol(&partial, value, sizeof(value), declBytes);
  CHECK_CODE(mergePartial(&agg, &partial), TSDB_CODE_SUCCESS, "merge value after NULL partial");

  pOutCol = finalizeAgg(&agg, TSDB_DATA_TYPE_VARBINARY, colBytes);
  checkBinaryResult(pOutCol, value, sizeof(value), false);

  colDataDestroy(&partial);
  destroyAgg(&agg);
}

// ---- merge stage: zero-length binary partials stay empty, not NULL ----
static void testBinaryMergeEmptyValue(void) {
  const int32_t   colBytes = 2 + VARSTR_HEADER_SIZE;
  STestAgg        agg;
  SColumnInfoData partial;

  resetAgg(&agg, "bit_or", TSDB_DATA_TYPE_VARBINARY, colBytes);
  makeVarBinaryCol(&partial, NULL, 0, 2);
  CHECK_CODE(mergePartial(&agg, &partial), TSDB_CODE_SUCCESS, "merge empty binary partial");

  SColumnInfoData* pOutCol = finalizeAgg(&agg, TSDB_DATA_TYPE_VARBINARY, colBytes);
  CHECK_TRUE(pOutCol != NULL && !colDataIsNull_s(pOutCol, 0), "zero-length input is not NULL");
  if (pOutCol != NULL && !colDataIsNull_s(pOutCol, 0)) {
    CHECK_TRUE(varDataLen(colDataGetData(pOutCol, 0)) == 0, "zero-length binary result");
  }

  colDataDestroy(&partial);
  destroyAgg(&agg);
}

// ---- merge stage: numeric partials keep the 64-bit pattern and the neutral value ----
static void testNumericMergePartials(void) {
  static const struct {
    const char* name;
    uint64_t    lhs;
    uint64_t    rhs;
    uint64_t    expected;
    uint64_t    neutral;
  } cases[] = {
      {"bit_and", 0xF0F0F0F0F0F0F0F0ULL, 0x0F0F0F0F0F0F0F0FULL, 0x0000000000000000ULL, UINT64_MAX},
      {"bit_or", 0xF0F0F0F0F0F0F0F0ULL, 0x0F0F0F0F0F0F0F0FULL, 0xFFFFFFFFFFFFFFFFULL, 0ULL},
      {"bit_xor", 0xF0F0F0F0F0F0F0F0ULL, 0x0F0F0F0F0F0F0F0FULL, 0xFFFFFFFFFFFFFFFFULL, 0ULL},
  };

  for (int32_t i = 0; i < (int32_t)(sizeof(cases) / sizeof(cases[0])); ++i) {
    STestAgg        agg;
    SColumnInfoData partial;

    resetAgg(&agg, cases[i].name, TSDB_DATA_TYPE_UBIGINT, 8);
    makeU64Col(&partial, cases[i].lhs);
    CHECK_CODE(mergePartial(&agg, &partial), TSDB_CODE_SUCCESS, "merge first numeric partial");
    makeU64Col(&partial, cases[i].rhs);
    CHECK_CODE(mergePartial(&agg, &partial), TSDB_CODE_SUCCESS, "merge second numeric partial");

    SColumnInfoData* pOutCol = finalizeAgg(&agg, TSDB_DATA_TYPE_UBIGINT, 8);
    CHECK_TRUE(pOutCol != NULL && !colDataIsNull_s(pOutCol, 0), "numeric result is not NULL");
    if (pOutCol != NULL && !colDataIsNull_s(pOutCol, 0)) {
      CHECK_TRUE(*(uint64_t*)colDataGetData(pOutCol, 0) == cases[i].expected, "combined numeric result");
    }
    colDataDestroy(&partial);
    destroyAgg(&agg);

    // Only NULL partials fall back to the function's neutral value.
    STestAgg onlyNull;
    resetAgg(&onlyNull, cases[i].name, TSDB_DATA_TYPE_UBIGINT, 8);
    makeNullCol(&partial, TSDB_DATA_TYPE_UBIGINT, 8);
    CHECK_CODE(mergePartial(&onlyNull, &partial), TSDB_CODE_SUCCESS, "merge NULL numeric partial");

    pOutCol = finalizeAgg(&onlyNull, TSDB_DATA_TYPE_UBIGINT, 8);
    CHECK_TRUE(pOutCol != NULL && !colDataIsNull_s(pOutCol, 0), "neutral numeric result is not NULL");
    if (pOutCol != NULL && !colDataIsNull_s(pOutCol, 0)) {
      CHECK_TRUE(*(uint64_t*)colDataGetData(pOutCol, 0) == cases[i].neutral, "neutral numeric result");
    }
    colDataDestroy(&partial);
    destroyAgg(&onlyNull);
  }
}

int main(void) {
  testBinaryMergeLengthMismatch();
  testBinaryMergeCombine();
  testBinaryMergeNullPartials();
  testBinaryMergeEmptyValue();
  testNumericMergePartials();

  if (gFailures != 0) {
    (void)fprintf(stderr, "bitsAggTest: %d failure(s)\n", gFailures);
    return 1;
  }

  (void)printf("bitsAggTest: all checks passed\n");
  return 0;
}

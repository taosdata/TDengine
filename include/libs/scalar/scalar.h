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

#ifndef TDENGINE_SCALAR_H
#define TDENGINE_SCALAR_H

#ifdef __cplusplus
extern "C" {
#endif

#include "function.h"
#include "nodes.h"
#include "querynodes.h"

typedef int32_t (*sclFetchFromRemote)(void*, int32_t, SNode*);
typedef bool    (*sclIsTaskKilled)(void*);

typedef struct SFilterInfo SFilterInfo;
typedef struct SStreamDerivativeLogState SStreamDerivativeLogState;

// Parse a validated integer/VARCHAR/NCHAR unit into source-precision ticks.
// NULL denotes success. The returned error text is static.
const char* scalarStreamDerivativeDuration(const char* data, int8_t type, int32_t precision, int64_t* ticks);

// Runner-owned diagnostic state; shared by its calculations and freed on undeploy.
int32_t scalarCreateStreamDerivativeLogState(SStreamDerivativeLogState** ppState);
void scalarDestroyStreamDerivativeLogState(SStreamDerivativeLogState* pState);
typedef struct SCorrelationTaskSession SCorrelationTaskSession;
typedef struct SCorrelationRuntimeOps SCorrelationRuntimeOps;
typedef struct SCorrelationWaitHooks SCorrelationWaitHooks;

// Borrowed for one Scalar/Filter invocation. A missing row range selects the
// full input block; JOIN row positions apply to the named input blocks only.
typedef struct SCorrelationEvalContext {
  SCorrelationTaskSession*      pSession;
  const SCorrelationRuntimeOps* pOps;
  const SArray*                 pInheritedParams;
  const SCorrelationWaitHooks*  pWait;
  const SArray*                 pSubquerySources;  // Borrowed noncorrelated producer endpoints.
  bool                          hasRowRange;
  int32_t                       rowStart;
  int32_t                       rowEnd;
  bool                          hasJoinRows;
  int64_t                       leftBlockId;
  int64_t                       rightBlockId;
  int32_t                       leftRow;
  int32_t                       rightRow;
  void*                         pStatsContext;  // Borrowed; may be NULL.
  // Called after each input row. called reports whether invokeScalar ran;
  // elapsedUs covers that call. A nonzero return aborts evaluation.
  int32_t (*recordStats)(void* pContext, int32_t templateId, bool called, int64_t elapsedUs);
} SCorrelationEvalContext;

// Hooks run after arguments are prepared. Replay fills output on a hit, capture records a successful native call.
typedef struct SScalarPartitionEval {
  void *context;
  int32_t (*replay)(void *context, const SFunctionNode *node, const SScalarParam *input, int32_t inputNum,
                    SScalarParam *output);
  int32_t (*capture)(void *context, const SFunctionNode *node, const SScalarParam *input, int32_t inputNum,
                     const SScalarParam *output);
} SScalarPartitionEval;

typedef struct SScalarExtraInfo {
  void*              pStreamInfo;
  void*              pStreamRange;
  void*              pSubJobCtx;
  bool               isStream;
  sclFetchFromRemote fp;
  uint64_t           streamGen;
  void*              pTaskInfo;    // opaque task handle for kill check
  sclIsTaskKilled    isTaskKilled; // points to executor's isTaskKilled()
  const SCorrelationEvalContext*  pCorrelation;
  const SScalarPartitionEval     *partitionEval;
  // Time window range used to evaluate window pseudo columns (_wstart/_wend/_wduration).
  bool               hasWinInfo;
  int64_t            winStartTs;
  int64_t            winEndTs;
} SScalarExtraInfo;

int64_t scalarGetStatementTimestamp(const SFunctionNode *pFunc, int64_t statementTimeNs);
int32_t scalarGetOperatorResultType(SOperatorNode *pOp);
int32_t scalarGetCompOperatorResultType(SOperatorNode *pOp);

/*
pNode will be freed in API;
*pRes need to freed in caller
*/
int32_t scalarCalculateConstants(SNode *pNode, SNode **pRes);
int32_t scalarCalculateConstantsFromDual(SNode *pNode, SNode **pRes);
int32_t scalarCalculateRemoteConstants(SNode *pNode, SNode **pRes);
int32_t scalarCalculateProjectionConstants(SNode *pNode, SNode **pRes);
int32_t scalarCalculateProjectionConstantsFromDual(SNode *pNode, SNode **pRes);

int32_t scalarConvertOpValueNodeTs(SOperatorNode *node);

/*
pDst need to freed in caller
*/
int32_t scalarCalculate(SNode *pNode, SArray *pBlockList, SScalarParam *pDst, SScalarExtraInfo* pExtra);
int32_t scalarCalculateInRange(SNode *pNode, SArray *pBlockList, SScalarParam *pDst, int32_t rowStartIdx, int32_t rowEndIdx, SScalarExtraInfo* pExtra);
int32_t scalarCalculateDirectColumn(SNode *pNode, SSDataBlock *pSrcBlock, SColumnInfoData *pDst, int32_t numRows,
                                    bool *pHandled);
typedef struct SScalarDirectCastDesc {
  bool    valid;
  int16_t srcSlot;
  int8_t  srcType;
  int32_t opType;
  bool    colOnLeft;
  double  constVal;
} SScalarDirectCastDesc;
bool    scalarDirectCompileCast(SNode *pNode, SScalarDirectCastDesc *pDesc);
int32_t sclCreateColumnInfoData(SDataType *pType, int32_t numOfRows, SScalarParam *pParam);
void    sclFreeParam(SScalarParam* param);
int32_t scalarAssignPlaceHolderRes(SColumnInfoData* pResColData, int64_t offset, int64_t rows, int16_t funcId, const void* pExtraParams, SNode* pParamNode);
int32_t scalarGetOperatorParamNum(EOperatorType type);
int32_t scalarGenerateSetFromList(void **data, void *pNode, uint32_t type, STypeMod typeMod, int8_t processType);
// Convert a literal to colType and return a malloc'd buffer in block representation
// (var-length values keep their length prefix). The caller frees *ppBuf. NULL,
// placeholder and overflow values are rejected.
int32_t scalarConvertValueToColumn(SValueNode *pValue, int32_t colType, STypeMod typeMod,
                                   void **ppBuf, int32_t *pLen);

int32_t  vectorGetConvertType(int32_t type1, int32_t type2);
int32_t  vectorConvertSingleColImpl(const SScalarParam *pIn, SScalarParam *pOut, int8_t *overflow, int32_t startIndex,
                                    int32_t numOfRows);
int32_t  vectorConvertSingleCol(SScalarParam *input, SScalarParam *output, int32_t type, STypeMod typeMod,
                                int32_t startIndex, int32_t numOfRows);
int32_t  vectorConvertSingleColWithPrec(SScalarParam *input, SScalarParam *output, int32_t type, STypeMod typeMod,
                                        uint8_t tsPrecision, int32_t startIndex, int32_t numOfRows);
STypeMod getConvertTypeMod(int32_t type, const SColumnInfo *pCol1, SScalarParam *param2);
int32_t  scalarBuildRemoteListHash(char* idStr, SRemoteValueListNode* pRemote, SColumnInfoData* pCol, int64_t rows);

/* Math functions */
int32_t absFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t bitCountFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
// OCT(N) is CONV(N,10,8); a positive from_base makes CONV treat N as an unsigned
// 64-bit value, so the widest possible result is UINT64_MAX rendered in octal,
// which is 22 digits. builtins.c sizes the VARCHAR result with this constant and
// sclfunc.c bounds snprintf with it, so it must live in one shared header.
#define OCT_MAX_DIGITS 22
int32_t octFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
// CONV(N,from_base,to_base) renders at most 64 binary digits plus an optional
// '-' sign when to_base is negative, so the widest VARCHAR content is 65 bytes.
// builtins.c sizes the result column from CONV_MAX_OUTPUT_LEN and sclfunc.c
// allocates and bounds the reusable output buffer from the same constants;
// keep them in one shared header so the two limits cannot drift apart (same
// convention as OCT_MAX_DIGITS above).
#define CONV_MAX_DIGITS 64
#define CONV_MAX_OUTPUT_LEN (CONV_MAX_DIGITS + 1)
int32_t convFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t logFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t log2Function(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t log10Function(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t powFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t sqrtFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);

int32_t sinFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t cosFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t tanFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t cotFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t asinFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t acosFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t atanFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);

int32_t ceilFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t floorFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t roundFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t truncFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);

int32_t piFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t expFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t lnFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t modFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t signFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t factorialFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t degreesFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t radiansFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
// Returns RAND's signed 32-bit seed, or INT64_MIN when no seed is supplied.
int64_t scalarRandSeed(const SScalarParam *input, int32_t row);
int32_t randFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t sleepFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t greatestFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t leastFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);

/* String functions */
int32_t lengthFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t charLengthFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t bitLengthFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
// BIN(N) prints a 64-bit pattern, so the widest result is 64 binary digits.
// builtins.c sizes the VARCHAR result with this constant and sclfunc.c sizes
// the output buffer with it, so it must be shared through this header.
#define BIN_MAX_DIGITS 64
int32_t binFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t concatFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t concatWsFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t exportSetFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t lowerFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t upperFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t ltrimFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t rtrimFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t substrFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t md5Function(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t shaFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t sha2Function(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t maskFullFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t maskPartialFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t maskNoneFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t aesFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t aesDeFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t sm4Function(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t sm4DeFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t charFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t asciiFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t positionFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t strcmpFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t trimFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t replaceFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t repeatFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t spaceFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t reverseFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t quoteFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t rpadFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t lpadFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t locateFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t leftFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t rightFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t instrFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t insertFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t fieldFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t eltFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t substrIdxFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t base64Function(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t base64FunctionFrom(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t hexFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t unhexFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t crc32Function(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t findInSetFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t likeInSetFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t regexpInSetFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t regexpExtractFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t regexpLikeFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t regexpSubstrFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t regexpInstrFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t regexpReplaceFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);

// Maximum capture-group index accepted by regexp_extract()  -  shared between
// translate-time validation (builtins.c) and runtime validation (sclfunc.c).
#define REGEXP_EXTRACT_MAX_GROUP_IDX 512
int32_t generateTotpSecretFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t generateTotpCodeFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);

/* Conversion functions */
int32_t castFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);

/* Time related functions */
int32_t toISO8601Function(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t toUnixtimestampFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t toJsonFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t toTimestampFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t toCharFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int64_t offsetFromTz(char *timezone, int64_t factor);
int32_t timeTruncateFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t timeDiffFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t nowFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t todayFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t timezoneFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t firstDayOfWeekFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t weekdayFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t dayofweekFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t weekFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t weekofyearFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t dateFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t timeFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t mysqlTimeFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t mysqlPeriodAddFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t mysqlPeriodDiffFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t formatFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
// Locale names longer than this (including the terminating NUL) are rejected
// at translate time and at runtime. Keep the two checks on the same limit.
#define FORMAT_LOCALE_BUF 64
// Longest FORMAT result content. Schema bytes add VARSTR_HEADER_SIZE on top.
#define FORMAT_OUT_CONTENT 511
bool    formatLocaleSupported(const char *locale);
int32_t sysdateFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);

bool getTimePseudoFuncEnv(struct SFunctionNode *pFunc, SFuncExecEnv *pEnv);
bool getMarkPseudoFuncEnv(SFunctionNode *UNUSED_PARAM(pFunc), SFuncExecEnv *pEnv);

int32_t winStartTsFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t winEndTsFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t winDurFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t qStartTsFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t qEndTsFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t isWinFilledFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t anomalyCheckMarkFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);

int32_t qPseudoTagFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);

/* Aggregation functions */
int32_t countScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t sumScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t minScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t maxScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t avgScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t stdScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t leastSQRScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t percentileScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t apercentileScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t spreadScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t derivativeScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t streamDerivativeFactorFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t irateScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t twaScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t mavgScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t hllScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t csumScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t diffScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t fillforwardScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t forecastScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t stateCountScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t stateDurationScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t histogramScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t topBotScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t firstLastScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t sampleScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t tailScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t uniqueScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
int32_t modeScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);

// stream pseudo functions
int32_t streamPseudoScalarFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);

int32_t streamCalcCurrWinTimeRange(STimeRangeNode *node, void *pStRtFuncInfo, STimeWindow *pWinRange,
                                   bool *winRangeValid, int32_t type);
// Inclusive reader range for the first, last or both bounds of a batch.
int32_t streamCalcReaderWinTimeRange(STimeRangeNode *node, void *runtime,
                                      STimeWindow *window, bool *valid,
                                      int32_t type);
int32_t streamCalcClosedWinTimeRange(STimeRangeNode *node, void *runtime, STimeWindow *window);
int32_t scalarCalculateExtWinsTimeRange(STimeRangeNode *pNode, const void *pExtraParam, SExtWinTimeWindow *pWins);

int32_t timestampJoinKeyFunction(SScalarParam *pInput, int32_t inputNum,
                               SScalarParam *pOutput);
int32_t timestampScaleFunction(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);

extern threadlocal SScalarExtraInfo gTaskScalarExtra;


#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_SCALAR_H

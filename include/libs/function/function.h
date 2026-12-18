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

#ifndef TDENGINE_FUNCTION_H
#define TDENGINE_FUNCTION_H

#ifdef __cplusplus
extern "C" {
#endif

#include "functionResInfo.h"
#include "tcommon.h"
#include "tsimplehash.h"
#include "tvariant.h"
#include "nodes.h"

struct SqlFunctionCtx;
struct SResultRowEntryInfo;

struct SFunctionNode;
struct SExprSupp;
typedef struct SScalarParam SScalarParam;
typedef struct SStreamState SStreamState;

typedef struct SFuncExecEnv {
  int32_t calcMemSize;
} SFuncExecEnv;



typedef struct SExprBasicInfo {
  SResSchema   resSchema;
  int16_t      numOfParams;  // argument value of each function
  SFunctParam* pParam;
  SNodeList*   pParamList;   // no need to free
} SExprBasicInfo;

typedef struct SExprInfo {
  struct SExprBasicInfo base;
  struct tExprNode*     pExpr;
} SExprInfo;

int32_t setLagLeadDefaultValueToCol(SColumnInfoData *pOutput, int32_t pos, SFunctParam *pDefaultParam, void *charsetCxt);

typedef bool (*FExecGetEnv)(struct SFunctionNode *pFunc, SFuncExecEnv *pEnv);
typedef void (*FExecCleanUp)(struct SqlFunctionCtx *pCtx);
typedef int32_t (*FExecInit)(struct SqlFunctionCtx *pCtx, struct SResultRowEntryInfo *pResultCellInfo);
typedef int32_t (*FExecProcess)(struct SqlFunctionCtx *pCtx);
typedef int32_t (*FExecFinalize)(struct SqlFunctionCtx *pCtx, SSDataBlock *pBlock);
typedef int32_t (*FScalarExecProcess)(SScalarParam *pInput, int32_t inputNum, SScalarParam *pOutput);
typedef int32_t (*FExecCombine)(struct SqlFunctionCtx *pDestCtx, struct SqlFunctionCtx *pSourceCtx);
typedef int32_t (*FExecDecode)(struct SqlFunctionCtx *pCtx, const char *buf,
                               struct SResultRowEntryInfo *pResultCellInfo, int32_t version);
typedef int32_t (*processFuncByRow)(SArray *pCtx);  // array of SqlFunctionCtx
// Deferred-output functions (e.g. fill_next) keep rows before publishing the
// host's result block: the host must not emit a block while this returns true.
typedef bool (*FExecHasPending)(struct SqlFunctionCtx *pCtx);

typedef struct SScalarFuncExecFuncs {
  FExecGetEnv        getEnv;
  FScalarExecProcess process;
} SScalarFuncExecFuncs;

typedef struct SFuncExecFuncs {
  FExecGetEnv      getEnv;
  FExecInit        init;
  FExecProcess     process;
  FExecFinalize    finalize;
  FExecCombine     combine;
  FExecCleanUp     cleanup;
  FExecDecode      decode;
  processFuncByRow processFuncByRow;
  FExecHasPending  hasPending;
} SFuncExecFuncs;

#define MAX_INTERVAL_TIME_WINDOW 10000000  // maximum allowed time windows in final results

#define TOP_BOTTOM_QUERY_LIMIT    100
#define SAMPLE_QUERY_LIMIT        1000  // maximum point count accepted by sample() and mavg()
#define FUNCTIONS_NAME_MAX_LENGTH 32

#define FUNCTION_RESULT_INFO_VERSION 1

typedef struct SResultRowEntryInfo {
  bool     initialized : 1;  // output buffer has been initialized
  bool     complete : 1;     // query has completed
  uint8_t  isNullRes : 6;    // the result is null
  uint64_t numOfRes;         // num of output result in current buffer. NOT NULL RESULT
} SResultRowEntryInfo;

// determine the real data need to calculated the result
enum {
  BLK_DATA_NOT_LOAD = 0x0,
  BLK_DATA_SMA_LOAD = 0x1,
  BLK_DATA_DATA_LOAD = 0x3,
  BLK_DATA_FILTEROUT = 0x4,  // discard current data block since it is not qualified for filter
};

enum {
  MAIN_SCAN = 0x0u,
  REVERSE_SCAN = 0x1u,  // todo remove it
  PRE_SCAN = 0x2u,      // pre-scan belongs to the main scan and occurs before main scan
};

struct SPoint1;
struct SqlFunctionCtx;
struct SResultRowEntryInfo;

// for selectivity query, the corresponding tag value is assigned if the data is qualified
typedef struct SSubsidiaryResInfo {
  int16_t                 num;
  int32_t                 rowLen;
  char                   *buf;  // serialize data buffer
  struct SqlFunctionCtx **pCtx;
} SSubsidiaryResInfo;

typedef struct SResultDataInfo {
  int16_t  precision;
  int16_t  scale;
  int16_t  type;
  uint16_t bytes;
  int32_t  interBufSize;
} SResultDataInfo;

#define GET_RES_INFO(ctx)        ((ctx)->resultInfo)
#define GET_ROWCELL_INTERBUF(_c) ((void *)((char *)(_c) + sizeof(SResultRowEntryInfo)))

typedef struct SInputColumnInfoData {
  int32_t           totalRows;        // total rows in current columnar data
  int32_t           smaSourceRows;    // physical rows represented by the current SMA block
  int32_t           startRowIndex;    // handle started row index
  int64_t           numOfRows;        // the number of rows needs to be handled
  bool              blankFill;        // fill blank data to block for empty table
  bool              colDataSMAIsSet;  // if agg is set or not
  int32_t           numOfInputCols;   // PTS is not included
  SColumnInfoData  *pPTS;             // primary timestamp column
  SColumnInfoData  *pPrimaryKey;      // primary key column
  SColumnInfoData **pData;
  SColumnDataAgg  **pColumnDataAgg;
  SColumnDataAgg    constColumnAgg;  // statistics for the current constant input, after filtering.
  uint64_t uid;  // table uid, used to set the tag value when building the final query result for selectivity functions.
} SInputColumnInfoData;

typedef struct SSerializeDataHandle {
  struct SDiskbasedBuf *pBuf;
  int32_t               currentPage;
  SStreamState         *pState;
} SSerializeDataHandle;

// incremental state storage

typedef struct SBackendCfWrapper {
  void          *rocksdb;
  void         **pHandle;
  void          *writeOpts;
  void          *readOpts;
  void         **cfOpts;
  void          *dbOpt;
  void          *param;
  void          *env;
  SListNode     *pComparNode;
  void          *pBackend;
  void          *compactFactory;
  TdThreadRwlock rwLock;
  bool           remove;
  int64_t        backendId;
  char           idstr[64];
} SBackendCfWrapper;

typedef struct STdbState {
  SBackendCfWrapper *pBackendCfWrapper;
  int64_t            backendCfWrapperId;
  char               idstr[64];

  struct SStreamTask *pOwner;
  void               *db;
  void               *pStateDb;
  void               *pFuncStateDb;
  void               *pFillStateDb;  // todo refactor
  void               *pSessionStateDb;
  void               *pParNameDb;
  void               *pParTagDb;
  void               *txn;
  int8_t              recalc;
} STdbState;

typedef struct SResultRowStore {
  int32_t (*resultRowPut)(struct SExprSupp *pSup, const char *inBuf, size_t inBufSize, char **outBuf,
                          size_t *outBufSize);
  int32_t (*resultRowGet)(struct SExprSupp *pSup, const char *inBuf, size_t inBufSize, char **outBuf,
                          size_t *outBufSize);
} SResultRowStore;

struct SStreamState {
  STdbState               *pTdbState;
  struct SStreamFileState *pFileState;
  int32_t                  number;
  SSHashObj               *parNameMap;
  int32_t                  taskId;
  int64_t                  streamId;
  int64_t                  streamBackendRid;
  int8_t                   dump;
  int32_t                  tsIndex;
  SResultRowStore          pResultRowStore;
  struct SExprSupp        *pExprSupp;
  char                     pTaskIdStr[65];
};

typedef struct SFunctionStateStore {
  int32_t (*streamStateFuncPut)(SStreamState *pState, const SWinKey *key, const void *value, int32_t vLen);
  int32_t (*streamStateFuncGet)(SStreamState *pState, const SWinKey *key, void **ppVal, int32_t *pVLen);
} SFunctionStateStore;

typedef struct SFuncInputRow {
  TSKEY ts;
  bool  isDataNull;
  char *pData;
  char *pPk;

  SSDataBlock *block;     // prev row block or src block
  int32_t      rowIndex;  // prev row block ? 0 : rowIndex in srcBlock

  // TODO:
  //  int32_t startOffset; // for diff, derivative
  //  SPoint1 startPoint; // for twa
} SFuncInputRow;

typedef struct SFuncInputRowIter {
  bool hasPrev;

  SInputColumnInfoData *pInput;
  SColumnInfoData      *pDataCol;
  SColumnInfoData      *pPkCol;
  TSKEY                *tsList;
  int32_t               rowIndex;
  int32_t               inputEndIndex;
  SSDataBlock          *pSrcBlock;

  TSKEY        prevBlockTsEnd;
  bool         prevIsDataNull;
  char        *pPrevData;      // owned by the iterator; released by funcInputRowIterCleanup
  char        *pPrevPk;        // owned by the iterator; released by funcInputRowIterCleanup
  SSDataBlock *pPrevRowBlock;  // owned previous-row block

  uint64_t groupId;
  bool     hasGroupId;

  // Runtime-only owner identity; never persisted with aggregate result state.
  SResultRowEntryInfo *pOwnerResultInfo;
  bool finalRow;
} SFuncInputRowIter;

// Completely resets the iterator, including cached PK state and pOwnerResultInfo.
// Call when the iterator is reset, abandoned after an error, or its owning context is destroyed.
// Callers that need PK continuation across blocks must persist that state before cleanup.
// This does not reset the owning SqlFunctionCtx::bInputFinished flag.
void funcInputRowIterCleanup(SFuncInputRowIter *pIter);

// sql function runtime context
typedef struct SqlFunctionCtx {
  SInputColumnInfoData input;
  SResultDataInfo      resDataInfo;
  uint32_t             order;          // data block scanner order: asc|desc
  uint8_t              isPseudoFunc;   // denote current function is pseudo function or not [added for perf reason]
  uint8_t              isNotNullFunc;  // not return null value.
  bool                 ignoreResultRowCount;
  bool                 definesResultRowCount;
  struct SSampleRuntime *sampleRuntime;
  bool                 isDistinctFunc;  // DISTINCT variant; cached at ctx creation because the
                                        // cleanup path runs after the plan node may be freed
  uint8_t              scanFlag;       // record current running step, default: 0
  int16_t              functionId;     // function id
  char                *pOutput;        // final result output buffer, point to sdata->data
  // input parameter, e.g., top(k, 20), the number of results of top query is kept in param
  SFunctParam *param;
  // corresponding output buffer for timestamp of each result, e.g., diff/csum
  SColumnInfoData     *pTsOutput;
  int32_t              numOfParams;
  int32_t              offset;
  SResultRowEntryInfo *resultInfo;
  SSubsidiaryResInfo   subsidiaries;
  SPoint1              start;
  SPoint1              end;
  SFuncExecFuncs       fpSet;
  SScalarFuncExecFuncs sfp;
  struct SExprInfo    *pExpr;
  struct SSDataBlock  *pSrcBlock;
  // Borrowed one-row representative for state-window GROUP_KEY only.
  const SColumnInfoData *pWindowStateKey;
  struct SSDataBlock  *pDstBlock;  // used by indefinite rows function to set selectivity
  SSerializeDataHandle saveHandle;
  struct SDiskbasedBuf *pDistinctBuf;
  int32_t              exprIdx;
  char                *udfName;
  SFunctionStateStore *pStore;
  bool                 hasPrimaryKey;
  SFuncInputRowIter    rowIter;
  bool                 bInputFinished;
  bool                 hasWindowOrGroup;  // denote that the function is used with time window or group
  bool                 hasWindow;         // denote that the function is used with time window
  bool                 needCleanup;       // denote that the function need to be cleaned up
  int32_t              pendingCleanup;
  int32_t              inputType; // save the fuction input type funcs like finalize
  bool                 skipDynDataCheck;
} SqlFunctionCtx;

void sampleReuseWindowTuples(SResultRowEntryInfo *entry);

typedef struct tExprNode {
  int32_t nodeType;
  union {
    struct {                                                          // function node
      char                  functionName[FUNCTIONS_NAME_MAX_LENGTH];  // todo refactor
      int32_t               functionId;
      int32_t               num;
      struct SFunctionNode *pFunctNode;
      int32_t               functionType;
      int32_t               bindExprID;
    } _function;

    struct {
      struct SNode *pRootNode;
    } _optrRoot;
  };
  int32_t relatedTo;
} tExprNode;

typedef struct SHashParam {
  bool             hasHashParam;
  bool             hasValue;
  bool             hasNull;
  bool             hasNotNull;
  bool             isNegativeOp;
  bool             timestampKey;
  bool             timestampCompare;
  bool             binaryLiteralCompare;
  SHashObj        *pHashFilter;
  SHashObj        *pHashFilterOthers;
  int32_t          filterValueType;
  STypeMod         filterValueTypeMod;
} SHashParam;

typedef struct SRemoteParam {
  bool   hasRemoteParam;
  bool   hasValue;
  bool   hasNull;
  bool   isMinVal;
} SRemoteParam;

struct SScalarParam {
  bool             colAlloced;
  SColumnInfoData *columnData;
  SHashParam       hashParam;
  SRemoteParam     remoteParam;
  void            *param;  // other parameter, such as meta handle from vnode, to extract table name/tag value
  int32_t          numOfRows;
  int32_t          numOfQualified;  // number of qualified elements in the final results
  timezone_t       tz;
  char             tzName[TD_TIMEZONE_LEN];  // IANA timezone name (for server-side timezone() function)
  void            *charsetCxt;
  int8_t           firstDayOfWeek;  /* 0-6, from connection/global config */
  SArray          *pFilterArr; // for types that can't filter with hash
};

typedef struct SSclCompareCtx {
  SScalarParam *pLeft;
  SScalarParam *pLeftVar;
  SScalarParam *pRight;
  SScalarParam *pOut;
  int32_t       startIndex;
  int32_t       endIndex;
  __compar_fn_t fp;
  int32_t       optr;
  int32_t      *qualifiedNum;
  bool          isAny;
} SSclCompareCtx;

static inline void setTzCharset(SScalarParam *param, timezone_t tz, void *charsetCxt) {
  if (param == NULL) return;
  param->tz = tz;
  param->charsetCxt = charsetCxt;
}

#define cleanupResultRowEntry(p) p->initialized = false
#define isRowEntryCompleted(p)   (p->complete)
#define isRowEntryInitialized(p) (p->initialized)

typedef struct SPoint {
  int64_t key;
  void   *val;
} SPoint;

void taosGetLinearInterpolationVal(SPoint *point, int32_t outputType, SPoint *point1, SPoint *point2,
                                   int32_t inputType, STypeMod inputTypeMod);

#define LEASTSQUARES_DOUBLE_ITEM_LENGTH 25
#define LEASTSQUARES_BUFF_LENGTH        128
#define DOUBLE_PRECISION_DIGITS         "16e"

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_FUNCTION_H

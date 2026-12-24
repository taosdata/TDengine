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

#ifndef TDENGINE_SCALARINT_H
#define TDENGINE_SCALARINT_H

#ifdef __cplusplus
extern "C" {
#endif
#include "query.h"
#include "tcommon.h"
#include "thash.h"
#include "querynodes.h"
#include "function.h"
#include "scalar.h"


typedef struct SOperatorValueType {
  int32_t  opResType;
  int32_t  selfType;
  int32_t  peerType;
  STypeMod selfTypeMod;
  STypeMod peerTypeMod;
  bool     timestampKey;
  bool     binaryLiteralCompare;
} SOperatorValueType;

typedef enum {
  SCL_BOUND_VALUE,
  SCL_BOUND_EMPTY,
  SCL_BOUND_FULL,
} ESclBoundKind;

typedef struct {
  EOperatorType op;
  int64_t       value;
  ESclBoundKind kind;
} SSclTimestampBound;

int32_t sclNormalizeTimestampBound(int8_t keyPrec, int8_t valuePrec,
                                   SSclTimestampBound *bound);

typedef struct SScalarStreamCtx {
  const SStreamRuntimeFuncInfo* pStreamRuntimeFuncInfo; // used for stream pesudo funcs, it contains the output values for pesudo-funcs
  void*              streamTsRange;
  int32_t            extWinType;     // 1: twstart, 2:twend
  SExtWinTimeWindow *pWins;
  SScalarParam       twstart;
  SScalarParam       twend;
} SScalarStreamCtx;


typedef struct SScalarCtx {
  int32_t            code;
  bool               dual;       /* whether select stmt has from stmt */
  bool               remoteIncluded; /* whether include remote node calc */
  bool               nullResExpected; /* whether null value as result expected in compare operation */
  SArray*            pBlockList; /* element is SSDataBlock* */
  SHashObj*          pRes;       /* element is SScalarParam */
  void*              param;      // additional parameter (meta actually) for acquire value such as tbname/tags values
  SOperatorValueType type;
  SScalarStreamCtx   stream;
  const SScalarPartitionEval* partitionEval;
  void*              pSubJobCtx;
  bool               isStream;
  sclFetchFromRemote fetchFp;
  uint64_t           streamGen;  // per-invocation generation for cache invalidation
  // Borrowed for one scalar invocation; NULL for non-correlated evaluation.
  const SCorrelationEvalContext* pCorrelation;
  // Derived from the first input block and pCorrelation's optional row range.
  int32_t            correlationRows;
  int32_t            correlationStart;
  int32_t            correlationEnd;
  int64_t            correlationChargedBytes;  // memory reserved for correlation result vectors
  // Window range for window pseudo columns (_wstart/_wend/_wduration).
  bool               hasWinInfo;
  int64_t            winStartTs;
  int64_t            winEndTs;
} SScalarCtx;

#define SCL_DATA_TYPE_DUMMY_HASH 9000
#define SCL_DEFAULT_OP_NUM       10

#define SCL_NEED_SRC_TABLE_FUNC(_type) ((_type) == FUNCTION_TYPE_TIMETRUNCATE)
#define SCL_NEED_SRC_TABLE_OP(_type) ((_type) == OP_TYPE_ADD || (_type) == OP_TYPE_SUB)

#define SCL_IS_NOTNULL_CONST_NODE(_node) ((QUERY_NODE_VALUE == (_node)->type) || (QUERY_NODE_NODE_LIST == (_node)->type))
#define SCL_IS_CONST_NODE(_node) \
  ((NULL == (_node)) || SCL_IS_NOTNULL_CONST_NODE(_node))
#define SCL_IS_VAR_VALUE_NODE(_node) ((QUERY_NODE_VALUE == (_node)->type) && IS_STR_DATA_TYPE(((SValueNode*)(_node))->node.resType.type))

#define SCL_IS_CONST_CALC(_ctx)                                                                          \
  (NULL == (_ctx)->pBlockList && NULL == (_ctx)->stream.streamTsRange && NULL == (_ctx)->stream.pWins && \
   NULL == (_ctx)->stream.pStreamRuntimeFuncInfo)

#define SCL_IS_NULL_VALUE_NODE(_node)       \
  ((QUERY_NODE_VALUE == nodeType(_node)) && \
   ((TSDB_DATA_TYPE_NULL == ((SValueNode*)_node)->node.resType.type) || (((SValueNode*)_node)->isNull)))

#define SCL_IS_QUERY_NODE(_node) ((_node) && (QUERY_NODE_SELECT_STMT == nodeType(_node) || QUERY_NODE_SET_OPERATOR == nodeType(_node)))
#define SCL_IS_REMOTE_NODE(_node) ((_node) && (QUERY_NODE_REMOTE_VALUE == nodeType(_node) || QUERY_NODE_REMOTE_VALUE_LIST == nodeType(_node) || QUERY_NODE_REMOTE_ROW == nodeType(_node) || QUERY_NODE_REMOTE_ZERO_ROWS == nodeType(_node) || QUERY_NODE_REMOTE_TABLE == nodeType(_node)))

#define SCL_IS_COMPARISON_OPERATOR(_opType) ((_opType) >= OP_TYPE_GREATER_THAN && (_opType) < OP_TYPE_IS_NOT_UNKNOWN)
#define SCL_DOWNGRADE_DATETYPE(_type) \
  ((_type) == TSDB_DATA_TYPE_BIGINT || TSDB_DATA_TYPE_DOUBLE == (_type) || (_type) == TSDB_DATA_TYPE_UBIGINT)


/** Flags for calculateWeekNum() function.  */
#define WEEK_FLAG_MONDAY_FIRST 1       /* If set this, monday is first day of week, else, sunday is first day.*/
#define WEEK_FLAG_FROM_ONE 2           /* If set this, week start from 1, else, week start from 0. */
#define WEEK_FLAG_INCLUDE_FIRST_DAY 4  /* If set this, week contains 'first day of week' is week one,
                                        * else, weeks are numbered according to ISO 8601:1988. */

#ifndef M_PI
#define M_PI        3.14159265358979323846264338327950288   /* pi             */
#endif

#ifndef M_1_PI
#define M_1_PI      0.318309886183790671537767526745028724  /* 1/pi           */
#endif

#define INT1TOCHAR(T, A)                                          \
  {                                                               \
    const unsigned long  def_temp = (unsigned long)(A);           \
    ((unsigned char *)(T))[0] = (unsigned char)(def_temp);        \
    T += 1;                                                       \
  }
#define INT2TOCHAR(T, A)                                          \
  {                                                               \
    const unsigned long  def_temp = (unsigned long)(A);           \
    ((unsigned char *)(T))[1] = (unsigned char)(def_temp);        \
    ((unsigned char *)(T))[0] = (unsigned char)(def_temp >> 8);   \
    T += 2;                                                       \
  }
#define INT3TOCHAR(T, A)                                          \
  {                                                               \
    const unsigned long  def_temp = (unsigned long)(A);           \
    ((unsigned char *)(T))[2] = (unsigned char)(def_temp);        \
    ((unsigned char *)(T))[1] = (unsigned char)(def_temp >> 8);   \
    ((unsigned char *)(T))[0] = (unsigned char)(def_temp >> 16);  \
    T += 3;                                                       \
  }
#define INT4TOCHAR(T, A)                                          \
  {                                                               \
    const unsigned long  def_temp = (unsigned long)(A);           \
    ((unsigned char *)(T))[3] = (unsigned char)(def_temp);        \
    ((unsigned char *)(T))[2] = (unsigned char)(def_temp >> 8);   \
    ((unsigned char *)(T))[1] = (unsigned char)(def_temp >> 16);  \
    ((unsigned char *)(T))[0] = (unsigned char)(def_temp >> 24);  \
    T += 4;                                                       \
  }

#define sclFatal(...) qFatal(__VA_ARGS__)
#define sclError(...) qError(__VA_ARGS__)
#define sclWarn(...)  qWarn(__VA_ARGS__)
#define sclInfo(...)  qInfo(__VA_ARGS__)
#define sclDebug(...) qDebug(__VA_ARGS__)
#define sclTrace(...) qTrace(__VA_ARGS__)

#define SCL_ERR_RET(c)                \
  do {                                \
    int32_t _code = c;                \
    if (_code != TSDB_CODE_SUCCESS) { \
      terrno = _code;                 \
      return _code;                   \
    }                                 \
  } while (0)
#define SCL_RET(c)                    \
  do {                                \
    int32_t _code = c;                \
    if (_code != TSDB_CODE_SUCCESS) { \
      terrno = _code;                 \
    }                                 \
    return _code;                     \
  } while (0)
#define SCL_ERR_JRET(c)              \
  do {                               \
    code = c;                        \
    if (code != TSDB_CODE_SUCCESS) { \
      terrno = code;                 \
      goto _return;                  \
    }                                \
  } while (0)

int32_t sclConvertValueToSclParam(SValueNode* pValueNode, SScalarParam* out, int8_t* overflow);
int32_t sclConvertToTsValueNode(int8_t precision, SValueNode* valueNode);

#define GET_PARAM_TYPE(_c)     ((_c)->hashParam.hasHashParam ? (_c)->hashParam.filterValueType : ((_c)->columnData ? (_c)->columnData->info.type : 0))
#define GET_PARAM_BYTES(_c)    ((_c)->columnData->info.bytes)
#define GET_PARAM_PRECISON(_c) ((_c)->columnData->info.precision)
#define GET_PARAM_SCALE(_c)    ((_c)->columnData->info.scale)

int32_t doVectorCompare(SSclCompareCtx* pCtx);
int32_t sclBinaryCompareKey(const void* value, int32_t type, char** key, int32_t* length);
int32_t vectorCompareImpl(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t startIndex,
                          int32_t numOfRows, int32_t optr);
int32_t vectorCompare(SScalarParam* pLeft, SScalarParam* pRight, SScalarParam *pOut, int32_t _ord, int32_t optr);

bool checkOperatorRestypeIsTimestamp(EOperatorType opType, int32_t ldt, int32_t rdt);

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_SCALARINT_H

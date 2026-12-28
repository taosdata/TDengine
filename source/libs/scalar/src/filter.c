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

#include <math.h>
#include <tlog.h>
#include "decimal.h"
#include "nodes.h"
#include "querynodes.h"
#include "os.h"
#include "tglobal.h"
#include "thash.h"
// #include "queryLog.h"
#include "filter.h"
#include "filterInt.h"
#include "functionMgt.h"
#include "function.h"
#include "scalar.h"
#include "sclInt.h"
#include "tcompare.h"
#include "tdatablock.h"
#include "tsimplehash.h"
#include "ttime.h"

struct SFltSclRangeExpr {
  ELogicConditionType condType;
  EOperatorType       nullTest;
  bool                empty;
  const SColumnNode  *colNode;
  SArray             *points;
  SArray             *children;
};

static void fltSclFreeRangeExpr(SFltSclRangeExpr *expr) {
  if (NULL == expr) return;
  for (int32_t i = 0; NULL != expr->children && i < taosArrayGetSize(expr->children); ++i) {
    SFltSclRangeExpr **child = taosArrayGet(expr->children, i);
    if (NULL != child) fltSclFreeRangeExpr(*child);
  }
  taosArrayDestroy(expr->children);
  taosArrayDestroy(expr->points);
  nodesDestroyNode((SNode *)expr->colNode);
  taosMemoryFree(expr);
}

bool filterRangeCompGi(const void *minv, const void *maxv, const void *minr, const void *maxr, __compar_fn_t cfunc) {
  int32_t result = cfunc(maxv, minr);
  return result >= 0;
}
bool filterRangeCompGe(const void *minv, const void *maxv, const void *minr, const void *maxr, __compar_fn_t cfunc) {
  int32_t result = cfunc(maxv, minr);
  return result > 0;
}
bool filterRangeCompLi(const void *minv, const void *maxv, const void *minr, const void *maxr, __compar_fn_t cfunc) {
  int32_t result = cfunc(minv, maxr);
  return result <= 0;
}
bool filterRangeCompLe(const void *minv, const void *maxv, const void *minr, const void *maxr, __compar_fn_t cfunc) {
  int32_t result = cfunc(minv, maxr);
  return result < 0;
}
bool filterRangeCompii(const void *minv, const void *maxv, const void *minr, const void *maxr, __compar_fn_t cfunc) {
  return cfunc(maxv, minr) >= 0 && cfunc(minv, maxr) <= 0;
}
bool filterRangeCompee(const void *minv, const void *maxv, const void *minr, const void *maxr, __compar_fn_t cfunc) {
  return cfunc(maxv, minr) > 0 && cfunc(minv, maxr) < 0;
}
bool filterRangeCompei(const void *minv, const void *maxv, const void *minr, const void *maxr, __compar_fn_t cfunc) {
  return cfunc(maxv, minr) > 0 && cfunc(minv, maxr) <= 0;
}
bool filterRangeCompie(const void *minv, const void *maxv, const void *minr, const void *maxr, __compar_fn_t cfunc) {
  return cfunc(maxv, minr) >= 0 && cfunc(minv, maxr) < 0;
}

rangeCompFunc filterGetRangeCompFunc(char sflag, char eflag) {
  if (FILTER_GET_FLAG(sflag, RANGE_FLG_NULL)) {
    if (FILTER_GET_FLAG(eflag, RANGE_FLG_EXCLUDE)) {
      return filterRangeCompLe;
    }

    return filterRangeCompLi;
  }

  if (FILTER_GET_FLAG(eflag, RANGE_FLG_NULL)) {
    if (FILTER_GET_FLAG(sflag, RANGE_FLG_EXCLUDE)) {
      return filterRangeCompGe;
    }

    return filterRangeCompGi;
  }

  if (FILTER_GET_FLAG(sflag, RANGE_FLG_EXCLUDE)) {
    if (FILTER_GET_FLAG(eflag, RANGE_FLG_EXCLUDE)) {
      return filterRangeCompee;
    }

    return filterRangeCompei;
  }

  if (FILTER_GET_FLAG(eflag, RANGE_FLG_EXCLUDE)) {
    return filterRangeCompie;
  }

  return filterRangeCompii;
}

rangeCompFunc gRangeCompare[] = {filterRangeCompee, filterRangeCompei, filterRangeCompie, filterRangeCompii,
                                 filterRangeCompGe, filterRangeCompGi, filterRangeCompLe, filterRangeCompLi};

int8_t filterGetRangeCompFuncFromOptrs(uint8_t optr, uint8_t optr2) {
  if (optr2) {
    if (optr2 != OP_TYPE_LOWER_THAN && optr2 != OP_TYPE_LOWER_EQUAL) {
      return -1;
    }

    if (optr == OP_TYPE_GREATER_THAN) {
      if (optr2 == OP_TYPE_LOWER_THAN) {
        return 0;
      }

      return 1;
    }

    if (optr2 == OP_TYPE_LOWER_THAN) {
      return 2;
    }

    return 3;
  } else {
    switch (optr) {
      case OP_TYPE_GREATER_THAN:
        return 4;
      case OP_TYPE_GREATER_EQUAL:
        return 5;
      case OP_TYPE_LOWER_THAN:
        return 6;
      case OP_TYPE_LOWER_EQUAL:
        return 7;
      default:
        break;
    }
  }

  return -1;
}

__compar_fn_t gDataCompare[] = {
    compareInt32Val,       compareInt8Val,         compareInt16Val,         compareInt64Val,
    compareFloatVal,       compareDoubleVal,       compareLenPrefixedStr,   comparestrPatternMatch,
    compareChkInString,    comparewcsPatternMatch, compareLenPrefixedWStr,  compareUint8Val,
    compareUint16Val,      compareUint32Val,       compareUint64Val,        setChkInBytes1,
    setChkInBytes2,        setChkInBytes4,         setChkInBytes8,          NULL,
    NULL, setChkNotInBytes1,      setChkNotInBytes2,       setChkNotInBytes4,
    setChkNotInBytes8,     compareChkNotInString,  comparestrPatternNMatch, comparewcsPatternNMatch,
    NULL,  NULL,  compareLenBinaryVal,     compareDecimal64,
    compareDecimal128,     setChkInDecimalHash,    setChkNotInDecimalHash,  compareBlobVal,
    compareBlobPatternMatch, compareBlobPatternNMatch, NULL, NULL, compareChkInBlob,
    compareChkNotInBlob,
};

enum {
  FLT_COMP_FUNC_BLOB = 35,
  FLT_COMP_FUNC_BLOB_PATTERN_MATCH,
  FLT_COMP_FUNC_BLOB_PATTERN_NMATCH,
  FLT_COMP_FUNC_BLOB_REGEX_MATCH,
  FLT_COMP_FUNC_BLOB_REGEX_NMATCH,
  FLT_COMP_FUNC_BLOB_IN,
  FLT_COMP_FUNC_BLOB_NOT_IN,
};

__compar_fn_t gInt8SignCompare[] = {compareInt8Val,   compareInt8Int16, compareInt8Int32,
                                    compareInt8Int64, compareInt8Float, compareInt8Double};
__compar_fn_t gInt8UsignCompare[] = {compareInt8Uint8, compareInt8Uint16, compareInt8Uint32, compareInt8Uint64};

__compar_fn_t gInt16SignCompare[] = {compareInt16Int8,  compareInt16Val,   compareInt16Int32,
                                     compareInt16Int64, compareInt16Float, compareInt16Double};
__compar_fn_t gInt16UsignCompare[] = {compareInt16Uint8, compareInt16Uint16, compareInt16Uint32, compareInt16Uint64};

__compar_fn_t gInt32SignCompare[] = {compareInt32Int8,  compareInt32Int16, compareInt32Val,
                                     compareInt32Int64, compareInt32Float, compareInt32Double};
__compar_fn_t gInt32UsignCompare[] = {compareInt32Uint8, compareInt32Uint16, compareInt32Uint32, compareInt32Uint64};

__compar_fn_t gInt64SignCompare[] = {compareInt64Int8, compareInt64Int16, compareInt64Int32,
                                     compareInt64Val,  compareInt64Float, compareInt64Double};
__compar_fn_t gInt64UsignCompare[] = {compareInt64Uint8, compareInt64Uint16, compareInt64Uint32, compareInt64Uint64};

__compar_fn_t gFloatSignCompare[] = {compareFloatInt8,  compareFloatInt16, compareFloatInt32,
                                     compareFloatInt64, compareFloatVal,   compareFloatDouble};
__compar_fn_t gFloatUsignCompare[] = {compareFloatUint8, compareFloatUint16, compareFloatUint32, compareFloatUint64};

__compar_fn_t gDoubleSignCompare[] = {compareDoubleInt8,  compareDoubleInt16, compareDoubleInt32,
                                      compareDoubleInt64, compareDoubleFloat, compareDoubleVal};
__compar_fn_t gDoubleUsignCompare[] = {compareDoubleUint8, compareDoubleUint16, compareDoubleUint32,
                                       compareDoubleUint64};

__compar_fn_t gUint8SignCompare[] = {compareUint8Int8,  compareUint8Int16, compareUint8Int32,
                                     compareUint8Int64, compareUint8Float, compareUint8Double};
__compar_fn_t gUint8UsignCompare[] = {compareUint8Val, compareUint8Uint16, compareUint8Uint32, compareUint8Uint64};

__compar_fn_t gUint16SignCompare[] = {compareUint16Int8,  compareUint16Int16, compareUint16Int32,
                                      compareUint16Int64, compareUint16Float, compareUint16Double};
__compar_fn_t gUint16UsignCompare[] = {compareUint16Uint8, compareUint16Val, compareUint16Uint32, compareUint16Uint64};

__compar_fn_t gUint32SignCompare[] = {compareUint32Int8,  compareUint32Int16, compareUint32Int32,
                                      compareUint32Int64, compareUint32Float, compareUint32Double};
__compar_fn_t gUint32UsignCompare[] = {compareUint32Uint8, compareUint32Uint16, compareUint32Val, compareUint32Uint64};

__compar_fn_t gUint64SignCompare[] = {compareUint64Int8,  compareUint64Int16, compareUint64Int32,
                                      compareUint64Int64, compareUint64Float, compareUint64Double};
__compar_fn_t gUint64UsignCompare[] = {compareUint64Uint8, compareUint64Uint16, compareUint64Uint32, compareUint64Val};

int32_t filterGetCompFuncIdx(int32_t type, int32_t optr, int8_t *comparFn, bool scalarMode) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (optr == OP_TYPE_IN &&
      (type != TSDB_DATA_TYPE_BINARY && type != TSDB_DATA_TYPE_VARBINARY && type != TSDB_DATA_TYPE_NCHAR &&
       type != TSDB_DATA_TYPE_GEOMETRY && type != TSDB_DATA_TYPE_BLOB)) {
    switch (type) {
      case TSDB_DATA_TYPE_BOOL:
      case TSDB_DATA_TYPE_TINYINT:
      case TSDB_DATA_TYPE_UTINYINT:
        *comparFn = 15;
        break;
      case TSDB_DATA_TYPE_SMALLINT:
      case TSDB_DATA_TYPE_USMALLINT:
        *comparFn = 16;
        break;
      case TSDB_DATA_TYPE_INT:
      case TSDB_DATA_TYPE_UINT:
      case TSDB_DATA_TYPE_FLOAT:
        *comparFn = 17;
        break;
      case TSDB_DATA_TYPE_BIGINT:
      case TSDB_DATA_TYPE_UBIGINT:
      case TSDB_DATA_TYPE_DOUBLE:
      case TSDB_DATA_TYPE_TIMESTAMP:
        *comparFn = 18;
        break;
      case TSDB_DATA_TYPE_JSON:
        *comparFn = 0;
        code = TSDB_CODE_QRY_JSON_IN_ERROR;
        break;
      case TSDB_DATA_TYPE_DECIMAL64:
      case TSDB_DATA_TYPE_DECIMAL:
        *comparFn = 33;
        break;
      default:
        *comparFn = 0;
        break;
    }
    return code;
  }

  if (optr == OP_TYPE_NOT_IN &&
      (type != TSDB_DATA_TYPE_BINARY && type != TSDB_DATA_TYPE_VARBINARY && type != TSDB_DATA_TYPE_NCHAR &&
       type != TSDB_DATA_TYPE_GEOMETRY && type != TSDB_DATA_TYPE_BLOB)) {
    switch (type) {
      case TSDB_DATA_TYPE_BOOL:
      case TSDB_DATA_TYPE_TINYINT:
      case TSDB_DATA_TYPE_UTINYINT:
        *comparFn = 21;
        break;
      case TSDB_DATA_TYPE_SMALLINT:
      case TSDB_DATA_TYPE_USMALLINT:
        *comparFn = 22;
        break;
      case TSDB_DATA_TYPE_INT:
      case TSDB_DATA_TYPE_UINT:
      case TSDB_DATA_TYPE_FLOAT:
        *comparFn = 23;
        break;
      case TSDB_DATA_TYPE_BIGINT:
      case TSDB_DATA_TYPE_UBIGINT:
      case TSDB_DATA_TYPE_DOUBLE:
      case TSDB_DATA_TYPE_TIMESTAMP:
        *comparFn = 24;
        break;
      case TSDB_DATA_TYPE_JSON:
        *comparFn = 0;
        code = TSDB_CODE_QRY_JSON_IN_ERROR;
        break;
      case TSDB_DATA_TYPE_DECIMAL64:
      case TSDB_DATA_TYPE_DECIMAL:
        *comparFn = 34;
        break;
      default:
        *comparFn = 0;
        break;
    }
    return code;
  }

  //  if (optr == OP_TYPE_JSON_CONTAINS && type == TSDB_DATA_TYPE_JSON) {
  //    return 28;
  //  }

  switch (type) {
    case TSDB_DATA_TYPE_NULL:
    case TSDB_DATA_TYPE_JSON: 
      // ignore types
      *comparFn = 0;
      break;
    case TSDB_DATA_TYPE_BOOL:
    case TSDB_DATA_TYPE_TINYINT:
      *comparFn = 1;
      break;
    case TSDB_DATA_TYPE_SMALLINT:
      *comparFn = 2;
      break;
    case TSDB_DATA_TYPE_INT:
      *comparFn = 0;
      break;
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
      *comparFn = 3;
      break;
    case TSDB_DATA_TYPE_FLOAT:
      *comparFn = 4;
      break;
    case TSDB_DATA_TYPE_DOUBLE:
      *comparFn = 5;
      break;
    case TSDB_DATA_TYPE_VARBINARY: {
      if (optr == OP_TYPE_IN) {
        *comparFn = 8;
      } else if (optr == OP_TYPE_NOT_IN) {
        *comparFn = 25;
      } else { /* normal relational comparFn */
        *comparFn = 30;
      }
      break;
    }
    case TSDB_DATA_TYPE_BINARY: {
      if (optr == OP_TYPE_MATCH) {
        *comparFn = 19;
      } else if (optr == OP_TYPE_NMATCH) {
        *comparFn = 20;
      } else if (optr == OP_TYPE_LIKE) { /* wildcard query using like operator */
        *comparFn = 7;
      } else if (optr == OP_TYPE_NOT_LIKE) { /* wildcard query using like operator */
        *comparFn = 26;
      } else if (optr == OP_TYPE_IN) {
        *comparFn = 8;
      } else if (optr == OP_TYPE_NOT_IN) {
        *comparFn = 25;
      } else { /* normal relational comparFn */
        *comparFn = 6;
      }

      break;
    }

    case TSDB_DATA_TYPE_NCHAR: {
      if (optr == OP_TYPE_MATCH) {
        *comparFn = scalarMode ? 28 : 19;
      } else if (optr == OP_TYPE_NMATCH) {
        *comparFn = scalarMode ? 29 : 20;
      } else if (optr == OP_TYPE_LIKE) {
        *comparFn = 9;
      } else if (optr == OP_TYPE_NOT_LIKE) {
        *comparFn = 27;
      } else if (optr == OP_TYPE_IN) {
        *comparFn = 8;
      } else if (optr == OP_TYPE_NOT_IN) {
        *comparFn = 25;
      } else {
        *comparFn = 10;
      }
      break;
    }

    case TSDB_DATA_TYPE_GEOMETRY: {
      // NULL-safe equal uses the same geometry equality function as "=";
      // NULL operands are resolved by the scalar evaluator before this point.
      if (optr == OP_TYPE_EQUAL || optr == OP_TYPE_NOT_EQUAL || optr == OP_TYPE_NULL_SAFE_EQUAL ||
          optr == OP_TYPE_IS_NULL || optr == OP_TYPE_IS_NOT_NULL) {
        *comparFn = 30;
      } else if (optr == OP_TYPE_IN) {
        *comparFn = 8;
      } else if (optr == OP_TYPE_NOT_IN) {
        *comparFn = 25;
      } else {
        *comparFn = 0;
        code = TSDB_CODE_QRY_GEO_NOT_SUPPORT_ERROR;
      }
      break;
    }
    case TSDB_DATA_TYPE_BLOB: {
      if (optr == OP_TYPE_MATCH) {
        *comparFn = FLT_COMP_FUNC_BLOB_REGEX_MATCH;
      } else if (optr == OP_TYPE_NMATCH) {
        *comparFn = FLT_COMP_FUNC_BLOB_REGEX_NMATCH;
      } else if (optr == OP_TYPE_LIKE) {
        *comparFn = FLT_COMP_FUNC_BLOB_PATTERN_MATCH;
      } else if (optr == OP_TYPE_NOT_LIKE) {
        *comparFn = FLT_COMP_FUNC_BLOB_PATTERN_NMATCH;
      } else if (optr == OP_TYPE_IN) {
        *comparFn = FLT_COMP_FUNC_BLOB_IN;
      } else if (optr == OP_TYPE_NOT_IN) {
        *comparFn = FLT_COMP_FUNC_BLOB_NOT_IN;
      } else if ((optr >= OP_TYPE_GREATER_THAN && optr <= OP_TYPE_NOT_EQUAL) || optr == OP_TYPE_IS_NULL ||
                 optr == OP_TYPE_IS_NOT_NULL) {
        *comparFn = FLT_COMP_FUNC_BLOB;
      } else {
        *comparFn = 0;
        code = TSDB_CODE_BLOB_OP_NOT_SUPPORTED;
      }
      break;
    }

    case TSDB_DATA_TYPE_UTINYINT:
      *comparFn = 11;
      break;
    case TSDB_DATA_TYPE_USMALLINT:
      *comparFn = 12;
      break;
    case TSDB_DATA_TYPE_UINT:
      *comparFn = 13;
      break;
    case TSDB_DATA_TYPE_UBIGINT:
      *comparFn = 14;
      break;
    case TSDB_DATA_TYPE_DECIMAL64:
      *comparFn = 31;
      break;
    case TSDB_DATA_TYPE_DECIMAL:
      *comparFn = 32;
      break;
    default:
      *comparFn = 0;
      code = TSDB_CODE_SCALAR_CONVERT_ERROR;
      break;
  }

  return code;
}

int32_t filterGetCompFunc(__compar_fn_t *func, int32_t type, int32_t optr) {
  int8_t  compFuncIdx = 0;
  int32_t code = filterGetCompFuncIdx(type, optr, &compFuncIdx, true);
  if (TSDB_CODE_SUCCESS == code) *func = gDataCompare[compFuncIdx];
  return code;
}

__compar_fn_t filterGetCompFuncEx(int32_t lType, int32_t rType, int32_t optr) {
  if (TSDB_DATA_TYPE_NULL == rType || TSDB_DATA_TYPE_JSON == rType) {
    return NULL;
  }

  bool rightSigned = rType == TSDB_DATA_TYPE_BOOL || IS_SIGNED_NUMERIC_TYPE(rType) || IS_FLOAT_TYPE(rType);
  bool rightUnsigned = IS_UNSIGNED_NUMERIC_TYPE(rType);
  if (!rightSigned && !rightUnsigned) {
    return NULL;
  }
  int32_t rightIndex = rType == TSDB_DATA_TYPE_BOOL ? 0 :
                       rightSigned ? rType - TSDB_DATA_TYPE_TINYINT : rType - TSDB_DATA_TYPE_UTINYINT;

  switch (lType) {
    case TSDB_DATA_TYPE_TINYINT: {
      if (rightSigned) {
        return gInt8SignCompare[rightIndex];
      } else {
        return gInt8UsignCompare[rightIndex];
      }
      break;
    }
    case TSDB_DATA_TYPE_SMALLINT: {
      if (rightSigned) {
        return gInt16SignCompare[rightIndex];
      } else {
        return gInt16UsignCompare[rightIndex];
      }
      break;
    }
    case TSDB_DATA_TYPE_INT: {
      if (rightSigned) {
        return gInt32SignCompare[rightIndex];
      } else {
        return gInt32UsignCompare[rightIndex];
      }
      break;
    }
    case TSDB_DATA_TYPE_BIGINT: {
      if (rightSigned) {
        return gInt64SignCompare[rightIndex];
      } else {
        return gInt64UsignCompare[rightIndex];
      }
      break;
    }
    case TSDB_DATA_TYPE_FLOAT: {
      if (rightSigned) {
        return gFloatSignCompare[rightIndex];
      } else {
        return gFloatUsignCompare[rightIndex];
      }
      break;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      if (rightSigned) {
        return gDoubleSignCompare[rightIndex];
      } else {
        return gDoubleUsignCompare[rightIndex];
      }
      break;
    }
    case TSDB_DATA_TYPE_UTINYINT: {
      if (rightSigned) {
        return gUint8SignCompare[rightIndex];
      } else {
        return gUint8UsignCompare[rightIndex];
      }
      break;
    }
    case TSDB_DATA_TYPE_USMALLINT: {
      if (rightSigned) {
        return gUint16SignCompare[rightIndex];
      } else {
        return gUint16UsignCompare[rightIndex];
      }
      break;
    }
    case TSDB_DATA_TYPE_UINT: {
      if (rightSigned) {
        return gUint32SignCompare[rightIndex];
      } else {
        return gUint32UsignCompare[rightIndex];
      }
      break;
    }
    case TSDB_DATA_TYPE_UBIGINT: {
      if (rightSigned) {
        return gUint64SignCompare[rightIndex];
      } else {
        return gUint64UsignCompare[rightIndex];
      }
      break;
    }
    default:
      break;
  }
  return NULL;
}

static FORCE_INLINE int32_t filterCompareGroupCtx(const void *pLeft, const void *pRight) {
  SFilterGroupCtx *left = *((SFilterGroupCtx **)pLeft), *right = *((SFilterGroupCtx **)pRight);
  if (left->colNum > right->colNum) return 1;
  if (left->colNum < right->colNum) return -1;
  return 0;
}

int32_t filterInitUnitsFields(SFilterInfo *info) {
  info->unitSize = FILTER_DEFAULT_UNIT_SIZE;
  info->units = taosMemoryCalloc(info->unitSize, sizeof(SFilterUnit));
  if (info->units == NULL) {
    return terrno;
  }

  info->fields[FLD_TYPE_COLUMN].num = 0;
  info->fields[FLD_TYPE_COLUMN].size = FILTER_DEFAULT_FIELD_SIZE;
  info->fields[FLD_TYPE_COLUMN].fields = taosMemoryCalloc(info->fields[FLD_TYPE_COLUMN].size, sizeof(SFilterField));
  if (info->fields[FLD_TYPE_COLUMN].fields == NULL) {
    return terrno;
  }
  info->fields[FLD_TYPE_VALUE].num = 0;
  info->fields[FLD_TYPE_VALUE].size = FILTER_DEFAULT_FIELD_SIZE;
  info->fields[FLD_TYPE_VALUE].fields = taosMemoryCalloc(info->fields[FLD_TYPE_VALUE].size, sizeof(SFilterField));
  if (info->fields[FLD_TYPE_VALUE].fields == NULL) {
    return terrno;
  }

  return TSDB_CODE_SUCCESS;
}

static FORCE_INLINE int32_t filterNewRange(SFilterRangeCtx *ctx, SFilterRange *ra, SFilterRangeNode **r) {
  if (ctx->rf) {
    *r = ctx->rf;
    ctx->rf = ctx->rf->next;
    (*r)->prev = NULL;
    (*r)->next = NULL;
  } else {
    *r = taosMemoryCalloc(1, sizeof(SFilterRangeNode));
    if (*r == NULL) {
      return terrno;
    }
  }

  FILTER_COPY_RA(&(*r)->ra, ra);

  return TSDB_CODE_SUCCESS;
}

int32_t filterInitRangeCtx(int32_t type, int32_t options, SFilterRangeCtx **ctx) {
  if (type > TSDB_DATA_TYPE_UBIGINT || type < TSDB_DATA_TYPE_BOOL || type == TSDB_DATA_TYPE_BINARY ||
      type == TSDB_DATA_TYPE_VARBINARY || type == TSDB_DATA_TYPE_NCHAR || type == TSDB_DATA_TYPE_GEOMETRY) {
    qError("unsupported range type: %d", type);
    return TSDB_CODE_QRY_FILTER_NOT_SUPPORT_TYPE;
  }

  *ctx = taosMemoryCalloc(1, sizeof(SFilterRangeCtx));
  if (*ctx == NULL) {
    return terrno;
  }
  (*ctx)->type = type;
  (*ctx)->options = options;
  (*ctx)->pCompareFunc = getComparFunc(type, 0);
  if ((*ctx)->pCompareFunc == NULL) {
    taosMemoryFree(*ctx);
    return terrno;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t filterResetRangeCtx(SFilterRangeCtx *ctx) {
  ctx->status = 0;

  if (ctx->rf == NULL) {
    ctx->rf = ctx->rs;
    ctx->rs = NULL;
    return TSDB_CODE_SUCCESS;
  }

  ctx->isnull = false;
  ctx->notnull = false;
  ctx->isrange = false;

  SFilterRangeNode *r = ctx->rf;

  while (r && r->next) {
    r = r->next;
  }

  r->next = ctx->rs;
  ctx->rs = NULL;
  return TSDB_CODE_SUCCESS;
}

int32_t filterReuseRangeCtx(SFilterRangeCtx *ctx, int32_t type, int32_t options) {
  FLT_ERR_RET(filterResetRangeCtx(ctx));

  ctx->type = type;
  ctx->options = options;
  ctx->pCompareFunc = getComparFunc(type, 0);

  if (ctx->pCompareFunc == NULL) {
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t filterConvertRange(SFilterRangeCtx *cur, SFilterRange *ra, bool *notNull) {
  int64_t tmp = 0;

  if (!FILTER_GET_FLAG(ra->sflag, RANGE_FLG_NULL)) {
    int32_t sr = cur->pCompareFunc(&ra->s, getDataMin(cur->type, &tmp));
    if (sr == 0) {
      FILTER_SET_FLAG(ra->sflag, RANGE_FLG_NULL);
    }
  }

  if (!FILTER_GET_FLAG(ra->eflag, RANGE_FLG_NULL)) {
    int32_t er = cur->pCompareFunc(&ra->e, getDataMax(cur->type, &tmp));
    if (er == 0) {
      FILTER_SET_FLAG(ra->eflag, RANGE_FLG_NULL);
    }
  }

  if (FILTER_GET_FLAG(ra->sflag, RANGE_FLG_NULL) && FILTER_GET_FLAG(ra->eflag, RANGE_FLG_NULL)) {
    *notNull = true;
  } else {
    *notNull = false;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t filterAddRangeOptr(void *h, uint8_t raOptr, int32_t optr, bool *empty, bool *all) {
  SFilterRangeCtx *ctx = (SFilterRangeCtx *)h;

  if (optr == LOGIC_COND_TYPE_AND) {
    SET_AND_OPTR(ctx, raOptr);
    if (CHK_AND_OPTR(ctx) || (raOptr == FILTER_DUMMY_EMPTY_OPTR)) {
      FILTER_SET_FLAG(ctx->status, MR_ST_EMPTY);
      *empty = true;
    }
  } else {
    SET_OR_OPTR(ctx, raOptr);
    if (CHK_OR_OPTR(ctx)) {
      FILTER_SET_FLAG(ctx->status, MR_ST_ALL);
      *all = true;
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t filterAddRangeImpl(void *h, SFilterRange *ra, int32_t optr) {
  SFilterRangeCtx *ctx = (SFilterRangeCtx *)h;

  if (ctx->rs == NULL) {
    if ((FILTER_GET_FLAG(ctx->status, MR_ST_START) == 0) ||
        (FILTER_GET_FLAG(ctx->status, MR_ST_ALL) && (optr == LOGIC_COND_TYPE_AND)) ||
        ((!FILTER_GET_FLAG(ctx->status, MR_ST_ALL)) && (optr == LOGIC_COND_TYPE_OR))) {
      APPEND_RANGE(ctx, ctx->rs, ra);
      FILTER_SET_FLAG(ctx->status, MR_ST_START);
    }

    return TSDB_CODE_SUCCESS;
  }

  SFilterRangeNode *r = ctx->rs;
  SFilterRangeNode *rn = NULL;
  int32_t           cr = 0;

  if (optr == LOGIC_COND_TYPE_AND) {
    while (r != NULL) {
      cr = ctx->pCompareFunc(&r->ra.s, &ra->e);
      if (FILTER_GREATER(cr, r->ra.sflag, ra->eflag)) {
        FREE_FROM_RANGE(ctx, r);
        break;
      }

      cr = ctx->pCompareFunc(&ra->s, &r->ra.e);
      if (FILTER_GREATER(cr, ra->sflag, r->ra.eflag)) {
        rn = r->next;
        FREE_RANGE(ctx, r);
        r = rn;
        continue;
      }

      cr = ctx->pCompareFunc(&ra->s, &r->ra.s);
      if (FILTER_GREATER(cr, ra->sflag, r->ra.sflag)) {
        SIMPLE_COPY_VALUES((char *)&r->ra.s, &ra->s);
        cr == 0 ? (r->ra.sflag |= ra->sflag) : (r->ra.sflag = ra->sflag);
      }

      cr = ctx->pCompareFunc(&r->ra.e, &ra->e);
      if (FILTER_GREATER(cr, r->ra.eflag, ra->eflag)) {
        SIMPLE_COPY_VALUES((char *)&r->ra.e, &ra->e);
        cr == 0 ? (r->ra.eflag |= ra->eflag) : (r->ra.eflag = ra->eflag);
        break;
      }

      r = r->next;
    }

    return TSDB_CODE_SUCCESS;
  }

  // TSDB_RELATION_OR

  bool smerged = false;
  bool emerged = false;

  while (r != NULL) {
    cr = ctx->pCompareFunc(&r->ra.s, &ra->e);
    if (FILTER_GREATER(cr, r->ra.sflag, ra->eflag)) {
      if (emerged == false) {
        INSERT_RANGE(ctx, r, ra);
      }

      break;
    }

    if (smerged == false) {
      cr = ctx->pCompareFunc(&ra->s, &r->ra.e);
      if (FILTER_GREATER(cr, ra->sflag, r->ra.eflag)) {
        if (r->next) {
          r = r->next;
          continue;
        }

        APPEND_RANGE(ctx, r, ra);
        break;
      }

      cr = ctx->pCompareFunc(&r->ra.s, &ra->s);
      if (FILTER_GREATER(cr, r->ra.sflag, ra->sflag)) {
        SIMPLE_COPY_VALUES((char *)&r->ra.s, &ra->s);
        cr == 0 ? (r->ra.sflag &= ra->sflag) : (r->ra.sflag = ra->sflag);
      }

      smerged = true;
    }

    if (emerged == false) {
      cr = ctx->pCompareFunc(&ra->e, &r->ra.e);
      if (FILTER_GREATER(cr, ra->eflag, r->ra.eflag)) {
        SIMPLE_COPY_VALUES((char *)&r->ra.e, &ra->e);
        if (cr == 0) {
          r->ra.eflag &= ra->eflag;
          break;
        }

        r->ra.eflag = ra->eflag;
        emerged = true;
        r = r->next;
        continue;
      }

      break;
    }

    cr = ctx->pCompareFunc(&ra->e, &r->ra.e);
    if (FILTER_GREATER(cr, ra->eflag, r->ra.eflag)) {
      rn = r->next;
      FREE_RANGE(ctx, r);
      r = rn;

      continue;
    } else {
      SIMPLE_COPY_VALUES(&r->prev->ra.e, (char *)&r->ra.e);
      cr == 0 ? (r->prev->ra.eflag &= r->ra.eflag) : (r->prev->ra.eflag = r->ra.eflag);
      FREE_RANGE(ctx, r);

      break;
    }
  }

  if (ctx->rs && ctx->rs->next == NULL) {
    bool notnull;
    FLT_ERR_RET(filterConvertRange(ctx, &ctx->rs->ra, &notnull));
    if (notnull) {
      bool all = false;
      FREE_FROM_RANGE(ctx, ctx->rs);
      FLT_ERR_RET(filterAddRangeOptr(h, OP_TYPE_IS_NOT_NULL, optr, NULL, &all));
      if (all) {
        FILTER_SET_FLAG(ctx->status, MR_ST_ALL);
      }
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t filterAddRange(void *h, SFilterRange *ra, int32_t optr) {
  SFilterRangeCtx *ctx = (SFilterRangeCtx *)h;
  int64_t          tmp = 0;

  if (FILTER_GET_FLAG(ra->sflag, RANGE_FLG_NULL)) {
    SIMPLE_COPY_VALUES(&ra->s, getDataMin(ctx->type, &tmp));
    // FILTER_CLR_FLAG(ra->sflag, RA_NULL);
  }

  if (FILTER_GET_FLAG(ra->eflag, RANGE_FLG_NULL)) {
    SIMPLE_COPY_VALUES(&ra->e, getDataMax(ctx->type, &tmp));
    // FILTER_CLR_FLAG(ra->eflag, RA_NULL);
  }

  return filterAddRangeImpl(h, ra, optr);
}

int32_t filterAddRangeCtx(void *dst, void *src, int32_t optr) {
  SFilterRangeCtx *dctx = (SFilterRangeCtx *)dst;
  SFilterRangeCtx *sctx = (SFilterRangeCtx *)src;

  if (optr != LOGIC_COND_TYPE_OR) {
    fltError("filterAddRangeCtx get invalid optr:%d", optr);
    return TSDB_CODE_QRY_FILTER_WRONG_OPTR_TYPE;
  }

  if (sctx->rs == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  SFilterRangeNode *r = sctx->rs;

  while (r) {
    FLT_ERR_RET(filterAddRange(dctx, &r->ra, optr));
    r = r->next;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t filterCopyRangeCtx(void *dst, void *src) {
  SFilterRangeCtx *dctx = (SFilterRangeCtx *)dst;
  SFilterRangeCtx *sctx = (SFilterRangeCtx *)src;

  dctx->status = sctx->status;

  dctx->isnull = sctx->isnull;
  dctx->notnull = sctx->notnull;
  dctx->isrange = sctx->isrange;

  SFilterRangeNode *r = sctx->rs;
  SFilterRangeNode *dr = dctx->rs;

  while (r) {
    APPEND_RANGE(dctx, dr, &r->ra);
    if (dr == NULL) {
      dr = dctx->rs;
    } else {
      dr = dr->next;
    }
    r = r->next;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t filterFinishRange(void *h) {
  SFilterRangeCtx *ctx = (SFilterRangeCtx *)h;

  if (FILTER_GET_FLAG(ctx->status, MR_ST_FIN)) {
    return TSDB_CODE_SUCCESS;
  }

  if (FILTER_GET_FLAG(ctx->options, FLT_OPTION_TIMESTAMP)) {
    SFilterRangeNode *r = ctx->rs;
    SFilterRangeNode *rn = NULL;

    while (r && r->next) {
      int64_t tmp = 1;
      int32_t code = operateVal(&tmp, &r->ra.e, &tmp, OP_TYPE_ADD, ctx->type);
      if (code != 0) {
        return TSDB_CODE_APP_ERROR;
      }
      if (ctx->pCompareFunc(&tmp, &r->next->ra.s) == 0) {
        rn = r->next;
        SIMPLE_COPY_VALUES((char *)&r->next->ra.s, (char *)&r->ra.s);
        FREE_RANGE(ctx, r);
        r = rn;

        continue;
      }

      r = r->next;
    }
  }

  FILTER_SET_FLAG(ctx->status, MR_ST_FIN);

  return TSDB_CODE_SUCCESS;
}

int32_t filterGetRangeNum(void *h, int32_t *num) {
  FLT_ERR_RET(filterFinishRange(h));

  SFilterRangeCtx *ctx = (SFilterRangeCtx *)h;

  *num = 0;

  SFilterRangeNode *r = ctx->rs;

  while (r) {
    ++(*num);
    r = r->next;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t filterGetRangeRes(void *h, SFilterRange *ra) {
  FLT_ERR_RET(filterFinishRange(h));

  SFilterRangeCtx  *ctx = (SFilterRangeCtx *)h;
  uint32_t          num = 0;
  SFilterRangeNode *r = ctx->rs;

  while (r) {
    if (num) {
      ra->e = r->ra.e;
      ra->eflag = r->ra.eflag;
    } else {
      FILTER_COPY_RA(ra, &r->ra);
    }

    ++num;
    r = r->next;
  }

  if (num == 0) {
    qError("no range result");
    return TSDB_CODE_APP_ERROR;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t filterSourceRangeFromCtx(SFilterRangeCtx *ctx, void *sctx, int32_t optr, bool *empty, bool *all) {
  SFilterRangeCtx *src = (SFilterRangeCtx *)sctx;

  if (src->isnull) {
    FLT_ERR_RET(filterAddRangeOptr(ctx, OP_TYPE_IS_NULL, optr, empty, all));
    if (FILTER_GET_FLAG(ctx->status, MR_ST_ALL)) {
      *all = true;
    }
  }

  if (src->notnull) {
    FLT_ERR_RET(filterAddRangeOptr(ctx, OP_TYPE_IS_NOT_NULL, optr, empty, all));
    if (FILTER_GET_FLAG(ctx->status, MR_ST_ALL)) {
      *all = true;
    }
  }

  if (src->isrange) {
    FLT_ERR_RET(filterAddRangeOptr(ctx, 0, optr, empty, all));

    if (!(optr == LOGIC_COND_TYPE_OR && ctx->notnull)) {
      FLT_ERR_RET(filterAddRangeCtx(ctx, src, optr));
    }

    if (FILTER_GET_FLAG(ctx->status, MR_ST_ALL)) {
      *all = true;
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t filterFreeRangeCtx(void *h) {
  if (h == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  SFilterRangeCtx  *ctx = (SFilterRangeCtx *)h;
  SFilterRangeNode *r = ctx->rs;
  SFilterRangeNode *rn = NULL;

  while (r) {
    rn = r->next;
    taosMemoryFree(r);
    r = rn;
  }

  r = ctx->rf;
  while (r) {
    rn = r->next;
    taosMemoryFree(r);
    r = rn;
  }

  taosMemoryFree(ctx);

  return TSDB_CODE_SUCCESS;
}

int32_t filterDetachCnfGroup(SFilterGroup *gp1, SFilterGroup *gp2, SArray *group) {
  SFilterGroup gp = {0};

  gp.unitNum = gp1->unitNum + gp2->unitNum;
  gp.unitIdxs = taosMemoryCalloc(gp.unitNum, sizeof(*gp.unitIdxs));
  if (NULL == gp.unitIdxs) {
    FLT_ERR_RET(terrno);
  }
  (void)memcpy(gp.unitIdxs, gp1->unitIdxs, gp1->unitNum * sizeof(*gp.unitIdxs));
  (void)memcpy(gp.unitIdxs + gp1->unitNum, gp2->unitIdxs, gp2->unitNum * sizeof(*gp.unitIdxs));

  gp.unitFlags = NULL;

  if (NULL == taosArrayPush(group, &gp)) {
    taosMemoryFreeClear(gp.unitIdxs);
    FLT_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

int32_t filterDetachCnfGroups(SArray *group, SArray *left, SArray *right) {
  int32_t leftSize = (int32_t)taosArrayGetSize(left);
  int32_t rightSize = (int32_t)taosArrayGetSize(right);

  if (taosArrayGetSize(left) <= 0) {
    if (taosArrayGetSize(right) <= 0) {
      fltDebug("both groups are empty");
      return TSDB_CODE_SUCCESS;
    }

    SFilterGroup *gp = NULL;
    while ((gp = (SFilterGroup *)taosArrayPop(right)) != NULL) {
      if (NULL == taosArrayPush(group, gp)) {
        FLT_ERR_RET(terrno);
      }
    }

    return TSDB_CODE_SUCCESS;
  }

  if (taosArrayGetSize(right) <= 0) {
    SFilterGroup *gp = NULL;
    while ((gp = (SFilterGroup *)taosArrayPop(left)) != NULL) {
      if (NULL == taosArrayPush(group, gp)) {
        FLT_ERR_RET(terrno);
      }
    }

    return TSDB_CODE_SUCCESS;
  }

  for (int32_t l = 0; l < leftSize; ++l) {
    SFilterGroup *gp1 = taosArrayGet(left, l);
    if (NULL == gp1) {
      FLT_ERR_RET(TSDB_CODE_OUT_OF_RANGE);
    }

    for (int32_t r = 0; r < rightSize; ++r) {
      SFilterGroup *gp2 = taosArrayGet(right, r);
      if (NULL == gp2) {
        FLT_ERR_RET(TSDB_CODE_OUT_OF_RANGE);
      }

      FLT_ERR_RET(filterDetachCnfGroup(gp1, gp2, group));
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t filterGetFiledByDesc(SFilterFields *fields, int32_t type, void *v) {
  for (uint32_t i = 0; i < fields->num; ++i) {
    if (nodesEqualNode(fields->fields[i].desc, v)) {
      return i;
    }
  }

  return -1;
}

int32_t filterGetFiledByData(SHashObj *valueHash, void *key, int32_t keyLen, void *data, bool *sameBuf) {
  if (valueHash == NULL) {
    return -1;
  }

  SFilterDataInfo *dInfo = taosHashGet(valueHash, key, keyLen);
  if (dInfo) {
    *sameBuf = (dInfo->addr == data);
    return dInfo->idx;
  }

  return -1;
}

int32_t filterAddField(SFilterInfo *info, void *desc, void **data, int32_t type, SFilterFieldId *fid, int32_t dataLen,
                       bool freeIfExists, int16_t *srcFlag) {
  int32_t   idx = -1;
  uint32_t *num;
  bool      sameBuf = false;
  bool      isHash = srcFlag && FILTER_GET_FLAG(*srcFlag, FLD_DATA_IS_HASH);
  SHashObj **valueHash = isHash ? &info->pctx.inHash : &info->pctx.valHash;
  // IN sets are deduplicated by object identity, separately from scalar values.
  void     *key = isHash ? (void *)data : (data ? *data : NULL);
  int32_t   keyLen = isHash ? POINTER_BYTES : dataLen;

  num = &info->fields[type].num;

  if (*num > 0) {
    if (type == FLD_TYPE_COLUMN) {
      idx = filterGetFiledByDesc(&info->fields[type], type, desc);
    } else if (data && (*data) && dataLen > 0 && FILTER_GET_FLAG(info->options, FLT_OPTION_NEED_UNIQE)) {
      idx = filterGetFiledByData(*valueHash, key, keyLen, *data, &sameBuf);
    }
  }

  if (idx < 0) {
    idx = *num;
    if (idx >= info->fields[type].size) {
      info->fields[type].size += FILTER_DEFAULT_FIELD_SIZE;
      info->fields[type].fields =
          taosMemoryRealloc(info->fields[type].fields, info->fields[type].size * sizeof(SFilterField));
      if (info->fields[type].fields == NULL) {
        *num = 0;
        fltError("taosMemoryRealloc failed, size:%d", (int32_t)(info->fields[type].size * sizeof(SFilterField)));
        FLT_ERR_RET(terrno);
      }
    }

    info->fields[type].fields[idx].flag = type;
    info->fields[type].fields[idx].desc = desc;
    info->fields[type].fields[idx].data = data ? *data : NULL;

    if (type == FLD_TYPE_COLUMN) {
      FILTER_SET_FLAG(info->fields[type].fields[idx].flag, FLD_DATA_NO_FREE);
    }

    ++(*num);

    if (data && (*data) && dataLen > 0 && FILTER_GET_FLAG(info->options, FLT_OPTION_NEED_UNIQE)) {
      if (*valueHash == NULL) {
        *valueHash = taosHashInit(FILTER_DEFAULT_GROUP_SIZE * FILTER_DEFAULT_VALUE_SIZE,
                                          taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, false);
        if (NULL == *valueHash) {
          fltError("taosHashInit failed, size:%d", FILTER_DEFAULT_GROUP_SIZE * FILTER_DEFAULT_VALUE_SIZE);
          if (srcFlag) {
            FILTER_SET_FLAG(*srcFlag, FLD_DATA_NO_FREE);
          }
          FLT_ERR_RET(terrno);
        }
      }

      SFilterDataInfo dInfo = {idx, *data};
      if (taosHashPut(*valueHash, key, keyLen, &dInfo, sizeof(dInfo))) {
        fltError("taosHashPut to set failed");
        if (srcFlag) {
          FILTER_SET_FLAG(*srcFlag, FLD_DATA_NO_FREE);
        }
        FLT_ERR_RET(terrno);
      }
      if (srcFlag) {
        FILTER_SET_FLAG(*srcFlag, FLD_DATA_NO_FREE);
      }
    }
  } else if (type != FLD_TYPE_COLUMN && data) {
    if (freeIfExists) {
      taosMemoryFreeClear(*data);
    } else if (sameBuf && srcFlag) {
      FILTER_SET_FLAG(*srcFlag, FLD_DATA_NO_FREE);
    }
  }

  fid->type = type;
  fid->idx = idx;

  return TSDB_CODE_SUCCESS;
}

static FORCE_INLINE int32_t filterAddColFieldFromField(SFilterInfo *info, SFilterField *field, SFilterFieldId *fid) {
  int32_t code = filterAddField(info, field->desc, &field->data, FILTER_GET_TYPE(field->flag), fid, 0, false, NULL);

  FILTER_SET_FLAG(field->flag, FLD_DATA_NO_FREE);

  return code;
}

int32_t filterAddFieldFromNode(SFilterInfo *info, SNode *node, SFilterFieldId *fid) {
  if (node == NULL) {
    fltDebug("empty node");
    goto _return;
  }

  if (nodeType(node) != QUERY_NODE_COLUMN && nodeType(node) != QUERY_NODE_VALUE &&
      nodeType(node) != QUERY_NODE_NODE_LIST) {
    goto _return;
  }

  int32_t type;
  void   *v;

  if (nodeType(node) == QUERY_NODE_COLUMN) {
    type = FLD_TYPE_COLUMN;
    v = node;
  } else {
    type = FLD_TYPE_VALUE;
    v = node;
  }

  FLT_ERR_RET(filterAddField(info, v, NULL, type, fid, 0, true, NULL));

_return:
  return TSDB_CODE_SUCCESS;
}

int32_t filterAddUnitImpl(SFilterInfo *info, uint8_t optr, SFilterFieldId *left, SFilterFieldId *right, uint8_t optr2,
                          SFilterFieldId *right2, uint32_t *uidx) {
  if (FILTER_GET_FLAG(info->options, FLT_OPTION_NEED_UNIQE)) {
    if (info->pctx.unitHash == NULL) {
      info->pctx.unitHash = taosHashInit(FILTER_DEFAULT_GROUP_SIZE * FILTER_DEFAULT_UNIT_SIZE,
                                         taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, false);
      if (NULL == info->pctx.unitHash) {
        fltError("taosHashInit failed, size:%d", FILTER_DEFAULT_GROUP_SIZE * FILTER_DEFAULT_UNIT_SIZE);
        FLT_ERR_RET(terrno);
      }
    } else {
      char v[14] = {0};
      FLT_PACKAGE_UNIT_HASH_KEY(&v, optr, optr2, left->idx, (right ? right->idx : -1), (right2 ? right2->idx : -1));
      void *hu = taosHashGet(info->pctx.unitHash, v, sizeof(v));
      if (hu) {
        *uidx = *(uint32_t *)hu;
        return TSDB_CODE_SUCCESS;
      }
    }
  }

  if (info->unitNum >= info->unitSize) {
    uint32_t psize = info->unitSize;
    info->unitSize += FILTER_DEFAULT_UNIT_SIZE;

    void *tmp = taosMemoryRealloc(info->units, info->unitSize * sizeof(SFilterUnit));
    if (tmp == NULL) {
      return terrno;
    }
    info->units = (SFilterUnit *)tmp;
    (void)memset(info->units + psize, 0, sizeof(*info->units) * FILTER_DEFAULT_UNIT_SIZE);
  }

  SFilterUnit *u = &info->units[info->unitNum];

  u->compare.optr = optr;
  u->left = *left;
  if (right) {
    u->right = *right;
  }
  u->compare.optr2 = optr2;
  if (right2) {
    u->right2 = *right2;
  }

  if (u->right.type == FLD_TYPE_VALUE) {
    SFilterField *val = FILTER_UNIT_RIGHT_FIELD(info, u);
    if (!FILTER_GET_FLAG(val->flag, FLD_TYPE_VALUE)) {
      fltError("filterAddUnitImpl get invalid flag : %d in val", val->flag);
      return TSDB_CODE_APP_ERROR;
    }
  } else {
    int32_t paramNum = scalarGetOperatorParamNum(optr);
    if (1 != paramNum) {
      fltError("invalid right field in unit, operator:%s, rightType:%d", operatorTypeStr(optr), u->right.type);
      return TSDB_CODE_APP_ERROR;
    }
  }

  SFilterField *col = FILTER_UNIT_LEFT_FIELD(info, u);
  if (!FILTER_GET_FLAG(col->flag, FLD_TYPE_COLUMN)) {
    fltError("filterAddUnitImpl get invalid flag : %d in col", col->flag);
    return TSDB_CODE_APP_ERROR;
  }

  info->units[info->unitNum].compare.type = FILTER_GET_COL_FIELD_TYPE(col);
  info->units[info->unitNum].compare.precision = FILTER_GET_COL_FIELD_PRECISION(col);

  *uidx = info->unitNum;

  if (FILTER_GET_FLAG(info->options, FLT_OPTION_NEED_UNIQE)) {
    char v[14] = {0};
    FLT_PACKAGE_UNIT_HASH_KEY(&v, optr, optr2, left->idx, (right ? right->idx : -1), (right2 ? right2->idx : -1));
    if (taosHashPut(info->pctx.unitHash, v, sizeof(v), uidx, sizeof(*uidx))) {
      fltError("taosHashPut to set failed");
      FLT_ERR_RET(terrno);
    }
  }

  ++info->unitNum;

  return TSDB_CODE_SUCCESS;
}

int32_t filterAddUnit(SFilterInfo *info, uint8_t optr, SFilterFieldId *left, SFilterFieldId *right, uint32_t *uidx) {
  return filterAddUnitImpl(info, optr, left, right, 0, NULL, uidx);
}

int32_t filterAddUnitToGroup(SFilterGroup *group, uint32_t unitIdx) {
  if (group->unitNum >= group->unitSize) {
    group->unitSize += FILTER_DEFAULT_UNIT_SIZE;

    void *tmp = taosMemoryRealloc(group->unitIdxs, group->unitSize * sizeof(*group->unitIdxs));
    if (tmp == NULL) {
      return terrno;
    }
    group->unitIdxs = tmp;
  }

  group->unitIdxs[group->unitNum++] = unitIdx;

  return TSDB_CODE_SUCCESS;
}

static void filterFreeGroup(void *pItem) {
  if (pItem == NULL) {
    return;
  }

  SFilterGroup *p = (SFilterGroup *)pItem;
  taosMemoryFreeClear(p->unitIdxs);
  taosMemoryFreeClear(p->unitFlags);
}

int32_t fltAddGroupUnitFromNode(void *pContext, SFilterInfo *info, SNode *tree, SArray *group) {
  SFltBuildGroupCtx *ctx = (SFltBuildGroupCtx *)pContext;
  SOperatorNode     *node = (SOperatorNode *)tree;
  int32_t            ret = TSDB_CODE_SUCCESS;
  SFilterFieldId     left = {0}, right = {0};
  FLT_ERR_RET(filterAddFieldFromNode(info, node->pLeft, &left));
  uint8_t  type = FILTER_GET_COL_FIELD_TYPE(FILTER_GET_FIELD(info, left));
  int32_t  len = 0;
  uint32_t uidx = 0;
  int32_t  code = 0;

  if (node->opType == OP_TYPE_IN && (!IS_VAR_DATA_TYPE(type))) {
    if (type <= TSDB_DATA_TYPE_NULL || type >= TSDB_DATA_TYPE_MAX) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      FLT_ERR_RET(code);
    }
    SNodeListNode *listNode = (SNodeListNode *)node->pRight;

    SScalarParam out = {.columnData = taosMemoryCalloc(1, sizeof(SColumnInfoData))};
    if (out.columnData == NULL) {
      return terrno;
    }
    out.columnData->info.type = type;
    out.columnData->info.bytes = TMAX(tDataTypes[type].bytes, tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes);

    int32_t overflowCount = 0;
    SNode  *nodeItem = NULL;
    FOREACH(nodeItem, listNode->pNodeList) {
      SValueNode *valueNode = (SValueNode *)nodeItem;
      if (valueNode->node.resType.type != type) {
        int8_t overflow = 0;
        code = sclConvertValueToSclParam(valueNode, &out, &overflow);
        if (TSDB_CODE_SUCCESS != code) {
          //        fltError("convert from %d to %d failed", in.type, out.type);
          break;
        }

        if (overflow) {
          ++overflowCount;
          continue;
        }

        len = tDataTypes[type].bytes;

        code = filterAddField(info, NULL, (void **)&out.columnData->pData, FLD_TYPE_VALUE, &right, len, true, NULL);
        if (TSDB_CODE_SUCCESS != code) {
          break;
        }
        out.columnData->pData = NULL;
      } else {
        const void *value = nodesGetValueFromNode(valueNode);
        if (value == NULL) {
          code = TSDB_CODE_QRY_INVALID_INPUT;
          break;
        }
        len = tDataTypes[type].bytes;
        size_t dataBytes = TMAX(len, tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes);
        void *data = taosMemoryCalloc(1, dataBytes);
        if (NULL == data) {
          code = terrno;
          break;
        }
        (void)memcpy(data, value, len);
        code = filterAddField(info, NULL, (void **)&data, FLD_TYPE_VALUE, &right, len, true, NULL);
        if (TSDB_CODE_SUCCESS != code) {
          break;
        }
      }
      code = filterAddUnit(info, OP_TYPE_EQUAL, &left, &right, &uidx);
      if (TSDB_CODE_SUCCESS != code) {
        break;
      }
      SFilterGroup fgroup = {0};
      code = filterAddUnitToGroup(&fgroup, uidx);
      if (TSDB_CODE_SUCCESS != code) {
        filterFreeGroup((void *)&fgroup);
        break;
      }
      if (NULL == taosArrayPush(group, &fgroup)) {
        filterFreeGroup((void *)&fgroup);
        code = terrno;
        break;
      }
    }
    if (overflowCount == listNode->pNodeList->length) {
      ctx->ignore = true;
    }
    colDataDestroy(out.columnData);
    taosMemoryFree(out.columnData);
    FLT_ERR_RET(code);
  } else {
    FLT_ERR_RET(filterAddFieldFromNode(info, node->pRight, &right));

    FLT_ERR_RET(filterAddUnit(info, node->opType, &left, &right, &uidx));
    if (nodesIsMatchRegularOp(node)) {
      info->units[uidx].charsetCxt = node->charsetCxt;
    }
    SFilterGroup fgroup = {0};
    FLT_ERR_RET(filterAddUnitToGroup(&fgroup, uidx));

    if (NULL == taosArrayPush(group, &fgroup)) {
      FLT_ERR_RET(terrno);
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t filterAddUnitFromUnit(SFilterInfo *dst, SFilterInfo *src, SFilterUnit *u, uint32_t *uidx) {
  SFilterFieldId left, right, *pright = &right;
  uint8_t        type = FILTER_UNIT_DATA_TYPE(u);
  uint16_t       flag = 0;

  FLT_ERR_RET(filterAddField(dst, FILTER_UNIT_COL_DESC(src, u), NULL, FLD_TYPE_COLUMN, &left, 0, false, NULL));
  SFilterField *t = FILTER_UNIT_LEFT_FIELD(src, u);

  if (u->right.type == FLD_TYPE_VALUE) {
    void         *data = FILTER_UNIT_VAL_DATA(src, u);
    SFilterField *rField = FILTER_UNIT_RIGHT_FIELD(src, u);

    if (IS_VAR_DATA_TYPE(type)) {
      if (FILTER_UNIT_OPTR(u) == OP_TYPE_IN) {
        FLT_ERR_RET(filterAddField(dst, NULL, &data, FLD_TYPE_VALUE, &right, POINTER_BYTES, false, &rField->flag));

        t = FILTER_GET_FIELD(dst, right);
        FILTER_SET_FLAG(t->flag, FLD_DATA_IS_HASH);
      } else {
        int32_t dataLen = IS_STR_DATA_BLOB(type) ? blobDataTLen(data) : varDataTLen(data);
        FLT_ERR_RET(filterAddField(dst, NULL, &data, FLD_TYPE_VALUE, &right, dataLen, false, &rField->flag));
      }
    } else {
      FLT_ERR_RET(
          filterAddField(dst, NULL, &data, FLD_TYPE_VALUE, &right, tDataTypes[type].bytes, false, &rField->flag));
    }
  } else {
    pright = NULL;
  }

  FLT_ERR_RET(filterAddUnit(dst, FILTER_UNIT_OPTR(u), &left, pright, uidx));
  dst->units[*uidx].charsetCxt = u->charsetCxt;
  return TSDB_CODE_SUCCESS;
}

int32_t filterAddUnitRight(SFilterInfo *info, uint8_t optr, SFilterFieldId *right, uint32_t uidx) {
  SFilterUnit *u = &info->units[uidx];
  u->compare.optr2 = optr;
  u->right2 = *right;

  return TSDB_CODE_SUCCESS;
}

int32_t filterAddGroupUnitFromCtx(SFilterInfo *dst, SFilterInfo *src, SFilterRangeCtx *ctx, uint32_t cidx,
                                  SFilterGroup *g, int32_t optr, SArray *res) {
  SFilterFieldId left, right, right2;
  uint32_t       uidx = 0;

  SFilterField *col = FILTER_GET_COL_FIELD(src, cidx);

  FLT_ERR_RET(filterAddColFieldFromField(dst, col, &left));

  int32_t type = FILTER_GET_COL_FIELD_TYPE(FILTER_GET_FIELD(dst, left));

  if (optr == LOGIC_COND_TYPE_AND) {
    if (ctx->isnull) {
      if (ctx->notnull || ctx->isrange) {
        fltError("filterAddGroupUnitFromCtx get invalid ctx : isnull %d, notnull %d, isrange %d", ctx->isnull,
                 ctx->notnull, ctx->isrange);
        FLT_ERR_RET(TSDB_CODE_QRY_FILTER_RANGE_ERROR);
      }
      FLT_ERR_RET(filterAddUnit(dst, OP_TYPE_IS_NULL, &left, NULL, &uidx));
      FLT_ERR_RET(filterAddUnitToGroup(g, uidx));
      return TSDB_CODE_SUCCESS;
    }

    if (ctx->notnull) {
      if (ctx->isnull || ctx->isrange) {
        fltError("filterAddGroupUnitFromCtx get invalid ctx : isnull %d, notnull %d, isrange %d", ctx->isnull,
                 ctx->notnull, ctx->isrange);
        FLT_ERR_RET(TSDB_CODE_QRY_FILTER_RANGE_ERROR);
      }
      FLT_ERR_RET(filterAddUnit(dst, OP_TYPE_IS_NOT_NULL, &left, NULL, &uidx));
      FLT_ERR_RET(filterAddUnitToGroup(g, uidx));
      return TSDB_CODE_SUCCESS;
    }

    if (!ctx->isrange) {
      if (!ctx->isnull && !ctx->notnull) {
        fltError("filterAddGroupUnitFromCtx get invalid ctx : isnull %d, notnull %d, isrange %d", ctx->isnull,
                 ctx->notnull, ctx->isrange);
        FLT_ERR_RET(TSDB_CODE_QRY_FILTER_RANGE_ERROR);
      }
      return TSDB_CODE_SUCCESS;
    }

    if (!ctx->rs || ctx->rs->next != NULL) {
      fltError("filterAddGroupUnitFromCtx get invalid range node with rs:%p", ctx->rs);
      FLT_ERR_RET(TSDB_CODE_QRY_FILTER_RANGE_ERROR);
    }

    SFilterRange *ra = &ctx->rs->ra;

    if (((FILTER_GET_FLAG(ra->sflag, RANGE_FLG_NULL)) && (FILTER_GET_FLAG(ra->eflag, RANGE_FLG_NULL)))) {
      fltError("filterAddGroupUnitFromCtx get invalid range with sflag:%d, eflag:%d",
               FILTER_GET_FLAG(ra->sflag, RANGE_FLG_NULL), FILTER_GET_FLAG(ra->eflag, RANGE_FLG_NULL));
      FLT_ERR_RET(TSDB_CODE_QRY_FILTER_RANGE_ERROR);
    }

    if ((!FILTER_GET_FLAG(ra->sflag, RANGE_FLG_NULL)) && (!FILTER_GET_FLAG(ra->eflag, RANGE_FLG_NULL))) {
      __compar_fn_t func = getComparFunc(type, 0);
      if (func == NULL) {
        FLT_ERR_RET(terrno);
      }
      if (func(&ra->s, &ra->e) == 0) {
        void *data = taosMemoryMalloc(sizeof(int64_t));
        if (data == NULL) {
          FLT_ERR_RET(terrno);
        }
        SIMPLE_COPY_VALUES(data, &ra->s);
        FLT_ERR_RET(filterAddField(dst, NULL, &data, FLD_TYPE_VALUE, &right, tDataTypes[type].bytes, true, NULL));
        FLT_ERR_RET(filterAddUnit(dst, OP_TYPE_EQUAL, &left, &right, &uidx));
        FLT_ERR_RET(filterAddUnitToGroup(g, uidx));
        return TSDB_CODE_SUCCESS;
      } else {
        void *data = taosMemoryMalloc(sizeof(int64_t));
        if (data == NULL) {
          FLT_ERR_RET(terrno);
        }
        SIMPLE_COPY_VALUES(data, &ra->s);
        FLT_ERR_RET(filterAddField(dst, NULL, &data, FLD_TYPE_VALUE, &right, tDataTypes[type].bytes, true, NULL));
        void *data2 = taosMemoryMalloc(sizeof(int64_t));
        if (data2 == NULL) {
          FLT_ERR_RET(terrno);
        }
        SIMPLE_COPY_VALUES(data2, &ra->e);
        FLT_ERR_RET(filterAddField(dst, NULL, &data2, FLD_TYPE_VALUE, &right2, tDataTypes[type].bytes, true, NULL));

        FLT_ERR_RET(filterAddUnitImpl(
            dst, FILTER_GET_FLAG(ra->sflag, RANGE_FLG_EXCLUDE) ? OP_TYPE_GREATER_THAN : OP_TYPE_GREATER_EQUAL, &left,
            &right, FILTER_GET_FLAG(ra->eflag, RANGE_FLG_EXCLUDE) ? OP_TYPE_LOWER_THAN : OP_TYPE_LOWER_EQUAL, &right2,
            &uidx));
        FLT_ERR_RET(filterAddUnitToGroup(g, uidx));
        return TSDB_CODE_SUCCESS;
      }
    }

    if (!FILTER_GET_FLAG(ra->sflag, RANGE_FLG_NULL)) {
      void *data = taosMemoryMalloc(sizeof(int64_t));
      if (data == NULL) {
        FLT_ERR_RET(terrno);
      }
      SIMPLE_COPY_VALUES(data, &ra->s);
      FLT_ERR_RET(filterAddField(dst, NULL, &data, FLD_TYPE_VALUE, &right, tDataTypes[type].bytes, true, NULL));
      FLT_ERR_RET(filterAddUnit(
          dst, FILTER_GET_FLAG(ra->sflag, RANGE_FLG_EXCLUDE) ? OP_TYPE_GREATER_THAN : OP_TYPE_GREATER_EQUAL, &left,
          &right, &uidx));
      FLT_ERR_RET(filterAddUnitToGroup(g, uidx));
    }

    if (!FILTER_GET_FLAG(ra->eflag, RANGE_FLG_NULL)) {
      void *data = taosMemoryMalloc(sizeof(int64_t));
      if (data == NULL) {
        FLT_ERR_RET(terrno);
      }
      SIMPLE_COPY_VALUES(data, &ra->e);
      FLT_ERR_RET(filterAddField(dst, NULL, &data, FLD_TYPE_VALUE, &right, tDataTypes[type].bytes, true, NULL));
      FLT_ERR_RET(
          filterAddUnit(dst, FILTER_GET_FLAG(ra->eflag, RANGE_FLG_EXCLUDE) ? OP_TYPE_LOWER_THAN : OP_TYPE_LOWER_EQUAL,
                        &left, &right, &uidx));
      FLT_ERR_RET(filterAddUnitToGroup(g, uidx));
    }

    return TSDB_CODE_SUCCESS;
  }

  // OR PROCESS

  SFilterGroup ng = {0};
  g = &ng;

  if (!ctx->isnull && !ctx->notnull && !ctx->isrange) {
    fltError("filterAddGroupUnitFromCtx get invalid ctx : isnull %d, notnull %d, isrange %d", ctx->isnull, ctx->notnull,
             ctx->isrange);
    FLT_ERR_RET(TSDB_CODE_APP_ERROR);
  }

  if (ctx->isnull) {
    FLT_ERR_RET(filterAddUnit(dst, OP_TYPE_IS_NULL, &left, NULL, &uidx));
    FLT_ERR_RET(filterAddUnitToGroup(g, uidx));
    if (NULL == taosArrayPush(res, g)) {
      FLT_ERR_RET(terrno);
    }
  }

  if (ctx->notnull) {
    if (ctx->isrange) {
      fltError("filterAddGroupUnitFromCtx get invalid ctx : isnull %d, notnull %d, isrange %d", ctx->isnull,
               ctx->notnull, ctx->isrange);
      FLT_ERR_RET(TSDB_CODE_QRY_FILTER_RANGE_ERROR);
    }
    (void)memset(g, 0, sizeof(*g));

    FLT_ERR_RET(filterAddUnit(dst, OP_TYPE_IS_NOT_NULL, &left, NULL, &uidx));
    FLT_ERR_RET(filterAddUnitToGroup(g, uidx));
    if (NULL == taosArrayPush(res, g)) {
      FLT_ERR_RET(terrno);
    }
  }

  if (!ctx->isrange) {
    if (!ctx->isnull && !ctx->notnull) {
      fltError("filterAddGroupUnitFromCtx get invalid ctx : isnull %d, notnull %d, isrange %d", ctx->isnull,
               ctx->notnull, ctx->isrange);
      FLT_ERR_RET(TSDB_CODE_QRY_FILTER_RANGE_ERROR);
    }
    g->unitNum = 0;
    return TSDB_CODE_SUCCESS;
  }

  SFilterRangeNode *r = ctx->rs;

  while (r) {
    (void)memset(g, 0, sizeof(*g));

    if ((!FILTER_GET_FLAG(r->ra.sflag, RANGE_FLG_NULL)) && (!FILTER_GET_FLAG(r->ra.eflag, RANGE_FLG_NULL))) {
      __compar_fn_t func = getComparFunc(type, 0);
      if (func == NULL) {
        FLT_ERR_RET(terrno);
      }
      if (func(&r->ra.s, &r->ra.e) == 0) {
        void *data = taosMemoryMalloc(sizeof(int64_t));
        if (data == NULL) {
          FLT_ERR_RET(terrno);
        }
        SIMPLE_COPY_VALUES(data, &r->ra.s);
        FLT_ERR_RET(filterAddField(dst, NULL, &data, FLD_TYPE_VALUE, &right, tDataTypes[type].bytes, true, NULL));
        FLT_ERR_RET(filterAddUnit(dst, OP_TYPE_EQUAL, &left, &right, &uidx));
        FLT_ERR_RET(filterAddUnitToGroup(g, uidx));
      } else {
        void *data = taosMemoryMalloc(sizeof(int64_t));
        if (data == NULL) {
          FLT_ERR_RET(terrno);
        }
        SIMPLE_COPY_VALUES(data, &r->ra.s);
        FLT_ERR_RET(filterAddField(dst, NULL, &data, FLD_TYPE_VALUE, &right, tDataTypes[type].bytes, true, NULL));
        void *data2 = taosMemoryMalloc(sizeof(int64_t));
        if (data2 == NULL) {
          FLT_ERR_RET(terrno);
        }
        SIMPLE_COPY_VALUES(data2, &r->ra.e);
        FLT_ERR_RET(filterAddField(dst, NULL, &data2, FLD_TYPE_VALUE, &right2, tDataTypes[type].bytes, true, NULL));

        FLT_ERR_RET(filterAddUnitImpl(
            dst, FILTER_GET_FLAG(r->ra.sflag, RANGE_FLG_EXCLUDE) ? OP_TYPE_GREATER_THAN : OP_TYPE_GREATER_EQUAL, &left,
            &right, FILTER_GET_FLAG(r->ra.eflag, RANGE_FLG_EXCLUDE) ? OP_TYPE_LOWER_THAN : OP_TYPE_LOWER_EQUAL, &right2,
            &uidx));
        FLT_ERR_RET(filterAddUnitToGroup(g, uidx));
      }

      if (NULL == taosArrayPush(res, g)) {
        FLT_ERR_RET(terrno);
      }

      r = r->next;

      continue;
    }

    if (!FILTER_GET_FLAG(r->ra.sflag, RANGE_FLG_NULL)) {
      void *data = taosMemoryMalloc(sizeof(int64_t));
      if (data == NULL) {
        FLT_ERR_RET(terrno);
      }
      SIMPLE_COPY_VALUES(data, &r->ra.s);
      FLT_ERR_RET(filterAddField(dst, NULL, &data, FLD_TYPE_VALUE, &right, tDataTypes[type].bytes, true, NULL));
      FLT_ERR_RET(filterAddUnit(
          dst, FILTER_GET_FLAG(r->ra.sflag, RANGE_FLG_EXCLUDE) ? OP_TYPE_GREATER_THAN : OP_TYPE_GREATER_EQUAL, &left,
          &right, &uidx));
      FLT_ERR_RET(filterAddUnitToGroup(g, uidx));
    }

    if (!FILTER_GET_FLAG(r->ra.eflag, RANGE_FLG_NULL)) {
      void *data = taosMemoryMalloc(sizeof(int64_t));
      if (data == NULL) {
        FLT_ERR_RET(terrno);
      }
      SIMPLE_COPY_VALUES(data, &r->ra.e);
      FLT_ERR_RET(filterAddField(dst, NULL, &data, FLD_TYPE_VALUE, &right, tDataTypes[type].bytes, true, NULL));
      FLT_ERR_RET(
          filterAddUnit(dst, FILTER_GET_FLAG(r->ra.eflag, RANGE_FLG_EXCLUDE) ? OP_TYPE_LOWER_THAN : OP_TYPE_LOWER_EQUAL,
                        &left, &right, &uidx));
      FLT_ERR_RET(filterAddUnitToGroup(g, uidx));
    }

    if (g->unitNum <= 0) {
      fltError("filterAddGroupUnitFromCtx get invalid filter group unit num %d", g->unitNum);
      FLT_ERR_RET(TSDB_CODE_QRY_FILTER_RANGE_ERROR);
    }

    if (NULL == taosArrayPush(res, g)) {
      FLT_ERR_RET(terrno);
    }

    r = r->next;
  }

  g->unitNum = 0;

  return TSDB_CODE_SUCCESS;
}

EDealRes fltTreeToGroup(SNode *pNode, void *pContext) {
  int32_t            code = TSDB_CODE_SUCCESS;
  SArray            *preGroup = NULL;
  SArray            *newGroup = NULL;
  SArray            *resGroup = NULL;
  ENodeType          nType = nodeType(pNode);
  SFltBuildGroupCtx *ctx = (SFltBuildGroupCtx *)pContext;

  if (QUERY_NODE_LOGIC_CONDITION == nodeType(pNode)) {
    SLogicConditionNode *node = (SLogicConditionNode *)pNode;
    if (LOGIC_COND_TYPE_AND == node->condType) {
      SListCell *cell = node->pParameterList->pHead;
      for (int32_t i = 0; i < node->pParameterList->length; ++i) {
        newGroup = taosArrayInit(4, sizeof(SFilterGroup));
        if (NULL == newGroup) {
          FLT_ERR_RET(terrno);
        }
        resGroup = taosArrayInit(4, sizeof(SFilterGroup));
        if (NULL == resGroup) {
          FLT_ERR_RET(terrno);
        }

        SFltBuildGroupCtx tctx = {.info = ctx->info, .group = newGroup, .ignore = false};
        nodesWalkExpr(cell->pNode, fltTreeToGroup, (void *)&tctx);
        FLT_ERR_JRET(tctx.code);
        if (tctx.ignore) {
          ctx->ignore = true;
          taosArrayDestroyEx(newGroup, filterFreeGroup);
          newGroup = NULL;
          taosArrayDestroyEx(resGroup, filterFreeGroup);
          resGroup = NULL;
          break;
        }
        FLT_ERR_JRET(filterDetachCnfGroups(resGroup, preGroup, newGroup));

        taosArrayDestroyEx(newGroup, filterFreeGroup);
        newGroup = NULL;
        taosArrayDestroyEx(preGroup, filterFreeGroup);

        preGroup = resGroup;
        resGroup = NULL;

        cell = cell->pNext;
      }
      if (!ctx->ignore) {
        if (NULL == taosArrayAddAll(ctx->group, preGroup)) {
          FLT_ERR_JRET(terrno);
        }
      }

      taosArrayDestroy(preGroup);

      return DEAL_RES_IGNORE_CHILD;
    }

    if (LOGIC_COND_TYPE_OR == node->condType) {
      SListCell *cell = node->pParameterList->pHead;
      for (int32_t i = 0; i < node->pParameterList->length; ++i) {
        nodesWalkExpr(cell->pNode, fltTreeToGroup, (void *)pContext);
        if (ctx->ignore) {
          ctx->ignore = false;
        }
        FLT_ERR_JRET(ctx->code);

        cell = cell->pNext;
      }

      return DEAL_RES_IGNORE_CHILD;
    }

    fltError("invalid condition type, type:%d", node->condType);

    FLT_ERR_JRET(TSDB_CODE_APP_ERROR);
  }

  if (QUERY_NODE_OPERATOR == nType) {
    FLT_ERR_JRET(fltAddGroupUnitFromNode(ctx, ctx->info, pNode, ctx->group));

    return DEAL_RES_IGNORE_CHILD;
  }

  if (QUERY_NODE_VALUE == nType && ((SValueNode *)pNode)->node.resType.type == TSDB_DATA_TYPE_BOOL) {
    if (((SValueNode *)pNode)->datum.b) {
      FILTER_SET_FLAG(ctx->info->status, FI_STATUS_ALL);
    } else {
      FILTER_SET_FLAG(ctx->info->status, FI_STATUS_EMPTY);
    }
    return DEAL_RES_END;
  }

  fltError("invalid node type for filter, type:%d", nodeType(pNode));

  code = TSDB_CODE_QRY_INVALID_INPUT;

_return:

  taosArrayDestroyEx(newGroup, filterFreeGroup);
  taosArrayDestroyEx(preGroup, filterFreeGroup);
  taosArrayDestroyEx(resGroup, filterFreeGroup);

  ctx->code = code;

  return DEAL_RES_ERROR;
}

int32_t fltConverToStr(char *str, int32_t strMaxLen, int type, void *buf, int32_t bufSize, int32_t *len) {
  int32_t n = 0;

  switch (type) {
    case TSDB_DATA_TYPE_NULL:
      n = snprintf(str, strMaxLen, "null");
      break;

    case TSDB_DATA_TYPE_BOOL:
      n = snprintf(str, strMaxLen, (*(int8_t *)buf) ? "true" : "false");
      break;

    case TSDB_DATA_TYPE_TINYINT:
      n = snprintf(str, strMaxLen, "%d", *(int8_t *)buf);
      break;

    case TSDB_DATA_TYPE_SMALLINT:
      n = snprintf(str, strMaxLen, "%d", *(int16_t *)buf);
      break;

    case TSDB_DATA_TYPE_INT:
      n = snprintf(str, strMaxLen, "%d", *(int32_t *)buf);
      break;

    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
      n = snprintf(str, strMaxLen, "%" PRId64, *(int64_t *)buf);
      break;

    case TSDB_DATA_TYPE_FLOAT:
      n = snprintf(str, strMaxLen, "%e", GET_FLOAT_VAL(buf));
      break;

    case TSDB_DATA_TYPE_DOUBLE:
      n = snprintf(str, strMaxLen, "%e", GET_DOUBLE_VAL(buf));
      break;

    case TSDB_DATA_TYPE_BINARY:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_GEOMETRY:
    case TSDB_DATA_TYPE_BLOB:
      if (bufSize < 0) {
        //        tscError("invalid buf size");
        return TSDB_CODE_TSC_INVALID_VALUE;
      }

      *str = '"';
      (void)memcpy(str + 1, buf, bufSize);
      *(str + bufSize + 1) = '"';
      n = bufSize + 2;
      break;

    case TSDB_DATA_TYPE_UTINYINT:
      n = snprintf(str, strMaxLen, "%d", *(uint8_t *)buf);
      break;

    case TSDB_DATA_TYPE_USMALLINT:
      n = snprintf(str, strMaxLen, "%d", *(uint16_t *)buf);
      break;

    case TSDB_DATA_TYPE_UINT:
      n = snprintf(str, strMaxLen, "%u", *(uint32_t *)buf);
      break;

    case TSDB_DATA_TYPE_UBIGINT:
      n = snprintf(str, strMaxLen, "%" PRIu64, *(uint64_t *)buf);
      break;
      
    default:
      //      tscError("unsupported type:%d", type);
      return TSDB_CODE_TSC_INVALID_VALUE;
  }

  *len = n;

  return TSDB_CODE_SUCCESS;
}

int32_t filterDumpInfoToString(SFilterInfo *info, const char *msg, int32_t options) {
  if (qDebugFlag & DEBUG_DEBUG) {
    if (info == NULL) {
      fltDebug("%s - FilterInfo: EMPTY", msg);
      return TSDB_CODE_SUCCESS;
    }

    if (options == 0) {
      qDebug("%s - FilterInfo:", msg);
      qDebug("COLUMN Field Num:%u", info->fields[FLD_TYPE_COLUMN].num);
      for (uint32_t i = 0; i < info->fields[FLD_TYPE_COLUMN].num; ++i) {
        SFilterField *field = &info->fields[FLD_TYPE_COLUMN].fields[i];
        SColumnNode  *refNode = (SColumnNode *)field->desc;
        qDebug("COL%d => [%" PRId64 "][%d]", i, refNode->dataBlockId, refNode->slotId);
      }

      qDebug("VALUE Field Num:%u", info->fields[FLD_TYPE_VALUE].num);
      for (uint32_t i = 0; i < info->fields[FLD_TYPE_VALUE].num; ++i) {
        SFilterField *field = &info->fields[FLD_TYPE_VALUE].fields[i];
        if (field->desc) {
          if (QUERY_NODE_VALUE != nodeType(field->desc)) {
            qDebug("VAL%d => [type:not value node][val:NIL]", i);  // TODO
            continue;
          }

          SValueNode *var = (SValueNode *)field->desc;
          SDataType  *dType = &var->node.resType;
          qDebug("VAL%d => [type:%d][val:%" PRIx64 "]", i, dType->type, var->datum.i);  // TODO
        } else if (field->data) {
          qDebug("VAL%d => [type:NIL][val:NIL]", i);  // TODO
        }
      }

      qDebug("UNIT  Num:%u", info->unitNum);
      for (uint32_t i = 0; i < info->unitNum; ++i) {
        SFilterUnit *unit = &info->units[i];
        int32_t      type = FILTER_UNIT_DATA_TYPE(unit);
        int32_t      len = 0;
        int32_t      tlen = 0;
        char         str[512] = {0};

        SFilterField *left = FILTER_UNIT_LEFT_FIELD(info, unit);
        SColumnNode  *refNode = (SColumnNode *)left->desc;
        if (unit->compare.optr <= OP_TYPE_JSON_CONTAINS) {
          len += tsnprintf(str, sizeof(str), "UNIT[%d] => [%" PRId64 "][%d]  %s  [", i, refNode->dataBlockId, refNode->slotId,
                           operatorTypeStr(unit->compare.optr));
        }

        if (unit->right.type == FLD_TYPE_VALUE && FILTER_UNIT_OPTR(unit) != OP_TYPE_IN) {
          SFilterField *right = FILTER_UNIT_RIGHT_FIELD(info, unit);
          char         *data = right->data;
          if (IS_VAR_DATA_TYPE(type)) {
            if (IS_STR_DATA_BLOB(type)) {
              tlen = blobDataLen(data);
              data += BLOBSTR_HEADER_SIZE;
            } else {
              tlen = varDataLen(data);
              data += VARSTR_HEADER_SIZE;
            }
          }
          if (data) {
            FLT_ERR_RET(fltConverToStr(str + len, sizeof(str) - len, type, data, tlen > 32 ? 32 : tlen, &tlen));
            len += tlen;
          }
        } else {
          (void)strncat(str, "NULL", sizeof(str) - len - 1);
          len += 4;
        }
        (void)strncat(str, "]", sizeof(str) - len - 1);
        len += 1;

        if (unit->compare.optr2) {
          (void)strncat(str, " && ", sizeof(str) - len - 1);
          len += 4;
          if (unit->compare.optr2 <= OP_TYPE_JSON_CONTAINS) {
            len += tsnprintf(str + len, sizeof(str) - len, "[%" PRId64 "][%d]  %s  [", refNode->dataBlockId, refNode->slotId,
                             operatorTypeStr(unit->compare.optr2));
          }

          if (unit->right2.type == FLD_TYPE_VALUE && FILTER_UNIT_OPTR(unit) != OP_TYPE_IN) {
            SFilterField *right = FILTER_UNIT_RIGHT2_FIELD(info, unit);
            char         *data = right->data;
            if (IS_VAR_DATA_TYPE(type)) {
              if (IS_STR_DATA_BLOB(type)) {
                tlen = blobDataLen(data);
                data += BLOBSTR_HEADER_SIZE;

              } else {
                tlen = varDataLen(data);
                data += VARSTR_HEADER_SIZE;
              }
            }
            FLT_ERR_RET(fltConverToStr(str + len, sizeof(str) - len, type, data, tlen > 32 ? 32 : tlen, &tlen));
            len += tlen;
          } else {
            (void)strncat(str, "NULL", sizeof(str) - len - 1);
            len += 4;
          }
          (void)strncat(str, "]", sizeof(str) - len - 1);
          len += 1;
        }

        qDebug("%s", str);  // TODO
      }

      qDebug("GROUP Num:%u", info->groupNum);
      uint32_t maxDbgGrpNum = TMIN(info->groupNum, 1000);
      for (uint32_t i = 0; i < maxDbgGrpNum; ++i) {
        SFilterGroup *group = &info->groups[i];
        qDebug("Group%d : unit num[%u]", i, group->unitNum);

        for (uint32_t u = 0; u < group->unitNum; ++u) {
          qDebug("unit id:%u", group->unitIdxs[u]);
        }
      }

      return TSDB_CODE_SUCCESS;
    }

    if (options == 1) {
      qDebug("%s - RANGE info:", msg);

      qDebug("RANGE Num:%u", info->colRangeNum);
      for (uint32_t i = 0; i < info->colRangeNum; ++i) {
        SFilterRangeCtx *ctx = info->colRange[i];
        qDebug("Column ID[%d] RANGE: isnull[%d],notnull[%d],range[%d]", ctx->colId, ctx->isnull, ctx->notnull,
               ctx->isrange);
        if (ctx->isrange) {
          SFilterRangeNode *r = ctx->rs;
          int32_t           tlen = 0;
          while (r) {
            char    str[256] = {0};
            int32_t len = 0;
            if (FILTER_GET_FLAG(r->ra.sflag, RANGE_FLG_NULL)) {
              (void)strncat(str, "(NULL)", sizeof(str) - len - 1);
              len += 6;
            } else {
              FILTER_GET_FLAG(r->ra.sflag, RANGE_FLG_EXCLUDE) ? (void)strncat(str, "(", sizeof(str) - len - 1)
                                                              : (void)strncat(str, "[", sizeof(str) - len - 1);
              len += 1;
              FLT_ERR_RET(
                  fltConverToStr(str + len, sizeof(str) - len, ctx->type, &r->ra.s, tlen > 32 ? 32 : tlen, &tlen));
              len += tlen;
              FILTER_GET_FLAG(r->ra.sflag, RANGE_FLG_EXCLUDE) ? (void)strncat(str, ")", sizeof(str) - len - 1)
                                                              : (void)strncat(str, "]", sizeof(str) - len - 1);
              len += 1;
            }
            (void)strncat(str, " - ", sizeof(str) - len - 1);
            len += 3;
            if (FILTER_GET_FLAG(r->ra.eflag, RANGE_FLG_NULL)) {
              (void)strncat(str, "(NULL)", sizeof(str) - len - 1);
              len += 6;
            } else {
              FILTER_GET_FLAG(r->ra.eflag, RANGE_FLG_EXCLUDE) ? (void)strncat(str, "(", sizeof(str) - len - 1)
                                                              : (void)strncat(str, "[", sizeof(str) - len - 1);
              len += 1;
              FLT_ERR_RET(
                  fltConverToStr(str + len, sizeof(str) - len, ctx->type, &r->ra.e, tlen > 32 ? 32 : tlen, &tlen));
              len += tlen;
              FILTER_GET_FLAG(r->ra.eflag, RANGE_FLG_EXCLUDE) ? (void)strncat(str, ")", sizeof(str) - len - 1)
                                                              : (void)strncat(str, "]", sizeof(str) - len - 1);
              len += 1;
            }
            qDebug("range: %s", str);

            r = r->next;
          }
        }
      }

      return TSDB_CODE_SUCCESS;
    }

    qDebug("%s - Block Filter info:", msg);

    if (FILTER_GET_FLAG(info->blkFlag, FI_STATUS_BLK_ALL)) {
      qDebug("Flag:%s", "ALL");
      return TSDB_CODE_SUCCESS;
    } else if (FILTER_GET_FLAG(info->blkFlag, FI_STATUS_BLK_EMPTY)) {
      qDebug("Flag:%s", "EMPTY");
      return TSDB_CODE_SUCCESS;
    } else if (FILTER_GET_FLAG(info->blkFlag, FI_STATUS_BLK_ACTIVE)) {
      qDebug("Flag:%s", "ACTIVE");
    }

    qDebug("GroupNum:%d", info->blkGroupNum);
    uint32_t *unitIdx = info->blkUnits;
    for (uint32_t i = 0; i < info->blkGroupNum; ++i) {
      qDebug("Group[%d] UnitNum: %d:", i, *unitIdx);
      uint32_t unitNum = *(unitIdx++);
      for (uint32_t m = 0; m < unitNum; ++m) {
        qDebug("uidx[%d]", *(unitIdx++));
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

void filterFreeColInfo(void *data) {
  SFilterColInfo *info = (SFilterColInfo *)data;

  if (info->info == NULL) {
    return;
  }

  if (info->type == RANGE_TYPE_VAR_HASH) {
    // TODO
  } else if (info->type == RANGE_TYPE_MR_CTX) {
    (void)filterFreeRangeCtx(info->info);  // No need to handle the return value.
  } else if (info->type == RANGE_TYPE_UNIT) {
    taosArrayDestroy((SArray *)info->info);
  }

  // NO NEED TO FREE UNIT

  info->type = 0;
  info->info = NULL;
}

void filterFreeColCtx(void *data) {
  SFilterColCtx *ctx = (SFilterColCtx *)data;

  if (ctx->ctx) {
    (void)filterFreeRangeCtx(ctx->ctx);  // No need to handle the return value.
  }
}

void filterFreeGroupCtx(SFilterGroupCtx *gRes) {
  if (gRes == NULL) {
    return;
  }

  taosMemoryFreeClear(gRes->colIdx);

  int16_t i = 0, j = 0;

  while (i < gRes->colNum) {
    if (gRes->colInfo[j].info) {
      filterFreeColInfo(&gRes->colInfo[j]);
      ++i;
    }

    ++j;
  }

  taosMemoryFreeClear(gRes->colInfo);
  taosMemoryFreeClear(gRes);
}

void filterFreeField(SFilterField *field, int32_t type) {
  if (field == NULL) {
    return;
  }

  if (!FILTER_GET_FLAG(field->flag, FLD_DATA_NO_FREE)) {
    if (FILTER_GET_FLAG(field->flag, FLD_DATA_IS_HASH)) {
      taosHashCleanup(field->data);
    } else {
      taosMemoryFreeClear(field->data);
    }
  }
}

void filterFreePCtx(SFilterPCtx *pctx) {
  taosHashCleanup(pctx->valHash);
  taosHashCleanup(pctx->inHash);
  taosHashCleanup(pctx->unitHash);
}

static void fltFreeBlkNotNullGroup(void *data) {
  SFltBlkNotNullGroup *pGroup = (SFltBlkNotNullGroup *)data;
  if (NULL == pGroup) {
    return;
  }

  taosArrayDestroy(pGroup->pItems);
  pGroup->pItems = NULL;
}

void filterFreeInfo(SFilterInfo *info) {
  if (info == NULL) {
    return;
  }

  for (int32_t i = 0; i < taosArrayGetSize(info->sclCtx.fltSclRange); ++i) {
    SFltSclColumnRange *colRange = taosArrayGet(info->sclCtx.fltSclRange, i);
    nodesDestroyNode((SNode *)colRange->colNode);
    taosArrayDestroy(colRange->points);
  }
  taosArrayDestroy(info->sclCtx.fltSclRange);
  fltSclFreeRangeExpr(info->sclCtx.remoteRange);
  fltSclFreeRangeExpr(info->sclCtx.orRangeExpr);
  info->sclCtx.orRangeExpr = NULL;

  if (info->cunits != NULL) {
    for (uint32_t i = 0; i < info->unitNum; ++i) {
      if (info->cunits[i].regexMatcher != NULL) {
        taosRegexMatcherRelease((SRegexMatcher *)info->cunits[i].regexMatcher);
      }
    }
  }
  taosMemoryFreeClear(info->cunits);
  taosMemoryFreeClear(info->blkUnitRes);
  taosMemoryFreeClear(info->blkUnits);

  for (int32_t i = 0; i < FLD_TYPE_MAX; ++i) {
    for (uint32_t f = 0; f < info->fields[i].num; ++f) {
      filterFreeField(&info->fields[i].fields[f], i);
    }

    taosMemoryFreeClear(info->fields[i].fields);
  }

  for (uint32_t i = 0; i < info->groupNum; ++i) {
    filterFreeGroup(&info->groups[i]);
  }

  taosMemoryFreeClear(info->groups);

  taosMemoryFreeClear(info->units);

  taosMemoryFreeClear(info->unitRes);

  taosMemoryFreeClear(info->unitFlags);

  for (uint32_t i = 0; i < info->colRangeNum; ++i) {
    (void)filterFreeRangeCtx(info->colRange[i]);  // No need to handle the return value.
  }

  taosMemoryFreeClear(info->colRange);
  taosArrayDestroyEx(info->pBlkOrNotNullGroups, fltFreeBlkNotNullGroup);
  info->pBlkOrNotNullGroups = NULL;

  filterFreePCtx(&info->pctx);

  if (!FILTER_GET_FLAG(info->status, FI_STATUS_CLONED)) {
    taosMemoryFreeClear(info);
  }
}

bool filterIsScalarMode(const SFilterInfo *info) {
  return info != NULL && info->scalarMode;
}

int32_t filterHandleValueExtInfo(SFilterUnit *unit, char extInfo) {
  if (extInfo == 0) {
    fltError("filterHandleValueExtInfo get invalid extInfo : %d", extInfo);
    return TSDB_CODE_APP_ERROR;
  }

  uint8_t optr = FILTER_UNIT_OPTR(unit);
  switch (optr) {
    case OP_TYPE_GREATER_THAN:
    case OP_TYPE_GREATER_EQUAL:
      unit->compare.optr = (extInfo > 0) ? FILTER_DUMMY_EMPTY_OPTR : OP_TYPE_IS_NOT_NULL;
      break;
    case OP_TYPE_LOWER_THAN:
    case OP_TYPE_LOWER_EQUAL:
      unit->compare.optr = (extInfo > 0) ? OP_TYPE_IS_NOT_NULL : FILTER_DUMMY_EMPTY_OPTR;
      break;
    case OP_TYPE_EQUAL:
      unit->compare.optr = FILTER_DUMMY_EMPTY_OPTR;
      break;
    default:
      fltError("unsupported operator type");
      return TSDB_CODE_APP_ERROR;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t fltInitValFieldData(SFilterInfo *info) {
  for (uint32_t i = 0; i < info->unitNum; ++i) {
    SFilterUnit *unit = &info->units[i];
    if (unit->right.type != FLD_TYPE_VALUE) {
      if (unit->compare.optr != FILTER_DUMMY_EMPTY_OPTR && scalarGetOperatorParamNum(unit->compare.optr) != 1) {
        fltError("filterInitValFieldData get invalid operator param num : %d and invalid compare optr %d",
                 scalarGetOperatorParamNum(unit->compare.optr), unit->compare.optr);
        return TSDB_CODE_APP_ERROR;
      }
      continue;
    }

    SFilterField *right = FILTER_UNIT_RIGHT_FIELD(info, unit);

    if (!FILTER_GET_FLAG(right->flag, FLD_TYPE_VALUE)) {
      fltError("filterInitValFieldData get invalid field flag : %d", right->flag);
      return TSDB_CODE_APP_ERROR;
    }

    uint32_t      type = FILTER_UNIT_DATA_TYPE(unit);
    if (type <= TSDB_DATA_TYPE_NULL || type >= TSDB_DATA_TYPE_MAX) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    int8_t        precision = FILTER_UNIT_DATA_PRECISION(unit);
    SFilterField *fi = right;

    if (fi->desc == NULL) {
      if (!fi->data) {
        fltError("filterInitValFieldData get invalid field data : NULL");
        return TSDB_CODE_APP_ERROR;
      }
      continue;
    }

    if (unit->compare.optr == OP_TYPE_IN) {
      // QUERY_NODE_NODE_LIST
      // Materialize the set during filter initialization. In particular, an
      // NCHAR column's VARCHAR literals are converted here once per literal,
      // never once per input row.
      FLT_ERR_RET(scalarGenerateSetFromList((void **)&fi->data, fi->desc, type, 0, 0));
      if (fi->data == NULL) {
        fltError("failed to convert in param");
        FLT_ERR_RET(TSDB_CODE_APP_ERROR);
      }

      FILTER_SET_FLAG(fi->flag, FLD_DATA_IS_HASH);

      continue;
    }

    if ((nodeType(fi->desc) != QUERY_NODE_VALUE)) {
      fltError("filterInitValFieldData get invalid field desc node type : %d", nodeType(fi->desc));
      return TSDB_CODE_APP_ERROR;
    }
    SValueNode *var = (SValueNode *)fi->desc;
    if (var->isNull) {
      fltError("filterInitValFieldData get value data is null");
      return TSDB_CODE_APP_ERROR;
    }

    SDataType *dType = &var->node.resType;
    if (dType->type == type) {
      const void *value = nodesGetValueFromNode(var);
      if (value == NULL || dType->bytes <= 0) {
        return TSDB_CODE_QRY_INVALID_INPUT;
      }
      size_t valueBytes = 0;
      if (IS_VAR_DATA_TYPE(type)) {
        valueBytes = IS_STR_DATA_BLOB(type) ? blobDataTLen(value) : varDataTLen(value);
      } else {
        valueBytes = tDataTypes[type].bytes;
        if (dType->bytes < (int32_t)valueBytes) {
          return TSDB_CODE_QRY_INVALID_INPUT;
        }
      }
      size_t bufBytes = TMAX(valueBytes, sizeof(int64_t));
      fi->data = taosMemoryCalloc(1, bufBytes);
      if (fi->data == NULL) {
        FLT_ERR_RET(terrno);
      }
      (void)memcpy(fi->data, value, valueBytes);
    } else {
      // The comparison type is the left column type. Convert and cache the
      // constant now so row evaluation never performs charset conversion for
      // `NCHAR column op VARCHAR literal`.
      SScalarParam out = {.columnData = taosMemoryCalloc(1, sizeof(SColumnInfoData))};
      if (out.columnData == NULL) {
        FLT_ERR_RET(terrno);
      }
      out.columnData->info.type = type;
      out.columnData->info.precision = precision;
      if (!IS_VAR_DATA_TYPE(type)) {
        out.columnData->info.bytes = tDataTypes[type].bytes;
      }

      // todo refactor the convert
      int32_t code = sclConvertValueToSclParam(var, &out, NULL);
      if (code != TSDB_CODE_SUCCESS) {
        colDataDestroy(out.columnData);
        taosMemoryFree(out.columnData);
        qError("convert value to type[%d] failed", type);
        return code;
      }

      size_t bufBytes = 0;
      if (IS_VAR_DATA_TYPE(type)) {
        bufBytes = IS_STR_DATA_BLOB(type) ? blobDataTLen(out.columnData->pData) : varDataTLen(out.columnData->pData);
      } else {
        bufBytes = TMAX(out.columnData->info.bytes, sizeof(int64_t));
      }

      fi->data = taosMemoryCalloc(1, bufBytes);
      if (fi->data == NULL) {
        colDataDestroy(out.columnData);
        taosMemoryFree(out.columnData);
        FLT_ERR_RET(terrno);
      }

      size_t valBytes = 0;
      if (IS_VAR_DATA_TYPE(type)) {
        valBytes = IS_STR_DATA_BLOB(type) ? blobDataTLen(out.columnData->pData) : varDataTLen(out.columnData->pData);
      } else {
        valBytes = out.columnData->info.bytes;
      }

      (void)memcpy(fi->data, out.columnData->pData, valBytes);

      colDataDestroy(out.columnData);
      taosMemoryFree(out.columnData);
    }

  }

  return TSDB_CODE_SUCCESS;
}

bool filterDoCompare(__compar_fn_t func, uint8_t optr, void *left, void *right) {
  int32_t ret = func(left, right);

  switch (optr) {
    // NULL-safe equal shares the value comparison with "=". Contract: callers
    // must handle NULL operands before calling this function; this function
    // compares values only and never produces a NULL result. The scalar
    // evaluator (sclvector.c) enforces that contract for <=>.
    case OP_TYPE_NULL_SAFE_EQUAL: {
      return ret == 0;
    }
    case OP_TYPE_EQUAL: {
      return ret == 0;
    }
    case OP_TYPE_NOT_EQUAL: {
      return ret != 0;
    }
    case OP_TYPE_GREATER_EQUAL: {
      return ret >= 0;
    }
    case OP_TYPE_GREATER_THAN: {
      return ret > 0;
    }
    case OP_TYPE_LOWER_EQUAL: {
      return ret <= 0;
    }
    case OP_TYPE_LOWER_THAN: {
      return ret < 0;
    }
    case OP_TYPE_LIKE: {
      return ret == 0;
    }
    case OP_TYPE_NOT_LIKE: {
      return ret == 0;
    }
    case OP_TYPE_MATCH: {
      return ret == 0;
    }
    case OP_TYPE_NMATCH: {
      return ret == 0;
    }
    case OP_TYPE_IN: {
      return ret == 1;
    }
    case OP_TYPE_NOT_IN: {
      return ret == 1;
    }

    default:
      fltError("unsupported operator type");
      return false;
  }

  return true;
}

int32_t filterAddUnitRange(SFilterInfo *info, SFilterUnit *u, SFilterRangeCtx *ctx, int32_t optr) {
  int32_t      type = FILTER_UNIT_DATA_TYPE(u);
  uint8_t      uoptr = FILTER_UNIT_OPTR(u);
  void        *val = FILTER_UNIT_VAL_DATA(info, u);
  SFilterRange ra = {0};
  int64_t      tmp = 0;

  switch (uoptr) {
    case OP_TYPE_GREATER_THAN:
      SIMPLE_COPY_VALUES(&ra.s, val);
      FILTER_SET_FLAG(ra.sflag, RANGE_FLG_EXCLUDE);
      FILTER_SET_FLAG(ra.eflag, RANGE_FLG_NULL);
      break;
    case OP_TYPE_GREATER_EQUAL:
      SIMPLE_COPY_VALUES(&ra.s, val);
      FILTER_SET_FLAG(ra.eflag, RANGE_FLG_NULL);
      break;
    case OP_TYPE_LOWER_THAN:
      SIMPLE_COPY_VALUES(&ra.e, val);
      FILTER_SET_FLAG(ra.eflag, RANGE_FLG_EXCLUDE);
      FILTER_SET_FLAG(ra.sflag, RANGE_FLG_NULL);
      break;
    case OP_TYPE_LOWER_EQUAL:
      SIMPLE_COPY_VALUES(&ra.e, val);
      FILTER_SET_FLAG(ra.sflag, RANGE_FLG_NULL);
      break;
    case OP_TYPE_NOT_EQUAL:
      if (type != TSDB_DATA_TYPE_BOOL) {
        fltError("filterAddUnitRange get invalid type : %d", type);
        return TSDB_CODE_QRY_FILTER_INVALID_TYPE;
      }
      if (GET_INT8_VAL(val)) {
        SIMPLE_COPY_VALUES(&ra.s, &tmp);
        SIMPLE_COPY_VALUES(&ra.e, &tmp);
      } else {
        *(bool *)&tmp = true;
        SIMPLE_COPY_VALUES(&ra.s, &tmp);
        SIMPLE_COPY_VALUES(&ra.e, &tmp);
      }
      break;
    case OP_TYPE_EQUAL:
      SIMPLE_COPY_VALUES(&ra.s, val);
      SIMPLE_COPY_VALUES(&ra.e, val);
      break;
    default:
      fltError("unsupported operator type");
      return TSDB_CODE_QRY_FILTER_NOT_SUPPORT_TYPE;
  }

  FLT_ERR_RET(filterAddRange(ctx, &ra, optr));

  return TSDB_CODE_SUCCESS;
}

int32_t filterCompareRangeCtx(SFilterRangeCtx *ctx1, SFilterRangeCtx *ctx2, bool *equal) {
  FLT_CHK_JMP(ctx1->status != ctx2->status);
  FLT_CHK_JMP(ctx1->isnull != ctx2->isnull);
  FLT_CHK_JMP(ctx1->notnull != ctx2->notnull);
  FLT_CHK_JMP(ctx1->isrange != ctx2->isrange);

  SFilterRangeNode *r1 = ctx1->rs;
  SFilterRangeNode *r2 = ctx2->rs;

  while (r1 && r2) {
    FLT_CHK_JMP(r1->ra.sflag != r2->ra.sflag);
    FLT_CHK_JMP(r1->ra.eflag != r2->ra.eflag);
    FLT_CHK_JMP(r1->ra.s != r2->ra.s);
    FLT_CHK_JMP(r1->ra.e != r2->ra.e);

    r1 = r1->next;
    r2 = r2->next;
  }

  FLT_CHK_JMP(r1 != r2);

  *equal = true;

  return TSDB_CODE_SUCCESS;

_return:
  *equal = false;
  return TSDB_CODE_SUCCESS;
}

int32_t filterMergeUnits(SFilterInfo *info, SFilterGroupCtx *gRes, uint32_t colIdx, bool *empty) {
  SArray          *colArray = (SArray *)gRes->colInfo[colIdx].info;
  int32_t          size = (int32_t)taosArrayGetSize(colArray);
  int32_t          type = gRes->colInfo[colIdx].dataType;
  int32_t          code = TSDB_CODE_SUCCESS;
  SFilterRangeCtx *ctx = NULL;
  FLT_ERR_JRET(filterInitRangeCtx(type, 0, &ctx));

  for (uint32_t i = 0; i < size; ++i) {
    SFilterUnit *u = taosArrayGetP(colArray, i);
    if (NULL == u) {
      FLT_ERR_JRET(TSDB_CODE_OUT_OF_RANGE);
    }
    uint8_t optr = FILTER_UNIT_OPTR(u);

    FLT_ERR_RET(filterAddRangeOptr(ctx, optr, LOGIC_COND_TYPE_AND, empty, NULL));
    FLT_CHK_JMP(*empty);

    if (!FILTER_NO_MERGE_OPTR(optr)) {
      FLT_ERR_JRET(filterAddUnitRange(info, u, ctx, LOGIC_COND_TYPE_AND));
      FLT_CHK_JMP(MR_EMPTY_RES(ctx));
    }
    if (FILTER_UNIT_OPTR(u) == OP_TYPE_EQUAL && !FILTER_NO_MERGE_DATA_TYPE(FILTER_UNIT_DATA_TYPE(u))) {
      gRes->colInfo[colIdx].optr = OP_TYPE_EQUAL;
      SIMPLE_COPY_VALUES(&gRes->colInfo[colIdx].value, FILTER_UNIT_VAL_DATA(info, u));
    }
  }

  taosArrayDestroy(colArray);

  FILTER_PUSH_CTX(gRes->colInfo[colIdx], ctx);

  return TSDB_CODE_SUCCESS;

_return:

  *empty = true;

  (void)filterFreeRangeCtx(ctx);  // No need to handle the return value.

  return code;
}

int32_t filterMergeGroupUnits(SFilterInfo *info, SFilterGroupCtx **gRes, int32_t *gResNum) {
  bool      empty = false;
  int32_t   code = TSDB_CODE_SUCCESS;
  uint32_t  colIdxi = 0;
  uint32_t  gResIdx = 0;
  uint32_t *colIdx = taosMemoryMalloc(info->fields[FLD_TYPE_COLUMN].num * sizeof(uint32_t));
  if (colIdx == NULL) {
    FLT_ERR_RET(terrno);
  }
  for (uint32_t i = 0; i < info->groupNum; ++i) {
    SFilterGroup *g = info->groups + i;

    gRes[gResIdx] = taosMemoryCalloc(1, sizeof(SFilterGroupCtx));
    if (gRes[gResIdx] == NULL) {
      FLT_ERR_JRET(terrno);
    }
    gRes[gResIdx]->colInfo = taosMemoryCalloc(info->fields[FLD_TYPE_COLUMN].num, sizeof(SFilterColInfo));
    if (gRes[gResIdx]->colInfo == NULL) {
      FLT_ERR_JRET(terrno);
    }
    colIdxi = 0;
    empty = false;

    for (uint32_t j = 0; j < g->unitNum; ++j) {
      SFilterUnit *u = FILTER_GROUP_UNIT(info, g, j);
      uint32_t     cidx = FILTER_UNIT_COL_IDX(u);

      if (gRes[gResIdx]->colInfo[cidx].info == NULL) {
        gRes[gResIdx]->colInfo[cidx].info = (SArray *)taosArrayInit(4, POINTER_BYTES);
        if (gRes[gResIdx]->colInfo[cidx].info == NULL) {
          FLT_ERR_JRET(terrno);
        }
        colIdx[colIdxi++] = cidx;
        ++gRes[gResIdx]->colNum;
      } else {
        if (!FILTER_NO_MERGE_DATA_TYPE(FILTER_UNIT_DATA_TYPE(u))) {
          FILTER_SET_FLAG(info->status, FI_STATUS_REWRITE);
        }
      }

      FILTER_PUSH_UNIT(gRes[gResIdx]->colInfo[cidx], u);
    }

    if (colIdxi > 1) {
      __compar_fn_t cmpFn = getComparFunc(TSDB_DATA_TYPE_USMALLINT, 0);
      if (cmpFn == NULL) {
        FLT_ERR_JRET(terrno);
      }
      taosSort(colIdx, colIdxi, sizeof(uint32_t), cmpFn);
    }

    for (uint32_t l = 0; l < colIdxi; ++l) {
      int32_t type = gRes[gResIdx]->colInfo[colIdx[l]].dataType;

      if (FILTER_NO_MERGE_DATA_TYPE(type)) {
        continue;
      }
      SCL_ERR_JRET(filterMergeUnits(info, gRes[gResIdx], colIdx[l], &empty));

      if (empty) {
        break;
      }
    }

    if (empty) {
      FILTER_SET_FLAG(info->status, FI_STATUS_REWRITE);
      filterFreeGroupCtx(gRes[gResIdx]);
      gRes[gResIdx] = NULL;

      continue;
    }

    gRes[gResIdx]->colNum = colIdxi;
    FILTER_COPY_IDX(&gRes[gResIdx]->colIdx, colIdx, colIdxi);
    ++gResIdx;
    *gResNum = gResIdx;
  }

  if (gResIdx == 0) {
    FILTER_SET_FLAG(info->status, FI_STATUS_EMPTY);
  }

_return:
  if (code) {
    filterFreeGroupCtx(gRes[gResIdx]);
  }
  taosMemoryFreeClear(colIdx);
  FLT_RET(code);
}

bool filterIsSameUnits(SFilterColInfo *pCol1, SFilterColInfo *pCol2) {
  if (pCol1->type != pCol2->type) {
    return false;
  }

  if (RANGE_TYPE_MR_CTX == pCol1->type) {
    SFilterRangeCtx *pCtx1 = (SFilterRangeCtx *)pCol1->info;
    SFilterRangeCtx *pCtx2 = (SFilterRangeCtx *)pCol2->info;

    if ((pCtx1->isnull != pCtx2->isnull) || (pCtx1->notnull != pCtx2->notnull) || (pCtx1->isrange != pCtx2->isrange)) {
      return false;
    }

    SFilterRangeNode *pNode1 = pCtx1->rs;
    SFilterRangeNode *pNode2 = pCtx2->rs;

    while (true) {
      if (NULL == pNode1 && NULL == pNode2) {
        break;
      }

      if (NULL == pNode1 || NULL == pNode2) {
        return false;
      }

      if (pNode1->ra.s != pNode2->ra.s || pNode1->ra.e != pNode2->ra.e || pNode1->ra.sflag != pNode2->ra.sflag ||
          pNode1->ra.eflag != pNode2->ra.eflag) {
        return false;
      }

      pNode1 = pNode1->next;
      pNode2 = pNode2->next;
    }
  }

  return true;
}

void filterCheckColConflict(SFilterGroupCtx *gRes1, SFilterGroupCtx *gRes2, bool *conflict) {
  uint32_t idx1 = 0, idx2 = 0, m = 0, n = 0;
  bool     equal = false;

  for (; m < gRes1->colNum; ++m) {
    idx1 = gRes1->colIdx[m];

    equal = false;

    for (; n < gRes2->colNum; ++n) {
      idx2 = gRes2->colIdx[n];
      if (idx1 < idx2) {
        *conflict = true;
        return;
      }

      if (idx1 > idx2) {
        continue;
      }

      if (FILTER_NO_MERGE_DATA_TYPE(gRes1->colInfo[idx1].dataType)) {
        *conflict = true;
        return;
      }

      if (!filterIsSameUnits(&gRes1->colInfo[idx1], &gRes2->colInfo[idx2])) {
        *conflict = true;
        return;
      }

      // for long in operation
      if (gRes1->colInfo[idx1].optr == OP_TYPE_EQUAL && gRes2->colInfo[idx2].optr == OP_TYPE_EQUAL) {
        SFilterRangeCtx *ctx = gRes1->colInfo[idx1].info;
        if (ctx->pCompareFunc(&gRes1->colInfo[idx1].value, &gRes2->colInfo[idx2].value)) {
          *conflict = true;
          return;
        }
      }

      ++n;
      equal = true;
      break;
    }

    if (!equal) {
      *conflict = true;
      return;
    }
  }

  *conflict = false;
  return;
}

int32_t filterMergeTwoGroupsImpl(SFilterInfo *info, SFilterRangeCtx **ctx, int32_t optr, uint32_t cidx,
                                 SFilterGroupCtx *gRes1, SFilterGroupCtx *gRes2, bool *empty, bool *all) {
  SFilterField *fi = FILTER_GET_COL_FIELD(info, cidx);
  int32_t       type = FILTER_GET_COL_FIELD_TYPE(fi);

  if ((*ctx) == NULL) {
    FLT_ERR_RET(filterInitRangeCtx(type, 0, ctx));
  } else {
    FLT_ERR_RET(filterReuseRangeCtx(*ctx, type, 0));
  }

  if (gRes2->colInfo[cidx].type != RANGE_TYPE_MR_CTX || gRes1->colInfo[cidx].type != RANGE_TYPE_MR_CTX) {
    fltError("filterMergeTwoGroupsImpl get invalid col type : %d and %d", gRes2->colInfo[cidx].type,
             gRes1->colInfo[cidx].type);
    return TSDB_CODE_QRY_FILTER_NOT_SUPPORT_TYPE;
  }

  FLT_ERR_RET(filterCopyRangeCtx(*ctx, gRes2->colInfo[cidx].info));
  FLT_ERR_RET(filterSourceRangeFromCtx(*ctx, gRes1->colInfo[cidx].info, optr, empty, all));

  return TSDB_CODE_SUCCESS;
}

int32_t filterMergeTwoGroups(SFilterInfo *info, SFilterGroupCtx **gRes1, SFilterGroupCtx **gRes2, bool *all) {
  bool conflict = false;

  filterCheckColConflict(*gRes1, *gRes2, &conflict);
  if (conflict) {
    return TSDB_CODE_SUCCESS;
  }

  FILTER_SET_FLAG(info->status, FI_STATUS_REWRITE);

  uint32_t         idx1 = 0, idx2 = 0, m = 0, n = 0;
  bool             numEqual = (*gRes1)->colNum == (*gRes2)->colNum;
  bool             equal = false;
  uint32_t         equal1 = 0, equal2 = 0, merNum = 0;
  SFilterRangeCtx *ctx = NULL;
  SFilterColCtx    colCtx = {0};
  int32_t          code = TSDB_CODE_SUCCESS;
  SArray          *colCtxs = taosArrayInit((*gRes2)->colNum, sizeof(SFilterColCtx));
  if (colCtxs == NULL) {
    FLT_ERR_JRET(terrno);
  }

  for (; m < (*gRes1)->colNum; ++m) {
    idx1 = (*gRes1)->colIdx[m];

    for (; n < (*gRes2)->colNum; ++n) {
      idx2 = (*gRes2)->colIdx[n];

      if (idx1 > idx2) {
        continue;
      }

      if (idx1 != idx2) {
        fltError("filterMergeTwoGroups get invalid idx : %d and %d", idx1, idx2);
        FLT_ERR_JRET(TSDB_CODE_APP_ERROR);
      }

      ++merNum;

      FLT_ERR_JRET(filterMergeTwoGroupsImpl(info, &ctx, LOGIC_COND_TYPE_OR, idx1, *gRes1, *gRes2, NULL, all));

      FLT_CHK_JMP(*all);

      if (numEqual) {
        if ((*gRes1)->colNum == 1) {
          ++equal1;
          colCtx.colIdx = idx1;
          colCtx.ctx = ctx;
          if (NULL == taosArrayPush(colCtxs, &colCtx)) {
            FLT_ERR_JRET(terrno);
          }
          break;
        } else {
          FLT_ERR_JRET(filterCompareRangeCtx(ctx, (*gRes1)->colInfo[idx1].info, &equal));
          if (equal) {
            ++equal1;
          }

          FLT_ERR_JRET(filterCompareRangeCtx(ctx, (*gRes2)->colInfo[idx2].info, &equal));
          if (equal) {
            ++equal2;
          }

          FLT_CHK_JMP(equal1 != merNum && equal2 != merNum);
          colCtx.colIdx = idx1;
          colCtx.ctx = ctx;
          ctx = NULL;
          if (NULL == taosArrayPush(colCtxs, &colCtx)) {
            FLT_ERR_JRET(terrno);
          }
        }
      } else {
        FLT_ERR_JRET(filterCompareRangeCtx(ctx, (*gRes1)->colInfo[idx1].info, &equal));
        if (equal) {
          ++equal1;
        }

        FLT_CHK_JMP(equal1 != merNum);
        colCtx.colIdx = idx1;
        colCtx.ctx = ctx;
        ctx = NULL;
        if (NULL == taosArrayPush(colCtxs, &colCtx)) {
          FLT_ERR_JRET(terrno);
        }
      }

      ++n;
      break;
    }
  }

  if (merNum == 0 || (equal1 != merNum && equal2 != merNum)) {
    fltError("filterMergeTwoGroups get invalid merge num : %d, equal1 : %d, equal2 : %d", merNum, equal1, equal2);
    FLT_ERR_JRET(TSDB_CODE_APP_ERROR);
  }

  filterFreeGroupCtx(*gRes2);
  *gRes2 = NULL;

  if (!colCtxs || taosArrayGetSize(colCtxs) <= 0) {
    fltError("filterMergeTwoGroups get invalid colCtxs with size %zu", taosArrayGetSize(colCtxs));
    FLT_ERR_JRET(TSDB_CODE_APP_ERROR);
  }
  SFilterColInfo *colInfo = NULL;
  int32_t         ctxSize = (int32_t)taosArrayGetSize(colCtxs);
  SFilterColCtx  *pctx = NULL;

  for (int32_t i = 0; i < ctxSize; ++i) {
    pctx = taosArrayGet(colCtxs, i);
    if (NULL == pctx) {
      FLT_ERR_JRET(TSDB_CODE_OUT_OF_RANGE);
    }
    colInfo = &(*gRes1)->colInfo[pctx->colIdx];

    filterFreeColInfo(colInfo);
    FILTER_PUSH_CTX((*gRes1)->colInfo[pctx->colIdx], pctx->ctx);
  }

  taosArrayDestroy(colCtxs);

  return TSDB_CODE_SUCCESS;

_return:

  if (colCtxs) {
    if (taosArrayGetSize(colCtxs) > 0) {
      taosArrayDestroyEx(colCtxs, filterFreeColCtx);
    } else {
      taosArrayDestroy(colCtxs);
    }
  }

  (void)filterFreeRangeCtx(ctx);  // No need to handle the return value.

  return code;
}

int32_t filterMergeGroups(SFilterInfo *info, SFilterGroupCtx **gRes, int32_t *gResNum) {
  if (*gResNum <= 1) {
    return TSDB_CODE_SUCCESS;
  }

  taosSort(gRes, *gResNum, POINTER_BYTES, filterCompareGroupCtx);

  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  pEnd = 0, cStart = 0, cEnd = 0;
  uint32_t pColNum = 0, cColNum = 0;
  int32_t  movedNum = 0;
  bool     all = false;

  cColNum = gRes[0]->colNum;

  for (int32_t i = 1; i <= *gResNum; ++i) {
    if (i < (*gResNum) && gRes[i]->colNum == cColNum) {
      continue;
    }

    cEnd = i - 1;

    movedNum = 0;
    if (pColNum > 0) {
      for (int32_t m = 0; m <= pEnd; ++m) {
        for (int32_t n = cStart; n <= cEnd; ++n) {
          if (m >= n) {
            fltError("filterMergeGroups get invalid m : %d and n : %d", m, n);
            FLT_ERR_JRET(TSDB_CODE_APP_ERROR);
          }
          FLT_ERR_JRET(filterMergeTwoGroups(info, &gRes[m], &gRes[n], &all));

          FLT_CHK_JMP(all);

          if (gRes[n] == NULL) {
            if (n < ((*gResNum) - 1)) {
              (void)memmove(&gRes[n], &gRes[n + 1], (*gResNum - n - 1) * POINTER_BYTES);
            }

            --cEnd;
            --(*gResNum);
            ++movedNum;
            --n;
          }
        }
      }
    }

    for (int32_t m = cStart; m < cEnd; ++m) {
      for (int32_t n = m + 1; n <= cEnd; ++n) {
        if (m >= n) {
          fltError("filterMergeGroups get invalid m : %d and n : %d", m, n);
          FLT_ERR_JRET(TSDB_CODE_APP_ERROR);
        }
        FLT_ERR_JRET(filterMergeTwoGroups(info, &gRes[m], &gRes[n], &all));

        FLT_CHK_JMP(all);

        if (gRes[n] == NULL) {
          if (n < ((*gResNum) - 1)) {
            (void)memmove(&gRes[n], &gRes[n + 1], (*gResNum - n - 1) * POINTER_BYTES);
          }

          --cEnd;
          --(*gResNum);
          ++movedNum;
          --n;
        }
      }
    }

    pColNum = cColNum;
    pEnd = cEnd;

    i -= movedNum;

    if (i >= (*gResNum)) {
      break;
    }

    cStart = i;
    cColNum = gRes[i]->colNum;
  }

  return TSDB_CODE_SUCCESS;

_return:

  FILTER_SET_FLAG(info->status, FI_STATUS_ALL);

  return code;
}

int32_t filterConvertGroupFromArray(SFilterInfo *info, SArray *group) {
  size_t  groupSize = taosArrayGetSize(group);
  int32_t code = TSDB_CODE_SUCCESS;

  info->groupNum = (uint32_t)groupSize;

  if (info->groupNum > 0) {
    info->groups = taosMemoryCalloc(info->groupNum, sizeof(*info->groups));
    if (info->groups == NULL) {
      FLT_ERR_JRET(terrno);
    }
  }

  for (size_t i = 0; i < groupSize; ++i) {
    SFilterGroup *pg = taosArrayGet(group, i);
    if (NULL == pg) {
      FLT_ERR_JRET(TSDB_CODE_OUT_OF_RANGE);
    }
    pg->unitFlags = taosMemoryCalloc(pg->unitNum, sizeof(*pg->unitFlags));
    if (pg->unitFlags == NULL) {
      pg->unitNum = 0;
      FLT_ERR_JRET(terrno);
    }
    info->groups[i] = *pg;
  }
  return TSDB_CODE_SUCCESS;

_return:
  info->groupNum = 0;
  return code;
}

int32_t filterRewrite(SFilterInfo *info, SFilterGroupCtx **gRes, int32_t gResNum) {
  if (!FILTER_GET_FLAG(info->status, FI_STATUS_REWRITE)) {
    qDebug("no need rewrite");
    return TSDB_CODE_SUCCESS;
  }

  // Move the owned fields to oinfo; memset below clears the original pointers.
  SFilterInfo oinfo = *info;

  FILTER_SET_FLAG(oinfo.status, FI_STATUS_CLONED);

  (void)memset(info, 0, sizeof(*info));

  SFilterGroupCtx *res = NULL;
  SFilterColInfo  *colInfo = NULL;
  int32_t          optr = 0;
  uint32_t         uidx = 0;
  uint32_t         code = TSDB_CODE_SUCCESS;
  SArray          *group = taosArrayInit(FILTER_DEFAULT_GROUP_SIZE, sizeof(SFilterGroup));
  SFilterGroup     ng = {0};

  if (group == NULL) {
    FLT_ERR_JRET(terrno);
  }

  info->colRangeNum = oinfo.colRangeNum;
  info->colRange = oinfo.colRange;
  oinfo.colRangeNum = 0;
  oinfo.colRange = NULL;
  info->pBlkOrNotNullGroups = oinfo.pBlkOrNotNullGroups;
  oinfo.pBlkOrNotNullGroups = NULL;

  FILTER_SET_FLAG(info->options, FLT_OPTION_NEED_UNIQE);

  FLT_ERR_JRET(filterInitUnitsFields(info));

  for (int32_t i = 0; i < gResNum; ++i) {
    res = gRes[i];
    optr = (res->colNum > 1) ? LOGIC_COND_TYPE_AND : LOGIC_COND_TYPE_OR;

    for (uint32_t m = 0; m < res->colNum; ++m) {
      colInfo = &res->colInfo[res->colIdx[m]];
      if (FILTER_NO_MERGE_DATA_TYPE(colInfo->dataType)) {
        if (colInfo->type != RANGE_TYPE_UNIT) {
          fltError("filterRewrite get invalid col type : %d", colInfo->type);
          FLT_ERR_JRET(TSDB_CODE_QRY_FILTER_INVALID_TYPE);
        }
        int32_t usize = (int32_t)taosArrayGetSize((SArray *)colInfo->info);

        for (int32_t n = 0; n < usize; ++n) {
          SFilterUnit *u = (SFilterUnit *)taosArrayGetP((SArray *)colInfo->info, n);
          if (NULL == u) {
            FLT_ERR_JRET(TSDB_CODE_OUT_OF_RANGE);
          }
          code = filterAddUnitFromUnit(info, &oinfo, u, &uidx);
          FLT_ERR_JRET(code);
          code = filterAddUnitToGroup(&ng, uidx);
          FLT_ERR_JRET(code);
        }

        continue;
      }

      if (colInfo->type != RANGE_TYPE_MR_CTX) {
        fltError("filterRewrite get invalid col type : %d", colInfo->type);
        FLT_ERR_JRET(TSDB_CODE_QRY_FILTER_INVALID_TYPE);
      }

      code = filterAddGroupUnitFromCtx(info, &oinfo, colInfo->info, res->colIdx[m], &ng, optr, group);
      FLT_ERR_JRET(code);
    }

    if (ng.unitNum > 0) {
      if (NULL == taosArrayPush(group, &ng)) {
        FLT_ERR_JRET(terrno);
      }
      ng = (SFilterGroup){0};
    }
  }
  FLT_ERR_JRET(filterConvertGroupFromArray(info, group));

  taosArrayDestroy(group);

  filterFreeInfo(&oinfo);
  return 0;

_return:
  filterFreeGroup((void *)&ng);

  taosArrayDestroyEx(group, filterFreeGroup);

  filterFreeInfo(&oinfo);

  FLT_RET(code);
}

int32_t filterGenerateColRange(SFilterInfo *info, SFilterGroupCtx **gRes, int32_t gResNum) {
  uint32_t        *idxs = NULL;
  uint32_t         colNum = 0;
  SFilterGroupCtx *res = NULL;
  int32_t          code = TSDB_CODE_SUCCESS;
  uint32_t        *idxNum = taosMemoryCalloc(info->fields[FLD_TYPE_COLUMN].num, sizeof(*idxNum));
  if (idxNum == NULL) {
    FLT_ERR_JRET(terrno);
  }
  for (int32_t i = 0; i < gResNum; ++i) {
    for (uint32_t m = 0; m < gRes[i]->colNum; ++m) {
      SFilterColInfo *colInfo = &gRes[i]->colInfo[gRes[i]->colIdx[m]];
      if (FILTER_NO_MERGE_DATA_TYPE(colInfo->dataType)) {
        continue;
      }

      ++idxNum[gRes[i]->colIdx[m]];
    }
  }

  for (uint32_t i = 0; i < info->fields[FLD_TYPE_COLUMN].num; ++i) {
    if (idxNum[i] < gResNum) {
      continue;
    }

    if (idxNum[i] != gResNum) {
      fltError("filterGenerateColRange get invalid idxNum : %d and gResNum : %d", idxNum[i], gResNum);
      FLT_ERR_JRET(TSDB_CODE_APP_ERROR);
    }

    if (idxs == NULL) {
      idxs = taosMemoryCalloc(info->fields[FLD_TYPE_COLUMN].num, sizeof(*idxs));
      if (idxs == NULL) {
        FLT_ERR_JRET(terrno);
      }
    }

    idxs[colNum++] = i;
  }

  FLT_CHK_JMP(colNum <= 0);

  info->colRangeNum = colNum;
  info->colRange = taosMemoryCalloc(colNum, POINTER_BYTES);
  if (info->colRange == NULL) {
    info->colRangeNum = 0;
    FLT_ERR_JRET(terrno);
  }

  for (int32_t i = 0; i < gResNum; ++i) {
    res = gRes[i];
    uint32_t n = 0;

    for (uint32_t m = 0; m < info->colRangeNum; ++m) {
      for (; n < res->colNum; ++n) {
        if (res->colIdx[n] < idxs[m]) {
          continue;
        }

        if (res->colIdx[n] != idxs[m]) {
          fltError("filterGenerateColRange get invalid colIdx : %d and idxs : %d", res->colIdx[n], idxs[m]);
          SCL_ERR_JRET(TSDB_CODE_APP_ERROR);
        }

        SFilterColInfo *colInfo = &res->colInfo[res->colIdx[n]];
        if (info->colRange[m] == NULL) {
          FLT_ERR_JRET(filterInitRangeCtx(colInfo->dataType, 0, &(info->colRange[m])));
          SFilterField *fi = FILTER_GET_COL_FIELD(info, res->colIdx[n]);
          info->colRange[m]->colId = FILTER_GET_COL_FIELD_ID(fi);
        }

        if (colInfo->type != RANGE_TYPE_MR_CTX) {
          fltError("filterGenerateColRange get invalid col type : %d", colInfo->type);
          FLT_ERR_JRET(TSDB_CODE_QRY_FILTER_INVALID_TYPE);
        }

        bool all = false;
        FLT_ERR_JRET(filterSourceRangeFromCtx(info->colRange[m], colInfo->info, LOGIC_COND_TYPE_OR, NULL, &all));
        if (all) {
          (void)filterFreeRangeCtx(info->colRange[m]);  // No need to handle the return value.
          info->colRange[m] = NULL;
          if (m < (info->colRangeNum - 1)) {
            (void)memmove(&info->colRange[m], &info->colRange[m + 1], (info->colRangeNum - m - 1) * POINTER_BYTES);
            (void)memmove(&idxs[m], &idxs[m + 1], (info->colRangeNum - m - 1) * sizeof(*idxs));
          }

          --info->colRangeNum;
          --m;

          FLT_CHK_JMP(info->colRangeNum <= 0);
        }

        ++n;
        break;
      }
    }
  }

_return:
  taosMemoryFreeClear(idxNum);
  taosMemoryFreeClear(idxs);

  return code;
}

int32_t filterPostProcessRange(SFilterInfo *info) {
  for (uint32_t i = 0; i < info->colRangeNum; ++i) {
    SFilterRangeCtx  *ctx = info->colRange[i];
    SFilterRangeNode *r = ctx->rs;
    while (r) {
      r->rc.func = filterGetRangeCompFunc(r->ra.sflag, r->ra.eflag);
      r = r->next;
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t filterGenerateComInfo(SFilterInfo *info) {
  info->cunits = taosMemoryCalloc(info->unitNum, sizeof(*info->cunits));
  info->blkUnitRes = taosMemoryMalloc(sizeof(*info->blkUnitRes) * info->unitNum);
  info->blkUnits = taosMemoryMalloc(sizeof(*info->blkUnits) * (info->unitNum + 1) * info->groupNum);
  if (NULL == info->cunits || NULL == info->blkUnitRes || NULL == info->blkUnits) {
    return terrno;
  }

  for (uint32_t i = 0; i < info->unitNum; ++i) {
    SFilterUnit *unit = &info->units[i];

    FLT_ERR_RET(filterGetCompFuncIdx(FILTER_UNIT_DATA_TYPE(unit), unit->compare.optr, &info->cunits[i].func, false));
    info->cunits[i].rfunc = filterGetRangeCompFuncFromOptrs(unit->compare.optr, unit->compare.optr2);
    info->cunits[i].optr = FILTER_UNIT_OPTR(unit);
    info->cunits[i].colData = NULL;
    info->cunits[i].colId = FILTER_UNIT_COL_ID(info, unit);

    if (unit->right.type == FLD_TYPE_VALUE) {
      info->cunits[i].valData = FILTER_UNIT_VAL_DATA(info, unit);
    } else {
      info->cunits[i].valData = NULL;
    }
    if (unit->right2.type == FLD_TYPE_VALUE) {
      info->cunits[i].valData2 = FILTER_GET_VAL_FIELD_DATA(FILTER_GET_FIELD(info, unit->right2));
    } else {
      info->cunits[i].valData2 = info->cunits[i].valData;
    }

    info->cunits[i].dataSize = FILTER_UNIT_COL_SIZE(info, unit);
    info->cunits[i].dataType = FILTER_UNIT_DATA_TYPE(unit);
    info->cunits[i].charsetCxt = unit->charsetCxt;
    // MATCH/NMATCH patterns are constant for the filter lifetime. Compile the
    // pattern once here so row loops only match and never touch the regex pool.
    // Note this also rejects an invalid pattern during filter initialization
    // instead of on the first evaluated row; see match_filter_rejects_invalid_pattern_at_init.
    if ((info->cunits[i].optr == OP_TYPE_MATCH || info->cunits[i].optr == OP_TYPE_NMATCH) &&
        info->cunits[i].rfunc < 0 && info->cunits[i].valData != NULL) {
      FLT_ERR_RET(taosRegexMatcherAcquireValue(info->cunits[i].valData, info->cunits[i].dataType, 0,
                                               info->cunits[i].charsetCxt,
                                               (SRegexMatcher **)&info->cunits[i].regexMatcher));
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t filterUpdateComUnits(SFilterInfo *info) {
  for (uint32_t i = 0; i < info->unitNum; ++i) {
    SFilterUnit *unit = &info->units[i];

    SFilterField *col = FILTER_UNIT_LEFT_FIELD(info, unit);
    SColumnInfoData *columnData = col->data;
    if (columnData == NULL || columnData->info.type < TSDB_DATA_TYPE_NULL ||
        columnData->info.type >= TSDB_DATA_TYPE_MAX ||
        (!IS_VAR_DATA_TYPE(columnData->info.type) &&
         columnData->info.bytes < tDataTypes[columnData->info.type].bytes)) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    info->cunits[i].colData = col->data;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t filterRmUnitByRange(SFilterInfo *info, SColumnDataAgg *pDataStatis, int32_t numOfCols, int32_t numOfRows) {
  int32_t rmUnit = 0;

  (void)memset(info->blkUnitRes, 0, sizeof(*info->blkUnitRes) * info->unitNum);

  for (uint32_t k = 0; k < info->unitNum; ++k) {
    int32_t         index = -1;
    SFilterComUnit *cunit = &info->cunits[k];

    if (FILTER_NO_MERGE_DATA_TYPE(cunit->dataType)) {
      continue;
    }

    for (int32_t i = 0; i < numOfCols; ++i) {
      if (pDataStatis[i].colId == cunit->colId) {
        index = i;
        break;
      }
    }

    if (index == -1) {
      continue;
    }

    if (pDataStatis[index].numOfNull <= 0) {
      if (cunit->optr == OP_TYPE_IS_NULL) {
        info->blkUnitRes[k] = -1;
        rmUnit = 1;
        continue;
      }

      if (cunit->optr == OP_TYPE_IS_NOT_NULL) {
        info->blkUnitRes[k] = 1;
        rmUnit = 1;
        continue;
      }
    } else {
      if (pDataStatis[index].numOfNull == numOfRows) {
        if (cunit->optr == OP_TYPE_IS_NULL) {
          info->blkUnitRes[k] = 1;
          rmUnit = 1;
          continue;
        }

        info->blkUnitRes[k] = -1;
        rmUnit = 1;
        continue;
      }
    }

    if (cunit->optr == OP_TYPE_IS_NULL || cunit->optr == OP_TYPE_IS_NOT_NULL || cunit->optr == OP_TYPE_IN ||
        cunit->optr == OP_TYPE_LIKE || cunit->optr == OP_TYPE_MATCH || cunit->optr == OP_TYPE_NMATCH || cunit->optr == OP_TYPE_NOT_EQUAL) {
      continue;
    }

    SColumnDataAgg *pDataBlockst = &pDataStatis[index];
    void           *minVal, *maxVal;
    float           minv = 0;
    float           maxv = 0;

    if (cunit->dataType == TSDB_DATA_TYPE_FLOAT) {
      minv = (float)(*(double *)(&pDataBlockst->min));
      maxv = (float)(*(double *)(&pDataBlockst->max));

      minVal = &minv;
      maxVal = &maxv;
    } else {
      minVal = &pDataBlockst->min;
      maxVal = &pDataBlockst->max;
    }

    bool minRes = false, maxRes = false;

    if (cunit->rfunc >= 0) {
      minRes =
          (*gRangeCompare[cunit->rfunc])(minVal, minVal, cunit->valData, cunit->valData2, gDataCompare[cunit->func]);
      maxRes =
          (*gRangeCompare[cunit->rfunc])(maxVal, maxVal, cunit->valData, cunit->valData2, gDataCompare[cunit->func]);

      if (minRes && maxRes) {
        info->blkUnitRes[k] = 1;
        rmUnit = 1;
      } else if ((!minRes) && (!maxRes)) {
        minRes = filterDoCompare(gDataCompare[cunit->func], OP_TYPE_LOWER_EQUAL, minVal, cunit->valData);
        maxRes = filterDoCompare(gDataCompare[cunit->func], OP_TYPE_GREATER_EQUAL, maxVal, cunit->valData2);

        if (minRes && maxRes) {
          continue;
        }

        info->blkUnitRes[k] = -1;
        rmUnit = 1;
      }
    } else {
      minRes = filterDoCompare(gDataCompare[cunit->func], cunit->optr, minVal, cunit->valData);
      maxRes = filterDoCompare(gDataCompare[cunit->func], cunit->optr, maxVal, cunit->valData);

      if (minRes && maxRes) {
        info->blkUnitRes[k] = 1;
        rmUnit = 1;
      } else if ((!minRes) && (!maxRes)) {
        if (cunit->optr == OP_TYPE_EQUAL) {
          minRes = filterDoCompare(gDataCompare[cunit->func], OP_TYPE_GREATER_THAN, minVal, cunit->valData);
          maxRes = filterDoCompare(gDataCompare[cunit->func], OP_TYPE_LOWER_THAN, maxVal, cunit->valData);
          if (minRes || maxRes) {
            info->blkUnitRes[k] = -1;
            rmUnit = 1;
          }

          continue;
        }

        info->blkUnitRes[k] = -1;
        rmUnit = 1;
      }
    }
  }

  if (rmUnit == 0) {
    fltDebug("NO Block Filter APPLY");
    FLT_RET(TSDB_CODE_SUCCESS);
  }

  info->blkGroupNum = info->groupNum;

  uint32_t *unitNum = info->blkUnits;
  uint32_t *unitIdx = unitNum + 1;
  int32_t   all = 0, empty = 0;

  for (uint32_t g = 0; g < info->groupNum; ++g) {
    SFilterGroup *group = &info->groups[g];
    // first is block unint num for a group, following append unitNum blkUnitIdx for this group
    *unitNum = group->unitNum;
    all = 0;
    empty = 0;

    // save group idx start pointer
    uint32_t *pGroupIdx = unitIdx;
    for (uint32_t u = 0; u < group->unitNum; ++u) {
      uint32_t uidx = group->unitIdxs[u];
      if (info->blkUnitRes[uidx] == 1) {
        // blkUnitRes == 1 is always true, so need not compare every time, delete this unit from group
        --(*unitNum);
        all = 1;
        continue;
      } else if (info->blkUnitRes[uidx] == -1) {
        // blkUnitRes == -1 is alwary false, so in group is alwary false, need delete this group from blkGroupNum
        *unitNum = 0;
        empty = 1;
        break;
      }

      *(unitIdx++) = uidx;
    }

    if (*unitNum == 0) {
      // if unit num is zero, reset unitIdx to start on this group
      unitIdx = pGroupIdx;

      --info->blkGroupNum;
      if (!empty && !all) {
        fltError("filterRmUnitByRange get invalid empty and all : %d and %d", empty, all);
        FLT_ERR_RET(TSDB_CODE_APP_ERROR);
      }

      if (empty) {
        FILTER_SET_FLAG(info->blkFlag, FI_STATUS_BLK_EMPTY);
      } else {
        FILTER_SET_FLAG(info->blkFlag, FI_STATUS_BLK_ALL);
        goto _return;
      }

      continue;
    }

    unitNum = unitIdx;
    ++unitIdx;
  }

  if (info->blkGroupNum) {
    FILTER_CLR_FLAG(info->blkFlag, FI_STATUS_BLK_EMPTY);
    FILTER_SET_FLAG(info->blkFlag, FI_STATUS_BLK_ACTIVE);
  }

_return:

  (void)filterDumpInfoToString(info, "Block Filter", 2);

  return TSDB_CODE_SUCCESS;
}

static int32_t filterRegexMatch(const SFilterComUnit *cunit, void *colData, int32_t *match) {
  if (cunit->regexMatcher != NULL) {
    return taosRegexMatcherCompareValue((SRegexMatcher *)cunit->regexMatcher, colData, cunit->dataType,
                                        cunit->charsetCxt, match);
  }
  return taosCompareRegexCharset(colData, cunit->dataType, cunit->valData, cunit->dataType, cunit->charsetCxt,
                                 match);
}

static int32_t filterExecuteBasedOnStatisImpl(void *pinfo, int32_t numOfRows, SColumnInfoData *pRes,
                                             SColumnDataAgg *statis, int16_t numOfCols, bool *all) {
  SFilterInfo *info = (SFilterInfo *)pinfo;
  *all = true;
  uint32_t    *unitIdx = NULL;

  int8_t *p = (int8_t *)pRes->pData;

  for (int32_t i = 0; i < numOfRows; ++i) {
    // FILTER_UNIT_CLR_F(info);

    unitIdx = info->blkUnits;

    for (uint32_t g = 0; g < info->blkGroupNum; ++g) {
      uint32_t unitNum = *(unitIdx++);
      for (uint32_t u = 0; u < unitNum; ++u) {
        SFilterComUnit *cunit = &info->cunits[*(unitIdx + u)];
        void           *colData = colDataGetData((SColumnInfoData *)cunit->colData, i);

        // if (FILTER_UNIT_GET_F(info, uidx)) {
        //   p[i] = FILTER_UNIT_GET_R(info, uidx);
        // } else {
        uint8_t optr = cunit->optr;

        if (colDataIsNull((SColumnInfoData *)(cunit->colData), 0, i, NULL)) {
          p[i] = (optr == OP_TYPE_IS_NULL) ? true : false;
        } else {
          if (optr == OP_TYPE_IS_NOT_NULL) {
            p[i] = 1;
          } else if (optr == OP_TYPE_IS_NULL) {
            p[i] = 0;
          } else if (cunit->rfunc >= 0) {
            p[i] = (*gRangeCompare[cunit->rfunc])(colData, colData, cunit->valData, cunit->valData2,
                                                  gDataCompare[cunit->func]);
          } else {
            if (cunit->optr == OP_TYPE_MATCH || cunit->optr == OP_TYPE_NMATCH) {
              int32_t match = 1;
              FLT_ERR_RET(filterRegexMatch(cunit, colData, &match));
              p[i] = cunit->optr == OP_TYPE_MATCH ? match == 0 : match != 0;
            } else
            p[i] = filterDoCompare(gDataCompare[cunit->func], cunit->optr, colData, cunit->valData);
          }

          // FILTER_UNIT_SET_R(info, uidx, p[i]);
          // FILTER_UNIT_SET_F(info, uidx);
        }

        if (p[i] == 0) {
          break;
        }
      }

      if (p[i]) {
        break;
      }

      unitIdx += unitNum;
    }

    if (p[i] == 0) {
      *all = false;
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t filterExecuteBasedOnStatis(SFilterInfo *info, int32_t numOfRows, SColumnInfoData *p, SColumnDataAgg *statis,
                                   int16_t numOfCols, bool *all, int32_t *result) {
  int32_t code = TSDB_CODE_SUCCESS;
  *result = 0;
  if (statis && numOfRows >= FILTER_RM_UNIT_MIN_ROWS) {
    info->blkFlag = 0;

    FLT_ERR_JRET(filterRmUnitByRange(info, statis, numOfCols, numOfRows));

    if (info->blkFlag) {
      if (FILTER_GET_FLAG(info->blkFlag, FI_STATUS_BLK_ALL)) {
        *all = true;
        goto _return;
      } else if (FILTER_GET_FLAG(info->blkFlag, FI_STATUS_BLK_EMPTY)) {
        *all = false;
        goto _return;
      }

      if (info->unitNum <= 1) {
        fltError("filterExecuteBasedOnStatis get invalid unit num : %d", info->unitNum);
        FLT_ERR_JRET(TSDB_CODE_APP_ERROR);
      }

      FLT_ERR_JRET(filterExecuteBasedOnStatisImpl(info, numOfRows, p, statis, numOfCols, all));
      goto _return;
    }
  }

  *result = 1;
  FLT_RET(TSDB_CODE_SUCCESS);

_return:
  info->blkFlag = 0;
  result = 0;
  FLT_RET(code);
}

static FORCE_INLINE int32_t filterExecuteImplAll(void *info, int32_t numOfRows, SColumnInfoData *p,
                                                 SColumnDataAgg *statis, int16_t numOfCols, int32_t *numOfQualified,
                                                 bool *all) {
  *all = true;
  FLT_RET(TSDB_CODE_SUCCESS);
}

static FORCE_INLINE int32_t filterExecuteImplEmpty(void *info, int32_t numOfRows, SColumnInfoData *p,
                                                   SColumnDataAgg *statis, int16_t numOfCols, int32_t *numOfQualified,
                                                   bool *all) {
  *all = false;
  FLT_RET(TSDB_CODE_SUCCESS);
}

static FORCE_INLINE int32_t filterExecuteImplIsNull(void *pinfo, int32_t numOfRows, SColumnInfoData *pRes,
                                                    SColumnDataAgg *statis, int16_t numOfCols, int32_t *numOfQualified,
                                                    bool *all) {
  SFilterInfo *info = (SFilterInfo *)pinfo;
  int8_t      *p = (int8_t *)pRes->pData;
  int32_t      result = 0;

  *all = true;
  FLT_ERR_RET(filterExecuteBasedOnStatis(info, numOfRows, pRes, statis, numOfCols, all, &result));
  if (result == 0) {
    FLT_RET(TSDB_CODE_SUCCESS);
  }

  for (int32_t i = 0; i < numOfRows; ++i) {
    uint32_t uidx = info->groups[0].unitIdxs[0];

    p[i] = colDataIsNull((SColumnInfoData *)info->cunits[uidx].colData, 0, i, NULL);
    if (p[i] == 0) {
      *all = false;
    } else {
      (*numOfQualified) += 1;
    }
  }

  FLT_RET(TSDB_CODE_SUCCESS);
}

static FORCE_INLINE int32_t filterExecuteImplNotNull(void *pinfo, int32_t numOfRows, SColumnInfoData *pRes,
                                                     SColumnDataAgg *statis, int16_t numOfCols, int32_t *numOfQualified,
                                                     bool *all) {
  SFilterInfo *info = (SFilterInfo *)pinfo;
  int32_t      result = 0;

  *all = true;
  FLT_ERR_RET(filterExecuteBasedOnStatis(info, numOfRows, pRes, statis, numOfCols, all, &result));
  if (result == 0) {
    FLT_RET(TSDB_CODE_SUCCESS);
  }

  int8_t *p = (int8_t *)pRes->pData;

  for (int32_t i = 0; i < numOfRows; ++i) {
    uint32_t uidx = info->groups[0].unitIdxs[0];

    p[i] = !colDataIsNull((SColumnInfoData *)info->cunits[uidx].colData, 0, i, NULL);
    if (p[i] == 0) {
      *all = false;
    } else {
      (*numOfQualified) += 1;
    }
  }

  FLT_RET(TSDB_CODE_SUCCESS);
}

int32_t filterExecuteImplRange(void *pinfo, int32_t numOfRows, SColumnInfoData *pRes, SColumnDataAgg *statis,
                               int16_t numOfCols, int32_t *numOfQualified, bool *all) {
  SFilterInfo  *info = (SFilterInfo *)pinfo;
  uint16_t      dataSize = info->cunits[0].dataSize;
  rangeCompFunc rfunc = gRangeCompare[info->cunits[0].rfunc];
  void         *valData = info->cunits[0].valData;
  void         *valData2 = info->cunits[0].valData2;
  __compar_fn_t func = gDataCompare[info->cunits[0].func];
  int32_t       result = 0;

  *all = true;
  FLT_ERR_RET(filterExecuteBasedOnStatis(info, numOfRows, pRes, statis, numOfCols, all, &result));
  if (result == 0) {
    FLT_RET(TSDB_CODE_SUCCESS);
  }

  int8_t *p = (int8_t *)pRes->pData;

  for (int32_t i = 0; i < numOfRows; ++i) {
    SColumnInfoData *pData = info->cunits[0].colData;

    if (colDataIsNull_s(pData, i)) {
      *all = false;
      p[i] = 0;
      colDataSetNULL(pRes, i);
      continue;
    }

    void *colData = colDataGetData(pData, i);
    p[i] = (*rfunc)(colData, colData, valData, valData2, func);

    if (p[i] == 0) {
      *all = false;
    } else {
      (*numOfQualified)++;
    }
  }

  FLT_RET(TSDB_CODE_SUCCESS);
}

int32_t filterExecuteImplMisc(void *pinfo, int32_t numOfRows, SColumnInfoData *pRes, SColumnDataAgg *statis,
                              int16_t numOfCols, int32_t *numOfQualified, bool *all) {
  SFilterInfo *info = (SFilterInfo *)pinfo;
  int32_t      result = 0;

  *all = true;
  FLT_ERR_RET(filterExecuteBasedOnStatis(info, numOfRows, pRes, statis, numOfCols, all, &result));
  if (result == 0) {
    FLT_RET(TSDB_CODE_SUCCESS);
  }

  int8_t *p = (int8_t *)pRes->pData;

  for (int32_t i = 0; i < numOfRows; ++i) {
    uint32_t uidx = info->groups[0].unitIdxs[0];
    if (colDataIsNull_s((SColumnInfoData *)info->cunits[uidx].colData, i)) {
      p[i] = 0;
      colDataSetNULL(pRes, i);
      *all = false;
      continue;
    }

    void *colData = colDataGetData((SColumnInfoData *)info->cunits[uidx].colData, i);
    SFilterComUnit *unit = &info->cunits[uidx];
    if (unit->optr == OP_TYPE_MATCH || unit->optr == OP_TYPE_NMATCH) {
      int32_t match = 1;
      FLT_ERR_RET(filterRegexMatch(unit, colData, &match));
      p[i] = unit->optr == OP_TYPE_MATCH ? match == 0 : match != 0;
    } else {
      p[i] = filterDoCompare(gDataCompare[info->cunits[uidx].func], info->cunits[uidx].optr, colData,
                             info->cunits[uidx].valData);
    }

    if (p[i] == 0) {
      *all = false;
    } else {
      (*numOfQualified) += 1;
    }
  }

  FLT_RET(TSDB_CODE_SUCCESS);
}

int32_t filterExecuteImpl(void *pinfo, int32_t numOfRows, SColumnInfoData *pRes, SColumnDataAgg *statis,
                          int16_t numOfCols, int32_t *numOfQualified, bool *all) {
  SFilterInfo *info = (SFilterInfo *)pinfo;
  int32_t      result = 0;

  *all = true;
  FLT_ERR_RET(filterExecuteBasedOnStatis(info, numOfRows, pRes, statis, numOfCols, all, &result));
  if (result == 0) {
    FLT_RET(TSDB_CODE_SUCCESS);
  }

  int8_t *p = (int8_t *)pRes->pData;

  for (int32_t i = 0; i < numOfRows; ++i) {
    // FILTER_UNIT_CLR_F(info);

    for (uint32_t g = 0; g < info->groupNum; ++g) {
      SFilterGroup *group = &info->groups[g];
      for (uint32_t u = 0; u < group->unitNum; ++u) {
        uint32_t        uidx = group->unitIdxs[u];
        SFilterComUnit *cunit = &info->cunits[uidx];
        void           *colData = NULL;
        bool            isNull = colDataIsNull((SColumnInfoData *)(cunit->colData), 0, i, NULL);
        // if (FILTER_UNIT_GET_F(info, uidx)) {
        //   p[i] = FILTER_UNIT_GET_R(info, uidx);
        // } else {
        uint8_t optr = cunit->optr;

        if (!isNull) {
          colData = colDataGetData((SColumnInfoData *)(cunit->colData), i);
        }

        if (colData == NULL || isNull) {
          if (optr == OP_TYPE_IS_NULL) {
            p[i] = true;
          } else {
            p[i] = false;
            if (optr != OP_TYPE_IS_NOT_NULL) {
              colDataSetNULL(pRes, i);
            }
          }
        } else {
          if (optr == OP_TYPE_IS_NOT_NULL) {
            p[i] = 1;
          } else if (optr == OP_TYPE_IS_NULL) {
            p[i] = 0;
          } else if (cunit->rfunc >= 0) {
            p[i] = (*gRangeCompare[cunit->rfunc])(colData, colData, cunit->valData, cunit->valData2,
                                                  gDataCompare[cunit->func]);
          } else {
            if (cunit->optr == OP_TYPE_MATCH || cunit->optr == OP_TYPE_NMATCH) {
              int32_t match = 1;
              FLT_ERR_RET(filterRegexMatch(cunit, colData, &match));
              p[i] = cunit->optr == OP_TYPE_MATCH ? match == 0 : match != 0;
            } else {
              p[i] = filterDoCompare(gDataCompare[cunit->func], cunit->optr, colData, cunit->valData);
            }
          }

          // FILTER_UNIT_SET_R(info, uidx, p[i]);
          // FILTER_UNIT_SET_F(info, uidx);
        }

        if (p[i] == 0) {
          break;
        }
      }

      if (p[i]) {
        break;
      }
    }

    if (p[i] == 0) {
      *all = false;
    } else {
      (*numOfQualified) += 1;
    }
  }

  FLT_RET(TSDB_CODE_SUCCESS);
}

int32_t filterSetExecFunc(SFilterInfo *info) {
  if (FILTER_ALL_RES(info)) {
    info->func = filterExecuteImplAll;
    return TSDB_CODE_SUCCESS;
  }

  if (FILTER_EMPTY_RES(info)) {
    info->func = filterExecuteImplEmpty;
    return TSDB_CODE_SUCCESS;
  }

  if (info->unitNum > 1) {
    info->func = filterExecuteImpl;
    return TSDB_CODE_SUCCESS;
  }

  if (info->units[0].compare.optr == OP_TYPE_IS_NULL) {
    info->func = filterExecuteImplIsNull;
    return TSDB_CODE_SUCCESS;
  }

  if (info->units[0].compare.optr == OP_TYPE_IS_NOT_NULL) {
    info->func = filterExecuteImplNotNull;
    return TSDB_CODE_SUCCESS;
  }

  if (info->cunits[0].rfunc >= 0) {
    info->func = filterExecuteImplRange;
    return TSDB_CODE_SUCCESS;
  }

  info->func = filterExecuteImplMisc;
  return TSDB_CODE_SUCCESS;
}

int32_t filterPreprocess(SFilterInfo *info) {
  int32_t           code = TSDB_CODE_SUCCESS;
  int32_t           gResNum = 0;
  SFilterGroupCtx **gRes = taosMemoryCalloc(info->groupNum, sizeof(SFilterGroupCtx *));
  if (gRes == NULL) {
    FLT_ERR_JRET(terrno);
  }

  FLT_ERR_JRET(filterMergeGroupUnits(info, gRes, &gResNum));

  FLT_ERR_JRET(filterMergeGroups(info, gRes, &gResNum));

  if (FILTER_GET_FLAG(info->status, FI_STATUS_ALL)) {
    fltInfo("Final - FilterInfo: [ALL]");
    goto _return1;
  }

  if (FILTER_GET_FLAG(info->status, FI_STATUS_EMPTY)) {
    fltInfo("Final - FilterInfo: [EMPTY]");
    goto _return1;
  }

  FLT_ERR_JRET(filterGenerateColRange(info, gRes, gResNum));

  (void)filterDumpInfoToString(info, "Final", 1);

  FLT_ERR_JRET(filterPostProcessRange(info));

  FLT_ERR_JRET(filterRewrite(info, gRes, gResNum));

  FLT_ERR_JRET(filterGenerateComInfo(info));

_return1:
  FLT_ERR_JRET(filterSetExecFunc(info));

_return:
  for (int32_t i = 0; i < gResNum; ++i) {
    filterFreeGroupCtx(gRes[i]);
  }

  taosMemoryFreeClear(gRes);

  return code;
}

int32_t fltSetColFieldDataImpl(SFilterInfo *info, void *param, filer_get_col_from_id fp, bool fromColId) {
  if (FILTER_ALL_RES(info) || FILTER_EMPTY_RES(info)) {
    return TSDB_CODE_SUCCESS;
  }

  for (uint32_t i = 0; i < info->fields[FLD_TYPE_COLUMN].num; ++i) {
    SFilterField *fi = &info->fields[FLD_TYPE_COLUMN].fields[i];

    if (fromColId) {
      FLT_ERR_RET((*fp)(param, FILTER_GET_COL_FIELD_ID(fi), &fi->data));
    } else {
      FLT_ERR_RET((*fp)(param, FILTER_GET_COL_FIELD_SLOT_ID(fi), &fi->data));
    }
  }

  FLT_ERR_RET(filterUpdateComUnits(info));

  return TSDB_CODE_SUCCESS;
}

int32_t fltInitFromNode(SNode *tree, SFilterInfo *info, uint32_t options) {
  int32_t code = TSDB_CODE_SUCCESS;

  SArray *group = taosArrayInit(FILTER_DEFAULT_GROUP_SIZE, sizeof(SFilterGroup));
  if (group == NULL) {
    FLT_ERR_JRET(terrno);
  }

  code = filterInitUnitsFields(info);
  if (TSDB_CODE_SUCCESS != code) {
    taosArrayDestroy(group);
    goto _return;
  }

  SFltBuildGroupCtx tctx = {.info = info, .group = group, .ignore = false};
  nodesWalkExpr(tree, fltTreeToGroup, (void *)&tctx);
  if (TSDB_CODE_SUCCESS != tctx.code) {
    taosArrayDestroyEx(group, filterFreeGroup);
    code = tctx.code;
    goto _return;
  }
  if (tctx.ignore) {
    FILTER_SET_FLAG(info->status, FI_STATUS_EMPTY);
  }
  if (FILTER_EMPTY_RES(info)) {
    info->func = filterExecuteImplEmpty;
    taosArrayDestroyEx(group, filterFreeGroup);
    return TSDB_CODE_SUCCESS;
  }
  code = filterConvertGroupFromArray(info, group);
  if (TSDB_CODE_SUCCESS != code) {
    taosArrayDestroyEx(group, filterFreeGroup);
    goto _return;
  }
  taosArrayDestroy(group);
  FLT_ERR_JRET(fltInitValFieldData(info));

  if (!FILTER_GET_FLAG(info->options, FLT_OPTION_NO_REWRITE)) {
    (void)filterDumpInfoToString(info, "Before preprocess", 0);

    FLT_ERR_JRET(filterPreprocess(info));

    FLT_CHK_JMP(FILTER_GET_FLAG(info->status, FI_STATUS_ALL));

    if (FILTER_GET_FLAG(info->status, FI_STATUS_EMPTY)) {
      return code;
    }
  }

  info->unitRes = taosMemoryMalloc(info->unitNum * sizeof(*info->unitRes));
  if (info->unitRes == NULL) {
    FLT_ERR_JRET(terrno);
  }
  info->unitFlags = taosMemoryMalloc(info->unitNum * sizeof(*info->unitFlags));
  if (info->unitFlags == NULL) {
    FLT_ERR_JRET(terrno);
  }
  (void)filterDumpInfoToString(info, "Final", 0);
  return code;

_return:
  if (code) {
    qInfo("init from node failed, code:%d, %s", code, tstrerror(code));
  }
  return code;
}

// compare ranges, null < min < val < max. null=null, min=min, max=max
typedef enum {
  FLT_SCL_DATUM_KIND_NULL,
  FLT_SCL_DATUM_KIND_MIN,
  FLT_SCL_DATUM_KIND_INT64,
  FLT_SCL_DATUM_KIND_UINT64,
  FLT_SCL_DATUM_KIND_FLOAT64,
  FLT_SCL_DATUM_KIND_VARCHAR,
  FLT_SCL_DATUM_KIND_NCHAR,
  FLT_SCL_DATUM_KIND_DECIMAL64,
  FLT_SCL_DATUM_KIND_DECIMAL,
  FLT_SCL_DATUM_KIND_MAX,
} SFltSclDatumKind;

typedef struct {
  SFltSclDatumKind kind;
  union {
    int64_t  i;      // for int and bool (1 true, 0 false) and ts
    uint64_t u;      // for uint
    double   d;      // for double
    uint8_t *pData;  // for varchar, nchar, len prefixed
    Decimal  dec;    // for decimal
  };
  SDataType type;  // TODO: original data type, may not be used?
} SFltSclDatum;

typedef struct {
  SFltSclDatum val;
  bool         excl;
  bool         start;
} SFltSclPoint;

int32_t fltSclCompareWithFloat64(SFltSclDatum *val1, SFltSclDatum *val2) {
  // val2->kind == float64
  switch (val1->kind) {
    case FLT_SCL_DATUM_KIND_UINT64:
      return compareUint64Double(&val1->u, &val2->d);
    case FLT_SCL_DATUM_KIND_VARCHAR:
    case FLT_SCL_DATUM_KIND_NCHAR:
    case FLT_SCL_DATUM_KIND_INT64:
      return compareInt64Double(&val1->i, &val2->d);
    case FLT_SCL_DATUM_KIND_FLOAT64: {
      return compareDoubleVal(&val1->d, &val2->d);
    }
    case FLT_SCL_DATUM_KIND_DECIMAL64: {
      double d = doubleFromDecimal64(&val1->i, val1->type.precision, val1->type.scale);
      return compareDoubleVal(&d, &val2->d);
    }
    case FLT_SCL_DATUM_KIND_DECIMAL: {
      double d = doubleFromDecimal128(&val1->dec, val1->type.precision, val1->type.scale);
      return compareDoubleVal(&d, &val2->d);
    }
    default:
      qError("unsupported comparison, kind1:%d, kind2:%d", val1->kind, val2->kind);
      return (val1->kind - val2->kind);
  }
}

int32_t fltSclCompareWithInt64(SFltSclDatum *val1, SFltSclDatum *val2) {
  // val2->kind == int64
  switch (val1->kind) {
    case FLT_SCL_DATUM_KIND_UINT64:
      return compareUint64Int64(&val1->u, &val2->i);
    case FLT_SCL_DATUM_KIND_VARCHAR:
    case FLT_SCL_DATUM_KIND_NCHAR:
    case FLT_SCL_DATUM_KIND_INT64:
      return compareInt64Val(&val1->i, &val2->i);
    case FLT_SCL_DATUM_KIND_FLOAT64: {
      return compareDoubleInt64(&val1->d, &val2->i);
    }
    default:
      qError("unsupported comparison, kind1:%d, kind2:%d", val1->kind, val2->kind);
      return (val1->kind - val2->kind);
  }
}

int32_t fltSclCompareWithUInt64(SFltSclDatum *val1, SFltSclDatum *val2) {
  // val2 kind == uint64
  switch (val1->kind) {
    case FLT_SCL_DATUM_KIND_UINT64:
      return compareUint64Val(&val1->u, &val2->u);
    case FLT_SCL_DATUM_KIND_VARCHAR:
    case FLT_SCL_DATUM_KIND_NCHAR:
    case FLT_SCL_DATUM_KIND_INT64:
      return compareInt64Uint64(&val1->i, &val2->u);
    case FLT_SCL_DATUM_KIND_FLOAT64: {
      return compareDoubleUint64(&val1->d, &val2->u);
    }
    default:
      qError("unsupported comparison, kind1:%d, kind2:%d", val1->kind, val2->kind);
      return (val1->kind - val2->kind);
  }
}

int32_t fltSclCompareWithDecimal(void *pData1, const SDataType *pType1, void *pData2, const SDataType *pType2) {
  SDecimalCompareCtx ctx1 = {.pData = pData1,
                             .type = pType1->type,
                             .typeMod = decimalCalcTypeMod(pType1->precision, pType1->scale)},
                     ctx2 = {.pData = pData2,
                             .type = pType2->type,
                             .typeMod = decimalCalcTypeMod(pType2->precision, pType2->scale)};
  if (decimalCompare(OP_TYPE_GREATER_THAN, &ctx1, &ctx2)) return 1;
  if (decimalCompare(OP_TYPE_EQUAL, &ctx1, &ctx2)) return 0;
  return -1;
}

int32_t fltSclCompareDatum(SFltSclDatum *val1, SFltSclDatum *val2) {
  if (val2->kind == FLT_SCL_DATUM_KIND_NULL || val2->kind == FLT_SCL_DATUM_KIND_MIN ||
      val2->kind == FLT_SCL_DATUM_KIND_MAX) {
    return (val1->kind < val2->kind) ? -1 : ((val1->kind > val2->kind) ? 1 : 0);
  }

  if (val1->kind == FLT_SCL_DATUM_KIND_NULL || val1->kind == FLT_SCL_DATUM_KIND_MIN ||
      val1->kind == FLT_SCL_DATUM_KIND_MAX) {
    return (val1->kind < val2->kind) ? -1 : ((val1->kind > val2->kind) ? 1 : 0);
  }

  switch (val2->kind) {
    case FLT_SCL_DATUM_KIND_UINT64: {
      return fltSclCompareWithUInt64(val1, val2);
    }
    case FLT_SCL_DATUM_KIND_NCHAR:
    case FLT_SCL_DATUM_KIND_VARCHAR:
    case FLT_SCL_DATUM_KIND_INT64: {
      return fltSclCompareWithInt64(val1, val2);
    }
    case FLT_SCL_DATUM_KIND_FLOAT64: {
      return fltSclCompareWithFloat64(val1, val2);
    }
    case FLT_SCL_DATUM_KIND_DECIMAL64: {
      void *pData1 = val1->kind == FLT_SCL_DATUM_KIND_DECIMAL64 ? (void *)&val1->i : (void *)&val1->dec;
      return fltSclCompareWithDecimal(pData1, &val1->type, &val2->i, &val2->type);
    }
    case FLT_SCL_DATUM_KIND_DECIMAL: {
      void *pData1 = val1->kind == FLT_SCL_DATUM_KIND_DECIMAL64 ? (void *)&val1->i : (void *)&val1->dec;
      return fltSclCompareWithDecimal(pData1, &val1->type, &val2->dec, &val2->type);
    }
    default:
      qError("unsupported kind when comparing datums, kind2: %d", val2->kind);
      return 0;
      break;
  }
  return 0;
}

bool fltSclLessPoint(SFltSclPoint *pt1, SFltSclPoint *pt2) {
  // first value compare
  int32_t cmp = fltSclCompareDatum(&pt1->val, &pt2->val);
  if (cmp != 0) {
    return cmp < 0;
  }

  if (pt1->start && pt2->start) {
    return !pt1->excl && pt2->excl;
  } else if (pt1->start) {
    return !pt1->excl && !pt2->excl;
  } else if (pt2->start) {
    return pt1->excl || pt2->excl;
  }
  return pt1->excl && !pt2->excl;
}

int32_t fltSclMergeSort(SArray *pts1, SArray *pts2, SArray *result) {
  size_t len1 = taosArrayGetSize(pts1);
  size_t len2 = taosArrayGetSize(pts2);
  size_t i = 0;
  size_t j = 0;
  while (i < len1 && j < len2) {
    SFltSclPoint *pt1 = taosArrayGet(pts1, i);
    SFltSclPoint *pt2 = taosArrayGet(pts2, j);
    if (NULL == pt1 || NULL == pt2) {
      FLT_ERR_RET(TSDB_CODE_OUT_OF_RANGE);
    }
    bool less = fltSclLessPoint(pt1, pt2);
    if (less) {
      if (NULL == taosArrayPush(result, pt1)) {
        FLT_ERR_RET(terrno);
      }
      ++i;
    } else {
      if (NULL == taosArrayPush(result, pt2)) {
        FLT_ERR_RET(terrno);
      }
      ++j;
    }
  }
  if (i < len1) {
    for (; i < len1; ++i) {
      SFltSclPoint *pt1 = taosArrayGet(pts1, i);
      if (NULL == pt1) {
        FLT_ERR_RET(TSDB_CODE_OUT_OF_RANGE);
      }
      if (NULL == taosArrayPush(result, pt1)) {
        FLT_ERR_RET(terrno);
      }
    }
  }
  if (j < len2) {
    for (; j < len2; ++j) {
      SFltSclPoint *pt2 = taosArrayGet(pts2, j);
      if (NULL == pt2) {
        FLT_ERR_RET(TSDB_CODE_OUT_OF_RANGE);
      }
      if (NULL == taosArrayPush(result, pt2)) {
        FLT_ERR_RET(terrno);
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t fltSclMerge(SArray *pts1, SArray *pts2, bool isUnion, SArray *merged) {
  size_t len1 = taosArrayGetSize(pts1);
  size_t len2 = taosArrayGetSize(pts2);
  // first merge sort pts1 and pts2
  SArray *all = taosArrayInit(len1 + len2, sizeof(SFltSclPoint));
  if (all == NULL) {
    FLT_ERR_RET(terrno);
  }
  int32_t code = 0;
  FLT_ERR_JRET(fltSclMergeSort(pts1, pts2, all));
  int32_t countRequired = (isUnion) ? 1 : 2;
  int32_t count = 0;
  for (int32_t i = 0; i < taosArrayGetSize(all); ++i) {
    SFltSclPoint *pt = taosArrayGet(all, i);
    if (NULL == pt) {
      FLT_ERR_JRET(TSDB_CODE_OUT_OF_RANGE);
    }
    if (pt->start) {
      ++count;
      if (count == countRequired) {
        if (NULL == taosArrayPush(merged, pt)) {
          FLT_ERR_JRET(terrno);
        }
      }
    } else {
      if (count == countRequired) {
        if (NULL == taosArrayPush(merged, pt)) {
          FLT_ERR_JRET(terrno);
        }
      }
      --count;
    }
  }
_return:
  taosArrayDestroy(all);
  return code;
}

int32_t fltSclIntersect(SArray *pts1, SArray *pts2, SArray *merged) { return fltSclMerge(pts1, pts2, false, merged); }

int32_t fltSclUnion(SArray *pts1, SArray *pts2, SArray *merged) { return fltSclMerge(pts1, pts2, true, merged); }

typedef struct {
  SColumnNode  *colNode;
  SValueNode   *valNode;
  EOperatorType type;
} SFltSclOperator;

int32_t fltSclGetOrCreateColumnRange(SColumnNode *colNode, SArray *colRangeList, SFltSclColumnRange **colRange) {
  for (int32_t i = 0; i < taosArrayGetSize(colRangeList); ++i) {
    *colRange = taosArrayGet(colRangeList, i);
    if (NULL == colRange) {
      return TSDB_CODE_OUT_OF_RANGE;
    }
    if (nodesEqualNode((SNode *)(*colRange)->colNode, (SNode *)colNode)) {
      return TSDB_CODE_SUCCESS;
    }
  }
  // TODO(smj):wait for nodesCloneNode change it's return value, use terrno for now.
  terrno = TSDB_CODE_SUCCESS;
  SColumnNode *pColumnNode = NULL;
  int32_t      code = nodesCloneNode((SNode *)colNode, (SNode **)&pColumnNode);
  FLT_ERR_RET(code);
  SFltSclColumnRange newColRange = {.colNode = pColumnNode, .points = taosArrayInit(4, sizeof(SFltSclPoint))};
  if (NULL == newColRange.points) {
    FLT_ERR_RET(terrno);
  }
  if (NULL == taosArrayPush(colRangeList, &newColRange)) {
    FLT_ERR_RET(terrno);
  }
  *colRange = taosArrayGetLast(colRangeList);
  return TSDB_CODE_SUCCESS;
}

static int32_t fltSclBuildDecimalDatumFromValueNode(SFltSclDatum *datum, SColumnNode *pColNode, SValueNode *valNode) {
  datum->type = pColNode->node.resType;
  SDataType valDt = valNode->node.resType;
  if (valNode->isNull) {
    datum->kind = FLT_SCL_DATUM_KIND_NULL;
  } else {
    void *pInput = NULL;
    switch (valNode->node.resType.type) {
      case TSDB_DATA_TYPE_NULL:
        datum->kind = FLT_SCL_DATUM_KIND_NULL;
        FLT_RET(0);
      case TSDB_DATA_TYPE_BOOL:
        pInput = &valNode->datum.b;
        break;
      case TSDB_DATA_TYPE_TINYINT:
      case TSDB_DATA_TYPE_SMALLINT:
      case TSDB_DATA_TYPE_INT:
      case TSDB_DATA_TYPE_BIGINT:
      case TSDB_DATA_TYPE_TIMESTAMP:
        pInput = &valNode->datum.i;
        break;
      case TSDB_DATA_TYPE_UTINYINT:
      case TSDB_DATA_TYPE_USMALLINT:
      case TSDB_DATA_TYPE_UINT:
      case TSDB_DATA_TYPE_UBIGINT:
        pInput = &valNode->datum.u;
        break;
      case TSDB_DATA_TYPE_FLOAT:
      case TSDB_DATA_TYPE_DOUBLE:
        datum->kind = FLT_SCL_DATUM_KIND_FLOAT64;
        datum->type = valDt;
        datum->d = valNode->datum.d;
        FLT_RET(0);
      case TSDB_DATA_TYPE_VARCHAR:
        datum->kind = FLT_SCL_DATUM_KIND_FLOAT64;
        datum->type.type = TSDB_DATA_TYPE_DOUBLE;
        datum->type.bytes = DOUBLE_BYTES;
        datum->d = taosStr2Double(valNode->literal, NULL);
        FLT_RET(0);
      case TSDB_DATA_TYPE_DECIMAL64:
        datum->kind = FLT_SCL_DATUM_KIND_DECIMAL64;
        datum->type = valDt;
        datum->i = valNode->datum.i;
        FLT_RET(0);
      case TSDB_DATA_TYPE_DECIMAL:
        datum->kind = FLT_SCL_DATUM_KIND_DECIMAL;
        datum->type = valDt;
        datum->dec = *(Decimal *)valNode->datum.p;
        FLT_RET(0);
      default:
        qError("unsupported type %d when building decimal datum from value node", valNode->node.resType.type);
        return TSDB_CODE_INVALID_PARA;
    }

    void *pData = NULL;
    if (datum->type.type == TSDB_DATA_TYPE_DECIMAL64) {
      pData = &datum->i;
      datum->kind = FLT_SCL_DATUM_KIND_DECIMAL64;
    } else if (datum->type.type == TSDB_DATA_TYPE_DECIMAL) {
      pData = &datum->dec;
      datum->kind = FLT_SCL_DATUM_KIND_DECIMAL;
    }
    if (datum->kind == FLT_SCL_DATUM_KIND_DECIMAL64 || datum->kind == FLT_SCL_DATUM_KIND_DECIMAL) {
      int32_t code = convertToDecimal(pInput, &valDt, pData, &datum->type);
      if (TSDB_CODE_SUCCESS != code) return code;
    }
  }
  FLT_RET(0);
}

int32_t fltSclBuildDatumFromValueNode(SFltSclDatum *datum, SColumnNode *pColNode, SValueNode *valNode) {
  if (IS_DECIMAL_TYPE(pColNode->node.resType.type)) {
    return fltSclBuildDecimalDatumFromValueNode(datum, pColNode, valNode);
  }
  datum->type = valNode->node.resType;

  if (valNode->isNull) {
    datum->kind = FLT_SCL_DATUM_KIND_NULL;
  } else {
    switch (valNode->node.resType.type) {
      case TSDB_DATA_TYPE_NULL: {
        datum->kind = FLT_SCL_DATUM_KIND_NULL;
        break;
      }
      case TSDB_DATA_TYPE_BOOL: {
        datum->kind = FLT_SCL_DATUM_KIND_INT64;
        datum->i = (valNode->datum.b) ? 1 : 0;
        break;
      }
      case TSDB_DATA_TYPE_TINYINT:
      case TSDB_DATA_TYPE_SMALLINT:
      case TSDB_DATA_TYPE_INT:
      case TSDB_DATA_TYPE_BIGINT:
      case TSDB_DATA_TYPE_TIMESTAMP: {
        datum->kind = FLT_SCL_DATUM_KIND_INT64;
        datum->i = valNode->datum.i;
        break;
      }
      case TSDB_DATA_TYPE_UTINYINT:
      case TSDB_DATA_TYPE_USMALLINT:
      case TSDB_DATA_TYPE_UINT:
      case TSDB_DATA_TYPE_UBIGINT: {
        datum->kind = FLT_SCL_DATUM_KIND_UINT64;
        datum->u = valNode->datum.u;
        break;
      }
      case TSDB_DATA_TYPE_FLOAT:
      case TSDB_DATA_TYPE_DOUBLE: {
        datum->kind = FLT_SCL_DATUM_KIND_FLOAT64;
        datum->d = valNode->datum.d;
        break;
      }
      case TSDB_DATA_TYPE_VARCHAR: {
          datum->kind = FLT_SCL_DATUM_KIND_VARCHAR;
          datum->i = taosStr2Int64(valNode->literal, NULL, 10);
          break;
      }
      case TSDB_DATA_TYPE_NCHAR: {
        datum->kind = FLT_SCL_DATUM_KIND_NCHAR;
        datum->i = taosStr2Int64(valNode->literal, NULL, 10);
        break;
      }
      default: {
        qDebug("unsupported type %d when building datum from value node", valNode->node.resType.type);
        break;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t fltSclBuildDatumFromBlockSmaValue(SFltSclDatum *datum, uint8_t type, void *val) {
  switch (type) {
    case TSDB_DATA_TYPE_BOOL:
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP: {
      datum->kind = FLT_SCL_DATUM_KIND_INT64;
      (void)memcpy(&datum->i, val, sizeof(datum->i));
      break;
    }
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT: {
      datum->kind = FLT_SCL_DATUM_KIND_UINT64;
      (void)memcpy(&datum->u, val, sizeof(datum->u));
      break;
    }
    case TSDB_DATA_TYPE_FLOAT:
    case TSDB_DATA_TYPE_DOUBLE: {
      datum->kind = FLT_SCL_DATUM_KIND_FLOAT64;
      (void)memcpy(&datum->d, val, sizeof(datum->d));
      break;
    }
    case TSDB_DATA_TYPE_DECIMAL64:
      datum->kind = FLT_SCL_DATUM_KIND_DECIMAL64;
      (void)memcpy(&datum->u, val, sizeof(datum->u));
      break;
    case TSDB_DATA_TYPE_DECIMAL:
      datum->kind = FLT_SCL_DATUM_KIND_DECIMAL;
      (void)memcpy(&datum->dec, val, sizeof(datum->dec));
      break;
    case TSDB_DATA_TYPE_VARCHAR: {
      datum->kind = FLT_SCL_DATUM_KIND_VARCHAR;
      (void)memcpy(&datum->i, val, sizeof(datum->i));
      break;
    }
    case TSDB_DATA_TYPE_NCHAR: {
      datum->kind = FLT_SCL_DATUM_KIND_NCHAR;
      (void)memcpy(&datum->i, val, sizeof(datum->i));
      break;
    }
    default: {
      datum->kind = FLT_SCL_DATUM_KIND_NULL;
      qDebug("unsupported type %d when building datum from block sma value", type);
      break;
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t fltSclBuildRangeFromBlockSma(SFltSclColumnRange *colRange, SColumnDataAgg *pAgg, int32_t numOfRows,
                                     SArray *points) {
  if (pAgg->numOfNull == numOfRows) {
    SFltSclDatum datum = {.kind = FLT_SCL_DATUM_KIND_NULL};
    SFltSclPoint startPt = {.start = true, .excl = false, .val = datum};
    SFltSclPoint endPt = {.start = false, .excl = false, .val = datum};
    if (NULL == taosArrayPush(points, &startPt)) {
      FLT_ERR_RET(terrno);
    }
    if (NULL == taosArrayPush(points, &endPt)) {
      FLT_ERR_RET(terrno);
    }
    return TSDB_CODE_SUCCESS;
  }
  if (pAgg->numOfNull > 0) {
    SFltSclDatum nullDatum = {.kind = FLT_SCL_DATUM_KIND_NULL};
    SFltSclPoint startPt = {.start = true, .excl = false, .val = nullDatum};
    SFltSclPoint endPt = {.start = false, .excl = false, .val = nullDatum};
    if (NULL == taosArrayPush(points, &startPt)) {
      FLT_ERR_RET(terrno);
    }
    if (NULL == taosArrayPush(points, &endPt)) {
      FLT_ERR_RET(terrno);
    }
  }
  int8_t       type = colRange->colNode->node.resType.type;
  SFltSclDatum min = {0};
  min.type = colRange->colNode->node.resType;
  FLT_ERR_RET(fltSclBuildDatumFromBlockSmaValue(&min, type, COL_AGG_GET_MIN_PTR(pAgg, type)));
  SFltSclPoint minPt = {.excl = false, .start = true, .val = min};
  SFltSclDatum max = {0};
  max.type = min.type;
  FLT_ERR_RET(fltSclBuildDatumFromBlockSmaValue(&max, type, COL_AGG_GET_MAX_PTR(pAgg, type)));
  SFltSclPoint maxPt = {.excl = false, .start = false, .val = max};
  if (NULL == taosArrayPush(points, &minPt)) {
    FLT_ERR_RET(terrno);
  }
  if (NULL == taosArrayPush(points, &maxPt)) {
    FLT_ERR_RET(terrno);
  }
  return TSDB_CODE_SUCCESS;
}

static bool fltSclSmaIsValid(const SColumnDataAgg *stat, int32_t numOfRows, int8_t dataType, bool checkBounds) {
  if (numOfRows <= 0 || stat->numOfNull < 0 || stat->numOfNull > numOfRows) return false;
  // A flagged SMA uses decimal bounds even if the column type says otherwise.
  if (!IS_DECIMAL_TYPE(dataType) && (stat->colId & DECIMAL_AGG_FLAG)) return false;
  // The decoder clears DECIMAL_AGG_FLAG, but preserves the overflow byte.
  if (IS_DECIMAL_TYPE(dataType) && stat->overflow) return false;
  if (!checkBounds || stat->numOfNull == numOfRows) return true;
  if (IS_SIGNED_NUMERIC_TYPE(dataType) || TSDB_DATA_TYPE_TIMESTAMP == dataType || IS_BOOLEAN_TYPE(dataType)) {
    // BOOL bounds, like signed numeric bounds, occupy int64 SMA slots.
    return stat->min <= stat->max;
  }
  if (IS_UNSIGNED_NUMERIC_TYPE(dataType)) {
    // SMA bounds occupy 8-byte slots even for zero-extended narrow types.
    uint64_t min = 0, max = 0;
    (void)memcpy(&min, COL_AGG_GET_MIN_PTR(stat, dataType), sizeof(min));
    (void)memcpy(&max, COL_AGG_GET_MAX_PTR(stat, dataType), sizeof(max));
    return min <= max;
  }
  if (IS_FLOAT_TYPE(dataType)) {
    // tColDataCalcSMAFloat and tColDataCalcSMADouble store both bounds as double.
    double min = 0, max = 0;
    (void)memcpy(&min, COL_AGG_GET_MIN_PTR(stat, dataType), sizeof(min));
    (void)memcpy(&max, COL_AGG_GET_MAX_PTR(stat, dataType), sizeof(max));
    return !isnan(min) && !isnan(max) && min <= max;
  }
  if (IS_DECIMAL_TYPE(dataType)) {
    const SDecimalOps *ops = getDecimalOps(dataType);
    if (NULL == ops) return false;
    uint8_t words = TSDB_DATA_TYPE_DECIMAL64 == dataType ? DECIMAL_WORD_NUM(Decimal64) : DECIMAL_WORD_NUM(Decimal128);
    uint64_t min[2] = {0}, max[2] = {0};
    size_t bytes = words * sizeof(DecimalWord);
    if (bytes > sizeof(min) || bytes > sizeof(stat->decimal128Min)) return false;
    (void)memcpy(min, stat->decimal128Min, bytes);
    (void)memcpy(max, stat->decimal128Max, bytes);
    return !ops->gt((const DecimalType *)min, (const DecimalType *)max, words);
  }
  // Types without an ordered SMA comparison rely on the NULL count only.
  return true;
}

static bool fltSclSmaColIdMatches(const SColumnDataAgg *stat, col_id_t colId) {
  if (stat->colId == -1) return false;  // Missing-SMA sentinel.
  // In-memory decimal SMA can be flagged; tGetColumnDataAgg clears the flag.
  return (stat->colId & ~DECIMAL_AGG_FLAG) == colId;
}

static int32_t fltSclRangeExprMayMatch(const SFltSclRangeExpr *expr, SColumnDataAgg *stats, int32_t numOfCols,
                                      int32_t numOfRows, bool *mayMatch) {
  *mayMatch = true;
  if (NULL == expr) {
    return TSDB_CODE_SUCCESS;
  }
  if (NULL != expr->colNode) {
    if (expr->empty) {
      *mayMatch = false;
      return TSDB_CODE_SUCCESS;
    }
    // Without column statistics this branch may match, so retain the block.
    if (NULL == stats || numOfCols <= 0) return TSDB_CODE_SUCCESS;
    SColumnDataAgg *stat = NULL;
    for (int32_t i = 0; i < numOfCols; ++i) {
      if (fltSclSmaColIdMatches(&stats[i], expr->colNode->colId)) {
        stat = &stats[i];
        break;
      }
    }
    // A leaf with missing or invalid SMA cannot prove a miss; retain the block.
    if (NULL == stat || !fltSclSmaIsValid(stat, numOfRows, expr->colNode->node.resType.type, !expr->nullTest)) {
      return TSDB_CODE_SUCCESS;
    }
    if (expr->nullTest) {
      *mayMatch = expr->nullTest == OP_TYPE_IS_NULL ? stat->numOfNull > 0 : stat->numOfNull < numOfRows;
      return TSDB_CODE_SUCCESS;
    }
    // Borrow the tree's column node only for SMA range construction.
    SFltSclColumnRange range = {.colNode = (SColumnNode *)expr->colNode};
    SArray *blockPoints = taosArrayInit(4, sizeof(SFltSclPoint));
    SArray *intersection = taosArrayInit(4, sizeof(SFltSclPoint));
    if (NULL == blockPoints || NULL == intersection) {
      int32_t code = TSDB_CODE_OUT_OF_MEMORY;
      taosArrayDestroy(blockPoints);
      taosArrayDestroy(intersection);
      return code;
    }
    int32_t code = fltSclBuildRangeFromBlockSma(&range, stat, numOfRows, blockPoints);
    if (TSDB_CODE_SUCCESS == code) code = fltSclIntersect(blockPoints, expr->points, intersection);
    if (TSDB_CODE_SUCCESS == code) *mayMatch = taosArrayGetSize(intersection) > 0;
    taosArrayDestroy(blockPoints);
    taosArrayDestroy(intersection);
    return code;
  }

  if (LOGIC_COND_TYPE_AND != expr->condType && LOGIC_COND_TYPE_OR != expr->condType) {
    return TSDB_CODE_SUCCESS;
  }
  if (NULL == expr->children || 0 == taosArrayGetSize(expr->children)) return TSDB_CODE_SUCCESS;
  *mayMatch = LOGIC_COND_TYPE_AND == expr->condType;
  for (int32_t i = 0; i < taosArrayGetSize(expr->children); ++i) {
    SFltSclRangeExpr **child = taosArrayGet(expr->children, i);
    if (NULL == child || NULL == *child) {
      *mayMatch = true;
      return TSDB_CODE_SUCCESS;
    }
    bool childMayMatch = true;
    int32_t code = fltSclRangeExprMayMatch(*child, stats, numOfCols, numOfRows, &childMayMatch);
    if (TSDB_CODE_SUCCESS != code) return code;
    if (LOGIC_COND_TYPE_AND == expr->condType && !childMayMatch) {
      *mayMatch = false;
      return TSDB_CODE_SUCCESS;
    }
    if (LOGIC_COND_TYPE_OR == expr->condType && childMayMatch) {
      *mayMatch = true;
      return TSDB_CODE_SUCCESS;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t fltFindDataStatisByColId(SColumnDataAgg *pDataStatis, int32_t numOfCols, col_id_t colId) {
  for (int32_t i = 0; i < numOfCols; ++i) {
    if (fltSclSmaColIdMatches(&pDataStatis[i], colId)) {
      return i;
    }
  }

  return -1;
}

static int32_t fltExecuteBlkOrNotNullGroups(SFilterInfo *info, SColumnDataAgg *pDataStatis, int32_t numOfCols,
                                            int32_t numOfRows, bool *keep) {
  if (NULL == info || NULL == keep || NULL == pDataStatis || NULL == info->pBlkOrNotNullGroups) {
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < taosArrayGetSize(info->pBlkOrNotNullGroups); ++i) {
    SFltBlkNotNullGroup *pGroup = taosArrayGet(info->pBlkOrNotNullGroups, i);
    if (NULL == pGroup || NULL == pGroup->pItems || taosArrayGetSize(pGroup->pItems) <= 0) {
      continue;
    }

    bool groupMatched = false;
    bool allRowsNull = true;
    for (int32_t j = 0; j < taosArrayGetSize(pGroup->pItems); ++j) {
      SFltBlkNotNullItem *pItem = taosArrayGet(pGroup->pItems, j);
      if (NULL == pItem) {
        FLT_ERR_RET(TSDB_CODE_OUT_OF_RANGE);
      }

      int32_t idx = fltFindDataStatisByColId(pDataStatis, numOfCols, pItem->colId);
      if (idx < 0) {
        allRowsNull = false;
        continue;
      }

      int32_t numOfNull = pDataStatis[idx].numOfNull;
      if (numOfRows <= 0 || numOfNull < 0 || numOfNull > numOfRows) {
        allRowsNull = false;
        continue;
      }
      if (numOfNull < numOfRows) {
        groupMatched = true;
        break;
      }
    }

    if (!groupMatched && allRowsNull) {
      *keep = false;
      return TSDB_CODE_SUCCESS;
    }
  }

  return TSDB_CODE_SUCCESS;
}

bool filterHasRemoteRange(const SFilterInfo *info) { return info && info->sclCtx.remoteRange; }

int32_t filterRemoteRangeMayMatch(const SFilterInfo *info, SColumnDataAgg *stats, int32_t numOfCols, int32_t numOfRows,
                                  bool *keep) {
  return fltSclRangeExprMayMatch(info->sclCtx.remoteRange, stats, numOfCols, numOfRows, keep);
}

int32_t filterRangeExecute(SFilterInfo *info, SColumnDataAgg *pDataStatis, int32_t numOfCols, int32_t numOfRows,
                           bool *keep) {
  *keep = true;
  FLT_ERR_RET(fltExecuteBlkOrNotNullGroups(info, pDataStatis, numOfCols, numOfRows, keep));
  if (!(*keep)) {
    FLT_RET(TSDB_CODE_SUCCESS);
  }
  if (info->sclCtx.remoteRange) {
    FLT_ERR_RET(filterRemoteRangeMayMatch(info, pDataStatis, numOfCols, numOfRows, keep));
    if (!*keep) return TSDB_CODE_SUCCESS;
  }
  if (NULL == pDataStatis) return TSDB_CODE_SUCCESS;

  if (info->scalarMode) {
    SArray *colRanges = info->sclCtx.fltSclRange;
    for (int32_t i = 0; i < taosArrayGetSize(colRanges); ++i) {
      SFltSclColumnRange *colRange = taosArrayGet(colRanges, i);
      if (NULL == colRange) {
        FLT_ERR_RET(TSDB_CODE_OUT_OF_RANGE);
      }
      bool    foundCol = false;
      int32_t j = 0;
      for (; j < numOfCols; ++j) {
        if (fltSclSmaColIdMatches(&pDataStatis[j], colRange->colNode->colId)) {
          foundCol = true;
          break;
        }
      }
      if (foundCol) {
        SColumnDataAgg *pAgg = &pDataStatis[j];
        // Invalid SMA must not let the AND range path reject a block.
        if (!fltSclSmaIsValid(pAgg, numOfRows, colRange->colNode->node.resType.type, true)) {
          continue;
        }
        SArray         *points = taosArrayInit(2, sizeof(SFltSclPoint));
        if (NULL == points) {
          FLT_ERR_RET(terrno);
        }
        FLT_ERR_RET(fltSclBuildRangeFromBlockSma(colRange, pAgg, numOfRows, points));
        qDebug("column data agg: nulls %d, rows %d, max %" PRId64 " min %" PRId64, pAgg->numOfNull, numOfRows,
               pAgg->max, pAgg->min);

        SArray *merged = taosArrayInit(8, sizeof(SFltSclPoint));
        if (NULL == merged) {
          FLT_ERR_RET(terrno);
        }
        FLT_ERR_RET(fltSclIntersect(points, colRange->points, merged));
        bool isIntersect = taosArrayGetSize(merged) != 0;
        qDebug("filter range execute, scalar mode, column range found. colId: %d colName: %s has overlap: %d",
               colRange->colNode->colId, colRange->colNode->colName, isIntersect);

        taosArrayDestroy(merged);
        taosArrayDestroy(points);
        if (!isIntersect) {
          *keep = false;
          FLT_RET(TSDB_CODE_SUCCESS);
        }
      }
    }
    if (NULL != info->sclCtx.orRangeExpr) {
      FLT_ERR_RET(fltSclRangeExprMayMatch(info->sclCtx.orRangeExpr, pDataStatis, numOfCols, numOfRows, keep));
      if (!*keep) FLT_RET(TSDB_CODE_SUCCESS);
    }
    *keep = true;
    FLT_RET(TSDB_CODE_SUCCESS);
  }

  if (FILTER_EMPTY_RES(info)) {
    *keep = false;
    FLT_RET(TSDB_CODE_SUCCESS);
  }

  if (FILTER_ALL_RES(info)) {
    *keep = true;
    FLT_RET(TSDB_CODE_SUCCESS);
  }

  bool  ret = true;
  void *minVal, *maxVal;

  for (uint32_t k = 0; k < info->colRangeNum; ++k) {
    int32_t          index = -1;
    SFilterRangeCtx *ctx = info->colRange[k];
    for (int32_t i = 0; i < numOfCols; ++i) {
      if (pDataStatis[i].colId == ctx->colId) {
        index = i;
        break;
      }
    }

    // no statistics data, load the true data block
    if (index == -1) {
      break;
    }

    // not support pre-filter operation on binary/nchar data type
    if (FILTER_NO_MERGE_DATA_TYPE(ctx->type)) {
      break;
    }

    if (pDataStatis[index].numOfNull <= 0) {
      if (ctx->isnull && !ctx->notnull && !ctx->isrange) {
        ret = false;
        break;
      }
    } else if (pDataStatis[index].numOfNull > 0) {
      if (pDataStatis[index].numOfNull == numOfRows) {
        if ((ctx->notnull || ctx->isrange) && (!ctx->isnull)) {
          ret = false;
          break;
        }

        continue;
      } else {
        if (ctx->isnull) {
          continue;
        }
      }
    }

    SColumnDataAgg *pDataBlockst = &pDataStatis[index];

    SFilterRangeNode *r = ctx->rs;
    float             minv = 0;
    float             maxv = 0;

    if (ctx->type == TSDB_DATA_TYPE_FLOAT) {
      minv = (float)(*(double *)(&pDataBlockst->min));
      maxv = (float)(*(double *)(&pDataBlockst->max));

      minVal = &minv;
      maxVal = &maxv;
    } else {
      minVal = &pDataBlockst->min;
      maxVal = &pDataBlockst->max;
    }

    while (r) {
      ret = r->rc.func(minVal, maxVal, &r->rc.s, &r->rc.e, ctx->pCompareFunc);
      if (ret) {
        break;
      }
      r = r->next;
    }

    if (!ret) {
      *keep = ret;
      FLT_RET(TSDB_CODE_SUCCESS);
    }
  }

  *keep = ret;
  FLT_RET(TSDB_CODE_SUCCESS);
}

int32_t filterGetTimeRangeImpl(SFilterInfo *info, STimeWindow *win, bool *isStrict) {
  SFilterRange     ra = {0};
  SFilterRangeCtx *prev = NULL;
  SFilterRangeCtx *tmpc = NULL;
  SFilterRangeCtx *cur = NULL;
  int32_t          num = 0;
  int32_t          optr = 0;
  int32_t          code = 0;
  bool             empty = false, all = false;
  uint32_t         emptyGroups = 0;

  FLT_ERR_JRET(filterInitRangeCtx(TSDB_DATA_TYPE_TIMESTAMP, FLT_OPTION_TIMESTAMP, &prev));
  FLT_ERR_JRET(filterInitRangeCtx(TSDB_DATA_TYPE_TIMESTAMP, FLT_OPTION_TIMESTAMP, &tmpc));
  for (uint32_t i = 0; i < info->groupNum; ++i) {
    SFilterGroup *group = &info->groups[i];
    if (group->unitNum > 1) {
      cur = tmpc;
      optr = LOGIC_COND_TYPE_AND;
    } else {
      cur = prev;
      optr = LOGIC_COND_TYPE_OR;
    }

    empty = false;
    for (uint32_t u = 0; u < group->unitNum; ++u) {
      uint32_t     uidx = group->unitIdxs[u];
      SFilterUnit *unit = &info->units[uidx];

      uint8_t raOptr = FILTER_UNIT_OPTR(unit);

      FLT_ERR_JRET(filterAddRangeOptr(cur, raOptr, LOGIC_COND_TYPE_AND, &empty, NULL));
      if (empty) {
        emptyGroups++;
      }

      if (FILTER_NO_MERGE_OPTR(raOptr)) {
        continue;
      }

      FLT_ERR_JRET(filterAddUnitRange(info, unit, cur, optr));
    }

    if (empty) {
      continue;
    }

    if (cur->notnull) {
      prev->notnull = true;
      break;
    }

    if (group->unitNum > 1) {
      FLT_ERR_JRET(filterSourceRangeFromCtx(prev, cur, LOGIC_COND_TYPE_OR, &empty, &all));
      FLT_ERR_JRET(filterResetRangeCtx(cur));
      if (all) {
        break;
      }
    }
  }

  FLT_CHK_JMP(emptyGroups == info->groupNum);

  if (prev->notnull) {
    TAOS_SET_OBJ_ALIGNED(win, TSWINDOW_INITIALIZER);
  } else {
    FLT_ERR_JRET(filterGetRangeNum(prev, &num));

    FLT_CHK_JMP(num < 1);

    if (num > 1) {
      *isStrict = false;
      qDebug("more than one time range, num:%d", num);
    }

    SFilterRange tra;
    FLT_ERR_JRET(filterGetRangeRes(prev, &tra));
    taosSetInt64Aligned(&win->skey, tra.s);
    taosSetInt64Aligned(&win->ekey, tra.e);
    if (FILTER_GET_FLAG(tra.sflag, RANGE_FLG_EXCLUDE)) {
      win->skey++;
    }
    if (FILTER_GET_FLAG(tra.eflag, RANGE_FLG_EXCLUDE)) {
      win->ekey--;
    }
  }

  (void)filterFreeRangeCtx(prev);  // No need to handle the return value.
  (void)filterFreeRangeCtx(tmpc);  // No need to handle the return value.

  qDebug("qFilter time range:[%" PRId64 "]-[%" PRId64 "]", taosGetInt64Aligned(&win->skey),
         taosGetInt64Aligned(&win->ekey));
  return TSDB_CODE_SUCCESS;

_return:

  TAOS_SET_OBJ_ALIGNED(win, TSWINDOW_DESC_INITIALIZER);

  (void)filterFreeRangeCtx(prev);  // No need to handle the return value.
  (void)filterFreeRangeCtx(tmpc);  // No need to handle the return value.

  qDebug("qFilter time range:[%" PRId64 "]-[%" PRId64 "]", taosGetInt64Aligned(&win->skey),
         taosGetInt64Aligned(&win->ekey));

  return code;
}

static int32_t fltSclGetTimeStampDatum(SFltSclPoint *point, SFltSclDatum *d) {
  *d = point->val;
  d->kind = FLT_SCL_DATUM_KIND_INT64;

  if (point->val.kind == FLT_SCL_DATUM_KIND_MAX) {
    (void)getDataMax(point->val.type.type, &(d->i));  //  No need to handle the return value.
  } else if (point->val.kind == FLT_SCL_DATUM_KIND_MIN) {
    (void)getDataMin(point->val.type.type, &(d->i));  //  No need to handle the return value.
  } else if (point->val.kind == FLT_SCL_DATUM_KIND_INT64) {
    if (point->excl) {
      if (point->start) {
        ++d->i;
      } else {
        --d->i;
      }
    }
  } else if (point->val.kind == FLT_SCL_DATUM_KIND_FLOAT64) {
    double v = d->d;
    if (point->excl) {
      if (point->start) {
        d->i = v + 1;
      } else {
        d->i = v - 1;
      }
    } else {
      d->i = v;
    }
  } else if (point->val.kind == FLT_SCL_DATUM_KIND_UINT64) {
    uint64_t v = d->u;
    if (point->excl) {
      if (point->start) {
        d->i = v + 1;
      } else {
        d->i = v - 1;
      }
    } else {
      d->i = v;
    }
  } else {
    qError("unsupported type %d when getting datum from point", d->type.type);
    return TSDB_CODE_FAILED;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t fltSclRangeExprTimeWindow(const SFltSclRangeExpr *expr, STimeWindow *window) {
  TAOS_SET_OBJ_ALIGNED(window, TSWINDOW_INITIALIZER);
  if (NULL == expr) return TSDB_CODE_SUCCESS;
  if (NULL != expr->colNode) {
    if (expr->empty) {
      *window = TSWINDOW_DESC_INITIALIZER;
      return TSDB_CODE_SUCCESS;
    }
    if (TSDB_DATA_TYPE_TIMESTAMP != expr->colNode->node.resType.type ||
        PRIMARYKEY_TIMESTAMP_COL_ID != expr->colNode->colId || !expr->colNode->isPrimTs ||
        0 == taosArrayGetSize(expr->points)) return TSDB_CODE_SUCCESS;
    SFltSclPoint *first = taosArrayGet(expr->points, 0);
    SFltSclPoint *last = taosArrayGetLast(expr->points);
    if (NULL == first || NULL == last) return TSDB_CODE_OUT_OF_RANGE;
    // Even disjoint intervals have a safe outer envelope; AND/OR combine leaf windows below.
    if ((first->val.kind != FLT_SCL_DATUM_KIND_MIN && first->val.kind != FLT_SCL_DATUM_KIND_INT64) ||
        (last->val.kind != FLT_SCL_DATUM_KIND_MAX && last->val.kind != FLT_SCL_DATUM_KIND_INT64)) {
      return TSDB_CODE_SUCCESS;
    }
    // An INT64 point can come from an integer literal compared with the timestamp column.
    if ((first->val.kind == FLT_SCL_DATUM_KIND_INT64 &&
         !IS_SIGNED_NUMERIC_TYPE(first->val.type.type) && first->val.type.type != TSDB_DATA_TYPE_TIMESTAMP) ||
        (last->val.kind == FLT_SCL_DATUM_KIND_INT64 &&
         !IS_SIGNED_NUMERIC_TYPE(last->val.type.type) && last->val.type.type != TSDB_DATA_TYPE_TIMESTAMP)) {
      return TSDB_CODE_SUCCESS;
    }
    int64_t start = first->val.kind == FLT_SCL_DATUM_KIND_MIN ? INT64_MIN : first->val.i;
    int64_t end = last->val.kind == FLT_SCL_DATUM_KIND_MAX ? INT64_MAX : last->val.i;
    if ((first->excl && start == INT64_MAX) || (last->excl && end == INT64_MIN)) {
      // An exclusive limit outside the timestamp domain is an empty interval.
      TAOS_SET_OBJ_ALIGNED(window, TSWINDOW_DESC_INITIALIZER);
      return TSDB_CODE_SUCCESS;
    }
    window->skey = first->excl ? start + 1 : start;
    window->ekey = last->excl ? end - 1 : end;
    return TSDB_CODE_SUCCESS;
  }

  if (LOGIC_COND_TYPE_AND != expr->condType && LOGIC_COND_TYPE_OR != expr->condType) return TSDB_CODE_SUCCESS;
  if (NULL == expr->children || 0 == taosArrayGetSize(expr->children)) return TSDB_CODE_SUCCESS;
  bool firstChild = true;
  for (int32_t i = 0; i < taosArrayGetSize(expr->children); ++i) {
    SFltSclRangeExpr **child = taosArrayGet(expr->children, i);
    if (NULL == child || NULL == *child) return TSDB_CODE_APP_ERROR;
    STimeWindow next;
    int32_t code = fltSclRangeExprTimeWindow(*child, &next);
    if (TSDB_CODE_SUCCESS != code) return code;
    // A child without a usable timestamp bound contributes the full window.
    if (firstChild) {
      *window = next;
      firstChild = false;
    } else if (LOGIC_COND_TYPE_AND == expr->condType) {
      window->skey = TMAX(window->skey, next.skey);
      window->ekey = TMIN(window->ekey, next.ekey);
      if (window->skey > window->ekey) {
        TAOS_SET_OBJ_ALIGNED(window, TSWINDOW_DESC_INITIALIZER);
      }
    } else {
      window->skey = TMIN(window->skey, next.skey);
      window->ekey = TMAX(window->ekey, next.ekey);
    }
  }
  return TSDB_CODE_SUCCESS;
}

/**
   * Extract a time-range window from a filter AST node.
   *
   * This tries to derive a timestamp range from the condition tree (typically a WHERE clause).
   * If a single, strict range can be determined, it is written to `win` and `*isStrict` stays true.
   * If multiple ranges or non-deterministic conditions are found, `*isStrict` is set to false and
   * `win` may be set to a full/unknown window.
   *
   * @param pNode         Filter expression AST root (e.g., WHERE condition).
   * @param win           Output time window (skey/ekey).
   * @param isStrict      Output flag: true if `win` exactly matches the single time range
   *                      in `pNode`, false if only a conservative/unknown range is available.
   *
   * @return TSDB_CODE_SUCCESS on success, otherwise an error code.
 */
int32_t filterGetTimeRange(SNode *pNode, STimeWindow *win, bool *isStrict, bool* hasRemoteNode) {
  SFilterInfo *info = NULL;
  int32_t      code = 0;

  if (nodesExprHasCorrelation(pNode)) {
    TAOS_SET_OBJ_ALIGNED(win, TSWINDOW_INITIALIZER);
    *isStrict = false;
    if (hasRemoteNode) {
      *hasRemoteNode = false;
    }
    return TSDB_CODE_SUCCESS;
  }

  *isStrict = true;

  FLT_ERR_JRET(filterInitFromNode(pNode, &info, FLT_OPTION_NO_REWRITE | FLT_OPTION_TIMESTAMP, NULL));

  if (info->scalarMode) {
    if (NULL != info->sclCtx.orRangeExpr) {
      code = fltSclRangeExprTimeWindow(info->sclCtx.orRangeExpr, win);
      if (TSDB_CODE_OUT_OF_RANGE == code || TSDB_CODE_APP_ERROR == code) {
        TAOS_SET_OBJ_ALIGNED(win, TSWINDOW_INITIALIZER);
        code = TSDB_CODE_SUCCESS;
      }
      FLT_ERR_JRET(code);
      *isStrict = false;
      goto _return;
    }
    if (info->sclCtx.hasOrCondition) {
      // A depth or range-tree budget limit can leave OR without a usable tree.
      // Retain the full window so scan pruning cannot discard matching rows.
      TAOS_SET_OBJ_ALIGNED(win, TSWINDOW_INITIALIZER);
      *isStrict = false;
      goto _return;
    }
    SArray        *colRanges = info->sclCtx.fltSclRange;
    SOperatorNode *optNode = (SOperatorNode *)pNode;
    if (taosArrayGetSize(colRanges) == 1) {
      SFltSclColumnRange *colRange = taosArrayGet(colRanges, 0);
      if (NULL == colRange) {
        FLT_ERR_JRET(TSDB_CODE_OUT_OF_RANGE);
      }
      SArray *points = colRange->points;
      if (taosArrayGetSize(points) == 2) {
        TAOS_SET_OBJ_ALIGNED(win, TSWINDOW_DESC_INITIALIZER);
        SFltSclPoint *startPt = taosArrayGet(points, 0);
        SFltSclPoint *endPt = taosArrayGet(points, 1);
        if (NULL == startPt || NULL == endPt) {
          FLT_ERR_JRET(TSDB_CODE_OUT_OF_RANGE);
        }
        SFltSclDatum start;
        SFltSclDatum end;
        FLT_ERR_JRET(fltSclGetTimeStampDatum(startPt, &start));
        FLT_ERR_JRET(fltSclGetTimeStampDatum(endPt, &end));
        taosSetInt64Aligned(&win->skey, start.i);
        taosSetInt64Aligned(&win->ekey, end.i);
        *isStrict = info->isStrict;
        goto _return;
      } else if (taosArrayGetSize(points) == 0) {
        TAOS_SET_OBJ_ALIGNED(win, TSWINDOW_DESC_INITIALIZER);
        goto _return;
      }
    }
    TAOS_SET_OBJ_ALIGNED(win, TSWINDOW_INITIALIZER);
    *isStrict = false;
    goto _return;
  }

  FLT_ERR_JRET(filterGetTimeRangeImpl(info, win, isStrict));

_return:

  if (hasRemoteNode && info && !(*isStrict)) {
    *hasRemoteNode = info->hasRemoteNode;
  }

  filterFreeInfo(info);

  FLT_RET(code);
}

int32_t filterCalcSemanticTimeRange(const SNode* pCondition, bool allowNonPrimaryTimeColumn,
                                    STimeWindow* pRange) {
  int32_t code = TSDB_CODE_SUCCESS;
  SNode*  pConditionCopy = NULL;
  SNode*  pPrimaryKeyCond = NULL;
  SNode*  pFallbackCond = NULL;
  SNode*  pCalculated = NULL;
  bool    isStrict = false;

  TAOS_SET_OBJ_ALIGNED(pRange, TSWINDOW_INITIALIZER);
  if (NULL == pCondition) {
    return code;
  }
  FLT_ERR_JRET(nodesCloneNode(pCondition, &pConditionCopy));
  FLT_ERR_JRET(filterPartitionCond(&pConditionCopy, &pPrimaryKeyCond, NULL, NULL, NULL));
  if (NULL == pPrimaryKeyCond) {
    if (!allowNonPrimaryTimeColumn) {
      goto _return;
    }
    FLT_ERR_JRET(nodesCloneNode(pCondition, &pFallbackCond));
  }
  SNode* pTimeCond = NULL != pPrimaryKeyCond ? pPrimaryKeyCond : pFallbackCond;
  if (nodesExprHasCorrelation(pTimeCond)) {
    FLT_ERR_JRET(TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  }
  FLT_ERR_JRET(scalarCalculateConstants(pTimeCond, &pCalculated));
  // scalarCalculateConstants takes ownership of pTimeCond, including when it returns the same pointer.
  if (NULL != pPrimaryKeyCond) {
    pPrimaryKeyCond = NULL;
  } else {
    pFallbackCond = NULL;
  }
  if (QUERY_NODE_VALUE != nodeType(pCalculated)) {
    FLT_ERR_JRET(filterGetTimeRange(pCalculated, pRange, &isStrict, NULL));
  }

_return:
  nodesDestroyNode(pConditionCopy);
  nodesDestroyNode(pPrimaryKeyCond);
  nodesDestroyNode(pFallbackCond);
  nodesDestroyNode(pCalculated);
  FLT_RET(code);
}

int32_t filterValidateFillTimeRange(const STimeWindow* pRange, int64_t interval, int8_t intervalUnit,
                                    uint8_t precision, bool allowNoTimeRange) {
  if (TSWINDOW_IS_EQUAL(*pRange, TSWINDOW_INITIALIZER)) {
    return allowNoTimeRange ? TSDB_CODE_SUCCESS : TSDB_CODE_PAR_INVALID_FILL_TIME_RANGE;
  }
  if (TSWINDOW_IS_EQUAL(*pRange, TSWINDOW_DESC_INITIALIZER) || interval <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  uint64_t span = pRange->skey <= pRange->ekey
                      ? (uint64_t)pRange->ekey - (uint64_t)pRange->skey
                      : (uint64_t)pRange->skey - (uint64_t)pRange->ekey;
  int64_t timeRange = span > INT64_MAX ? INT64_MAX : (int64_t)span;
  int64_t intervalRange = interval;
  if (IS_CALENDAR_TIME_DURATION(intervalUnit)) {
    int64_t tickPerDay = convertTimePrecision(MILLISECOND_PER_DAY, TSDB_TIME_PRECISION_MILLI, precision);
    int64_t days = intervalUnit == 'n' ? 30LL : intervalUnit == 'y' ? 365LL : 1LL;
    int64_t scale = days * tickPerDay;
    intervalRange = interval > INT64_MAX / scale ? INT64_MAX : interval * scale;
  }
  if (intervalRange <= 0 || timeRange / intervalRange >= MAX_INTERVAL_TIME_WINDOW) {
    return TSDB_CODE_PAR_INVALID_FILL_TIME_RANGE;
  }
  return TSDB_CODE_SUCCESS;
}

static void fltSwapComparisonOperands(SOperatorNode *op) {
  TSWAP(op->pLeft, op->pRight);
  switch (op->opType) {
    case OP_TYPE_GREATER_THAN:
      op->opType = OP_TYPE_LOWER_THAN;
      break;
    case OP_TYPE_LOWER_THAN:
      op->opType = OP_TYPE_GREATER_THAN;
      break;
    case OP_TYPE_GREATER_EQUAL:
      op->opType = OP_TYPE_LOWER_EQUAL;
      break;
    case OP_TYPE_LOWER_EQUAL:
      op->opType = OP_TYPE_GREATER_EQUAL;
      break;
    default:
      break;
  }
}

EDealRes fltReviseRewriter(SNode **pNode, void *pContext) {
  SFltTreeStat *stat = (SFltTreeStat *)pContext;

  if (QUERY_NODE_LOGIC_CONDITION == nodeType(*pNode)) {
    SLogicConditionNode *node = (SLogicConditionNode *)*pNode;
    SListCell           *cell = node->pParameterList->pHead;
    for (int32_t i = 0; i < node->pParameterList->length; ++i) {
      if (NULL == cell || NULL == cell->pNode) {
        fltError("invalid cell");
        stat->code = TSDB_CODE_QRY_INVALID_INPUT;
        return DEAL_RES_ERROR;
      }

      if ((QUERY_NODE_OPERATOR != nodeType(cell->pNode)) && (QUERY_NODE_LOGIC_CONDITION != nodeType(cell->pNode))) {
        stat->scalarMode = true;
      }

      cell = cell->pNext;
    }
    // NOT and XOR cannot be expressed by the range-only filter groups:
    // NOT needs scalar inversion and XOR needs three-valued NULL handling.
    if (node->condType == LOGIC_COND_TYPE_NOT || node->condType == LOGIC_COND_TYPE_XOR) {
      stat->scalarMode = true;
    }

    return DEAL_RES_CONTINUE;
  }

  if (QUERY_NODE_VALUE == nodeType(*pNode)) {
    SValueNode *valueNode = (SValueNode *)*pNode;
    if (valueNode->placeholderNo >= 1 || valueNode->isNull) {
      stat->scalarMode = true;
      return DEAL_RES_CONTINUE;
    }
    if (IS_DECIMAL_TYPE(valueNode->node.resType.type)) {
      stat->scalarMode = true;
      return DEAL_RES_CONTINUE;
    }
    return DEAL_RES_CONTINUE;
  }

  if (QUERY_NODE_COLUMN == nodeType(*pNode)) {
    SColumnNode *colNode = (SColumnNode *)*pNode;
    stat->precision = colNode->node.resType.precision;
    if (IS_DECIMAL_TYPE(colNode->node.resType.type)) {
      stat->scalarMode = true;
    }
    return DEAL_RES_CONTINUE;
  }

  if (QUERY_NODE_NODE_LIST == nodeType(*pNode)) {
    SNodeListNode *listNode = (SNodeListNode *)*pNode;
    if (QUERY_NODE_VALUE != nodeType(listNode->pNodeList->pHead->pNode)) {
      stat->scalarMode = true;
      return DEAL_RES_CONTINUE;
    }

    SValueNode *valueNode = (SValueNode *)listNode->pNodeList->pHead->pNode;
    uint8_t     type = valueNode->node.resType.type;
    SNode      *node = NULL;
    FOREACH(node, listNode->pNodeList) {
      uint8_t nodeT = ((SExprNode *)node)->resType.type;
      if (type != nodeT || IS_DECIMAL_TYPE(nodeT)) {
        stat->scalarMode = true;
        return DEAL_RES_CONTINUE;
      }
    }

    return DEAL_RES_CONTINUE;
  }

  if (QUERY_NODE_REMOTE_VALUE == nodeType(*pNode) || QUERY_NODE_REMOTE_VALUE_LIST == nodeType(*pNode) ||
      QUERY_NODE_REMOTE_ROW == nodeType(*pNode) || QUERY_NODE_REMOTE_ZERO_ROWS == nodeType(*pNode) ||
      QUERY_NODE_REMOTE_TABLE == nodeType(*pNode)) {
    stat->scalarMode = true;
    stat->info->hasRemoteNode = true;
    return DEAL_RES_CONTINUE;
  }

  if (QUERY_NODE_FUNCTION == nodeType(*pNode)) {
    stat->scalarMode = true;
    return DEAL_RES_CONTINUE;
  }

  if (QUERY_NODE_CASE_WHEN == nodeType(*pNode) || QUERY_NODE_WHEN_THEN == nodeType(*pNode)) {
    stat->scalarMode = true;
    return DEAL_RES_CONTINUE;
  }

  if (QUERY_NODE_OPERATOR == nodeType(*pNode)) {
    SOperatorNode *node = (SOperatorNode *)*pNode;
    if (node->flag & (OPERATOR_FLAG_TIMESTAMP_COMPARE | OPERATOR_FLAG_BINARY_LITERAL_COMPARE)) {
      stat->scalarMode = true;
      if (QUERY_NODE_VALUE == nodeType(node->pLeft) && QUERY_NODE_COLUMN == nodeType(node->pRight)) {
        fltSwapComparisonOperands(node);
      }
      return DEAL_RES_CONTINUE;
    }
    if (!FLT_IS_COMPARISON_OPERATOR(node->opType)) {
      stat->scalarMode = true;
      return DEAL_RES_CONTINUE;
    }

    // NULL-safe equal has its own NULL semantics and must stay in scalar mode.
    // OP_TYPE_IS_NOT_NULL is the upper bound of operators with a columnar fast
    // path; anything after it requires scalar evaluation.
    const EOperatorType scalarModeBoundary = OP_TYPE_IS_NOT_NULL;
    if (node->opType == OP_TYPE_NOT_LIKE || node->opType > scalarModeBoundary || node->opType == OP_TYPE_NOT_EQUAL ||
        node->opType == OP_TYPE_NULL_SAFE_EQUAL) {
      stat->scalarMode = true;
      return DEAL_RES_CONTINUE;
    }

    if (FILTER_GET_FLAG(stat->info->options, FLT_OPTION_TIMESTAMP) && (node->opType >= OP_TYPE_NOT_EQUAL) &&
        (node->opType != OP_TYPE_IS_NULL && node->opType != OP_TYPE_IS_NOT_NULL)) {
      stat->scalarMode = true;
      return DEAL_RES_CONTINUE;
    }

    if (NULL == node->pRight) {
      if (scalarGetOperatorParamNum(node->opType) > 1) {
        fltError("invalid operator, pRight:%p, nodeType:%d, opType:%d", node->pRight, nodeType(node), node->opType);
        stat->code = TSDB_CODE_APP_ERROR;
        return DEAL_RES_ERROR;
      }

      if (QUERY_NODE_COLUMN != nodeType(node->pLeft)) {
        stat->scalarMode = true;
        return DEAL_RES_CONTINUE;
      }

      if (OP_TYPE_IS_TRUE == node->opType || OP_TYPE_IS_FALSE == node->opType || OP_TYPE_IS_UNKNOWN == node->opType ||
          OP_TYPE_IS_NOT_TRUE == node->opType || OP_TYPE_IS_NOT_FALSE == node->opType ||
          OP_TYPE_IS_NOT_UNKNOWN == node->opType) {
        stat->scalarMode = true;
        return DEAL_RES_CONTINUE;
      }
    } else {
      if ((QUERY_NODE_COLUMN != nodeType(node->pLeft)) && (QUERY_NODE_VALUE != nodeType(node->pLeft))) {
        stat->scalarMode = true;
        return DEAL_RES_CONTINUE;
      }

      if ((QUERY_NODE_COLUMN != nodeType(node->pRight)) && (QUERY_NODE_VALUE != nodeType(node->pRight)) &&
          (QUERY_NODE_NODE_LIST != nodeType(node->pRight))) {
        stat->scalarMode = true;
        return DEAL_RES_CONTINUE;
      }

      if (nodeType(node->pLeft) == nodeType(node->pRight)) {
        stat->scalarMode = true;
        return DEAL_RES_CONTINUE;
      }

      if (OP_TYPE_JSON_CONTAINS == node->opType) {
        stat->scalarMode = true;
        return DEAL_RES_CONTINUE;
      }

      if (QUERY_NODE_COLUMN != nodeType(node->pLeft)) {
        fltSwapComparisonOperands(node);
      }

      if ((OP_TYPE_IN == node->opType || OP_TYPE_NOT_IN == node->opType) &&
          QUERY_NODE_NODE_LIST != nodeType(node->pRight)) {
        fltError("invalid IN operator node, rightType:%d", nodeType(node->pRight));
        stat->code = TSDB_CODE_APP_ERROR;
        return DEAL_RES_ERROR;
      }

      SColumnNode *refNode = (SColumnNode *)node->pLeft;
      SExprNode   *exprNode = NULL;
      if (OP_TYPE_IN != node->opType && OP_TYPE_NOT_IN != node->opType) {
        SValueNode *valueNode = (SValueNode *)node->pRight;
        if (FILTER_GET_FLAG(stat->info->options, FLT_OPTION_TIMESTAMP) &&
            TSDB_DATA_TYPE_UBIGINT == valueNode->node.resType.type && valueNode->datum.u <= INT64_MAX) {
          valueNode->node.resType.type = TSDB_DATA_TYPE_BIGINT;
        }
        exprNode = &valueNode->node;
        int32_t type = vectorGetConvertType(refNode->node.resType.type, exprNode->resType.type);
        if (0 != type && type != refNode->node.resType.type) {
          stat->scalarMode = true;
        }
      } else {
        SNodeListNode *listNode = (SNodeListNode *)node->pRight;
        if (LIST_LENGTH(listNode->pNodeList) > 10 || OP_TYPE_NOT_IN == node->opType || listNode->node.hasNull) {
          stat->scalarMode = true;
        }
        int32_t type = refNode->node.resType.type;
        exprNode = &listNode->node;
        SNode *nodeItem = NULL;
        FOREACH(nodeItem, listNode->pNodeList) {
          SValueNode *valueNode = (SValueNode *)nodeItem;
          int32_t     tmp = vectorGetConvertType(type, valueNode->node.resType.type);
          if (tmp != 0) {
            stat->scalarMode = true;
            type = tmp;
          }
        }
        if (IS_NUMERIC_TYPE(type)) {
          exprNode->resType.type = type;
        }
      }
    }

    return DEAL_RES_CONTINUE;
  }

  fltError("invalid node type for filter, type:%d", nodeType(*pNode));

  stat->code = TSDB_CODE_QRY_INVALID_INPUT;

  return DEAL_RES_ERROR;
}

static EDealRes fltNormalizeBuiltinFuncRewriter(SNode **pNode, void *pContext) {
  if (QUERY_NODE_FUNCTION != nodeType(*pNode)) {
    return DEAL_RES_CONTINUE;
  }

  SFunctionNode *pFunc = (SFunctionNode *)*pNode;
  if (pFunc->funcId != 0 && pFunc->funcType != FUNCTION_TYPE_TBNAME) {
    return DEAL_RES_CONTINUE;
  }

  if (FUNCTION_TYPE_TBNAME != pFunc->funcType && 0 != strcmp(pFunc->functionName, "tbname")) {
    return DEAL_RES_CONTINUE;
  }

  int32_t code = fmGetFuncInfo(pFunc, NULL, 0);
  if (TSDB_CODE_SUCCESS != code) {
    *(int32_t *)pContext = code;
    return DEAL_RES_ERROR;
  }

  return DEAL_RES_CONTINUE;
}

int32_t fltReviseNodes(SFilterInfo *pInfo, SNode **pNode, SFltTreeStat *pStat) {
  int32_t code = 0;
  nodesRewriteExprPostOrder(pNode, fltNormalizeBuiltinFuncRewriter, &code);
  FLT_ERR_JRET(code);
  nodesRewriteExprPostOrder(pNode, fltReviseRewriter, (void *)pStat);

  FLT_ERR_JRET(pStat->code);

_return:
  FLT_RET(code);
}

static int32_t fltSclBuildRangePointsForInOper(SFltSclOperator *oper, SArray *points) {
  SNodeListNode *listNode = (SNodeListNode *)oper->valNode;
  SFltSclDatum   minDatum = {.kind = FLT_SCL_DATUM_KIND_INT64, .i = INT64_MAX, .type = oper->colNode->node.resType};
  SFltSclDatum   maxDatum = {.kind = FLT_SCL_DATUM_KIND_INT64, .i = INT64_MIN, .type = oper->colNode->node.resType};
  SNode         *nodeItem = NULL;
  FOREACH(nodeItem, listNode->pNodeList) {
    SValueNode  *valueNode = (SValueNode *)nodeItem;
    SFltSclDatum valDatum;
    FLT_ERR_RET(fltSclBuildDatumFromValueNode(&valDatum, oper->colNode, valueNode));
    if (valDatum.kind == FLT_SCL_DATUM_KIND_NULL) {
      continue;
    }
    if (IS_DECIMAL_TYPE(oper->colNode->node.resType.type)) {
      if (IS_DECIMAL_TYPE(valDatum.type.type)) {
        double v = valDatum.type.type == TSDB_DATA_TYPE_DECIMAL64
                       ? doubleFromDecimal64(&valDatum.i, valDatum.type.precision, valDatum.type.scale)
                       : doubleFromDecimal128(&valDatum.dec, valDatum.type.precision, valDatum.type.scale);
        if (minDatum.kind == FLT_SCL_DATUM_KIND_FLOAT64) {
          minDatum.d = TMIN(v, minDatum.d);
          maxDatum.d = TMAX(v, maxDatum.d);
        } else if (minDatum.kind == FLT_SCL_DATUM_KIND_INT64) {
          minDatum.d = v;
          maxDatum.d = v;
          minDatum.kind = FLT_SCL_DATUM_KIND_FLOAT64;
          maxDatum.kind = FLT_SCL_DATUM_KIND_FLOAT64;
        }
      } else if (valDatum.kind == FLT_SCL_DATUM_KIND_FLOAT64) {
        if (minDatum.kind == FLT_SCL_DATUM_KIND_INT64) {
          minDatum.kind = FLT_SCL_DATUM_KIND_FLOAT64;
          maxDatum.kind = FLT_SCL_DATUM_KIND_FLOAT64;
          minDatum.d = TMIN(valDatum.d, minDatum.d);
          maxDatum.d = TMAX(valDatum.d, maxDatum.d);
        } else {
          minDatum.d = TMIN(valDatum.d, minDatum.d);
          maxDatum.d = TMAX(valDatum.d, maxDatum.d);
        }
      }
      continue;
    }
    if (valueNode->node.resType.type == TSDB_DATA_TYPE_FLOAT || valueNode->node.resType.type == TSDB_DATA_TYPE_DOUBLE) {
      minDatum.i = TMIN(minDatum.i, valDatum.d);
      maxDatum.i = TMAX(maxDatum.i, valDatum.d);
    } else {
      minDatum.i = TMIN(minDatum.i, valDatum.i);
      maxDatum.i = TMAX(maxDatum.i, valDatum.i);
    }
  }
  SFltSclPoint startPt = {.start = true, .excl = false, .val = minDatum};
  SFltSclPoint endPt = {.start = false, .excl = false, .val = maxDatum};
  if (NULL == taosArrayPush(points, &startPt)) {
    FLT_ERR_RET(terrno);
  }
  if (NULL == taosArrayPush(points, &endPt)) {
    FLT_ERR_RET(terrno);
  }
  FLT_RET(0);
}

int32_t fltSclBuildRangePoints(SFltSclOperator *oper, SArray *points) {
  if (NULL != oper->valNode && QUERY_NODE_VALUE == nodeType(oper->valNode) && !oper->valNode->isNull &&
      TSDB_DATA_TYPE_TIMESTAMP == oper->colNode->node.resType.type &&
      TSDB_DATA_TYPE_TIMESTAMP == oper->valNode->node.resType.type &&
      oper->colNode->node.resType.precision != oper->valNode->node.resType.precision) {
    int8_t columnPrecision = oper->colNode->node.resType.precision;
    int8_t valuePrecision = oper->valNode->node.resType.precision;
    SSclTimestampBound bound = {.op = oper->type,
                                .value = oper->valNode->datum.i};
    FLT_ERR_RET(sclNormalizeTimestampBound(columnPrecision, valuePrecision,
                                           &bound));
    if (bound.kind == SCL_BOUND_EMPTY) return TSDB_CODE_SUCCESS;
    SFltSclOperator normalized = *oper;
    if (bound.kind == SCL_BOUND_FULL) {
      normalized.type = OP_TYPE_IS_NOT_NULL;
      normalized.valNode = NULL;
      return fltSclBuildRangePoints(&normalized, points);
    }
    SValueNode normalizedValue = *oper->valNode;
    normalized.type = bound.op;
    normalized.valNode = &normalizedValue;
    normalizedValue.datum.i = bound.value;
    normalizedValue.node.resType.precision = columnPrecision;
    return fltSclBuildRangePoints(&normalized, points);
  }
  switch (oper->type) {
    case OP_TYPE_GREATER_THAN: {
      SFltSclDatum start;
      FLT_ERR_RET(fltSclBuildDatumFromValueNode(&start, oper->colNode, oper->valNode));
      SFltSclPoint startPt = {.start = true, .excl = true, .val = start};
      SFltSclDatum end = {.kind = FLT_SCL_DATUM_KIND_MAX, .type = oper->colNode->node.resType};
      SFltSclPoint endPt = {.start = false, .excl = false, .val = end};
      if (NULL == taosArrayPush(points, &startPt)) {
        FLT_ERR_RET(terrno);
      }
      if (NULL == taosArrayPush(points, &endPt)) {
        FLT_ERR_RET(terrno);
      }
      break;
    }
    case OP_TYPE_GREATER_EQUAL: {
      SFltSclDatum start;
      FLT_ERR_RET(fltSclBuildDatumFromValueNode(&start, oper->colNode, oper->valNode));
      SFltSclPoint startPt = {.start = true, .excl = false, .val = start};
      SFltSclDatum end = {.kind = FLT_SCL_DATUM_KIND_MAX, .type = oper->colNode->node.resType};
      SFltSclPoint endPt = {.start = false, .excl = false, .val = end};
      if (NULL == taosArrayPush(points, &startPt)) {
        FLT_ERR_RET(terrno);
      }
      if (NULL == taosArrayPush(points, &endPt)) {
        FLT_ERR_RET(terrno);
      }
      break;
    }
    case OP_TYPE_LOWER_THAN: {
      SFltSclDatum end;
      FLT_ERR_RET(fltSclBuildDatumFromValueNode(&end, oper->colNode, oper->valNode));
      SFltSclPoint endPt = {.start = false, .excl = true, .val = end};
      SFltSclDatum start = {.kind = FLT_SCL_DATUM_KIND_MIN, .type = oper->colNode->node.resType};
      SFltSclPoint startPt = {.start = true, .excl = false, .val = start};
      if (NULL == taosArrayPush(points, &startPt)) {
        FLT_ERR_RET(terrno);
      }
      if (NULL == taosArrayPush(points, &endPt)) {
        FLT_ERR_RET(terrno);
      }
      break;
    }
    case OP_TYPE_LOWER_EQUAL: {
      SFltSclDatum end;
      FLT_ERR_RET(fltSclBuildDatumFromValueNode(&end, oper->colNode, oper->valNode));
      SFltSclPoint endPt = {.start = false, .excl = false, .val = end};
      SFltSclDatum start = {.kind = FLT_SCL_DATUM_KIND_MIN, .type = oper->colNode->node.resType};
      SFltSclPoint startPt = {.start = true, .excl = false, .val = start};
      if (NULL == taosArrayPush(points, &startPt)) {
        FLT_ERR_RET(terrno);
      }
      if (NULL == taosArrayPush(points, &endPt)) {
        FLT_ERR_RET(terrno);
      }
      break;
    }
    case OP_TYPE_EQUAL: {
      SFltSclDatum valDatum;
      FLT_ERR_RET(fltSclBuildDatumFromValueNode(&valDatum, oper->colNode, oper->valNode));
      SFltSclPoint startPt = {.start = true, .excl = false, .val = valDatum};
      SFltSclPoint endPt = {.start = false, .excl = false, .val = valDatum};
      if (NULL == taosArrayPush(points, &startPt)) {
        FLT_ERR_RET(terrno);
      }
      if (NULL == taosArrayPush(points, &endPt)) {
        FLT_ERR_RET(terrno);
      }
      break;
    }
    case OP_TYPE_NOT_EQUAL: {
      SFltSclDatum valDatum;
      FLT_ERR_RET(fltSclBuildDatumFromValueNode(&valDatum, oper->colNode, oper->valNode));
      {
        SFltSclDatum start = {.kind = FLT_SCL_DATUM_KIND_MIN, .type = oper->colNode->node.resType};
        SFltSclPoint startPt = {.start = true, .excl = false, .val = start};
        SFltSclPoint endPt = {.start = false, .excl = true, .val = valDatum};
        if (NULL == taosArrayPush(points, &startPt)) {
          FLT_ERR_RET(terrno);
        }
        if (NULL == taosArrayPush(points, &endPt)) {
          FLT_ERR_RET(terrno);
        }
      }
      {
        SFltSclPoint startPt = {.start = true, .excl = true, .val = valDatum};
        SFltSclDatum end = {.kind = FLT_SCL_DATUM_KIND_MAX, .type = oper->colNode->node.resType};
        SFltSclPoint endPt = {.start = false, .excl = false, .val = end};
        if (NULL == taosArrayPush(points, &startPt)) {
          FLT_ERR_RET(terrno);
        }
        if (NULL == taosArrayPush(points, &endPt)) {
          FLT_ERR_RET(terrno);
        }
      }
      break;
    }
    case OP_TYPE_IS_NULL: {
      SFltSclDatum nullDatum = {.kind = FLT_SCL_DATUM_KIND_NULL};
      SFltSclPoint startPt = {.start = true, .excl = false, .val = nullDatum};
      SFltSclPoint endPt = {.start = false, .excl = false, .val = nullDatum};
      if (NULL == taosArrayPush(points, &startPt)) {
        FLT_ERR_RET(terrno);
      }
      if (NULL == taosArrayPush(points, &endPt)) {
        FLT_ERR_RET(terrno);
      }
      break;
    }
    case OP_TYPE_IS_NOT_NULL: {
      SFltSclDatum minDatum = {.kind = FLT_SCL_DATUM_KIND_MIN, .type = oper->colNode->node.resType};
      SFltSclPoint startPt = {.start = true, .excl = false, .val = minDatum};
      SFltSclDatum maxDatum = {.kind = FLT_SCL_DATUM_KIND_MAX, .type = oper->colNode->node.resType};
      SFltSclPoint endPt = {.start = false, .excl = false, .val = maxDatum};
      if (NULL == taosArrayPush(points, &startPt)) {
        FLT_ERR_RET(terrno);
      }
      if (NULL == taosArrayPush(points, &endPt)) {
        FLT_ERR_RET(terrno);
      }
      break;
    }
    case OP_TYPE_IN: {
      FLT_ERR_RET(fltSclBuildRangePointsForInOper(oper, points));
      break;
    }
    default: {
      qError("unsupported operator type: %d when building range points", oper->type);
      break;
    }
  }
  return TSDB_CODE_SUCCESS;
}

// TODO: process DNF composed of CNF
static int32_t fltSclProcessCNF(SFilterInfo *pInfo, SArray *sclOpListCNF, SArray *colRangeList) {
  pInfo->isStrict = true;
  size_t sz = taosArrayGetSize(sclOpListCNF);
  for (int32_t i = 0; i < sz; ++i) {
    SFltSclOperator *sclOper = taosArrayGet(sclOpListCNF, i);
    if (NULL == sclOper) {
      FLT_ERR_RET(TSDB_CODE_OUT_OF_RANGE);
    }

    SFltSclColumnRange *colRange = NULL;
    FLT_ERR_RET(fltSclGetOrCreateColumnRange(sclOper->colNode, colRangeList, &colRange));
    SArray *points = taosArrayInit(4, sizeof(SFltSclPoint));
    if (NULL == points) {
      FLT_ERR_RET(terrno);
    }
    int32_t code = fltSclBuildRangePoints(sclOper, points);
    if (code != 0) {
      taosArrayDestroy(points);
      FLT_ERR_RET(code);
    }
    if (0 == taosArrayGetSize(points)) {
      taosArrayDestroy(colRange->points);
      colRange->points = points;
      return TSDB_CODE_SUCCESS;
    }
    if (taosArrayGetSize(colRange->points) != 0) {
      SArray *merged = taosArrayInit(4, sizeof(SFltSclPoint));
      if (NULL == merged) {
        FLT_ERR_RET(terrno);
      }
      FLT_ERR_RET(fltSclIntersect(colRange->points, points, merged));
      taosArrayDestroy(colRange->points);
      taosArrayDestroy(points);
      colRange->points = merged;
      if (merged->size == 0) {
        return TSDB_CODE_SUCCESS;
      }
    } else {
      taosArrayDestroy(colRange->points);
      colRange->points = points;
    }
    if (sclOper->type == OP_TYPE_IN) {
      pInfo->isStrict = false;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static bool fltSclIsCollectableNode(SNode *pNode) {
  if (nodeType(pNode) != QUERY_NODE_OPERATOR || nodesExprHasCorrelation(pNode)) {
    return false;
  }

  SOperatorNode *pOper = (SOperatorNode *)pNode;
  if (pOper->flag & OPERATOR_FLAG_BINARY_LITERAL_COMPARE) return false;
  if ((pOper->flag & OPERATOR_FLAG_TIMESTAMP_COMPARE) &&
      (QUERY_NODE_COLUMN != nodeType(pOper->pLeft) || QUERY_NODE_VALUE != nodeType(pOper->pRight) ||
       pOper->opType == OP_TYPE_IN || pOper->opType == OP_TYPE_NOT_IN)) return false;
  if (pOper->pLeft == NULL || pOper->pRight == NULL) {
    return false;
  }

  if (!(pOper->opType == OP_TYPE_GREATER_THAN || pOper->opType == OP_TYPE_GREATER_EQUAL ||
        pOper->opType == OP_TYPE_LOWER_THAN || pOper->opType == OP_TYPE_LOWER_EQUAL ||
        pOper->opType == OP_TYPE_NOT_EQUAL || pOper->opType == OP_TYPE_EQUAL || pOper->opType == OP_TYPE_IN)) {
    return false;
  }

  if (!((nodeType(pOper->pLeft) == QUERY_NODE_COLUMN && nodeType(pOper->pRight) == QUERY_NODE_VALUE) ||
        (nodeType(pOper->pLeft) == QUERY_NODE_COLUMN && nodeType(pOper->pRight) == QUERY_NODE_NODE_LIST))) {
    return false;
  }
  return true;
}

enum { FLT_SCL_OR_DEPTH_LIMIT = 128, FLT_SCL_RANGE_EXPR_BUDGET = 128 };

static bool fltSclHasOrCondition(const SNode *node, int32_t depth) {
  if (NULL == node) return false;
  if (depth >= FLT_SCL_OR_DEPTH_LIMIT) {
    qDebug("scalar OR detection depth limit reached; attempting conservative range construction");
    return true;
  }
  if (QUERY_NODE_LOGIC_CONDITION != nodeType(node)) return false;
  const SLogicConditionNode *logic = (const SLogicConditionNode *)node;
  if (LOGIC_COND_TYPE_OR == logic->condType) return true;
  if (LOGIC_COND_TYPE_AND != logic->condType) return false;
  SNode *child = NULL;
  FOREACH(child, logic->pParameterList) {
    if (fltSclHasOrCondition(child, depth + 1)) return true;
  }
  return false;
}

// Ordinary query snapshots are immutable for the lifetime of the sub-job context.
// Never fetch here: an empty scan need not evaluate a scalar subquery at all.
typedef struct {
  void                *task;
  FltPeekRemoteResult  peek;
  int32_t              endpoints;
  bool                 pending;
} SFltRemoteBuild;

static const SNode *fltRemoteResult(const SNode *node, SFltRemoteBuild *build) {
  int32_t index;
  ENodeType expected = nodeType(node);
  switch (expected) {
    case QUERY_NODE_VALUE:
      return node;
    case QUERY_NODE_REMOTE_VALUE:
      expected = QUERY_NODE_VALUE;
      index = ((const SRemoteValueNode *)node)->subQIdx;
      break;
    case QUERY_NODE_REMOTE_ROW: {
      const SRemoteRowNode *row = (const SRemoteRowNode *)node;
      if (row->valSet) return node;
      index = row->subQIdx;
      break;
    }
    case QUERY_NODE_REMOTE_VALUE_LIST: {
      const SRemoteValueListNode *list = (const SRemoteValueListNode *)node;
      if (!(list->flag & VALUELIST_FLAG_VAL_UNSET)) return node;
      index = list->subQIdx;
      break;
    }
    default:
      return NULL;
  }
  const SNode *result = build->peek ? build->peek(build->task, index) : NULL;
  if (result == NULL) build->pending = true;
  return result && nodeType(result) == expected ? result : NULL;
}

// Normalize only the copy used to derive bounds. Scalar evaluation still sees the original operands.
static SOperatorNode fltRemoteColumnComparison(const SOperatorNode *op) {
  SOperatorNode cmp = *op;
  if (cmp.pRight && nodeType(cmp.pRight) == QUERY_NODE_COLUMN && cmp.pLeft &&
      (nodeType(cmp.pLeft) == QUERY_NODE_VALUE || nodeType(cmp.pLeft) == QUERY_NODE_REMOTE_VALUE) &&
      cmp.opType >= OP_TYPE_GREATER_THAN && cmp.opType <= OP_TYPE_NOT_EQUAL) {
    fltSwapComparisonOperands(&cmp);
  }
  return cmp;
}

// Check every sibling before deriving any new range. An unevaluated remote,
// a conversion that can fail, or an arbitrary function must still run.
static bool fltRemoteTreeReady(SNode *node, SFltRemoteBuild *build, int32_t *budget) {
  if (!node || --*budget < 0) return false;
  if (nodeType(node) == QUERY_NODE_LOGIC_CONDITION) {
    SLogicConditionNode *logic = (SLogicConditionNode *)node;
    if (logic->condType != LOGIC_COND_TYPE_AND && logic->condType != LOGIC_COND_TYPE_OR &&
        !(logic->condType == LOGIC_COND_TYPE_NOT && LIST_LENGTH(logic->pParameterList) == 1)) return false;
    SNode *child = NULL;
    FOREACH(child, logic->pParameterList) {
      if (!fltRemoteTreeReady(child, build, budget)) return false;
    }
    return true;
  }
  if (nodeType(node) != QUERY_NODE_OPERATOR) return false;
  SOperatorNode op = fltRemoteColumnComparison((SOperatorNode *)node);
  if (!op.pLeft || nodeType(op.pLeft) != QUERY_NODE_COLUMN) return false;
  SColumnNode *col = (SColumnNode *)op.pLeft;
  if (col->colType != COLUMN_TYPE_COLUMN) return false;
  if (op.opType == OP_TYPE_IS_NULL || op.opType == OP_TYPE_IS_NOT_NULL) {
    return true;
  }
  if (op.opType < OP_TYPE_GREATER_THAN || op.opType > OP_TYPE_NOT_IN || !op.pRight) return false;
  const SNode *result = fltRemoteResult(op.pRight, build);
  if (!result) return false;
  SDataType colType = col->node.resType, type = ((const SExprNode *)result)->resType;
  SDataType consumer = ((const SExprNode *)op.pRight)->resType;
  if (type.type != consumer.type || type.precision != consumer.precision || type.scale != consumer.scale) return false;
  if ((op.opType == OP_TYPE_IN || op.opType == OP_TYPE_NOT_IN) !=
      (nodeType(result) == QUERY_NODE_REMOTE_VALUE_LIST)) return false;
  if (nodeType(result) == QUERY_NODE_REMOTE_ROW && op.opType > OP_TYPE_LOWER_EQUAL) return false;
  if (nodeType(result) == QUERY_NODE_VALUE &&
      (((const SValueNode *)result)->flag & (VALUE_FLAG_VAL_UNSET | VALUE_FLAG_DEFERRED_QUERY_TIME))) return false;
  if (IS_SIGNED_NUMERIC_TYPE(colType.type) && IS_SIGNED_NUMERIC_TYPE(type.type)) return true;
  return colType.type == type.type && (IS_NUMERIC_TYPE(type.type) || type.type == TSDB_DATA_TYPE_TIMESTAMP) &&
         colType.precision == type.precision && colType.scale == type.scale;
}

static EOperatorType fltNegateCompare(EOperatorType type) {
  switch (type) {
    case OP_TYPE_EQUAL:         return OP_TYPE_NOT_EQUAL;
    case OP_TYPE_NOT_EQUAL:     return OP_TYPE_EQUAL;
    case OP_TYPE_GREATER_THAN:  return OP_TYPE_LOWER_EQUAL;
    case OP_TYPE_GREATER_EQUAL: return OP_TYPE_LOWER_THAN;
    case OP_TYPE_LOWER_THAN:    return OP_TYPE_GREATER_EQUAL;
    case OP_TYPE_LOWER_EQUAL:   return OP_TYPE_GREATER_THAN;
    case OP_TYPE_IN:            return OP_TYPE_NOT_IN;
    case OP_TYPE_NOT_IN:        return OP_TYPE_IN;
    case OP_TYPE_IS_NULL:       return OP_TYPE_IS_NOT_NULL;
    default:                    return OP_TYPE_IS_NULL;
  }
}

static int32_t fltPushBound(SArray *points, SFltSclDatum value, bool start, bool excl) {
  SFltSclPoint point = {.val = value, .start = start, .excl = excl};
  return taosArrayPush(points, &point) ? TSDB_CODE_SUCCESS : terrno;
}

static int32_t fltCompareHashBound(const void *a, const void *b) {
  return fltSclCompareDatum((SFltSclDatum *)a, (SFltSclDatum *)b);
}

// Hash keys use native widths, while block SMA widens narrow integers to eight bytes.
static int32_t fltRemoteKeyDatum(SDataType type, const void *key, SFltSclDatum *datum) {
  uint64_t buf[2] = {0};
  memcpy(buf, key, tDataTypes[type.type].bytes);
  datum->type = type;
  if (IS_SIGNED_NUMERIC_TYPE(type.type)) {
    datum->kind = FLT_SCL_DATUM_KIND_INT64;
    GET_TYPED_DATA(datum->i, int64_t, type.type, buf, 0);
  } else if (IS_UNSIGNED_NUMERIC_TYPE(type.type)) {
    datum->kind = FLT_SCL_DATUM_KIND_UINT64;
    GET_TYPED_DATA(datum->u, uint64_t, type.type, buf, 0);
  } else {
    return fltSclBuildDatumFromBlockSmaValue(datum, type.type, buf);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t fltRemoteListPoints(const SRemoteValueListNode *list, SColumnNode *col, EOperatorType op,
                                   bool negative, SFltRemoteBuild *build, SFltSclRangeExpr *expr) {
  if (!list->hasValue) {
    expr->empty = op == OP_TYPE_IN;
    return TSDB_CODE_SUCCESS;
  }
  SDataType type = col->node.resType;
  // A shared producer may have used a different comparison domain or lost
  // keys to overflow. Never infer distinctness from either hash in that case.
  if ((!list->hasNull && !list->hasNotNull) || list->droppedKey || list->otherKeyType || list->pHashFilterOthers ||
      type.type != list->filterValueType ||
      (IS_DECIMAL_TYPE(type.type) && type.scale != getScaleFromTypeMod(type.type, list->filterValueTypeMod))) {
    return TSDB_CODE_SUCCESS;
  }
  if (!list->hasNotNull || (op == OP_TYPE_NOT_IN && list->hasNull)) {
    expr->empty = true;
    return TSDB_CODE_SUCCESS;
  }
  int32_t keyCount = taosHashGetSize(list->pHashFilter);
  if (keyCount == 0) {
    return TSDB_CODE_SUCCESS;
  }
  if (negative && keyCount > 1) {
    // With two distinct keys, = ALL matches no row and != ANY matches every non-NULL row.
    expr->empty = op == OP_TYPE_NOT_IN;
    return TSDB_CODE_SUCCESS;
  }

  // After the multi-key case above, = ALL and != ANY reduce to a single-key comparison.
  bool matchIncludedKeys = negative ? op == OP_TYPE_NOT_IN : op == OP_TYPE_IN;
  SFltSclDatum min = {.kind = FLT_SCL_DATUM_KIND_MIN, .type = type};
  SFltSclDatum max = {.kind = FLT_SCL_DATUM_KIND_MAX, .type = type};
  if (matchIncludedKeys) {
    if (list->bounds.type != type.type) return TSDB_CODE_SUCCESS;
    FLT_ERR_RET(fltRemoteKeyDatum(type, list->bounds.min, &min));
    FLT_ERR_RET(fltRemoteKeyDatum(type, list->bounds.max, &max));
    FLT_ERR_RET(fltPushBound(expr->points, min, true, false));
    return fltPushBound(expr->points, max, false, false);
  }
  // Two outer endpoints and two open endpoints per excluded key.
  if (build->endpoints < 2 || keyCount > (build->endpoints - 2) / 2) return TSDB_CODE_SUCCESS;
  SArray *excluded = taosArrayInit(keyCount, sizeof(SFltSclDatum));
  if (!excluded) return terrno;
  int32_t code = TSDB_CODE_SUCCESS;
  void *it = NULL;
  while ((it = taosHashIterate(list->pHashFilter, it))) {
    size_t len = 0;
    const void *key = taosHashGetKey(it, &len);
    if (!key || len != tDataTypes[type.type].bytes) goto done;
    SFltSclDatum datum = {0};
    code = fltRemoteKeyDatum(type, key, &datum);
    if (code) goto done;
    if (!taosArrayPush(excluded, &datum)) {
      code = terrno;
      goto done;
    }
  }
  build->endpoints -= 2 + 2 * keyCount;
  taosArraySort(excluded, fltCompareHashBound);
  code = fltPushBound(expr->points, min, true, false);
  for (int32_t i = 0; i < keyCount && !code; ++i) {
    SFltSclDatum *v = taosArrayGet(excluded, i);
    code = fltPushBound(expr->points, *v, false, true);
    if (!code) code = fltPushBound(expr->points, *v, true, true);
  }
  if (!code) code = fltPushBound(expr->points, max, false, false);
done:
  if (it) taosHashCancelIterate(list->pHashFilter, it);
  taosArrayDestroy(excluded);
  return code;
}

static int32_t fltRemoteLeafPoints(SOperatorNode *op, bool negate, SFltRemoteBuild *build, SFltSclRangeExpr *expr) {
  if (op->flag & (OPERATOR_FLAG_TIMESTAMP_COMPARE | OPERATOR_FLAG_BINARY_LITERAL_COMPARE)) return TSDB_CODE_SUCCESS;
  SColumnNode *col = (SColumnNode *)op->pLeft;
  SFltSclOperator range = {.colNode = col, .type = negate ? fltNegateCompare(op->opType) : op->opType};
  if (range.type == OP_TYPE_IS_NULL || range.type == OP_TYPE_IS_NOT_NULL) {
    // JSON values can encode NULL in their payload as well as in the column bitmap.
    if (col->node.resType.type == TSDB_DATA_TYPE_JSON) return TSDB_CODE_SUCCESS;
    expr->nullTest = range.type;
    return fltSclBuildRangePoints(&range, expr->points);
  }
  // Block min/max cannot establish the absence of NaN in floating point data.
  if (IS_FLOAT_TYPE(col->node.resType.type)) return TSDB_CODE_SUCCESS;
  const SNode *result = fltRemoteResult(op->pRight, build);
  if (!result) return TSDB_CODE_SUCCESS;
  if (nodeType(result) == QUERY_NODE_REMOTE_VALUE_LIST) {
    return fltRemoteListPoints((const SRemoteValueListNode *)result, col, range.type,
                               op->flag & OPERATOR_FLAG_NEGATIVE_OP, build, expr);
  }
  SValueNode value = *(const SValueNode *)result;
  if (nodeType(result) == QUERY_NODE_REMOTE_ROW) {
    const SRemoteRowNode *row = (const SRemoteRowNode *)result;
    bool greater = range.type == OP_TYPE_GREATER_THAN || range.type == OP_TYPE_GREATER_EQUAL;
    bool any = greater == ((const SRemoteRowNode *)op->pRight)->isMinVal;
    if (!row->hasValue) {
      expr->empty = any;
      return TSDB_CODE_SUCCESS;
    }
    if (!any && row->hasNull) {
      expr->empty = true;
      return TSDB_CODE_SUCCESS;
    }
  }
  if (value.isNull) {
    expr->empty = true;
    return TSDB_CODE_SUCCESS;
  }
  // Narrow unsigned values can be sign extended in SValueNode.datum. The row
  // evaluator reads the native width, so canonicalize to that same value.
  if (IS_UNSIGNED_NUMERIC_TYPE(value.node.resType.type) && tDataTypes[value.node.resType.type].bytes < sizeof(uint64_t)) {
    value.datum.u &= UINT64_MAX >> (8 * (sizeof(uint64_t) - tDataTypes[value.node.resType.type].bytes));
  }
  range.valNode = &value;
  return fltSclBuildRangePoints(&range, expr->points);
}

static int32_t fltAddRangeChild(SFltSclRangeExpr *parent, SFltSclRangeExpr *child, bool intersectColumns) {
  if (intersectColumns && parent->condType == LOGIC_COND_TYPE_AND && child->colNode) {
    for (int32_t i = 0; i < taosArrayGetSize(parent->children); ++i) {
      SFltSclRangeExpr *other = taosArrayGetP(parent->children, i);
      if (!other->colNode || other->colNode->colId != child->colNode->colId) continue;
      if (!other->empty && !child->empty) {
        SArray *points = taosArrayInit(4, sizeof(SFltSclPoint));
        if (!points) return terrno;
        int32_t code = fltSclIntersect(other->points, child->points, points);
        if (code) {
          taosArrayDestroy(points);
          return code;
        }
        taosArrayDestroy(other->points);
        other->points = points;
      }
      other->empty |= child->empty || !taosArrayGetSize(other->points);
      if (other->nullTest != child->nullTest) other->nullTest = 0;
      fltSclFreeRangeExpr(child);
      return TSDB_CODE_SUCCESS;
    }
  }
  return taosArrayPush(parent->children, &child) ? TSDB_CODE_SUCCESS : terrno;
}

static int32_t fltSclBuildRangeExpr(SNode *node, int32_t *budget, SFltRemoteBuild *remote, bool negate,
                                    SFltSclRangeExpr **output) {
  if (NULL == node || NULL == budget || NULL == output) return TSDB_CODE_INVALID_PARA;
  *output = NULL;
  if (!remote && QUERY_NODE_LOGIC_CONDITION != nodeType(node) && !fltSclIsCollectableNode(node)) {
    return TSDB_CODE_SUCCESS;
  }
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(node)) {
    ELogicConditionType type = ((SLogicConditionNode *)node)->condType;
    if (remote && type == LOGIC_COND_TYPE_NOT) {
      return fltSclBuildRangeExpr(nodesListGetNode(((SLogicConditionNode *)node)->pParameterList, 0),
                                  budget, remote, !negate, output);
    }
    if (LOGIC_COND_TYPE_AND != type && LOGIC_COND_TYPE_OR != type) return TSDB_CODE_SUCCESS;
  } else if (!remote) {
    SOperatorNode *op = (SOperatorNode *)node;
    if (OP_TYPE_IN == op->opType || QUERY_NODE_COLUMN != nodeType(op->pLeft) ||
        QUERY_NODE_VALUE != nodeType(op->pRight)) return TSDB_CODE_SUCCESS;
    SColumnNode *col = (SColumnNode *)op->pLeft;
    SValueNode *val = (SValueNode *)op->pRight;
    if (((PRIMARYKEY_TIMESTAMP_COL_ID == col->colId || col->isPrimTs) &&
         TSDB_DATA_TYPE_TIMESTAMP != col->node.resType.type) ||
        val->isNull || (val->flag & (VALUE_FLAG_VAL_UNSET | VALUE_FLAG_DEFERRED_QUERY_TIME)) ||
        !(IS_NUMERIC_TYPE(col->node.resType.type) || TSDB_DATA_TYPE_TIMESTAMP == col->node.resType.type)) {
      return TSDB_CODE_SUCCESS;
    }
    // The range helper parses string literals as integers for ordinary numeric
    // columns, while row evaluation may parse them as floating point values.
    // A DECIMAL literal on such a column also has no supported datum conversion.
    int8_t valueType = val->node.resType.type;
    if ((!IS_DECIMAL_TYPE(col->node.resType.type) &&
         !((IS_NUMERIC_TYPE(valueType) && !IS_DECIMAL_TYPE(valueType)) ||
           valueType == TSDB_DATA_TYPE_BOOL || valueType == TSDB_DATA_TYPE_TIMESTAMP)) ||
        (IS_DECIMAL_TYPE(col->node.resType.type) &&
         !(IS_NUMERIC_TYPE(valueType) || valueType == TSDB_DATA_TYPE_BOOL ||
           valueType == TSDB_DATA_TYPE_TIMESTAMP || valueType == TSDB_DATA_TYPE_VARCHAR))) {
      return TSDB_CODE_SUCCESS;
    }
  }
  if (*budget <= 0) {
    qDebug("scalar OR range expression node budget exhausted");
    return TSDB_CODE_SUCCESS;
  }
  --*budget;

  if (QUERY_NODE_LOGIC_CONDITION == nodeType(node)) {
    SLogicConditionNode *logic = (SLogicConditionNode *)node;
    SFltSclRangeExpr *expr = taosMemoryCalloc(1, sizeof(*expr));
    if (NULL == expr) return terrno;
    expr->condType = logic->condType;
    if (negate) expr->condType = logic->condType == LOGIC_COND_TYPE_AND ? LOGIC_COND_TYPE_OR : LOGIC_COND_TYPE_AND;
    expr->children = taosArrayInit(TMIN(LIST_LENGTH(logic->pParameterList), 4), sizeof(SFltSclRangeExpr *));
    if (NULL == expr->children) {
      fltSclFreeRangeExpr(expr);
      return terrno;
    }
    SNode *childNode = NULL;
    FOREACH(childNode, logic->pParameterList) {
      SFltSclRangeExpr *child = NULL;
      int32_t code = fltSclBuildRangeExpr(childNode, budget, remote, negate, &child);
      if (TSDB_CODE_SUCCESS != code) {
        fltSclFreeRangeExpr(expr);
        return code;
      }
      if (NULL == child) {
        if (LOGIC_COND_TYPE_OR == expr->condType) {
          // Every OR arm must be represented before a block or time window can be pruned.
          fltSclFreeRangeExpr(expr);
          return TSDB_CODE_SUCCESS;
        }
        // A dropped AND term contributes no block constraint and a full time window.
        continue;
      }
      code = fltAddRangeChild(expr, child, remote != NULL);
      if (code) {
        fltSclFreeRangeExpr(child);
        fltSclFreeRangeExpr(expr);
        return code;
      }
    }
    if (0 == taosArrayGetSize(expr->children)) {
      fltSclFreeRangeExpr(expr);
      return TSDB_CODE_SUCCESS;
    }
    *output = expr;
    return TSDB_CODE_SUCCESS;
  }

  SOperatorNode *op = (SOperatorNode *)node;
  SOperatorNode normalized;
  if (remote) {
    normalized = fltRemoteColumnComparison(op);
    op = &normalized;
  }
  SFltSclRangeExpr *expr = taosMemoryCalloc(1, sizeof(*expr));
  if (NULL == expr) return terrno;
  SNode *colNode = NULL;
  int32_t code = nodesCloneNode(op->pLeft, &colNode);
  if (TSDB_CODE_SUCCESS != code) {
    fltSclFreeRangeExpr(expr);
    return code;
  }
  expr->colNode = (SColumnNode *)colNode;
  expr->points = taosArrayInit(4, sizeof(SFltSclPoint));
  if (NULL == expr->points) {
    fltSclFreeRangeExpr(expr);
    return terrno;
  }
  SFltSclOperator rangeOp = {.colNode = (SColumnNode *)op->pLeft,
                            .valNode = (SValueNode *)op->pRight, .type = op->opType};
  code = remote ? fltRemoteLeafPoints(op, negate, remote, expr) : fltSclBuildRangePoints(&rangeOp, expr->points);
  if (TSDB_CODE_SUCCESS != code) {
    fltSclFreeRangeExpr(expr);
    return code;
  }
  if (!expr->empty && 0 == taosArrayGetSize(expr->points)) {
    fltSclFreeRangeExpr(expr);
    return TSDB_CODE_SUCCESS;
  }
  *output = expr;
  return TSDB_CODE_SUCCESS;
}

void filterInvalidateRemoteRange(SFilterInfo *info) {
  if (!info) return;
  fltSclFreeRangeExpr(info->sclCtx.remoteRange);
  info->sclCtx.remoteRange = NULL;
  info->sclCtx.remoteContext = NULL;
  info->sclCtx.remoteRangePrepared = false;
}

int32_t filterPrepareRemoteRange(SFilterInfo *info, void *ctx, FltPeekRemoteResult peek, STimeWindow *window) {
  if (!info || !info->hasRemoteNode || !info->scalarMode || info->pStreamRtInfo) return TSDB_CODE_SUCCESS;
  SFltScalarCtx *scl = &info->sclCtx;
  if (scl->remoteContext != ctx) filterInvalidateRemoteRange(info);
  if (!scl->remoteRangePrepared) {
    SFltRemoteBuild build = {.task = ctx, .peek = peek, .endpoints = 128};
    int32_t budget = FLT_SCL_RANGE_EXPR_BUDGET;
    scl->remoteWindow = TSWINDOW_INITIALIZER;
    if (fltRemoteTreeReady(scl->node, &build, &budget)) {
      budget = FLT_SCL_RANGE_EXPR_BUDGET;
      SFltSclRangeExpr *expr = NULL;
      FLT_ERR_RET(fltSclBuildRangeExpr(scl->node, &budget, &build, false, &expr));
      int32_t code = fltSclRangeExprTimeWindow(expr, &scl->remoteWindow);
      if (code) {
        fltSclFreeRangeExpr(expr);
        return code;
      }
      scl->remoteRange = expr;
    }
    scl->remoteRangePrepared = !build.pending;
    scl->remoteContext = ctx;
  }
  if (window && scl->remoteRange) {
    window->skey = TMAX(window->skey, scl->remoteWindow.skey);
    window->ekey = TMIN(window->ekey, scl->remoteWindow.ekey);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t fltSclCollectOperatorFromNode(SNode *pNode, SArray *sclOpList) {
  if (!fltSclIsCollectableNode(pNode)) {
    return TSDB_CODE_SUCCESS;
  }

  SOperatorNode *pOper = (SOperatorNode *)pNode;

  SExprNode *pLeft = (SExprNode *)pOper->pLeft;
  if (IS_NUMERIC_TYPE(pLeft->resType.type) || pLeft->resType.type == TSDB_DATA_TYPE_TIMESTAMP) {
    SNode  *pLeft = NULL, *pRight = NULL;
    int32_t code = nodesCloneNode(pOper->pLeft, &pLeft);
    if (TSDB_CODE_SUCCESS != code) {
      FLT_ERR_RET(code);
    }
    code = nodesCloneNode(pOper->pRight, &pRight);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode(pLeft);
      FLT_ERR_RET(code);
    }
    SFltSclOperator sclOp = {.colNode = (SColumnNode *)pLeft, .valNode = (SValueNode *)pRight, .type = pOper->opType};
    if (NULL == taosArrayPush(sclOpList, &sclOp)) {
      nodesDestroyNode(pLeft);
      nodesDestroyNode(pRight);
      FLT_ERR_RET(terrno);
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t fltSclCollectOperatorsFromAndNode(SNode *pNode, SArray *sclOpList) {
  if (NULL == pNode) {
    return TSDB_CODE_SUCCESS;
  }

  if (nodeType(pNode) == QUERY_NODE_OPERATOR) {
    return fltSclCollectOperatorFromNode(pNode, sclOpList);
  }

  if (nodeType(pNode) != QUERY_NODE_LOGIC_CONDITION) {
    return TSDB_CODE_SUCCESS;
  }

  SLogicConditionNode *pLogicCond = (SLogicConditionNode *)pNode;
  if (pLogicCond->condType != LOGIC_COND_TYPE_AND) {
    return TSDB_CODE_SUCCESS;
  }

  SNode *pExpr = NULL;
  FOREACH(pExpr, pLogicCond->pParameterList) {
    FLT_ERR_RET(fltSclCollectOperatorsFromAndNode(pExpr, sclOpList));
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t fltSclCollectOperatorsFromLogicCond(SNode *pNode, SArray *sclOpList, bool requireFullCondition) {
  if (nodeType(pNode) != QUERY_NODE_LOGIC_CONDITION) {
    return TSDB_CODE_SUCCESS;
  }
  SLogicConditionNode *pLogicCond = (SLogicConditionNode *)pNode;
  if (pLogicCond->condType != LOGIC_COND_TYPE_AND) {
    return TSDB_CODE_SUCCESS;
  }

  // A strict time range may replace the original condition, so it must cover every AND term.
  if (requireFullCondition) {
    SNode *pExpr = NULL;
    FOREACH(pExpr, pLogicCond->pParameterList) {
      if (!fltSclIsCollectableNode(pExpr)) {
        return TSDB_CODE_SUCCESS;
      }
    }
    FOREACH(pExpr, pLogicCond->pParameterList) { FLT_ERR_RET(fltSclCollectOperatorFromNode(pExpr, sclOpList)); }
    return TSDB_CODE_SUCCESS;
  }

  return fltSclCollectOperatorsFromAndNode(pNode, sclOpList);
}

static int32_t fltSclCollectOperators(SNode *pNode, SArray *sclOpList, bool requireFullCondition) {
  if (nodeType(pNode) == QUERY_NODE_OPERATOR) {
    FLT_ERR_RET(fltSclCollectOperatorFromNode(pNode, sclOpList));
  } else if (nodeType(pNode) == QUERY_NODE_LOGIC_CONDITION) {
    FLT_ERR_RET(fltSclCollectOperatorsFromLogicCond(pNode, sclOpList, requireFullCondition));
  }
  return TSDB_CODE_SUCCESS;
}

int32_t fltOptimizeNodes(SFilterInfo *pInfo, SNode **pNode) {
  if (NULL == pInfo || NULL == pNode || NULL == *pNode) return TSDB_CODE_INVALID_PARA;
  SArray *sclOpList = taosArrayInit(16, sizeof(SFltSclOperator));
  SArray *colRangeList = NULL;
  int32_t code = TSDB_CODE_SUCCESS;
  if (NULL == sclOpList) {
    FLT_ERR_RET(terrno);
  }
  fltSclFreeRangeExpr(pInfo->sclCtx.orRangeExpr);
  pInfo->sclCtx.orRangeExpr = NULL;
  pInfo->sclCtx.hasOrCondition = fltSclHasOrCondition(*pNode, 0);
  // XOR is not expressible as a range-only CNF/DNF expression. The scalar
  // evaluator already applies three-valued NULL semantics; skipping range
  // optimization avoids leaking NULL rows through an incorrect prefilter.
  // This guard relies on XOR appearing at the top level: the operator
  // collectors below only recurse into AND, so a nested XOR is never collected.
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(*pNode) &&
      LOGIC_COND_TYPE_XOR == ((SLogicConditionNode *)*pNode)->condType) {
    fltDebug("skip scalar range optimization for XOR condition");
    colRangeList = pInfo->sclCtx.fltSclRange;
    pInfo->sclCtx.fltSclRange = NULL;
    goto _return;
  }
  if (pInfo->sclCtx.hasOrCondition) {
    int32_t budget = FLT_SCL_RANGE_EXPR_BUDGET;
    FLT_ERR_JRET(fltSclBuildRangeExpr(*pNode, &budget, NULL, false, &pInfo->sclCtx.orRangeExpr));
    if (NULL == pInfo->sclCtx.orRangeExpr) {
      qDebug("scalar OR range optimization skipped: range expression unavailable");
    }
  }
  FLT_ERR_JRET(
      fltSclCollectOperators(*pNode, sclOpList, FILTER_GET_FLAG(pInfo->options, FLT_OPTION_TIMESTAMP)));
  colRangeList = taosArrayInit(16, sizeof(SFltSclColumnRange));
  if (NULL == colRangeList) {
    FLT_ERR_JRET(terrno);
  }
  FLT_ERR_JRET(fltSclProcessCNF(pInfo, sclOpList, colRangeList));
  pInfo->sclCtx.fltSclRange = colRangeList;
  colRangeList = NULL;

_return:
  for (int32_t i = 0; i < taosArrayGetSize(sclOpList); ++i) {
    SFltSclOperator *sclOp = taosArrayGet(sclOpList, i);
    if (NULL == sclOp) {
      code = TSDB_CODE_OUT_OF_RANGE;
      break;
    }
    nodesDestroyNode((SNode *)sclOp->colNode);
    nodesDestroyNode((SNode *)sclOp->valNode);
  }

  for (int32_t i = 0; i < taosArrayGetSize(colRangeList); ++i) {
    SFltSclColumnRange *colRange = taosArrayGet(colRangeList, i);
    nodesDestroyNode((SNode *)colRange->colNode);
    taosArrayDestroy(colRange->points);
  }
  taosArrayDestroy(colRangeList);
  taosArrayDestroy(sclOpList);
  if (TSDB_CODE_SUCCESS != code) {
    fltSclFreeRangeExpr(pInfo->sclCtx.orRangeExpr);
    pInfo->sclCtx.orRangeExpr = NULL;
  }
  return code;
}

static bool fltBlkNotNullIsTargetColumn(SNode *pNode, SColumnNode **ppColNode) {
  if (NULL == pNode || nodeType(pNode) != QUERY_NODE_COLUMN) {
    return false;
  }

  SColumnNode *pCol = (SColumnNode *)pNode;
  if (pCol->colType != COLUMN_TYPE_COLUMN) {
    return false;
  }

  if (NULL != ppColNode) {
    *ppColNode = pCol;
  }

  return true;
}

static bool fltBlkNotNullIsNotNullCond(SNode *pNode, SColumnNode **ppColNode) {
  if (NULL == pNode || nodeType(pNode) != QUERY_NODE_OPERATOR) {
    return false;
  }

  SOperatorNode *pOper = (SOperatorNode *)pNode;
  if (pOper->opType != OP_TYPE_IS_NOT_NULL || NULL != pOper->pRight) {
    return false;
  }

  return fltBlkNotNullIsTargetColumn(pOper->pLeft, ppColNode);
}

static int32_t fltBlkNotNullGroupAddCol(SFltBlkNotNullGroup *pGroup, const SColumnNode *pColNode) {
  if (NULL == pGroup || NULL == pColNode) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  if (NULL == pGroup->pItems) {
    pGroup->pItems = taosArrayInit(4, sizeof(SFltBlkNotNullItem));
    if (NULL == pGroup->pItems) {
      FLT_ERR_RET(terrno);
    }
  }

  for (int32_t i = 0; i < taosArrayGetSize(pGroup->pItems); ++i) {
    SFltBlkNotNullItem *pItem = taosArrayGet(pGroup->pItems, i);
    if (NULL == pItem) {
      FLT_ERR_RET(TSDB_CODE_OUT_OF_RANGE);
    }
    if (pItem->colId == pColNode->colId) {
      return TSDB_CODE_SUCCESS;
    }
  }

  SFltBlkNotNullItem item = {.colId = pColNode->colId};
  if (NULL == taosArrayPush(pGroup->pItems, &item)) {
    FLT_ERR_RET(terrno);
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t fltBlkNotNullCollectOrItems(SNode *pNode, SFltBlkNotNullGroup *pGroup, bool *pMatched) {
  if (NULL == pMatched) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  *pMatched = false;

  SColumnNode *pColNode = NULL;
  if (fltBlkNotNullIsNotNullCond(pNode, &pColNode)) {
    FLT_ERR_RET(fltBlkNotNullGroupAddCol(pGroup, pColNode));
    *pMatched = true;
    return TSDB_CODE_SUCCESS;
  }

  if (NULL == pNode || nodeType(pNode) != QUERY_NODE_LOGIC_CONDITION) {
    return TSDB_CODE_SUCCESS;
  }

  SLogicConditionNode *pLogicCond = (SLogicConditionNode *)pNode;
  if (pLogicCond->condType != LOGIC_COND_TYPE_OR) {
    return TSDB_CODE_SUCCESS;
  }

  bool allMatched = true;
  SNode *pChild = NULL;
  FOREACH(pChild, pLogicCond->pParameterList) {
    bool childMatched = false;
    FLT_ERR_RET(fltBlkNotNullCollectOrItems(pChild, pGroup, &childMatched));
    if (!childMatched) {
      allMatched = false;
      break;
    }
  }

  if (!allMatched || NULL == pGroup->pItems || taosArrayGetSize(pGroup->pItems) <= 0) {
    fltFreeBlkNotNullGroup(pGroup);
    *pMatched = false;
    return TSDB_CODE_SUCCESS;
  }

  *pMatched = true;
  return TSDB_CODE_SUCCESS;
}

static int32_t fltBlkNotNullAppendGroup(SArray **ppGroups, SFltBlkNotNullGroup *pGroup) {
  if (NULL == pGroup || NULL == pGroup->pItems || taosArrayGetSize(pGroup->pItems) <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  if (NULL == *ppGroups) {
    *ppGroups = taosArrayInit(4, sizeof(SFltBlkNotNullGroup));
    if (NULL == *ppGroups) {
      FLT_ERR_RET(terrno);
    }
  }

  if (NULL == taosArrayPush(*ppGroups, pGroup)) {
    FLT_ERR_RET(terrno);
  }
  pGroup->pItems = NULL;
  return TSDB_CODE_SUCCESS;
}

static int32_t fltBlkNotNullExtractFromAnd(SNode *pNode, SArray **ppGroups) {
  if (NULL == pNode) {
    return TSDB_CODE_SUCCESS;
  }

  SColumnNode *pColNode = NULL;
  if (fltBlkNotNullIsNotNullCond(pNode, &pColNode)) {
    SFltBlkNotNullGroup group = {0};
    FLT_ERR_RET(fltBlkNotNullGroupAddCol(&group, pColNode));
    int32_t code = fltBlkNotNullAppendGroup(ppGroups, &group);
    fltFreeBlkNotNullGroup(&group);
    return code;
  }

  if (nodeType(pNode) != QUERY_NODE_LOGIC_CONDITION) {
    return TSDB_CODE_SUCCESS;
  }

  SLogicConditionNode *pLogicCond = (SLogicConditionNode *)pNode;
  if (pLogicCond->condType != LOGIC_COND_TYPE_AND) {
    return TSDB_CODE_SUCCESS;
  }

  SNode *pChild = NULL;
  FOREACH(pChild, pLogicCond->pParameterList) {
    SFltBlkNotNullGroup group = {0};
    bool                matched = false;
    FLT_ERR_RET(fltBlkNotNullCollectOrItems(pChild, &group, &matched));
    if (matched) {
      int32_t code = fltBlkNotNullAppendGroup(ppGroups, &group);
      fltFreeBlkNotNullGroup(&group);
      FLT_ERR_RET(code);
      continue;
    }

    fltFreeBlkNotNullGroup(&group);
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t fltBuildBlkOrNotNullGroups(SNode *pNode, SArray **ppGroups) {
  if (NULL == ppGroups || NULL == pNode) {
    return TSDB_CODE_SUCCESS;
  }

  *ppGroups = NULL;

  if (nodeType(pNode) == QUERY_NODE_LOGIC_CONDITION &&
      ((SLogicConditionNode *)pNode)->condType == LOGIC_COND_TYPE_OR) {
    SFltBlkNotNullGroup group = {0};
    bool                matched = false;
    int32_t             code = fltBlkNotNullCollectOrItems(pNode, &group, &matched);
    if (TSDB_CODE_SUCCESS == code && matched) {
      code = fltBlkNotNullAppendGroup(ppGroups, &group);
    }
    fltFreeBlkNotNullGroup(&group);
    return code;
  }

  int32_t code = fltBlkNotNullExtractFromAnd(pNode, ppGroups);
  return code;
}

int32_t fltGetDataFromColId(void *param, int32_t id, void **data) {
  int32_t numOfCols = ((SFilterColumnParam *)param)->numOfCols;
  SArray *pDataBlock = ((SFilterColumnParam *)param)->pDataBlock;

  for (int32_t j = 0; j < numOfCols; ++j) {
    SColumnInfoData *pColInfo = taosArrayGet(pDataBlock, j);
    if (NULL == pColInfo) {
      FLT_ERR_RET(TSDB_CODE_OUT_OF_RANGE);
    }
    if (id == pColInfo->info.colId) {
      *data = pColInfo;
      break;
    }
  }

  return TSDB_CODE_SUCCESS;
}

int32_t fltGetDataFromSlotId(void *param, int32_t id, void **data) {
  int32_t numOfCols = ((SFilterColumnParam *)param)->numOfCols;
  SArray *pDataBlock = ((SFilterColumnParam *)param)->pDataBlock;
  if (id < 0 || id >= numOfCols || id >= taosArrayGetSize(pDataBlock)) {
    fltError("invalid slot id, id:%d, numOfCols:%d, arraySize:%d", id, numOfCols,
             (int32_t)taosArrayGetSize(pDataBlock));
    return TSDB_CODE_APP_ERROR;
  }

  SColumnInfoData *pColInfo = taosArrayGet(pDataBlock, id);
  if (NULL == pColInfo) {
    return TSDB_CODE_OUT_OF_RANGE;
  }
  *data = pColInfo;

  return TSDB_CODE_SUCCESS;
}

int32_t filterSetDataFromSlotId(SFilterInfo *info, void *param) {
  if (NULL == info) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  return fltSetColFieldDataImpl(info, param, fltGetDataFromSlotId, false);
}

int32_t filterSetDataFromColId(SFilterInfo *info, void *param) {
  return fltSetColFieldDataImpl(info, param, fltGetDataFromColId, true);
}

void filterInfoSetTableCtx(SFilterInfo *pFilterInfo, void *pTable) {
  if (pFilterInfo != NULL) {
    pFilterInfo->pTable = pTable;
  }
}

void filterSetExecContext(SFilterInfo *info, void* pTaskInfo, sclIsTaskKilled isTaskKilledFn) {
  if (info == NULL) return;
  info->pTaskInfo    = pTaskInfo;
  info->isTaskKilled = isTaskKilledFn;
}

static bool fltBlockSmaNeedsDataColumnStats(const SColumnNode *pCol) {
  if (NULL == pCol) {
    return false;
  }

  return COLUMN_TYPE_COLUMN == pCol->colType && !pCol->isPrimTs && PRIMARYKEY_TIMESTAMP_COL_ID != pCol->colId;
}

bool filterBlockSmaOnlyUsesNumOfNull(const SFilterInfo *info) {
  if (NULL == info) {
    return false;
  }

  bool hasNumOfNullOnlyUsage = false;

  // The OR tree needs min/max bounds; NULL counts alone cannot support its range tests.
  if (info->sclCtx.remoteRange || info->sclCtx.orRangeExpr) {
    return false;
  }

  if (info->scalarMode && NULL != info->sclCtx.fltSclRange) {
    for (int32_t i = 0; i < taosArrayGetSize(info->sclCtx.fltSclRange); ++i) {
      const SFltSclColumnRange *pColRange = taosArrayGet(info->sclCtx.fltSclRange, i);
      if (NULL == pColRange || NULL == pColRange->colNode) {
        return false;
      }

      if (!fltBlockSmaNeedsDataColumnStats(pColRange->colNode)) {
        continue;
      }

      return false;
    }
  }

  if (info->colRangeNum > 0 && NULL == info->colRange) {
    return false;
  }

  for (uint32_t i = 0; i < info->colRangeNum; ++i) {
    const SFilterRangeCtx *pCtx = info->colRange[i];
    if (NULL == pCtx) {
      return false;
    }

    if (PRIMARYKEY_TIMESTAMP_COL_ID == pCtx->colId) {
      continue;
    }

    hasNumOfNullOnlyUsage = true;
    if (pCtx->isrange) {
      return false;
    }
  }

  if (NULL != info->pBlkOrNotNullGroups && taosArrayGetSize(info->pBlkOrNotNullGroups) > 0) {
    hasNumOfNullOnlyUsage = true;
  }

  return hasNumOfNullOnlyUsage;
}

static EDealRes fltFindCorrelatedSubquery(SNode *pNode, void *pContext) {
  if (QUERY_NODE_CORRELATED_SUBQUERY == nodeType(pNode)) {
    *(bool *)pContext = true;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

int32_t filterInitFromNode(SNode *pNode, SFilterInfo **pInfo, uint32_t options, void* pSclExtraParams) {
  SFilterInfo *info = NULL;
  if (pNode == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = 0;
  if (pNode == NULL || pInfo == NULL) {
    fltError("invalid param");
    FLT_ERR_RET(TSDB_CODE_APP_ERROR);
  }

  if (NULL == *pInfo) {
    *pInfo = taosMemoryCalloc(1, sizeof(SFilterInfo));
    if (NULL == *pInfo) {
      fltError("taosMemoryCalloc %d failed", (int32_t)sizeof(SFilterInfo));
      FLT_ERR_RET(terrno);
    }
  }

  info = *pInfo;
  filterInvalidateRemoteRange(info);
  info->options = options;
  info->pStreamRtInfo = pSclExtraParams;

  bool hasCorrelation = nodesExprHasCorrelation(pNode);
  bool hasCorrelatedCall = false;
  if (hasCorrelation) {
    nodesWalkExpr(pNode, fltFindCorrelatedSubquery, &hasCorrelatedCall);
  }
  if ((options & FLT_OPTION_SCALAR_MODE) || hasCorrelation) {
    info->scalarMode = true;
    fltDebug("force set scalar mode: %d", info->scalarMode);
  } else {
    SFltTreeStat stat = {0};
    stat.precision = -1;
    stat.info = info;

    FLT_ERR_JRET(fltReviseNodes(info, &pNode, &stat));
    if (tsFilterScalarMode) {
      info->scalarMode = true;
    } else {
      info->scalarMode = stat.scalarMode;
    }
    fltDebug("scalar mode: %d", info->scalarMode);
  }

  if (!hasCorrelatedCall) {
    FLT_ERR_JRET(fltBuildBlkOrNotNullGroups(pNode, &info->pBlkOrNotNullGroups));
  }

  if (!info->scalarMode) {
    FLT_ERR_JRET(fltInitFromNode(pNode, info, options));
  } else {
    info->sclCtx.node = pNode;
    if (!hasCorrelatedCall) {
      FLT_ERR_JRET(fltOptimizeNodes(info, &info->sclCtx.node));
    }
  }

  return TSDB_CODE_SUCCESS;

_return:

  filterFreeInfo(*pInfo);
  *pInfo = NULL;
  FLT_RET(code);
}

int32_t filterExecuteWithCorrelation(SFilterInfo *info, SSDataBlock *pSrc, SColumnInfoData **p,
                                     SColumnDataAgg *statis, int16_t numOfCols, int32_t *pResultStatus,
                                     const SCorrelationEvalContext *pCorrelation) {
  if (NULL == info) {
    *pResultStatus = FILTER_RESULT_ALL_QUALIFIED;
    return TSDB_CODE_SUCCESS;
  }
  int32_t      code = TSDB_CODE_SUCCESS;
  SScalarParam output = {0};
  SDataType    type = {.type = TSDB_DATA_TYPE_BOOL, .bytes = sizeof(bool)};

  FLT_ERR_JRET(sclCreateColumnInfoData(&type, pSrc->info.rows, &output));

  if (info->scalarMode) {
    SArray *pList = taosArrayInit(1, POINTER_BYTES);
    if (NULL == pList) {
      FLT_ERR_JRET(terrno);
    }
    if (NULL == taosArrayPush(pList, &pSrc)) {
      taosArrayDestroy(pList);
      FLT_ERR_JRET(terrno);
    }

    output.param = info->pTable;
    SScalarExtraInfo extra = gTaskScalarExtra;
    SScalarExtraInfo *pExtra = NULL == pCorrelation ? &gTaskScalarExtra : &extra;
    pExtra->pStreamInfo = (void *)info->pStreamRtInfo;
    pExtra->pStreamRange = NULL;
    pExtra->pTaskInfo = info->pTaskInfo ? info->pTaskInfo : pExtra->pTaskInfo;
    pExtra->isTaskKilled = info->isTaskKilled ? info->isTaskKilled : pExtra->isTaskKilled;
    pExtra->pCorrelation = pCorrelation;
    code = scalarCalculate(info->sclCtx.node, pList, &output, pExtra);
    taosArrayDestroy(pList);

    *p = output.columnData;

    FLT_ERR_JRET(code);

    if (output.numOfQualified == output.numOfRows) {
      *pResultStatus = FILTER_RESULT_ALL_QUALIFIED;
    } else if (output.numOfQualified == 0) {
      *pResultStatus = FILTER_RESULT_NONE_QUALIFIED;
    } else {
      *pResultStatus = FILTER_RESULT_PARTIAL_QUALIFIED;
    }
    return TSDB_CODE_SUCCESS;
  }

  *p = output.columnData;
  output.numOfRows = pSrc->info.rows;

  if (*p == NULL) {
    fltError("filterExecute failed, column data is NULL");
    FLT_ERR_JRET(TSDB_CODE_APP_ERROR);
  }

  bool keepAll = false;
  FLT_ERR_JRET((info->func)(info, pSrc->info.rows, *p, statis, numOfCols, &output.numOfQualified, &keepAll));

  // todo this should be return during filter procedure
  if (keepAll) {
    *pResultStatus = FILTER_RESULT_ALL_QUALIFIED;
  } else {
    int32_t num = 0;
    for (int32_t i = 0; i < output.numOfRows; ++i) {
      if (((int8_t *)((*p)->pData))[i] == 1) {
        ++num;
      }
    }

    if (num == output.numOfRows) {
      *pResultStatus = FILTER_RESULT_ALL_QUALIFIED;
    } else if (num == 0) {
      *pResultStatus = FILTER_RESULT_NONE_QUALIFIED;
    } else {
      *pResultStatus = FILTER_RESULT_PARTIAL_QUALIFIED;
    }
  }

  return TSDB_CODE_SUCCESS;
_return:
  sclFreeParam(&output);
  *p = NULL;
  return code;
}

int32_t filterExecute(SFilterInfo *info, SSDataBlock *pSrc, SColumnInfoData **p, SColumnDataAgg *statis,
                      int16_t numOfCols, int32_t *pResultStatus) {
  return filterExecuteWithCorrelation(info, pSrc, p, statis, numOfCols, pResultStatus, NULL);
}

typedef struct SClassifyConditionCxt {
  bool hasPrimaryKey;
  bool hasTagIndexCol;
  bool hasTagCol;
  bool hasOtherCol;
} SClassifyConditionCxt;

static EDealRes classifyConditionImpl(SNode *pNode, void *pContext) {
  SClassifyConditionCxt *pCxt = (SClassifyConditionCxt *)pContext;
  if (QUERY_NODE_COLUMN == nodeType(pNode)) {
    SColumnNode *pCol = (SColumnNode *)pNode;
    if (PRIMARYKEY_TIMESTAMP_COL_ID == pCol->colId && TSDB_SYSTEM_TABLE != pCol->tableType) {
      pCxt->hasPrimaryKey = true;
    } else if (pCol->hasIndex) {
      pCxt->hasTagIndexCol = true;
      pCxt->hasTagCol = true;
    } else if (COLUMN_TYPE_TAG == pCol->colType || COLUMN_TYPE_TBNAME == pCol->colType) {
      pCxt->hasTagCol = true;
    } else {
      pCxt->hasOtherCol = true;
    }
  } else if (QUERY_NODE_CASE_WHEN == nodeType(pNode)) {
    // CASE WHEN expressions are computed values, not direct primary key comparisons.
    // Traversing into them could incorrectly classify the expression as COND_TYPE_PRIMARY_KEY
    // when the CASE body references ts, causing filterGetTimeRange to receive an unextractable
    // condition and fall back to TSWINDOW_INITIALIZER (full scan).
    pCxt->hasOtherCol = true;
    return DEAL_RES_IGNORE_CHILD;
  } else if (QUERY_NODE_FUNCTION == nodeType(pNode)) {
    SFunctionNode *pFunc = (SFunctionNode *)pNode;
    if (fmIsPseudoColumnFunc(pFunc->funcId)) {
      if (FUNCTION_TYPE_TBNAME == pFunc->funcType) {
        pCxt->hasTagCol = true;
      } else if (fmIsPlaceHolderFunc(pFunc->funcId)) {
      } else {
        pCxt->hasOtherCol = true;
      }
    }
  }
  return DEAL_RES_CONTINUE;
}

EConditionType filterClassifyCondition(SNode *pNode) {
  if (nodesExprHasCorrelation(pNode)) {
    return COND_TYPE_NORMAL;
  }
  SClassifyConditionCxt cxt = {.hasPrimaryKey = false, .hasTagIndexCol = false, .hasOtherCol = false};
  nodesWalkExpr(pNode, classifyConditionImpl, &cxt);
  if (cxt.hasOtherCol || (cxt.hasPrimaryKey && cxt.hasTagCol)) {
    return COND_TYPE_NORMAL;
  }

  if (cxt.hasPrimaryKey) {
    return COND_TYPE_PRIMARY_KEY;
  }

  if (cxt.hasTagIndexCol) {
    return COND_TYPE_TAG_INDEX;
  }

  if (cxt.hasTagCol) {
    return COND_TYPE_TAG;
  }

  return COND_TYPE_NORMAL;
}

int32_t filterIsMultiTableColsCond(SNode *pCond, bool *res) {
  SNodeList *pCondCols = NULL;
  int32_t    code = nodesMakeList(&pCondCols);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  code = nodesCollectColumnsFromNode(pCond, NULL, COLLECT_COL_TYPE_ALL, &pCondCols);
  if (code == TSDB_CODE_SUCCESS) {
    if (LIST_LENGTH(pCondCols) >= 2) {
      SColumnNode *pFirstCol = (SColumnNode *)nodesListGetNode(pCondCols, 0);
      SNode       *pColNode = NULL;
      FOREACH(pColNode, pCondCols) {
        if (strcmp(((SColumnNode *)pColNode)->dbName, pFirstCol->dbName) != 0 ||
            strcmp(((SColumnNode *)pColNode)->tableAlias, pFirstCol->tableAlias) != 0) {
          nodesDestroyList(pCondCols);
          *res = true;
          return TSDB_CODE_SUCCESS;
        }
      }
    }
    nodesDestroyList(pCondCols);
  }
  *res = false;
  return code;
}

static int32_t partitionLogicCond(SNode **pCondition, SNode **pPrimaryKeyCond, SNode **pTagIndexCond, SNode **pTagCond,
                                  SNode **pOtherCond) {
  SLogicConditionNode *pLogicCond = (SLogicConditionNode *)(*pCondition);

  int32_t code = TSDB_CODE_SUCCESS;

  SNodeList *pPrimaryKeyConds = NULL;
  SNodeList *pTagIndexConds = NULL;
  SNodeList *pTagConds = NULL;
  SNodeList *pOtherConds = NULL;
  SNode     *pCond = NULL;
  FOREACH(pCond, pLogicCond->pParameterList) {
    bool result = false;
    code = filterIsMultiTableColsCond(pCond, &result);
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
    if (result) {
      if (NULL != pOtherCond) {
        SNode *pNew = NULL;
        code = nodesCloneNode(pCond, &pNew);
        if (TSDB_CODE_SUCCESS == code) {
          code = nodesListMakeAppend(&pOtherConds, pNew);
        }
      }
    } else {
      switch (filterClassifyCondition(pCond)) {
        case COND_TYPE_PRIMARY_KEY:
          if (NULL != pPrimaryKeyCond) {
            SNode *pNew = NULL;
            code = nodesCloneNode(pCond, &pNew);
            if (TSDB_CODE_SUCCESS == code) {
              code = nodesListMakeAppend(&pPrimaryKeyConds, pNew);
            }
          }
          break;
        case COND_TYPE_TAG_INDEX:
          if (NULL != pTagIndexCond) {
            SNode *pNew = NULL;
            code = nodesCloneNode(pCond, &pNew);
            if (TSDB_CODE_SUCCESS == code) {
              code = nodesListMakeAppend(&pTagIndexConds, pNew);
            }
          }
          if (NULL != pTagCond) {
            SNode *pNew = NULL;
            code = nodesCloneNode(pCond, &pNew);
            if (TSDB_CODE_SUCCESS == code) {
              code = nodesListMakeAppend(&pTagConds, pNew);
            }
          }
          break;
        case COND_TYPE_TAG:
          if (NULL != pTagCond) {
            SNode *pNew = NULL;
            code = nodesCloneNode(pCond, &pNew);
            if (TSDB_CODE_SUCCESS == code) {
              code = nodesListMakeAppend(&pTagConds, pNew);
            }
          }
          break;
        case COND_TYPE_NORMAL:
        default:
          if (NULL != pOtherCond) {
            SNode *pNew = NULL;
            code = nodesCloneNode(pCond, &pNew);
            if (TSDB_CODE_SUCCESS == code) {
              code = nodesListMakeAppend(&pOtherConds, pNew);
            }
          }
          break;
      }
    }
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
  }

  SNode *pTempPrimaryKeyCond = NULL;
  SNode *pTempTagIndexCond = NULL;
  SNode *pTempTagCond = NULL;
  SNode *pTempOtherCond = NULL;
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesMergeConds(&pTempPrimaryKeyCond, &pPrimaryKeyConds);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesMergeConds(&pTempTagIndexCond, &pTagIndexConds);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesMergeConds(&pTempTagCond, &pTagConds);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesMergeConds(&pTempOtherCond, &pOtherConds);
  }

  if (TSDB_CODE_SUCCESS == code) {
    if (NULL != pPrimaryKeyCond) {
      *pPrimaryKeyCond = pTempPrimaryKeyCond;
    }
    if (NULL != pTagIndexCond) {
      *pTagIndexCond = pTempTagIndexCond;
    }
    if (NULL != pTagCond) {
      *pTagCond = pTempTagCond;
    }
    if (NULL != pOtherCond) {
      *pOtherCond = pTempOtherCond;
    }
    nodesDestroyNode(*pCondition);
    *pCondition = NULL;
  } else {
    nodesDestroyList(pPrimaryKeyConds);
    nodesDestroyList(pTagIndexConds);
    nodesDestroyList(pTagConds);
    nodesDestroyList(pOtherConds);
    nodesDestroyNode(pTempPrimaryKeyCond);
    nodesDestroyNode(pTempTagIndexCond);
    nodesDestroyNode(pTempTagCond);
    nodesDestroyNode(pTempOtherCond);
  }

  return code;
}

int32_t filterPartitionCond(SNode **pCondition, SNode **pPrimaryKeyCond, SNode **pTagIndexCond, SNode **pTagCond,
                            SNode **pOtherCond) {
  // pTagIndexCond is only ever a coarser pre-filter for the exact pTagCond, never a standalone
  // filter: consumers treat an absent pTagCond as "all candidates qualify", so emitting the
  // index condition without the exact one would let a coarser predicate decide the result set.
  if (NULL == pTagCond) {
    pTagIndexCond = NULL;
  }
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(*pCondition) &&
      LOGIC_COND_TYPE_AND == ((SLogicConditionNode *)*pCondition)->condType) {
    return partitionLogicCond(pCondition, pPrimaryKeyCond, pTagIndexCond, pTagCond, pOtherCond);
  }

  bool needOutput = false;
  bool result = false;
  FLT_ERR_RET(filterIsMultiTableColsCond(*pCondition, &result));
  if (result) {
    if (NULL != pOtherCond) {
      *pOtherCond = *pCondition;
      needOutput = true;
    }
  } else {
    switch (filterClassifyCondition(*pCondition)) {
      case COND_TYPE_PRIMARY_KEY:
        if (NULL != pPrimaryKeyCond) {
          *pPrimaryKeyCond = *pCondition;
          needOutput = true;
        }
        break;
      case COND_TYPE_TAG_INDEX:
        // Clone for pTagCond before handing the original node to pTagIndexCond: if the clone
        // fails, neither output may alias *pCondition, or the caller will destroy the same node
        // twice when it later frees both the output and *pCondition.
        if (NULL != pTagCond) {
          SNode *pTempCond = *pCondition;
          if (NULL != pTagIndexCond) {
            pTempCond = NULL;
            int32_t code = nodesCloneNode(*pCondition, &pTempCond);
            if (NULL == pTempCond) {
              return code;
            }
          }
          *pTagCond = pTempCond;
          needOutput = true;
        }
        if (NULL != pTagIndexCond) {
          *pTagIndexCond = *pCondition;
          needOutput = true;
        }
        break;
      case COND_TYPE_TAG:
        if (NULL != pTagCond) {
          *pTagCond = *pCondition;
          needOutput = true;
        }
        break;
      case COND_TYPE_NORMAL:
      default:
        if (NULL != pOtherCond) {
          *pOtherCond = *pCondition;
          needOutput = true;
        }
        break;
    }
  }
  if (needOutput) {
    *pCondition = NULL;
  }

  return TSDB_CODE_SUCCESS;
}

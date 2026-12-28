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
#include "index.h"
#include "indexComm.h"
#include "indexInt.h"
#include "indexUtil.h"
#include "nodes.h"
#include "osString.h"
#include "querynodes.h"
#include "taos.h"
#include "tdatablock.h"
#include "ttypes.h"

// clang-format off
#define SIF_ERR_RET(c) do { int32_t _code = c; if (_code != TSDB_CODE_SUCCESS) { terrno = _code; return _code; } } while (0)
#define SIF_RET(c) do { int32_t _code = c; if (_code != TSDB_CODE_SUCCESS) { terrno = _code; } return _code; } while (0)
#define SIF_ERR_JRET(c) do { code = c; if (code != TSDB_CODE_SUCCESS) { terrno = code; goto _return; } } while (0)
// clang-format on

typedef union {
  uint8_t  u8;
  uint16_t u16;
  uint32_t u32;
  uint64_t u64;

  int8_t  i8;
  int16_t i16;
  int32_t i32;
  int64_t i64;

  double d;
  float  f;
} SDataTypeBuf;

#define SIF_DATA_CONVERT(type, val, dst)       \
  do {                                         \
    if (type == TSDB_DATA_TYPE_DOUBLE)         \
      dst = GET_DOUBLE_VAL(val);               \
    else if (type == TSDB_DATA_TYPE_BIGINT)    \
      dst = *(int64_t *)val;                   \
    else if (type == TSDB_DATA_TYPE_INT)       \
      dst = *(int32_t *)val;                   \
    else if (type == TSDB_DATA_TYPE_SMALLINT)  \
      dst = *(int16_t *)val;                   \
    else if (type == TSDB_DATA_TYPE_TINYINT)   \
      dst = *(int8_t *)val;                    \
    else if (type == TSDB_DATA_TYPE_UTINYINT)  \
      dst = *(uint8_t *)val;                   \
    else if (type == TSDB_DATA_TYPE_USMALLINT) \
      dst = *(uint16_t *)val;                  \
    else if (type == TSDB_DATA_TYPE_UINT)      \
      dst = *(uint32_t *)val;                  \
    else if (type == TSDB_DATA_TYPE_UBIGINT)   \
      dst = *(uint64_t *)val;                  \
  } while (0);

// Types the IN path can convert with SIF_DATA_CONVERT or parse from strings.
static FORCE_INLINE bool sifIsInNumericType(int8_t type) {
  return IS_SIGNED_NUMERIC_TYPE(type) || IS_UNSIGNED_NUMERIC_TYPE(type) ||
         type == TSDB_DATA_TYPE_DOUBLE;
}

typedef struct SIFParam {
  SHashObj *pFilter;
  SArray   *result;
  char     *condValue;
  void     *charsetCxt;  // borrowed client charset (restored on vnode); not freed

  SIdxFltStatus status;
  // true when result/condValue/pFilter were copied from a ctx->pRes entry: the
  // hash entry keeps the sole ownership and sifFreeRes destroys them, so a
  // shared param must never be freed by its consumer
  bool          shared;
  bool          isColumn;
  uint8_t       colValType;
  col_id_t      colId;
  int64_t       suid;  // add later
  char          dbName[TSDB_DB_NAME_LEN];
  char          colName[TSDB_COL_NAME_LEN * 2 + 4];

  SIndexMetaArg      arg;
  SMetaDataFilterAPI api;
} SIFParam;

typedef struct SIFCtx {
  int32_t             code;
  SHashObj           *pRes;    /* element is SIFParam */
  bool                noExec;  // true: just iterate condition tree, and add hint to executor plan
  SIndexMetaArg       arg;
  SMetaDataFilterAPI *pAPI;
} SIFCtx;

static FORCE_INLINE int32_t sifGetFuncFromSql(EOperatorType src, EIndexQueryType *dst) {
  if (src == OP_TYPE_GREATER_THAN) {
    *dst = QUERY_GREATER_THAN;
  } else if (src == OP_TYPE_GREATER_EQUAL) {
    *dst = QUERY_GREATER_EQUAL;
  } else if (src == OP_TYPE_LOWER_THAN) {
    *dst = QUERY_LESS_THAN;
  } else if (src == OP_TYPE_LOWER_EQUAL) {
    *dst = QUERY_LESS_EQUAL;
  } else if (src == OP_TYPE_EQUAL) {
    *dst = QUERY_TERM;
  } else if (src == OP_TYPE_IN) {
    *dst = QUERY_TERM;
  } else if (src == OP_TYPE_LIKE || src == OP_TYPE_MATCH || src == OP_TYPE_NMATCH) {
    *dst = QUERY_REGEX;
  } else if (src == OP_TYPE_JSON_CONTAINS) {
    *dst = QUERY_PREFIX;
  } else {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  return TSDB_CODE_SUCCESS;
}

typedef int32_t (*sif_func_t)(SIFParam *left, SIFParam *rigth, SIFParam *output);
static sif_func_t sifNullFunc = NULL;

static FORCE_INLINE void sifFreeParam(SIFParam *param) {
  if (param == NULL) return;
  // function contract: a shared param only borrows result/condValue/pFilter
  // from a ctx->pRes entry, which stays the sole owner and is destroyed by
  // sifFreeRes -- freeing borrowed members here would double-destroy them
  if (param->shared) return;

  taosArrayDestroy(param->result);
  param->result = NULL;
  taosMemoryFree(param->condValue);
  param->condValue = NULL;
  taosHashCleanup(param->pFilter);
  param->pFilter = NULL;
}

static FORCE_INLINE bool sifIsNullValueNode(const SValueNode *valueNode) {
  return valueNode == NULL || valueNode->isNull ||
         valueNode->node.resType.type == TSDB_DATA_TYPE_NULL;
}

static FORCE_INLINE int32_t sifSetNotIndex(SIFParam *output) {
  output->status = SFLT_NOT_INDEX;
  if (output->result != NULL) {
    taosArrayClear(output->result);
  }
  return 0;
}

static void sifSortUniqueUids(SArray *uids) {
  if (uids == NULL || taosArrayGetSize(uids) <= 1) {
    return;
  }
  taosArraySort(uids, uidCompare);
  taosArrayRemoveDuplicate(uids, uidCompare, NULL);
}

static int32_t sifAppendUids(SArray *dst, const SArray *src) {
  if (src == NULL || taosArrayGetSize(src) == 0) {
    return 0;
  }
  if (taosArrayAddAll(dst, src) == NULL) {
    return terrno;
  }
  return 0;
}

static bool sifIsSortedUniqueUids(const SArray *uids) {
  size_t n = taosArrayGetSize(uids);
  if (n <= 1) {
    return true;
  }
  uint64_t prev = *(const uint64_t *)taosArrayGet(uids, 0);
  for (size_t i = 1; i < n; i++) {
    uint64_t cur = *(const uint64_t *)taosArrayGet(uids, i);
    if (cur <= prev) {
      return false;
    }
    prev = cur;
  }
  return true;
}

int32_t sifIntersectUids(SArray *dst, const SArray *src) {
  if (!sifIsSortedUniqueUids(dst)) {
    sifSortUniqueUids(dst);
  }
  // Producers already return sorted unique UIDs; copy src only when it is not
  // sorted unique so a borrowed child result is never modified in place.
  const SArray *rhs = src;
  SArray       *sortedSrc = NULL;
  if (!sifIsSortedUniqueUids(src)) {
    sortedSrc = taosArrayDup(src, NULL);
    if (sortedSrc == NULL) {
      return terrno;
    }
    sifSortUniqueUids(sortedSrc);
    rhs = sortedSrc;
  }
  size_t  nDst = taosArrayGetSize(dst);
  size_t  nSrc = taosArrayGetSize(rhs);
  SArray *res = taosArrayInit(nDst < nSrc ? nDst : nSrc, sizeof(uint64_t));
  if (res == NULL) {
    taosArrayDestroy(sortedSrc);
    return terrno;
  }
  size_t i = 0, j = 0;
  while (i < nDst && j < nSrc) {
    uint64_t a = *(uint64_t *)taosArrayGet(dst, i);
    uint64_t b = *(const uint64_t *)taosArrayGet(rhs, j);
    if (a < b) {
      i++;
    } else if (a > b) {
      j++;
    } else {
      if (taosArrayPush(res, &a) == NULL) {
        taosArrayDestroy(res);
        taosArrayDestroy(sortedSrc);
        return terrno;
      }
      i++;
      j++;
    }
  }
  taosArrayClear(dst);
  int32_t code = sifAppendUids(dst, res);
  taosArrayDestroy(res);
  taosArrayDestroy(sortedSrc);
  return code;
}

// "value op column" has the same meaning as "column flipped_op value". The current
// executor only hands the tag index a column on the left, so normalize the mirrored
// form here instead of forcing the caller to fall back to a full scan.
static EOperatorType sifFlipCompareOp(EOperatorType op) {
  switch (op) {
    case OP_TYPE_GREATER_THAN:
      return OP_TYPE_LOWER_THAN;
    case OP_TYPE_GREATER_EQUAL:
      return OP_TYPE_LOWER_EQUAL;
    case OP_TYPE_LOWER_THAN:
      return OP_TYPE_GREATER_THAN;
    case OP_TYPE_LOWER_EQUAL:
      return OP_TYPE_GREATER_EQUAL;
    case OP_TYPE_EQUAL:
      return OP_TYPE_EQUAL;
    default:
      return OP_TYPE_COMPARE_MAX_VALUE;
  }
}

static FORCE_INLINE int32_t sifGetOperParamNum(EOperatorType ty) {
  if (OP_TYPE_IS_NULL == ty || OP_TYPE_IS_NOT_NULL == ty || OP_TYPE_IS_TRUE == ty || OP_TYPE_IS_NOT_TRUE == ty ||
      OP_TYPE_IS_FALSE == ty || OP_TYPE_IS_NOT_FALSE == ty || OP_TYPE_IS_UNKNOWN == ty ||
      OP_TYPE_IS_NOT_UNKNOWN == ty || OP_TYPE_MINUS == ty || OP_TYPE_BIT_NOT == ty) {
    return 1;
  }
  return 2;
}
static FORCE_INLINE int32_t sifValidOp(EOperatorType ty) {
  if ((ty >= OP_TYPE_ADD && ty <= OP_TYPE_CALC_MAX) ||
      (ty == OP_TYPE_LIKE || ty == OP_TYPE_NOT_LIKE || ty == OP_TYPE_MATCH || ty == OP_TYPE_NMATCH)) {
    return TSDB_CODE_INVALID_PARA;
  }
  return 0;
}
static FORCE_INLINE int32_t sifValidColumn(SColumnNode *cn) {
  // add more check
  if (cn == NULL) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (cn->colType != COLUMN_TYPE_TAG) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  return TSDB_CODE_SUCCESS;
}

static FORCE_INLINE int32_t sifGetValueFromNode(SNode *node, char **value) {
  // covert data From snode;
  SValueNode *vn = (SValueNode *)node;

  char      *pData = nodesGetValueFromNode(vn);
  SDataType *pType = &vn->node.resType;
  int32_t    type = pType->type;
  int32_t    valLen = 0;

  if (IS_VAR_DATA_TYPE(type)) {
    int32_t dataLen = varDataTLen(pData);
    if (IS_STR_DATA_BLOB(type)) {
      dataLen = blobDataTLen(pData);
    }
    if (type == TSDB_DATA_TYPE_JSON) {
      if (*pData == TSDB_DATA_TYPE_NULL) {
        dataLen = 0;
      } else if (*pData == TSDB_DATA_TYPE_NCHAR) {
        dataLen = varDataTLen(pData);
      } else if (*pData == TSDB_DATA_TYPE_DOUBLE) {
        dataLen = LONG_BYTES;
      } else if (*pData == TSDB_DATA_TYPE_BOOL) {
        dataLen = CHAR_BYTES;
      }
      dataLen += CHAR_BYTES;
    }
    valLen = dataLen;
  } else {
    valLen = pType->bytes;
  }
  char *tv = taosMemoryCalloc(1, valLen + 1);
  if (tv == NULL) {
    return terrno;
  }

  memcpy(tv, pData, valLen);
  *value = tv;

  return TSDB_CODE_SUCCESS;
}

// Structure to store value and type information in hash table for IN operations
typedef struct SInFilterValue {
  uint8_t valType;    // Data type of the value
  int32_t valLen;     // Length of the value
  void   *charsetCxt; // borrowed client charset, used when converting to NCHAR
  char    data[0];    // Variable length data
} SInFilterValue;

static int32_t sifVarcharToNchar(const char *varchar, void *charsetCxt,
                                char **nchar) {
  int32_t mbsLen = varDataLen(varchar);
  int32_t bufLen = (mbsLen + 1) * TSDB_NCHAR_SIZE;
  char   *buf = taosMemoryCalloc(1, bufLen + VARSTR_HEADER_SIZE);
  if (buf == NULL) {
    return terrno;
  }

  int32_t ucs4Len = 0;
  if (!taosMbsToUcs4(varDataVal(varchar), mbsLen,
                     (TdUcs4 *)varDataVal(buf), bufLen, &ucs4Len,
                     charsetCxt)) {
    taosMemoryFree(buf);
    return TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR;
  }
  varDataSetLen(buf, ucs4Len);
  *nchar = buf;
  return TSDB_CODE_SUCCESS;
}

static int32_t sifCreateHashFromNodeList(SNode *node, SHashObj **pFilter) {
  SNodeListNode *nl = (SNodeListNode *)node;

  if (LIST_LENGTH(nl->pNodeList) <= 0) {
    indexError("invalid length for node:%p, length: %d", node, LIST_LENGTH(nl->pNodeList));
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  // Hash raw value bytes uniformly: a NODE_LIST does not carry a reliable resType and
  // IN lists can mix numeric literal widths.
  uint32_t  type = TSDB_DATA_TYPE_BINARY;
  SHashObj *pObj = taosHashInit(256, taosGetDefaultHashFunction(type), true, false);
  if (NULL == pObj) {
    indexError("taosHashInit failed, size:%d", 256);
    return terrno;
  }

  taosHashSetEqualFp(pObj, taosGetDefaultEqualFunction(type));

  // Iterate through each node in the list
  SNode *nodeItem = NULL;
  int32_t nonNullCount = 0;
  FOREACH(nodeItem, nl->pNodeList) {
    if (nodeType(nodeItem) != QUERY_NODE_VALUE) {
      indexError("Only value nodes are supported in node list");
      taosHashCleanup(pObj);
      return TSDB_CODE_QRY_INVALID_INPUT;
    }

    SValueNode *valueNode = (SValueNode *)nodeItem;
    SDataType  *pType = &valueNode->node.resType;
    if (sifIsNullValueNode(valueNode)) {
      // NULL never matches an equality probe; skip it and rely on the exact tag filter for the
      // three-valued logic outcome. If every element is NULL the list is not indexable.
      continue;
    }
    char *pData = nodesGetValueFromNode(valueNode);
    if (pData == NULL) {
      taosHashCleanup(pObj);
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    int32_t valLen = 0;

    // Calculate value length
    if (IS_VAR_DATA_TYPE(pType->type)) {
      if (IS_STR_DATA_BLOB(pType->type)) {
        valLen = blobDataTLen(pData);
      } else {
        valLen = varDataTLen(pData);
      }
    } else {
      valLen = pType->bytes;
    }
    if (valLen <= 0) {
      taosHashCleanup(pObj);
      return TSDB_CODE_QRY_INVALID_INPUT;
    }

    // Create extended value structure with type information. Keep one trailing NUL so string probes
    // stay NUL-terminated even after the hash node copies the payload next to its key bytes.
    SInFilterValue *inValue = taosMemoryCalloc(1, sizeof(SInFilterValue) + valLen + 1);
    if (inValue == NULL) {
      indexError("taosMemoryCalloc failed for SInFilterValue");
      taosHashCleanup(pObj);
      return terrno;
    }

    inValue->valType = pType->type;
    inValue->valLen = valLen;
    inValue->charsetCxt = valueNode->charsetCxt;
    memcpy(inValue->data, pData, valLen);
    inValue->data[valLen] = '\0';

    // Add to hash table (duplicates will be automatically handled). Include the value type in
    // the key so differently typed literals with identical raw bytes (e.g. BIGINT 4611686018427387904
    // and DOUBLE 2.0) do not overwrite each other's probe.
    char *hashKey = taosMemoryMalloc((size_t)valLen + 1);
    if (hashKey == NULL) {
      taosMemoryFree(inValue);
      taosHashCleanup(pObj);
      return terrno;
    }
    hashKey[0] = (char)pType->type;
    memcpy(hashKey + 1, pData, (size_t)valLen);
    if (taosHashPut(pObj, hashKey, (size_t)valLen + 1, inValue, sizeof(SInFilterValue) + valLen + 1)) {
      indexError("taosHashPut to set failed");
      taosMemoryFree(hashKey);
      taosMemoryFree(inValue);
      taosHashCleanup(pObj);
      return terrno;
    }
    taosMemoryFree(hashKey);

    taosMemoryFree(inValue);
    nonNullCount++;
  }
  if (nonNullCount == 0) {
    taosHashCleanup(pObj);
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  *pFilter = pObj;
  return TSDB_CODE_SUCCESS;
}

static FORCE_INLINE int32_t sifInitJsonParam(SNode *node, SIFParam *param, SIFCtx *ctx) {
  SOperatorNode *nd = (SOperatorNode *)node;
  if (nodeType(node) != QUERY_NODE_OPERATOR) {
    return TSDB_CODE_INVALID_PARA;
  }
  // defensive shape check: the json key operator must be COLUMN -> VALUE;
  // any other shape (e.g. a nested json path) would read the wrong node memory
  if (nd->pLeft == NULL || nd->pRight == NULL || nodeType(nd->pLeft) != QUERY_NODE_COLUMN ||
      nodeType(nd->pRight) != QUERY_NODE_VALUE) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  SColumnNode *l = (SColumnNode *)nd->pLeft;
  SValueNode  *r = (SValueNode *)nd->pRight;

  param->colId = l->colId;
  param->colValType = l->node.resType.type;
  memcpy(param->dbName, l->dbName, sizeof(l->dbName));
  if (r->literal == NULL) return TSDB_CODE_QRY_INVALID_INPUT;
  // colName is a fixed-size buffer later read as a NUL-terminated string, so the
  // json key must fit with room for the terminator; an over-long key is rejected
  // and the caller falls back to the non-index filter path
  if (strlen(r->literal) >= sizeof(param->colName)) {
    indexWarn("json key exceeds colName capacity, keyLen:%d, maxLen:%d, fall back to non-index filter",
              (int32_t)strlen(r->literal), (int32_t)sizeof(param->colName));
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  memcpy(param->colName, r->literal, strlen(r->literal));
  param->colValType = r->typeData;
  param->status = SFLT_COARSE_INDEX;
  return 0;
}
static int32_t sifNeedConvertCond(SNode *l, SNode *r) {
  if (nodeType(l) != QUERY_NODE_COLUMN || nodeType(r) != QUERY_NODE_VALUE) {
    return 0;
  }
  SColumnNode *c = (SColumnNode *)l;
  SValueNode  *v = (SValueNode *)r;
  int32_t      ctype = c->node.resType.type;
  int32_t      vtype = v->node.resType.type;
  if (!IS_VAR_DATA_TYPE(ctype) && IS_VAR_DATA_TYPE(vtype)) {
    return 1;
  }
  return 0;
}
static int32_t sifInitParamValByCol(SNode *r, SNode *l, SIFParam *param, SIFCtx *ctx) {
  param->status = SFLT_COARSE_INDEX;
  SColumnNode *cn = (SColumnNode *)r;
  SValueNode  *vn = (SValueNode *)l;
  if (sifIsNullValueNode(vn)) {
    param->status = SFLT_NOT_INDEX;
    return 0;
  }
  SDataType *pType = &cn->node.resType;
  int32_t    type = pType->type;

  SDataType *pVType = &vn->node.resType;
  int32_t    vtype = pVType->type;
  char      *pData = nodesGetValueFromNode(vn);
  int32_t    valLen = 0;
  char     **value = &param->condValue;

  if (IS_VAR_DATA_TYPE(type)) {
    int32_t dataLen = varDataTLen(pData);
    if (type == TSDB_DATA_TYPE_JSON) {
      if (*pData == TSDB_DATA_TYPE_NULL) {
        dataLen = 0;
      } else if (*pData == TSDB_DATA_TYPE_NCHAR) {
        dataLen = varDataTLen(pData);
      } else if (*pData == TSDB_DATA_TYPE_DOUBLE) {
        dataLen = LONG_BYTES;
      } else if (*pData == TSDB_DATA_TYPE_BOOL) {
        dataLen = CHAR_BYTES;
      }
      dataLen += CHAR_BYTES;
    }
    valLen = dataLen;
  } else {
    valLen = pType->bytes;
  }
  char *tv = taosMemoryCalloc(1, valLen + 1);
  if (tv == NULL) {
    return terrno;
  }

  memcpy(tv, pData, valLen);
  *value = tv;

  param->colId = -1;
  param->colValType = (uint8_t)(vn->node.resType.type);
  if (vn->literal != NULL && strlen(vn->literal) < sizeof(param->colName)) {
    memcpy(param->colName, vn->literal, strlen(vn->literal));
  } else {
    param->status = SFLT_NOT_INDEX;
  }
  return 0;
}
static int32_t sifInitParam(SNode *node, SIFParam *param, SIFCtx *ctx) {
  param->status = SFLT_COARSE_INDEX;
  param->api = *ctx->pAPI;

  switch (nodeType(node)) {
    case QUERY_NODE_VALUE: {
      SValueNode *vn = (SValueNode *)node;
      if (sifIsNullValueNode(vn)) {
        param->status = SFLT_NOT_INDEX;
        return 0;
      }
      SIF_ERR_RET(sifGetValueFromNode(node, &param->condValue));
      param->colId = -1;
      param->colValType = (uint8_t)(vn->node.resType.type);
      // The value node's charsetCxt is serialized as "CharsetName" and restored
      // on the vnode; it is NULL when client==server or on an old plan.
      param->charsetCxt = vn->charsetCxt;
      if (vn->literal != NULL && strlen(vn->literal) < sizeof(param->colName)) {
        memcpy(param->colName, vn->literal, strlen(vn->literal));
      } else {
        param->status = SFLT_NOT_INDEX;
      }
      break;
    }
    case QUERY_NODE_COLUMN: {
      SColumnNode *cn = (SColumnNode *)node;
      /*only support tag column*/
      SIF_ERR_RET(sifValidColumn(cn));

      param->isColumn = true;
      param->colId = cn->colId;
      param->colValType = cn->node.resType.type;
      memcpy(param->dbName, cn->dbName, sizeof(cn->dbName));
      memcpy(param->colName, cn->colName, sizeof(cn->colName));
      break;
    }
    case QUERY_NODE_NODE_LIST: {
      SIF_ERR_RET(sifCreateHashFromNodeList(node, &param->pFilter));
      // Don't store NODE_LIST to context to avoid double free
      // The pFilter will be managed by the caller (sifExecOper)
      break;
    }
    case QUERY_NODE_FUNCTION:
    case QUERY_NODE_OPERATOR:
    case QUERY_NODE_LOGIC_CONDITION: {
      SIFParam *res = (SIFParam *)taosHashGet(ctx->pRes, &node, POINTER_BYTES);
      if (NULL == res) {
        indexDebug("no result for node, type:%d, node:%p", nodeType(node), node);
        param->status = SFLT_NOT_INDEX;
        break;
      }
      *param = *res;
      // the ctx->pRes entry keeps the sole ownership of result/condValue/pFilter;
      // this copy only borrows them, otherwise the cleanup below and sifFreeRes
      // would both destroy them
      param->shared = true;
      break;
    }
    default:
      // Unsupported expression shapes (CASE WHEN, subquery nodes, ...) are not indexable.
      param->status = SFLT_NOT_INDEX;
      break;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t sifInitOperParams(SIFParam **params, SOperatorNode *node, SIFCtx *ctx) {
  int32_t code = 0;
  int32_t nParam = sifGetOperParamNum(node->opType);
  if (NULL == node->pLeft || (nParam == 2 && NULL == node->pRight)) {
    indexError("invalid operation node, left: %p, right: %p", node->pLeft, node->pRight);
    SIF_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  if (nParam == 2 && node->pRight != NULL && (nodeType(node->pRight)) != QUERY_NODE_VALUE) {
    bool isInList = (node->opType == OP_TYPE_IN && nodeType(node->pRight) == QUERY_NODE_NODE_LIST);
    if (!isInList) {
      indexDebug("right node should be value, node:%p, type:%d", node->pRight, nodeType(node->pRight));
      SIF_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
    }
  }

  if (node->opType == OP_TYPE_JSON_GET_VALUE) {
    return code;
  }

  if ((node->pLeft != NULL && nodeType(node->pLeft) == QUERY_NODE_COLUMN) &&
      (node->pRight != NULL && nodeType(node->pRight) == QUERY_NODE_VALUE)) {
    SColumnNode *cn = (SColumnNode *)(node->pLeft);
    if (cn->node.resType.type == TSDB_DATA_TYPE_JSON) {
      SIF_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
    }
  }

  SIFParam *paramList = taosMemoryCalloc(nParam, sizeof(SIFParam));

  if (NULL == paramList) {
    SIF_ERR_RET(terrno);
  }

  if (nodeType(node->pLeft) == QUERY_NODE_OPERATOR &&
      (((SOperatorNode *)(node->pLeft))->opType == OP_TYPE_JSON_GET_VALUE)) {
    SNode *interNode = (node->pLeft);
    SIF_ERR_JRET(sifInitJsonParam(interNode, &paramList[0], ctx));
    // sifInitJsonParam does not initialize the API table; the JSON index search must go through the
    // vnode callback so a concurrent "compact ... meta_only" cannot invalidate arg->ivtIdx mid-query.
    if (ctx != NULL && ctx->pAPI != NULL) {
      paramList[0].api = *ctx->pAPI;
    }
    if (nParam > 1) {
      SIF_ERR_JRET(sifInitParam(node->pRight, &paramList[1], ctx));
    }
    paramList[0].colValType = TSDB_DATA_TYPE_JSON;
    *params = paramList;
    return TSDB_CODE_SUCCESS;
  } else {
    SIF_ERR_JRET(sifInitParam(node->pLeft, &paramList[0], ctx));

    if (nParam > 1) {
      SIF_ERR_JRET(sifInitParam(node->pRight, &paramList[1], ctx));
      if (paramList[0].colValType == TSDB_DATA_TYPE_NCHAR &&
          nodeType(node->pRight) == QUERY_NODE_VALUE &&
          paramList[1].colValType == TSDB_DATA_TYPE_VARCHAR) {
        char *nchar = NULL;
        SIF_ERR_JRET(sifVarcharToNchar(paramList[1].condValue,
                                       paramList[1].charsetCxt, &nchar));
        taosMemoryFree(paramList[1].condValue);
        paramList[1].condValue = nchar;
        paramList[1].colValType = TSDB_DATA_TYPE_NCHAR;
      }
    }
    *params = paramList;
    return TSDB_CODE_SUCCESS;
  }
_return:
  for (int i = 0; i < nParam; i++) sifFreeParam(&paramList[i]);
  taosMemoryFree(paramList);
  SIF_RET(code);
}
static int32_t sifInitParamList(SIFParam **params, SNodeList *nodeList, SIFCtx *ctx) {
  int32_t   code = 0;
  int32_t   i = 0;
  SIFParam *tParams = taosMemoryCalloc(nodeList->length, sizeof(SIFParam));
  if (tParams == NULL) {
    indexError("failed to calloc, nodeList: %p", nodeList);
    SIF_ERR_RET(terrno);
  }

  SListCell *cell = nodeList->pHead;
  for (i = 0; i < nodeList->length; i++) {
    if (NULL == cell || NULL == cell->pNode) {
      SIF_ERR_JRET(TSDB_CODE_QRY_INVALID_INPUT);
    }
    SIF_ERR_JRET(sifInitParam(cell->pNode, &tParams[i], ctx));
    cell = cell->pNext;
  }
  *params = tParams;
  return TSDB_CODE_SUCCESS;

_return:
  for (int32_t j = 0; j < i; j++) {
    sifFreeParam(&tParams[j]);
  }
  taosMemoryFree(tParams);
  SIF_RET(code);
}
static int32_t sifExecFunction(SFunctionNode *node, SIFCtx *ctx, SIFParam *output) {
  indexDebug("index-filter does not support built-in functions");
  return sifSetNotIndex(output);
}

typedef int (*FilterFunc)(void *a, void *b, int16_t dtype);

static FORCE_INLINE int sifGreaterThan(void *a, void *b, int16_t dtype) {
  __compar_fn_t func = getComparFunc(dtype, 0);
  if (func == NULL) {
    return -1;
  }
  return tDoCompare(func, QUERY_GREATER_THAN, a, b);
}
static FORCE_INLINE int sifGreaterEqual(void *a, void *b, int16_t dtype) {
  __compar_fn_t func = getComparFunc(dtype, 0);
  if (func == NULL) {
    return -1;
  }
  return tDoCompare(func, QUERY_GREATER_EQUAL, a, b);
}
static FORCE_INLINE int sifLessEqual(void *a, void *b, int16_t dtype) {
  __compar_fn_t func = getComparFunc(dtype, 0);
  if (func == NULL) {
    return -1;
  }
  return tDoCompare(func, QUERY_LESS_EQUAL, a, b);
}
static FORCE_INLINE int sifLessThan(void *a, void *b, int16_t dtype) {
  __compar_fn_t func = getComparFunc(dtype, 0);
  if (func == NULL) {
    return -1;
  }
  return (int)tDoCompare(func, QUERY_LESS_THAN, a, b);
}
static FORCE_INLINE int sifEqual(void *a, void *b, int16_t dtype) {
  __compar_fn_t func = getComparFunc(dtype, 0);
  if (func == NULL) {
    return -1;
  }
  //__compar_fn_t func = idxGetCompar(dtype);
  return (int)tDoCompare(func, QUERY_TERM, a, b);
}
static FORCE_INLINE FilterFunc sifGetFilterFunc(EIndexQueryType type, bool *reverse, bool *equal) {
  if (type == QUERY_LESS_EQUAL || type == QUERY_LESS_THAN) {
    *reverse = true;
  } else {
    *reverse = false;
  }

  if (type == QUERY_LESS_EQUAL)
    return sifLessEqual;
  else if (type == QUERY_LESS_THAN)
    return sifLessThan;
  else if (type == QUERY_GREATER_EQUAL)
    return sifGreaterEqual;
  else if (type == QUERY_GREATER_THAN)
    return sifGreaterThan;
  else if (type == QUERY_TERM) {
    *equal = true;
    return sifEqual;
  }
  return NULL;
}
int32_t sifStr2Num(char *buf, int32_t len, int8_t type, void *val) {
  // signed/unsigned/float
  if (IS_SIGNED_NUMERIC_TYPE(type)) {
    int64_t v = 0;
    if (0 != toInteger(buf, len, 10, &v)) {
      return TSDB_CODE_INVALID_PARA;
    }
    if (type == TSDB_DATA_TYPE_BIGINT) {
      *(int64_t *)val = v;
    } else if (type == TSDB_DATA_TYPE_INT) {
      *(int32_t *)val = v;
    } else if (type == TSDB_DATA_TYPE_TINYINT) {
      *(int8_t *)val = v;
    } else if (type == TSDB_DATA_TYPE_SMALLINT) {
      *(int16_t *)val = v;
    }
  } else if (IS_FLOAT_TYPE(type)) {
    if (type == TSDB_DATA_TYPE_FLOAT) {
      *(float *)val = taosStr2Float(buf, NULL);
    } else {
      *(double *)val = taosStr2Double(buf, NULL);
    }
  } else if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
    uint64_t v = 0;
    if (0 != toUInteger(buf, len, 10, &v)) {
      return TSDB_CODE_INVALID_PARA;
    }
    if (type == TSDB_DATA_TYPE_UBIGINT) {
      *(uint64_t *)val = v;
    } else if (type == TSDB_DATA_TYPE_UINT) {
      *(uint32_t *)val = v;
    } else if (type == TSDB_DATA_TYPE_UTINYINT) {
      *(uint8_t *)val = v;
    } else if (type == TSDB_DATA_TYPE_USMALLINT) {
      *(uint16_t *)val = v;
    }
  } else {
    return TSDB_CODE_INVALID_PARA;
  }
  return 0;
}

static int32_t sifSetFltParam(SIFParam *left, SIFParam *right, SDataTypeBuf *typedata, SMetaFltParam *param) {
  int32_t code = 0;
  int8_t  ltype = left->colValType, rtype = right->colValType;
  // if (!IS_NUMERIC_TYPE(ltype) || !((IS_NUMERIC_TYPE(rtype)) || rtype == TSDB_DATA_TYPE_VARCHAR)) {
  //   return TSDB_CODE_INVALID_PARA;
  // }
  if (IS_VAR_DATA_TYPE(ltype)) {
    if (ltype == TSDB_DATA_TYPE_VARCHAR || ltype == TSDB_DATA_TYPE_BINARY || ltype == TSDB_DATA_TYPE_VARBINARY ||
        ltype == TSDB_DATA_TYPE_NCHAR) {
      return 0;
    } else {
      return TSDB_CODE_INVALID_PARA;
    }
  }

  if (ltype == TSDB_DATA_TYPE_FLOAT) {
    float f = 0;
    if (IS_NUMERIC_TYPE(rtype)) {
      SIF_DATA_CONVERT(rtype, right->condValue, f);
    } else {
      SIF_ERR_RET(sifStr2Num(varDataVal(right->condValue), varDataLen(right->condValue), TSDB_DATA_TYPE_FLOAT, &f));
    }
    typedata->f = f;
    param->val = &typedata->f;
  } else if (ltype == TSDB_DATA_TYPE_DOUBLE) {
    double d = 0;
    if (IS_NUMERIC_TYPE(rtype)) {
      SIF_DATA_CONVERT(rtype, right->condValue, d);
    } else {
      SIF_ERR_RET(sifStr2Num(varDataVal(right->condValue), varDataLen(right->condValue), TSDB_DATA_TYPE_DOUBLE, &d));
    }
    typedata->d = d;
    param->val = &typedata->d;
  } else if (ltype == TSDB_DATA_TYPE_BIGINT) {
    int64_t i64 = 0;
    if (IS_NUMERIC_TYPE(rtype)) {
      SIF_DATA_CONVERT(rtype, right->condValue, i64);
    } else {
      SIF_ERR_RET(sifStr2Num(varDataVal(right->condValue), varDataLen(right->condValue), TSDB_DATA_TYPE_BIGINT, &i64));
    }
    typedata->i64 = i64;
    param->val = &typedata->i64;
  } else if (ltype == TSDB_DATA_TYPE_INT) {
    int32_t i32 = 0;
    if (IS_NUMERIC_TYPE(rtype)) {
      SIF_DATA_CONVERT(rtype, right->condValue, i32);
    } else {
      SIF_ERR_RET(sifStr2Num(varDataVal(right->condValue), varDataLen(right->condValue), TSDB_DATA_TYPE_INT, &i32));
    }
    typedata->i32 = i32;
    param->val = &typedata->i32;
  } else if (ltype == TSDB_DATA_TYPE_SMALLINT) {
    int16_t i16 = 0;
    if (IS_NUMERIC_TYPE(rtype)) {
      SIF_DATA_CONVERT(rtype, right->condValue, i16);
    } else {
      SIF_ERR_RET(
          sifStr2Num(varDataVal(right->condValue), varDataLen(right->condValue), TSDB_DATA_TYPE_SMALLINT, &i16));
    }

    typedata->i16 = i16;
    param->val = &typedata->i16;
  } else if (ltype == TSDB_DATA_TYPE_TINYINT) {
    int8_t i8 = 0;
    if (IS_NUMERIC_TYPE(rtype)) {
      SIF_DATA_CONVERT(rtype, right->condValue, i8);
    } else {
      SIF_ERR_RET(sifStr2Num(varDataVal(right->condValue), varDataLen(right->condValue), TSDB_DATA_TYPE_TINYINT, &i8));
    }
    typedata->i8 = i8;
    param->val = &typedata->i8;
  } else if (ltype == TSDB_DATA_TYPE_UBIGINT) {
    uint64_t u64 = 0;
    if (IS_NUMERIC_TYPE(rtype)) {
      SIF_DATA_CONVERT(rtype, right->condValue, u64);
    } else {
      SIF_ERR_RET(sifStr2Num(varDataVal(right->condValue), varDataLen(right->condValue), TSDB_DATA_TYPE_UBIGINT, &u64));
    }
    typedata->u64 = u64;
    param->val = &typedata->u64;
  } else if (ltype == TSDB_DATA_TYPE_UINT) {
    uint32_t u32 = 0;
    if (IS_NUMERIC_TYPE(rtype)) {
      SIF_DATA_CONVERT(rtype, right->condValue, u32);
    } else {
      SIF_ERR_RET(sifStr2Num(varDataVal(right->condValue), varDataLen(right->condValue), TSDB_DATA_TYPE_UINT, &u32));
    }
    typedata->u32 = u32;
    param->val = &typedata->u32;
  } else if (ltype == TSDB_DATA_TYPE_USMALLINT) {
    uint16_t u16 = 0;
    if (IS_NUMERIC_TYPE(rtype)) {
      SIF_DATA_CONVERT(rtype, right->condValue, u16);
    } else {
      SIF_ERR_RET(
          sifStr2Num(varDataVal(right->condValue), varDataLen(right->condValue), TSDB_DATA_TYPE_USMALLINT, &u16));
    }
    typedata->u16 = u16;
    param->val = &typedata->u16;
  } else if (ltype == TSDB_DATA_TYPE_UTINYINT) {
    uint8_t u8 = 0;
    if (IS_NUMERIC_TYPE(rtype)) {
      SIF_DATA_CONVERT(rtype, right->condValue, u8);
    } else {
      SIF_ERR_RET(sifStr2Num(varDataVal(right->condValue), varDataLen(right->condValue), TSDB_DATA_TYPE_UTINYINT, &u8));
    }
    typedata->u8 = u8;
    param->val = &typedata->u8;
  }
  return 0;
}

static FORCE_INLINE bool sifIsIndexStringType(int8_t type) {
  return type == TSDB_DATA_TYPE_VARCHAR || type == TSDB_DATA_TYPE_BINARY ||
         type == TSDB_DATA_TYPE_VARBINARY || type == TSDB_DATA_TYPE_NCHAR;
}

static int64_t sifReadSignedProbe(const char *pData, int8_t type) {
  switch (type) {
    case TSDB_DATA_TYPE_TINYINT: {
      int8_t v = 0;
      memcpy(&v, pData, sizeof(v));
      return v;
    }
    case TSDB_DATA_TYPE_SMALLINT: {
      int16_t v = 0;
      memcpy(&v, pData, sizeof(v));
      return v;
    }
    case TSDB_DATA_TYPE_INT: {
      int32_t v = 0;
      memcpy(&v, pData, sizeof(v));
      return v;
    }
    case TSDB_DATA_TYPE_BIGINT: {
      int64_t v = 0;
      memcpy(&v, pData, sizeof(v));
      return v;
    }
    default:
      return 0;
  }
}

static uint64_t sifReadUnsignedProbe(const char *pData, int8_t type) {
  switch (type) {
    case TSDB_DATA_TYPE_UTINYINT: {
      uint8_t v = 0;
      memcpy(&v, pData, sizeof(v));
      return v;
    }
    case TSDB_DATA_TYPE_USMALLINT: {
      uint16_t v = 0;
      memcpy(&v, pData, sizeof(v));
      return v;
    }
    case TSDB_DATA_TYPE_UINT: {
      uint32_t v = 0;
      memcpy(&v, pData, sizeof(v));
      return v;
    }
    case TSDB_DATA_TYPE_UBIGINT: {
      uint64_t v = 0;
      memcpy(&v, pData, sizeof(v));
      return v;
    }
    default:
      return 0;
  }
}

static bool sifSignedFitsType(int64_t v, int8_t type) {
  switch (type) {
    case TSDB_DATA_TYPE_TINYINT:
      return IS_VALID_TINYINT(v);
    case TSDB_DATA_TYPE_SMALLINT:
      return IS_VALID_SMALLINT(v);
    case TSDB_DATA_TYPE_INT:
      return IS_VALID_INT(v);
    case TSDB_DATA_TYPE_BIGINT:
      return IS_VALID_INT64(v);
    default:
      return false;
  }
}

static bool sifUnsignedFitsType(uint64_t v, int8_t type) {
  switch (type) {
    case TSDB_DATA_TYPE_UTINYINT:
      return v <= UINT8_MAX;
    case TSDB_DATA_TYPE_USMALLINT:
      return v <= UINT16_MAX;
    case TSDB_DATA_TYPE_UINT:
      return v <= UINT32_MAX;
    case TSDB_DATA_TYPE_UBIGINT:
      return true;
    default:
      return false;
  }
}

// The tag index result is exact for a comparison only when both operands share
// the same comparison domain, so the scalar re-check can never reject a row the
// index returned. String probes must match the column encoding exactly; numeric
// probes may only widen within the same signed/unsigned domain; other fixed-width
// types require an identical type.
static bool sifIsExactCompareType(const SIFParam *left, const SIFParam *right) {
  int8_t lType = left->colValType;
  int8_t rType = right->colValType;
  if (lType == TSDB_DATA_TYPE_JSON || rType == TSDB_DATA_TYPE_JSON) {
    return false;
  }
  if (sifIsIndexStringType(lType) || sifIsIndexStringType(rType)) {
    return lType == rType;
  }
  if (lType == rType) {
    return true;
  }
  // sifShouldUseIndexBasedOnType only allows same-domain signed widening.
  return IS_SIGNED_NUMERIC_TYPE(lType) && IS_SIGNED_NUMERIC_TYPE(rType);
}

// An IN probe is exact only if its conversion to the column type is lossless;
// lossy probes still yield valid candidates but must stay COARSE.
static bool sifIsInProbeExact(const SIFParam *left, const SInFilterValue *inValue) {
  int8_t colType = left->colValType;
  int8_t valType = inValue->valType;
  if (colType == valType) {
    return true;
  }
  if (sifIsIndexStringType(colType)) {
    if (colType == TSDB_DATA_TYPE_NCHAR) {
      return valType == TSDB_DATA_TYPE_NCHAR || valType == TSDB_DATA_TYPE_VARCHAR;
    }
    return valType == colType;
  }
  if (IS_SIGNED_NUMERIC_TYPE(colType)) {
    if (IS_SIGNED_NUMERIC_TYPE(valType)) {
      if (colType >= valType) {
        return true;
      }
      return sifSignedFitsType(sifReadSignedProbe(inValue->data, valType), colType);
    }
    if (IS_UNSIGNED_NUMERIC_TYPE(valType)) {
      uint64_t u = sifReadUnsignedProbe(inValue->data, valType);
      return u <= (uint64_t)INT64_MAX && sifSignedFitsType((int64_t)u, colType);
    }
    return false;
  }
  if (IS_UNSIGNED_NUMERIC_TYPE(colType)) {
    if (IS_UNSIGNED_NUMERIC_TYPE(valType)) {
      return sifUnsignedFitsType(sifReadUnsignedProbe(inValue->data, valType), colType);
    }
    if (IS_SIGNED_NUMERIC_TYPE(valType)) {
      int64_t v = sifReadSignedProbe(inValue->data, valType);
      return v >= 0 && sifUnsignedFitsType((uint64_t)v, colType);
    }
    return false;
  }
  if (colType == TSDB_DATA_TYPE_DOUBLE) {
    return valType == TSDB_DATA_TYPE_DOUBLE;
  }
  return false;
}

static bool sifInProbesExact(const SIFParam *left, SHashObj *pFilter) {
  void *pIter = taosHashIterate(pFilter, NULL);
  while (pIter != NULL) {
    SInFilterValue *inValue = (SInFilterValue *)pIter;
    if (!sifIsInProbeExact(left, inValue)) {
      return false;
    }
    pIter = taosHashIterate(pFilter, pIter);
  }
  return true;
}

static int8_t sifShouldUseIndexBasedOnType(SIFParam *left, SIFParam *right) {
  // not compress
  if (left->colValType == TSDB_DATA_TYPE_FLOAT) return 0;
  // Only a tag column on the left can bound an index scan (rejects constants,
  // column-to-column comparisons and derived operands).
  if (!left->isColumn || left->colId < 0) return 0;

  // right->condValue is NULL when right operand is a column reference, not a value
  if (right->condValue == NULL) return 0;

  if (left->colValType == TSDB_DATA_TYPE_GEOMETRY || right->colValType == TSDB_DATA_TYPE_GEOMETRY ||
      left->colValType == TSDB_DATA_TYPE_JSON || right->colValType == TSDB_DATA_TYPE_JSON) {
    return 0;
  }

  if (IS_VAR_DATA_TYPE(left->colValType)) {
    // Only string types with matching encodings may probe a string tag index.
    if (!sifIsIndexStringType(left->colValType) || !sifIsIndexStringType(right->colValType)) return 0;
    // NCHAR tag-index probes must be UCS-4. Actual execution converts string
    // constants before parameter initialization; hint-only walks do not.
    if (left->colValType == TSDB_DATA_TYPE_NCHAR) {
      return right->colValType == TSDB_DATA_TYPE_NCHAR;
    }
    if (right->colValType == TSDB_DATA_TYPE_NCHAR) return 0;
  } else if (IS_NUMERIC_TYPE(left->colValType)) {
    if (IS_SIGNED_NUMERIC_TYPE(left->colValType) && IS_SIGNED_NUMERIC_TYPE(right->colValType)) {
      if (left->colValType >= right->colValType) {
        return 1;  // use index
      } else {
        return 0;  // not use index
      }
    } else {
      return 0;
    }
  } else {
    // BOOL/TIMESTAMP and other fixed-width tags pass raw bytes through, so require an exact type match.
    if (left->colValType != right->colValType) return 0;
  }
  return 1;
}

// Function to check if all values in IN operation are compatible with column type for index usage
static int8_t sifShouldUseIndexForInOperator(SIFParam *left, SIFParam *right) {
  if (!left->isColumn || left->colId < 0) return 0;

  // Basic checks first
  if (left->colValType == TSDB_DATA_TYPE_FLOAT) return 0;

  if (left->colValType == TSDB_DATA_TYPE_GEOMETRY || left->colValType == TSDB_DATA_TYPE_JSON) {
    return 0;
  }
  if (IS_NUMERIC_TYPE(left->colValType) && !sifIsInNumericType(left->colValType)) {
    return 0;
  }

  if (right->pFilter == NULL || taosHashGetSize(right->pFilter) == 0) {
    return 0;
  }

  // Iterate through all values in the hash table and check type compatibility
  void *pIter = taosHashIterate(right->pFilter, NULL);
  while (pIter != NULL) {
    // Get the stored value information
    SInFilterValue *inValue = (SInFilterValue *)pIter;
    uint8_t         valueType = inValue->valType;

    // Check for unsupported types in values
    if (valueType == TSDB_DATA_TYPE_GEOMETRY || valueType == TSDB_DATA_TYPE_JSON ||
        valueType == TSDB_DATA_TYPE_NULL) {
      return 0;
    }

    // Type compatibility check - similar logic to sifShouldUseIndexBasedOnType
    if (IS_VAR_DATA_TYPE(left->colValType)) {
      if (!IS_VAR_DATA_TYPE(valueType)) {
        return 0;  // Incompatible: column is var type but value is not
      }
      if (!(left->colValType == TSDB_DATA_TYPE_VARCHAR || left->colValType == TSDB_DATA_TYPE_BINARY ||
            left->colValType == TSDB_DATA_TYPE_VARBINARY || left->colValType == TSDB_DATA_TYPE_NCHAR)) {
        return 0;
      }
      if (!(valueType == TSDB_DATA_TYPE_VARCHAR || valueType == TSDB_DATA_TYPE_BINARY ||
            valueType == TSDB_DATA_TYPE_VARBINARY || valueType == TSDB_DATA_TYPE_NCHAR)) {
        return 0;
      }
      // NCHAR tag-index probes must be UCS-4; VARCHAR list values are converted in sifDoIndex.
      if (left->colValType == TSDB_DATA_TYPE_NCHAR) {
        if (valueType != TSDB_DATA_TYPE_NCHAR && valueType != TSDB_DATA_TYPE_VARCHAR) {
          return 0;
        }
      } else if (valueType == TSDB_DATA_TYPE_NCHAR) {
        // A UCS-4 literal cannot be compared bytewise with a non-NCHAR tag index key.
        return 0;
      }
    } else if (IS_NUMERIC_TYPE(left->colValType)) {
      // Numeric values are converted by sifSetFltParam; byte-string values are parsed by sifStr2Num there.
      if (!(sifIsInNumericType(valueType) || valueType == TSDB_DATA_TYPE_VARCHAR ||
            valueType == TSDB_DATA_TYPE_BINARY || valueType == TSDB_DATA_TYPE_VARBINARY)) {
        return 0;
      }
    } else if (valueType != left->colValType) {
      // BOOL/TIMESTAMP and other non-numeric columns require an exact type match.
      return 0;
    }

    pIter = taosHashIterate(right->pFilter, pIter);
  }

  return 1;  // All values are compatible with column type
}

// Predict the status that sifDoIndex will produce without touching the meta
// API, so hint-only walks (idxGetFltStatus) agree with real execution.
// The hint cannot inspect per-column index flags, so an unindexed same-type tag
// column is predicted as indexed and sifDoIndex later returns NOT_INDEX; that is
// harmless because doFilterTag reports the status of the real execution.
static SIdxFltStatus sifPredictOperStatus(int8_t operType, SIFParam *left, SIFParam *right) {
  EIndexQueryType qtype = 0;
  if (sifGetFuncFromSql(operType, &qtype) != 0) {
    return SFLT_NOT_INDEX;
  }
  if (operType == OP_TYPE_IN) {
    if (right == NULL || right->pFilter == NULL || !sifShouldUseIndexForInOperator(left, right)) {
      return SFLT_NOT_INDEX;
    }
    return sifInProbesExact(left, right->pFilter) ? SFLT_ACCURATE_INDEX : SFLT_COARSE_INDEX;
  }
  if (right == NULL || right->condValue == NULL) {
    return SFLT_NOT_INDEX;
  }
  if (left->colValType == TSDB_DATA_TYPE_JSON) {
    return SFLT_COARSE_INDEX;
  }
  if (!sifShouldUseIndexBasedOnType(left, right)) {
    return SFLT_NOT_INDEX;
  }
  bool reverse = false, equal = false;
  if (sifGetFilterFunc(qtype, &reverse, &equal) == NULL) {
    return SFLT_NOT_INDEX;
  }
  return sifIsExactCompareType(left, right) ? SFLT_ACCURATE_INDEX : SFLT_COARSE_INDEX;
}

// JSON string values are UCS-4, just like NCHAR. Only VARCHAR probes need
// decoding with the connection charset; persisted keys never use a locale.
static int32_t sifJsonNormalizeProbeVal(SIFParam *right) {
  if (right->condValue == NULL || right->colValType != TSDB_DATA_TYPE_VARCHAR) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t capacity = varDataLen(right->condValue) * TSDB_NCHAR_SIZE;
  char *value = taosMemoryMalloc(capacity + VARSTR_HEADER_SIZE);
  if (value == NULL) return terrno;
  int32_t length = 0;
  if (!taosMbsToUcs4(varDataVal(right->condValue), varDataLen(right->condValue),
                      (TdUcs4 *)varDataVal(value), capacity, &length, right->charsetCxt)) {
    taosMemoryFree(value);
    return TSDB_CODE_CHARSET_CONVERT_ERROR;
  }
  if (length > UINT16_MAX) {
    taosMemoryFree(value);
    return TSDB_CODE_INVALID_DATA_FMT;
  }
  varDataSetLen(value, length);
  taosMemoryFree(right->condValue);
  right->condValue = value;
  right->colValType = TSDB_DATA_TYPE_NCHAR;
  return TSDB_CODE_SUCCESS;
}

static int32_t sifDoIndex(SIFParam *left, SIFParam *right, int8_t operType, SIFParam *output) {
  int             ret = 0;
  SIndexMetaArg  *arg = &output->arg;
  EIndexQueryType qtype = 0;
  if (sifGetFuncFromSql(operType, &qtype) != 0) {
    return sifSetNotIndex(output);
  }

  // Handle IN operator with multiple values
  if (operType == OP_TYPE_IN) {
    if (right == NULL || right->pFilter == NULL || !sifShouldUseIndexForInOperator(left, right)) {
      return sifSetNotIndex(output);
    }

    // For IN operator, do one equality probe per value; the result is the union of all probes.
    void *pIter = taosHashIterate(right->pFilter, NULL);
    while (pIter != NULL) {
      SInFilterValue *inValue = (SInFilterValue *)pIter;
      SIFParam        rightTmp = {0};
      rightTmp.condValue = inValue->data;
      rightTmp.colValType = inValue->valType;
      rightTmp.charsetCxt = inValue->charsetCxt;
      char *ncharVal = NULL;
      if (left->colValType == TSDB_DATA_TYPE_NCHAR && inValue->valType == TSDB_DATA_TYPE_VARCHAR) {
        if (sifVarcharToNchar(inValue->data, inValue->charsetCxt, &ncharVal) != 0) {
          return sifSetNotIndex(output);
        }
        rightTmp.condValue = ncharVal;
        rightTmp.colValType = TSDB_DATA_TYPE_NCHAR;
      }

      SDataTypeBuf typedata;
      memset(&typedata, 0, sizeof(typedata));

      SMetaFltParam param = {.suid = arg->suid,
                             .cid = left->colId,
                             .type = left->colValType,
                             .val = rightTmp.condValue,
                             .reverse = false,
                             .equal = true,
                             .filterFunc = sifEqual,
                             .matchType = SMETA_FLT_MATCH_CMP};

      if (sifSetFltParam(left, &rightTmp, &typedata, &param) != 0) {
        taosMemoryFree(ncharVal);
        return sifSetNotIndex(output);
      }

      ret = left->api.metaFilterTableIds(arg->metaEx, &param, output->result);
      taosMemoryFree(ncharVal);
      if (ret != 0) {
        return sifSetNotIndex(output);
      }

      pIter = taosHashIterate(right->pFilter, pIter);
    }

    sifSortUniqueUids(output->result);
    output->status =
        sifInProbesExact(left, right->pFilter) ? SFLT_ACCURATE_INDEX : SFLT_COARSE_INDEX;
    return 0;
  }

  if (right == NULL || right->condValue == NULL) {
    return sifSetNotIndex(output);
  }

  if (left->colValType == TSDB_DATA_TYPE_JSON) {
    // Normalize string probes to the same UCS-4 representation as tag values.
    if (sifJsonNormalizeProbeVal(right) != TSDB_CODE_SUCCESS) {
      return sifSetNotIndex(output);
    }

    SIndexTerm *tm = indexTermCreate(arg->suid, DEFAULT, right->colValType, left->colName, strlen(left->colName),
                                     right->condValue, IS_VAR_DATA_TYPE(right->colValType) ? varDataLen(right->condValue) : tDataTypes[right->colValType].bytes);
    if (tm == NULL) {
      return terrno;
    }

    SIndexMultiTermQuery *mtm = indexMultiTermQueryCreate(MUST);
    if (mtm == NULL) {
      indexTermDestroy(tm);
      return terrno;
    }

    if ((ret = indexMultiTermQueryAdd(mtm, tm, qtype)) != 0) {
      indexMultiTermQueryDestroy(mtm);
      return ret;
    }

    // Through the vnode when it can: the index belongs to the meta storage, which "compact ... meta_only" closes and
    // reopens under the meta lock, so a pointer taken earlier (arg->ivtIdx) may be gone by now.
    if (left->api.metaJsonIndexSearch != NULL) {
      ret = left->api.metaJsonIndexSearch(arg->metaEx, mtm, output->result);
    } else {
      ret = indexJsonSearch(arg->ivtIdx, mtm, output->result);
    }
    indexMultiTermQueryDestroy(mtm);
    if (ret != 0) {
      return sifSetNotIndex(output);
    }
    sifSortUniqueUids(output->result);
    output->status = SFLT_COARSE_INDEX;
    return 0;
  }

  int8_t useIndex = sifShouldUseIndexBasedOnType(left, right);
  if (!useIndex) {
    return sifSetNotIndex(output);
  }

  bool       reverse = false, equal = false;
  FilterFunc filterFunc = sifGetFilterFunc(qtype, &reverse, &equal);
  if (filterFunc == NULL) {
    return sifSetNotIndex(output);
  }

  SMetaFltParam param = {.suid = arg->suid,
                         .cid = left->colId,
                         .type = left->colValType,
                         .val = right->condValue,
                         .reverse = reverse,
                         .equal = equal,
                         .filterFunc = filterFunc,
                         .matchType = SMETA_FLT_MATCH_CMP};

  SDataTypeBuf typedata;
  memset(&typedata, 0, sizeof(typedata));

  if (sifSetFltParam(left, right, &typedata, &param) != 0) {
    return sifSetNotIndex(output);
  }

  ret = left->api.metaFilterTableIds(arg->metaEx, &param, output->result);
  if (ret != 0) {
    return sifSetNotIndex(output);
  }
  sifSortUniqueUids(output->result);
  output->status = sifIsExactCompareType(left, right) ? SFLT_ACCURATE_INDEX : SFLT_COARSE_INDEX;
  return 0;
}

static int32_t sifDoNullIndex(SIFParam *left, bool isNull, SIFParam *output) {
  SIndexMetaArg *arg = &output->arg;
  SMetaFltParam  param = {.suid = arg->suid,
                          .cid = left->colId,
                          .type = left->colValType,
                          .val = NULL,
                          .reverse = false,
                          .equal = false,
                          .filterFunc = NULL,
                          .matchType = isNull ? SMETA_FLT_MATCH_IS_NULL : SMETA_FLT_MATCH_IS_NOT_NULL};
  int32_t        ret = left->api.metaFilterTableIds(arg->metaEx, &param, output->result);
  if (ret != 0) {
    return sifSetNotIndex(output);
  }
  sifSortUniqueUids(output->result);
  output->status = SFLT_COARSE_INDEX;
  return 0;
}

static FORCE_INLINE int32_t sifLessThanFunc(SIFParam *left, SIFParam *right, SIFParam *output) {
  int id = OP_TYPE_LOWER_THAN;
  return sifDoIndex(left, right, id, output);
}
static FORCE_INLINE int32_t sifLessEqualFunc(SIFParam *left, SIFParam *right, SIFParam *output) {
  int id = OP_TYPE_LOWER_EQUAL;
  return sifDoIndex(left, right, id, output);
}

static FORCE_INLINE int32_t sifGreaterThanFunc(SIFParam *left, SIFParam *right, SIFParam *output) {
  int id = OP_TYPE_GREATER_THAN;
  return sifDoIndex(left, right, id, output);
}
static FORCE_INLINE int32_t sifGreaterEqualFunc(SIFParam *left, SIFParam *right, SIFParam *output) {
  int id = OP_TYPE_GREATER_EQUAL;
  return sifDoIndex(left, right, id, output);
}

static FORCE_INLINE int32_t sifEqualFunc(SIFParam *left, SIFParam *right, SIFParam *output) {
  int id = OP_TYPE_EQUAL;
  return sifDoIndex(left, right, id, output);
}
static FORCE_INLINE int32_t sifNotEqualFunc(SIFParam *left, SIFParam *right, SIFParam *output) {
  int id = OP_TYPE_NOT_EQUAL;
  return sifDoIndex(left, right, id, output);
}
static FORCE_INLINE int32_t sifInFunc(SIFParam *left, SIFParam *right, SIFParam *output) {
  int id = OP_TYPE_IN;
  return sifDoIndex(left, right, id, output);
}
static FORCE_INLINE int32_t sifNotInFunc(SIFParam *left, SIFParam *right, SIFParam *output) {
  int id = OP_TYPE_NOT_IN;
  return sifDoIndex(left, right, id, output);
}
static FORCE_INLINE int32_t sifLikeFunc(SIFParam *left, SIFParam *right, SIFParam *output) {
  int id = OP_TYPE_LIKE;
  return sifDoIndex(left, right, id, output);
}
static FORCE_INLINE int32_t sifNotLikeFunc(SIFParam *left, SIFParam *right, SIFParam *output) {
  int id = OP_TYPE_NOT_LIKE;
  return sifDoIndex(left, right, id, output);
}

static FORCE_INLINE int32_t sifMatchFunc(SIFParam *left, SIFParam *right, SIFParam *output) {
  int id = OP_TYPE_MATCH;
  return sifDoIndex(left, right, id, output);
}
static FORCE_INLINE int32_t sifNotMatchFunc(SIFParam *left, SIFParam *right, SIFParam *output) {
  int id = OP_TYPE_NMATCH;
  return sifDoIndex(left, right, id, output);
}
static FORCE_INLINE int32_t sifJsonContains(SIFParam *left, SIFParam *right, SIFParam *output) {
  int id = OP_TYPE_JSON_CONTAINS;
  return sifDoIndex(left, right, id, output);
}
static FORCE_INLINE int32_t sifJsonGetValue(SIFParam *left, SIFParam *rigth, SIFParam *output) {
  // return 0
  return 0;
}

static FORCE_INLINE int32_t sifDefaultFunc(SIFParam *left, SIFParam *right, SIFParam *output) {
  // add more except
  return TSDB_CODE_QRY_INVALID_INPUT;
}

static FORCE_INLINE int32_t sifGetOperFn(int32_t funcId, sif_func_t *func, SIdxFltStatus *status) {
  // impl later
  *status = SFLT_ACCURATE_INDEX;
  switch (funcId) {
    case OP_TYPE_GREATER_THAN:
      *func = sifGreaterThanFunc;
      return 0;
    case OP_TYPE_GREATER_EQUAL:
      *func = sifGreaterEqualFunc;
      return 0;
    case OP_TYPE_LOWER_THAN:
      *func = sifLessThanFunc;
      return 0;
    case OP_TYPE_LOWER_EQUAL:
      *func = sifLessEqualFunc;
      return 0;
    case OP_TYPE_EQUAL:
      *func = sifEqualFunc;
      return 0;
    case OP_TYPE_NOT_EQUAL:
      *status = SFLT_NOT_INDEX;
      *func = sifNotEqualFunc;
      return 0;
    case OP_TYPE_IN:
      *status = SFLT_ACCURATE_INDEX;
      *func = sifInFunc;
      return 0;
    case OP_TYPE_NOT_IN:
      *status = SFLT_NOT_INDEX;
      *func = sifNotInFunc;
      return 0;
    case OP_TYPE_LIKE:
      *status = SFLT_NOT_INDEX;
      *func = sifLikeFunc;
      return 0;
    case OP_TYPE_NOT_LIKE:
      *status = SFLT_NOT_INDEX;
      *func = sifNotLikeFunc;
      return 0;
    case OP_TYPE_MATCH:
      *status = SFLT_NOT_INDEX;
      *func = sifMatchFunc;
      return 0;
    case OP_TYPE_NMATCH:
      *status = SFLT_NOT_INDEX;
      *func = sifNotMatchFunc;
      return 0;
    case OP_TYPE_JSON_CONTAINS:
      *status = SFLT_COARSE_INDEX;
      *func = sifJsonContains;
      return 0;
    case OP_TYPE_JSON_GET_VALUE:
      *status = SFLT_COARSE_INDEX;
      *func = sifJsonGetValue;
      return 0;
    default:
      *status = SFLT_NOT_INDEX;
      *func = sifNullFunc;
      return 0;
  }
  return 0;
}

static int32_t sifExecOper(SOperatorNode *node, SIFCtx *ctx, SIFParam *output) {
  int32_t       code = 0;
  SOperatorNode reversed = {0};
  if (node == NULL || node->pLeft == NULL) {
    return sifSetNotIndex(output);
  }
  // The inner JSON path operator is consumed directly by the outer comparison's parameter init.
  if (node->opType == OP_TYPE_JSON_GET_VALUE) {
    return sifSetNotIndex(output);
  }

  // Normalize "literal op column" into "column flipped_op literal".
  if (node->pRight != NULL && nodeType(node->pLeft) == QUERY_NODE_VALUE &&
      nodeType(node->pRight) == QUERY_NODE_COLUMN) {
    EOperatorType flipped = sifFlipCompareOp(node->opType);
    if (flipped == OP_TYPE_COMPARE_MAX_VALUE) {
      return sifSetNotIndex(output);
    }
    reversed = *node;
    reversed.opType = flipped;
    reversed.pLeft = node->pRight;
    reversed.pRight = node->pLeft;
    node = &reversed;
  }

  if (sifValidOp(node->opType) < 0) {
    return sifSetNotIndex(output);
  }

  int32_t nParam = sifGetOperParamNum(node->opType);
  bool    isNullOp = (node->opType == OP_TYPE_IS_NULL || node->opType == OP_TYPE_IS_NOT_NULL);
  if (!isNullOp && nParam <= 1) {
    return sifSetNotIndex(output);
  }

  SIFParam *params = NULL;
  code = sifInitOperParams(&params, node, ctx);
  if (code != TSDB_CODE_SUCCESS) {
    if (code == TSDB_CODE_QRY_INVALID_INPUT || code == TSDB_CODE_INVALID_PARA) {
      return sifSetNotIndex(output);
    }
    ctx->code = code;
    return code;
  }

  output->arg = ctx->arg;
  if (isNullOp) {
    if (params[0].status == SFLT_NOT_INDEX || !params[0].isColumn || params[0].colId < 0 ||
        params[0].colValType == TSDB_DATA_TYPE_JSON || params[0].colValType == TSDB_DATA_TYPE_GEOMETRY) {
      code = sifSetNotIndex(output);
      goto _return;
    }
    if (ctx->noExec) {
      output->status = SFLT_COARSE_INDEX;
      goto _return;
    }
    code = sifDoNullIndex(&params[0], node->opType == OP_TYPE_IS_NULL, output);
    goto _return;
  }

  if (params[0].status == SFLT_NOT_INDEX ||
      (nParam > 1 && (params[1].status == SFLT_NOT_INDEX))) {
    code = sifSetNotIndex(output);
    goto _return;
  }

  sif_func_t   operFn = sifNullFunc;
  SIdxFltStatus opStatus = SFLT_NOT_INDEX;
  code = sifGetOperFn(node->opType, &operFn, &opStatus);
  if (code != 0 || operFn == NULL || opStatus == SFLT_NOT_INDEX) {
    code = sifSetNotIndex(output);
    goto _return;
  }

  if (ctx->noExec) {
    output->status = sifPredictOperStatus(node->opType, &params[0], nParam > 1 ? &params[1] : NULL);
    code = 0;
    goto _return;
  }

  output->status = opStatus;
  code = operFn(&params[0], nParam > 1 ? &params[1] : NULL, output);
  if (code != 0) {
    code = sifSetNotIndex(output);
  }
_return:
  for (int i = 0; i < nParam; i++) sifFreeParam(&params[i]);
  taosMemoryFree(params);
  return code;
}

static int32_t sifExecLogic(SLogicConditionNode *node, SIFCtx *ctx, SIFParam *output) {
  if (NULL == node->pParameterList || node->pParameterList->length <= 0) {
    indexWarn("invalid logic parameter list, list:%p, paramNum:%d", node->pParameterList,
              node->pParameterList ? node->pParameterList->length : 0);
    return sifSetNotIndex(output);
  }

  int32_t   code = TSDB_CODE_SUCCESS;
  SIFParam *params = NULL;
  code = sifInitParamList(&params, node->pParameterList, ctx);
  if (code != TSDB_CODE_SUCCESS) {
    if (code == TSDB_CODE_QRY_INVALID_INPUT || code == TSDB_CODE_INVALID_PARA) {
      return sifSetNotIndex(output);
    }
    SIF_RET(code);
  }

  if (!ctx->noExec) {
    if (output->result != NULL) {
      taosArrayClear(output->result);
    }
    if (node->condType == LOGIC_COND_TYPE_NOT) {
      output->status = SFLT_NOT_INDEX;
    } else if (node->condType == LOGIC_COND_TYPE_AND) {
      bool hasIndex = false;
      bool allAccurate = true;
      for (int32_t m = 0; m < node->pParameterList->length; m++) {
        if (params[m].status == SFLT_NOT_INDEX || params[m].result == NULL) {
          allAccurate = false;
          continue;
        }
        if (params[m].status != SFLT_ACCURATE_INDEX) {
          allAccurate = false;
        }
        if (!hasIndex) {
          code = sifAppendUids(output->result, params[m].result);
          if (code != 0) goto _return;
          hasIndex = true;
        } else {
          if (taosArrayGetSize(params[m].result) == 0) {
            taosArrayClear(output->result);
            break;
          }
          code = sifIntersectUids(output->result, params[m].result);
          if (code != 0) goto _return;
        }
        if (taosArrayGetSize(output->result) == 0) {
          // An empty indexed branch makes the whole AND intersection empty.
          break;
        }
      }
      if (hasIndex) {
        sifSortUniqueUids(output->result);
        output->status = allAccurate ? SFLT_ACCURATE_INDEX : SFLT_COARSE_INDEX;
      } else {
        if (output->result != NULL) taosArrayClear(output->result);
        output->status = SFLT_NOT_INDEX;
      }
    } else if (node->condType == LOGIC_COND_TYPE_OR) {
      bool allIndex = true;
      bool allAccurate = true;
      for (int32_t m = 0; m < node->pParameterList->length; m++) {
        if (params[m].status == SFLT_NOT_INDEX || params[m].result == NULL) {
          allIndex = false;
          break;
        }
        if (params[m].status != SFLT_ACCURATE_INDEX) {
          allAccurate = false;
        }
      }
      if (!allIndex) {
        if (output->result != NULL) taosArrayClear(output->result);
        output->status = SFLT_NOT_INDEX;
      } else {
        for (int32_t m = 0; m < node->pParameterList->length; m++) {
          code = sifAppendUids(output->result, params[m].result);
          if (code != 0) goto _return;
        }
        sifSortUniqueUids(output->result);
        output->status = allAccurate ? SFLT_ACCURATE_INDEX : SFLT_COARSE_INDEX;
      }
    } else {
      if (output->result != NULL) taosArrayClear(output->result);
      output->status = SFLT_NOT_INDEX;
    }
  } else {
    if (node->condType == LOGIC_COND_TYPE_AND) {
      bool hasIndexable = false;
      bool allAccurate = true;
      for (int32_t m = 0; m < node->pParameterList->length; m++) {
        if (params[m].status == SFLT_NOT_INDEX || params[m].result == NULL) {
          allAccurate = false;
          continue;
        }
        hasIndexable = true;
        if (params[m].status != SFLT_ACCURATE_INDEX) {
          allAccurate = false;
        }
      }
      output->status = !hasIndexable ? SFLT_NOT_INDEX
                                     : (allAccurate ? SFLT_ACCURATE_INDEX : SFLT_COARSE_INDEX);
    } else if (node->condType == LOGIC_COND_TYPE_OR) {
      bool allIndexable = true;
      bool allAccurate = true;
      for (int32_t m = 0; m < node->pParameterList->length; m++) {
        if (params[m].status == SFLT_NOT_INDEX || params[m].result == NULL) {
          allIndexable = false;
          break;
        }
        if (params[m].status != SFLT_ACCURATE_INDEX) {
          allAccurate = false;
        }
      }
      output->status = !allIndexable ? SFLT_NOT_INDEX
                                     : (allAccurate ? SFLT_ACCURATE_INDEX : SFLT_COARSE_INDEX);
    } else {
      output->status = SFLT_NOT_INDEX;
    }
  }
_return:
  if (params != NULL) {
    for (int32_t m = 0; m < node->pParameterList->length; m++) {
      sifFreeParam(&params[m]);
    }
    taosMemoryFree(params);
  }
  return code;
}

static EDealRes sifWalkFunction(SNode *pNode, void *context) {
  SIFCtx        *ctx = context;
  SFunctionNode *node = (SFunctionNode *)pNode;
  SIFParam       output = {.result = taosArrayInit(8, sizeof(uint64_t)), .status = SFLT_COARSE_INDEX};
  if (output.result == NULL) {
    ctx->code = terrno;
    return DEAL_RES_ERROR;
  }
  ctx->code = sifExecFunction(node, ctx, &output);
  if (ctx->code != TSDB_CODE_SUCCESS) {
    sifFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  if (taosHashPut(ctx->pRes, &pNode, POINTER_BYTES, &output, sizeof(output))) {
    sifFreeParam(&output);
    ctx->code = terrno;
    return DEAL_RES_ERROR;
  }
  return DEAL_RES_CONTINUE;
}
static EDealRes sifWalkLogic(SNode *pNode, void *context) {
  SIFCtx              *ctx = context;
  SLogicConditionNode *node = (SLogicConditionNode *)pNode;

  SIFParam output = {.result = taosArrayInit(8, sizeof(uint64_t)), .status = SFLT_COARSE_INDEX};
  if (output.result == NULL) {
    ctx->code = terrno;
    return DEAL_RES_ERROR;
  }

  ctx->code = sifExecLogic(node, ctx, &output);
  if (ctx->code) {
    sifFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  if (taosHashPut(ctx->pRes, &pNode, POINTER_BYTES, &output, sizeof(output))) {
    sifFreeParam(&output);
    ctx->code = terrno;
    return DEAL_RES_ERROR;
  }
  return DEAL_RES_CONTINUE;
}
static EDealRes sifWalkOper(SNode *pNode, void *context) {
  SIFCtx        *ctx = context;
  SOperatorNode *node = (SOperatorNode *)pNode;
  SIFParam       output = {.result = taosArrayInit(8, sizeof(uint64_t)), .status = SFLT_COARSE_INDEX};
  if (output.result == NULL) {
    ctx->code = terrno;
    return DEAL_RES_ERROR;
  }

  ctx->code = sifExecOper(node, ctx, &output);
  if (ctx->code) {
    sifFreeParam(&output);
    return DEAL_RES_ERROR;
  }
  if (taosHashPut(ctx->pRes, &pNode, POINTER_BYTES, &output, sizeof(output))) {
    sifFreeParam(&output);
    ctx->code = terrno;
    return DEAL_RES_ERROR;
  }

  return DEAL_RES_CONTINUE;
}

EDealRes sifCalcWalker(SNode *node, void *context) {
  if (QUERY_NODE_VALUE == nodeType(node) || QUERY_NODE_NODE_LIST == nodeType(node) ||
      QUERY_NODE_COLUMN == nodeType(node)) {
    return DEAL_RES_CONTINUE;
  }
  SIFCtx *ctx = (SIFCtx *)context;
  if (QUERY_NODE_FUNCTION == nodeType(node)) {
    return sifWalkFunction(node, ctx);
  }
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(node)) {
    return sifWalkLogic(node, ctx);
  }

  if (QUERY_NODE_OPERATOR == nodeType(node)) {
    // indexInfo("node type for index filter, type: %d", nodeType(node));
    return sifWalkOper(node, ctx);
  }

  // Any other expression node (CASE WHEN, subquery nodes, ...) is not indexable. Record a
  // NOT_INDEX result rather than aborting the whole tree, so sibling AND branches can still
  // use the index.
  SIFParam output = {.result = taosArrayInit(8, sizeof(uint64_t)), .status = SFLT_NOT_INDEX};
  if (output.result == NULL) {
    ctx->code = terrno;
    return DEAL_RES_ERROR;
  }
  if (taosHashPut(ctx->pRes, &node, POINTER_BYTES, &output, sizeof(output))) {
    sifFreeParam(&output);
    ctx->code = terrno;
    return DEAL_RES_ERROR;
  }
  return DEAL_RES_CONTINUE;
}

void sifFreeRes(SHashObj *res) {
  void *pIter = taosHashIterate(res, NULL);
  while (pIter) {
    SIFParam *p = pIter;
    if (p) {
      sifFreeParam(p);
    }
    pIter = taosHashIterate(res, pIter);
  }
  taosHashCleanup(res);
}
static int32_t sifCalculate(SNode *pNode, SIFParam *pDst) {
  if (pNode == NULL || pDst == NULL) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  int32_t code = 0;
  SIFCtx  ctx = {.code = 0, .noExec = false, .arg = pDst->arg, .pAPI = &pDst->api};
  ctx.pRes = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);

  if (NULL == ctx.pRes) {
    indexError("index-filter failed to taosHashInit");
    return terrno;
  }

  nodesWalkExprPostOrder(pNode, sifCalcWalker, &ctx);

  if (ctx.code != 0) {
    sifFreeRes(ctx.pRes);
    return ctx.code;
  }

  if (pDst) {
    SIFParam *res = (SIFParam *)taosHashGet(ctx.pRes, (void *)&pNode, POINTER_BYTES);
    if (res == NULL) {
      indexError("no valid res in hash, node:(%p), type(%d)", (void *)&pNode, nodeType(pNode));
      sifFreeRes(ctx.pRes);
      terrno = TSDB_CODE_APP_ERROR;
      return TSDB_CODE_APP_ERROR;
    }
    pDst->status = res->status;
    if (res->status != SFLT_NOT_INDEX) {
      code = sifAppendUids(pDst->result, res->result);
      if (code != 0) {
        sifFreeRes(ctx.pRes);
        terrno = code;
        return code;
      }
    }

    sifFreeParam(res);
    TAOS_UNUSED(taosHashRemove(ctx.pRes, (void *)&pNode, POINTER_BYTES));
  }
  sifFreeRes(ctx.pRes);
  return code;
}

static int32_t sifGetFltHint(SNode *pNode, SIdxFltStatus *status, SMetaDataFilterAPI *pAPI) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (pNode == NULL) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  SIFCtx ctx = {.code = 0, .noExec = true, .pAPI = pAPI};
  ctx.pRes = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (NULL == ctx.pRes) {
    indexError("index-filter failed to taosHashInit");
    return terrno;
  }

  nodesWalkExprPostOrder(pNode, sifCalcWalker, &ctx);
  if (ctx.code != 0) {
    sifFreeRes(ctx.pRes);
    return ctx.code;
  }

  SIFParam *res = (SIFParam *)taosHashGet(ctx.pRes, (void *)&pNode, POINTER_BYTES);
  if (res == NULL) {
    indexError("no valid res in hash, node:(%p), type(%d)", (void *)&pNode, nodeType(pNode));
    sifFreeRes(ctx.pRes);
    SIF_ERR_RET(TSDB_CODE_APP_ERROR);
  }
  *status = res->status;
  sifFreeParam(res);
  TAOS_UNUSED(taosHashRemove(ctx.pRes, (void *)&pNode, POINTER_BYTES));

  void *iter = taosHashIterate(ctx.pRes, NULL);
  while (iter != NULL) {
    SIFParam *data = (SIFParam *)iter;
    sifFreeParam(data);
    iter = taosHashIterate(ctx.pRes, iter);
  }
  taosHashCleanup(ctx.pRes);
  return code;
}

int32_t doFilterTag(SNode *pFilterNode, SIndexMetaArg *metaArg, SArray *result, SIdxFltStatus *status,
                    SMetaDataFilterAPI *pAPI) {
  SIdxFltStatus st = idxGetFltStatus(pFilterNode, pAPI);
  if (st == SFLT_NOT_INDEX) {
    *status = st;
    return 0;
  }

  SFilterInfo *filter = NULL;

  SArray *output = taosArrayInit(8, sizeof(uint64_t));
  if (output == NULL) {
    return terrno;
  }

  SIFParam param = {.arg = *metaArg, .result = output, .status = SFLT_NOT_INDEX, .api = *pAPI};
  int32_t  code = sifCalculate((SNode *)pFilterNode, &param);
  if (code != 0) {
    sifFreeParam(&param);
    return code;
  }
  if (param.status == SFLT_NOT_INDEX) {
    *status = param.status;
    // Never expose a partial candidate set from a fallback evaluation: callers that see
    // SFLT_NOT_INDEX must scan all child tables instead.
    sifFreeParam(&param);
    return TSDB_CODE_SUCCESS;
  }

  int32_t appendCode = sifAppendUids(result, param.result);
  if (appendCode != 0) {
    sifFreeParam(&param);
    return appendCode;
  }
  // Only report the index as used after its candidate set reached the caller: a failed
  // append leaves result empty/partial and must not be read as an authoritative empty set.
  *status = param.status;

  sifFreeParam(&param);
  return TSDB_CODE_SUCCESS;
}

SIdxFltStatus idxGetFltStatus(SNode *pFilterNode, SMetaDataFilterAPI *pAPI) {
  SIdxFltStatus st = SFLT_NOT_INDEX;
  if (pFilterNode == NULL) {
    return SFLT_NOT_INDEX;
  }

  if (sifGetFltHint((SNode *)pFilterNode, &st, pAPI) != TSDB_CODE_SUCCESS) {
    st = SFLT_NOT_INDEX;
  }
  return st;
}

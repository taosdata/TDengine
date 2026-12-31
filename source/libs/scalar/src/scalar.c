/*
 * Copyright (c) 2022 TAOS Data, Inc. <jhtao@taosdata.com>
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

#include "scalar.h"
#include "decimal.h"
#include "function.h"
#include "functionMgt.h"
#include "nodes.h"
#include "querynodes.h"
#include "sclInt.h"
#include "sclvector.h"
#include "taoserror.h"
#include "tcommon.h"
#include "tcompare.h"
#include "tdatablock.h"
#include "ttime.h"
#include "tudf.h"

threadlocal SScalarExtraInfo gTaskScalarExtra = {0};

int32_t scalarGetOperatorParamNum(EOperatorType type) {
  if (OP_TYPE_IS_NULL == type || OP_TYPE_IS_NOT_NULL == type || OP_TYPE_IS_TRUE == type ||
      OP_TYPE_IS_NOT_TRUE == type || OP_TYPE_IS_FALSE == type || OP_TYPE_IS_NOT_FALSE == type ||
      OP_TYPE_IS_UNKNOWN == type || OP_TYPE_IS_NOT_UNKNOWN == type || OP_TYPE_MINUS == type ||
      OP_TYPE_BIT_NOT == type || OP_TYPE_EXISTS == type || OP_TYPE_NOT_EXISTS == type) {
    return 1;
  }

  return 2;
}

int32_t sclConvertToTsValueNode(int8_t precision, SValueNode *valueNode) {
  valueNode->node.resType.precision = precision;
  if (valueNode->isNull || valueNode->datum.p == NULL) {
    // NULL value node: update the result type to TIMESTAMP for type consistency
    // with non-null behavior, but skip datum conversion to avoid dereferencing
    // the NULL datum.p pointer inside convertStringToTimestamp.
    valueNode->node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
    valueNode->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_TIMESTAMP].bytes;
    return TSDB_CODE_SUCCESS;
  }
  char   *timeStr = valueNode->datum.p;
  int64_t value = 0;
  int32_t code = convertStringToTimestamp(valueNode->node.resType.type, valueNode->datum.p, precision, &value,
                                          valueNode->tz, valueNode->charsetCxt);  // todo tz
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  taosMemoryFree(timeStr);
  valueNode->datum.i = value;
  valueNode->typeData = valueNode->datum.i;

  valueNode->node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
  valueNode->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_TIMESTAMP].bytes;
  valueNode->node.resType.precision = precision;

  return TSDB_CODE_SUCCESS;
}

static bool sclIsValidDataType(const SDataType *pType) {
  if (pType == NULL || pType->type < TSDB_DATA_TYPE_NULL || pType->type >= TSDB_DATA_TYPE_MAX) {
    return false;
  }
  if (pType->type == TSDB_DATA_TYPE_NULL) {
    return pType->bytes >= tDataTypes[pType->type].bytes;
  }
  if (pType->bytes <= 0) {
    return false;
  }
  if (IS_STR_DATA_BLOB(pType->type)) {
    return pType->bytes >= (int32_t)BLOBSTR_HEADER_SIZE;
  }
  if (IS_VAR_DATA_TYPE(pType->type)) {
    return pType->bytes >= (int32_t)VARSTR_HEADER_SIZE;
  }
  return pType->bytes >= tDataTypes[pType->type].bytes;
}

int32_t sclCreateColumnInfoData(SDataType *pType, int32_t numOfRows, SScalarParam *pParam) {
  if (!sclIsValidDataType(pType) || numOfRows < 0 || pParam == NULL) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  SColumnInfoData *pColumnData = taosMemoryCalloc(1, sizeof(SColumnInfoData));
  if (pColumnData == NULL) {
    return terrno;
  }

  pColumnData->info.type = pType->type;
  pColumnData->info.bytes = pType->bytes;
  pColumnData->info.scale = pType->scale;
  pColumnData->info.precision = pType->precision;

  int32_t code = colInfoDataEnsureCapacity(pColumnData, numOfRows, true);
  if (code != TSDB_CODE_SUCCESS) {
    colDataDestroy(pColumnData);
    taosMemoryFree(pColumnData);
    return code;
  }

  pParam->columnData = pColumnData;
  pParam->colAlloced = true;
  pParam->numOfRows = numOfRows;

  return TSDB_CODE_SUCCESS;
}

int32_t sclConvertValueToSclParam(SValueNode *pValueNode, SScalarParam *out, int8_t *overflow) {
  SScalarParam in = {.numOfRows = 1};
  int32_t      code = sclCreateColumnInfoData(&pValueNode->node.resType, 1, &in);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  const void *value = nodesGetValueFromNode(pValueNode);
  if (value == NULL) {
    code = TSDB_CODE_QRY_INVALID_INPUT;
    goto _exit;
  }
  code = colDataSetVal(in.columnData, 0, value, false);
  if (code != TSDB_CODE_SUCCESS) {
    goto _exit;
  }

  code = colInfoDataEnsureCapacity(out->columnData, 1, true);
  if (code != TSDB_CODE_SUCCESS) {
    goto _exit;
  }
  setTzCharset(&in, pValueNode->tz, pValueNode->charsetCxt);
  setTzCharset(out, pValueNode->tz, pValueNode->charsetCxt);
  code = vectorConvertSingleColImpl(&in, out, overflow, -1, -1);

_exit:
  sclFreeParam(&in);

  return code;
}

int32_t sclExtendResRowsRange(SScalarParam *pDst, int32_t rowStartIdx, int32_t rowEndIdx, SScalarParam *pSrc,
                              SArray *pBlockList) {
  SSDataBlock *pb = taosArrayGetP(pBlockList, 0);
  if (NULL == pb) {
    SCL_ERR_RET(TSDB_CODE_OUT_OF_RANGE);
  }
  SScalarParam *pLeft = taosMemoryCalloc(1, sizeof(SScalarParam));
  int32_t       code = TSDB_CODE_SUCCESS;
  if (NULL == pLeft) {
    sclError("calloc %d failed", (int32_t)sizeof(SScalarParam));
    SCL_ERR_RET(terrno);
  }

  pLeft->numOfRows = pb->info.rows;

  if (pDst->numOfRows < pb->info.rows) {
    
    // When rowStartIdx equals -1, the stream computation performs a forceout operation on the window, and the capacity has been completed 
    if (rowStartIdx == -1) {
      SCL_ERR_JRET(colInfoDataEnsureCapacity(pDst->columnData, pb->info.rows, true));
    }
  }

  if (rowStartIdx < 0 || rowEndIdx < 0) {
    _bin_scalar_fn_t OperatorFn = getBinScalarOperatorFn(OP_TYPE_ASSIGN);
    SCL_ERR_JRET(OperatorFn(pLeft, pSrc, pDst, TSDB_ORDER_ASC));
  } else {
    SCL_ERR_JRET(vectorAssignRange(pLeft, pSrc, pDst, rowStartIdx, rowEndIdx, TSDB_ORDER_ASC));
  }

_return:
  taosMemoryFree(pLeft);

  SCL_RET(code);
}

int32_t sclExtendResRows(SScalarParam *pDst, SScalarParam *pSrc, SArray *pBlockList) {
  return sclExtendResRowsRange(pDst, -1, -1, pSrc, pBlockList);
}

// Separate instantiations keep both the value width and the validity check constant in the dense loop.
#define REDUCE_REMOTE_BOUNDS(ValueType, skipInvalid)                                        \
  do {                                                                                      \
    ValueType minVal, maxVal;                                                               \
    memcpy(&minVal, initialMin, sizeof(minVal));                                             \
    memcpy(&maxVal, initialMax, sizeof(maxVal));                                             \
    for (uint32_t i = first; i < rows; ++i) {                                                \
      if ((skipInvalid) && ((overflow && overflow[i]) || colDataIsNull(pRes, rows, i, NULL))) continue; \
      ValueType value;                                                                      \
      memcpy(&value, pRes->pData + (size_t)i * sizeof(value), sizeof(value));                 \
      if (value < minVal) minVal = value;                                                   \
      if (value > maxVal) maxVal = value;                                                   \
    }                                                                                       \
    memcpy(bounds->min, &minVal, sizeof(minVal));                                            \
    memcpy(bounds->max, &maxVal, sizeof(maxVal));                                            \
  } while (0)

#define SCAN_REMOTE_BOUNDS(ValueType)       \
  if (dense) {                              \
    REDUCE_REMOTE_BOUNDS(ValueType, false); \
  } else {                                  \
    REDUCE_REMOTE_BOUNDS(ValueType, true);  \
  }                                         \
  break

static void updateRemoteListBounds(SRemoteListBounds* bounds, const SColumnInfoData* pRes, uint32_t type,
                                   uint32_t rows, const int8_t* overflow) {
  bool dense = !overflow && !pRes->hasNull;
  uint32_t first = 0;
  if (!dense) {
    while (first < rows && ((overflow && overflow[first]) || colDataIsNull(pRes, rows, first, NULL))) ++first;
  }
  if (first == rows) return;

  const void* initialMin = bounds->min;
  const void* initialMax = bounds->max;
  if (bounds->type == TSDB_DATA_TYPE_NULL) {
    initialMin = initialMax = colDataGetNumData(pRes, first);
    ++first;
  }
  switch (type) {
    case TSDB_DATA_TYPE_TINYINT:   SCAN_REMOTE_BOUNDS(int8_t);
    case TSDB_DATA_TYPE_SMALLINT:  SCAN_REMOTE_BOUNDS(int16_t);
    case TSDB_DATA_TYPE_INT:       SCAN_REMOTE_BOUNDS(int32_t);
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
    case TSDB_DATA_TYPE_DECIMAL64: SCAN_REMOTE_BOUNDS(int64_t);
    case TSDB_DATA_TYPE_UTINYINT:  SCAN_REMOTE_BOUNDS(uint8_t);
    case TSDB_DATA_TYPE_USMALLINT: SCAN_REMOTE_BOUNDS(uint16_t);
    case TSDB_DATA_TYPE_UINT:      SCAN_REMOTE_BOUNDS(uint32_t);
    case TSDB_DATA_TYPE_UBIGINT:   SCAN_REMOTE_BOUNDS(uint64_t);
#if defined(__SIZEOF_INT128__) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
    // Decimal128 stores the low word first. Column storage need not be aligned for __int128.
    case TSDB_DATA_TYPE_DECIMAL:   SCAN_REMOTE_BOUNDS(__int128);
#endif
    default: {
      __compar_fn_t compare = getKeyComparFunc(type, TSDB_ORDER_ASC);
      if (!compare) return;
      const void* minVal = initialMin;
      const void* maxVal = initialMax;
      for (uint32_t i = first; i < rows; ++i) {
        if ((overflow && overflow[i]) || colDataIsNull(pRes, rows, i, NULL)) continue;
        const void* value = colDataGetNumData(pRes, i);
        if (compare(value, minVal) < 0) minVal = value;
        if (compare(value, maxVal) > 0) maxVal = value;
      }
      if (minVal != bounds->min) memcpy(bounds->min, minVal, tDataTypes[type].bytes);
      if (maxVal != bounds->max) memcpy(bounds->max, maxVal, tDataTypes[type].bytes);
      break;
    }
  }
  bounds->type = type;
}

#undef SCAN_REMOTE_BOUNDS
#undef REDUCE_REMOTE_BOUNDS

// processType = 0 means all type. 1 means number, 2 means var, 3 means float, 4 means var&integer
static int32_t scalarGenerateSetFromCol(void **data, SColumnInfoData *pCol, uint32_t type, STypeMod typeMod,
                                        int8_t processType, uint32_t rows, bool* hasNull, bool* hasNotNull,
                                        bool* droppedKey, SRemoteListBounds* bounds) {
  if ((IS_VAR_DATA_TYPE(pCol->info.type) && (processType == 1 || processType == 3)) ||
      (IS_INTEGER_TYPE(pCol->info.type) && (processType == 2 || processType == 3)) ||
      (IS_FLOAT_TYPE(pCol->info.type) && (processType == 2 || processType == 4))) {
    return TSDB_CODE_SUCCESS;
  }
    
  SHashObj *pObj = NULL;

  if (NULL == *data) {
    pObj = taosHashInit(rows, taosGetDefaultHashFunction(type), true, false);
    if (NULL == pObj) {
      sclError("taosHashInit failed, size:%d", 256);
      SCL_ERR_RET(terrno);
    }
  } else {
    TSWAP(*data, pObj);
  }

  taosHashSetEqualFp(pObj, taosGetDefaultEqualFunction(type));

  int32_t        code = 0;
  int32_t len = 0;
  void   *buf = NULL;
  int8_t* overflow = NULL;
  SScalarParam   out = {0};
  SColumnInfoData* pRes = pCol;

  if (pCol->info.type != type && pCol->info.type != TSDB_DATA_TYPE_NULL) {
    SScalarParam   in = {.columnData = pCol, .numOfRows = rows};
    out.columnData = taosMemoryCalloc(1, sizeof(SColumnInfoData));
    if (out.columnData == NULL) {
      SCL_ERR_JRET(terrno);
    }
    
    overflow = taosMemoryCalloc(rows, sizeof(int8_t));
    if (overflow == NULL) {
      SCL_ERR_JRET(terrno);
    }
    
    out.columnData->info.type = type;
    if (IS_VAR_DATA_TYPE(type)) {
      if (IS_VAR_DATA_TYPE(pCol->info.type)) {
        out.columnData->info.bytes = pCol->info.type * TSDB_NCHAR_SIZE;
      } else {
        out.columnData->info.bytes = 64 * TSDB_NCHAR_SIZE;
      }
    } else {
      out.columnData->info.bytes = tDataTypes[type].bytes;
      extractTypeFromTypeMod(type, typeMod, &out.columnData->info.precision, &out.columnData->info.scale, NULL);
    }

    SCL_ERR_JRET(colInfoDataEnsureCapacity(out.columnData, rows, true));
    SCL_ERR_JRET(vectorConvertSingleColImpl(&in, &out, overflow, -1, -1));

    pRes = out.columnData;
  }

  for (uint32_t i = 0; i < rows; ++i) {
    if (overflow && overflow[i]) {
      *droppedKey = true;
      *hasNotNull = true;
      continue;
    }

    if (colDataIsNull(pRes, rows, i, NULL)) {
      *hasNull = true;
      continue;
    }
    
    if (IS_VAR_DATA_TYPE(type)) {
      buf = colDataGetVarData(pRes, i);
      if (IS_STR_DATA_BLOB(type)) {
        len = blobDataTLen(buf);
      } else {
        len = varDataTLen(buf);
      }
    } else {
      len = tDataTypes[type].bytes;
      buf = colDataGetNumData(pRes, i);
    }

    *hasNotNull = true;
    SCL_ERR_JRET(taosHashPut(pObj, buf, (size_t)len, NULL, 0));
  }
  if (bounds && *hasNotNull) updateRemoteListBounds(bounds, pRes, type, rows, overflow);

  *data = pObj;
  pObj = NULL;

_return:

  colDataDestroy(out.columnData);
  taosMemoryFreeClear(out.columnData);
  taosMemoryFreeClear(overflow);
  taosHashCleanup(pObj);
  SCL_RET(code);
}

// processType = 0 means all type. 1 means number, 2 means var, 3 means float, 4 means var&integer
int32_t scalarGenerateSetFromList(void **data, void *pNode, uint32_t type, STypeMod typeMod, int8_t processType) {
  if (IS_INVALID_TYPE(type)) {
    sclError("invalid type:%u in set generation", type);
    SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }
  SHashObj *pObj = taosHashInit(256, taosGetDefaultHashFunction(type), true, false);
  if (NULL == pObj) {
    sclError("taosHashInit failed, size:%d", 256);
    SCL_ERR_RET(terrno);
  }

  taosHashSetEqualFp(pObj, taosGetDefaultEqualFunction(type));

  int32_t        code = 0;
  SNodeListNode *nodeList = (SNodeListNode *)pNode;
  SScalarParam   out = {.columnData = taosMemoryCalloc(1, sizeof(SColumnInfoData))};
  if (out.columnData == NULL) {
    SCL_ERR_JRET(terrno);
  }
  int32_t len = 0;
  void   *buf = NULL;

  SNode *nodeItem = NULL;
  FOREACH(nodeItem, nodeList->pNodeList) {
    SValueNode *valueNode = (SValueNode *)nodeItem;
    if ((IS_VAR_DATA_TYPE(valueNode->node.resType.type) && (processType == 1 || processType == 3)) ||
        (IS_INTEGER_TYPE(valueNode->node.resType.type) && (processType == 2 || processType == 3)) ||
        (IS_FLOAT_TYPE(valueNode->node.resType.type) && (processType == 2 || processType == 4))) {
      continue;
    }

    if (valueNode->node.resType.type != type) {
      out.columnData->info.type = type;
      if (IS_VAR_DATA_TYPE(type)) {
        if (IS_VAR_DATA_TYPE(valueNode->node.resType.type)) {
          out.columnData->info.bytes = valueNode->node.resType.bytes * TSDB_NCHAR_SIZE;
        } else {
          out.columnData->info.bytes = 64 * TSDB_NCHAR_SIZE;
        }
      } else {
        out.columnData->info.bytes = tDataTypes[type].bytes;
        extractTypeFromTypeMod(type, typeMod, &out.columnData->info.precision, &out.columnData->info.scale, NULL);
      }

      int8_t overflow = 0;
      code = sclConvertValueToSclParam(valueNode, &out, &overflow);
      if (code != TSDB_CODE_SUCCESS) {
        //        sclError("convert data from %d to %d failed", in.type, out.type);
        SCL_ERR_JRET(code);
      }

      if (overflow) {
        continue;
      }

      if (IS_VAR_DATA_TYPE(type)) {
        buf = colDataGetVarData(out.columnData, 0);
        if (IS_STR_DATA_BLOB(type)) {
          len = blobDataTLen(buf);
        } else {
          len = varDataTLen(buf);
        }
      } else {
        len = tDataTypes[type].bytes;
        buf = out.columnData->pData;
      }
    } else {
      buf = nodesGetValueFromNode(valueNode);
      if (!sclIsValidDataType(&valueNode->node.resType) || buf == NULL) {
        SCL_ERR_JRET(TSDB_CODE_QRY_INVALID_INPUT);
      }
      if (IS_VAR_DATA_TYPE(type)) {
        if (IS_STR_DATA_BLOB(type)) {
          len = blobDataTLen(buf);
        } else {
          len = varDataTLen(buf);
        }
      } else {
        len = tDataTypes[type].bytes;
      }
    }

    if (taosHashPut(pObj, buf, (size_t)len, NULL, 0)) {
      sclError("taosHashPut to set failed");
      SCL_ERR_JRET(terrno);
    }

    colInfoDataCleanup(out.columnData, out.numOfRows);
  }

  *data = pObj;

  colDataDestroy(out.columnData);
  taosMemoryFreeClear(out.columnData);
  return TSDB_CODE_SUCCESS;

_return:

  colDataDestroy(out.columnData);
  taosMemoryFreeClear(out.columnData);
  taosHashCleanup(pObj);
  SCL_RET(code);
}

int32_t scalarConvertValueToColumn(SValueNode *pValue, int32_t colType, STypeMod typeMod,
                                   void **ppBuf, int32_t *pLen) {
  if (pValue == NULL || ppBuf == NULL || pLen == NULL) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  *ppBuf = NULL;
  *pLen = 0;
  if (pValue->isNull || pValue->placeholderNo >= 1 || IS_VAL_UNSET(pValue->flag)) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  const void *src = nodesGetValueFromNode(pValue);
  if (src == NULL) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  uint8_t precision = (uint8_t)pValue->node.resType.precision;
  uint8_t scale = (uint8_t)pValue->node.resType.scale;
  if (typeMod != 0) {
    extractTypeFromTypeMod(colType, typeMod, &precision, &scale, NULL);
  }
  bool decimalConvert = IS_DECIMAL_TYPE(colType) &&
                        (precision != pValue->node.resType.precision || scale != pValue->node.resType.scale);
  if (pValue->node.resType.type == colType && !decimalConvert) {
    int32_t bytes = IS_VAR_DATA_TYPE(colType) ? (int32_t)varDataTLen((const char *)src) : tDataTypes[colType].bytes;
    void   *buf = taosMemoryMalloc(bytes);
    if (buf == NULL) {
      return terrno;
    }
    memcpy(buf, src, bytes);
    *ppBuf = buf;
    *pLen = bytes;
    return TSDB_CODE_SUCCESS;
  }
  if (decimalConvert && colType == TSDB_DATA_TYPE_DECIMAL64) {
    // vectorConvertSingleColImpl has no DECIMAL64 output case.
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  SScalarParam out = {.numOfRows = 1};
  out.columnData = taosMemoryCalloc(1, sizeof(SColumnInfoData));
  if (out.columnData == NULL) {
    return terrno;
  }

  out.columnData->info.type = colType;
  out.columnData->info.precision = precision;
  out.columnData->info.scale = scale;
  if (!IS_VAR_DATA_TYPE(colType)) {
    out.columnData->info.bytes = tDataTypes[colType].bytes;
  }

  int8_t  overflow = 0;
  int32_t code = sclConvertValueToSclParam(pValue, &out, &overflow);
  if (code == TSDB_CODE_SUCCESS && !overflow && out.columnData->pData != NULL) {
    int32_t bytes = IS_VAR_DATA_TYPE(colType) ? (int32_t)varDataTLen((const char *)out.columnData->pData)
                                              : tDataTypes[colType].bytes;
    void *buf = taosMemoryMalloc(bytes);
    if (buf == NULL) {
      code = terrno;
    } else {
      memcpy(buf, out.columnData->pData, bytes);
      *ppBuf = buf;
      *pLen = bytes;
    }
  } else if (code == TSDB_CODE_SUCCESS) {
    code = TSDB_CODE_QRY_INVALID_INPUT;
  }

  colDataDestroy(out.columnData);
  taosMemoryFreeClear(out.columnData);
  return code;
}

void sclFreeRes(SHashObj *res) {
  SScalarParam *p = NULL;
  void         *pIter = taosHashIterate(res, NULL);
  while (pIter) {
    p = (SScalarParam *)pIter;

    if (p) {
      sclFreeParam(p);
    }
    pIter = taosHashIterate(res, pIter);
  }
  taosHashCleanup(res);
}

void sclFreeParam(SScalarParam *param) {
  if (NULL == param || !param->colAlloced) {
    return;
  }

  if (param->columnData != NULL) {
    colDataDestroy(param->columnData);
    taosMemoryFreeClear(param->columnData);
    param->columnData = NULL;
  }

  if (param->hashParam.pHashFilter != NULL) {
    taosHashCleanup(param->hashParam.pHashFilter);
    param->hashParam.pHashFilter = NULL;
  }

  if (param->hashParam.pHashFilterOthers != NULL) {
    taosHashCleanup(param->hashParam.pHashFilterOthers);
    param->hashParam.pHashFilterOthers = NULL;
  }
}

int32_t sclCopyValueNodeValue(SValueNode *pNode, void **res) {
  if (TSDB_DATA_TYPE_NULL == pNode->node.resType.type) {
    return TSDB_CODE_SUCCESS;
  }

  if (!sclIsValidDataType(&pNode->node.resType)) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  const void *value = nodesGetValueFromNode(pNode);
  if (value == NULL) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  int32_t valueBytes = pNode->node.resType.bytes;
  if (IS_VAR_DATA_TYPE(pNode->node.resType.type)) {
    valueBytes = IS_STR_DATA_BLOB(pNode->node.resType.type) ? blobDataTLen(value) : varDataTLen(value);
  } else {
    valueBytes = tDataTypes[pNode->node.resType.type].bytes;
  }

  *res = taosMemoryMalloc(valueBytes);
  if (NULL == (*res)) {
    sclError("malloc %d failed", valueBytes);
    SCL_ERR_RET(terrno);
  }

  (void)memcpy(*res, value, valueBytes);
  return TSDB_CODE_SUCCESS;
}

void sclFreeParamList(SScalarParam *param, int32_t paramNum) {
  if (NULL == param) {
    return;
  }

  for (int32_t i = 0; i < paramNum; ++i) {
    SScalarParam *p = param + i;
    sclFreeParam(p);
  }

  taosMemoryFree(param);
}

void sclDowngradeValueType(SValueNode *valueNode) {
  if ((valueNode->flag & (VALUE_FLAG_BINARY_LITERAL | VALUE_FLAG_BINARY_LITERAL_RESULT)) &&
      valueNode->node.resType.type == TSDB_DATA_TYPE_UBIGINT) {
    return;
  }
  switch (valueNode->node.resType.type) {
    case TSDB_DATA_TYPE_BIGINT: {
      int8_t i8 = valueNode->datum.i;
      if (i8 == valueNode->datum.i) {
        valueNode->node.resType.type = TSDB_DATA_TYPE_TINYINT;
        *(int8_t *)&valueNode->typeData = i8;
        break;
      }
      int16_t i16 = valueNode->datum.i;
      if (i16 == valueNode->datum.i) {
        valueNode->node.resType.type = TSDB_DATA_TYPE_SMALLINT;
        *(int16_t *)&valueNode->typeData = i16;
        break;
      }
      int32_t i32 = valueNode->datum.i;
      if (i32 == valueNode->datum.i) {
        valueNode->node.resType.type = TSDB_DATA_TYPE_INT;
        *(int32_t *)&valueNode->typeData = i32;
        break;
      }
      break;
    }
    case TSDB_DATA_TYPE_UBIGINT: {
      uint8_t u8 = valueNode->datum.i;
      if (u8 == valueNode->datum.i) {
        int8_t i8 = valueNode->datum.i;
        if (i8 == valueNode->datum.i) {
          valueNode->node.resType.type = TSDB_DATA_TYPE_TINYINT;
          *(int8_t *)&valueNode->typeData = i8;
        } else {
          valueNode->node.resType.type = TSDB_DATA_TYPE_UTINYINT;
          *(uint8_t *)&valueNode->typeData = u8;
        }
        break;
      }
      uint16_t u16 = valueNode->datum.i;
      if (u16 == valueNode->datum.i) {
        int16_t i16 = valueNode->datum.i;
        if (i16 == valueNode->datum.i) {
          valueNode->node.resType.type = TSDB_DATA_TYPE_SMALLINT;
          *(int16_t *)&valueNode->typeData = i16;
        } else {
          valueNode->node.resType.type = TSDB_DATA_TYPE_USMALLINT;
          *(uint16_t *)&valueNode->typeData = u16;
        }
        break;
      }
      uint32_t u32 = valueNode->datum.i;
      if (u32 == valueNode->datum.i) {
        int32_t i32 = valueNode->datum.i;
        if (i32 == valueNode->datum.i) {
          valueNode->node.resType.type = TSDB_DATA_TYPE_INT;
          *(int32_t *)&valueNode->typeData = i32;
        } else {
          valueNode->node.resType.type = TSDB_DATA_TYPE_UINT;
          *(uint32_t *)&valueNode->typeData = u32;
        }
        break;
      }
      break;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      float f = valueNode->datum.d;
      if (DBL_EQUAL(f, valueNode->datum.d)) {
        valueNode->node.resType.type = TSDB_DATA_TYPE_FLOAT;
        *(float *)&valueNode->typeData = f;
        break;
      }
      break;
    }
    default:
      break;
  }
}

// Rebuild a hash with integer keys from srcType to the wider dstType.
// Used to correct a hash built with the wrong (narrower) integer key type.
static SHashObj *sclRebuildIntHashToWiderType(SHashObj *pSrc, int32_t srcType, int32_t dstType) {
  int32_t   n = taosHashGetSize(pSrc);
  SHashObj *pDst =
      taosHashInit(n * 4 + 1, taosGetDefaultHashFunction(dstType), true, HASH_NO_LOCK);
  if (!pDst) return NULL;
  taosHashSetEqualFp(pDst, taosGetDefaultEqualFunction(dstType));
  int32_t dstBytes = tDataTypes[dstType].bytes;
  char    newKey[16];
  void   *pIter = taosHashIterate(pSrc, NULL);
  while (pIter) {
    size_t      kLen = 0;
    const void *pKey = taosHashGetKey(pIter, &kLen);
    int64_t     v = 0;
    switch (srcType) {
      case TSDB_DATA_TYPE_BOOL:      v = (int64_t)(*(int8_t *)pKey);   break;
      case TSDB_DATA_TYPE_TINYINT:   v = (int64_t)(*(int8_t *)pKey);   break;
      case TSDB_DATA_TYPE_SMALLINT:  v = (int64_t)(*(int16_t *)pKey);  break;
      case TSDB_DATA_TYPE_INT:       v = (int64_t)(*(int32_t *)pKey);  break;
      case TSDB_DATA_TYPE_BIGINT:    v = *(int64_t *)pKey;             break;
      case TSDB_DATA_TYPE_UTINYINT:  v = (int64_t)(*(uint8_t *)pKey);  break;
      case TSDB_DATA_TYPE_USMALLINT: v = (int64_t)(*(uint16_t *)pKey); break;
      case TSDB_DATA_TYPE_UINT:      v = (int64_t)(*(uint32_t *)pKey); break;
      case TSDB_DATA_TYPE_UBIGINT:   v = (int64_t)(*(uint64_t *)pKey); break;
      default:
        pIter = taosHashIterate(pSrc, pIter);
        continue;
    }
    memset(newKey, 0, sizeof(newKey));
    switch (dstType) {
      case TSDB_DATA_TYPE_SMALLINT:  *(int16_t *)newKey  = (int16_t)v;  break;
      case TSDB_DATA_TYPE_INT:       *(int32_t *)newKey  = (int32_t)v;  break;
      case TSDB_DATA_TYPE_BIGINT:    *(int64_t *)newKey  = v;           break;
      case TSDB_DATA_TYPE_UINT:      *(uint32_t *)newKey = (uint32_t)v; break;
      case TSDB_DATA_TYPE_UBIGINT:   *(uint64_t *)newKey = (uint64_t)v; break;
      default:
        pIter = taosHashIterate(pSrc, pIter);
        continue;
    }
    int32_t code = taosHashPut(pDst, newKey, dstBytes, NULL, 0);
    if (code != TSDB_CODE_SUCCESS) {
      taosHashCancelIterate(pSrc, pIter);
      taosHashCleanup(pDst);
      return NULL;
    }
    pIter = taosHashIterate(pSrc, pIter);
  }
  return pDst;
}

int32_t scalarBuildRemoteListHash(char* idStr, SRemoteValueListNode* pRemote, SColumnInfoData* pCol, int64_t rows) {
  int32_t  code = 0;
  if ((pRemote->flag & VALUELIST_FLAG_TIMESTAMP_KEY) &&
      (rows == 0 || (NULL != pCol && pCol->info.type == TSDB_DATA_TYPE_TIMESTAMP))) {
    if (NULL == pRemote->pHashFilter) {
      pRemote->pHashFilter = taosHashInit(256, MurmurHash3_32, true, false);
      if (NULL == pRemote->pHashFilter) return terrno;
    }
    for (int64_t row = 0; row < rows; ++row) {
      if (colDataIsNull_s(pCol, row)) {
        pRemote->hasNull = true;
        continue;
      }
      STimestampKey key = {0};
      int64_t timestamp = 0;
      TAOS_MEMCPY(&timestamp, colDataGetData(pCol, row), sizeof(timestamp));
      SCL_ERR_RET(makeTimestampKey(timestamp, pCol->info.precision, &key));
      SCL_ERR_RET(taosHashPut(pRemote->pHashFilter, &key, sizeof(key), NULL, 0));
      pRemote->hasNotNull = true;
    }
    pRemote->hashAllocated = true;
    pRemote->filterValueType = TSDB_DATA_TYPE_TIMESTAMP;
    pRemote->bounds.type = TSDB_DATA_TYPE_NULL;
    return TSDB_CODE_SUCCESS;
  }
  int32_t  type = (pRemote->targetType != pRemote->node.resType.type) ? vectorGetConvertType(pRemote->targetType, pRemote->node.resType.type) : pRemote->targetType;
  if (type < 0) {
    sclError("%s %s: conversion between %d and %d is not supported", idStr, __func__, pRemote->targetType, pRemote->node.resType.type);
    return TSDB_CODE_SCALAR_CONVERT_ERROR;
  }
  STypeMod typeMod = 0;

  if (IS_DECIMAL_TYPE(type)) {
    typeMod = decimalCalcTypeMod(TSDB_DECIMAL_MAX_PRECISION, getScaleFromTypeMod(type, pRemote->targetTypeMod));
  }

  sclDebug("%s %s compare type:%d, targetType:%d, valType:%d, rows:%" PRId64, idStr, __func__, type, pRemote->targetType, pRemote->node.resType.type, rows);

  bool hasNull1 = false, hasNull2 = false, hasNotNull = false, droppedKey = false;
  
  if (rows > 0 && TSDB_DATA_TYPE_NULL != type) {
    SRemoteListBounds* bounds = NULL;
    if ((IS_INTEGER_TYPE(type) || type == TSDB_DATA_TYPE_TIMESTAMP || IS_DECIMAL_TYPE(type)) &&
        !IS_VAR_DATA_TYPE(pRemote->targetType)) {
      // Only extend bounds that describe every earlier batch in this hash.
      if (taosHashGetSize(pRemote->pHashFilter) == 0) {
        pRemote->bounds.type = TSDB_DATA_TYPE_NULL;
        bounds = &pRemote->bounds;
      } else if (pRemote->bounds.type == type && pRemote->filterValueTypeMod == typeMod) {
        bounds = &pRemote->bounds;
      }
    }
    if (!bounds) pRemote->bounds.type = TSDB_DATA_TYPE_NULL;
    if (IS_VAR_DATA_TYPE(pRemote->targetType) && IS_NUMERIC_TYPE(type)) {
      SCL_ERR_RET(scalarGenerateSetFromCol((void **)&pRemote->pHashFilter, pCol, type, typeMod, 1, rows,
                                           &hasNull1, &hasNotNull, &droppedKey, NULL));
    } else if (IS_INTEGER_TYPE(pRemote->targetType) && IS_FLOAT_TYPE(type)) {
      SCL_ERR_RET(scalarGenerateSetFromCol((void **)&pRemote->pHashFilter, pCol, type, typeMod, 3, rows,
                                           &hasNull1, &hasNotNull, &droppedKey, NULL));
      SCL_ERR_RET(scalarGenerateSetFromCol((void **)&pRemote->pHashFilterOthers, pCol, pRemote->targetType, typeMod,
                                           4, rows, &hasNull2, &hasNotNull, &droppedKey, NULL));
    } else {
      SCL_ERR_RET(scalarGenerateSetFromCol((void **)&pRemote->pHashFilter, pCol, type, typeMod, 0, rows,
                                           &hasNull1, &hasNotNull, &droppedKey, bounds));
    }
  }

  pRemote->otherKeyType = pRemote->pHashFilterOthers ? pRemote->targetType : TSDB_DATA_TYPE_NULL;
  pRemote->droppedKey |= droppedKey;
  pRemote->hashAllocated = true;
  pRemote->hasNull = pRemote->hasNull || hasNull1 || hasNull2 || (rows > 0 && TSDB_DATA_TYPE_NULL == type);
  pRemote->hasNotNull = pRemote->hasNotNull || hasNotNull;
  pRemote->filterValueTypeMod = typeMod;
  pRemote->filterValueType = type;

  return code;
}

int32_t sclInitParam(SNode *node, SScalarParam *param, SScalarCtx *ctx, int32_t *rowNum) {
  switch (nodeType(node)) {
    case QUERY_NODE_LEFT_VALUE: {
      SSDataBlock *pb = taosArrayGetP(ctx->pBlockList, 0);
      if (NULL == pb) {
        SCL_ERR_RET(TSDB_CODE_OUT_OF_RANGE);
      }
      param->numOfRows = pb->info.rows;
      break;
    }
    case QUERY_NODE_VALUE: {
      SValueNode *valueNode = (SValueNode *)node;

      if (param->columnData != NULL) {
        sclError("columnData should be NULL");
        SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
      }
      param->numOfRows = 1;
      SCL_ERR_RET(sclCreateColumnInfoData(&valueNode->node.resType, 1, param));
      if (TSDB_DATA_TYPE_NULL == valueNode->node.resType.type || valueNode->isNull) {
        colDataSetNULL(param->columnData, 0);
      } else {
        const void *value = nodesGetValueFromNode(valueNode);
        if (value == NULL) {
          SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
        }
        SCL_ERR_RET(colDataSetVal(param->columnData, 0, value, false));
      }
      break;
    }
    case QUERY_NODE_NODE_LIST: {
      param->hashParam.hasHashParam = true;

      SScalarParam *res = (SScalarParam *)taosHashGet(ctx->pRes, &node, POINTER_BYTES);
      if (NULL == res) {
        sclDebug("no result saved for nodeList now, type:%d, node:%p", nodeType(node), node);
      } else {
        *param = *res;
        param->colAlloced = false;
        break;
      }
      
      SNodeListNode *nodeList = (SNodeListNode *)node;
      if (LIST_LENGTH(nodeList->pNodeList) <= 0) {
        sclError("invalid length in nodeList, length:%d", LIST_LENGTH(nodeList->pNodeList));
        SCL_RET(TSDB_CODE_QRY_INVALID_INPUT);
      }

      param->hashParam.hasValue = true;

      int32_t  type = ctx->type.selfType;
      if (IS_INVALID_TYPE(type)) {
        sclError("invalid selfType:%d for nodeList IN expression", type);
        SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
      }
      STypeMod typeMod = 0;
      SNode   *nodeItem = NULL;
      if (ctx->type.binaryLiteralCompare) {
        param->hashParam.pHashFilter = taosHashInit(256, MurmurHash3_32, true, false);
        if (param->hashParam.pHashFilter == NULL) SCL_ERR_RET(terrno);
        param->colAlloced = true;
        param->hashParam.hasNull = nodeList->node.hasNull;
        FOREACH(nodeItem, nodeList->pNodeList) {
          SValueNode *valueNode = (SValueNode *)nodeItem;
          if (valueNode->isNull || valueNode->node.resType.type == TSDB_DATA_TYPE_NULL) {
            param->hashParam.hasNull = true;
            continue;
          }
          char *key = NULL;
          int32_t len = 0;
          int32_t valueType = valueNode->node.resType.type;
          const void *value = nodesGetValueFromNode(valueNode);
          SScalarParam converted = {0};
          if (type == TSDB_DATA_TYPE_NCHAR && valueType == TSDB_DATA_TYPE_VARCHAR) {
            SDataType target = {.type = TSDB_DATA_TYPE_NCHAR,
                                .bytes = valueNode->node.resType.bytes * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE};
            SCL_ERR_RET(sclCreateColumnInfoData(&target, 1, &converted));
            int8_t overflow = 0;
            int32_t code = sclConvertValueToSclParam(valueNode, &converted, &overflow);
            if (code != TSDB_CODE_SUCCESS || overflow) {
              sclFreeParam(&converted);
              SCL_ERR_RET(code != TSDB_CODE_SUCCESS ? code : TSDB_CODE_SCALAR_CONVERT_ERROR);
            }
            value = colDataGetData(converted.columnData, 0);
            valueType = TSDB_DATA_TYPE_NCHAR;
          }
          int32_t code = sclBinaryCompareKey(value, valueType, &key, &len);
          sclFreeParam(&converted);
          if (code != TSDB_CODE_SUCCESS) SCL_ERR_RET(code);
          code = taosHashPut(param->hashParam.pHashFilter, key, len, NULL, 0);
          taosMemoryFree(key);
          if (code != TSDB_CODE_SUCCESS) SCL_ERR_RET(code);
        }
        SCL_ERR_RET(taosHashPut(ctx->pRes, &node, POINTER_BYTES, param, sizeof(*param)));
        param->colAlloced = false;
        break;
      }
      if (ctx->type.timestampKey && type == TSDB_DATA_TYPE_TIMESTAMP) {
        param->hashParam.pHashFilter = taosHashInit(256, MurmurHash3_32, true, false);
        if (NULL == param->hashParam.pHashFilter) return terrno;
        param->colAlloced = true;
        param->hashParam.timestampKey = true;
        param->hashParam.filterValueType = TSDB_DATA_TYPE_TIMESTAMP;
        FOREACH(nodeItem, nodeList->pNodeList) {
          SValueNode* valueNode = (SValueNode*)nodeItem;
          if (valueNode->isNull || valueNode->node.resType.type == TSDB_DATA_TYPE_NULL) {
            param->hashParam.hasNull = true;
            continue;
          }
          STimestampKey key = {0};
          SCL_ERR_RET(makeTimestampKey(valueNode->datum.i, valueNode->node.resType.precision, &key));
          SCL_ERR_RET(taosHashPut(param->hashParam.pHashFilter, &key, sizeof(key), NULL, 0));
          param->hashParam.hasNotNull = true;
        }
        SCL_ERR_RET(taosHashPut(ctx->pRes, &node, POINTER_BYTES, param, sizeof(*param)));
        param->colAlloced = false;
        break;
      }
      FOREACH(nodeItem, nodeList->pNodeList) {
        SValueNode *valueNode = (SValueNode *)nodeItem;
        // A VARCHAR element probed against an NCHAR expression keeps the set
        // type NCHAR: scalarGenerateSetFromList below converts the element
        // to UCS-4 by its charsetCxt, so the element node is never rewritten
        // (the tree may be shared, e.g. with a pushed-down condition). Keyed
        // on the RUNNING type on purpose: once a numeric element widened it,
        // later VARCHAR elements must keep widening the set type as before.
        if (type == TSDB_DATA_TYPE_NCHAR &&
            valueNode->node.resType.type == TSDB_DATA_TYPE_VARCHAR) {
          continue;
        }
        int32_t     tmp = vectorGetConvertType(type, valueNode->node.resType.type);
        if (tmp < 0) {
          sclError("%s: conversion between %d and %d is not supported", __func__, type, valueNode->node.resType.type);
          return TSDB_CODE_SCALAR_CONVERT_ERROR;
        }
        
        if (tmp != 0) {
          type = tmp;
        }
      }
      
      if (IS_NUMERIC_TYPE(type)) {
        ctx->type.peerType = type;
      }
      // Currently, all types of node list can't be decimal types.
      // Decimal op double/float/nchar/varchar types will convert these types to double type.
      // All other types do not need scale info, so here we use self scale
      // When decimal types are supported in value list, we need to check convertability of different decimal types.
      // And the new decimal scale will also be calculated.
      if (IS_DECIMAL_TYPE(type)) {
        typeMod = decimalCalcTypeMod(TSDB_DECIMAL_MAX_PRECISION, getScaleFromTypeMod(type, ctx->type.selfTypeMod));
      }
      
      //type = ctx->type.peerType;
      
      if (TSDB_DATA_TYPE_NULL != type) {
        if (IS_VAR_DATA_TYPE(ctx->type.selfType) && IS_NUMERIC_TYPE(type)) {
          SCL_ERR_RET(scalarGenerateSetFromList((void **)&param->hashParam.pHashFilter, node, type, typeMod, 1));
          SCL_ERR_RET(
              scalarGenerateSetFromList((void **)&param->hashParam.pHashFilterOthers, node, ctx->type.selfType, typeMod, 2));
        } else if (IS_INTEGER_TYPE(ctx->type.selfType) && IS_FLOAT_TYPE(type)) {
          SCL_ERR_RET(scalarGenerateSetFromList((void **)&param->hashParam.pHashFilter, node, type, typeMod, 2));
          SCL_ERR_RET(
              scalarGenerateSetFromList((void **)&param->hashParam.pHashFilterOthers, node, ctx->type.selfType, typeMod, 4));
        } else {
          SCL_ERR_RET(scalarGenerateSetFromList((void **)&param->hashParam.pHashFilter, node, type, typeMod, 0));
        }
      }

      param->hashParam.hasNull = nodeList->node.hasNull;
      param->hashParam.filterValueTypeMod = typeMod;
      param->hashParam.filterValueType = type;
      param->colAlloced = true;
     
      if (taosHashPut(ctx->pRes, &node, POINTER_BYTES, param, sizeof(*param))) {
        taosHashCleanup(param->hashParam.pHashFilter);
        param->hashParam.pHashFilter = NULL;
        taosHashCleanup(param->hashParam.pHashFilterOthers);
        param->hashParam.pHashFilterOthers = NULL;
        sclError("taosHashPut nodeList failed, size:%d", (int32_t)sizeof(*param));
        return terrno;
      }
      param->colAlloced = false;
      break;
    }
    case QUERY_NODE_COLUMN: {
      if (ctx->stream.streamTsRange != NULL || ctx->stream.pWins != NULL) {
        break;
      }
      if (NULL == ctx->pBlockList) {
        sclError("invalid node type for constant calculating, type:%d, src:%p", nodeType(node), ctx->pBlockList);
        SCL_ERR_RET(TSDB_CODE_APP_ERROR);
      }

      SColumnNode *ref = (SColumnNode *)node;
      int32_t index = -1;
      for (int32_t i = 0; i < taosArrayGetSize(ctx->pBlockList); ++i) {
        SSDataBlock *pb = taosArrayGetP(ctx->pBlockList, i);
        if (NULL == pb) {
          SCL_ERR_RET(TSDB_CODE_OUT_OF_RANGE);
        }
        if (pb->info.id.blockId == ref->dataBlockId) {
          index = i;
          break;
        }
      }

      if (index == -1 && taosArrayGetSize(ctx->pBlockList) > 1) {
        sclError("column tupleId is too big, tupleId:%" PRId64 ", dataBlockNum:%d", ref->dataBlockId,
                 (int32_t)taosArrayGetSize(ctx->pBlockList));
        SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
      } else {
        index = 0;
      }

      SSDataBlock *block = *(SSDataBlock **)taosArrayGet(ctx->pBlockList, index);
      if (NULL == block) {
        SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
      }

      if (ref->slotId >= taosArrayGetSize(block->pDataBlock)) {
        sclError("column slotId is too big, slodId:%d, dataBlockSize:%d", ref->slotId,
                 (int32_t)taosArrayGetSize(block->pDataBlock));
        SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
      }

      SColumnInfoData *columnData = (SColumnInfoData *)taosArrayGet(block->pDataBlock, ref->slotId);
      if (columnData) {
        qTrace("sclInitParam COLUMN: slotId=%d colId=%d blockRows=%d type=%d bytes=%d hasData=%d",
               ref->slotId, ref->colId, (int)block->info.rows, columnData->info.type,
               columnData->info.bytes, columnData->pData != NULL);
      } else {
        qTrace("sclInitParam COLUMN: slotId=%d colId=%d blockRows=%d (missing column)",
               ref->slotId, ref->colId, (int)block->info.rows);
      }
#if TAG_FILTER_DEBUG
      qDebug("tagfilter column info, slotId:%d, colId:%d, type:%d", ref->slotId, columnData->info.colId,
             columnData->info.type);
#endif
      // Update selfType with runtime block column type when plan-time type was unknown (e.g., schemaless external tables).
      // This ensures that the hash for REMOTE_VALUE_LIST (right of IN) is built with the correct key type.
      if (ctx->type.selfType == TSDB_DATA_TYPE_NULL && columnData != NULL &&
          columnData->info.type != TSDB_DATA_TYPE_NULL) {
        ctx->type.selfType    = columnData->info.type;
        ctx->type.selfTypeMod = typeGetTypeModFromColInfo(&columnData->info);
      }
      param->numOfRows = block->info.rows;
      param->columnData = columnData;
      break;
    }
    case QUERY_NODE_FUNCTION:
    case QUERY_NODE_OPERATOR:
    case QUERY_NODE_LOGIC_CONDITION:
    case QUERY_NODE_CASE_WHEN:
    case QUERY_NODE_CORRELATED_SUBQUERY: {
      SScalarParam *res = (SScalarParam *)taosHashGet(ctx->pRes, &node, POINTER_BYTES);
      if (NULL == res) {
        sclError("no result for node, type:%d, node:%p", nodeType(node), node);
        SCL_ERR_RET(TSDB_CODE_APP_ERROR);
      }
      *param = *res;
      param->colAlloced = false;
      break;
    }
    case QUERY_NODE_REMOTE_VALUE: {
      // After handleRemoteValueRes settles the inner SValueNode, treat the
      // node as a plain value for parameter setup. Pass the inner val and
      // temporarily flip its type so the QUERY_NODE_VALUE branch runs;
      // restore so subsequent walker passes (in stream mode) keep
      // re-dispatching sclWalkRemoteValue.
      SRemoteValueNode *pRemote = (SRemoteValueNode *)node;
      ENodeType         oldType = pRemote->val.node.type;
      pRemote->val.node.type = QUERY_NODE_VALUE;
      int32_t code = sclInitParam((SNode *)&pRemote->val, param, ctx, rowNum);
      pRemote->val.node.type = oldType;
      SCL_ERR_RET(code);
      break;
    }
    case QUERY_NODE_REMOTE_VALUE_LIST: {
      SRemoteValueListNode* pRemote = (SRemoteValueListNode*)node;
      param->hashParam.timestampKey = 0 != (pRemote->flag & VALUELIST_FLAG_TIMESTAMP_KEY);
      // In stream mode, the IN-list must be re-evaluated when the runner
      // generation changes (new trigger event / new group).  Within the same
      // runner invocation, reuse the cached hash to avoid thousands of
      // redundant refetches.  The reader-side retry in fetchRemoteNodeImpl
      // handles concurrent runner slot contention.
      bool needFetch = (pRemote->flag & VALUELIST_FLAG_VAL_UNSET);
      if (ctx->isStream && !needFetch && pRemote->streamGen != ctx->streamGen) {
        // Generation mismatch  -  invalidate cached hash for new trigger event
        if (pRemote->pHashFilter) {
          taosHashCleanup(pRemote->pHashFilter);
          pRemote->pHashFilter = NULL;
        }
        if (pRemote->pHashFilterOthers) {
          taosHashCleanup(pRemote->pHashFilterOthers);
          pRemote->pHashFilterOthers = NULL;
        }
        pRemote->hasNull = false;
        pRemote->hasNotNull = false;
        pRemote->droppedKey = false;
        pRemote->bounds.type = TSDB_DATA_TYPE_NULL;
        pRemote->hasValue = false;
        needFetch = true;
      }

      if (!needFetch) {
        sclDebug("remoteValueList already got res, node:%p, hasValue:%d, hasNull:%d, hasNotNull:%d, pHashFilter:%p,%d, pHashFilterOthers:%p,%d",
          node, pRemote->hasValue, pRemote->hasNull, pRemote->hasNotNull, pRemote->pHashFilter, pRemote->pHashFilter ? taosHashGetSize(pRemote->pHashFilter) : 0,
          pRemote->pHashFilterOthers, pRemote->pHashFilterOthers ? taosHashGetSize(pRemote->pHashFilterOthers) : 0);

        param->hashParam.hasHashParam = true;
        param->hashParam.hasValue = pRemote->hasValue;
        param->hashParam.hasNull = pRemote->hasNull;
        param->hashParam.hasNotNull = pRemote->hasNotNull;
        param->hashParam.pHashFilter = pRemote->pHashFilter;
        param->hashParam.pHashFilterOthers = pRemote->pHashFilterOthers;
        param->hashParam.filterValueType = pRemote->filterValueType;
        param->hashParam.filterValueTypeMod = pRemote->filterValueTypeMod;
        param->colAlloced = false;
        break;
      }

      pRemote->targetType = ctx->type.selfType;
      pRemote->targetTypeMod = ctx->type.selfTypeMod;
      
      if (NULL == ctx->pSubJobCtx) {
        sclError("no subJob ctx for subQIdx %d", pRemote->subQIdx);
        return TSDB_CODE_QRY_SUBQ_NOT_FOUND;
      }
      if (NULL == ctx->fetchFp) {
        sclError("no fetchFp for subQIdx %d", pRemote->subQIdx);
        return TSDB_CODE_QRY_SUBQ_NOT_FOUND;
      }
      
      SCL_ERR_RET((*ctx->fetchFp)(ctx->pSubJobCtx, pRemote->subQIdx, node));

      // Fix: when the hash was pre-built during SQL generation (via remoteNodeCopy) with a
      // narrower integer key type than the actual runtime left-column type, rebuild it.
      // E.g., subquery returns INT(4) but InfluxDB column is BIGINT(5) at runtime.
      if (ctx->type.selfType != TSDB_DATA_TYPE_NULL && pRemote->pHashFilter != NULL &&
          !pRemote->hashAllocated && ctx->type.selfType != pRemote->filterValueType &&
          IS_INTEGER_TYPE(ctx->type.selfType) && IS_INTEGER_TYPE(pRemote->filterValueType)) {
        int32_t convertType = vectorGetConvertType(ctx->type.selfType, pRemote->filterValueType);
        if (convertType > 0 && convertType != pRemote->filterValueType) {
          SHashObj *pNewHash =
              sclRebuildIntHashToWiderType(pRemote->pHashFilter, pRemote->filterValueType, convertType);
          if (pNewHash != NULL) {
            pRemote->pHashFilter    = pNewHash;
            pRemote->filterValueType = convertType;
            pRemote->bounds.type = TSDB_DATA_TYPE_NULL;
            pRemote->hashAllocated  = true;
          }
        }
      }

      // Stamp generation so this hash is reused within the same runner invocation
      pRemote->streamGen = ctx->streamGen;


      param->hashParam.hasHashParam = true;
      param->hashParam.hasValue = pRemote->hasValue;
      param->hashParam.hasNull = pRemote->hasNull;
      param->hashParam.hasNotNull = pRemote->hasNotNull;
      param->hashParam.pHashFilter = pRemote->pHashFilter;
      param->hashParam.pHashFilterOthers = pRemote->pHashFilterOthers;
      param->hashParam.filterValueType = pRemote->filterValueType;
      param->hashParam.filterValueTypeMod = pRemote->filterValueTypeMod;
      param->colAlloced = false;

      sclDebug("remoteValueList got res, node:%p, hasValue:%d, hasNull:%d, hasNotNull:%d, pHashFilter:%p,%d, pHashFilterOthers:%p,%d",
        node, pRemote->hasValue, pRemote->hasNull, pRemote->hasNotNull, pRemote->pHashFilter, pRemote->pHashFilter ? taosHashGetSize(pRemote->pHashFilter) : 0,
        pRemote->pHashFilterOthers, pRemote->pHashFilterOthers ? taosHashGetSize(pRemote->pHashFilterOthers) : 0);

      break;
    }  
    case QUERY_NODE_REMOTE_ROW: {
      SRemoteRowNode* pRemote = (SRemoteRowNode*)node;
      
      if (NULL == ctx->pSubJobCtx) {
        sclError("no subJob ctx for subQIdx %d", pRemote->subQIdx);
        return TSDB_CODE_QRY_SUBQ_NOT_FOUND;
      }
      if (NULL == ctx->fetchFp) {
        sclError("no fetchFp for subQIdx %d", pRemote->subQIdx);
        return TSDB_CODE_QRY_SUBQ_NOT_FOUND;
      }

      // Force per-event refetch in stream mode so a value/flags cached on
      // a previous event isn't replayed for the current trigger.
      if (ctx->isStream) {
        pRemote->valSet = false;
      }

      if (!pRemote->valSet) {
        SCL_ERR_RET((*ctx->fetchFp)(ctx->pSubJobCtx, pRemote->subQIdx, node));
      }
      
      param->remoteParam.hasRemoteParam = true;
      param->remoteParam.hasValue = pRemote->hasValue;
      param->remoteParam.hasNull = pRemote->hasNull;
      param->remoteParam.isMinVal = pRemote->isMinVal;

      if (pRemote->hasValue) {
        pRemote->val.node.type = QUERY_NODE_VALUE;

        int32_t code = sclInitParam(node, param, ctx, rowNum);

        pRemote->val.node.type = QUERY_NODE_REMOTE_ROW;
      }
      
      break;
    }      
    case QUERY_NODE_REMOTE_ZERO_ROWS: {
      SRemoteZeroRowsNode* pRemote = (SRemoteZeroRowsNode*)node;

      if (NULL == ctx->pSubJobCtx) {
        sclError("no subJob ctx for subQIdx %d", pRemote->subQIdx);
        return TSDB_CODE_QRY_SUBQ_NOT_FOUND;
      }
      if (NULL == ctx->fetchFp) {
        sclError("no fetchFp for subQIdx %d", pRemote->subQIdx);
        return TSDB_CODE_QRY_SUBQ_NOT_FOUND;
      }

      SCL_ERR_RET((*ctx->fetchFp)(ctx->pSubJobCtx, pRemote->subQIdx, node));

      // setZeroRowsResValue rewrites node->type to QUERY_NODE_VALUE so the
      // recursive sclInitParam below dispatches the literal-value branch.
      // In stream mode the next per-event walker pass must re-dispatch
      // this REMOTE_ZERO_ROWS case (otherwise EXISTS / NOT EXISTS replay
      // event 1's row count forever); restore the type after the read.
      int32_t code = sclInitParam(node, param, ctx, rowNum);
      if (ctx->isStream) {
        pRemote->val.node.type = QUERY_NODE_REMOTE_ZERO_ROWS;
      }
      SCL_ERR_RET(code);

      break;
    }      
    default:
      break;
  }

  if (param->numOfRows > *rowNum) {
    if ((1 != param->numOfRows) && (1 < *rowNum)) {
      sclError("different row nums, rowNum:%d, newRowNum:%d", *rowNum, param->numOfRows);
      SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
    }

    *rowNum = param->numOfRows;
  }

  param->param = ctx->param;
  return TSDB_CODE_SUCCESS;
}

static int32_t sclAssignEventConditionPathRes(SColumnInfoData *pResColData, int64_t offset, int64_t rows,
                                              const char *path) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (!IS_VAR_DATA_TYPE(pResColData->info.type)) {
    uError("invalid event condition path placeholder type: %d", pResColData->info.type);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  if (path == NULL) {
    path = "";
  }
  int32_t pathLen = (int32_t)strlen(path);
  char   *buf = taosMemoryCalloc(1, pathLen + VARSTR_HEADER_SIZE);
  if (buf == NULL) {
    return terrno;
  }

  if (pathLen > 0) {
    (void)memcpy(varDataVal(buf), path, pathLen);
  }
  varDataSetLen(buf, pathLen);

  code = colDataSetNItems(pResColData, offset, buf, rows, 1, false);
  taosMemoryFree(buf);
  return code;
}

int32_t sclSetStreamExtWinParam(int32_t funcId, SNodeList* pParamNodes, SScalarParam* res, SScalarCtx *pCtx) {
  int32_t code = 0;

  const SStreamRuntimeFuncInfo* pInfo = pCtx->stream.pStreamRuntimeFuncInfo;

  SNode* pFirstParam = nodesListGetNode(pParamNodes, 0);
  if (nodeType(pFirstParam) != QUERY_NODE_VALUE) {
    uError("invalid param node type: %d for func: %d", nodeType(pFirstParam), funcId);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  if (LIST_LENGTH(pParamNodes) != 1 && LIST_LENGTH(pParamNodes) != 2) {
    uError("invalid placeholder param num:%d, function id:%d in ext win range expr", LIST_LENGTH(pParamNodes), funcId);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  SCL_ERR_RET(
      sclCreateColumnInfoData(&((SValueNode *)pFirstParam)->node.resType, pInfo->pStreamPesudoFuncVals->size, res));

  int32_t funcType = fmGetFuncTypeFromId(funcId);
  for (int32_t i = 0; i < pInfo->pStreamPesudoFuncVals->size; ++i) {
    if (funcType == FUNCTION_TYPE_TEVENT_CONDITION_PATH) {
      SSTriggerCalcParam* pParams = taosArrayGet(pInfo->pStreamPesudoFuncVals, i);
      SCL_ERR_RET(sclAssignEventConditionPathRes(res->columnData, i, 1, pParams->eventConditionPath));
      continue;
    }

    SStreamRuntimeFuncInfo rowInfo = *pInfo;
    rowInfo.curIdx = i;
    code = fmSetStreamPseudoFuncParamVal(funcId, pParamNodes, &rowInfo);
    if (code != TSDB_CODE_SUCCESS) {
      sclFreeParam(res);
      return code;
    }
    if (((SValueNode *)pFirstParam)->isNull) {
      colDataSetNULL(res->columnData, i);
    } else {
      ((int64_t *)res->columnData->pData)[i] = ((SValueNode *)pFirstParam)->datum.i;
    }
  }

  return code;
}

static int32_t sclAssignExternalWindowColumnRes(SColumnInfoData* pResColData, int64_t offset, int64_t rows,
                                                SSTriggerCalcParam *pParams, SNode* pParamNode) {
  if (pParamNode == NULL || nodeType(pParamNode) != QUERY_NODE_VALUE) {
    sclError("invalid param node for external window column, node:%p, type:%d", pParamNode,
             pParamNode ? nodeType(pParamNode) : -1);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  if (pParams == NULL || pParams->pExternalWindowData == NULL) {
    sclError("invalid external window data for external window column, pParams:%p", pParams);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  int32_t placeHoderIndex = ((SValueNode*)pParamNode)->placeholderNo;
  int32_t extWinDataSize = (int32_t)taosArrayGetSize(pParams->pExternalWindowData);
  if (placeHoderIndex < 0 || placeHoderIndex >= extWinDataSize) {
    sclError("invalid external window column index: %d, valid range: [0, %d)", placeHoderIndex, extWinDataSize);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  SStreamGroupValue *pValue = taosArrayGet(pParams->pExternalWindowData, placeHoderIndex);
  if (pValue == NULL) {
    sclError("null external window column data at index: %d", placeHoderIndex);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  if (pValue->isNull) {
    colDataSetNItemsNull(pResColData, offset, rows);
    return TSDB_CODE_SUCCESS;
  }

  const char* pData = (IS_VAR_DATA_TYPE(pValue->data.type) || pValue->data.type == TSDB_DATA_TYPE_DECIMAL)
                        ? (const char*)pValue->data.pData
                        : (const char*)&pValue->data.val;

  return colDataSetNItems(pResColData, offset, pData, rows, 1, false);
}

static int32_t sclAssignRollupTagRes(SColumnInfoData *pResColData, int64_t offset, int64_t rows,
                                     const SStreamRuntimeFuncInfo *pInfo) {
  if (pInfo == NULL || pInfo->pStreamPartColVals == NULL || taosArrayGetSize(pInfo->pStreamPartColVals) <= 0) {
    sclError("invalid rollup tag placeholder context");
    return TSDB_CODE_INTERNAL_ERROR;
  }

  SStreamGroupValue *pValue = taosArrayGet(pInfo->pStreamPartColVals, 0);
  if (pValue == NULL) {
    sclError("invalid rollup tag placeholder group value");
    return TSDB_CODE_INTERNAL_ERROR;
  }

  if (pValue->isNull) {
    colDataSetNItemsNull(pResColData, offset, rows);
    return TSDB_CODE_SUCCESS;
  }

  if (pValue->data.type != pResColData->info.type) {
    sclError("rollup tag placeholder source type: %d mismatch result type: %d", pValue->data.type,
             pResColData->info.type);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  int32_t code = TSDB_CODE_SUCCESS;
  const char *pLeaf = NULL;
  int32_t     leafLen = 0;
  code = tGetStreamRollupGroupLeaf(pValue, &pLeaf, &leafLen);
  if (code != TSDB_CODE_SUCCESS) {
    sclError("invalid rollup tag placeholder source type: %d, data length: %d", pValue->data.type, pValue->data.nData);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  int32_t bufSize = VARSTR_HEADER_SIZE + leafLen;
  char   *buf = taosMemoryCalloc(1, bufSize);
  if (buf == NULL) {
    return terrno;
  }

  if (leafLen > 0) {
    (void)memcpy(varDataVal(buf), pLeaf, leafLen);
  }
  varDataSetLen(buf, leafLen);

  code = colDataSetNItems(pResColData, offset, buf, rows, 1, false);
  taosMemoryFree(buf);
  return code;
}

int32_t scalarAssignPlaceHolderRes(SColumnInfoData* pResColData, int64_t offset, int64_t rows, int16_t funcId, const void* pExtraParams, SNode* pParamNode) {
  int32_t t = fmGetFuncTypeFromId(funcId);
  SStreamRuntimeFuncInfo* pInfo = (SStreamRuntimeFuncInfo*)pExtraParams;
  SSTriggerCalcParam *pParams = taosArrayGet(pInfo->pStreamPesudoFuncVals, pInfo->curIdx);
  int64_t* pData = NULL;
  switch (t) {
    case FUNCTION_TYPE_TPREV_TS:
      pData = &pParams->prevTs;
      break;
    case FUNCTION_TYPE_TCURRENT_TS:
      pData = &pParams->currentTs;
      break;
    case FUNCTION_TYPE_TNEXT_TS:
      pData = &pParams->nextTs;
      break;
    case FUNCTION_TYPE_TWSTART:
      pData = &pParams->wstart;
      break;
    case FUNCTION_TYPE_TWEND:
      pData = &pParams->wend;
      break;
    case FUNCTION_TYPE_TPREV_WSTART:
      if (!pParams->hasPrevWindow) {
        colDataSetNNULL(pResColData, offset, rows);
        return TSDB_CODE_SUCCESS;
      }
      pData = &pParams->prevWstart;
      break;
    case FUNCTION_TYPE_TPREV_WEND:
      if (!pParams->hasPrevWindow) {
        colDataSetNNULL(pResColData, offset, rows);
        return TSDB_CODE_SUCCESS;
      }
      pData = &pParams->prevWend;
      break;
    case FUNCTION_TYPE_TWDURATION:
      pData = &pParams->wduration;
      break;
    case FUNCTION_TYPE_TWROWNUM:
      pData = &pParams->wrownum;
      break;        
    case FUNCTION_TYPE_TPREV_LOCALTIME:
      pData = &pParams->prevLocalTime;
      break;
    case FUNCTION_TYPE_TLOCALTIME:
      pData = &pParams->triggerTime;
      break;
    case FUNCTION_TYPE_TNEXT_LOCALTIME:
      pData = &pParams->nextLocalTime;
      break;
    case FUNCTION_TYPE_TGRPID:
      pData = &pInfo->groupId;
      break;
    case FUNCTION_TYPE_PLACEHOLDER_TBNAME: {
      // find tbname from stream part col vals
      char buf[TSDB_TABLE_FNAME_LEN + VARSTR_HEADER_SIZE] = {0};
      for (int32_t i = 0; i < taosArrayGetSize(pInfo->pStreamPartColVals); ++i) {
        SStreamGroupValue *pValue = taosArrayGet(pInfo->pStreamPartColVals, i);
        if (pValue != NULL && pValue->isTbname) {
          if (pValue->data.nData > TSDB_TABLE_FNAME_LEN ||
              (pValue->data.nData > 0 && pValue->data.pData == NULL)) {
            sclError("invalid placeholder tbname data length: %u", pValue->data.nData);
            return TSDB_CODE_INVALID_MSG;
          }
          *(VarDataLenT *)(buf) = (VarDataLenT)pValue->data.nData;
          if (pValue->data.nData > 0) {
            (void)memcpy(((char *)(buf) + sizeof(VarDataLenT)), pValue->data.pData, pValue->data.nData);
          }
          break;
        }
      }
      return colDataSetNItems(pResColData, offset, (const char *)buf, rows, 1, false);
    }
    case FUNCTION_TYPE_PLACEHOLDER_ROLLUP_TAG:
      return sclAssignRollupTagRes(pResColData, offset, rows, pInfo);
    case FUNCTION_TYPE_PLACEHOLDER_ROLLUP_TBCOUNT:
      return doCopyNItems(pResColData, offset, (const char *)&pInfo->rollupTbCount, sizeof(int32_t), rows, false);
    case FUNCTION_TYPE_EXTERNAL_WINDOW_COLUMN: {
      return sclAssignExternalWindowColumnRes(pResColData, offset, rows, pParams, pParamNode);
    }
    case FUNCTION_TYPE_TEVENT_CONDITION_PATH:
      return sclAssignEventConditionPathRes(pResColData, offset, rows, pParams->eventConditionPath);
    case FUNCTION_TYPE_TIDLESTART:
      pData = &pParams->idlestart;
      break;
    case FUNCTION_TYPE_TIDLEEND:
      pData = &pParams->idleend;
      break;
    default:
      uError("invalid placeholder function type: %d in ext win range expr", t);
      return TSDB_CODE_INTERNAL_ERROR;
  }

  return doCopyNItems(pResColData, offset, (const char*)pData, sizeof(int64_t), rows, false);
}

static int32_t sclInitStreamPseudoFuncParamList(int32_t funcId, SScalarParam **ppParams, SNodeList *pParamNodes,
                                                SScalarCtx *pCtx, int32_t *pParamNum, int32_t *pRowNum) {
  int32_t code = 0;
  SNode*  pNode = 0;
  *pParamNum = LIST_LENGTH(pParamNodes);
  if (*pParamNum < 1) {
    sclError("invalid func param size: %d, should at least one", *pParamNum);
    return TSDB_CODE_INTERNAL_ERROR;
  }

  SScalarParam* pParamsList = taosMemoryCalloc(*pParamNum, sizeof(SScalarParam));
  if (!pParamsList) {
    sclError("calloc %d failed", (int32_t)(*pParamNum * sizeof(SScalarParam)));
    SCL_ERR_RET(terrno);
  }

  int32_t i = 0;
  if (pCtx->stream.pWins) {
    SScalarParam* pParam = (1 == pCtx->stream.extWinType) ? &pCtx->stream.twstart : &pCtx->stream.twend;
    SCL_ERR_JRET(sclSetStreamExtWinParam(funcId, pParamNodes, pParam, pCtx));
    memcpy(pParamsList, pParam, sizeof(*pParamsList));
    *pRowNum = pParam->numOfRows;
  } else if (pCtx->stream.pStreamRuntimeFuncInfo) {
    code = fmSetStreamPseudoFuncParamVal(funcId, pParamNodes, pCtx->stream.pStreamRuntimeFuncInfo);
    if (code != 0) {
      sclError("failed to set stream pseudo func param vals: %s", tstrerror(code));
      SCL_ERR_JRET(code);
    }

    FOREACH(pNode, pParamNodes) {
      SCL_ERR_JRET(sclInitParam(pNode, &pParamsList[i], pCtx, pRowNum));
      ++i;
    }
  }

  *ppParams = pParamsList;
  return code;

_return:

  sclFreeParamList(pParamsList, *pParamNum);
  return code;
}

int32_t sclInitParamList(SScalarParam **pParams, SNodeList *pParamList, SScalarCtx *ctx, int32_t *paramNum,
                         int32_t *rowNum, int32_t funcId) {
  if (fmIsPlaceHolderFunc(funcId))
    return sclInitStreamPseudoFuncParamList(funcId, pParams, pParamList, ctx, paramNum, rowNum);
    
  int32_t code = 0;
  if (NULL == pParamList) {
    if (ctx->pBlockList) {
      SSDataBlock *pBlock = taosArrayGetP(ctx->pBlockList, 0);
      if (NULL == pBlock) {
        SCL_ERR_RET(TSDB_CODE_OUT_OF_RANGE);
      }
      *rowNum = pBlock->info.rows;
    } else {
      *rowNum = 1;
    }

    *paramNum = 1;
  } else {
    *paramNum = pParamList->length;
  }

  SScalarParam *paramList = taosMemoryCalloc(*paramNum, sizeof(SScalarParam));
  if (NULL == paramList) {
    sclError("calloc %d failed", (int32_t)((*paramNum) * sizeof(SScalarParam)));
    SCL_ERR_RET(terrno);
  }

  if (pParamList) {
    SNode  *tnode = NULL;
    int32_t i = 0;
    if (SCL_IS_CONST_CALC(ctx)) {
      WHERE_EACH(tnode, pParamList) {
        if (!SCL_IS_CONST_NODE(tnode)) {
          WHERE_NEXT;
        } else if (SCL_IS_NULL_VALUE_NODE(tnode)) {
          SCL_ERR_JRET(sclInitParam(tnode, &paramList[i], ctx, rowNum));
          WHERE_NEXT;
        } else {
          SCL_ERR_JRET(sclInitParam(tnode, &paramList[i], ctx, rowNum));
          ERASE_NODE(pParamList);
        }

        ++i;
      }
    } else {
      FOREACH(tnode, pParamList) {
        SCL_ERR_JRET(sclInitParam(tnode, &paramList[i], ctx, rowNum));
        ++i;
      }
    }
  } else {
    paramList[0].numOfRows = *rowNum;
    paramList[0].param = ctx->param;
  }

  if (0 == *rowNum) {
    sclFreeParamList(paramList, *paramNum);
    paramList = NULL;
  }

  *pParams = paramList;
  return TSDB_CODE_SUCCESS;

_return:
  sclFreeParamList(paramList, *paramNum);
  SCL_RET(code);
}

int32_t sclGetNodeType(SNode *pNode, SScalarCtx *ctx, int32_t *type, STypeMod *pTypeMod) {
  if (NULL == pNode) {
    *type = -1;
    return TSDB_CODE_SUCCESS;
  }

  switch ((int)nodeType(pNode)) {
    case QUERY_NODE_VALUE: {
      SValueNode *valueNode = (SValueNode *)pNode;
      *type = valueNode->node.resType.type;
      *pTypeMod = typeGetTypeModFromDataType(&valueNode->node.resType);
      return TSDB_CODE_SUCCESS;
    }
    case QUERY_NODE_NODE_LIST: {
      SNodeListNode *nodeList = (SNodeListNode *)pNode;
      *type = nodeList->node.resType.type;
      *pTypeMod = typeGetTypeModFromDataType(&nodeList->node.resType);
      return TSDB_CODE_SUCCESS;
    }
    case QUERY_NODE_COLUMN: {
      SColumnNode *colNode = (SColumnNode *)pNode;
      *type = colNode->node.resType.type;
      *pTypeMod = typeGetTypeModFromDataType(&colNode->node.resType);
      return TSDB_CODE_SUCCESS;
    }
    case QUERY_NODE_LEFT_VALUE:
      // LEFT_VALUE is a row-count placeholder used in ASSIGN operators
      // (generated by rewriteValueToOperator for constant function args).
      // Its logical type equals the enclosing operator's result type.
      *type = ctx->type.opResType;
      *pTypeMod = 0;
      return TSDB_CODE_SUCCESS;
    case QUERY_NODE_FUNCTION:
    case QUERY_NODE_OPERATOR:
    case QUERY_NODE_LOGIC_CONDITION:
    case QUERY_NODE_CASE_WHEN:
    case QUERY_NODE_CORRELATED_SUBQUERY:
    case QUERY_NODE_WHEN_THEN: {
      SScalarParam *res = (SScalarParam *)taosHashGet(ctx->pRes, &pNode, POINTER_BYTES);
      if (NULL == res) {
        sclError("no result for node, type:%d, node:%p", nodeType(pNode), pNode);
        SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
      }
      *type = (int32_t)(res->columnData->info.type);
      *pTypeMod = typeGetTypeModFromColInfo(&res->columnData->info);
      return TSDB_CODE_SUCCESS;
    }
    case QUERY_NODE_REMOTE_VALUE_LIST: {
      SRemoteValueListNode *pRemote = (SRemoteValueListNode *)pNode;
      *type = pRemote->node.resType.type;
      *pTypeMod = typeGetTypeModFromDataType(&pRemote->node.resType);
      return TSDB_CODE_SUCCESS;
    }
    case QUERY_NODE_REMOTE_VALUE:
    case QUERY_NODE_REMOTE_ZERO_ROWS:
    case QUERY_NODE_REMOTE_ROW: {
      SValueNode *valNode = (SValueNode *)pNode;
      *type = valNode->node.resType.type;
      *pTypeMod = typeGetTypeModFromDataType(&valNode->node.resType);
      return TSDB_CODE_SUCCESS;
    }
  }

  sclError("unsupported node type for type resolution, nodeType:%d, node:%p", nodeType(pNode), pNode);
  terrno = TSDB_CODE_QRY_INVALID_INPUT;
  return TSDB_CODE_QRY_INVALID_INPUT;
}

int32_t sclSetOperatorValueType(SOperatorNode *node, SScalarCtx *ctx) {
  ctx->type.timestampKey = (node->opType == OP_TYPE_IN || node->opType == OP_TYPE_NOT_IN) &&
                           0 != (node->flag & OPERATOR_FLAG_TIMESTAMP_COMPARE);
  ctx->type.opResType = node->node.resType.type;
  ctx->type.binaryLiteralCompare = 0 != (node->flag & OPERATOR_FLAG_BINARY_LITERAL_COMPARE);
  SCL_ERR_RET(sclGetNodeType(node->pLeft, ctx, &(ctx->type.selfType), &ctx->type.selfTypeMod));
  SCL_ERR_RET(sclGetNodeType(node->pRight, ctx, &(ctx->type.peerType), &ctx->type.peerTypeMod));
  SCL_RET(TSDB_CODE_SUCCESS);
}

int32_t sclInitOperatorParams(SScalarParam **pParams, SOperatorNode *node, SScalarCtx *ctx, int32_t *rowNum) {
  int32_t code = 0;
  int32_t paramNum = scalarGetOperatorParamNum(node->opType);
  if (NULL == node->pLeft || (paramNum == 2 && NULL == node->pRight)) {
    sclError("invalid operation node, left:%p, right:%p", node->pLeft, node->pRight);
    SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  SScalarParam *paramList = taosMemoryCalloc(paramNum, sizeof(SScalarParam));
  if (NULL == paramList) {
    sclError("calloc %d failed", (int32_t)(paramNum * sizeof(SScalarParam)));
    SCL_ERR_RET(terrno);
  }

  SCL_ERR_JRET(sclSetOperatorValueType(node, ctx));

  SCL_ERR_JRET(sclInitParam(node->pLeft, &paramList[0], ctx, rowNum));
  setTzCharset(&paramList[0], node->tz, node->charsetCxt);
  if (paramNum > 1) {
    SCL_ERR_JRET(sclInitParam(node->pRight, &paramList[1], ctx, rowNum));
    setTzCharset(&paramList[1], node->tz, node->charsetCxt);
  }

  *pParams = paramList;
  return TSDB_CODE_SUCCESS;

_return:
  sclFreeParamList(paramList, paramNum);
  SCL_RET(code);
}

int32_t sclGetNodeRes(SNode *node, SScalarCtx *ctx, SScalarParam **res) {
  if (NULL == node) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t rowNum = 0;
  *res = taosMemoryCalloc(1, sizeof(**res));
  if (NULL == *res) {
    SCL_ERR_RET(terrno);
  }

  SCL_ERR_RET(sclInitParam(node, *res, ctx, &rowNum));

  return TSDB_CODE_SUCCESS;
}

static int32_t sclConvertVarcharParamToNchar(SScalarParam *input,
                                             SScalarParam *output) {
  SDataType type = {.type = TSDB_DATA_TYPE_NCHAR};
  type.bytes = input->columnData->info.bytes * TSDB_NCHAR_SIZE +
               VARSTR_HEADER_SIZE;
  int32_t code = sclCreateColumnInfoData(&type, input->numOfRows, output);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  setTzCharset(output, input->tz, input->charsetCxt);
  code = vectorConvertSingleColImpl(input, output, NULL, -1, -1);
  if (code != TSDB_CODE_SUCCESS) {
    sclFreeParam(output);
  }
  return code;
}

static int32_t sclRebuildVarParamAsNchar(SValueNode *valueNode,
                                         SScalarParam *param) {
  if (valueNode->node.resType.type != TSDB_DATA_TYPE_VARCHAR) {
    return TSDB_CODE_SUCCESS;
  }

  SScalarParam converted = {0};
  setTzCharset(param, valueNode->tz, valueNode->charsetCxt);
  int32_t code = sclConvertVarcharParamToNchar(param, &converted);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  sclFreeParam(param);
  *param = converted;
  return TSDB_CODE_SUCCESS;
}

static int32_t sclCompareCaseWhen(SNode *caseNode, SScalarParam *caseParam,
                                  SNode *whenNode, SScalarParam *whenParam,
                                  SScalarParam *comp, int32_t startIndex,
                                  int32_t numOfRows) {
  SScalarParam  caseNchar = {0};
  SScalarParam  whenNchar = {0};
  SScalarParam *left = caseParam;
  SScalarParam *right = whenParam;
  int32_t       code = TSDB_CODE_SUCCESS;

  bool caseLiteral = nodesIsByteBinaryLiteral(caseNode);
  bool whenLiteral = nodesIsByteBinaryLiteral(whenNode);
  comp->hashParam.binaryLiteralCompare = caseLiteral || whenLiteral;

  if (!comp->hashParam.binaryLiteralCompare && caseNode != NULL && nodeType(caseNode) == QUERY_NODE_VALUE &&
      ((SValueNode *)caseNode)->node.resType.type ==
          TSDB_DATA_TYPE_VARCHAR &&
      GET_PARAM_TYPE(whenParam) == TSDB_DATA_TYPE_NCHAR) {
    SCL_ERR_JRET(sclConvertVarcharParamToNchar(caseParam, &caseNchar));
    left = &caseNchar;
  } else if (!comp->hashParam.binaryLiteralCompare && whenNode != NULL && nodeType(whenNode) == QUERY_NODE_VALUE &&
             ((SValueNode *)whenNode)->node.resType.type ==
                 TSDB_DATA_TYPE_VARCHAR &&
             GET_PARAM_TYPE(caseParam) == TSDB_DATA_TYPE_NCHAR) {
    SCL_ERR_JRET(sclConvertVarcharParamToNchar(whenParam, &whenNchar));
    right = &whenNchar;
  }

  comp->hashParam.timestampCompare = GET_PARAM_TYPE(left) == TSDB_DATA_TYPE_TIMESTAMP &&
                                    GET_PARAM_TYPE(right) == TSDB_DATA_TYPE_TIMESTAMP &&
                                    left->columnData->info.precision != right->columnData->info.precision;
  code = vectorCompareImpl(left, right, comp, startIndex, numOfRows,
                           OP_TYPE_EQUAL);

_return:
  sclFreeParam(&caseNchar);
  sclFreeParam(&whenNchar);
  SCL_RET(code);
}

static int32_t sclSetCaseWhenResult(SScalarParam *output, SScalarParam *input, int32_t row) {
  int32_t inputRow = input->numOfRows == 1 ? 0 : row;
  bool isNull = colDataIsNull_s(input->columnData, inputRow);
  char *data = isNull ? NULL : colDataGetData(input->columnData, inputRow);
  int64_t timestamp = 0;
  if (!isNull && GET_PARAM_TYPE(input) == TSDB_DATA_TYPE_TIMESTAMP &&
      GET_PARAM_TYPE(output) == TSDB_DATA_TYPE_TIMESTAMP &&
      input->columnData->info.precision != output->columnData->info.precision) {
    TAOS_MEMCPY(&timestamp, data, sizeof(timestamp));
    SCL_ERR_RET(convertTimePrecisionChecked(timestamp, input->columnData->info.precision,
                                            output->columnData->info.precision, &timestamp));
    data = (char *)&timestamp;
  }
  return colDataSetVal(output->columnData, row, data, isNull);
}

int32_t sclWalkCaseWhenList(SScalarCtx *ctx, SNodeList *pList,
                            struct SListCell *pCell, SNode *caseNode,
                            SScalarParam *pCase, SScalarParam *pElse,
                            SScalarParam *pComp, SScalarParam *output,
                            int32_t rowIdx, int32_t totalRows,
                            bool *complete) {
  SNode         *node = NULL;
  SWhenThenNode *pWhenThen = NULL;
  SScalarParam  *pWhen = NULL;
  SScalarParam  *pThen = NULL;
  int32_t        code = 0;

  // Resolve every WHEN for the current row. A WHEN may reference a column,
  // so it is recomputed fresh on every row rather than cached.
  for (SListCell *cell = pCell; (NULL != cell ? (node = cell->pNode, true) : (node = NULL, false));
       cell = cell->pNext) {
    pWhenThen = (SWhenThenNode *)node;

    SCL_ERR_JRET(sclGetNodeRes(pWhenThen->pWhen, ctx, &pWhen));
    SCL_ERR_JRET(sclGetNodeRes(pWhenThen->pThen, ctx, &pThen));
    setTzCharset(pWhen, pCase->tz, pCase->charsetCxt);
    setTzCharset(pThen, pCase->tz, pCase->charsetCxt);

    SCL_ERR_JRET(sclCompareCaseWhen(caseNode, pCase, pWhenThen->pWhen,
                                    pWhen, pComp, rowIdx, 1));

    bool *equal = (bool *)colDataGetData(pComp->columnData, rowIdx);
    if (*equal) {
      SCL_ERR_JRET(sclSetCaseWhenResult(output, pThen, rowIdx));

      if (0 == rowIdx && 1 == pCase->numOfRows && 1 == pWhen->numOfRows && 1 == pThen->numOfRows && totalRows > 1) {
        SCL_ERR_JRET(sclExtendResRows(output, output, ctx->pBlockList));
        *complete = true;
      }

      goto _return;
    }
    sclFreeParam(pWhen);
    sclFreeParam(pThen);
    taosMemoryFreeClear(pWhen);
    taosMemoryFreeClear(pThen);
  }

  if (pElse) {
    SCL_ERR_JRET(sclSetCaseWhenResult(output, pElse, rowIdx));

    if (0 == rowIdx && 1 == pCase->numOfRows && 1 == pElse->numOfRows && totalRows > 1) {
      SCL_ERR_JRET(sclExtendResRows(output, output, ctx->pBlockList));
      *complete = true;
    }

    goto _return;
  }

  SCL_ERR_JRET(colDataSetVal(output->columnData, rowIdx, NULL, true));

  if (0 == rowIdx && 1 == pCase->numOfRows && totalRows > 1) {
    SCL_ERR_JRET(sclExtendResRows(output, output, ctx->pBlockList));
    *complete = true;
  }

_return:
  sclFreeParam(pWhen);
  sclFreeParam(pThen);
  taosMemoryFreeClear(pWhen);
  taosMemoryFreeClear(pThen);
  SCL_RET(code);
}

int32_t sclWalkWhenList(SScalarCtx *ctx, SNodeList *pList, struct SListCell *pCell, SScalarParam *pElse,
                        SScalarParam *output, int32_t rowIdx, int32_t totalRows, bool *complete, bool preSingle) {
  SNode         *node = NULL;
  SWhenThenNode *pWhenThen = NULL;
  SScalarParam  *pWhen = NULL;
  SScalarParam  *pThen = NULL;
  int32_t        code = 0;

  for (SListCell *cell = pCell; (NULL != cell ? (node = cell->pNode, true) : (node = NULL, false));
       cell = cell->pNext) {
    pWhenThen = (SWhenThenNode *)node;
    pWhen = NULL;
    pThen = NULL;

    SCL_ERR_JRET(sclGetNodeRes(pWhenThen->pWhen, ctx, &pWhen));
    SCL_ERR_JRET(sclGetNodeRes(pWhenThen->pThen, ctx, &pThen));

    bool *whenValue = (bool *)colDataGetData(pWhen->columnData, (pWhen->numOfRows > 1 ? rowIdx : 0));

    if (*whenValue) {
      SCL_ERR_JRET(sclSetCaseWhenResult(output, pThen, rowIdx));

      if (preSingle && 0 == rowIdx && 1 == pWhen->numOfRows && 1 == pThen->numOfRows && totalRows > 1) {
        SCL_ERR_JRET(sclExtendResRows(output, output, ctx->pBlockList));
        *complete = true;
      }

      goto _return;
    }
    sclFreeParam(pWhen);
    sclFreeParam(pThen);
    taosMemoryFreeClear(pWhen);
    taosMemoryFreeClear(pThen);
  }

  if (pElse) {
    SCL_ERR_JRET(sclSetCaseWhenResult(output, pElse, rowIdx));

    if (preSingle && 0 == rowIdx && 1 == pElse->numOfRows && totalRows > 1) {
      SCL_ERR_JRET(sclExtendResRows(output, output, ctx->pBlockList));
      *complete = true;
    }

    goto _return;
  }

  SCL_ERR_JRET(colDataSetVal(output->columnData, rowIdx, NULL, true));

  if (preSingle && 0 == rowIdx && totalRows > 1) {
    SCL_ERR_JRET(sclExtendResRows(output, output, ctx->pBlockList));
    *complete = true;
  }

_return:
  sclFreeParam(pWhen);
  sclFreeParam(pThen);
  taosMemoryFree(pWhen);
  taosMemoryFree(pThen);
  SCL_RET(code);
}

static bool isStatementTimeFunction(int32_t type) { return type == FUNCTION_TYPE_NOW || type == FUNCTION_TYPE_TODAY; }

int64_t scalarGetStatementTimestamp(const SFunctionNode *pFunc, int64_t statementTimeNs) {
  int32_t precision = pFunc->node.resType.precision;
  int64_t value = convertTimePrecision(statementTimeNs, TSDB_TIME_PRECISION_NANO, precision);
  if (pFunc->funcType == FUNCTION_TYPE_TODAY) {
    int64_t day = convertTimePrecision(MILLISECOND_PER_DAY, TSDB_TIME_PRECISION_MILLI, precision);
    return taosTimeTruncateIANA(value, day, 0, precision, pFunc->tz);
  }
  // An explicit fractional precision precedes the hidden database precision.
  if (LIST_LENGTH(pFunc->pParameterList) == 2) {
    const SNode *arg = nodesListGetNode(pFunc->pParameterList, 0);
    int32_t      fsp = nodeType(arg) == QUERY_NODE_VALUE ? (int32_t)((const SValueNode *)arg)->datum.i : 0;
    int32_t      digits = TSDB_TIME_PRECISION_MILLI == precision ? 3 : (TSDB_TIME_PRECISION_MICRO == precision ? 6 : 9);
    int64_t      quantum = 1;
    for (int32_t i = fsp; i < digits; ++i) quantum *= 10;
    value -= value % quantum;
  }
  return value;
}

int32_t sclExecFunction(SFunctionNode *node, SScalarCtx *ctx, SScalarParam *output) {
  SScalarParam *params = NULL;
  int32_t       rowNum = 0;
  int32_t       paramNum = 0;
  int32_t       code = 0;
  if (!fmIsUserDefinedFunc(node->funcId)) {
    char errBuf[256] = {0};
    SCL_ERR_RET(fmValidateFuncNode(node, errBuf, sizeof(errBuf)));
  }
  SCL_ERR_RET(sclInitParamList(&params, node->pParameterList, ctx, &paramNum, &rowNum, node->funcId));

  if (!fmIsUserDefinedFunc(node->funcId) && !fmIsPseudoColumnFunc(node->funcId) && params != NULL &&
      node->pParameterList != NULL && paramNum > 0) {
    int8_t *pInputTypes = taosMemoryMalloc(paramNum * sizeof(*pInputTypes));
    if (pInputTypes == NULL) {
      code = terrno;
      goto _return;
    }
    for (int32_t paramIndex = 0; paramIndex < paramNum; ++paramIndex) {
      int32_t inputType = GET_PARAM_TYPE(&params[paramIndex]);
      if (inputType < TSDB_DATA_TYPE_NULL || inputType >= TSDB_DATA_TYPE_MAX) {
        code = TSDB_CODE_QRY_INVALID_INPUT;
        break;
      }
      pInputTypes[paramIndex] = (int8_t)inputType;
    }
    if (code == TSDB_CODE_SUCCESS) {
      int32_t typeCount = paramNum;
      if (fmIsSampleM4(node) && node->hasPk) --typeCount;
      code = fmValidateFuncInputTypes(node->funcId, pInputTypes, typeCount);
    }
    taosMemoryFree(pInputTypes);
    if (code != TSDB_CODE_SUCCESS) {
      goto _return;
    }
  }
  // Lazily allocate timezone from tzName when tz is NULL (e.g. taosd deserializing a physical plan from client)
  if (node->tz == NULL && node->tzName[0] != '\0') {
    ((SFunctionNode*)node)->tz = tzalloc(node->tzName);
    ((SFunctionNode*)node)->tzAllocated = true;
  }
  if (params != NULL) {
    // rowNum may be 0, in which case sclInitParamList() releases the param list and returns NULL.
    // Keep timezone propagation behind the same guard so zero-row evaluation does not dereference NULL.
    for (int32_t _i = 0; _i < paramNum; _i++) {
      setTzCharset(&params[_i], node->tz, node->charsetCxt);
      tstrncpy(params[_i].tzName, node->tzName, sizeof(params[_i].tzName));
    }
    params[0].firstDayOfWeek = node->firstDayOfWeek;
  }

  const SScalarPartitionEval *partition = ctx->partitionEval;
  if (rowNum == 0 || (node->funcType != FUNCTION_TYPE_RAND && node->funcType != FUNCTION_TYPE_SYSDATE &&
                      node->funcType != FUNCTION_TYPE_SLEEP && node->funcType != FUNCTION_TYPE_UDF)) {
    partition = NULL;
  }
  if (partition && partition->replay) {
    code = partition->replay(partition->context, node, params, paramNum, output);
    if (code || output->columnData) goto _return;
  }

  if (fmIsUserDefinedFunc(node->funcId)) {
    code = callUdfScalarFunc(node->functionName, params, paramNum, output);
    if (code != 0) {
      sclError("fmExecFunction error. callUdfScalarFunc. function name: %s, udf code:%d", node->functionName, code);
      goto _return;
    }
  } else {
    SScalarFuncExecFuncs ffpSet = {0};
    code = fmGetScalarFuncExecFuncs(node->funcId, &ffpSet);
    if (code) {
      sclError("fmGetFuncExecFuncs failed, funcId:%d, code:%s", node->funcId, tstrerror(code));
      SCL_ERR_JRET(code);
    }

    code = sclCreateColumnInfoData(&node->node.resType, rowNum, output);
    if (code != TSDB_CODE_SUCCESS) {
      SCL_ERR_JRET(code);
    }

    if (rowNum == 0) {
      goto _return;
    }

    if (ctx->hasWinInfo &&
        (node->funcType == FUNCTION_TYPE_WSTART || node->funcType == FUNCTION_TYPE_WEND ||
         node->funcType == FUNCTION_TYPE_WDURATION)) {
      int64_t winValue = 0;
      if (node->funcType == FUNCTION_TYPE_WSTART) {
        winValue = ctx->winStartTs;
      } else if (node->funcType == FUNCTION_TYPE_WEND) {
        winValue = ctx->winEndTs;
      } else {
        winValue = ctx->winEndTs - ctx->winStartTs;
      }
      for (int32_t i = 0; i < rowNum; ++i) {
        colDataSetInt64(output->columnData, i, &winValue);
      }
      output->numOfRows = rowNum;
      goto _return;
    }

    if (ctx->stream.pStreamRuntimeFuncInfo != NULL && isStatementTimeFunction(node->funcType)) {
      int64_t ts = scalarGetStatementTimestamp(node, ctx->stream.pStreamRuntimeFuncInfo->statementTimeNs);
      for (int32_t i = 0; i < rowNum; ++i) {
        colDataSetInt64(output->columnData, i, &ts);
      }
      output->numOfRows = rowNum;
      goto _return;
    }
    if (node->funcType == FUNCTION_TYPE_STREAM_DERIVATIVE_FACTOR) {
      params[0].param = (void*)ctx->stream.pStreamRuntimeFuncInfo;
    }
    code = (*ffpSet.process)(params, paramNum, output);
    if (code) {
      sclError("scalar function exec failed, funcId:%d, code:%s", node->funcId, tstrerror(code));
      SCL_ERR_JRET(code);
    }
  }
  if (partition && partition->capture) {
    code = partition->capture(partition->context, node, params, paramNum, output);
  }

_return:

  sclFreeParamList(params, paramNum);
  SCL_RET(code);
}

// Convert a string scalar value to a boolean using MySQL-style numeric parsing.
// Only VARCHAR/VARBINARY/NCHAR are accepted: JSON/GEOMETRY/BLOB/MEDIUMBLOB are
// binary structures for which numeric string parsing is meaningless, so callers
// must keep those types on the GET_TYPED_DATA path.
//
// Variable-length payloads are NOT NUL-terminated in storage (colDataSetVal
// copies exactly varDataLen bytes), so we always copy into a NUL-terminated
// buffer before calling taosStr2Int64(). This mirrors vectorConvertFromVarData()
// in sclvector.c, which does the same before invoking varToBool().
//
// Parameters:
//   p          - raw variable-length data pointer (from colDataGetData)
//   type       - string data type (VARCHAR/VARBINARY/NCHAR)
//   charsetCxt - charset conversion context for NCHAR decoding
//   value      - [out] true when the parsed number is non-zero, false otherwise
static int32_t sclLogicVarToBool(char *p, int8_t type, void *charsetCxt, bool *value) {
  int32_t code = TSDB_CODE_SUCCESS;
  char   *buf = NULL;

  // NCHAR is stored as UCS-4 code points and needs conversion to the connection
  // multibyte charset. taosUcs4ToMbs() caps its output at the input byte length
  // (osString.c: outLen = ucs4_max_len), so len+1 is sufficient for the NUL
  // terminator. For VARCHAR/VARBINARY we copy exactly len bytes plus a NUL.
  int32_t len = varDataLen(p);
  buf = taosMemoryMalloc((size_t)len + 1);
  if (NULL == buf) {
    sclError("sclLogicVarToBool: taosMemoryMalloc failed, len:%d", len);
    SCL_ERR_RET(terrno);
  }

  if (TSDB_DATA_TYPE_NCHAR == type) {
    int32_t mbsLen = taosUcs4ToMbs((TdUcs4 *)varDataVal(p), len, buf, charsetCxt);
    if (mbsLen < 0) {
      sclError("sclLogicVarToBool: taosUcs4ToMbs failed, len:%d", len);
      SCL_ERR_JRET(TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR);
    }
    buf[mbsLen] = 0;
  } else {
    (void)memcpy(buf, varDataVal(p), len);
    buf[len] = 0;
  }

  // MySQL truthiness: any non-zero numeric value is TRUE; non-numeric strings
  // parse as 0 by taosStr2Int64, so they evaluate to FALSE.
  int64_t num = taosStr2Int64(buf, NULL, 10);
  *value = (0 != num);
  sclDebug("sclLogicVarToBool: type:%d num:%" PRId64 " value:%d", type, num, (int32_t)*value);

_return:
  taosMemoryFreeClear(buf);
  SCL_RET(code);
}

int32_t sclExecLogic(SLogicConditionNode *node, SScalarCtx *ctx, SScalarParam *output) {
  if (NULL == node->pParameterList || node->pParameterList->length <= 0) {
    sclError("invalid logic parameter list, list:%p, paramNum:%d", node->pParameterList,
             node->pParameterList ? node->pParameterList->length : 0);
    SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  if (TSDB_DATA_TYPE_BOOL != node->node.resType.type) {
    sclError("invalid logic resType, type:%d", node->node.resType.type);
    SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  if (LOGIC_COND_TYPE_NOT == node->condType && node->pParameterList->length > 1) {
    sclError("invalid NOT operation parameter number, paramNum:%d", node->pParameterList->length);
    SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  SScalarParam *params = NULL;
  int32_t       rowNum = 0;
  int32_t       paramNum = 0;
  int32_t       code = 0;
  SCL_ERR_RET(sclInitParamList(&params, node->pParameterList, ctx, &paramNum, &rowNum, -1));
  if (NULL == params) {
    output->numOfRows = 0;
    return TSDB_CODE_SUCCESS;
  }

  int32_t type = node->node.resType.type;
  output->numOfRows = rowNum;

  SDataType t = {.type = type, .bytes = tDataTypes[type].bytes};
  code = sclCreateColumnInfoData(&t, rowNum, output);
  if (code != TSDB_CODE_SUCCESS) {
    SCL_ERR_JRET(code);
  }

  int32_t numOfQualified = 0;

  bool value = false;
  bool xorValue = false;
  bool complete = true;
  for (int32_t i = 0; i < rowNum; ++i) {
    complete = true;
    bool hasNull = false;
    xorValue = false;
    value = LOGIC_COND_TYPE_AND == node->condType;
    //sclInfo("logic row:%d start", i);
    for (int32_t m = 0; m < paramNum; ++m) {
      if (NULL == params[m].columnData) {
        complete = false;
        //sclInfo("logic row:%d param:%d skipped", i, m);
        continue;
      }

      // 1=1 and tag_column = 1
      int32_t ind = (i >= params[m].numOfRows) ? (params[m].numOfRows - 1) : i;
      if (colDataIsNull_s(params[m].columnData, ind)) {
        hasNull = true;
        continue;
      }
      char   *p = colDataGetData(params[m].columnData, ind);
      int8_t  dataType = params[m].columnData->info.type;

      if (IS_STR_DATA_TYPE(dataType)) {
        // String operands (VARCHAR/VARBINARY/NCHAR) use MySQL-style numeric
        // truthiness. Binary var types (JSON/GEOMETRY/BLOB) stay on the
        // length-based GET_TYPED_DATA path: '0'/'abc' -> false, '1'/'2' -> true.
        SCL_ERR_JRET(sclLogicVarToBool(p, dataType, params[m].charsetCxt, &value));
      } else {
        GET_TYPED_DATA(value, bool, dataType, p,
                       typeGetTypeModFromColInfo(&params[m].columnData->info));
      }

      //sclInfo("logic row:%d param:%d value:%d", i, m, value);

      if (LOGIC_COND_TYPE_XOR == node->condType) {
        // Logical XOR is parity-based and has no short circuit: every
        // non-NULL operand is folded into xorValue. A NULL operand is
        // remembered in hasNull and forces a NULL result below.
        bool rowValue = value;
        xorValue = xorValue ^ rowValue;
      } else if (LOGIC_COND_TYPE_AND == node->condType && (false == value)) {
        complete = true;
        //sclInfo("logic row:%d param:%d value:%d AND complete", i, m, value);
        break;
      } else if (LOGIC_COND_TYPE_OR == node->condType && value) {
        complete = true;
        //sclInfo("logic row:%d param:%d value:%d OR complete", i, m, value);
        break;
      } else if (LOGIC_COND_TYPE_NOT == node->condType) {
        value = !value;
        //sclInfo("logic row:%d param:%d value:%d NOT", i, m, value);
      }
    }

    if (complete) {
      //sclInfo("logic row:%d complete value:%d", i, value);
      // XOR returns NULL whenever any operand is NULL. AND/OR keep their
      // existing three-valued logic with short-circuit exceptions.
      bool isNull = hasNull;
      if (LOGIC_COND_TYPE_XOR == node->condType) {
        value = xorValue;
      } else {
        isNull = hasNull &&
                 !((LOGIC_COND_TYPE_AND == node->condType && !value) ||
                   (LOGIC_COND_TYPE_OR == node->condType && value));
      }
      SCL_ERR_JRET(colDataSetVal(output->columnData, i, isNull ? NULL : (char *)&value, isNull));
      if (value && !isNull) {
        numOfQualified++;
        //sclInfo("logic row:%d complete numOfQualified:%d", i, numOfQualified);
      }
    }
  }

  if (SCL_IS_CONST_CALC(ctx) && (false == complete)) {
    sclFreeParam(output);
    output->numOfRows = 0;
  }

  output->numOfQualified = numOfQualified;

_return:
  sclFreeParamList(params, paramNum);
  SCL_RET(code);
}

// Reduce a timestamp comparison to an equivalent predicate on integer keys.
// Test the domain first so neither scaling nor a strict endpoint can overflow.
int32_t sclNormalizeTimestampBound(int8_t keyPrec, int8_t valuePrec,
                                   SSclTimestampBound *bound) {
  int64_t value = bound->value;
  int32_t minCmp = 0;
  int32_t maxCmp = 0;
  SCL_ERR_RET(compareTimestampPrecision(INT64_MIN, keyPrec, value, valuePrec,
                                        &minCmp));
  SCL_ERR_RET(compareTimestampPrecision(INT64_MAX, keyPrec, value, valuePrec,
                                        &maxCmp));

  EOperatorType op = bound->op;
  bool lower = op == OP_TYPE_GREATER_THAN || op == OP_TYPE_GREATER_EQUAL;
  bool upper = op == OP_TYPE_LOWER_THAN || op == OP_TYPE_LOWER_EQUAL;
  bool strict = op == OP_TYPE_GREATER_THAN || op == OP_TYPE_LOWER_THAN;
  bound->kind = SCL_BOUND_VALUE;
  if (lower) {
    if (minCmp > 0 || (!strict && minCmp == 0)) bound->kind = SCL_BOUND_FULL;
    if (maxCmp < 0 || (strict && maxCmp == 0)) bound->kind = SCL_BOUND_EMPTY;
  } else if (upper) {
    if (maxCmp < 0 || (!strict && maxCmp == 0)) bound->kind = SCL_BOUND_FULL;
    if (minCmp > 0 || (strict && minCmp == 0)) bound->kind = SCL_BOUND_EMPTY;
  } else if (op == OP_TYPE_EQUAL || op == OP_TYPE_NOT_EQUAL) {
    if (minCmp > 0 || maxCmp < 0) {
      bound->kind = op == OP_TYPE_EQUAL ? SCL_BOUND_EMPTY : SCL_BOUND_FULL;
    }
  } else {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (bound->kind != SCL_BOUND_VALUE) return TSDB_CODE_SUCCESS;

  SCL_ERR_RET(convertTimePrecisionChecked(value, valuePrec, keyPrec,
                                          &bound->value));
  // Truncation is toward zero, so compare again before rounding negative ticks.
  int32_t cmp = 0;
  SCL_ERR_RET(compareTimestampPrecision(bound->value, keyPrec, value,
                                        valuePrec, &cmp));
  if (lower) {
    if (cmp < 0 || (strict && cmp == 0)) ++bound->value;
    bound->op = OP_TYPE_GREATER_EQUAL;
  } else if (upper) {
    if (cmp > 0 || (strict && cmp == 0)) --bound->value;
    bound->op = OP_TYPE_LOWER_EQUAL;
  } else if (cmp != 0) {
    bound->kind = op == OP_TYPE_EQUAL ? SCL_BOUND_EMPTY : SCL_BOUND_FULL;
  }
  return TSDB_CODE_SUCCESS;
}

static bool sclIsPrimTimeStampCol(SNode *pNode) {
  if (pNode == NULL) {
    return false;
  }
  if (nodeType(pNode) == QUERY_NODE_COLUMN) {
    SColumnNode *colNode = (SColumnNode *)pNode;
    if (colNode->colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
      return true;
    }
  }
  return false;
}

static bool sclIsStreamRangeReq(SOperatorNode *node) {
  if (node->opType != OP_TYPE_LOWER_EQUAL && node->opType != OP_TYPE_LOWER_THAN &&
      node->opType != OP_TYPE_GREATER_EQUAL && node->opType != OP_TYPE_GREATER_THAN) {
    return false;
  }
  if (sclIsPrimTimeStampCol(node->pLeft) || sclIsPrimTimeStampCol(node->pRight)) {
    return true;
  }

  return false;
}

static void sclMergeStreamBound(SStreamTSRangeParas *range,
                                const SSclTimestampBound *bound, bool lower) {
  if (bound->kind == SCL_BOUND_EMPTY) {
    range->isNull = true;
    return;
  }
  if (bound->kind == SCL_BOUND_FULL) {
    if (!range->opType) range->opType = OP_TYPE_IS_NOT_NULL;
    return;
  }

  // Keep the operator of the winning bound. At a tie the strict one wins,
  // including when the first condition equals a sentinel.
  bool tighter = lower ? bound->value > range->timeValue
                       : bound->value < range->timeValue;
  bool strict = bound->op == OP_TYPE_GREATER_THAN ||
                bound->op == OP_TYPE_LOWER_THAN;
  bool unset = !range->opType || range->opType == OP_TYPE_IS_NOT_NULL;
  if (unset || tighter || (strict && bound->value == range->timeValue)) {
    range->timeValue = bound->value;
    range->opType = bound->op;
  }
}

static int32_t sclCheckedTimestampAdd(TSKEY base, int64_t delta, TSKEY *pResult) {
  if (pResult == NULL || (delta > 0 && base > INT64_MAX - delta) || (delta < 0 && base < INT64_MIN - delta)) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  *pResult = base + delta;
  return TSDB_CODE_SUCCESS;
}

static int32_t sclMergeExtBound(SExtWinTimeWindow *win,
                                const SSclTimestampBound *bound, bool lower) {
  enum { LOWER_SET = -1, UPPER_SET = -2, EMPTY_START = -3 };
  // Anchor a missing start at the actual end. A MAX start would make the
  // executor skip the whole block, including rows for later windows.
  if (bound->kind == SCL_BOUND_EMPTY) {
    if (lower) win->tw.skey = INT64_MIN + 1;
    win->tw.ekey = win->tw.skey;
    win->resWinIdx = lower ? EMPTY_START : UPPER_SET;
    return TSDB_CODE_SUCCESS;
  }

  // External windows consume [start, end).
  int64_t key = bound->value;
  if (bound->kind == SCL_BOUND_FULL) {
    key = lower ? INT64_MIN : INT64_MAX;
  } else if (bound->op == OP_TYPE_GREATER_THAN ||
             bound->op == OP_TYPE_LOWER_EQUAL) {
    SCL_ERR_RET(sclCheckedTimestampAdd(key, 1, &key));
  }

  if (win->resWinIdx == EMPTY_START) {
    if (!lower) {
      if (bound->kind != SCL_BOUND_FULL) {
        win->tw.skey = key;
        win->tw.ekey = key;
      }
      win->resWinIdx = UPPER_SET;
    }
  } else if (lower) {
    if (win->resWinIdx == LOWER_SET) key = TMAX(key, win->tw.skey);
    win->tw.skey = key;
    win->resWinIdx = LOWER_SET;
  } else {
    if (win->resWinIdx == UPPER_SET) key = TMIN(key, win->tw.ekey);
    win->tw.ekey = key;
    win->resWinIdx = UPPER_SET;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t sclCalcStreamTimeRange(SScalarCtx *ctx, SOperatorNode *node,
                                      SScalarParam *params) {
  bool left = sclIsPrimTimeStampCol(node->pLeft);
  SExprNode *key = (SExprNode *)(left ? node->pLeft : node->pRight);
  SNode *expr = left ? node->pRight : node->pLeft;
  SScalarParam *param = &params[left ? 1 : 0];
  SColumnInfoData *data = param->columnData;
  if (!data || !data->pData) return TSDB_CODE_QRY_INVALID_INPUT;
  bool literal = nodeType(expr) == QUERY_NODE_VALUE;
  if (!IS_TIMESTAMP_TYPE(data->info.type) &&
      !(literal && IS_INTEGER_TYPE(data->info.type))) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  EOperatorType op = left ? node->opType
                          : (EOperatorType)getAsofJoinReverseOp(node->opType);
  bool lower = op == OP_TYPE_GREATER_THAN || op == OP_TYPE_GREATER_EQUAL;
  int8_t keyPrec = key->resType.precision;
  int8_t exprPrec = IS_TIMESTAMP_TYPE(data->info.type)
                        ? ((SExprNode *)expr)->resType.precision
                        : keyPrec;
  const SStreamRuntimeFuncInfo *rt = ctx->stream.pStreamRuntimeFuncInfo;
  bool autoStart = op == OP_TYPE_GREATER_THAN &&
                   (node->flag & OPERATOR_FLAG_STREAM_EXT_JOIN_AUTO_RANGE);
  if ((ctx->stream.pWins || autoStart) &&
      (!rt || !rt->pStreamPesudoFuncVals)) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  int32_t count = 1;
  if (ctx->stream.pWins) {
    count = taosArrayGetSize(rt->pStreamPesudoFuncVals);
    if (ctx->stream.extWinType != (lower ? 1 : 2)) {
      return TSDB_CODE_STREAM_INTERNAL_ERROR;
    }
  }
  if (count <= 0 || (param->numOfRows != 1 && param->numOfRows != count)) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  for (int32_t i = 0; i < count; ++i) {
    int32_t row = param->numOfRows == 1 ? 0 : i;
    SSclTimestampBound bound = {.op = op};
    if (colDataIsNull_s(data, row)) {
      bound.kind = SCL_BOUND_EMPTY;
    } else {
      bound.value = literal ? ((SValueNode *)expr)->datum.i
                            : ((int64_t *)data->pData)[row];
      if (autoStart) {
        int32_t index = ctx->stream.pWins ? i : rt->curIdx;
        SSTriggerCalcParam *win = taosArrayGet(rt->pStreamPesudoFuncVals,
                                               index);
        if (!win) return TSDB_CODE_QRY_INVALID_INPUT;
        if (win->wstart == win->wend) bound.op = OP_TYPE_GREATER_EQUAL;
      }
      if (keyPrec != exprPrec) {
        SCL_ERR_RET(sclNormalizeTimestampBound(keyPrec, exprPrec, &bound));
      }
    }
    if (ctx->stream.pWins) {
      SCL_ERR_RET(sclMergeExtBound(&ctx->stream.pWins[i], &bound, lower));
    } else {
      sclMergeStreamBound(ctx->stream.streamTsRange, &bound, lower);
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t sclCalcStreamExtWinOffset(SOperatorNode *node, SScalarParam *params, int32_t rowNum,
                                         SScalarParam *output) {
  if (node->pLeft == NULL || nodeType(node->pLeft) != QUERY_NODE_FUNCTION || node->pRight == NULL ||
      nodeType(node->pRight) != QUERY_NODE_VALUE || params[0].columnData == NULL ||
      params[0].columnData->pData == NULL || params[0].columnData->info.type != TSDB_DATA_TYPE_TIMESTAMP ||
      params[1].columnData == NULL || params[1].columnData->pData == NULL || params[1].numOfRows != 1 ||
      (node->opType != OP_TYPE_ADD && node->opType != OP_TYPE_SUB)) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  int64_t delta = 0;
  int32_t type = params[1].columnData->info.type;
  if (IS_SIGNED_NUMERIC_TYPE(type) || type == TSDB_DATA_TYPE_TIMESTAMP) {
    GET_TYPED_DATA(delta, int64_t, type, params[1].columnData->pData,
                   typeGetTypeModFromColInfo(&params[1].columnData->info));
  } else if (IS_UNSIGNED_NUMERIC_TYPE(type)) {
    uint64_t value = 0;
    GET_TYPED_DATA(value, uint64_t, type, params[1].columnData->pData,
                   typeGetTypeModFromColInfo(&params[1].columnData->info));
    if (value > INT64_MAX) {
      return TSDB_CODE_QRY_INVALID_INPUT;
    }
    delta = (int64_t)value;
  } else {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (delta == INT64_MIN || delta < 0) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (node->opType == OP_TYPE_SUB) {
    delta = -delta;
  }

  SCL_ERR_RET(sclCreateColumnInfoData(&node->node.resType, rowNum, output));
  for (int32_t i = 0; i < rowNum; ++i) {
    int32_t sourceRow = params[0].numOfRows == 1 ? 0 : i;
    if (colDataIsNull_s(params[0].columnData, sourceRow)) {
      colDataSetNULL(output->columnData, i);
      continue;
    }
    TSKEY   base = ((TSKEY *)params[0].columnData->pData)[sourceRow];
    SCL_ERR_RET(sclCheckedTimestampAdd(base, delta, &((TSKEY *)output->columnData->pData)[i]));
  }
  output->numOfRows = rowNum;
  output->numOfQualified = rowNum;
  return TSDB_CODE_SUCCESS;
}

// Convert only a VARCHAR constant parameter. Column/expression comparison
// behavior remains unchanged.
static int32_t sclConvertOpParamsNchar(SOperatorNode *node,
                                       SScalarParam *params, int32_t paramNum) {
  if (!nodesIsComparisonOp(node) || paramNum < 2 || (node->flag & OPERATOR_FLAG_BINARY_LITERAL_COMPARE)) {
    return TSDB_CODE_SUCCESS;
  }
  if (node->pLeft && SCL_IS_VAR_VALUE_NODE(node->pLeft) && node->pRight &&
      TSDB_DATA_TYPE_NCHAR == ((SExprNode *)node->pRight)->resType.type) {
    SCL_ERR_RET(sclRebuildVarParamAsNchar((SValueNode *)node->pLeft,
                                          &params[0]));
  }
  if (node->pRight && SCL_IS_VAR_VALUE_NODE(node->pRight) && node->pLeft &&
      TSDB_DATA_TYPE_NCHAR == ((SExprNode *)node->pLeft)->resType.type) {
    SCL_ERR_RET(sclRebuildVarParamAsNchar((SValueNode *)node->pRight,
                                          &params[1]));
  }
  return TSDB_CODE_SUCCESS;
}

static bool sclIsJsonPathInWithValueList(const SOperatorNode *node) {
  if (node == NULL || (node->opType != OP_TYPE_IN && node->opType != OP_TYPE_NOT_IN)) {
    return false;
  }
  if (node->pLeft == NULL || nodeType(node->pLeft) != QUERY_NODE_OPERATOR) {
    return false;
  }
  const SOperatorNode *pLeft = (const SOperatorNode *)node->pLeft;
  if (pLeft->opType != OP_TYPE_JSON_GET_VALUE) {
    return false;
  }
  if (node->pRight == NULL || nodeType(node->pRight) != QUERY_NODE_NODE_LIST) {
    return false;
  }
  const SNodeListNode *pList = (const SNodeListNode *)node->pRight;
  return pList->pNodeList != NULL && LIST_LENGTH(pList->pNodeList) > 0;
}

// JSON path values use a tagged JSON representation, which the generic IN hash
// conversion cannot build. Evaluate the list as JSON equality comparisons so the
// non-index (full scan) path still executes the condition correctly.
static int32_t sclExecJsonPathIn(SOperatorNode *node, SScalarCtx *ctx, SScalarParam *output) {
  int32_t      code = TSDB_CODE_SUCCESS;
  bool         isIn = (node->opType == OP_TYPE_IN);
  SScalarParam left = {0};
  uint8_t     *state = NULL;
  int32_t      rowNum = 0;

  if (node->flag & OPERATOR_FLAG_NEGATIVE_OP) {
    isIn = !isIn;
  }
  SCL_ERR_JRET(sclInitParam(node->pLeft, &left, ctx, &rowNum));
  if (left.columnData == NULL) {
    code = TSDB_CODE_QRY_INVALID_INPUT;
    goto _return;
  }
  rowNum = left.numOfRows;
  SDataType boolType = {.type = TSDB_DATA_TYPE_BOOL, .bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes};
  if (output->columnData == NULL) {
    SCL_ERR_JRET(sclCreateColumnInfoData(&boolType, rowNum, output));
  } else {
    SCL_ERR_JRET(colInfoDataEnsureCapacity(output->columnData, rowNum, true));
  }
  output->numOfRows = rowNum;
  output->numOfQualified = 0;
  if (rowNum <= 0) {
    goto _return;
  }

  state = taosMemoryCalloc(rowNum, sizeof(uint8_t));
  if (state == NULL) {
    code = terrno;
    goto _return;
  }

  SNodeListNode *pList = (SNodeListNode *)node->pRight;
  if (pList->node.hasNull) {
    for (int32_t r = 0; r < rowNum; ++r) {
      state[r] = 2;  // no match yet, null element present
    }
  }

  SNode *item = NULL;
  FOREACH(item, pList->pNodeList) {
    if (item == NULL) {
      continue;
    }
    if (SCL_IS_NULL_VALUE_NODE(item)) {
      for (int32_t r = 0; r < rowNum; ++r) {
        if (state[r] == 0) state[r] = 2;
      }
      continue;
    }

    SScalarParam right = {0};
    SScalarParam cmp = {0};
    int32_t      itemRows = 0;
    int32_t      initCode = sclInitParam(item, &right, ctx, &itemRows);
    if (initCode != TSDB_CODE_SUCCESS) {
      sclFreeParam(&right);
      code = initCode;
      goto _return;
    }
    setTzCharset(&right, node->tz, node->charsetCxt);
    initCode = sclCreateColumnInfoData(&boolType, rowNum, &cmp);
    if (initCode != TSDB_CODE_SUCCESS) {
      sclFreeParam(&right);
      code = initCode;
      goto _return;
    }
    initCode = vectorCompareImpl(&left, &right, &cmp, -1, -1, OP_TYPE_EQUAL);
    if (initCode != TSDB_CODE_SUCCESS) {
      sclFreeParam(&right);
      sclFreeParam(&cmp);
      code = initCode;
      goto _return;
    }
    for (int32_t r = 0; r < rowNum; ++r) {
      if (state[r] == 1) {
        continue;
      }
      if (colDataIsNull_s(cmp.columnData, r)) {
        if (state[r] == 0) state[r] = 2;
      } else {
        bool matched = *(bool *)colDataGetData(cmp.columnData, r);
        if (matched) state[r] = 1;
      }
    }
    sclFreeParam(&right);
    sclFreeParam(&cmp);
  }

  for (int32_t r = 0; r < rowNum; ++r) {
    if (state[r] == 2) {
      colDataSetNULL(output->columnData, r);
      continue;
    }
    bool val = (state[r] == 1) ? isIn : !isIn;
    colDataSetInt8(output->columnData, r, (int8_t *)&val);
    if (val) {
      output->numOfQualified++;
    }
  }

_return:
  taosMemoryFree(state);
  sclFreeParam(&left);
  SCL_RET(code);
}

int32_t sclExecOperator(SOperatorNode *node, SScalarCtx *ctx, SScalarParam *output) {
  SScalarParam *params = NULL;
  int32_t       rowNum = 0;
  int32_t       code = 0;
  int32_t       paramNum = scalarGetOperatorParamNum(node->opType);

  // json not support in in operator
  if (nodeType(node->pLeft) == QUERY_NODE_VALUE) {
    SValueNode *valueNode = (SValueNode *)node->pLeft;
    if (valueNode->node.resType.type == TSDB_DATA_TYPE_JSON &&
        (node->opType == OP_TYPE_IN || node->opType == OP_TYPE_NOT_IN)) {
      SCL_RET(TSDB_CODE_QRY_JSON_IN_ERROR);
    }
  }

  if (sclIsJsonPathInWithValueList(node)) {
    return sclExecJsonPathIn(node, ctx, output);
  }

  SCL_ERR_JRET(sclInitOperatorParams(&params, node, ctx, &rowNum));
  SCL_ERR_JRET(sclConvertOpParamsNchar(node, params, paramNum));
  
  if ((ctx->stream.streamTsRange || ctx->stream.pWins) &&
      sclIsStreamRangeReq(node)) {
    code = sclCalcStreamTimeRange(ctx, node, params);
    goto _return;
  }

  if (ctx->stream.pWins && (node->opType == OP_TYPE_ADD || node->opType == OP_TYPE_SUB)) {
    code = sclCalcStreamExtWinOffset(node, params, rowNum, output);
    goto _return;
  }

  if (output->columnData == NULL) {
    code = sclCreateColumnInfoData(&node->node.resType, rowNum, output);
    if (code != TSDB_CODE_SUCCESS) {
      SCL_ERR_JRET(code);
    }
  }

//  output->nullResExpected = ctx->nullResExpected;
  
  EOperatorType opType = node->opType;
  if (opType == OP_TYPE_EQUAL && ctx->stream.pStreamRuntimeFuncInfo != NULL && fmIsStreamTagPartitionEquality(node)) {
    opType = OP_TYPE_NULL_SAFE_EQUAL;
    sclTrace("evaluate stream TAG partition equality with NULL-safe comparison");
  }
  _bin_scalar_fn_t OperatorFn = getBinScalarOperatorFn(opType);
  if (OperatorFn == NULL) {
    code = TSDB_CODE_QRY_INVALID_INPUT;
    goto _return;
  }

  SScalarParam *pLeft = &params[0];
  SScalarParam *pRight = paramNum > 1 ? &params[1] : NULL;

  output->hashParam.isNegativeOp = node->flag & OPERATOR_FLAG_NEGATIVE_OP;
  output->hashParam.timestampCompare = 0 != (node->flag & OPERATOR_FLAG_TIMESTAMP_COMPARE);
  output->hashParam.binaryLiteralCompare = 0 != (node->flag & OPERATOR_FLAG_BINARY_LITERAL_COMPARE);

  terrno = TSDB_CODE_SUCCESS;
  SCL_ERR_JRET(OperatorFn(pLeft, pRight, output, TSDB_ORDER_ASC));

_return:
  sclFreeParamList(params, paramNum);
  SCL_RET(code);
}

int32_t sclExecCaseWhen(SCaseWhenNode *node, SScalarCtx *ctx, SScalarParam *output) {
  int32_t       code = 0;
  SScalarParam *pCase = NULL;
  SScalarParam *pElse = NULL;
  SScalarParam *pWhen = NULL;
  SScalarParam *pThen = NULL;
  SScalarParam  comp = {0};
  int32_t       rowNum = 1;
  bool          complete = false;

  if (NULL == node->pWhenThenList || node->pWhenThenList->length <= 0) {
    sclError("invalid whenThen list");
    SCL_ERR_RET(TSDB_CODE_INVALID_PARA);
  }

  if (ctx->pBlockList) {
    SSDataBlock *pb = taosArrayGetP(ctx->pBlockList, 0);
    if (NULL == pb) {
      SCL_ERR_RET(TSDB_CODE_OUT_OF_RANGE);
    }
    rowNum = pb->info.rows;
    output->numOfRows = pb->info.rows;
  }

  SCL_ERR_JRET(sclCreateColumnInfoData(&node->node.resType, rowNum, output));

  SCL_ERR_JRET(sclGetNodeRes(node->pCase, ctx, &pCase));
  SCL_ERR_JRET(sclGetNodeRes(node->pElse, ctx, &pElse));

  SDataType compType = {0};
  compType.type = TSDB_DATA_TYPE_BOOL;
  compType.bytes = tDataTypes[compType.type].bytes;

  SCL_ERR_JRET(sclCreateColumnInfoData(&compType, rowNum, &comp));

  setTzCharset(pCase, node->tz, node->charsetCxt);
  setTzCharset(pElse, node->tz, node->charsetCxt);
  setTzCharset(output, node->tz, node->charsetCxt);

  SWhenThenNode *pWhenThen =
      (SWhenThenNode *)node->pWhenThenList->pHead->pNode;
  SCL_ERR_JRET(sclGetNodeRes(pWhenThen->pWhen, ctx, &pWhen));
  SCL_ERR_JRET(sclGetNodeRes(pWhenThen->pThen, ctx, &pThen));
  if (pWhen == NULL || pThen == NULL) {
    sclError("invalid when/then in whenThen list, "
             "whenNode:%p(type:%d) thenNode:%p(type:%d)",
             (void *)pWhenThen->pWhen,
             pWhenThen->pWhen ? nodeType(pWhenThen->pWhen) : -1,
             (void *)pWhenThen->pThen,
             pWhenThen->pThen ? nodeType(pWhenThen->pThen) : -1);
    SCL_ERR_JRET(TSDB_CODE_INVALID_PARA);
  }
  setTzCharset(pWhen, node->tz, node->charsetCxt);
  setTzCharset(pThen, node->tz, node->charsetCxt);

  if (pCase) {
    SCL_ERR_JRET(sclCompareCaseWhen(node->pCase, pCase,
                                    pWhenThen->pWhen, pWhen, &comp, -1, -1));

    for (int32_t i = 0; i < rowNum; ++i) {
      bool *equal = (bool *)colDataGetData(comp.columnData, (comp.numOfRows > 1 ? i : 0));
      if (*equal) {
        SCL_ERR_JRET(sclSetCaseWhenResult(output, pThen, i));
        if (0 == i && 1 == pCase->numOfRows && 1 == pWhen->numOfRows && 1 == pThen->numOfRows && rowNum > 1) {
          SCL_ERR_JRET(sclExtendResRows(output, output, ctx->pBlockList));
          break;
        }
      } else {
        SCL_ERR_JRET(sclWalkCaseWhenList(
            ctx, node->pWhenThenList,
            node->pWhenThenList->pHead->pNext, node->pCase, pCase, pElse,
            &comp, output, i, rowNum, &complete));
        if (complete) {
          break;
        }
      }
    }
  } else {
    for (int32_t i = 0; i < rowNum; ++i) {
      bool *whenValue = (bool *)colDataGetData(pWhen->columnData, (pWhen->numOfRows > 1 ? i : 0));
      if (*whenValue) {
        SCL_ERR_JRET(sclSetCaseWhenResult(output, pThen, i));
        if (0 == i && 1 == pWhen->numOfRows && 1 == pThen->numOfRows && rowNum > 1) {
          SCL_ERR_JRET(sclExtendResRows(output, output, ctx->pBlockList));
          break;
        }
      } else {
        SCL_ERR_JRET(sclWalkWhenList(ctx, node->pWhenThenList, node->pWhenThenList->pHead->pNext, pElse, output, i,
                                     rowNum, &complete, (pWhen->numOfRows == 1 && pThen->numOfRows == 1)));
        if (complete) {
          break;
        }
      }
    }
  }

  sclFreeParam(pCase);
  sclFreeParam(pElse);
  sclFreeParam(&comp);
  sclFreeParam(pWhen);
  sclFreeParam(pThen);
  taosMemoryFree(pCase);
  taosMemoryFree(pElse);
  taosMemoryFree(pWhen);
  taosMemoryFree(pThen);
  return TSDB_CODE_SUCCESS;

_return:

  sclFreeParam(pCase);
  sclFreeParam(pElse);
  sclFreeParam(&comp);
  sclFreeParam(pWhen);
  sclFreeParam(pThen);
  sclFreeParam(output);
  taosMemoryFree(pCase);
  taosMemoryFree(pElse);
  taosMemoryFree(pWhen);
  taosMemoryFree(pThen);
  SCL_RET(code);
}



EDealRes sclRewriteNullInOptr(SNode **pNode, SScalarCtx *ctx, EOperatorType opType) {
  SExprNode*  pExpr = (SExprNode*)(*pNode);
  SValueNode* res = NULL;
  ctx->code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&res);
  if (NULL == res) {
    sclError("make value node failed");
    return DEAL_RES_ERROR;
  }

  res->translate = true;
  if (nodesExprHasBinaryLiteral(*pNode)) res->flag |= VALUE_FLAG_BINARY_LITERAL_RESULT;
  res->node.resType = pExpr->resType;
  tstrncpy(res->node.aliasName, pExpr->aliasName, sizeof(res->node.aliasName));
  tstrncpy(res->node.userAlias, pExpr->userAlias, sizeof(res->node.userAlias));
  tstrncpy(res->node.srcTable, pExpr->srcTable, sizeof(res->node.srcTable));
  res->isNull = true;
  res->datum.b = false;

  sclDebug("rewrite null operator result to typed NULL, opType:%d alias:%s userAlias:%s resType:%d bytes:%d prec:%d scale:%d nullResExpected:%d",
           opType, res->node.aliasName, res->node.userAlias, res->node.resType.type,
           res->node.resType.bytes, res->node.resType.precision, res->node.resType.scale,
           (int32_t)ctx->nullResExpected);

  nodesDestroyNode(*pNode);
  *pNode = (SNode*)res;

  return DEAL_RES_CONTINUE;
}

EDealRes sclAggFuncWalker(SNode *pNode, void *pContext) {
  if (QUERY_NODE_FUNCTION == nodeType(pNode)) {
    SFunctionNode *pFunc = (SFunctionNode *)pNode;
    *(bool *)pContext = fmIsAggFunc(pFunc->funcId);
    if (*(bool *)pContext) {
      return DEAL_RES_END;
    }
  }

  return DEAL_RES_CONTINUE;
}

bool sclContainsAggFuncNode(SNode *pNode) {
  bool aggFunc = false;
  nodesWalkExpr(pNode, sclAggFuncWalker, (void *)&aggFunc);
  return aggFunc;
}

static uint8_t sclGetOpValueNodeTsPrecision(SNode *pLeft, SNode *pRight) {
  uint8_t lPrec = ((SExprNode *)pLeft)->resType.precision;
  uint8_t rPrec = ((SExprNode *)pRight)->resType.precision;

  uint8_t lType = ((SExprNode *)pLeft)->resType.type;
  uint8_t rType = ((SExprNode *)pRight)->resType.type;

  if (TSDB_DATA_TYPE_TIMESTAMP == lType && TSDB_DATA_TYPE_TIMESTAMP == rType) {
    return TMAX(lPrec, rPrec);
  } else if (TSDB_DATA_TYPE_TIMESTAMP == lType && TSDB_DATA_TYPE_TIMESTAMP != rType) {
    return lPrec;
  } else if (TSDB_DATA_TYPE_TIMESTAMP == rType && TSDB_DATA_TYPE_TIMESTAMP != lType) {
    return rPrec;
  }

  return 0;
}

// A fallback precision must preserve every fractional digit that the finest
// WHEN could distinguish. Otherwise no timestamp branch can match.
static int32_t sclTimestampFractionDigits(const SValueNode *value) {
  const char *data = varDataVal(value->datum.p);
  int32_t size = varDataLen(value->datum.p);
  bool wide = value->node.resType.type == TSDB_DATA_TYPE_NCHAR;
  int32_t width = wide ? sizeof(TdUcs4) : 1;
  int32_t digits = -1;
  int32_t significant = 0;
  for (int32_t i = 0; i + width <= size; i += width) {
    TdUcs4 ch = (uint8_t)data[i];
    if (wide) memcpy(&ch, data + i, sizeof(ch));
    if (digits < 0) {
      if (ch == '.') digits = 0;
    } else {
      if (ch < '0' || ch > '9' || digits == 9) break;
      ++digits;
      if (ch != '0') significant = digits;
    }
  }
  return significant;
}

int32_t sclConvertCaseWhenValueNodeTs(SCaseWhenNode *node) {
  if (NULL == node->pCase) {
    return TSDB_CODE_SUCCESS;
  }

  if (SCL_IS_VAR_VALUE_NODE(node->pCase)) {
    int8_t precision = -1;
    int8_t coarsest = TSDB_TIME_PRECISION_NANO;
    SNode *pNode;
    FOREACH(pNode, node->pWhenThenList) {
      SExprNode *pExpr = (SExprNode *)((SWhenThenNode *)pNode)->pWhen;
      if (IS_TIMESTAMP_TYPE(pExpr->resType.type)) {
        precision = TMAX(precision, pExpr->resType.precision);
        coarsest = TMIN(coarsest, pExpr->resType.precision);
      }
    }
    if (precision >= 0) {
      SValueNode *value = (SValueNode *)node->pCase;
      int32_t code = sclConvertToTsValueNode(precision, value);
      if (coarsest == precision || code == TSDB_CODE_SUCCESS) return code;
      if (code != TSDB_CODE_INVALID_TIMESTAMP &&
          code != TSDB_CODE_INVALID_PARA) return code;
      int32_t digits = sclTimestampFractionDigits(value);
      digits = TMIN(digits, (precision + 1) * 3);
      while (--precision >= coarsest) {
        code = sclConvertToTsValueNode(precision, value);
        if (code == TSDB_CODE_SUCCESS) {
          value->isNull = digits > (precision + 1) * 3;
          break;
        }
        if (code != TSDB_CODE_INVALID_TIMESTAMP &&
            code != TSDB_CODE_INVALID_PARA) break;
      }
      return code;
    }
  } else if (TSDB_DATA_TYPE_TIMESTAMP == ((SExprNode *)node->pCase)->resType.type) {
    SNode *pNode;
    FOREACH(pNode, node->pWhenThenList) {
      if (SCL_IS_VAR_VALUE_NODE(((SWhenThenNode *)pNode)->pWhen)) {
        SCL_ERR_RET(sclConvertToTsValueNode(((SExprNode *)node->pCase)->resType.precision,
                                            (SValueNode *)((SWhenThenNode *)pNode)->pWhen));
      }
    }
  }

  return TSDB_CODE_SUCCESS;
}

EDealRes sclRewriteNonConstOperator(SNode **pNode, SScalarCtx *ctx) {
  SOperatorNode *node = (SOperatorNode *)*pNode;
  int32_t        code = 0;

  if (node->pLeft && (QUERY_NODE_VALUE == nodeType(node->pLeft))) {
    SValueNode *valueNode = (SValueNode *)node->pLeft;
    // NULL-safe equal must keep its NULL operands: the evaluator turns them
    // into 1/0 instead of a typed NULL.
    if (SCL_IS_NULL_VALUE_NODE(valueNode) && 0 == valueNode->placeholderNo &&
        (node->opType != OP_TYPE_IS_NULL && node->opType != OP_TYPE_IS_NOT_NULL) &&
        node->opType != OP_TYPE_NULL_SAFE_EQUAL &&
        (!sclContainsAggFuncNode(node->pRight)) && !SCL_IS_REMOTE_NODE(node->pRight)) {
      return sclRewriteNullInOptr(pNode, ctx, node->opType);
    }

    if (SCL_IS_COMPARISON_OPERATOR(node->opType) && SCL_DOWNGRADE_DATETYPE(valueNode->node.resType.type)) {
      sclDowngradeValueType(valueNode);
    }
  }

  if (node->pRight && (QUERY_NODE_VALUE == nodeType(node->pRight))) {
    SValueNode *valueNode = (SValueNode *)node->pRight;
    if (SCL_IS_NULL_VALUE_NODE(valueNode) && 0 == valueNode->placeholderNo &&
        (node->opType != OP_TYPE_IS_NULL && node->opType != OP_TYPE_IS_NOT_NULL) &&
        node->opType != OP_TYPE_NULL_SAFE_EQUAL &&
        (!sclContainsAggFuncNode(node->pLeft)) && !SCL_IS_REMOTE_NODE(node->pLeft)) {
      return sclRewriteNullInOptr(pNode, ctx, node->opType);
    }

    if (SCL_IS_COMPARISON_OPERATOR(node->opType) && SCL_DOWNGRADE_DATETYPE(valueNode->node.resType.type)) {
      sclDowngradeValueType(valueNode);
    }
  }

  return DEAL_RES_CONTINUE;
}

void sclGetValueNodeSrcTable(SNode *pNode, char **ppSrcTable, bool *multiTable) {
  if (*multiTable) {
    return;
  }

  if (QUERY_NODE_NODE_LIST == nodeType(pNode)) {
    SNodeListNode *pList = (SNodeListNode *)pNode;
    SNode         *pTmp = NULL;
    FOREACH(pTmp, pList->pNodeList) { sclGetValueNodeSrcTable(pTmp, ppSrcTable, multiTable); }

    return;
  }

  if (QUERY_NODE_VALUE != nodeType(pNode)) {
    return;
  }

  SValueNode *pValue = (SValueNode *)pNode;
  if (pValue->node.srcTable[0]) {
    if (*ppSrcTable) {
      if (strcmp(*ppSrcTable, pValue->node.srcTable)) {
        *multiTable = true;
        *ppSrcTable = NULL;
      }

      return;
    }

    *ppSrcTable = pValue->node.srcTable;
  }
}

EDealRes sclRewriteFunction(SNode **pNode, SScalarCtx *ctx) {
  SFunctionNode *node = (SFunctionNode *)*pNode;
  SNode         *tnode = NULL;
  if ((!ctx->dual && (!fmIsScalarFunc(node->funcId) || fmIsUserDefinedFunc(node->funcId))) ||
      fmIsVolatileFunc(node->funcId) || fmIsPlaceHolderFunc(node->funcId) || isStatementTimeFunction(node->funcType)) {
    return DEAL_RES_CONTINUE;
  }

  char *srcTable = NULL;
  bool  multiTable = false;
  FOREACH(tnode, node->pParameterList) {
    if (!SCL_IS_CONST_NODE(tnode)) {
      return DEAL_RES_CONTINUE;
    }

    if (SCL_NEED_SRC_TABLE_FUNC(node->funcType)) {
      sclGetValueNodeSrcTable(tnode, &srcTable, &multiTable);
    }
  }

  // Function evaluation may consume its parameter nodes.
  bool fromBinaryLiteral = nodesExprHasBinaryLiteral(*pNode);
  SScalarParam output = {0};

  ctx->code = sclExecFunction(node, ctx, &output);
  if (ctx->code) {
    sclFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  SValueNode *res = NULL;
  ctx->code = nodesMakeNode(QUERY_NODE_VALUE, (SNode **)&res);
  if (NULL == res) {
    sclError("make value node failed");
    sclFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  res->translate = true;
  if (fromBinaryLiteral) res->flag |= VALUE_FLAG_BINARY_LITERAL_RESULT;

  if (srcTable) {
    tstrncpy(res->node.srcTable, srcTable, TSDB_TABLE_NAME_LEN);
  }
  tstrncpy(res->node.aliasName, node->node.aliasName, TSDB_COL_NAME_LEN);
  res->node.resType.type = output.columnData->info.type;
  res->node.resType.bytes = output.columnData->info.bytes;
  res->node.resType.scale = output.columnData->info.scale;
  res->node.resType.precision = output.columnData->info.precision;
  if (colDataIsNull_s(output.columnData, 0)) {
    res->isNull = true;
  } else {
    int32_t type = output.columnData->info.type;
    if (type == TSDB_DATA_TYPE_JSON) {
      int32_t len = getJsonValueLen(output.columnData->pData);
      res->datum.p = taosMemoryCalloc(len, 1);
      if (NULL == res->datum.p) {
        sclError("calloc %d failed", len);
        sclFreeParam(&output);
        nodesDestroyNode((SNode *)res);
        ctx->code = terrno;
        return DEAL_RES_ERROR;
      }
      (void)memcpy(res->datum.p, output.columnData->pData, len);
    } else if (IS_VAR_DATA_TYPE(type)) {
      // res->datum.p = taosMemoryCalloc(res->node.resType.bytes + VARSTR_HEADER_SIZE + 1, 1);
      if (IS_STR_DATA_BLOB(type)) {
        res->datum.p = taosMemoryCalloc(blobDataTLen(output.columnData->pData) + 1, 1);
        if (NULL == res->datum.p) {
          sclError("calloc %d failed", (int)(blobDataTLen(output.columnData->pData) + 1));
          sclFreeParam(&output);
          nodesDestroyNode((SNode *)res);
          ctx->code = terrno;
          return DEAL_RES_ERROR;
        }
        (void)memcpy(res->datum.p, output.columnData->pData, blobDataTLen(output.columnData->pData));
      } else {
        res->datum.p = taosMemoryCalloc(varDataTLen(output.columnData->pData) + 1, 1);
        if (NULL == res->datum.p) {
          sclError("calloc %d failed", (int)(varDataTLen(output.columnData->pData) + 1));
          sclFreeParam(&output);
          nodesDestroyNode((SNode *)res);
          ctx->code = terrno;
          return DEAL_RES_ERROR;
        }
        (void)memcpy(res->datum.p, output.columnData->pData, varDataTLen(output.columnData->pData));
      }
    } else if (type == TSDB_DATA_TYPE_DECIMAL) {
      res->datum.p = taosMemoryCalloc(1, DECIMAL128_BYTES);
      if (!res->datum.p) {
        sclError("calloc %d failed", DECIMAL128_BYTES);
        sclFreeParam(&output);
        nodesDestroyNode((SNode *)res);
        ctx->code = terrno;
        return DEAL_RES_ERROR;
      }
      (void)memcpy(res->datum.p, output.columnData->pData, DECIMAL128_BYTES);
    } else {
      ctx->code = nodesSetValueNodeValue(res, output.columnData->pData);
      if (ctx->code) {
        sclFreeParam(&output);
        nodesDestroyNode((SNode *)res);
        return DEAL_RES_ERROR;
      }
    }
  }

  // Preserve the source charset so a folded var-data constant keeps probing the
  // JSON tag index with its client encoding instead of falling back to server.
  if (IS_VAR_DATA_TYPE(res->node.resType.type)) {
    res->charsetCxt = node->charsetCxt;
  }

  nodesDestroyNode(*pNode);
  *pNode = (SNode *)res;

  sclFreeParam(&output);
  return DEAL_RES_CONTINUE;
}

EDealRes sclRewriteLogic(SNode **pNode, SScalarCtx *ctx) {
  SLogicConditionNode *node = (SLogicConditionNode *)*pNode;

  // XOR has no short circuit: if constant folding erases a constant operand
  // while another operand is not yet ready, the erased constant is lost from
  // the AST. Only fold XOR when all operands are constants; AND/OR keep their
  // existing constant-operand folding (constantTest.column_and_value1..4).
  if (LOGIC_COND_TYPE_XOR == node->condType && NULL != node->pParameterList) {
    SNode *pParam = NULL;
    FOREACH(pParam, node->pParameterList) {
      if (NULL == pParam || !SCL_IS_CONST_NODE(pParam)) {
        sclDebug("skip XOR constant folding with non-const operand, operandType:%d",
                 NULL == pParam ? -1 : (int32_t)nodeType(pParam));
        return DEAL_RES_CONTINUE;
      }
    }
  }

  // NOT(EXISTS/NOT_EXISTS(RAW_SQL_FRAG))  -  cannot be evaluated by scalar engine;
  // it is a remote-side predicate left in the tree for nodesRemotePlanToSQL.
  if (node->condType == LOGIC_COND_TYPE_NOT &&
      node->pParameterList && node->pParameterList->length == 1) {
    SNode* pInner = (SNode*)node->pParameterList->pHead->pNode;
    if (pInner && nodeType(pInner) == QUERY_NODE_OPERATOR) {
      SOperatorNode* pOp = (SOperatorNode*)pInner;
      if ((pOp->opType == OP_TYPE_EXISTS || pOp->opType == OP_TYPE_NOT_EXISTS) &&
          pOp->pLeft && nodeType(pOp->pLeft) == QUERY_NODE_VALUE &&
          (((SValueNode*)pOp->pLeft)->flag & VALUE_FLAG_RAW_SQL_FRAG)) {
        return DEAL_RES_CONTINUE;
      }
    }
  }

  bool fromBinaryLiteral = nodesExprHasBinaryLiteral(*pNode);
  SScalarParam output = {0};
  ctx->code = sclExecLogic(node, ctx, &output);
  if (ctx->code) {
    sclFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  if (0 == output.numOfRows) {
    sclFreeParam(&output);
    return DEAL_RES_CONTINUE;
  }

  SValueNode *res = NULL;
  ctx->code = nodesMakeNode(QUERY_NODE_VALUE, (SNode **)&res);
  if (NULL == res) {
    sclError("make value node failed");
    sclFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  res->node.resType = node->node.resType;
  res->translate = true;
  if (fromBinaryLiteral) res->flag |= VALUE_FLAG_BINARY_LITERAL_RESULT;

  tstrncpy(res->node.aliasName, node->node.aliasName, TSDB_COL_NAME_LEN);
  if (colDataIsNull_s(output.columnData, 0)) {
    res->isNull = true;
  } else {
    int32_t type = output.columnData->info.type;
    if (IS_VAR_DATA_TYPE(type)) {
      res->datum.p = output.columnData->pData;
      output.columnData->pData = NULL;
    } else {
      ctx->code = nodesSetValueNodeValue(res, output.columnData->pData);
      if (ctx->code) {
        sclFreeParam(&output);
        return DEAL_RES_ERROR;
      }
    }
  }

  nodesDestroyNode(*pNode);
  *pNode = (SNode *)res;

  sclFreeParam(&output);
  return DEAL_RES_CONTINUE;
}

EDealRes sclRewriteOperator(SNode **pNode, SScalarCtx *ctx) {
  SOperatorNode *node = (SOperatorNode *)*pNode;

  // EXISTS/NOT_EXISTS are row-level predicates, not scalar arithmetic operators.
  // They cannot be evaluated or constant-folded by the scalar engine regardless
  // of their operand type (subquery AST, or RAW_SQL_FRAG from FQ pushdown).
  if (node->opType == OP_TYPE_EXISTS || node->opType == OP_TYPE_NOT_EXISTS) {
    return DEAL_RES_CONTINUE;
  }

  ctx->code = scalarConvertOpValueNodeTs(node);
  if (ctx->code) {
    return DEAL_RES_ERROR;
  }

  if (node->pRight && (QUERY_NODE_NODE_LIST == nodeType(node->pRight))) {
    SNodeListNode *listNode = (SNodeListNode *)node->pRight;
    SNode         *tnode = NULL;
    bool           firstNull = true;
    WHERE_EACH(tnode, listNode->pNodeList) {
      if (SCL_IS_NULL_VALUE_NODE(tnode)) {
        if (nodesExprHasBinaryLiteral(tnode)) node->flag |= OPERATOR_FLAG_BINARY_LITERAL_RESULT;
        listNode->node.hasNull = true;        
        ERASE_NODE(listNode->pNodeList);
        continue;
      }

      WHERE_NEXT;
    }

    if (listNode->pNodeList->length <= 0) {
      return sclRewriteNullInOptr(pNode, ctx, node->opType);
    }
  }

  if ((!SCL_IS_CONST_NODE(node->pLeft)) || (!SCL_IS_CONST_NODE(node->pRight))) {
    return sclRewriteNonConstOperator(pNode, ctx);
  }

  bool fromBinaryLiteral = nodesExprHasBinaryLiteral(*pNode);
  SScalarParam output = {0};
  ctx->code = sclExecOperator(node, ctx, &output);
  if (ctx->code) {
    sclFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  SValueNode *res = NULL;
  ctx->code = nodesMakeNode(QUERY_NODE_VALUE, (SNode **)&res);
  if (NULL == res) {
    sclError("make value node failed");
    sclFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  char *srcTable = NULL;
  bool  multiTable = false;
  if (SCL_NEED_SRC_TABLE_OP(node->opType)) {
    sclGetValueNodeSrcTable(node->pLeft, &srcTable, &multiTable);
    sclGetValueNodeSrcTable(node->pRight, &srcTable, &multiTable);
  }

  res->translate = true;
  if (fromBinaryLiteral) res->flag |= VALUE_FLAG_BINARY_LITERAL_RESULT;

  if (srcTable) {
    tstrncpy(res->node.srcTable, srcTable, TSDB_TABLE_NAME_LEN);
  }
  tstrncpy(res->node.aliasName, node->node.aliasName, TSDB_COL_NAME_LEN);
  res->node.resType = node->node.resType;
  if (colDataIsNull_s(output.columnData, 0)) {
    res->isNull = true;
    res->node.resType = node->node.resType;
  } else {
    int32_t type = output.columnData->info.type;
    if (IS_VAR_DATA_TYPE(type) || type == TSDB_DATA_TYPE_DECIMAL) {  // todo refactor
      res->datum.p = output.columnData->pData;
      output.columnData->pData = NULL;
    } else {
      ctx->code = nodesSetValueNodeValue(res, output.columnData->pData);
      if (ctx->code) {
        sclFreeParam(&output);
        return DEAL_RES_ERROR;
      }
    }
  }

  // Preserve the source charset so a folded var-data constant keeps probing the
  // JSON tag index with its client encoding instead of falling back to server.
  if (IS_VAR_DATA_TYPE(res->node.resType.type)) {
    res->charsetCxt = node->charsetCxt;
  }

  nodesDestroyNode(*pNode);
  *pNode = (SNode *)res;

  sclFreeParam(&output);
  return DEAL_RES_CONTINUE;
}

EDealRes sclRewriteCaseWhen(SNode **pNode, SScalarCtx *ctx) {
  SCaseWhenNode *node = (SCaseWhenNode *)*pNode;

  ctx->code = sclConvertCaseWhenValueNodeTs(node);
  if (ctx->code) {
    return DEAL_RES_ERROR;
  }

  if ((!SCL_IS_CONST_NODE(node->pCase)) || (!SCL_IS_CONST_NODE(node->pElse))) {
    return DEAL_RES_CONTINUE;
  }

  SNode *tnode = NULL;
  FOREACH(tnode, node->pWhenThenList) {
    SWhenThenNode *pWhenThen = (SWhenThenNode *)tnode;
    if (!SCL_IS_CONST_NODE(pWhenThen->pWhen) || !SCL_IS_CONST_NODE(pWhenThen->pThen)) {
      return DEAL_RES_CONTINUE;
    }
  }

  bool fromBinaryLiteral = nodesExprHasBinaryLiteral(*pNode);
  SScalarParam output = {0};
  ctx->code = sclExecCaseWhen(node, ctx, &output);
  if (ctx->code) {
    sclFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  SValueNode *res = NULL;
  ctx->code = nodesMakeNode(QUERY_NODE_VALUE, (SNode **)&res);
  if (NULL == res) {
    sclError("make value node failed");
    sclFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  res->translate = true;
  if (fromBinaryLiteral) res->flag |= VALUE_FLAG_BINARY_LITERAL_RESULT;

  tstrncpy(res->node.aliasName, node->node.aliasName, TSDB_COL_NAME_LEN);
  res->node.resType = node->node.resType;
  if (colDataIsNull_s(output.columnData, 0)) {
    res->isNull = true;
    res->node.resType = node->node.resType;
  } else {
    int32_t type = output.columnData->info.type;
    if (type == TSDB_DATA_TYPE_DECIMAL) {
      res->datum.p = output.columnData->pData;
      output.columnData->pData = NULL;
    } else if (IS_VAR_DATA_TYPE(type)) {
      if (IS_STR_DATA_BLOB(type)) {
        res->datum.p = taosMemoryCalloc(blobDataTLen(output.columnData->pData) + 1,
                                        sizeof(char));  // add \0 to the end for print json value
        if (NULL == res->datum.p) {
          sclError("calloc %d failed", (int)(varDataTLen(output.columnData->pData) + 1));
          sclFreeParam(&output);
          nodesDestroyNode((SNode *)res);
          ctx->code = terrno;
          return DEAL_RES_ERROR;
        }
        (void)memcpy(res->datum.p, output.columnData->pData, blobDataTLen(output.columnData->pData));
      } else {
        res->datum.p = taosMemoryCalloc(varDataTLen(output.columnData->pData) + 1,
                                        sizeof(char));  // add \0 to the end for print json value
        if (NULL == res->datum.p) {
          sclError("calloc %d failed", (int)(varDataTLen(output.columnData->pData) + 1));
          sclFreeParam(&output);
          nodesDestroyNode((SNode *)res);
          ctx->code = terrno;
          return DEAL_RES_ERROR;
        }
        (void)memcpy(res->datum.p, output.columnData->pData, varDataTLen(output.columnData->pData));
      }
    } else {
      ctx->code = nodesSetValueNodeValue(res, output.columnData->pData);
      if (ctx->code) {
        sclFreeParam(&output);
        nodesDestroyNode((SNode *)res);
        return DEAL_RES_ERROR;
      }
    }
  }

  // Preserve the source charset so a folded var-data constant keeps probing the
  // JSON tag index with its client encoding instead of falling back to server.
  if (IS_VAR_DATA_TYPE(res->node.resType.type)) {
    res->charsetCxt = node->charsetCxt;
  }

  nodesDestroyNode(*pNode);
  *pNode = (SNode *)res;

  sclFreeParam(&output);
  return DEAL_RES_CONTINUE;
}

EDealRes sclRewriteRemoteValue(SNode **pNode, SScalarCtx *ctx) {
  SRemoteValueNode *node = (SRemoteValueNode *)*pNode;

  if (NULL == ctx->pSubJobCtx) {
    sclError("no subJob ctx for subQIdx %d", node->subQIdx);
    return DEAL_RES_ERROR;
  }
  if (NULL == ctx->fetchFp) {
    sclError("no fetchFp for subQIdx %d", node->subQIdx);
    ctx->code = TSDB_CODE_QRY_SUBQ_NOT_FOUND;
    return DEAL_RES_ERROR;
  }
  
  ctx->code = (*ctx->fetchFp)(ctx->pSubJobCtx, node->subQIdx, *pNode);
  if (ctx->code) {
    return DEAL_RES_ERROR;
  }

  return DEAL_RES_CONTINUE;
}

EDealRes sclConstantsRewriter(SNode **pNode, void *pContext) {
  SScalarCtx *ctx = (SScalarCtx *)pContext;

  switch (nodeType(*pNode)) {
    case QUERY_NODE_OPERATOR:
      return sclRewriteOperator(pNode, ctx);
    case QUERY_NODE_FUNCTION:
      return sclRewriteFunction(pNode, ctx);
    case QUERY_NODE_LOGIC_CONDITION:
      return sclRewriteLogic(pNode, ctx);
    case QUERY_NODE_CASE_WHEN:
      return sclRewriteCaseWhen(pNode, ctx);
    case QUERY_NODE_REMOTE_VALUE:
      if (ctx->remoteIncluded) {
        return sclRewriteRemoteValue(pNode, ctx);
      }
      //FALL THROUGH
    default:
      break;
  }

  return DEAL_RES_CONTINUE;
}

EDealRes sclWalkFunction(SNode *pNode, SScalarCtx *ctx) {
  SFunctionNode *node = (SFunctionNode *)pNode;
  SScalarParam   output = {0};

  ctx->code = sclExecFunction(node, ctx, &output);
  if (ctx->code) {
    sclFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  if (taosHashPut(ctx->pRes, &pNode, POINTER_BYTES, &output, sizeof(output))) {
    ctx->code = terrno;
    sclFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  return DEAL_RES_CONTINUE;
}

EDealRes sclWalkLogic(SNode *pNode, SScalarCtx *ctx) {
  SLogicConditionNode *node = (SLogicConditionNode *)pNode;
  SScalarParam         output = {0};

  ctx->code = sclExecLogic(node, ctx, &output);
  if (ctx->code) {
    sclFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  if (taosHashPut(ctx->pRes, &pNode, POINTER_BYTES, &output, sizeof(output))) {
    ctx->code = terrno;
    sclFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  return DEAL_RES_CONTINUE;
}

EDealRes sclWalkOperator(SNode *pNode, SScalarCtx *ctx) {
  SOperatorNode *node = (SOperatorNode *)pNode;
  SScalarParam   output = {0};

  ctx->code = sclExecOperator(node, ctx, &output);
  if (ctx->code) {
    sclFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  if (taosHashPut(ctx->pRes, &pNode, POINTER_BYTES, &output, sizeof(output))) {
    ctx->code = terrno;
    sclFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  return DEAL_RES_CONTINUE;
}

EDealRes sclWalkTarget(SNode *pNode, SScalarCtx *ctx) {
  STargetNode *target = (STargetNode *)pNode;

  if (target->dataBlockId >= taosArrayGetSize(ctx->pBlockList)) {
    sclError("target tupleId is too big, tupleId:%" PRId64 ", dataBlockNum:%d", target->dataBlockId,
             (int32_t)taosArrayGetSize(ctx->pBlockList));
    ctx->code = TSDB_CODE_QRY_INVALID_INPUT;
    return DEAL_RES_ERROR;
  }

  int32_t index = -1;
  for (int32_t i = 0; i < taosArrayGetSize(ctx->pBlockList); ++i) {
    SSDataBlock *pb = taosArrayGetP(ctx->pBlockList, i);
    if (NULL == pb) {
      ctx->code = TSDB_CODE_OUT_OF_RANGE;
      return DEAL_RES_ERROR;
    }
    if (pb->info.id.blockId == target->dataBlockId) {
      index = i;
      break;
    }
  }

  if (index == -1) {
    sclError("column tupleId is too big, tupleId:%" PRId64 ", dataBlockNum:%d", target->dataBlockId,
             (int32_t)taosArrayGetSize(ctx->pBlockList));
    ctx->code = TSDB_CODE_QRY_INVALID_INPUT;
    return DEAL_RES_ERROR;
  }

  SSDataBlock *block = *(SSDataBlock **)taosArrayGet(ctx->pBlockList, index);

  if (target->slotId >= taosArrayGetSize(block->pDataBlock)) {
    sclError("target slot does not exist, dataBlockId:%" PRId64 ", slotId:%d, dataBlockNum:%d", target->dataBlockId, target->slotId,
             (int32_t)taosArrayGetSize(block->pDataBlock));
    ctx->code = TSDB_CODE_QRY_INVALID_INPUT;
    return DEAL_RES_ERROR;
  }

  // if block->pDataBlock is not enough, there are problems if target->slotId bigger than the size of block->pDataBlock,
  SColumnInfoData *col = taosArrayGet(block->pDataBlock, target->slotId);

  SScalarParam *res = (SScalarParam *)taosHashGet(ctx->pRes, (void *)&target->pExpr, POINTER_BYTES);
  if (NULL == res) {
    sclError("no valid res in hash, node:%p, type:%d", target->pExpr, nodeType(target->pExpr));
    ctx->code = TSDB_CODE_APP_ERROR;
    return DEAL_RES_ERROR;
  }

  ctx->code = colDataAssign(col, res->columnData, res->numOfRows, NULL);
  if (ctx->code) {
    return DEAL_RES_ERROR;
  }
  block->info.rows = res->numOfRows;

  sclFreeParam(res);
  ctx->code = taosHashRemove(ctx->pRes, (void *)&target->pExpr, POINTER_BYTES);
  if (TSDB_CODE_SUCCESS != ctx->code) {
    return DEAL_RES_ERROR;
  }
  return DEAL_RES_CONTINUE;
}

EDealRes sclWalkCaseWhen(SNode *pNode, SScalarCtx *ctx) {
  SCaseWhenNode *node = (SCaseWhenNode *)pNode;
  SScalarParam   output = {0};

  ctx->code = sclExecCaseWhen(node, ctx, &output);
  if (ctx->code) {
    return DEAL_RES_ERROR;
  }

  if (taosHashPut(ctx->pRes, &pNode, POINTER_BYTES, &output, sizeof(output))) {
    ctx->code = terrno;
    return DEAL_RES_ERROR;
  }

  return DEAL_RES_CONTINUE;
}

int32_t sclExecRemoteValue(SRemoteValueNode *node, SScalarCtx *ctx, SScalarParam* pOutput) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t       rowNum = 0;
  
  if (NULL == ctx->pSubJobCtx) {
    sclError("no subJob ctx for subQIdx %d", node->subQIdx);
    return TSDB_CODE_QRY_SUBQ_NOT_FOUND;
  }
  if (NULL == ctx->fetchFp) {
    sclError("no fetchFp for subQIdx %d", node->subQIdx);
    return TSDB_CODE_QRY_SUBQ_NOT_FOUND;
  }
  
  SCL_ERR_RET((*ctx->fetchFp)(ctx->pSubJobCtx, node->subQIdx, (SNode*)node));
  
  SCL_ERR_JRET(sclInitParam((SNode*)node, pOutput, ctx, &rowNum));

_return:

  return code;
}

EDealRes sclWalkRemoteValue(SNode *pNode, SScalarCtx *ctx) {
  SRemoteValueNode *node = (SRemoteValueNode *)pNode;
  SScalarParam   output = {0};

  ctx->code = sclExecRemoteValue(node, ctx, &output);
  if (ctx->code) {
    return DEAL_RES_ERROR;
  }

  if (taosHashPut(ctx->pRes, &pNode, POINTER_BYTES, &output, sizeof(output))) {
    ctx->code = terrno;
    sclFreeParam(&output);
    return DEAL_RES_ERROR;
  }

  return DEAL_RES_CONTINUE;
}

static void sclFreeCorrelationParamValue(void *pElement) {
  SCorrelationParamValue *pValue = pElement;
  taosMemoryFree(pValue->pData);
}

static const SCorrelationParamValue *sclFindInheritedParam(const SArray *pParams, int32_t paramId) {
  if (NULL == pParams) {
    return NULL;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pParams); ++i) {
    const SCorrelationParamValue *pValue = taosArrayGet(pParams, i);
    if (NULL != pValue && pValue->paramId == paramId) {
      return pValue;
    }
  }
  return NULL;
}

static int32_t sclCorrelationParamFromBlock(const SCorrelationParamBindingNode *pBinding, const SScalarCtx *pCtx,
                                            int32_t row, SCorrelationParamValue *pValue) {
  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          lino = 0;
  SSDataBlock*     pBlock = NULL;
  SColumnInfoData* pColumn = NULL;
  QUERY_CHECK_NULL(pCtx->pBlockList, code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);

  for (int32_t i = 0; i < taosArrayGetSize(pCtx->pBlockList); ++i) {
    SSDataBlock *pCandidate = taosArrayGetP(pCtx->pBlockList, i);
    QUERY_CHECK_NULL(pCandidate, code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
    if (pCandidate->info.id.blockId == pBinding->sourceBlockId) {
      pBlock = pCandidate;
      break;
    }
  }
  QUERY_CHECK_NULL(pBlock, code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  QUERY_CHECK_CONDITION(pBinding->sourceSlotId >= 0 &&
                            pBinding->sourceSlotId < taosArrayGetSize(pBlock->pDataBlock),
                        code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  pColumn = taosArrayGet(pBlock->pDataBlock, pBinding->sourceSlotId);
  QUERY_CHECK_NULL(pColumn, code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  QUERY_CHECK_CONDITION(pColumn->info.type == pBinding->dataType.type &&
                            (IS_VAR_DATA_TYPE(pColumn->info.type) ||
                             pColumn->info.bytes == pBinding->dataType.bytes) &&
                            pColumn->info.precision == pBinding->dataType.precision &&
                            pColumn->info.scale == pBinding->dataType.scale && row >= 0 && row < pBlock->info.rows,
                        code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);

  pValue->isNull = colDataIsNull(pColumn, pBlock->info.rows, row, NULL);
  if (!pValue->isNull) {
    const void *pData = colDataGetData(pColumn, row);
    QUERY_CHECK_NULL(pData, code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
    pValue->length = IS_STR_DATA_BLOB(pColumn->info.type)
                         ? blobDataTLen(pData)
                         : (IS_VAR_DATA_TYPE(pColumn->info.type) ? varDataTLen(pData) : pBinding->dataType.bytes);
    QUERY_CHECK_CONDITION(pValue->length > 0 && pValue->length <= pBinding->dataType.bytes, code, lino, _return,
                          TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
    pValue->pData = taosMemoryMalloc(pValue->length);
    QUERY_CHECK_NULL(pValue->pData, code, lino, _return, terrno);
    (void)memcpy(pValue->pData, pData, pValue->length);
  }

_return:
  if (TSDB_CODE_SUCCESS != code) {
    sclError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t sclBuildCorrelationParams(const SCorrelatedSubqueryNode *pNode, const SScalarCtx *pCtx,
                                         int32_t row, SArray **ppParams) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SArray *pParams = NULL;
  QUERY_CHECK_NULL(ppParams, code, lino, _return, TSDB_CODE_INVALID_PARA);
  *ppParams = NULL;
  pParams = taosArrayInit(TMAX(1, LIST_LENGTH(pNode->pParamBindings)), sizeof(SCorrelationParamValue));
  QUERY_CHECK_NULL(pParams, code, lino, _return, terrno);

  SNode *pBindingNode = NULL;
  FOREACH(pBindingNode, pNode->pParamBindings) {
    QUERY_CHECK_CONDITION(QUERY_NODE_CORRELATION_PARAM_BINDING == nodeType(pBindingNode), code, lino, _return,
                          TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
    const SCorrelationParamBindingNode *pBinding = (const SCorrelationParamBindingNode *)pBindingNode;
    SCorrelationParamValue value = {.paramId = pBinding->paramId, .dataType = pBinding->dataType};
    if (CORRELATION_SOURCE_INHERITED == pBinding->sourceKind) {
      const SArray *pInheritedParams = pCtx->pCorrelation->pInheritedParams;
      if (NULL == pInheritedParams && NULL != pCtx->pCorrelation->pOps->getInheritedParams) {
        pInheritedParams = pCtx->pCorrelation->pOps->getInheritedParams(pCtx->pCorrelation->pSession);
      }
      const SCorrelationParamValue *pInherited =
          sclFindInheritedParam(pInheritedParams, pBinding->inheritedParamId);
      QUERY_CHECK_NULL(pInherited, code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
      QUERY_CHECK_CONDITION(pInherited->dataType.type == value.dataType.type &&
                                pInherited->dataType.bytes == value.dataType.bytes &&
                                pInherited->dataType.precision == value.dataType.precision &&
                                pInherited->dataType.scale == value.dataType.scale,
                            code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
      value.isNull = pInherited->isNull;
      value.length = pInherited->length;
      QUERY_CHECK_CONDITION(value.length >= 0 && value.length <= value.dataType.bytes &&
                                (!value.isNull || (0 == value.length && NULL == pInherited->pData)),
                            code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
      if (!value.isNull) {
        QUERY_CHECK_CONDITION(value.length > 0 && NULL != pInherited->pData, code, lino, _return,
                              TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
        value.pData = taosMemoryMalloc(value.length);
        QUERY_CHECK_NULL(value.pData, code, lino, _return, terrno);
        (void)memcpy(value.pData, pInherited->pData, value.length);
      }
    } else if (CORRELATION_SOURCE_BLOCK == pBinding->sourceKind) {
      int32_t sourceRow = row;
      const SCorrelationEvalContext *pCorrelation = pCtx->pCorrelation;
      if (pCorrelation->hasJoinRows) {
        if (pBinding->sourceBlockId == pCorrelation->leftBlockId) {
          sourceRow = pCorrelation->leftRow;
        } else if (pBinding->sourceBlockId == pCorrelation->rightBlockId) {
          sourceRow = pCorrelation->rightRow;
        } else {
          code = TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
          lino = __LINE__;
          goto _return;
        }
      }
      code = sclCorrelationParamFromBlock(pBinding, pCtx, sourceRow, &value);
      if (TSDB_CODE_SUCCESS != code) {
        taosMemoryFree(value.pData);
        goto _return;
      }
    } else {
      code = TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
      lino = __LINE__;
      goto _return;
    }
    if (NULL == taosArrayPush(pParams, &value)) {
      taosMemoryFree(value.pData);
      code = terrno;
      lino = __LINE__;
      goto _return;
    }
  }

  *ppParams = pParams;
  pParams = NULL;

_return:
  taosArrayDestroyEx(pParams, sclFreeCorrelationParamValue);
  if (TSDB_CODE_SUCCESS != code) {
    sclError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int64_t sclCorrelationVectorBytes(const SScalarParam *pOutput) {
  const SColumnInfoData *pColumn = pOutput->columnData;
  if (NULL == pColumn) {
    return 0;
  }
  int64_t bytes = sizeof(*pColumn);
  if (IS_VAR_DATA_TYPE(pColumn->info.type)) {
    bytes += (int64_t)pOutput->numOfRows * sizeof(int32_t);
    bytes += pColumn->varmeta.allocLen;
  } else {
    bytes += BitmapLen(pOutput->numOfRows);
    bytes += (int64_t)pOutput->numOfRows * pColumn->info.bytes;
  }
  return bytes;
}

static int32_t sclChargeCorrelationVector(SScalarCtx *pCtx, const SScalarParam *pOutput,
                                          int64_t *pChargedBytes) {
  int32_t                        code = TSDB_CODE_SUCCESS;
  int32_t                        lino = 0;
  const SCorrelationEvalContext *pCorrelation = pCtx->pCorrelation;
  QUERY_CHECK_NULL(pCorrelation->pOps->reserveResultMemory, code, lino, _return,
                   TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  QUERY_CHECK_NULL(pCorrelation->pOps->releaseResultMemory, code, lino, _return,
                   TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  int64_t bytes = sclCorrelationVectorBytes(pOutput);
  QUERY_CHECK_CONDITION(bytes >= 0 && bytes <= INT64_MAX - pCtx->correlationChargedBytes, code, lino, _return,
                        TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  if (bytes > *pChargedBytes) {
    code = pCorrelation->pOps->reserveResultMemory(pCorrelation->pSession, bytes - *pChargedBytes);
    QUERY_CHECK_CODE(code, lino, _return);
  } else if (bytes < *pChargedBytes) {
    pCorrelation->pOps->releaseResultMemory(pCorrelation->pSession, *pChargedBytes - bytes);
  }
  pCtx->correlationChargedBytes += bytes - *pChargedBytes;
  *pChargedBytes = bytes;

_return:
  if (TSDB_CODE_SUCCESS != code) {
    sclError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t sclExecCorrelatedSubquery(const SCorrelatedSubqueryNode *pNode, SScalarCtx *pCtx,
                                         SScalarParam *pOutput) {
  int32_t                        code = TSDB_CODE_SUCCESS;
  int32_t                        lino = 0;
  SArray*                        pParams = NULL;
  SValueNode*                    pResult = NULL;
  const SCorrelationEvalContext *pCorrelation = pCtx->pCorrelation;
  int64_t                        chargedBytes = 0;

  QUERY_CHECK_NULL(pCorrelation, code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  QUERY_CHECK_NULL(pCorrelation->pSession, code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  QUERY_CHECK_NULL(pCorrelation->pOps, code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  QUERY_CHECK_NULL(pCorrelation->pOps->invokeScalar, code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);

  SDataType resultType = pNode->node.resType;
  code = sclCreateColumnInfoData(&resultType, pCtx->correlationRows, pOutput);
  QUERY_CHECK_CODE(code, lino, _return);
  if (pOutput->numOfRows > 0) {
    colDataSetNNULL(pOutput->columnData, 0, pOutput->numOfRows);
  }
  code = sclChargeCorrelationVector(pCtx, pOutput, &chargedBytes);
  QUERY_CHECK_CODE(code, lino, _return);

  for (int32_t row = pCtx->correlationStart; row <= pCtx->correlationEnd; ++row) {
    bool        called = false;
    int64_t     elapsedUs = 0;
    code = sclBuildCorrelationParams(pNode, pCtx, row, &pParams);
    QUERY_CHECK_CODE(code, lino, _return);
    SCorrelationScalarRequest request = {.templateId = pNode->templateId,
                                         .pParams = pParams,
                                         .pSubquerySources = pCorrelation->pSubquerySources};
    if (NULL != pCorrelation->pWait) {
      request.wait = *pCorrelation->pWait;
    }
    int64_t startUs = taosGetTimestampUs();
    called = true;
    code = pCorrelation->pOps->invokeScalar(pCorrelation->pSession, &request, &pResult);
    QUERY_CHECK_CODE(code, lino, _return);
    elapsedUs = taosGetTimestampUs() - startUs;
    if (NULL != pCorrelation->recordStats) {
      code = pCorrelation->recordStats(pCorrelation->pStatsContext, pNode->templateId, called, elapsedUs);
      QUERY_CHECK_CODE(code, lino, _return);
    }
    taosArrayDestroyEx(pParams, sclFreeCorrelationParamValue);
    if (NULL == pResult || pResult->node.resType.type != pNode->node.resType.type ||
        pResult->node.resType.bytes != pNode->node.resType.bytes ||
        pResult->node.resType.precision != pNode->node.resType.precision ||
        pResult->node.resType.scale != pNode->node.resType.scale) {
      code = TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
    } else {
      code = colDataSetVal(pOutput->columnData, row, nodesGetValueFromNode(pResult), pResult->isNull);
    }
    QUERY_CHECK_CODE(code, lino, _return);
    nodesDestroyNode((SNode*)pResult);
    code = sclChargeCorrelationVector(pCtx, pOutput, &chargedBytes);
    QUERY_CHECK_CODE(code, lino, _return);

    pParams = NULL;
    pResult = NULL;
  }

_return:
  if (TSDB_CODE_SUCCESS != code) {
    if (pParams) {
      taosArrayDestroyEx(pParams, sclFreeCorrelationParamValue);
    }
    if (pResult) {
      nodesDestroyNode((SNode*)pResult);
    }
    sclFreeParam(pOutput);
    sclError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static EDealRes sclWalkCorrelatedSubquery(SNode *pNode, SScalarCtx *pCtx) {
  int32_t      code = TSDB_CODE_SUCCESS;
  int32_t      lino = 0;
  SScalarParam output = {0};

  code = sclExecCorrelatedSubquery((const SCorrelatedSubqueryNode *)pNode, pCtx, &output);
  QUERY_CHECK_CODE(code, lino, _return);
  code = taosHashPut(pCtx->pRes, &pNode, POINTER_BYTES, &output, sizeof(output));
  QUERY_CHECK_CODE(code, lino, _return);

  return DEAL_RES_CONTINUE;

_return:
  pCtx->code = code;
  sclFreeParam(&output);
  sclError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  return DEAL_RES_ERROR;
}

EDealRes sclCalcWalker(SNode *pNode, void *pContext) {
  if (QUERY_NODE_VALUE == nodeType(pNode) || QUERY_NODE_NODE_LIST == nodeType(pNode) ||
      QUERY_NODE_COLUMN == nodeType(pNode) || QUERY_NODE_LEFT_VALUE == nodeType(pNode) ||
      QUERY_NODE_CORRELATION_PARAM_BINDING == nodeType(pNode) ||
      QUERY_NODE_WHEN_THEN == nodeType(pNode) || QUERY_NODE_REMOTE_VALUE_LIST == nodeType(pNode) ||
      QUERY_NODE_REMOTE_ROW == nodeType(pNode) || QUERY_NODE_REMOTE_ZERO_ROWS == nodeType(pNode) ||
      QUERY_NODE_REMOTE_TABLE == nodeType(pNode)) {
    return DEAL_RES_CONTINUE;
  }

  SScalarCtx *ctx = (SScalarCtx *)pContext;
  switch (nodeType(pNode)) {
    case QUERY_NODE_OPERATOR:
      return sclWalkOperator(pNode, ctx);
    case QUERY_NODE_FUNCTION:
      return sclWalkFunction(pNode, ctx);
    case QUERY_NODE_LOGIC_CONDITION:
      return sclWalkLogic(pNode, ctx);
    case QUERY_NODE_TARGET:
      return sclWalkTarget(pNode, ctx);
    case QUERY_NODE_CASE_WHEN:
      return sclWalkCaseWhen(pNode, ctx);
    case QUERY_NODE_REMOTE_VALUE:
      return sclWalkRemoteValue(pNode, ctx);
    case QUERY_NODE_CORRELATED_SUBQUERY:
      return sclWalkCorrelatedSubquery(pNode, ctx);
    default:
      break;
  }

  sclError("invalid node type for scalar calculating, type:%d", nodeType(pNode));
  ctx->code = TSDB_CODE_QRY_INVALID_INPUT;
  return DEAL_RES_ERROR;
}

int32_t sclCalcConstants(SNode *pNode, bool dual, bool remoteIncluded, bool nullResExpected, SNode **pRes, SScalarExtraInfo* pExtra) {
  if (NULL == pNode) {
    SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  if (nodesExprHasCorrelation(pNode)) {
    *pRes = pNode;
    return TSDB_CODE_SUCCESS;
  }

  int32_t    code = 0;
  SScalarCtx ctx = {0};
  ctx.dual = dual;
  ctx.remoteIncluded = remoteIncluded;
  ctx.nullResExpected = nullResExpected;
  ctx.pRes = taosHashInit(SCL_DEFAULT_OP_NUM, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (NULL == ctx.pRes) {
    sclError("taosHashInit failed, num:%d", SCL_DEFAULT_OP_NUM);
    SCL_ERR_RET(terrno);
  }

  if (NULL != pExtra) {
    ctx.stream.pStreamRuntimeFuncInfo = pExtra->pStreamInfo;
    ctx.stream.streamTsRange = pExtra->pStreamRange;
    ctx.pSubJobCtx = pExtra->pSubJobCtx;
    ctx.isStream = pExtra->isStream;
    ctx.fetchFp = pExtra->fp;
    ctx.streamGen = pExtra->streamGen;
  }
  
  nodesRewriteExprPostOrder(&pNode, sclConstantsRewriter, (void *)&ctx);
  SCL_ERR_JRET(ctx.code);
  *pRes = pNode;

_return:

  sclFreeRes(ctx.pRes);
  return code;
}

// MySQL promotes arithmetic over integer operands to a 64-bit integer and keeps
// the signedness: for `+`, `-` and `*` the result is unsigned when either operand
// is unsigned, while `%` follows the dividend so that a negative dividend keeps a
// signed result. BOOL counts as an integer operand there. Integer division is the
// exception and is left on the existing DOUBLE path.
static bool sclIsIntegerArithType(int32_t type) {
  return IS_INTEGER_TYPE(type) || (TSDB_DATA_TYPE_BOOL == type);
}

static void sclSetIntegerArithResType(SOperatorNode *pOp, const SDataType *pLeft, const SDataType *pRight) {
  bool isUnsigned = (pRight != NULL) && (IS_UNSIGNED_NUMERIC_TYPE(pRight->type));
  if (OP_TYPE_REM == pOp->opType) {
    // The remainder takes the sign of the dividend, so only the left operand
    // decides the signedness. `-5 % 3` stays signed even when 3 is unsigned.
    isUnsigned = IS_UNSIGNED_NUMERIC_TYPE(pLeft->type);
  } else if (IS_UNSIGNED_NUMERIC_TYPE(pLeft->type)) {
    isUnsigned = true;
  }
  pOp->node.resType.type = isUnsigned ? TSDB_DATA_TYPE_UBIGINT : TSDB_DATA_TYPE_BIGINT;
  pOp->node.resType.bytes = tDataTypes[pOp->node.resType.type].bytes;
}

static int32_t sclGetMinusOperatorResType(SOperatorNode *pOp) {
  const SDataType *pDt = &((SExprNode *)(pOp->pLeft))->resType;
  if (!IS_MATHABLE_TYPE(pDt->type)) {
    return TSDB_CODE_TSC_INVALID_OPERATION;
  }

  if (IS_DECIMAL_TYPE(pDt->type)) {
    pOp->node.resType = *pDt;
  } else if (sclIsIntegerArithType(pDt->type)) {
    // MySQL negates an integer as a signed 64-bit value, so negating an unsigned
    // operand also yields a signed result.
    pOp->node.resType.type = TSDB_DATA_TYPE_BIGINT;
    pOp->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
  } else {
    pOp->node.resType.type = TSDB_DATA_TYPE_DOUBLE;
    pOp->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_DOUBLE].bytes;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t sclGetMathOperatorResType(SOperatorNode *pOp) {
  if (pOp == NULL || pOp->pLeft == NULL || pOp->pRight == NULL) {
    return TSDB_CODE_TSC_INVALID_OPERATION;
  }

  SDataType ldt = ((SExprNode *)(pOp->pLeft))->resType;
  SDataType rdt = ((SExprNode *)(pOp->pRight))->resType;
  bool      hasDecimalType = IS_DECIMAL_TYPE(ldt.type) || IS_DECIMAL_TYPE(rdt.type);

  if ((TSDB_DATA_TYPE_TIMESTAMP == ldt.type && TSDB_DATA_TYPE_TIMESTAMP == rdt.type) ||
      TSDB_DATA_TYPE_VARBINARY == ldt.type || TSDB_DATA_TYPE_VARBINARY == rdt.type ||
      (TSDB_DATA_TYPE_TIMESTAMP == ldt.type && (IS_VAR_DATA_TYPE(rdt.type))) ||
      (TSDB_DATA_TYPE_TIMESTAMP == rdt.type && (IS_VAR_DATA_TYPE(ldt.type)))) {
    return TSDB_CODE_TSC_INVALID_OPERATION;
  }

  if (pOp->opType == OP_TYPE_INT_DIV) {
    pOp->node.resType.type = TSDB_DATA_TYPE_BIGINT;
    pOp->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
  } else if (checkOperatorRestypeIsTimestamp(pOp->opType, ldt.type, rdt.type)) {
    pOp->node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
    pOp->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_TIMESTAMP].bytes;
    pOp->node.resType.precision = sclGetOpValueNodeTsPrecision(pOp->pLeft, pOp->pRight);
  } else {
    if (hasDecimalType) {
      return decimalGetRetType(&ldt, &rdt, pOp->opType, &pOp->node.resType);
    } else if (OP_TYPE_DIV != pOp->opType && sclIsIntegerArithType(ldt.type) && sclIsIntegerArithType(rdt.type)) {
      // Integer arithmetic keeps 64-bit precision instead of rounding through
      // DOUBLE; anything involving a float, a character type or NULL keeps the
      // existing DOUBLE result.
      sclSetIntegerArithResType(pOp, &ldt, &rdt);
    } else {
      pOp->node.resType.type = TSDB_DATA_TYPE_DOUBLE;
      pOp->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_DOUBLE].bytes;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t scalarGetCompOperatorResultType(SOperatorNode *pOp) {
  if (pOp == NULL || pOp->pLeft == NULL) {
    return TSDB_CODE_TSC_INVALID_OPERATION;
  }

  SDataType ldt = ((SExprNode *)(pOp->pLeft))->resType;

  if (OP_TYPE_IN == pOp->opType || OP_TYPE_NOT_IN == pOp->opType) {
    if (pOp->pRight == NULL) {
      return TSDB_CODE_TSC_INVALID_OPERATION;
    }
    //((SExprNode *)(pOp->pRight))->resType = ldt;
  } else if (nodesIsRegularOp(pOp)) {
    if (pOp->pRight == NULL) {
      return TSDB_CODE_TSC_INVALID_OPERATION;
    }
    SDataType rdt = ((SExprNode *)(pOp->pRight))->resType;
    if (ldt.type == TSDB_DATA_TYPE_VARBINARY || !IS_VAR_DATA_TYPE(ldt.type) ||
        QUERY_NODE_VALUE != nodeType(pOp->pRight) ||
        (!IS_STR_DATA_TYPE(rdt.type) && rdt.type != TSDB_DATA_TYPE_BLOB && rdt.type != TSDB_DATA_TYPE_NULL)) {
      return TSDB_CODE_TSC_INVALID_OPERATION;
    }
    SValueNode *node = (SValueNode *)(pOp->pRight);
    if (!node->placeholderNo && nodesIsMatchRegularOp(pOp)) {
      bool validate = node->literal != NULL;
#ifndef WINDOWS
      // A parsing client need not have the execution server's locale installed.
      // Validate non-ASCII patterns authoritatively in the execution pool.
      if (validate) {
        const unsigned char *pattern = (const unsigned char *)node->literal;
        for (; *pattern != '\0'; ++pattern) {
          if (*pattern >= 0x80) {
            validate = false;
            break;
          }
        }
      }
#endif
      if (validate && checkRegexPattern(node->literal, pOp->charsetCxt) != TSDB_CODE_SUCCESS) {
        return TSDB_CODE_PAR_REGULAR_EXPRESSION_ERROR;
      }
    }
  }
  pOp->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pOp->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
  return TSDB_CODE_SUCCESS;
}

static int32_t sclGetJsonOperatorResType(SOperatorNode *pOp) {
  if (pOp == NULL || pOp->pLeft == NULL || pOp->pRight == NULL) {
    return TSDB_CODE_TSC_INVALID_OPERATION;
  }

  SDataType ldt = ((SExprNode *)(pOp->pLeft))->resType;
  SDataType rdt = ((SExprNode *)(pOp->pRight))->resType;

  if (TSDB_DATA_TYPE_JSON != ldt.type) {
    return TSDB_CODE_PAR_INVALID_COL_JSON;
  }
  if (!IS_STR_DATA_TYPE(rdt.type)) {
    return TSDB_CODE_TSC_INVALID_OPERATION;
  }
  if (pOp->opType == OP_TYPE_JSON_GET_VALUE) {
    pOp->node.resType.type = TSDB_DATA_TYPE_JSON;
  } else if (pOp->opType == OP_TYPE_JSON_CONTAINS) {
    pOp->node.resType.type = TSDB_DATA_TYPE_BOOL;
  }
  pOp->node.resType.bytes = tDataTypes[pOp->node.resType.type].bytes;
  return TSDB_CODE_SUCCESS;
}

// Bit operators (&, |, ^, <<, >>, ~) follow MySQL 8.0: operands are evaluated
// either as binary strings (VARBINARY/BLOB) or as unsigned 64-bit integers.
// Numeric evaluation returns BIGINT UNSIGNED; binary evaluation returns a binary
// string of the same length as the operands. DECIMAL is accepted as an exact-value
// operand and converted with rounding, as MySQL does.
#define SCL_IS_BIT_BINARY_TYPE(t) ((t) == TSDB_DATA_TYPE_VARBINARY || IS_STR_DATA_BLOB(t))
#define SCL_IS_BIT_REJECTED_TYPE(t) ((t) == TSDB_DATA_TYPE_GEOMETRY)

// Payload capacity of a binary operand. The declared width includes the operand's
// own length header, which differs between VARBINARY (2 bytes) and BLOB (4 bytes).
static int32_t sclBitBinaryPayloadBytes(const SDataType *pType) {
  int32_t header = IS_STR_DATA_BLOB(pType->type) ? (int32_t)BLOBSTR_HEADER_SIZE : (int32_t)VARSTR_HEADER_SIZE;
  int32_t payload = pType->bytes - header;
  // Keep at least one payload byte so the produced column has a meaningful width.
  return payload > 0 ? payload : 1;
}

static void sclSetBitwiseResType(SOperatorNode *pOp, const SDataType *pLeft, const SDataType *pRight) {
  bool leftBinary = (pLeft != NULL) && SCL_IS_BIT_BINARY_TYPE(pLeft->type);
  bool rightBinary = (pRight != NULL) && SCL_IS_BIT_BINARY_TYPE(pRight->type);
  if (leftBinary || rightBinary) {
    // MySQL returns a binary string whose capacity covers its operands, so a BLOB
    // operand yields a BLOB result. This is required for correctness here as well:
    // BLOB holds up to 16MB while VARBINARY stops at 64KB, and a VARBINARY result
    // would silently truncate a larger BLOB value through its 2-byte length.
    bool isBlob = ((pLeft != NULL) && IS_STR_DATA_BLOB(pLeft->type)) ||
                  ((pRight != NULL) && IS_STR_DATA_BLOB(pRight->type));
    int32_t header = isBlob ? (int32_t)BLOBSTR_HEADER_SIZE : (int32_t)VARSTR_HEADER_SIZE;
    int32_t payload = 0;
    if (leftBinary) {
      payload = sclBitBinaryPayloadBytes(pLeft);
    }
    if (rightBinary) {
      payload = TMAX(payload, sclBitBinaryPayloadBytes(pRight));
    }
    pOp->node.resType.type = isBlob ? TSDB_DATA_TYPE_BLOB : TSDB_DATA_TYPE_VARBINARY;
    pOp->node.resType.bytes = header + payload;
  } else {
    pOp->node.resType.type = TSDB_DATA_TYPE_UBIGINT;
    pOp->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_UBIGINT].bytes;
  }
}

// &, |, ^: both operands must be binary strings or both must be non-binary.
// A NULL operand is compatible with either side and does not change the result
// type selected by the other operand.
static int32_t sclGetBitwiseOperatorResType(SOperatorNode *pOp) {
  if (!pOp->pLeft || !pOp->pRight) {
    return TSDB_CODE_TSC_INVALID_OPERATION;
  }
  const SDataType *pLeft = &((SExprNode *)(pOp->pLeft))->resType;
  const SDataType *pRight = &((SExprNode *)(pOp->pRight))->resType;
  if (SCL_IS_BIT_REJECTED_TYPE(pLeft->type) || SCL_IS_BIT_REJECTED_TYPE(pRight->type)) {
    return TSDB_CODE_TSC_INVALID_OPERATION;
  }
  bool leftNull = (TSDB_DATA_TYPE_NULL == pLeft->type);
  bool rightNull = (TSDB_DATA_TYPE_NULL == pRight->type);
  // A binary string mixed with a non-binary, non-NULL operand has no defined
  // conversion.
  if (!leftNull && !rightNull && SCL_IS_BIT_BINARY_TYPE(pLeft->type) != SCL_IS_BIT_BINARY_TYPE(pRight->type)) {
    return TSDB_CODE_TSC_INVALID_OPERATION;
  }
  sclSetBitwiseResType(pOp, pLeft, pRight);
  return TSDB_CODE_SUCCESS;
}

// <<, >>: the bit argument may be a binary string, the shift count is numeric.
static int32_t sclGetShiftOperatorResType(SOperatorNode *pOp) {
  if (!pOp->pLeft || !pOp->pRight) {
    return TSDB_CODE_TSC_INVALID_OPERATION;
  }
  const SDataType *pLeft = &((SExprNode *)(pOp->pLeft))->resType;
  const SDataType *pRight = &((SExprNode *)(pOp->pRight))->resType;
  if (SCL_IS_BIT_REJECTED_TYPE(pLeft->type) || SCL_IS_BIT_REJECTED_TYPE(pRight->type) ||
      SCL_IS_BIT_BINARY_TYPE(pRight->type)) {
    return TSDB_CODE_TSC_INVALID_OPERATION;
  }
  sclSetBitwiseResType(pOp, pLeft, NULL);
  return TSDB_CODE_SUCCESS;
}

// ~: the operand may be a binary string.
static int32_t sclGetUnaryBitwiseResType(SOperatorNode *pOp) {
  if (!pOp->pLeft) {
    return TSDB_CODE_TSC_INVALID_OPERATION;
  }
  const SDataType *pLeft = &((SExprNode *)(pOp->pLeft))->resType;
  if (SCL_IS_BIT_REJECTED_TYPE(pLeft->type)) {
    return TSDB_CODE_TSC_INVALID_OPERATION;
  }
  sclSetBitwiseResType(pOp, pLeft, NULL);
  return TSDB_CODE_SUCCESS;
}

int32_t scalarConvertOpValueNodeTs(SOperatorNode *node) {
  if (node->pLeft && SCL_IS_VAR_VALUE_NODE(node->pLeft)) {
    if (node->pRight && (TSDB_DATA_TYPE_TIMESTAMP == ((SExprNode *)node->pRight)->resType.type)) {
      SCL_ERR_RET(
          sclConvertToTsValueNode(sclGetOpValueNodeTsPrecision(node->pLeft, node->pRight), (SValueNode *)node->pLeft));
    }
  } else if (node->pRight && SCL_IS_NOTNULL_CONST_NODE(node->pRight)) {
    if (node->pLeft && (TSDB_DATA_TYPE_TIMESTAMP == ((SExprNode *)node->pLeft)->resType.type)) {
      if (SCL_IS_VAR_VALUE_NODE(node->pRight)) {
        SCL_ERR_RET(sclConvertToTsValueNode(sclGetOpValueNodeTsPrecision(node->pLeft, node->pRight),
                                            (SValueNode *)node->pRight));
      } else if (QUERY_NODE_NODE_LIST == node->pRight->type) {
        SNode *pNode;
        FOREACH(pNode, ((SNodeListNode *)node->pRight)->pNodeList) {
          if (SCL_IS_VAR_VALUE_NODE(pNode)) {
            SCL_ERR_RET(sclConvertToTsValueNode(sclGetOpValueNodeTsPrecision(node->pLeft, pNode), (SValueNode *)pNode));
          }
        }
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t scalarCalculateConstants(SNode *pNode, SNode **pRes) { return sclCalcConstants(pNode, false, false, false, pRes, NULL); }

int32_t scalarCalculateConstantsFromDual(SNode *pNode, SNode **pRes) { return sclCalcConstants(pNode, true, false, false, pRes, NULL); }

int32_t scalarCalculateProjectionConstants(SNode *pNode, SNode **pRes) { return sclCalcConstants(pNode, false, false, true, pRes, NULL); }

int32_t scalarCalculateProjectionConstantsFromDual(SNode *pNode, SNode **pRes) { return sclCalcConstants(pNode, true, false, true, pRes, NULL); }

int32_t scalarCalculateRemoteConstants(SNode *pNode, SNode **pRes) { 
  gTaskScalarExtra.pStreamInfo = NULL;
  gTaskScalarExtra.pStreamRange = NULL;
  return sclCalcConstants(pNode, false, true, false, pRes, &gTaskScalarExtra); 
}

int32_t scalarCalculate(SNode *pNode, SArray *pBlockList, SScalarParam *pDst, SScalarExtraInfo* pExtra) {
  return scalarCalculateInRange(pNode, pBlockList, pDst, -1, -1, pExtra);
}

static bool scalarDirectIsFixedNumeric(int32_t type) {
  return type > TSDB_DATA_TYPE_NULL && type < TSDB_DATA_TYPE_MAX && !IS_VAR_DATA_TYPE(type) &&
         type != TSDB_DATA_TYPE_JSON && tDataTypes[type].bytes > 0 && tDataTypes[type].bytes <= 8;
}

static void scalarDirectFillFixed(char *pData, int32_t numRows, const void *pValue, int32_t bytes) {
  if (bytes == 8) {
    uint64_t v = 0;
    memcpy(&v, pValue, 8);
    uint64_t *dst = (uint64_t *)pData;
    for (int32_t i = 0; i < numRows; ++i) {
      dst[i] = v;
    }
  } else if (bytes == 4) {
    uint32_t v = 0;
    memcpy(&v, pValue, 4);
    uint32_t *dst = (uint32_t *)pData;
    for (int32_t i = 0; i < numRows; ++i) {
      dst[i] = v;
    }
  } else if (bytes == 2) {
    uint16_t v = 0;
    memcpy(&v, pValue, 2);
    uint16_t *dst = (uint16_t *)pData;
    for (int32_t i = 0; i < numRows; ++i) {
      dst[i] = v;
    }
  } else if (bytes == 1) {
    memset(pData, *(const uint8_t *)pValue, (size_t)numRows);
  } else {
    for (int32_t i = 0; i < numRows; ++i) {
      memcpy(pData + (size_t)i * bytes, pValue, (size_t)bytes);
    }
  }
}

static bool scalarDirectAnyNull(const char *nullbitmap, int32_t numRows) {
  if (nullbitmap == NULL) {
    return false;
  }
  int32_t n = BitmapLen(numRows);
  for (int32_t i = 0; i < n; ++i) {
    if (nullbitmap[i] != 0) {
      return true;
    }
  }
  return false;
}

static bool scalarDirectBindColumn(SNode *pNode, SSDataBlock *pSrcBlock, int32_t numRows, SScalarParam *pParam,
                                   SColumnInfoData **ppCol) {
  if (nodeType(pNode) != QUERY_NODE_COLUMN) {
    return false;
  }
  SColumnNode *pColNode = (SColumnNode *)pNode;
  if (pColNode->slotId < 0 || pColNode->slotId >= (int32_t)taosArrayGetSize(pSrcBlock->pDataBlock)) {
    return false;
  }
  SColumnInfoData *pCol = taosArrayGet(pSrcBlock->pDataBlock, pColNode->slotId);
  if (pCol == NULL || pCol->pData == NULL || !scalarDirectIsFixedNumeric(pCol->info.type)) {
    return false;
  }
  pParam->columnData = pCol;
  pParam->numOfRows = numRows;
  *ppCol = pCol;
  return true;
}

static bool scalarDirectBindValue(SNode *pNode, SScalarParam *pParam, SColumnInfoData *pValCol, uint8_t *pBuf,
                                  SColumnInfoData **ppCol) {
  if (nodeType(pNode) != QUERY_NODE_VALUE) {
    return false;
  }
  SValueNode *pVal = (SValueNode *)pNode;
  int32_t     type = pVal->node.resType.type;
  if (pVal->isNull || !scalarDirectIsFixedNumeric(type)) {
    return false;
  }
  int32_t bytes = tDataTypes[type].bytes;
  void   *vp = nodesGetValueFromNode(pVal);
  if (vp == NULL) {
    return false;
  }
  memset(pValCol, 0, sizeof(*pValCol));
  pValCol->info.type = pVal->node.resType.type;
  pValCol->info.precision = pVal->node.resType.precision;
  pValCol->info.scale = pVal->node.resType.scale;
  pValCol->info.bytes = bytes;
  memset(pBuf, 0, 16);
  memcpy(pBuf, vp, (size_t)bytes);
  pValCol->pData = (char *)pBuf;
  pValCol->hasNull = false;
  pParam->columnData = pValCol;
  pParam->numOfRows = 1;
  *ppCol = pValCol;
  return true;
}

/*
 * Direct evaluation of CAST(<double column> <op> <numeric constant> AS BIGINT). The generic
 * scalar path builds an intermediate column for the arithmetic node and then runs castFunction,
 * which allocates three buffers per block and dispatches per row. For this shape the operation
 * and the cast are constant across the block, so one loop reads the column, applies the double
 * arithmetic and truncates to int64 exactly as castFunction does.
 */
/*
 * A block column's hasNull flag is a conservative cache: decoded and merged blocks can carry
 * hasNull even when every row of the block is non-NULL. Check the actual bitmap once per block so
 * the direct loops can skip the per-row NULL probe when the block is clean.
 */
static bool scalarDirectColHasNull(const SColumnInfoData *pCol, int32_t numRows) {
  if (!pCol->hasNull) {
    return false;
  }
  if (IS_VAR_DATA_TYPE(pCol->info.type)) {
    return true;
  }
  if (pCol->nullbitmap == NULL) {
    return false;
  }
  const unsigned char *bm = (const unsigned char *)pCol->nullbitmap;
  int32_t              fullBytes = numRows >> 3;
  for (int32_t i = 0; i < fullBytes; ++i) {
    if (bm[i] != 0) {
      return true;
    }
  }
  int32_t rem = numRows & 7;
  if (rem != 0) {
    unsigned char mask = (unsigned char)(0xFFu << (8 - rem));
    if ((bm[fullBytes] & mask) != 0) {
      return true;
    }
  }
  return false;
}

bool scalarDirectCompileCast(SNode *pNode, SScalarDirectCastDesc *pDesc) {
  if (pDesc == NULL) {
    return false;
  }
  memset(pDesc, 0, sizeof(*pDesc));
  if (pNode == NULL || nodeType(pNode) != QUERY_NODE_FUNCTION) {
    return false;
  }
  SFunctionNode *pFunc = (SFunctionNode *)pNode;
  bool isCast = (fmGetFuncTypeFromId(pFunc->funcId) == FUNCTION_TYPE_CAST) ||
                (pFunc->funcType == FUNCTION_TYPE_CAST);
  if (!isCast || pFunc->pParameterList == NULL || LIST_LENGTH(pFunc->pParameterList) < 1 ||
      pFunc->node.resType.type != TSDB_DATA_TYPE_BIGINT ||
      pFunc->node.resType.bytes != tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes) {
    return false;
  }
  SNode *pArg = nodesListGetNode(pFunc->pParameterList, 0);
  if (pArg == NULL || nodeType(pArg) != QUERY_NODE_OPERATOR) {
    return false;
  }
  SOperatorNode *pOp = (SOperatorNode *)pArg;
  if (pOp->node.resType.type != TSDB_DATA_TYPE_DOUBLE ||
      (pOp->opType != OP_TYPE_MULTI && pOp->opType != OP_TYPE_ADD && pOp->opType != OP_TYPE_SUB)) {
    return false;
  }
  ENodeType leftType = nodeType(pOp->pLeft);
  ENodeType rightType = nodeType(pOp->pRight);
  bool      leftCol = (QUERY_NODE_COLUMN == leftType && QUERY_NODE_VALUE == rightType);
  bool      rightCol = (QUERY_NODE_VALUE == leftType && QUERY_NODE_COLUMN == rightType);
  if (!leftCol && !rightCol) {
    return false;
  }
  SNode *pColNode = leftCol ? pOp->pLeft : pOp->pRight;
  SNode *pValNode = leftCol ? pOp->pRight : pOp->pLeft;
  if (nodeType(pColNode) != QUERY_NODE_COLUMN) {
    return false;
  }
  SColumnNode *pColumnNode = (SColumnNode *)pColNode;
  if (pColumnNode->slotId < 0) {
    return false;
  }
  if (pColumnNode->node.resType.type != TSDB_DATA_TYPE_DOUBLE &&
      pColumnNode->node.resType.type != 0) {
    return false;
  }
  SValueNode *pVal = (SValueNode *)pValNode;
  int32_t     valType = pVal->node.resType.type;
  if (pVal->isNull || !scalarDirectIsFixedNumeric(valType) || IS_DECIMAL_TYPE(valType) ||
      IS_STR_DATA_BLOB(valType)) {
    return false;
  }
  void *vp = nodesGetValueFromNode(pVal);
  if (vp == NULL) {
    return false;
  }
  double constVal = 0;
  GET_TYPED_DATA(constVal, double, valType, vp, 0);
  pDesc->valid = true;
  pDesc->srcSlot = pColumnNode->slotId;
  pDesc->srcType = TSDB_DATA_TYPE_DOUBLE;
  pDesc->opType = (int32_t)pOp->opType;
  pDesc->colOnLeft = leftCol;
  pDesc->constVal = constVal;
  return true;
}

static int32_t scalarDirectCastColumn(SNode *pNode, SSDataBlock *pSrcBlock, SColumnInfoData *pDst, int32_t numRows,
                                      bool *pHandled) {
  SScalarDirectCastDesc desc;
  if (!scalarDirectCompileCast(pNode, &desc) ||
      pDst->info.type != TSDB_DATA_TYPE_BIGINT ||
      pDst->info.bytes != tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes ||
      desc.srcSlot >= (int32_t)taosArrayGetSize(pSrcBlock->pDataBlock)) {
    return TSDB_CODE_SUCCESS;
  }
  SColumnInfoData *pCol = taosArrayGet(pSrcBlock->pDataBlock, desc.srcSlot);
  if (pCol == NULL || pCol->pData == NULL || pCol->info.type != TSDB_DATA_TYPE_DOUBLE ||
      pCol->info.bytes != (int32_t)sizeof(double)) {
    return TSDB_CODE_SUCCESS;
  }
  bool          colMayNull = scalarDirectColHasNull(pCol, numRows);
  const double *pData = (const double *)pCol->pData;
  int64_t      *pOut = (int64_t *)pDst->pData;
  bool          colOnLeft = desc.colOnLeft;
  double        constVal = desc.constVal;
  EOperatorType op = (EOperatorType)desc.opType;

  memset(pDst->nullbitmap, 0, BitmapLen(numRows));
  pDst->hasNull = false;

#define SCALAR_DIRECT_CAST_APPLY_OP(lv, rv) \
  ((OP_TYPE_MULTI == op) ? ((lv) * (rv)) : ((OP_TYPE_ADD == op) ? ((lv) + (rv)) : ((lv) - (rv))))

  if (!colMayNull) {
    for (int32_t r = 0; r < numRows; ++r) {
      double cv = pData[r];
      double lv = colOnLeft ? cv : constVal;
      double rv = colOnLeft ? constVal : cv;
      pOut[r] = (int64_t)SCALAR_DIRECT_CAST_APPLY_OP(lv, rv);
    }
  } else {
    for (int32_t r = 0; r < numRows; ++r) {
      if (colDataIsNull_s(pCol, r)) {
        colDataSetNULL(pDst, r);
        continue;
      }
      double cv = pData[r];
      double lv = colOnLeft ? cv : constVal;
      double rv = colOnLeft ? constVal : cv;
      pOut[r] = (int64_t)SCALAR_DIRECT_CAST_APPLY_OP(lv, rv);
    }
  }
#undef SCALAR_DIRECT_CAST_APPLY_OP
  pDst->reassigned = false;
  *pHandled = true;
  return TSDB_CODE_SUCCESS;
}

/* Fast path for the common scalar expressions produced by projection and
 * window pre-calculation: a binary arithmetic operator over columns/constants,
 * or a constant assignment. It writes directly into the output column without
 * building the per-node scalar result table.
 */
int32_t scalarCalculateDirectColumn(SNode *pNode, SSDataBlock *pSrcBlock, SColumnInfoData *pDst, int32_t numRows,
                                    bool *pHandled) {
  if (pHandled == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pHandled = false;
  if (pNode == NULL || pSrcBlock == NULL || pDst == NULL || numRows <= 0 ||
      !scalarDirectIsFixedNumeric(pDst->info.type) || pDst->pData == NULL || pDst->nullbitmap == NULL) {
    return TSDB_CODE_SUCCESS;
  }
  ENodeType rootType = nodeType(pNode);
  if (rootType != QUERY_NODE_OPERATOR && rootType != QUERY_NODE_FUNCTION) {
    return TSDB_CODE_SUCCESS;
  }
  if (nodesExprHasCorrelation(pNode)) {
    return TSDB_CODE_SUCCESS;
  }
  if (rootType == QUERY_NODE_FUNCTION) {
    return scalarDirectCastColumn(pNode, pSrcBlock, pDst, numRows, pHandled);
  }
  SOperatorNode *pOp = (SOperatorNode *)pNode;

  if (OP_TYPE_ASSIGN == pOp->opType) {
    if (nodeType(pOp->pLeft) != QUERY_NODE_LEFT_VALUE || nodeType(pOp->pRight) != QUERY_NODE_VALUE) {
      return TSDB_CODE_SUCCESS;
    }
    SValueNode *pVal = (SValueNode *)pOp->pRight;
    int32_t     type = pVal->node.resType.type;
    if (pVal->isNull || !scalarDirectIsFixedNumeric(type) || pDst->info.type != type ||
        pDst->info.bytes != tDataTypes[type].bytes) {
      return TSDB_CODE_SUCCESS;
    }
    void *vp = nodesGetValueFromNode(pVal);
    if (vp == NULL) {
      return TSDB_CODE_SUCCESS;
    }
    memset(pDst->nullbitmap, 0, BitmapLen(numRows));
    scalarDirectFillFixed(pDst->pData, numRows, vp, pDst->info.bytes);
    pDst->hasNull = false;
    pDst->reassigned = false;
    *pHandled = true;
    return TSDB_CODE_SUCCESS;
  }

  switch (pOp->opType) {
    case OP_TYPE_ADD:
    case OP_TYPE_SUB:
    case OP_TYPE_MULTI:
    case OP_TYPE_DIV:
    case OP_TYPE_INT_DIV:
    case OP_TYPE_REM:
      break;
    default:
      return TSDB_CODE_SUCCESS;
  }

  if (pDst->info.type != pOp->node.resType.type || pDst->info.bytes != tDataTypes[pDst->info.type].bytes) {
    return TSDB_CODE_SUCCESS;
  }
  ENodeType leftType = nodeType(pOp->pLeft);
  ENodeType rightType = nodeType(pOp->pRight);
  bool      leftCol = (QUERY_NODE_COLUMN == leftType);
  bool      rightCol = (QUERY_NODE_COLUMN == rightType);
  bool      leftVal = (QUERY_NODE_VALUE == leftType);
  bool      rightVal = (QUERY_NODE_VALUE == rightType);
  // Constant-only expressions produce one result independent of the input rows; let the generic
  // scalar path broadcast it instead of running a single-row operator over a numRows column.
  if (!((leftCol && (rightCol || rightVal)) || (leftVal && rightCol))) {
    return TSDB_CODE_SUCCESS;
  }

  SScalarParam left = {0};
  SScalarParam right = {0};
  SColumnInfoData valCols[2] = {0};
  uint8_t         valBufs[2][16] = {{0}};
  SColumnInfoData *pLeftCol = NULL;
  SColumnInfoData *pRightCol = NULL;
  bool okLeft = leftCol ? scalarDirectBindColumn(pOp->pLeft, pSrcBlock, numRows, &left, &pLeftCol)
                        : scalarDirectBindValue(pOp->pLeft, &left, &valCols[0], valBufs[0], &pLeftCol);
  if (!okLeft) {
    return TSDB_CODE_SUCCESS;
  }
  bool okRight = rightCol ? scalarDirectBindColumn(pOp->pRight, pSrcBlock, numRows, &right, &pRightCol)
                          : scalarDirectBindValue(pOp->pRight, &right, &valCols[1], valBufs[1], &pRightCol);
  if (!okRight) {
    return TSDB_CODE_SUCCESS;
  }
  if (pLeftCol == pDst || pRightCol == pDst) {
    return TSDB_CODE_SUCCESS;
  }

  _bin_scalar_fn_t operatorFn = getBinScalarOperatorFn(pOp->opType);
  if (operatorFn == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  memset(pDst->nullbitmap, 0, BitmapLen(numRows));
  pDst->hasNull = false;
  SScalarParam out = {.columnData = pDst, .numOfRows = numRows};
  int32_t      code = operatorFn(&left, &right, &out, TSDB_ORDER_ASC);
  if (code != TSDB_CODE_SUCCESS) {
    *pHandled = true;
    return code;
  }
  pDst->hasNull = scalarDirectAnyNull(pDst->nullbitmap, numRows);
  pDst->reassigned = false;
  *pHandled = true;
  return TSDB_CODE_SUCCESS;
}

int32_t scalarCalculateInRange(SNode *pNode, SArray *pBlockList, SScalarParam *pDst, int32_t rowStartIdx,
                               int32_t rowEndIdx, SScalarExtraInfo* pExtra) {
  if (NULL == pNode || (NULL == pBlockList && NULL == pExtra)) {
    SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
  }

  int32_t    code = 0;
  SScalarCtx ctx = {.code = 0, .pBlockList = pBlockList, .param = pDst ? pDst->param : NULL};

  void*           savedTaskInfo = gTaskScalarExtra.pTaskInfo;
  sclIsTaskKilled savedIsKilled = gTaskScalarExtra.isTaskKilled;
  if (NULL != pExtra) {
    ctx.stream.pStreamRuntimeFuncInfo = pExtra->pStreamInfo;
    ctx.stream.streamTsRange = pExtra->pStreamRange;
    ctx.pSubJobCtx = pExtra->pSubJobCtx;
    ctx.isStream = pExtra->isStream;
    ctx.fetchFp = pExtra->fp;
    gTaskScalarExtra.pTaskInfo    = pExtra->pTaskInfo;
    gTaskScalarExtra.isTaskKilled = pExtra->isTaskKilled;
    ctx.streamGen = pExtra->streamGen;
    ctx.pCorrelation = pExtra->pCorrelation;
    ctx.partitionEval = pExtra->partitionEval;
    ctx.hasWinInfo = pExtra->hasWinInfo;
    ctx.winStartTs = pExtra->winStartTs;
    ctx.winEndTs = pExtra->winEndTs;
  }

  if (NULL != ctx.pCorrelation) {
    if (NULL == pBlockList || 0 == taosArrayGetSize(pBlockList)) {
      SCL_ERR_JRET(TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
    }
    SSDataBlock *pBlock = taosArrayGetP(pBlockList, 0);
    if (NULL == pBlock || pBlock->info.rows < 0) {
      SCL_ERR_JRET(TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
    }
    ctx.correlationRows = pBlock->info.rows;
    ctx.correlationStart = 0;
    ctx.correlationEnd = ctx.correlationRows - 1;
    if (ctx.pCorrelation->hasRowRange && ctx.correlationRows > 0) {
      if (ctx.pCorrelation->rowStart < 0 || ctx.pCorrelation->rowEnd < ctx.pCorrelation->rowStart ||
          ctx.pCorrelation->rowEnd >= ctx.correlationRows) {
        SCL_ERR_JRET(TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
      }
      ctx.correlationStart = ctx.pCorrelation->rowStart;
      ctx.correlationEnd = ctx.pCorrelation->rowEnd;
    }
  }
  
  // TODO: OPT performance
  ctx.pRes = taosHashInit(SCL_DEFAULT_OP_NUM, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (NULL == ctx.pRes) {
    sclError("taosHashInit failed, num:%d", SCL_DEFAULT_OP_NUM);
    SCL_ERR_RET(terrno);
  }

  nodesWalkExprPostOrder(pNode, sclCalcWalker, (void *)&ctx);
  SCL_ERR_JRET(ctx.code);

  if (pDst) {
    SScalarParam *res = (SScalarParam *)taosHashGet(ctx.pRes, (void *)&pNode, POINTER_BYTES);
    if (NULL == res) {
      sclError("no valid res in hash, node:%p, type:%d", pNode, nodeType(pNode));
      SCL_ERR_JRET(TSDB_CODE_APP_ERROR);
    }

    int32_t srcRows = 0;
    if (pBlockList) {
      SSDataBlock *pb = taosArrayGetP(pBlockList, 0);
      if (NULL == pb) {
        SCL_ERR_JRET(TSDB_CODE_OUT_OF_RANGE);
      }
      srcRows = pb->info.rows;
    }
    if (res->numOfRows <= 0) {
      // A zero-row scalar result has no column buffer to copy. Keep the empty
      // result intact so callers can decide whether their operator emits a row.
      pDst->numOfRows = res->numOfRows;
      pDst->numOfQualified = res->numOfQualified;
    } else if (1 == res->numOfRows && srcRows > 0) {
      int32_t start = NULL != ctx.pCorrelation && ctx.pCorrelation->hasRowRange ? ctx.correlationStart : rowStartIdx;
      int32_t end = NULL != ctx.pCorrelation && ctx.pCorrelation->hasRowRange ? ctx.correlationEnd : rowEndIdx;
      if (NULL != ctx.pCorrelation && ctx.pCorrelation->hasRowRange && pDst->numOfRows < srcRows) {
        SCL_ERR_JRET(colInfoDataEnsureCapacity(pDst->columnData, srcRows, true));
        colDataSetNNULL(pDst->columnData, 0, srcRows);
      }
      SCL_ERR_JRET(sclExtendResRowsRange(pDst, start, end, res, pBlockList));
    } else {
      if (NULL == res->columnData) {
        SCL_ERR_JRET(TSDB_CODE_QRY_INVALID_INPUT);
      }
      bool preserveExistingRange = NULL != ctx.pCorrelation && ctx.pCorrelation->hasRowRange &&
                                   pDst->numOfRows >= res->numOfRows &&
                                   (IS_VAR_DATA_TYPE(pDst->columnData->info.type)
                                        ? NULL != pDst->columnData->varmeta.offset
                                        : NULL != pDst->columnData->pData && NULL != pDst->columnData->nullbitmap);
      if (!preserveExistingRange) {
        SCL_ERR_JRET(colInfoDataEnsureCapacity(pDst->columnData, res->numOfRows, true));
        if (NULL != ctx.pCorrelation && ctx.pCorrelation->hasRowRange) {
          colDataSetNNULL(pDst->columnData, 0, res->numOfRows);
        }
      }
      if (NULL != ctx.pCorrelation && ctx.pCorrelation->hasRowRange) {
        for (int32_t row = ctx.correlationStart; row <= ctx.correlationEnd; ++row) {
          bool isNull = colDataIsNull(res->columnData, res->numOfRows, row, NULL);
          SCL_ERR_JRET(colDataSetVal(pDst->columnData, row,
                                    isNull ? NULL : colDataGetData(res->columnData, row), isNull));
        }
      } else {
        SCL_ERR_JRET(colDataAssign(pDst->columnData, res->columnData, res->numOfRows, NULL));
      }
      pDst->numOfRows = res->numOfRows;
      pDst->numOfQualified = res->numOfQualified;
    }

    sclFreeParam(res);
    SCL_ERR_JRET(taosHashRemove(ctx.pRes, (void *)&pNode, POINTER_BYTES));
  }

_return:
  gTaskScalarExtra.pTaskInfo    = savedTaskInfo;
  gTaskScalarExtra.isTaskKilled = savedIsKilled;
  if (NULL != ctx.pRes) {
    sclFreeRes(ctx.pRes);
  }
  if (NULL != ctx.pCorrelation && ctx.correlationChargedBytes > 0 &&
      NULL != ctx.pCorrelation->pOps && NULL != ctx.pCorrelation->pOps->releaseResultMemory) {
    ctx.pCorrelation->pOps->releaseResultMemory(ctx.pCorrelation->pSession, ctx.correlationChargedBytes);
  }
  return code;
}

int32_t scalarCalculateExtWinsTimeRange(STimeRangeNode *pNode, const void *pExtraParam, SExtWinTimeWindow *pWins) {
  int32_t    code = 0;
  SScalarCtx ctx = {0};
  ctx.stream.pStreamRuntimeFuncInfo = pExtraParam;
  ctx.stream.pWins = pWins;

  // TODO: OPT performance
  ctx.pRes = taosHashInit(SCL_DEFAULT_OP_NUM, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
  if (NULL == ctx.pRes) {
    sclError("taosHashInit failed, num:%d", SCL_DEFAULT_OP_NUM);
    SCL_ERR_RET(terrno);
  }

  ctx.stream.extWinType = 1;
  nodesWalkExprPostOrder(pNode->pStart, sclCalcWalker, (void *)&ctx);
  SCL_ERR_JRET(ctx.code);

  ctx.stream.extWinType = 2;
  nodesWalkExprPostOrder(pNode->pEnd, sclCalcWalker, (void *)&ctx);
  SCL_ERR_JRET(ctx.code);

_return:

  if (code) {
    qError("%s failed since %s", __func__, tstrerror(code));
  }

  sclFreeRes(ctx.pRes);
  return code;
}

int32_t scalarGetOperatorResultType(SOperatorNode *pOp) {
  // Bit operators support BLOB operands as binary strings, so the generic BLOB
  // rejection only applies to the other operators.
  if (!nodesIsBitwiseOp(pOp) &&
      (TSDB_DATA_TYPE_BLOB == ((SExprNode *)(pOp->pLeft))->resType.type ||
       (NULL != pOp->pRight && TSDB_DATA_TYPE_BLOB == ((SExprNode *)(pOp->pRight))->resType.type))) {
    sclError("blob type not supported for op: %s", operatorTypeStr(pOp->opType));
    return TSDB_CODE_BLOB_OP_NOT_SUPPORTED;
  }

  switch (pOp->opType) {
    case OP_TYPE_ADD:
    case OP_TYPE_SUB:
    case OP_TYPE_MULTI:
    case OP_TYPE_DIV:
    case OP_TYPE_REM:
    case OP_TYPE_INT_DIV:
      return sclGetMathOperatorResType(pOp);
    case OP_TYPE_MINUS:
      return sclGetMinusOperatorResType(pOp);
    case OP_TYPE_ASSIGN:
      pOp->node.resType = ((SExprNode *)(pOp->pLeft))->resType;
      break;
    case OP_TYPE_BIT_AND:
    case OP_TYPE_BIT_OR:
    case OP_TYPE_BIT_XOR:
      return sclGetBitwiseOperatorResType(pOp);
    case OP_TYPE_BIT_LSHIFT:
    case OP_TYPE_BIT_RSHIFT:
      return sclGetShiftOperatorResType(pOp);
    case OP_TYPE_BIT_NOT:
      return sclGetUnaryBitwiseResType(pOp);
    case OP_TYPE_GREATER_THAN:
    case OP_TYPE_GREATER_EQUAL:
    case OP_TYPE_LOWER_THAN:
    case OP_TYPE_LOWER_EQUAL:
    case OP_TYPE_NULL_SAFE_EQUAL:
    case OP_TYPE_EQUAL:
    case OP_TYPE_NOT_EQUAL:
    case OP_TYPE_IS_NULL:
    case OP_TYPE_IS_NOT_NULL:
    case OP_TYPE_IS_TRUE:
    case OP_TYPE_IS_FALSE:
    case OP_TYPE_IS_UNKNOWN:
    case OP_TYPE_IS_NOT_TRUE:
    case OP_TYPE_IS_NOT_FALSE:
    case OP_TYPE_IS_NOT_UNKNOWN:
    case OP_TYPE_LIKE:
    case OP_TYPE_NOT_LIKE:
    case OP_TYPE_MATCH:
    case OP_TYPE_NMATCH:
    case OP_TYPE_IN:
    case OP_TYPE_NOT_IN:
      return scalarGetCompOperatorResultType(pOp);
    case OP_TYPE_JSON_GET_VALUE:
    case OP_TYPE_JSON_CONTAINS:
      return sclGetJsonOperatorResType(pOp);
    default:
      break;
  }

  return TSDB_CODE_SUCCESS;
}

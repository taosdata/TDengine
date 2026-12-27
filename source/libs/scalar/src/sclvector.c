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

#include "os.h"

#include "decimal.h"
#include "filter.h"
#include "filterInt.h"
#include "tjson.h"
#include "geosWrapper.h"
#include "query.h"
#include "querynodes.h"
#include "sclInt.h"
#include "sclvector.h"
#include "tcompare.h"
#include "tdatablock.h"
#include "tdataformat.h"
#include "tdef.h"
#include "ttime.h"
#include "ttypes.h"

#define LEFT_COL  ((pLeftCol->info.type == TSDB_DATA_TYPE_JSON ? (void *)pLeftCol : pLeftCol->pData))
#define RIGHT_COL ((pRightCol->info.type == TSDB_DATA_TYPE_JSON ? (void *)pRightCol : pRightCol->pData))

#define IS_NULL                                                                              \
  colDataIsNull_s(pLeft->columnData, i) || colDataIsNull_s(pRight->columnData, i) ||         \
      IS_JSON_NULL(pLeft->columnData->info.type, colDataGetVarData(pLeft->columnData, i)) || \
      IS_JSON_NULL(pRight->columnData->info.type, colDataGetVarData(pRight->columnData, i))

#define IS_HELPER_NULL(col, i) colDataIsNull_s(col, i) || IS_JSON_NULL(col->info.type, colDataGetVarData(col, i))

bool noConvertBeforeCompare(int32_t leftType, int32_t rightType, int32_t optr) {
  return (TSDB_DATA_TYPE_NULL == leftType || TSDB_DATA_TYPE_NULL == rightType) ||
         (!IS_DECIMAL_TYPE(leftType) && !IS_DECIMAL_TYPE(rightType) && IS_NUMERIC_TYPE(leftType) &&
          IS_NUMERIC_TYPE(rightType) && (optr >= OP_TYPE_GREATER_THAN && optr <= OP_TYPE_NOT_EQUAL));
}

bool compareForType(__compar_fn_t fp, int32_t optr, SColumnInfoData *pColL, int32_t idxL, SColumnInfoData *pColR,
                    int32_t idxR);
bool compareForTypeWithColAndHash(__compar_fn_t fp, int32_t optr, SColumnInfoData *pColL, int32_t idxL,
                                  const void *hashData, int32_t hashType, STypeMod hashTypeMod);

static int32_t vectorMathBinaryOpForDecimal(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t step,
                                            int32_t i, EOperatorType op);

static int32_t vectorMathUnaryOpForDecimal(SScalarParam *pCol, SScalarParam *pOut, int32_t step, int32_t i,
                                           EOperatorType op);

int32_t convertNumberToNumber(const void *inData, void *outData, int8_t inType, int8_t outType) {
  switch (outType) {
    case TSDB_DATA_TYPE_BOOL: {
      GET_TYPED_DATA(*((bool *)outData), bool, inType, inData, 0);
      break;
    }
    case TSDB_DATA_TYPE_TINYINT: {
      GET_TYPED_DATA(*((int8_t *)outData), int8_t, inType, inData, 0);
      break;
    }
    case TSDB_DATA_TYPE_SMALLINT: {
      GET_TYPED_DATA(*((int16_t *)outData), int16_t, inType, inData, 0);
      break;
    }
    case TSDB_DATA_TYPE_INT: {
      GET_TYPED_DATA(*((int32_t *)outData), int32_t, inType, inData, 0);
      break;
    }
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP: {
      GET_TYPED_DATA(*((int64_t *)outData), int64_t, inType, inData, 0);
      break;
    }
    case TSDB_DATA_TYPE_UTINYINT: {
      GET_TYPED_DATA(*((uint8_t *)outData), uint8_t, inType, inData, 0);
      break;
    }
    case TSDB_DATA_TYPE_USMALLINT: {
      GET_TYPED_DATA(*((uint16_t *)outData), uint16_t, inType, inData, 0);
      break;
    }
    case TSDB_DATA_TYPE_UINT: {
      GET_TYPED_DATA(*((uint32_t *)outData), uint32_t, inType, inData, 0);
      break;
    }
    case TSDB_DATA_TYPE_UBIGINT: {
      GET_TYPED_DATA(*((uint64_t *)outData), uint64_t, inType, inData, 0);
      break;
    }
    case TSDB_DATA_TYPE_FLOAT: {
      GET_TYPED_DATA(*((float *)outData), float, inType, inData, 0);
      break;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      GET_TYPED_DATA(*((double *)outData), double, inType, inData, 0);
      break;
    }
    default: {
      return TSDB_CODE_SCALAR_CONVERT_ERROR;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t convertNcharToDouble(const void *inData, void *outData, void *charsetCxt) {
  int32_t code = TSDB_CODE_SUCCESS;
  char   *tmp = taosMemoryMalloc(varDataTLen(inData));
  if (NULL == tmp) {
    SCL_ERR_RET(terrno);
  }
  int len = taosUcs4ToMbs((TdUcs4 *)varDataVal(inData),
                                            varDataLen(inData), tmp, charsetCxt);
  if (len < 0) {
    sclError("%s taosUcs4ToMbs failed to convert NCHAR value,"
             " len:%d", __func__, (int32_t)varDataLen(inData));
    SCL_ERR_JRET(TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR);
  }

  tmp[len] = 0;

  double value = taosStr2Double(tmp, NULL);

  *((double *)outData) = value;

_return:
  taosMemoryFreeClear(tmp);
  SCL_RET(code);
}

typedef int32_t (*_getBigintValue_fn_t)(void *src, int32_t index, int64_t *res, void *charsetCxt);

int32_t getVectorBigintValue_TINYINT(void *src, int32_t index, int64_t *res, void *charsetCxt) {
  *res = (int64_t) * ((int8_t *)src + index);
  SCL_RET(TSDB_CODE_SUCCESS);
}
int32_t getVectorBigintValue_UTINYINT(void *src, int32_t index, int64_t *res, void *charsetCxt) {
  *res = (int64_t) * ((uint8_t *)src + index);
  SCL_RET(TSDB_CODE_SUCCESS);
}
int32_t getVectorBigintValue_SMALLINT(void *src, int32_t index, int64_t *res, void *charsetCxt) {
  *res = (int64_t) * ((int16_t *)src + index);
  SCL_RET(TSDB_CODE_SUCCESS);
}
int32_t getVectorBigintValue_USMALLINT(void *src, int32_t index, int64_t *res, void *charsetCxt) {
  *res = (int64_t) * ((uint16_t *)src + index);
  SCL_RET(TSDB_CODE_SUCCESS);
}
int32_t getVectorBigintValue_INT(void *src, int32_t index, int64_t *res, void *charsetCxt) {
  *res = (int64_t) * ((int32_t *)src + index);
  SCL_RET(TSDB_CODE_SUCCESS);
}
int32_t getVectorBigintValue_UINT(void *src, int32_t index, int64_t *res, void *charsetCxt) {
  *res = (int64_t) * ((uint32_t *)src + index);
  SCL_RET(TSDB_CODE_SUCCESS);
}
int32_t getVectorBigintValue_BIGINT(void *src, int32_t index, int64_t *res, void *charsetCxt) {
  *res = (int64_t) * ((int64_t *)src + index);
  SCL_RET(TSDB_CODE_SUCCESS);
}
int32_t getVectorBigintValue_UBIGINT(void *src, int32_t index, int64_t *res, void *charsetCxt) {
  *res = (int64_t) * ((uint64_t *)src + index);
  SCL_RET(TSDB_CODE_SUCCESS);
}
int32_t getVectorBigintValue_FLOAT(void *src, int32_t index, int64_t *res, void *charsetCxt) {
  *res = (int64_t) * ((float *)src + index);
  SCL_RET(TSDB_CODE_SUCCESS);
}
int32_t getVectorBigintValue_DOUBLE(void *src, int32_t index, int64_t *res, void *charsetCxt) {
  *res = (int64_t) * ((double *)src + index);
  SCL_RET(TSDB_CODE_SUCCESS);
}
int32_t getVectorBigintValue_BOOL(void *src, int32_t index, int64_t *res, void *charsetCxt) {
  *res = (int64_t) * ((bool *)src + index);
  SCL_RET(TSDB_CODE_SUCCESS);
}

int32_t getVectorBigintValue_JSON(void *src, int32_t index, int64_t *res, void *charsetCxt) {
  if (colDataIsNull_var(((SColumnInfoData *)src), index)) {
    sclError("getVectorBigintValue_JSON get json data null with index %d", index);
    SCL_ERR_RET(TSDB_CODE_SCALAR_CONVERT_ERROR);
  }
  char  *data = colDataGetVarData((SColumnInfoData *)src, index);
  double out = 0;
  if (*data == TSDB_DATA_TYPE_NULL) {
    *res = 0;
    SCL_RET(TSDB_CODE_SUCCESS);
  } else if (*data == TSDB_DATA_TYPE_NCHAR) {  // json inner type can not be BINARY
    SCL_ERR_RET(convertNcharToDouble(data + CHAR_BYTES, &out, charsetCxt));
  } else if (tTagIsJson(data)) {
    *res = 0;
    SCL_ERR_RET(TSDB_CODE_QRY_JSON_NOT_SUPPORT_ERROR);
  } else {
    SCL_ERR_RET(convertNumberToNumber(data + CHAR_BYTES, &out, *data, TSDB_DATA_TYPE_DOUBLE));
  }
  *res = (int64_t)out;
  SCL_RET(TSDB_CODE_SUCCESS);
}

int32_t getVectorBigintValueFn(int32_t srcType, _getBigintValue_fn_t *p) {
  *p = NULL;
  if (srcType == TSDB_DATA_TYPE_TINYINT) {
    *p = getVectorBigintValue_TINYINT;
  } else if (srcType == TSDB_DATA_TYPE_UTINYINT) {
    *p = getVectorBigintValue_UTINYINT;
  } else if (srcType == TSDB_DATA_TYPE_SMALLINT) {
    *p = getVectorBigintValue_SMALLINT;
  } else if (srcType == TSDB_DATA_TYPE_USMALLINT) {
    *p = getVectorBigintValue_USMALLINT;
  } else if (srcType == TSDB_DATA_TYPE_INT) {
    *p = getVectorBigintValue_INT;
  } else if (srcType == TSDB_DATA_TYPE_UINT) {
    *p = getVectorBigintValue_UINT;
  } else if (srcType == TSDB_DATA_TYPE_BIGINT) {
    *p = getVectorBigintValue_BIGINT;
  } else if (srcType == TSDB_DATA_TYPE_UBIGINT) {
    *p = getVectorBigintValue_UBIGINT;
  } else if (srcType == TSDB_DATA_TYPE_FLOAT) {
    *p = getVectorBigintValue_FLOAT;
  } else if (srcType == TSDB_DATA_TYPE_DOUBLE) {
    *p = getVectorBigintValue_DOUBLE;
  } else if (srcType == TSDB_DATA_TYPE_TIMESTAMP) {
    *p = getVectorBigintValue_BIGINT;
  } else if (srcType == TSDB_DATA_TYPE_BOOL) {
    *p = getVectorBigintValue_BOOL;
  } else if (srcType == TSDB_DATA_TYPE_JSON) {
    *p = getVectorBigintValue_JSON;
  } else if (srcType == TSDB_DATA_TYPE_NULL) {
    *p = NULL;
  } else {
    sclError("getVectorBigintValueFn invalid srcType : %d", srcType);
    return TSDB_CODE_SCALAR_CONVERT_ERROR;
  }
  return TSDB_CODE_SUCCESS;
}

static FORCE_INLINE int32_t varToTimestamp(char *buf, SScalarParam *pOut, int32_t rowIndex, int8_t *overflow) {
  int64_t value = 0;
  int32_t code = TSDB_CODE_SUCCESS;
  if (taosParseTime(buf, &value, strlen(buf), pOut->columnData->info.precision, pOut->tz) != TSDB_CODE_SUCCESS) {
    value = 0;
  }

  colDataSetInt64(pOut->columnData, rowIndex, &value);
  SCL_RET(code);
}

static FORCE_INLINE int32_t varToDecimal(char *buf, SScalarParam *pOut, int32_t rowIndex, int8_t *overflow) {
  Decimal *pDec = (Decimal *)colDataGetData(pOut->columnData, rowIndex);
  int32_t code = decimalFromStr(buf, strlen(buf), pOut->columnData->info.precision, pOut->columnData->info.scale, pDec);
  if (TSDB_CODE_SUCCESS != code) {
    if (overflow) *overflow = code == TSDB_CODE_DECIMAL_OVERFLOW;
    SCL_RET(code);
  }
  SCL_RET(code);
}

static FORCE_INLINE int32_t varToSigned(char *buf, SScalarParam *pOut, int32_t rowIndex, int8_t *overflow) {
  if (overflow) {
    int64_t minValue = tDataTypes[pOut->columnData->info.type].minValue;
    int64_t maxValue = tDataTypes[pOut->columnData->info.type].maxValue;
    int64_t value = (int64_t)taosStr2Int64(buf, NULL, 10);
    if (value > maxValue) {
      *overflow = 1;
      SCL_RET(TSDB_CODE_SUCCESS);
    } else if (value < minValue) {
      *overflow = -1;
      SCL_RET(TSDB_CODE_SUCCESS);
    } else {
      *overflow = 0;
    }
  }

  switch (pOut->columnData->info.type) {
    case TSDB_DATA_TYPE_TINYINT: {
      int8_t value = (int8_t)taosStr2Int8(buf, NULL, 10);

      colDataSetInt8(pOut->columnData, rowIndex, (int8_t *)&value);
      break;
    }
    case TSDB_DATA_TYPE_SMALLINT: {
      int16_t value = (int16_t)taosStr2Int16(buf, NULL, 10);
      colDataSetInt16(pOut->columnData, rowIndex, (int16_t *)&value);
      break;
    }
    case TSDB_DATA_TYPE_INT: {
      int32_t value = (int32_t)taosStr2Int32(buf, NULL, 10);
      colDataSetInt32(pOut->columnData, rowIndex, (int32_t *)&value);
      break;
    }
    case TSDB_DATA_TYPE_BIGINT: {
      int64_t value = (int64_t)taosStr2Int64(buf, NULL, 10);
      colDataSetInt64(pOut->columnData, rowIndex, (int64_t *)&value);
      break;
    }
  }
  SCL_RET(TSDB_CODE_SUCCESS);
}

static FORCE_INLINE int32_t varToUnsigned(char *buf, SScalarParam *pOut, int32_t rowIndex, int8_t *overflow) {
  if (overflow) {
    uint64_t minValue = (uint64_t)tDataTypes[pOut->columnData->info.type].minValue;
    uint64_t maxValue = (uint64_t)tDataTypes[pOut->columnData->info.type].maxValue;
    uint64_t value = (uint64_t)taosStr2UInt64(buf, NULL, 10);
    if (value > maxValue) {
      *overflow = 1;
      SCL_RET(TSDB_CODE_SUCCESS);
    } else if (value < minValue) {
      *overflow = -1;
      SCL_RET(TSDB_CODE_SUCCESS);
    } else {
      *overflow = 0;
    }
  }

  switch (pOut->columnData->info.type) {
    case TSDB_DATA_TYPE_UTINYINT: {
      uint8_t value = (uint8_t)taosStr2UInt8(buf, NULL, 10);
      colDataSetInt8(pOut->columnData, rowIndex, (int8_t *)&value);
      break;
    }
    case TSDB_DATA_TYPE_USMALLINT: {
      uint16_t value = (uint16_t)taosStr2UInt16(buf, NULL, 10);
      colDataSetInt16(pOut->columnData, rowIndex, (int16_t *)&value);
      break;
    }
    case TSDB_DATA_TYPE_UINT: {
      uint32_t value = (uint32_t)taosStr2UInt32(buf, NULL, 10);
      colDataSetInt32(pOut->columnData, rowIndex, (int32_t *)&value);
      break;
    }
    case TSDB_DATA_TYPE_UBIGINT: {
      uint64_t value = (uint64_t)taosStr2UInt64(buf, NULL, 10);
      colDataSetInt64(pOut->columnData, rowIndex, (int64_t *)&value);
      break;
    }
  }
  SCL_RET(TSDB_CODE_SUCCESS);
}

static FORCE_INLINE int32_t varToFloat(char *buf, SScalarParam *pOut, int32_t rowIndex, int8_t *overflow) {
  if (TSDB_DATA_TYPE_FLOAT == pOut->columnData->info.type) {
    float value = taosStr2Float(buf, NULL);
    colDataSetFloat(pOut->columnData, rowIndex, &value);
    SCL_RET(TSDB_CODE_SUCCESS);
  }

  double value = taosStr2Double(buf, NULL);
  colDataSetDouble(pOut->columnData, rowIndex, &value);
  SCL_RET(TSDB_CODE_SUCCESS);
}

static FORCE_INLINE int32_t varToBool(char *buf, SScalarParam *pOut, int32_t rowIndex, int8_t *overflow) {
  int64_t value = taosStr2Int64(buf, NULL, 10);
  bool    v = (value != 0) ? true : false;
  colDataSetInt8(pOut->columnData, rowIndex, (int8_t *)&v);
  SCL_RET(TSDB_CODE_SUCCESS);
}

// todo remove this malloc
static FORCE_INLINE int32_t varToVarbinary(char *buf, SScalarParam *pOut, int32_t rowIndex, int8_t *overflow) {
  if (isHex(varDataVal(buf), varDataLen(buf))) {
    if (!isValidateHex(varDataVal(buf), varDataLen(buf))) {
      SCL_ERR_RET(TSDB_CODE_PAR_INVALID_VARBINARY);
    }

    void    *data = NULL;
    uint32_t size = 0;
    if (taosHex2Ascii(varDataVal(buf), varDataLen(buf), &data, &size) < 0) {
      SCL_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
    }
    int32_t inputLen = size + VARSTR_HEADER_SIZE;
    char   *t = taosMemoryCalloc(1, inputLen);
    if (t == NULL) {
      sclError("Out of memory");
      taosMemoryFree(data);
      SCL_ERR_RET(terrno);
    }
    varDataSetLen(t, size);
    (void)memcpy(varDataVal(t), data, size);
    int32_t code = colDataSetVal(pOut->columnData, rowIndex, t, false);
    taosMemoryFree(t);
    taosMemoryFree(data);
    SCL_ERR_RET(code);
  } else {
    int32_t inputLen = varDataTLen(buf);
    char   *t = taosMemoryCalloc(1, inputLen);
    if (t == NULL) {
      sclError("Out of memory");
      SCL_ERR_RET(terrno);
    }
    (void)memcpy(t, buf, inputLen);
    int32_t code = colDataSetVal(pOut->columnData, rowIndex, t, false);
    taosMemoryFree(t);
    SCL_ERR_RET(code);
  }
  SCL_RET(TSDB_CODE_SUCCESS);
}

static FORCE_INLINE int32_t varToVarbinaryBlob(char *buf, SScalarParam *pOut, int32_t rowIndex, int8_t *overflow) {
  if (isHex(blobDataVal(buf), blobDataLen(buf))) {
    if (!isValidateHex(blobDataVal(buf), blobDataLen(buf))) {
      SCL_ERR_RET(TSDB_CODE_PAR_INVALID_VARBINARY);
    }

    void    *data = NULL;
    uint32_t size = 0;
    if (taosHex2Ascii(blobDataVal(buf), blobDataLen(buf), &data, &size) < 0) {
      SCL_ERR_RET(TSDB_CODE_OUT_OF_MEMORY);
    }
    int32_t inputLen = size + BLOBSTR_HEADER_SIZE;
    char   *t = taosMemoryCalloc(1, inputLen);
    if (t == NULL) {
      sclError("Out of memory");
      taosMemoryFree(data);
      SCL_ERR_RET(terrno);
    }
    blobDataSetLen(t, size);
    (void)memcpy(blobDataVal(t), data, size);
    int32_t code = colDataSetVal(pOut->columnData, rowIndex, t, false);
    taosMemoryFree(t);
    taosMemoryFree(data);
    SCL_ERR_RET(code);
  } else {
    int32_t inputLen = blobDataTLen(buf);
    char   *t = taosMemoryCalloc(1, inputLen);
    if (t == NULL) {
      sclError("Out of memory");
      SCL_ERR_RET(terrno);
    }
    (void)memcpy(t, buf, inputLen);
    int32_t code = colDataSetVal(pOut->columnData, rowIndex, t, false);
    taosMemoryFree(t);
    SCL_ERR_RET(code);
  }
  SCL_RET(TSDB_CODE_SUCCESS);
}

static FORCE_INLINE int32_t varToNchar(char *buf, SScalarParam *pOut, int32_t rowIndex, int8_t *overflow) {
  int32_t len = 0;
  int32_t inputLen = varDataLen(buf);
  int32_t outputMaxLen = (inputLen + 1) * TSDB_NCHAR_SIZE + VARSTR_HEADER_SIZE;
  int32_t code = TSDB_CODE_SUCCESS;

  char *t = taosMemoryCalloc(1, outputMaxLen);
  if (NULL == t) {
    SCL_ERR_RET(terrno);
  }
  int32_t ret = taosMbsToUcs4(varDataVal(buf), inputLen, (TdUcs4 *)varDataVal(t), outputMaxLen - VARSTR_HEADER_SIZE,
                              &len, pOut->charsetCxt);
  if (!ret) {
    sclError("%s failed to convert string to NCHAR value, inputLen:%d",
             __func__, inputLen);
    SCL_ERR_JRET(TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR);
  }
  varDataSetLen(t, len);

  SCL_ERR_JRET(colDataSetVal(pOut->columnData, rowIndex, t, false));

_return:
  taosMemoryFree(t);
  SCL_RET(code);
}

static FORCE_INLINE int32_t ncharToVar(char *buf, SScalarParam *pOut, int32_t rowIndex, int8_t *overflow) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t inputLen = varDataLen(buf);

  char *t = taosMemoryCalloc(1, inputLen + VARSTR_HEADER_SIZE);
  if (NULL == t) {
    SCL_ERR_RET(terrno);
  }
  int32_t len = taosUcs4ToMbs((TdUcs4 *)varDataVal(buf), varDataLen(buf), varDataVal(t), pOut->charsetCxt);
  if (len < 0) {
    sclError("%s failed to convert NCHAR value to string, inputLen:%d",
             __func__, inputLen);
    SCL_ERR_JRET(TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR);
  }
  varDataSetLen(t, len);

  SCL_ERR_JRET(colDataSetVal(pOut->columnData, rowIndex, t, false));

_return:
  taosMemoryFree(t);
  SCL_RET(code);
}

static FORCE_INLINE int32_t varToGeometry(char *buf, SScalarParam *pOut, int32_t rowIndex, int8_t *overflow) {
#ifdef USE_GEOS
  //[ToDo] support to parse WKB as well as WKT
  int32_t        code = TSDB_CODE_SUCCESS;
  size_t         len = 0;
  unsigned char *t = NULL;
  char          *output = NULL;

  if ((code = initCtxGeomFromText()) != 0) {
    sclError("failed to init geometry ctx, %s", getGeosErrMsg(code));
    SCL_ERR_JRET(TSDB_CODE_APP_ERROR);
  }
  if ((code = doGeomFromText(buf, &t, &len)) != 0) {
    sclInfo("failed to convert text to geometry, %s", getGeosErrMsg(code));
    SCL_ERR_JRET(TSDB_CODE_SCALAR_CONVERT_ERROR);
  }

  output = taosMemoryCalloc(1, len + VARSTR_HEADER_SIZE);
  if (NULL == output) {
    SCL_ERR_JRET(terrno);
  }
  (void)memcpy(output + VARSTR_HEADER_SIZE, t, len);
  varDataSetLen(output, len);

  SCL_ERR_JRET(colDataSetVal(pOut->columnData, rowIndex, output, false));

  taosMemoryFree(output);
  geosFreeBuffer(t);

  SCL_RET(TSDB_CODE_SUCCESS);

_return:
  taosMemoryFree(output);
  geosFreeBuffer(t);
  t = NULL;
  VarDataLenT dummyHeader = 0;
  SCL_ERR_RET(colDataSetVal(pOut->columnData, rowIndex, (const char *)&dummyHeader, false));
  SCL_RET(code);
#else
  TAOS_RETURN(TSDB_CODE_OPS_NOT_SUPPORT);
#endif
}

// TODO opt performance, tmp is not needed.
int32_t vectorConvertFromVarData(SSclVectorConvCtx *pCtx, int8_t *overflow) {
  int32_t code = TSDB_CODE_SUCCESS;
  bool    vton = false;

  _bufConverteFunc func = NULL;
  if (TSDB_DATA_TYPE_BOOL == pCtx->outType) {
    func = varToBool;
  } else if (IS_SIGNED_NUMERIC_TYPE(pCtx->outType)) {
    func = varToSigned;
  } else if (IS_UNSIGNED_NUMERIC_TYPE(pCtx->outType)) {
    func = varToUnsigned;
  } else if (IS_FLOAT_TYPE(pCtx->outType)) {
    func = varToFloat;
  } else if ((pCtx->outType == TSDB_DATA_TYPE_VARCHAR || pCtx->outType == TSDB_DATA_TYPE_VARBINARY) &&
             pCtx->inType == TSDB_DATA_TYPE_NCHAR) {  // nchar -> binary
    func = ncharToVar;
    vton = true;
  } else if (pCtx->outType == TSDB_DATA_TYPE_NCHAR &&
             (pCtx->inType == TSDB_DATA_TYPE_VARCHAR || pCtx->inType == TSDB_DATA_TYPE_VARBINARY)) {  // binary -> nchar
    func = varToNchar;
    vton = true;
  } else if (TSDB_DATA_TYPE_TIMESTAMP == pCtx->outType) {
    func = varToTimestamp;
  } else if (TSDB_DATA_TYPE_GEOMETRY == pCtx->outType) {
    func = varToGeometry;
  } else if (TSDB_DATA_TYPE_VARBINARY == pCtx->outType) {
    func = varToVarbinary;
    vton = true;
  } else if (IS_DECIMAL_TYPE(pCtx->outType)) {
    func = varToDecimal;
  } else if (IS_STR_DATA_BLOB(pCtx->outType)) {
    func = varToVarbinaryBlob;
    vton = true;
  } else {
    sclError("invalid convert outType:%d, inType:%d", pCtx->outType, pCtx->inType);
    SCL_ERR_RET(TSDB_CODE_APP_ERROR);
  }

  pCtx->pOut->numOfRows = pCtx->pIn->numOfRows;
  char *tmp = NULL;

  for (int32_t i = pCtx->startIndex; i <= pCtx->endIndex; ++i) {
    if (IS_HELPER_NULL(pCtx->pIn->columnData, i)) {
      colDataSetNULL(pCtx->pOut->columnData, i);
      continue;
    }

    char   *data = colDataGetVarData(pCtx->pIn->columnData, i);
    int32_t convertType = pCtx->inType;
    if (pCtx->inType == TSDB_DATA_TYPE_JSON) {
      if (*data == TSDB_DATA_TYPE_NCHAR) {
        data += CHAR_BYTES;
        convertType = TSDB_DATA_TYPE_NCHAR;
      } else if (tTagIsJson(data) || *data == TSDB_DATA_TYPE_NULL) {
        SCL_ERR_JRET(TSDB_CODE_QRY_JSON_NOT_SUPPORT_ERROR);
      } else {
        SCL_ERR_JRET(convertNumberToNumber(data + CHAR_BYTES, colDataGetNumData(pCtx->pOut->columnData, i), *data,
                                           pCtx->outType));
        continue;
      }
    }

    int32_t bufSize = pCtx->pIn->columnData->info.bytes;
    int32_t actualSize = vton ? varDataTLen(data) : (varDataLen(data) + 1);

    // Reallocate buffer if actual data size exceeds allocated buffer
    if (tmp == NULL || actualSize > bufSize) {
      if (tmp != NULL) {
        taosMemoryFree(tmp);
      }
      tmp = taosMemoryMalloc(TMAX(bufSize, actualSize));
      if (tmp == NULL) {
        sclError("out of memory in vectorConvertFromVarData");
        SCL_ERR_JRET(terrno);
      }
      bufSize = TMAX(bufSize, actualSize);
    }

    if (vton) {
      (void)memcpy(tmp, data, varDataTLen(data));
    } else {
      if (TSDB_DATA_TYPE_VARCHAR == convertType || TSDB_DATA_TYPE_GEOMETRY == convertType ||
          TSDB_DATA_TYPE_VARBINARY == convertType) {
        (void)memcpy(tmp, varDataVal(data), varDataLen(data));
        tmp[varDataLen(data)] = 0;
      } else if (TSDB_DATA_TYPE_NCHAR == convertType) {
        // we need to convert it to native char string, and then perform the string to numeric data
        if (varDataLen(data) > bufSize) {
          sclError("castConvert convert buffer size too small");
          SCL_ERR_JRET(TSDB_CODE_APP_ERROR);
        }

        int len = taosUcs4ToMbs((TdUcs4 *)varDataVal(data), varDataLen(data), tmp, pCtx->pIn->charsetCxt);
        if (len < 0) {
          sclError("%s failed to convert NCHAR value to string, len:%d", __func__, (int32_t)varDataLen(data));
          SCL_ERR_JRET(TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR);
        }

        tmp[len] = 0;
      }
    }

    SCL_ERR_JRET((*func)(tmp, pCtx->pOut, i, overflow ? overflow + i : NULL));
  }

_return:
  if (tmp != NULL) {
    taosMemoryFreeClear(tmp);
  }
  SCL_RET(code);
}

int32_t getVectorDoubleValue_JSON(void *src, int32_t index, double *out, void *charsetCxt) {
  char *data = colDataGetVarData((SColumnInfoData *)src, index);
  *out = 0;
  if (*data == TSDB_DATA_TYPE_NULL) {
    SCL_RET(TSDB_CODE_SUCCESS);
  } else if (*data == TSDB_DATA_TYPE_NCHAR) {  // json inner type can not be BINARY
    SCL_ERR_RET(convertNcharToDouble(data + CHAR_BYTES, out, charsetCxt));
  } else if (tTagIsJson(data)) {
    SCL_ERR_RET(TSDB_CODE_QRY_JSON_NOT_SUPPORT_ERROR);
  } else {
    SCL_ERR_RET(convertNumberToNumber(data + CHAR_BYTES, out, *data, TSDB_DATA_TYPE_DOUBLE));
  }
  SCL_RET(TSDB_CODE_SUCCESS);
}

int32_t ncharTobinary(void *buf, void **out, void *charsetCxt) {  // todo need to remove , if tobinary is nchar
  int32_t inputLen = varDataTLen(buf);

  *out = taosMemoryCalloc(1, inputLen);
  if (NULL == *out) {
    sclError("charset:%s to %s. len:%d convert ncharTobinary failed, since memory alloc failed.",
             DEFAULT_UNICODE_ENCODEC, charsetCxt != NULL ? ((SConvInfo *)(charsetCxt))->charset : tsCharset,
             (int32_t)varDataLen(buf));
    SCL_ERR_RET(terrno);
  }
  int32_t len = taosUcs4ToMbs((TdUcs4 *)varDataVal(buf), varDataLen(buf), varDataVal(*out), charsetCxt);
  if (len < 0) {
    sclError("charset:%s to %s. len:%d convert ncharTobinary failed.", DEFAULT_UNICODE_ENCODEC,
             charsetCxt != NULL ? ((SConvInfo *)(charsetCxt))->charset : tsCharset, (int32_t)varDataLen(buf));
    taosMemoryFree(*out);
    SCL_ERR_RET(TSDB_CODE_SCALAR_CONVERT_NCHAR_ERROR);
  }
  varDataSetLen(*out, len);
  SCL_RET(TSDB_CODE_SUCCESS);
}

int32_t convertJsonValue(__compar_fn_t *fp, int32_t optr, int8_t typeLeft, int8_t typeRight, char **pLeftData,
                         char **pRightData, void *pLeftOut, void *pRightOut, bool *isNull, bool *freeLeft,
                         bool *freeRight, bool *result, void *charsetCxt) {
  *result = false;
  if (optr == OP_TYPE_JSON_CONTAINS) {
    *result = true;
    return TSDB_CODE_SUCCESS;
  }

  if (typeLeft != TSDB_DATA_TYPE_JSON && typeRight != TSDB_DATA_TYPE_JSON) {
    *result = true;
    return TSDB_CODE_SUCCESS;
  }

  if (typeLeft == TSDB_DATA_TYPE_JSON) {
    if (tTagIsJson(*pLeftData)) {
      *result = false;
      return TSDB_CODE_QRY_JSON_NOT_SUPPORT_ERROR;
    }
    typeLeft = **pLeftData;
    (*pLeftData)++;
  }
  if (typeRight == TSDB_DATA_TYPE_JSON) {
    if (tTagIsJson(*pRightData)) {
      *result = false;
      return TSDB_CODE_QRY_JSON_NOT_SUPPORT_ERROR;
    }
    typeRight = **pRightData;
    (*pRightData)++;
  }

  if (optr == OP_TYPE_LIKE || optr == OP_TYPE_NOT_LIKE || optr == OP_TYPE_MATCH || optr == OP_TYPE_NMATCH) {
    if (typeLeft != TSDB_DATA_TYPE_NCHAR && typeLeft != TSDB_DATA_TYPE_BINARY && typeLeft != TSDB_DATA_TYPE_GEOMETRY &&
        typeLeft != TSDB_DATA_TYPE_VARBINARY) {
      *result = false;
      return TSDB_CODE_SUCCESS;
    }
  }

  // if types can not comparable
  if ((IS_NUMERIC_TYPE(typeLeft) && !IS_NUMERIC_TYPE(typeRight)) ||
      (IS_NUMERIC_TYPE(typeRight) && !IS_NUMERIC_TYPE(typeLeft)) ||
      (IS_VAR_DATA_TYPE(typeLeft) && !IS_VAR_DATA_TYPE(typeRight)) ||
      (IS_VAR_DATA_TYPE(typeRight) && !IS_VAR_DATA_TYPE(typeLeft)) ||
      ((typeLeft == TSDB_DATA_TYPE_BOOL) && (typeRight != TSDB_DATA_TYPE_BOOL)) ||
      ((typeRight == TSDB_DATA_TYPE_BOOL) && (typeLeft != TSDB_DATA_TYPE_BOOL))) {
    *result = false;
    return TSDB_CODE_SUCCESS;
  }

  if (typeLeft == TSDB_DATA_TYPE_NULL || typeRight == TSDB_DATA_TYPE_NULL) {
    *isNull = true;
    *result = true;
    return TSDB_CODE_SUCCESS;
  }
  int8_t type = (int8_t)vectorGetConvertType(typeLeft, typeRight);
  if (type < 0) {
    sclError("unsupported conversion between %d and %d", typeLeft, typeRight);
    return TSDB_CODE_SCALAR_CONVERT_ERROR;
  }

  if (type == 0) {
    *result = true;
    SCL_RET(filterGetCompFunc(fp, typeLeft, optr));
  }

  SCL_ERR_RET(filterGetCompFunc(fp, type, optr));

  if (IS_NUMERIC_TYPE(type)) {
    if (typeLeft == TSDB_DATA_TYPE_NCHAR || typeLeft == TSDB_DATA_TYPE_VARCHAR || typeLeft == TSDB_DATA_TYPE_GEOMETRY) {
      *result = false;
      return TSDB_CODE_SUCCESS;
    } else if (typeLeft != type) {
      SCL_ERR_RET(convertNumberToNumber(*pLeftData, pLeftOut, typeLeft, type));
      *pLeftData = pLeftOut;
    }

    if (typeRight == TSDB_DATA_TYPE_NCHAR || typeRight == TSDB_DATA_TYPE_VARCHAR ||
        typeRight == TSDB_DATA_TYPE_GEOMETRY) {
      *result = false;
      return TSDB_CODE_SUCCESS;
    } else if (typeRight != type) {
      SCL_ERR_RET(convertNumberToNumber(*pRightData, pRightOut, typeRight, type));
      *pRightData = pRightOut;
    }
  } else if (type == TSDB_DATA_TYPE_BINARY || type == TSDB_DATA_TYPE_GEOMETRY) {
    if (typeLeft == TSDB_DATA_TYPE_NCHAR) {
      char *tmpLeft = NULL;
      SCL_ERR_RET(ncharTobinary(*pLeftData, (void *)&tmpLeft, charsetCxt));
      *pLeftData = tmpLeft;
      *freeLeft = true;
    }
    if (typeRight == TSDB_DATA_TYPE_NCHAR) {
      char *tmpRight = NULL;
      SCL_ERR_RET(ncharTobinary(*pRightData, (void *)&tmpRight, charsetCxt));
      *pRightData = tmpRight;
      *freeRight = true;
    }
  } else {
    *result = false;
    return TSDB_CODE_SUCCESS;
  }

  *result = true;
  return TSDB_CODE_SUCCESS;
}

int32_t vectorConvertToVarData(SSclVectorConvCtx *pCtx) {
  SColumnInfoData *pInputCol = pCtx->pIn->columnData;
  SColumnInfoData *pOutputCol = pCtx->pOut->columnData;
  char             tmp[128] = {0};

  if (IS_SIGNED_NUMERIC_TYPE(pCtx->inType) || pCtx->inType == TSDB_DATA_TYPE_BOOL ||
      pCtx->inType == TSDB_DATA_TYPE_TIMESTAMP) {
    for (int32_t i = pCtx->startIndex; i <= pCtx->endIndex; ++i) {
      if (colDataIsNull_f(pInputCol, i)) {
        colDataSetNULL(pOutputCol, i);
        continue;
      }

      int64_t value = 0;
      GET_TYPED_DATA(value, int64_t, pCtx->inType, colDataGetData(pInputCol, i),
                     typeGetTypeModFromColInfo(&pInputCol->info));
      int32_t len = snprintf(varDataVal(tmp), sizeof(tmp) - VARSTR_HEADER_SIZE, "%" PRId64, value);
      varDataLen(tmp) = len;
      if (pCtx->outType == TSDB_DATA_TYPE_NCHAR) {
        SCL_ERR_RET(varToNchar(tmp, pCtx->pOut, i, NULL));
      } else {
        SCL_ERR_RET(colDataSetVal(pOutputCol, i, (char *)tmp, false));
      }
    }
  } else if (IS_UNSIGNED_NUMERIC_TYPE(pCtx->inType)) {
    for (int32_t i = pCtx->startIndex; i <= pCtx->endIndex; ++i) {
      if (colDataIsNull_f(pInputCol, i)) {
        colDataSetNULL(pOutputCol, i);
        continue;
      }

      uint64_t value = 0;
      GET_TYPED_DATA(value, uint64_t, pCtx->inType, colDataGetData(pInputCol, i),
                     typeGetTypeModFromColInfo(&pInputCol->info));
      int32_t len = snprintf(varDataVal(tmp), sizeof(tmp) - VARSTR_HEADER_SIZE, "%" PRIu64, value);
      varDataLen(tmp) = len;
      if (pCtx->outType == TSDB_DATA_TYPE_NCHAR) {
        SCL_ERR_RET(varToNchar(tmp, pCtx->pOut, i, NULL));
      } else {
        SCL_ERR_RET(colDataSetVal(pOutputCol, i, (char *)tmp, false));
      }
    }
  } else if (IS_FLOAT_TYPE(pCtx->inType)) {
    for (int32_t i = pCtx->startIndex; i <= pCtx->endIndex; ++i) {
      if (colDataIsNull_f(pInputCol, i)) {
        colDataSetNULL(pOutputCol, i);
        continue;
      }

      double value = 0;
      GET_TYPED_DATA(value, double, pCtx->inType, colDataGetData(pInputCol, i),
                     typeGetTypeModFromColInfo(&pInputCol->info));
      int32_t len = snprintf(varDataVal(tmp), sizeof(tmp) - VARSTR_HEADER_SIZE, "%lf", value);
      varDataLen(tmp) = len;
      if (pCtx->outType == TSDB_DATA_TYPE_NCHAR) {
        SCL_ERR_RET(varToNchar(tmp, pCtx->pOut, i, NULL));
      } else {
        SCL_ERR_RET(colDataSetVal(pOutputCol, i, (char *)tmp, false));
      }
    }
  } else {
    sclError("unsupported input type: %d", pCtx->inType);
    return TSDB_CODE_APP_ERROR;
  }

  return TSDB_CODE_SUCCESS;
}

void vectorConvertCheckOverflow(SColumnInfoData *pInputCol, int16_t inType, int16_t outType, int8_t *overflow) {
  if (IS_SIGNED_NUMERIC_TYPE(outType)) {
    int64_t minValue = tDataTypes[outType].minValue;
    int64_t maxValue = tDataTypes[outType].maxValue;

    double value = 0;
    GET_TYPED_DATA(value, double, inType, colDataGetData(pInputCol, 0), typeGetTypeModFromColInfo(&pInputCol->info));

    if (value > maxValue) {
      *overflow = 1;
    } else if (value < minValue) {
      *overflow = -1;
    } else {
      *overflow = 0;
    }

    return;
  }

  if (IS_UNSIGNED_NUMERIC_TYPE(outType)) {
    uint64_t minValue = (uint64_t)tDataTypes[outType].minValue;
    uint64_t maxValue = (uint64_t)tDataTypes[outType].maxValue;

    double value = 0;
    GET_TYPED_DATA(value, double, inType, colDataGetData(pInputCol, 0), typeGetTypeModFromColInfo(&pInputCol->info));

    if (value > maxValue) {
      *overflow = 1;
    } else if (value < minValue) {
      *overflow = -1;
    } else {
      *overflow = 0;
    }

    return;
  }
}

// TODO opt performance
int32_t vectorConvertSingleColImpl(const SScalarParam *pIn, SScalarParam *pOut, int8_t *overflow, int32_t startIndex,
                                   int32_t numOfRows) {
  SColumnInfoData *pInputCol = pIn->columnData;
  SColumnInfoData *pOutputCol = pOut->columnData;

  if (NULL == pInputCol) {
    sclError("input column is NULL, hasHashParam: %d", pIn->hashParam.hasHashParam);
    return TSDB_CODE_APP_ERROR;
  }

  int32_t           rstart = (startIndex >= 0 && startIndex < pIn->numOfRows) ? startIndex : 0;
  int32_t           rend = numOfRows > 0 ? rstart + numOfRows - 1 : rstart + pIn->numOfRows - 1;
  SSclVectorConvCtx cCtx = {pIn, pOut, rstart, rend, pInputCol->info.type, pOutputCol->info.type};

  if (IS_VAR_DATA_TYPE(cCtx.inType)) {
    return vectorConvertFromVarData(&cCtx, overflow);
  }

  pOut->numOfRows = pIn->numOfRows;
  switch (cCtx.outType) {
    case TSDB_DATA_TYPE_BOOL: {
      for (int32_t i = cCtx.startIndex; i <= cCtx.endIndex; ++i) {
        if (colDataIsNull_f(pInputCol, i)) {
          colDataSetNULL(pOutputCol, i);
          continue;
        }

        if (overflow) {
          vectorConvertCheckOverflow(pInputCol, cCtx.inType, cCtx.outType, overflow + i);
        }

        bool value = 0;
        GET_TYPED_DATA(value, bool, cCtx.inType, colDataGetData(pInputCol, i),
                       typeGetTypeModFromColInfo(&pInputCol->info));
        colDataSetInt8(pOutputCol, i, (int8_t *)&value);
      }
      break;
    }
    case TSDB_DATA_TYPE_TINYINT: {
      for (int32_t i = cCtx.startIndex; i <= cCtx.endIndex; ++i) {
        if (colDataIsNull_f(pInputCol, i)) {
          colDataSetNULL(pOutputCol, i);
          continue;
        }

        if (overflow) {
          vectorConvertCheckOverflow(pInputCol, cCtx.inType, cCtx.outType, overflow + i);
        }

        int8_t value = 0;
        GET_TYPED_DATA(value, int8_t, cCtx.inType, colDataGetData(pInputCol, i),
                       typeGetTypeModFromColInfo(&pInputCol->info));
        colDataSetInt8(pOutputCol, i, (int8_t *)&value);
      }
      break;
    }
    case TSDB_DATA_TYPE_SMALLINT: {
      for (int32_t i = cCtx.startIndex; i <= cCtx.endIndex; ++i) {
        if (colDataIsNull_f(pInputCol, i)) {
          colDataSetNULL(pOutputCol, i);
          continue;
        }

        if (overflow) {
          vectorConvertCheckOverflow(pInputCol, cCtx.inType, cCtx.outType, overflow + i);
        }

        int16_t value = 0;
        GET_TYPED_DATA(value, int16_t, cCtx.inType, colDataGetData(pInputCol, i),
                       typeGetTypeModFromColInfo(&pInputCol->info));
        colDataSetInt16(pOutputCol, i, (int16_t *)&value);
      }
      break;
    }
    case TSDB_DATA_TYPE_INT: {
      for (int32_t i = cCtx.startIndex; i <= cCtx.endIndex; ++i) {
        if (colDataIsNull_f(pInputCol, i)) {
          colDataSetNULL(pOutputCol, i);
          continue;
        }

        if (overflow) {
          vectorConvertCheckOverflow(pInputCol, cCtx.inType, cCtx.outType, overflow + i);
        }

        int32_t value = 0;
        GET_TYPED_DATA(value, int32_t, cCtx.inType, colDataGetData(pInputCol, i),
                       typeGetTypeModFromColInfo(&pInputCol->info));
        colDataSetInt32(pOutputCol, i, (int32_t *)&value);
      }
      break;
    }
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP: {
      for (int32_t i = cCtx.startIndex; i <= cCtx.endIndex; ++i) {
        if (colDataIsNull_f(pInputCol, i)) {
          colDataSetNULL(pOutputCol, i);
          continue;
        }

        if (overflow) {
          vectorConvertCheckOverflow(pInputCol, cCtx.inType, cCtx.outType, overflow + i);
        }

        int64_t value = 0;
        GET_TYPED_DATA(value, int64_t, cCtx.inType, colDataGetData(pInputCol, i),
                       typeGetTypeModFromColInfo(&pInputCol->info));
        colDataSetInt64(pOutputCol, i, (int64_t *)&value);
      }
      break;
    }
    case TSDB_DATA_TYPE_UTINYINT: {
      for (int32_t i = cCtx.startIndex; i <= cCtx.endIndex; ++i) {
        if (colDataIsNull_f(pInputCol, i)) {
          colDataSetNULL(pOutputCol, i);
          continue;
        }

        if (overflow) {
          vectorConvertCheckOverflow(pInputCol, cCtx.inType, cCtx.outType, overflow + i);
        }

        uint8_t value = 0;
        GET_TYPED_DATA(value, uint8_t, cCtx.inType, colDataGetData(pInputCol, i),
                       typeGetTypeModFromColInfo(&pInputCol->info));
        colDataSetInt8(pOutputCol, i, (int8_t *)&value);
      }
      break;
    }
    case TSDB_DATA_TYPE_USMALLINT: {
      for (int32_t i = cCtx.startIndex; i <= cCtx.endIndex; ++i) {
        if (colDataIsNull_f(pInputCol, i)) {
          colDataSetNULL(pOutputCol, i);
          continue;
        }

        if (overflow) {
          vectorConvertCheckOverflow(pInputCol, cCtx.inType, cCtx.outType, overflow + i);
        }

        uint16_t value = 0;
        GET_TYPED_DATA(value, uint16_t, cCtx.inType, colDataGetData(pInputCol, i),
                       typeGetTypeModFromColInfo(&pInputCol->info));
        colDataSetInt16(pOutputCol, i, (int16_t *)&value);
      }
      break;
    }
    case TSDB_DATA_TYPE_UINT: {
      for (int32_t i = cCtx.startIndex; i <= cCtx.endIndex; ++i) {
        if (colDataIsNull_f(pInputCol, i)) {
          colDataSetNULL(pOutputCol, i);
          continue;
        }

        if (overflow) {
          vectorConvertCheckOverflow(pInputCol, cCtx.inType, cCtx.outType, overflow + i);
        }

        uint32_t value = 0;
        GET_TYPED_DATA(value, uint32_t, cCtx.inType, colDataGetData(pInputCol, i),
                       typeGetTypeModFromColInfo(&pInputCol->info));
        colDataSetInt32(pOutputCol, i, (int32_t *)&value);
      }
      break;
    }
    case TSDB_DATA_TYPE_UBIGINT: {
      for (int32_t i = cCtx.startIndex; i <= cCtx.endIndex; ++i) {
        if (colDataIsNull_f(pInputCol, i)) {
          colDataSetNULL(pOutputCol, i);
          continue;
        }

        if (overflow) {
          vectorConvertCheckOverflow(pInputCol, cCtx.inType, cCtx.outType, overflow + i);
        }

        uint64_t value = 0;
        GET_TYPED_DATA(value, uint64_t, cCtx.inType, colDataGetData(pInputCol, i),
                       typeGetTypeModFromColInfo(&pInputCol->info));
        colDataSetInt64(pOutputCol, i, (int64_t *)&value);
      }
      break;
    }
    case TSDB_DATA_TYPE_FLOAT: {
      for (int32_t i = cCtx.startIndex; i <= cCtx.endIndex; ++i) {
        if (colDataIsNull_f(pInputCol, i)) {
          colDataSetNULL(pOutputCol, i);
          continue;
        }

        float value = 0;
        GET_TYPED_DATA(value, float, cCtx.inType, colDataGetData(pInputCol, i),
                       typeGetTypeModFromColInfo(&pInputCol->info));
        colDataSetFloat(pOutputCol, i, (float *)&value);
      }
      break;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      for (int32_t i = cCtx.startIndex; i <= cCtx.endIndex; ++i) {
        if (colDataIsNull_f(pInputCol, i)) {
          colDataSetNULL(pOutputCol, i);
          continue;
        }

        double value = 0;
        GET_TYPED_DATA(value, double, cCtx.inType, colDataGetData(pInputCol, i),
                       typeGetTypeModFromColInfo(&pInputCol->info));
        colDataSetDouble(pOutputCol, i, (double *)&value);
      }
      break;
    }
    case TSDB_DATA_TYPE_BINARY:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_GEOMETRY: {
      return vectorConvertToVarData(&cCtx);
    }
    case TSDB_DATA_TYPE_DECIMAL: {
      for (int32_t i = cCtx.startIndex; i <= cCtx.endIndex; ++i) {
        if (colDataIsNull_f(pInputCol, i)) {
          colDataSetNULL(pOutputCol, i);
          continue;
        }

        Decimal   value = {0};
        SDataType inputType = GET_COL_DATA_TYPE(pInputCol->info), outputType = GET_COL_DATA_TYPE(pOutputCol->info);
        int32_t   code = convertToDecimal(colDataGetData(pInputCol, i), &inputType, &value, &outputType);
        if (TSDB_CODE_SUCCESS != code) return code;
        code = colDataSetVal(pOutputCol, i, (const char *)&value, false);
        if (TSDB_CODE_SUCCESS != code) return code;
      }
      break;
    }
    default:
      sclError("invalid convert output type:%d", cCtx.outType);
      return TSDB_CODE_APP_ERROR;
  }

  return TSDB_CODE_SUCCESS;
}

// Runtime mixed VARCHAR/NCHAR expressions intentionally use VARCHAR as their
// common type (the VARC/NCHA entry below is VARCHAR). NCHAR is encoded with the
// query charset, then equality and range operators use VARCHAR byte ordering.
// This preserves legacy VARCHAR semantics and avoids decoding arbitrary stored
// VARCHAR bytes. Column-to-literal filters are different: fltInitValFieldData()
// converts the literal once to the column type before rows are evaluated.
int8_t gConvertTypes[TSDB_DATA_TYPE_MAX][TSDB_DATA_TYPE_MAX] = {
    /*      NUL BOO TIN  SMA INT BIG FLO DOU VAR TIM NCH UTI USM UIN UBI JSO VAR DEC BLO MED GEO DEC64*/
    /*NULL*/ 0,  1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
    /*BOOL*/ 0,  0, 2, 3, 4, 5, 6, 7, 5, 9, 5,  11, 12, 13, 14, 0,  5,  17, -1, -1, -1, 17,
    /*TINY*/ 0,  0, 0, 3, 4, 5, 6, 7, 5, 9, 5,  3,  4,  5,  7,  0,  5,  17, -1, -1, -1, 17,
    /*SMAL*/ 0,  0, 0, 0, 4, 5, 6, 7, 5, 9, 5,  3,  4,  5,  7,  0,  5,  17, -1, -1, -1, 17,
    /*INT */ 0,  0, 0, 0, 0, 5, 6, 7, 5, 9, 5,  4,  4,  5,  7,  0,  5,  17, -1, -1, -1, 17,
    /*BIGI*/ 0,  0, 0, 0, 0, 0, 6, 7, 5, 9, 5,  5,  5,  5,  7,  0,  5,  17, -1, -1, -1, 17,
    /*FLOA*/ 0,  0, 0, 0, 0, 0, 0, 7, 6, 6, 6,  6,  6,  6,  6,  0,  6,  7,  -1, -1, -1, 7,
    /*DOUB*/ 0,  0, 0, 0, 0, 0, 0, 0, 7, 7, 7,  7,  7,  7,  7,  0,  7,  7,  -1, -1, -1, 7,
    /*VARC*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 9, 8,  7,  7,  7,  7,  0,  16, 7,  -1, -1, 20, 7,
    /*TIME*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 9,  9,  9,  9,  7,  0,  9,  17, -1, -1, -1, 17,
    /*NCHA*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  7,  7,  7,  7,  0,  16, 7,  -1, -1, -1, 7,
    /*UTIN*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  12, 13, 14, 0,  14, 17, -1, -1, -1, 17,
    /*USMA*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  13, 14, 0,  14, 17, -1, -1, -1, 17,
    /*UINT*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  14, 0,  14, 17, -1, -1, -1, 17,
    /*UBIG*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  0,  0,  14, 17, -1, -1, -1, 17,
    /*JSON*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  0,  0,  16, -1, -1, -1, -1, -1,
    /*VARB*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  0,  0,  0,  -1, -1, -1, -1, -1,
    /*DECI*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  0,  0,  0,  0,  -1, -1, -1, 17,
    /*BLOB*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  0,  0,  0,  0,  0,  -1, -1, -1,
    /*MEDB*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  0,  0,  0,  0,  0,  0,  -1, -1,
    /*GEOM*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  0,  0,  0,  0,  0,  0,  0,  -1,
    /*DEC64*/ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  0,  0,  0,  0,  0,  0,  0,  0,
};

int8_t gDisplyTypes[TSDB_DATA_TYPE_MAX][TSDB_DATA_TYPE_MAX] = {
    /*NULL BOOL TINY SMAL INT  BIGI FLOA DOUB VARC TIM NCHA UTIN USMA UINT UBIG JSON VARB DECI BLOB MEDB GEOM DEC64*/
    /*NULL*/ 0,  1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
    /*BOOL*/ 0,  1, 2, 3, 4, 5, 6, 7, 8, 5, 10, 11, 12, 13, 14, -1, -1, 17, -1, -1, -1, 17,
    /*TINY*/ 0,  0, 2, 3, 4, 5, 8, 8, 8, 5, 10, 3,  4,  5,  8,  -1, -1, 17, -1, -1, -1, 17,
    /*SMAL*/ 0,  0, 0, 3, 4, 5, 8, 8, 8, 5, 10, 3,  4,  5,  8,  -1, -1, 17, -1, -1, -1, 17,
    /*INT */ 0,  0, 0, 0, 4, 5, 8, 8, 8, 5, 10, 4,  4,  5,  8,  -1, -1, 17, -1, -1, -1, 17,
    /*BIGI*/ 0,  0, 0, 0, 0, 5, 8, 8, 8, 5, 10, 5,  5,  5,  8,  -1, -1, 17, -1, -1, -1, 17,
    /*FLOA*/ 0,  0, 0, 0, 0, 0, 6, 7, 8, 8, 10, 8,  8,  8,  8,  -1, -1, 7,  -1, -1, -1, 7,
    /*DOUB*/ 0,  0, 0, 0, 0, 0, 0, 7, 8, 8, 10, 8,  8,  8,  8,  -1, -1, 7,  -1, -1, -1, 7,
    /*VARC*/ 0,  0, 0, 0, 0, 0, 0, 0, 8, 8, 10, 8,  8,  8,  8,  -1, 16, 7,  -1, -1, -1, 7,
    /*TIME*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 9, 10, 5,  5,  5,  8,  -1, -1, 17, -1, -1, -1, 17,
    /*NCHA*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 10, 10, 10, 10, 10, -1, -1, 7,  -1, -1, -1, 7,
    /*UTINY*/ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  11, 12, 13, 14, -1, -1, 17, -1, -1, -1, 17,
    /*USMA*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  12, 13, 14, -1, -1, 17, -1, -1, -1, -1,
    /*UINT*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  13, 14, -1, -1, 17, -1, -1, -1, -1,
    /*UBIG*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  14, -1, -1, 17, -1, -1, -1, -1,
    /*JSON*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  0,  15, -1, -1, -1, -1, -1, -1,
    /*VARB*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  0,  0,  16, -1, -1, -1, -1, -1,
    /*DECI*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  0,  0,  0,  0,  -1, -1, -1, 17,
    /*BLOB*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  0,  0,  0,  0,  -1, -1, -1, -1,
    /*MEDB*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  0,  0,  0,  0,  0,  -1, -1, -1,
    /*GEOM*/ 0,  0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  0,  0,  0,  0,  0,  0,  20, -1,
    /*DEC64*/ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,  0,  0,  0,  0,  0,  0,  0,  0,  0,  20, 0,
};

int32_t vectorGetConvertType(int32_t type1, int32_t type2) {
  if (type1 == type2) {
    return 0;
  }

  if (type1 < type2) {
    return gConvertTypes[type1][type2];
  }

  return gConvertTypes[type2][type1];
}

STypeMod getConvertTypeMod(int32_t type, const SColumnInfo *pCol1, SScalarParam *param2) {
  SColumnInfo *pCol2 = param2->columnData ? &param2->columnData->info : NULL;

  if (!IS_DECIMAL_TYPE(type)) {
    return 0;
  }

  if (IS_DECIMAL_TYPE(pCol1->type)) {
    if (pCol2) {
      if (!IS_DECIMAL_TYPE(pCol2->type)) {
        return decimalCalcTypeMod(GET_DEICMAL_MAX_PRECISION(type), pCol1->scale);
      } else {
        return decimalCalcTypeMod(GET_DEICMAL_MAX_PRECISION(type), TMAX(pCol1->scale, pCol2->scale));
      }
    } else if (!param2->hashParam.hasHashParam || !IS_DECIMAL_TYPE(param2->hashParam.filterValueType)) {
      return decimalCalcTypeMod(GET_DEICMAL_MAX_PRECISION(type), pCol1->scale);
    } else {
      uint8_t scale2 = 0;
      decimalFromTypeMod(param2->hashParam.filterValueTypeMod, NULL, &scale2);
      return decimalCalcTypeMod(GET_DEICMAL_MAX_PRECISION(type), TMAX(pCol1->scale, scale2));
    }
  } else {
    if (pCol2 && IS_DECIMAL_TYPE(pCol2->type)) {
      return decimalCalcTypeMod(GET_DEICMAL_MAX_PRECISION(type), pCol2->scale);
    } else if (!pCol2 && param2->hashParam.hasHashParam && IS_DECIMAL_TYPE(param2->hashParam.filterValueType)) {
      uint8_t scale2 = 0;
      decimalFromTypeMod(param2->hashParam.filterValueTypeMod, NULL, &scale2);
      return decimalCalcTypeMod(GET_DEICMAL_MAX_PRECISION(type), scale2);
    }
  }

  return 0;
}

int32_t vectorConvertSingleCol(SScalarParam *input, SScalarParam *output, int32_t type, STypeMod typeMod,
                               int32_t startIndex, int32_t numOfRows) {
  if (input->columnData == NULL && input->hashParam.hasHashParam) {
    return TSDB_CODE_SUCCESS;
  }
  output->numOfRows = input->numOfRows;

  SDataType t = {.type = type};
  t.bytes = (IS_VAR_DATA_TYPE(t.type) && input->columnData) ? input->columnData->info.bytes : tDataTypes[type].bytes;
  if (IS_STR_DATA_BLOB(t.type)) {
    t.bytes = TMAX(t.bytes, (int32_t)BLOBSTR_HEADER_SIZE);
  } else if (IS_VAR_DATA_TYPE(t.type)) {
    t.bytes = TMAX(t.bytes, (int32_t)VARSTR_HEADER_SIZE);
  }
  t.precision =
      (IS_TIMESTAMP_TYPE(t.type) && input->columnData) ? input->columnData->info.precision : TSDB_TIME_PRECISION_MILLI;
  if (IS_DECIMAL_TYPE(type)) {
    extractTypeFromTypeMod(type, typeMod, &t.precision, &t.scale, NULL);
    // We do not change scale here for decimal types.
    if (IS_DECIMAL_TYPE(input->columnData->info.type)) t.scale = input->columnData->info.scale;
  }

  int32_t code = sclCreateColumnInfoData(&t, input->numOfRows, output);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  code = vectorConvertSingleColImpl(input, output, NULL, startIndex, numOfRows);
  if (code) {
    return code;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t vectorConvertCols(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pLeftOut, SScalarParam *pRightOut,
                          int32_t startIndex, int32_t numOfRows) {
  int32_t leftType = GET_PARAM_TYPE(pLeft);
  int32_t rightType = GET_PARAM_TYPE(pRight);
  if (leftType == rightType) {
    return TSDB_CODE_SUCCESS;
  }

  int8_t   type = 0;
  int32_t  code = 0;
  STypeMod outTypeMod = 0;

  SScalarParam *param1 = pLeft, *paramOut1 = pLeftOut;
  SScalarParam *param2 = pRight, *paramOut2 = pRightOut;

  type = vectorGetConvertType(GET_PARAM_TYPE(param1), GET_PARAM_TYPE(param2));
  if (0 == type) {
    return TSDB_CODE_SUCCESS;
  }
  if (-1 == type) {
    sclError("invalid convert type1:%d, type2:%d", GET_PARAM_TYPE(param1), GET_PARAM_TYPE(param2));
    terrno = TSDB_CODE_SCALAR_CONVERT_ERROR;
    return TSDB_CODE_SCALAR_CONVERT_ERROR;
  }
  outTypeMod = getConvertTypeMod(type, &param1->columnData->info, param2);

  if (type != GET_PARAM_TYPE(param1)) {
    SCL_ERR_RET(vectorConvertSingleCol(param1, paramOut1, type, outTypeMod, startIndex, numOfRows));
  }

  if (type != GET_PARAM_TYPE(param2)) {
    SCL_ERR_RET(vectorConvertSingleCol(param2, paramOut2, type, outTypeMod, startIndex, numOfRows));
  }

  return TSDB_CODE_SUCCESS;
}

enum {
  VECTOR_DO_CONVERT = 0x1,
  VECTOR_UN_CONVERT = 0x2,
};

// TODO not correct for descending order scan
static int32_t vectorMathAddHelper(SColumnInfoData *pLeftCol, SColumnInfoData *pRightCol, SColumnInfoData *pOutputCol,
                                   int32_t numOfRows, int32_t step, int32_t i, void *leftCharset, void *rightCharset) {
  _getDoubleValue_fn_t getVectorDoubleValueFnLeft;
  _getDoubleValue_fn_t getVectorDoubleValueFnRight;
  SCL_ERR_RET(getVectorDoubleValueFn(pLeftCol->info.type, &getVectorDoubleValueFnLeft));
  SCL_ERR_RET(getVectorDoubleValueFn(pRightCol->info.type, &getVectorDoubleValueFnRight));

  double *output = (double *)pOutputCol->pData;

  if (IS_HELPER_NULL(pRightCol, 0)) {  // Set pLeft->numOfRows NULL value
    colDataSetNNULL(pOutputCol, 0, numOfRows);
  } else {
    for (; i >= 0 && i < numOfRows; i += step, output += 1) {
      if (IS_HELPER_NULL(pLeftCol, i)) {
        colDataSetNULL(pOutputCol, i);
        continue;  // TODO set null or ignore
      }
      double leftRes = 0;
      double rightRes = 0;
      SCL_ERR_RET(getVectorDoubleValueFnLeft(LEFT_COL, i, &leftRes, leftCharset));
      SCL_ERR_RET(getVectorDoubleValueFnRight(RIGHT_COL, 0, &rightRes, rightCharset));
      *output = leftRes + rightRes;
    }
  }
  SCL_RET(TSDB_CODE_SUCCESS);
}

static int32_t vectorMathTsAddHelper(SColumnInfoData *pLeftCol, SColumnInfoData *pRightCol, SColumnInfoData *pOutputCol,
                                     int32_t numOfRows, int32_t step, int32_t i, timezone_t tz, void *leftCharset, void *rightCharset) {
  _getBigintValue_fn_t getVectorBigintValueFnLeft;
  _getBigintValue_fn_t getVectorBigintValueFnRight;
  SCL_ERR_RET(getVectorBigintValueFn(pLeftCol->info.type, &getVectorBigintValueFnLeft));
  SCL_ERR_RET(getVectorBigintValueFn(pRightCol->info.type, &getVectorBigintValueFnRight));
  int64_t *output = (int64_t *)pOutputCol->pData;

  if (IS_HELPER_NULL(pRightCol, 0)) {  // Set pLeft->numOfRows NULL value
    colDataSetNNULL(pOutputCol, 0, numOfRows);
  } else {
    for (; i >= 0 && i < numOfRows; i += step, output += 1) {
      if (IS_HELPER_NULL(pLeftCol, i)) {
        colDataSetNULL(pOutputCol, i);
        continue;  // TODO set null or ignore
      }
      int64_t leftRes = 0;
      int64_t rightRes = 0;
      SCL_ERR_RET(getVectorBigintValueFnLeft(pLeftCol->pData, i, &leftRes, leftCharset));
      SCL_ERR_RET(getVectorBigintValueFnRight(pRightCol->pData, 0, &rightRes, rightCharset));
      *output = taosTimeAdd(leftRes, rightRes, pRightCol->info.scale, pRightCol->info.precision, tz);
    }
  }
  SCL_RET(TSDB_CODE_SUCCESS);
}

static int32_t vectorConvertVarToDouble(SScalarParam *pInput, int32_t *converted, SColumnInfoData **pOutputCol) {
  SScalarParam     output = {0};
  SColumnInfoData *pCol = pInput->columnData;
  int32_t          code = TSDB_CODE_SUCCESS;
  *pOutputCol = NULL;
  bool isVarChar = IS_VAR_DATA_TYPE(pCol->info.type) && pCol->info.type != TSDB_DATA_TYPE_JSON &&
                   pCol->info.type != TSDB_DATA_TYPE_VARBINARY && !IS_STR_DATA_BLOB(pCol->info.type);
  if (isVarChar || IS_DECIMAL_TYPE(pCol->info.type)) {
    SCL_ERR_RET(vectorConvertSingleCol(pInput, &output, TSDB_DATA_TYPE_DOUBLE, 0, -1, -1));
    *converted = VECTOR_DO_CONVERT;
    *pOutputCol = output.columnData;
    SCL_RET(code);
  }

  *converted = VECTOR_UN_CONVERT;
  *pOutputCol = pInput->columnData;
  SCL_RET(TSDB_CODE_SUCCESS);
}

static void doReleaseVec(SColumnInfoData *pCol, int32_t type) {
  if (type == VECTOR_DO_CONVERT) {
    colDataDestroy(pCol);
    taosMemoryFree(pCol);
  }
}

int32_t vectorMathAdd(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SColumnInfoData *pOutputCol = pOut->columnData;

  int32_t i = ((_ord) == TSDB_ORDER_ASC) ? 0 : TMAX(pLeft->numOfRows, pRight->numOfRows) - 1;
  int32_t step = ((_ord) == TSDB_ORDER_ASC) ? 1 : -1;

  pOut->numOfRows = TMAX(pLeft->numOfRows, pRight->numOfRows);

  int32_t          code = TSDB_CODE_SUCCESS;
  int32_t          leftConvert = 0, rightConvert = 0;
  SColumnInfoData *pLeftCol = pLeft->columnData;
  SColumnInfoData *pRightCol = pRight->columnData;
  if (pOutputCol->info.type == TSDB_DATA_TYPE_TIMESTAMP) {  // timestamp plus duration
    int64_t             *output = (int64_t *)pOutputCol->pData;
    _getBigintValue_fn_t getVectorBigintValueFnLeft;
    _getBigintValue_fn_t getVectorBigintValueFnRight;
    SCL_ERR_JRET(getVectorBigintValueFn(pLeftCol->info.type, &getVectorBigintValueFnLeft));
    SCL_ERR_JRET(getVectorBigintValueFn(pRightCol->info.type, &getVectorBigintValueFnRight));

    if (pLeft->numOfRows == 1 && pRight->numOfRows == 1) {
      if (GET_PARAM_TYPE(pLeft) == TSDB_DATA_TYPE_TIMESTAMP) {
        SCL_ERR_JRET(vectorMathTsAddHelper(pLeftCol, pRightCol, pOutputCol, pRight->numOfRows, step, i, pLeft->tz, pLeft->charsetCxt, pRight->charsetCxt));
      } else {
        SCL_ERR_JRET(vectorMathTsAddHelper(pRightCol, pLeftCol, pOutputCol, pRight->numOfRows, step, i, pLeft->tz, pRight->charsetCxt, pLeft->charsetCxt));
      }
    } else if (pLeft->numOfRows == 1) {
      SCL_ERR_JRET(vectorMathTsAddHelper(pRightCol, pLeftCol, pOutputCol, pRight->numOfRows, step, i, pLeft->tz, pRight->charsetCxt, pLeft->charsetCxt));
    } else if (pRight->numOfRows == 1) {
      SCL_ERR_JRET(vectorMathTsAddHelper(pLeftCol, pRightCol, pOutputCol, pLeft->numOfRows, step, i, pLeft->tz, pLeft->charsetCxt, pRight->charsetCxt));
    } else if (pLeft->numOfRows == pRight->numOfRows) {
      for (; i < pRight->numOfRows && i >= 0; i += step, output += 1) {
        if (IS_NULL) {
          colDataSetNULL(pOutputCol, i);
          continue;  // TODO set null or ignore
        }
        int64_t leftRes = 0;
        int64_t rightRes = 0;
        SCL_ERR_JRET(getVectorBigintValueFnLeft(pLeftCol->pData, i, &leftRes, pLeft->charsetCxt));
        SCL_ERR_JRET(getVectorBigintValueFnRight(pRightCol->pData, i, &rightRes, pRight->charsetCxt));
        *output = leftRes + rightRes;
      }
    }
  } else if (IS_DECIMAL_TYPE(pOutputCol->info.type)) {
    SCL_ERR_JRET(vectorMathBinaryOpForDecimal(pLeft, pRight, pOut, step, i, OP_TYPE_ADD));
  } else {
    SCL_ERR_JRET(vectorConvertVarToDouble(pLeft, &leftConvert, &pLeftCol));
    SCL_ERR_JRET(vectorConvertVarToDouble(pRight, &rightConvert, &pRightCol));
    double              *output = (double *)pOutputCol->pData;
    _getDoubleValue_fn_t getVectorDoubleValueFnLeft;
    _getDoubleValue_fn_t getVectorDoubleValueFnRight;
    SCL_ERR_JRET(getVectorDoubleValueFn(pLeftCol->info.type, &getVectorDoubleValueFnLeft));
    SCL_ERR_JRET(getVectorDoubleValueFn(pRightCol->info.type, &getVectorDoubleValueFnRight));
    if (pLeft->numOfRows == pRight->numOfRows) {
      for (; i < pRight->numOfRows && i >= 0; i += step, output += 1) {
        if (IS_NULL) {
          colDataSetNULL(pOutputCol, i);
          continue;  // TODO set null or ignore
        }
        double leftRes = 0;
        double rightRes = 0;
        SCL_ERR_JRET(getVectorDoubleValueFnLeft(LEFT_COL, i, &leftRes, pLeft->charsetCxt));
        SCL_ERR_JRET(getVectorDoubleValueFnRight(RIGHT_COL, i, &rightRes, pRight->charsetCxt));
        *output = leftRes + rightRes;
      }
    } else if (pLeft->numOfRows == 1) {
      SCL_ERR_JRET(vectorMathAddHelper(pRightCol, pLeftCol, pOutputCol, pRight->numOfRows, step, i, pRight->charsetCxt, pLeft->charsetCxt));
    } else if (pRight->numOfRows == 1) {
      SCL_ERR_JRET(vectorMathAddHelper(pLeftCol, pRightCol, pOutputCol, pLeft->numOfRows, step, i, pLeft->charsetCxt, pRight->charsetCxt));
    }
  }

_return:
  doReleaseVec(pLeftCol, leftConvert);
  doReleaseVec(pRightCol, rightConvert);
  SCL_RET(code);
}

// TODO not correct for descending order scan
static int32_t vectorMathSubHelper(SColumnInfoData *pLeftCol, SColumnInfoData *pRightCol, SColumnInfoData *pOutputCol,
                                   int32_t numOfRows, int32_t step, int32_t factor, int32_t i, void *leftCharset, void *rightCharset) {
  _getDoubleValue_fn_t getVectorDoubleValueFnLeft;
  _getDoubleValue_fn_t getVectorDoubleValueFnRight;
  SCL_ERR_RET(getVectorDoubleValueFn(pLeftCol->info.type, &getVectorDoubleValueFnLeft));
  SCL_ERR_RET(getVectorDoubleValueFn(pRightCol->info.type, &getVectorDoubleValueFnRight));

  double *output = (double *)pOutputCol->pData;

  if (IS_HELPER_NULL(pRightCol, 0)) {  // Set pLeft->numOfRows NULL value
    colDataSetNNULL(pOutputCol, 0, numOfRows);
  } else {
    for (; i >= 0 && i < numOfRows; i += step, output += 1) {
      if (IS_HELPER_NULL(pLeftCol, i)) {
        colDataSetNULL(pOutputCol, i);
        continue;  // TODO set null or ignore
      }
      double leftRes = 0;
      double rightRes = 0;
      SCL_ERR_RET(getVectorDoubleValueFnLeft(LEFT_COL, i, &leftRes, leftCharset));
      SCL_ERR_RET(getVectorDoubleValueFnRight(RIGHT_COL, 0, &rightRes, rightCharset));
      *output = (leftRes - rightRes) * factor;
    }
  }
  SCL_RET(TSDB_CODE_SUCCESS);
}

static int32_t vectorMathTsSubHelper(SColumnInfoData *pLeftCol, SColumnInfoData *pRightCol, SColumnInfoData *pOutputCol,
                                     int32_t numOfRows, int32_t step, int32_t factor, int32_t i, timezone_t tz, void *leftCharset, void *rightCharset) {
  _getBigintValue_fn_t getVectorBigintValueFnLeft;
  _getBigintValue_fn_t getVectorBigintValueFnRight;
  SCL_ERR_RET(getVectorBigintValueFn(pLeftCol->info.type, &getVectorBigintValueFnLeft));
  SCL_ERR_RET(getVectorBigintValueFn(pRightCol->info.type, &getVectorBigintValueFnRight));

  int64_t *output = (int64_t *)pOutputCol->pData;

  if (IS_HELPER_NULL(pRightCol, 0)) {  // Set pLeft->numOfRows NULL value
    colDataSetNNULL(pOutputCol, 0, numOfRows);
  } else {
    for (; i >= 0 && i < numOfRows; i += step, output += 1) {
      if (IS_HELPER_NULL(pLeftCol, i)) {
        colDataSetNULL(pOutputCol, i);
        continue;  // TODO set null or ignore
      }
      int64_t leftRes = 0;
      int64_t rightRes = 0;
      SCL_ERR_RET(getVectorBigintValueFnLeft(pLeftCol->pData, i, &leftRes, leftCharset));
      SCL_ERR_RET(getVectorBigintValueFnRight(pRightCol->pData, 0, &rightRes, rightCharset));
      *output = taosTimeAdd(leftRes, -rightRes, pRightCol->info.scale, pRightCol->info.precision, tz) * factor;
    }
  }
  SCL_RET(TSDB_CODE_SUCCESS);
}

int32_t vectorMathSub(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SColumnInfoData *pOutputCol = pOut->columnData;

  pOut->numOfRows = TMAX(pLeft->numOfRows, pRight->numOfRows);

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t i = ((_ord) == TSDB_ORDER_ASC) ? 0 : TMAX(pLeft->numOfRows, pRight->numOfRows) - 1;
  int32_t step = ((_ord) == TSDB_ORDER_ASC) ? 1 : -1;

  int32_t          leftConvert = 0, rightConvert = 0;
  SColumnInfoData *pLeftCol = NULL;
  SColumnInfoData *pRightCol = NULL;

  if (pOutputCol->info.type == TSDB_DATA_TYPE_TIMESTAMP) {  // timestamp minus duration
    SCL_ERR_JRET(vectorConvertVarToDouble(pLeft, &leftConvert, &pLeftCol));
    SCL_ERR_JRET(vectorConvertVarToDouble(pRight, &rightConvert, &pRightCol));
    int64_t             *output = (int64_t *)pOutputCol->pData;
    _getBigintValue_fn_t getVectorBigintValueFnLeft;
    _getBigintValue_fn_t getVectorBigintValueFnRight;
    SCL_ERR_JRET(getVectorBigintValueFn(pLeftCol->info.type, &getVectorBigintValueFnLeft));
    SCL_ERR_JRET(getVectorBigintValueFn(pRightCol->info.type, &getVectorBigintValueFnRight));

    if (pLeft->numOfRows == 1 && pRight->numOfRows == 1) {
      SCL_ERR_JRET(vectorMathTsSubHelper(pLeftCol, pRightCol, pOutputCol, pLeft->numOfRows, step, 1, i, pLeft->tz, pLeft->charsetCxt, pRight->charsetCxt));
    } else if (pLeft->numOfRows == 1) {
      SCL_ERR_JRET(vectorMathTsSubHelper(pRightCol, pLeftCol, pOutputCol, pRight->numOfRows, step, -1, i, pLeft->tz, pRight->charsetCxt, pLeft->charsetCxt));
    } else if (pRight->numOfRows == 1) {
      SCL_ERR_JRET(vectorMathTsSubHelper(pLeftCol, pRightCol, pOutputCol, pLeft->numOfRows, step, 1, i, pLeft->tz, pLeft->charsetCxt, pRight->charsetCxt));
    } else if (pLeft->numOfRows == pRight->numOfRows) {
      for (; i < pRight->numOfRows && i >= 0; i += step, output += 1) {
        if (IS_NULL) {
          colDataSetNULL(pOutputCol, i);
          continue;  // TODO set null or ignore
        }
        int64_t leftRes = 0;
        int64_t rightRes = 0;
        SCL_ERR_JRET(getVectorBigintValueFnLeft(pLeftCol->pData, i, &leftRes, pLeft->charsetCxt));
        SCL_ERR_JRET(getVectorBigintValueFnRight(pRightCol->pData, i, &rightRes, pRight->charsetCxt));
        *output = leftRes - rightRes;
      }
    }
  } else if (pOutputCol->info.type == TSDB_DATA_TYPE_DECIMAL) {
    SCL_ERR_JRET(vectorMathBinaryOpForDecimal(pLeft, pRight, pOut, step, i, OP_TYPE_SUB));
  } else {
    SCL_ERR_JRET(vectorConvertVarToDouble(pLeft, &leftConvert, &pLeftCol));
    SCL_ERR_JRET(vectorConvertVarToDouble(pRight, &rightConvert, &pRightCol));
    double              *output = (double *)pOutputCol->pData;
    _getDoubleValue_fn_t getVectorDoubleValueFnLeft;
    _getDoubleValue_fn_t getVectorDoubleValueFnRight;
    SCL_ERR_JRET(getVectorDoubleValueFn(pLeftCol->info.type, &getVectorDoubleValueFnLeft));
    SCL_ERR_JRET(getVectorDoubleValueFn(pRightCol->info.type, &getVectorDoubleValueFnRight));

    if (pLeft->numOfRows == pRight->numOfRows) {
      for (; i < pRight->numOfRows && i >= 0; i += step, output += 1) {
        if (IS_NULL) {
          colDataSetNULL(pOutputCol, i);
          continue;  // TODO set null or ignore
        }
        double leftRes = 0;
        double rightRes = 0;
        SCL_ERR_JRET(getVectorDoubleValueFnLeft(LEFT_COL, i, &leftRes, pLeft->charsetCxt));
        SCL_ERR_JRET(getVectorDoubleValueFnRight(RIGHT_COL, i, &rightRes, pRight->charsetCxt));
        *output = leftRes - rightRes;
      }
    } else if (pLeft->numOfRows == 1) {
      SCL_ERR_JRET(vectorMathSubHelper(pRightCol, pLeftCol, pOutputCol, pRight->numOfRows, step, -1, i, pRight->charsetCxt, pLeft->charsetCxt));
    } else if (pRight->numOfRows == 1) {
      SCL_ERR_JRET(vectorMathSubHelper(pLeftCol, pRightCol, pOutputCol, pLeft->numOfRows, step, 1, i, pLeft->charsetCxt, pRight->charsetCxt));
    }
  }

_return:
  doReleaseVec(pLeftCol, leftConvert);
  doReleaseVec(pRightCol, rightConvert);
  SCL_RET(code);
}

// TODO not correct for descending order scan
static int32_t vectorMathMultiplyHelper(SColumnInfoData *pLeftCol, SColumnInfoData *pRightCol,
                                        SColumnInfoData *pOutputCol, int32_t numOfRows, int32_t step, int32_t i, void *leftCharset, void *rightCharset) {
  _getDoubleValue_fn_t getVectorDoubleValueFnLeft;
  _getDoubleValue_fn_t getVectorDoubleValueFnRight;
  SCL_ERR_RET(getVectorDoubleValueFn(pLeftCol->info.type, &getVectorDoubleValueFnLeft));
  SCL_ERR_RET(getVectorDoubleValueFn(pRightCol->info.type, &getVectorDoubleValueFnRight));

  double *output = (double *)pOutputCol->pData;

  if (IS_HELPER_NULL(pRightCol, 0)) {  // Set pLeft->numOfRows NULL value
    colDataSetNNULL(pOutputCol, 0, numOfRows);
  } else {
    for (; i >= 0 && i < numOfRows; i += step, output += 1) {
      if (IS_HELPER_NULL(pLeftCol, i)) {
        colDataSetNULL(pOutputCol, i);
        continue;  // TODO set null or ignore
      }
      double leftRes = 0;
      double rightRes = 0;
      SCL_ERR_RET(getVectorDoubleValueFnLeft(LEFT_COL, i, &leftRes, leftCharset));
      SCL_ERR_RET(getVectorDoubleValueFnRight(RIGHT_COL, 0, &rightRes, rightCharset));
      *output = leftRes * rightRes;
    }
  }
  SCL_RET(TSDB_CODE_SUCCESS);
}

int32_t vectorMathMultiply(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SColumnInfoData *pOutputCol = pOut->columnData;
  pOut->numOfRows = TMAX(pLeft->numOfRows, pRight->numOfRows);

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t i = ((_ord) == TSDB_ORDER_ASC) ? 0 : TMAX(pLeft->numOfRows, pRight->numOfRows) - 1;
  int32_t step = ((_ord) == TSDB_ORDER_ASC) ? 1 : -1;

  int32_t          leftConvert = 0, rightConvert = 0;
  SColumnInfoData *pLeftCol = NULL;
  SColumnInfoData *pRightCol = NULL;
  if (pOutputCol->info.type == TSDB_DATA_TYPE_DECIMAL) {
    SCL_ERR_JRET(vectorMathBinaryOpForDecimal(pLeft, pRight, pOut, step, i, OP_TYPE_MULTI));
  } else {
    SCL_ERR_JRET(vectorConvertVarToDouble(pLeft, &leftConvert, &pLeftCol));
    SCL_ERR_JRET(vectorConvertVarToDouble(pRight, &rightConvert, &pRightCol));

    _getDoubleValue_fn_t getVectorDoubleValueFnLeft;
    _getDoubleValue_fn_t getVectorDoubleValueFnRight;
    SCL_ERR_JRET(getVectorDoubleValueFn(pLeftCol->info.type, &getVectorDoubleValueFnLeft));
    SCL_ERR_JRET(getVectorDoubleValueFn(pRightCol->info.type, &getVectorDoubleValueFnRight));

    double *output = (double *)pOutputCol->pData;
    if (pLeft->numOfRows == pRight->numOfRows) {
      for (; i < pRight->numOfRows && i >= 0; i += step, output += 1) {
        if (IS_NULL) {
          colDataSetNULL(pOutputCol, i);
          continue;  // TODO set null or ignore
        }
        double leftRes = 0;
        double rightRes = 0;
        SCL_ERR_JRET(getVectorDoubleValueFnLeft(LEFT_COL, i, &leftRes, pLeft->charsetCxt));
        SCL_ERR_JRET(getVectorDoubleValueFnRight(RIGHT_COL, i, &rightRes, pRight->charsetCxt));
        *output = leftRes * rightRes;
      }
    } else if (pLeft->numOfRows == 1) {
      SCL_ERR_JRET(vectorMathMultiplyHelper(pRightCol, pLeftCol, pOutputCol, pRight->numOfRows, step, i, pRight->charsetCxt, pLeft->charsetCxt));
    } else if (pRight->numOfRows == 1) {
      SCL_ERR_JRET(vectorMathMultiplyHelper(pLeftCol, pRightCol, pOutputCol, pLeft->numOfRows, step, i, pLeft->charsetCxt, pRight->charsetCxt));
    }
  }

_return:
  doReleaseVec(pLeftCol, leftConvert);
  doReleaseVec(pRightCol, rightConvert);
  SCL_RET(code);
}

int32_t vectorMathDivide(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SColumnInfoData *pOutputCol = pOut->columnData;
  pOut->numOfRows = TMAX(pLeft->numOfRows, pRight->numOfRows);

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t i = ((_ord) == TSDB_ORDER_ASC) ? 0 : TMAX(pLeft->numOfRows, pRight->numOfRows) - 1;
  int32_t step = ((_ord) == TSDB_ORDER_ASC) ? 1 : -1;

  int32_t          leftConvert = 0, rightConvert = 0;
  SColumnInfoData *pLeftCol = NULL;
  SColumnInfoData *pRightCol = NULL;
  if (pOutputCol->info.type == TSDB_DATA_TYPE_DECIMAL) {
    SCL_ERR_JRET(vectorMathBinaryOpForDecimal(pLeft, pRight, pOut, step, i, OP_TYPE_DIV));
  } else {
    SCL_ERR_JRET(vectorConvertVarToDouble(pLeft, &leftConvert, &pLeftCol));
    SCL_ERR_JRET(vectorConvertVarToDouble(pRight, &rightConvert, &pRightCol));

    _getDoubleValue_fn_t getVectorDoubleValueFnLeft;
    _getDoubleValue_fn_t getVectorDoubleValueFnRight;
    SCL_ERR_JRET(getVectorDoubleValueFn(pLeftCol->info.type, &getVectorDoubleValueFnLeft));
    SCL_ERR_JRET(getVectorDoubleValueFn(pRightCol->info.type, &getVectorDoubleValueFnRight));

    double *output = (double *)pOutputCol->pData;
    if (pLeft->numOfRows == pRight->numOfRows) {
      for (; i < pRight->numOfRows && i >= 0; i += step, output += 1) {
        if (IS_NULL) {  // divide by 0 check
          colDataSetNULL(pOutputCol, i);
          continue;
        }
        double rightRes = 0;
        SCL_ERR_JRET((getVectorDoubleValueFnRight(RIGHT_COL, i, &rightRes, pRight->charsetCxt)));
        if (rightRes == 0) {
          colDataSetNULL(pOutputCol, i);
          continue;
        }
        double leftRes = 0;
        SCL_ERR_JRET(getVectorDoubleValueFnLeft(LEFT_COL, i, &leftRes, pLeft->charsetCxt));
        *output = leftRes / rightRes;
      }
    } else if (pLeft->numOfRows == 1) {
      if (IS_HELPER_NULL(pLeftCol, 0)) {  // Set pLeft->numOfRows NULL value
        colDataSetNNULL(pOutputCol, 0, pRight->numOfRows);
      } else {
        for (; i >= 0 && i < pRight->numOfRows; i += step, output += 1) {
          if (IS_HELPER_NULL(pRightCol, i)) {  // divide by 0 check
            colDataSetNULL(pOutputCol, i);
            continue;
          }
          double rightRes = 0;
          SCL_ERR_JRET((getVectorDoubleValueFnRight(RIGHT_COL, i, &rightRes, pRight->charsetCxt)));
          if (rightRes == 0) {
            colDataSetNULL(pOutputCol, i);
            continue;
          }
          double leftRes = 0;
          SCL_ERR_JRET(getVectorDoubleValueFnLeft(LEFT_COL, 0, &leftRes, pLeft->charsetCxt));
          *output = leftRes / rightRes;
        }
      }
    } else if (pRight->numOfRows == 1) {
      if (IS_HELPER_NULL(pRightCol, 0)) {  // Set pLeft->numOfRows NULL value (divde by 0 check)
        colDataSetNNULL(pOutputCol, 0, pLeft->numOfRows);
      } else {
        double rightRes = 0;
        SCL_ERR_JRET((getVectorDoubleValueFnRight(RIGHT_COL, 0, &rightRes, pRight->charsetCxt)));
        if (rightRes == 0) {
          colDataSetNNULL(pOutputCol, 0, pLeft->numOfRows);
        } else {
          for (; i >= 0 && i < pLeft->numOfRows; i += step, output += 1) {
            if (IS_HELPER_NULL(pLeftCol, i)) {
              colDataSetNULL(pOutputCol, i);
              continue;
            }
            double leftRes = 0;
            SCL_ERR_JRET(getVectorDoubleValueFnLeft(LEFT_COL, i, &leftRes, pLeft->charsetCxt));
            *output = leftRes / rightRes;
          }
        }
      }
    }
  }

_return:
  doReleaseVec(pLeftCol, leftConvert);
  doReleaseVec(pRightCol, rightConvert);
  SCL_RET(code);
}

int32_t vectorMathRemainder(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SColumnInfoData *pOutputCol = pOut->columnData;
  pOut->numOfRows = TMAX(pLeft->numOfRows, pRight->numOfRows);

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t i = ((_ord) == TSDB_ORDER_ASC) ? 0 : TMAX(pLeft->numOfRows, pRight->numOfRows) - 1;
  int32_t step = ((_ord) == TSDB_ORDER_ASC) ? 1 : -1;

  int32_t          leftConvert = 0, rightConvert = 0;
  SColumnInfoData *pLeftCol = NULL;
  SColumnInfoData *pRightCol = NULL;
  if (pOutputCol->info.type == TSDB_DATA_TYPE_DECIMAL) {
    SCL_ERR_JRET(vectorMathBinaryOpForDecimal(pLeft, pRight, pOut, step, i, OP_TYPE_REM));
  } else {
    SCL_ERR_JRET(vectorConvertVarToDouble(pLeft, &leftConvert, &pLeftCol));
    SCL_ERR_JRET(vectorConvertVarToDouble(pRight, &rightConvert, &pRightCol));

    _getDoubleValue_fn_t getVectorDoubleValueFnLeft;
    _getDoubleValue_fn_t getVectorDoubleValueFnRight;
    SCL_ERR_JRET(getVectorDoubleValueFn(pLeftCol->info.type, &getVectorDoubleValueFnLeft));
    SCL_ERR_JRET(getVectorDoubleValueFn(pRightCol->info.type, &getVectorDoubleValueFnRight));

    double *output = (double *)pOutputCol->pData;

    int32_t numOfRows = TMAX(pLeft->numOfRows, pRight->numOfRows);
    for (; i < numOfRows && i >= 0; i += step, output += 1) {
      int32_t leftidx = pLeft->numOfRows == 1 ? 0 : i;
      int32_t rightidx = pRight->numOfRows == 1 ? 0 : i;
      if (IS_HELPER_NULL(pLeftCol, leftidx) || IS_HELPER_NULL(pRightCol, rightidx)) {
        colDataSetNULL(pOutputCol, i);
        continue;
      }

      double lx = 0;
      double rx = 0;
      SCL_ERR_JRET(getVectorDoubleValueFnLeft(LEFT_COL, leftidx, &lx, pLeft->charsetCxt));
      SCL_ERR_JRET(getVectorDoubleValueFnRight(RIGHT_COL, rightidx, &rx, pRight->charsetCxt));
      if (isnan(lx) || isinf(lx) || isnan(rx) || isinf(rx) || FLT_EQUAL(rx, 0)) {
        colDataSetNULL(pOutputCol, i);
        continue;
      }

      *output = lx - ((int64_t)(lx / rx)) * rx;
    }
  }
_return:
  doReleaseVec(pLeftCol, leftConvert);
  doReleaseVec(pRightCol, rightConvert);
  SCL_RET(code);
}

int32_t vectorMathMinus(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SColumnInfoData *pOutputCol = pOut->columnData;

  pOut->numOfRows = pLeft->numOfRows;

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t i = ((_ord) == TSDB_ORDER_ASC) ? 0 : (pLeft->numOfRows - 1);
  int32_t step = ((_ord) == TSDB_ORDER_ASC) ? 1 : -1;

  int32_t          leftConvert = 0;
  SColumnInfoData *pLeftCol = NULL;
  if (IS_DECIMAL_TYPE(pOutputCol->info.type)) {
    SCL_ERR_JRET(vectorMathUnaryOpForDecimal(pLeft, pOut, step, i, OP_TYPE_MINUS));
  } else {
    SCL_ERR_JRET(vectorConvertVarToDouble(pLeft, &leftConvert, &pLeftCol));

    _getDoubleValue_fn_t getVectorDoubleValueFnLeft;
    SCL_ERR_JRET(getVectorDoubleValueFn(pLeftCol->info.type, &getVectorDoubleValueFnLeft));

    double *output = (double *)pOutputCol->pData;
    for (; i < pLeft->numOfRows && i >= 0; i += step, output += 1) {
      if (IS_HELPER_NULL(pLeftCol, i)) {
        colDataSetNULL(pOutputCol, i);
        continue;
      }
      double result = 0;
      SCL_ERR_JRET(getVectorDoubleValueFnLeft(LEFT_COL, i, &result, pLeft->charsetCxt));
      *output = (result == 0) ? 0 : -result;
    }
  }

_return:
  doReleaseVec(pLeftCol, leftConvert);
  SCL_RET(code);
}

int32_t vectorAssign(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SColumnInfoData *pOutputCol = pOut->columnData;
  pOut->numOfRows = pLeft->numOfRows;

  if (colDataIsNull_s(pRight->columnData, 0)) {
    colDataSetNNULL(pOutputCol, 0, pOut->numOfRows);
  } else {
    for (int32_t i = 0; i < pOut->numOfRows; ++i) {
      char *d = colDataGetData(pRight->columnData, 0);
      SCL_ERR_RET(colDataSetVal(pOutputCol, i, d, false));
    }
  }

  if (pRight->numOfQualified != 1 && pRight->numOfQualified != 0) {
    sclError("vectorAssign: invalid qualified number %d", pRight->numOfQualified);
    SCL_ERR_RET(TSDB_CODE_APP_ERROR);
  }
  pOut->numOfQualified = pRight->numOfQualified * pOut->numOfRows;
  return TSDB_CODE_SUCCESS;
}

int32_t vectorAssignRange(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t rowStartIdx,
                          int32_t rowEndIdx, int32_t _ord) {
  SColumnInfoData *pOutputCol = pOut->columnData;

  if (colDataIsNull_s(pRight->columnData, 0)) {
    colDataSetNNULL(pOutputCol, rowStartIdx, (rowEndIdx - rowStartIdx + 1));
  } else {
    char *d = colDataGetData(pRight->columnData, 0);
    for (int32_t i = rowStartIdx; i <= rowEndIdx; ++i) {
      SCL_ERR_RET(colDataSetVal(pOutputCol, i, d, false));
    }
  }

  if (pRight->numOfQualified != 1 && pRight->numOfQualified != 0) {
    sclError("vectorAssign: invalid qualified number %d", pRight->numOfQualified);
    SCL_ERR_RET(TSDB_CODE_APP_ERROR);
  }
  pOut->numOfQualified += pRight->numOfQualified * ((rowEndIdx - rowStartIdx + 1));
  return TSDB_CODE_SUCCESS;
}

int32_t vectorBitAnd(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SColumnInfoData *pOutputCol = pOut->columnData;
  pOut->numOfRows = TMAX(pLeft->numOfRows, pRight->numOfRows);

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t i = ((_ord) == TSDB_ORDER_ASC) ? 0 : TMAX(pLeft->numOfRows, pRight->numOfRows) - 1;
  int32_t step = ((_ord) == TSDB_ORDER_ASC) ? 1 : -1;

  int32_t          leftConvert = 0, rightConvert = 0;
  SColumnInfoData *pLeftCol = NULL;
  SColumnInfoData *pRightCol = NULL;
  SCL_ERR_JRET(vectorConvertVarToDouble(pLeft, &leftConvert, &pLeftCol));
  SCL_ERR_JRET(vectorConvertVarToDouble(pRight, &rightConvert, &pRightCol));

  _getBigintValue_fn_t getVectorBigintValueFnLeft;
  _getBigintValue_fn_t getVectorBigintValueFnRight;
  SCL_ERR_JRET(getVectorBigintValueFn(pLeftCol->info.type, &getVectorBigintValueFnLeft));
  SCL_ERR_JRET(getVectorBigintValueFn(pRightCol->info.type, &getVectorBigintValueFnRight));

  int64_t *output = (int64_t *)pOutputCol->pData;
  int32_t  numOfRows = TMAX(pLeft->numOfRows, pRight->numOfRows);
  for (; i < numOfRows && i >= 0; i += step, output += 1) {
    int32_t leftidx = pLeft->numOfRows == 1 ? 0 : i;
    int32_t rightidx = pRight->numOfRows == 1 ? 0 : i;
    if (IS_HELPER_NULL(pRightCol, rightidx) || IS_HELPER_NULL(pLeftCol, leftidx)) {
      colDataSetNULL(pOutputCol, i);
      continue;  // TODO set null or ignore
    }
    int64_t leftRes = 0;
    int64_t rightRes = 0;
    SCL_ERR_JRET(getVectorBigintValueFnLeft(LEFT_COL, leftidx, &leftRes, pLeft->charsetCxt));
    SCL_ERR_JRET(getVectorBigintValueFnRight(RIGHT_COL, rightidx, &rightRes, pRight->charsetCxt));
    *output = leftRes & rightRes;
  }

_return:
  doReleaseVec(pLeftCol, leftConvert);
  doReleaseVec(pRightCol, rightConvert);
  SCL_RET(code);
}

int32_t vectorBitOr(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SColumnInfoData *pOutputCol = pOut->columnData;
  pOut->numOfRows = TMAX(pLeft->numOfRows, pRight->numOfRows);

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t i = ((_ord) == TSDB_ORDER_ASC) ? 0 : TMAX(pLeft->numOfRows, pRight->numOfRows) - 1;
  int32_t step = ((_ord) == TSDB_ORDER_ASC) ? 1 : -1;

  int32_t          leftConvert = 0, rightConvert = 0;
  SColumnInfoData *pLeftCol = NULL;
  SColumnInfoData *pRightCol = NULL;
  SCL_ERR_JRET(vectorConvertVarToDouble(pLeft, &leftConvert, &pLeftCol));
  SCL_ERR_JRET(vectorConvertVarToDouble(pRight, &rightConvert, &pRightCol));

  _getBigintValue_fn_t getVectorBigintValueFnLeft;
  _getBigintValue_fn_t getVectorBigintValueFnRight;
  SCL_ERR_JRET(getVectorBigintValueFn(pLeftCol->info.type, &getVectorBigintValueFnLeft));
  SCL_ERR_JRET(getVectorBigintValueFn(pRightCol->info.type, &getVectorBigintValueFnRight));

  int64_t *output = (int64_t *)pOutputCol->pData;
  int32_t  numOfRows = TMAX(pLeft->numOfRows, pRight->numOfRows);
  for (; i < numOfRows && i >= 0; i += step, output += 1) {
    int32_t leftidx = pLeft->numOfRows == 1 ? 0 : i;
    int32_t rightidx = pRight->numOfRows == 1 ? 0 : i;
    if (IS_HELPER_NULL(pRightCol, leftidx) || IS_HELPER_NULL(pLeftCol, rightidx)) {
      colDataSetNULL(pOutputCol, i);
      continue;  // TODO set null or ignore
    }

    int64_t leftRes = 0;
    int64_t rightRes = 0;
    SCL_ERR_JRET(getVectorBigintValueFnLeft(LEFT_COL, leftidx, &leftRes, pLeft->charsetCxt));
    SCL_ERR_JRET(getVectorBigintValueFnRight(RIGHT_COL, rightidx, &rightRes, pRight->charsetCxt));
    *output = leftRes | rightRes;
  }

_return:
  doReleaseVec(pLeftCol, leftConvert);
  doReleaseVec(pRightCol, rightConvert);
  SCL_RET(code);
}

int32_t vectorCompareWithHashParam(SSclCompareCtx *pCtx) {
  int32_t     code = TSDB_CODE_SUCCESS, i = pCtx->startIndex;
  SHashParam *pHParam = &pCtx->pRight->hashParam;
  bool        isNegativeOp = pCtx->pOut->hashParam.isNegativeOp;
  bool multiRowsInHash = (taosHashGetSize(pHParam->pHashFilter) > 1 || taosHashGetSize(pHParam->pHashFilterOthers) > 1);
  bool res = false, resIsNull = false;

  sclDebug("%s compare param, hasValue:%d, hasNull:%d, hasNotNull:%d, isNevativeOp:%d, hashNum:%d, hashOthersNum:%d",
           __func__, pHParam->hasValue, pHParam->hasNull, pHParam->hasNotNull, isNegativeOp,
           taosHashGetSize(pHParam->pHashFilter), taosHashGetSize(pHParam->pHashFilterOthers));

  if (!pHParam->hasValue) {
    res = (pCtx->optr == OP_TYPE_IN) ? false : true;
    char *pRes = colDataGetData(pCtx->pOut->columnData, pCtx->startIndex);
    memset(pRes, res, pCtx->pLeft->numOfRows);
    if (res) {
      *pCtx->qualifiedNum += pCtx->pLeft->numOfRows;
    }

    return code;
  }

  if ((NULL == pHParam->pHashFilter || 0 == taosHashGetSize(pHParam->pHashFilter)) &&
      (NULL == pHParam->pHashFilterOthers || 0 == taosHashGetSize(pHParam->pHashFilterOthers))) {
    if (isNegativeOp) {
      if (!pHParam->hasNotNull) {
        res = false;
        resIsNull = true;
      } else {
        res = (pCtx->optr == OP_TYPE_IN) ? true : false;
        resIsNull = false;
      }
    } else {
      res = pHParam->hasNull ? false : ((pCtx->optr == OP_TYPE_IN) ? false : true);
      resIsNull = true;
    }

    for (; i < pCtx->endIndex; i++) {
      if (IS_HELPER_NULL(pCtx->pLeft->columnData, i)) {
        bool res1 = false;
        colDataSetInt8(pCtx->pOut->columnData, i, (int8_t *)&res1);
        colDataSetNULL(pCtx->pOut->columnData, i);
        continue;
      }

      colDataSetInt8(pCtx->pOut->columnData, i, (int8_t *)&res);
      if (res) {
        ++(*pCtx->qualifiedNum);
      } else if (resIsNull) {
        colDataSetNULL(pCtx->pOut->columnData, i);
      }
    }

    return code;
  }

  __compar_fn_t fpVar = NULL;
  if (pCtx->pLeftVar != NULL) {
    SCL_ERR_RET(filterGetCompFunc(&fpVar, GET_PARAM_TYPE(pCtx->pLeftVar), pCtx->optr));
  }

  for (; i < pCtx->endIndex; i++) {
    if (IS_HELPER_NULL(pCtx->pLeft->columnData, i)) {
      res = false;
      colDataSetInt8(pCtx->pOut->columnData, i, (int8_t *)&res);
      colDataSetNULL(pCtx->pOut->columnData, i);
      continue;
    }

    if (isNegativeOp && multiRowsInHash) {
      res = OP_TYPE_IN == pCtx->optr ? true : false;
      colDataSetInt8(pCtx->pOut->columnData, i, (int8_t *)&res);
      if (res) {
        ++(*pCtx->qualifiedNum);
      }

      continue;
    }

    if (pHParam->timestampKey) {
      STimestampKey key = {0};
      int64_t timestamp = 0;
      TAOS_MEMCPY(&timestamp, colDataGetData(pCtx->pLeft->columnData, i), sizeof(timestamp));
      SCL_ERR_RET(makeTimestampKey(timestamp, pCtx->pLeft->columnData->info.precision, &key));
      bool matched = NULL != taosHashGet(pHParam->pHashFilter, &key, sizeof(key));
      res = pCtx->optr == OP_TYPE_IN ? matched : !matched;
    } else {
      res = pHParam->pHashFilter
              ? compareForTypeWithColAndHash(pCtx->fp, pCtx->optr, pCtx->pLeft->columnData, i, pHParam->pHashFilter,
                                             pHParam->filterValueType, pHParam->filterValueTypeMod)
              : (OP_TYPE_IN == pCtx->optr ? false : true);
    }
    if (!((pCtx->optr == OP_TYPE_IN && res) || (pCtx->optr == OP_TYPE_NOT_IN && !res))) {
      if (pCtx->pLeftVar != NULL && pHParam->pHashFilterOthers && taosHashGetSize(pHParam->pHashFilterOthers) > 0) {
        res = compareForTypeWithColAndHash(fpVar, pCtx->optr, pCtx->pLeftVar->columnData, i, pHParam->pHashFilterOthers,
                                           pHParam->filterValueType, pHParam->filterValueTypeMod);
      }
    }

    if (isNegativeOp) {
      if ((!((pCtx->optr == OP_TYPE_IN && res) || (pCtx->optr == OP_TYPE_NOT_IN && !res))) || (!pHParam->hasNull)) {
        res = !res;
      } else {
        res = false;
        colDataSetNULL(pCtx->pOut->columnData, i);
      }
    } else if (pHParam->hasNull && !((pCtx->optr == OP_TYPE_IN && res) || (pCtx->optr == OP_TYPE_NOT_IN && !res))) {
      res = false;
      colDataSetNULL(pCtx->pOut->columnData, i);
    }

    colDataSetInt8(pCtx->pOut->columnData, i, (int8_t *)&res);
    if (res) {
      ++(*pCtx->qualifiedNum);
    }
  }

  return code;
}

int32_t vectorCompareBetweenMathTypes(SSclCompareCtx *pCtx) {
  if (pCtx->fp == NULL) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  bool   *pRes = (bool *)pCtx->pOut->columnData->pData;
  bool    chkTrue = pCtx->pRight->remoteParam.hasRemoteParam && !pCtx->isAny;
  bool    chkFalse = pCtx->pRight->remoteParam.hasRemoteParam && pCtx->isAny;
  bool    hasNull = pCtx->pRight->remoteParam.hasRemoteParam && pCtx->pRight->remoteParam.hasNull;
  int32_t code = TSDB_CODE_SUCCESS;

  if (!(pCtx->pLeft->columnData->hasNull || pCtx->pRight->columnData->hasNull)) {
    for (int32_t i = pCtx->startIndex; i < pCtx->endIndex && i >= 0; i++) {
      int32_t leftIndex = (i >= pCtx->pLeft->numOfRows) ? 0 : i;
      int32_t rightIndex = (i >= pCtx->pRight->numOfRows) ? 0 : i;

      pRes[i] = compareForType(pCtx->fp, pCtx->optr, pCtx->pLeft->columnData, leftIndex, pCtx->pRight->columnData,
                               rightIndex);
      if (pRes[i]) {
        if (chkTrue && hasNull) {
          pRes[i] = false;
          colDataSetNULL(pCtx->pOut->columnData, i);
        } else {
          ++(*pCtx->qualifiedNum);
        }
      } else if (chkFalse && hasNull) {
        colDataSetNULL(pCtx->pOut->columnData, i);
      }
    }

    return code;
  }

  for (int32_t i = pCtx->startIndex; i < pCtx->endIndex; i++) {
    int32_t leftIndex = (i >= pCtx->pLeft->numOfRows) ? 0 : i;
    int32_t rightIndex = (i >= pCtx->pRight->numOfRows) ? 0 : i;

    if (colDataIsNull_f(pCtx->pLeft->columnData, leftIndex) || colDataIsNull_f(pCtx->pRight->columnData, rightIndex)) {
      pRes[i] = false;
      colDataSetNULL(pCtx->pOut->columnData, i);
      continue;
    }

    pRes[i] =
        compareForType(pCtx->fp, pCtx->optr, pCtx->pLeft->columnData, leftIndex, pCtx->pRight->columnData, rightIndex);
    if (pRes[i]) {
      if (chkTrue && hasNull) {
        pRes[i] = false;
        colDataSetNULL(pCtx->pOut->columnData, i);
      } else {
        ++(*pCtx->qualifiedNum);
      }
    } else if (chkFalse && hasNull) {
      colDataSetNULL(pCtx->pOut->columnData, i);
    }
  }

  return code;
}

int32_t vectorCompareIncludeVarTypes(SSclCompareCtx *pCtx) {
  bool chkTrue = pCtx->pRight->remoteParam.hasRemoteParam && !pCtx->isAny;
  bool chkFalse = pCtx->pRight->remoteParam.hasRemoteParam && pCtx->isAny;
  bool hasNull = pCtx->pRight->remoteParam.hasRemoteParam && pCtx->pRight->remoteParam.hasNull;

  for (int32_t i = pCtx->startIndex; i < pCtx->endIndex; i++) {
    int32_t leftIndex = (i >= pCtx->pLeft->numOfRows) ? 0 : i;
    int32_t rightIndex = (i >= pCtx->pRight->numOfRows) ? 0 : i;

    if (IS_HELPER_NULL(pCtx->pLeft->columnData, leftIndex) || IS_HELPER_NULL(pCtx->pRight->columnData, rightIndex)) {
      bool res = false;
      colDataSetInt8(pCtx->pOut->columnData, i, (int8_t *)&res);
      colDataSetNULL(pCtx->pOut->columnData, i);
      continue;
    }

    char   *pLeftData = colDataGetData(pCtx->pLeft->columnData, leftIndex);
    char   *pRightData = colDataGetData(pCtx->pRight->columnData, rightIndex);
    int64_t leftOut = 0;
    int64_t rightOut = 0;
    bool    freeLeft = false;
    bool    freeRight = false;
    bool    isJsonnull = false;
    bool    result = false;
    int32_t regexLeftType = GET_PARAM_TYPE(pCtx->pLeft);
    int32_t regexRightType = GET_PARAM_TYPE(pCtx->pRight);
    if (regexLeftType == TSDB_DATA_TYPE_JSON) regexLeftType = (uint8_t)*pLeftData;
    if (regexRightType == TSDB_DATA_TYPE_JSON) regexRightType = (uint8_t)*pRightData;

    SCL_ERR_RET(convertJsonValue(&pCtx->fp, pCtx->optr, GET_PARAM_TYPE(pCtx->pLeft), GET_PARAM_TYPE(pCtx->pRight),
                                 &pLeftData, &pRightData, &leftOut, &rightOut, &isJsonnull, &freeLeft, &freeRight,
                                 &result, pCtx->pLeft->charsetCxt));

    if (isJsonnull) {
      sclError("doVectorCompareImpl: invalid json null value");
      SCL_ERR_RET(TSDB_CODE_APP_ERROR);
    }

    if (!pLeftData || !pRightData) {
      result = false;
    }
    if (!result) {
      colDataSetInt8(pCtx->pOut->columnData, i, (int8_t *)&result);
    } else {
      if (pCtx->fp == NULL && pCtx->optr != OP_TYPE_MATCH && pCtx->optr != OP_TYPE_NMATCH) {
        SCL_ERR_RET(TSDB_CODE_QRY_INVALID_INPUT);
      }
      bool res;
      if (pCtx->optr == OP_TYPE_MATCH || pCtx->optr == OP_TYPE_NMATCH) {
        int32_t match = 1;
        int32_t matchCode = taosCompareRegexCharset(pLeftData, freeLeft ? TSDB_DATA_TYPE_VARCHAR : regexLeftType,
                                                   pRightData, freeRight ? TSDB_DATA_TYPE_VARCHAR : regexRightType,
                                                   pCtx->pLeft->charsetCxt, &match);
        if (matchCode != TSDB_CODE_SUCCESS) {
          if (freeLeft) taosMemoryFree(pLeftData);
          if (freeRight) taosMemoryFree(pRightData);
          return matchCode;
        }
        res = pCtx->optr == OP_TYPE_MATCH ? match == 0 : match != 0;
      } else
      res = filterDoCompare(pCtx->fp, pCtx->optr, pLeftData, pRightData);
      colDataSetInt8(pCtx->pOut->columnData, i, (int8_t *)&res);
      if (res) {
        if (chkTrue && hasNull) {
          colDataSetNULL(pCtx->pOut->columnData, i);
        } else {
          ++(*pCtx->qualifiedNum);
        }
      } else if (chkFalse && hasNull) {
        colDataSetNULL(pCtx->pOut->columnData, i);
      }
    }

    if (freeLeft) {
      taosMemoryFreeClear(pLeftData);
    }

    if (freeRight) {
      taosMemoryFreeClear(pRightData);
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t vectorCompareTimestampPrecision(SScalarParam* pLeft, SScalarParam* pRight, SScalarParam* pOut,
                                               int32_t startIndex, int32_t numOfRows, int32_t optr);

int32_t vectorCompareWithRemoteParam(SSclCompareCtx *pCtx) {
  SRemoteParam *pRemote = &pCtx->pRight->remoteParam;
  int32_t       code = TSDB_CODE_SUCCESS, i = pCtx->startIndex;

  pCtx->isAny = ((OP_TYPE_GREATER_EQUAL == pCtx->optr || OP_TYPE_GREATER_THAN == pCtx->optr) && pRemote->isMinVal) ||
                ((OP_TYPE_LOWER_EQUAL == pCtx->optr || OP_TYPE_LOWER_THAN == pCtx->optr) && !pRemote->isMinVal);

  if (!pRemote->hasValue) {
    bool  res = pCtx->isAny ? false : true;
    char *pRes = colDataGetData(pCtx->pOut->columnData, pCtx->startIndex);
    memset(pRes, res, pCtx->pLeft->numOfRows);
    if (res) {
      *pCtx->qualifiedNum += pCtx->pLeft->numOfRows;
    }

    return code;
  }

  if (colDataIsNull_s(pCtx->pRight->columnData, 0)) {
    bool  res = false;
    char *pRes = colDataGetData(pCtx->pOut->columnData, pCtx->startIndex);
    memset(pRes, res, pCtx->pLeft->numOfRows);
    colDataSetNNULL(pCtx->pOut->columnData, pCtx->startIndex, pCtx->pLeft->numOfRows);
    return code;
  }

  if (pCtx->pOut->hashParam.timestampCompare && GET_PARAM_TYPE(pCtx->pLeft) == TSDB_DATA_TYPE_TIMESTAMP &&
      GET_PARAM_TYPE(pCtx->pRight) == TSDB_DATA_TYPE_TIMESTAMP &&
      pCtx->pLeft->columnData->info.precision != pCtx->pRight->columnData->info.precision) {
    return vectorCompareTimestampPrecision(pCtx->pLeft, pCtx->pRight, pCtx->pOut, pCtx->startIndex,
                                            pCtx->endIndex - pCtx->startIndex, pCtx->optr);
  }

  if (IS_MATHABLE_TYPE(GET_PARAM_TYPE(pCtx->pLeft)) && IS_MATHABLE_TYPE(GET_PARAM_TYPE(pCtx->pRight))) {
    return vectorCompareBetweenMathTypes(pCtx);
  }

  return vectorCompareIncludeVarTypes(pCtx);
}

int32_t doVectorCompare(SSclCompareCtx *pCtx) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (pCtx->pRight->hashParam.hasHashParam) {
    return vectorCompareWithHashParam(pCtx);
  }

  if (pCtx->pRight->remoteParam.hasRemoteParam) {
    return vectorCompareWithRemoteParam(pCtx);
  }

  if (IS_MATHABLE_TYPE(GET_PARAM_TYPE(pCtx->pLeft)) && IS_MATHABLE_TYPE(GET_PARAM_TYPE(pCtx->pRight))) {
    return vectorCompareBetweenMathTypes(pCtx);
  }

  return vectorCompareIncludeVarTypes(pCtx);
}

static int32_t vectorCompareTimestampPrecision(SScalarParam* pLeft, SScalarParam* pRight, SScalarParam* pOut,
                                               int32_t startIndex, int32_t numOfRows, int32_t optr) {
  int32_t start = startIndex < 0 ? 0 : startIndex;
  int32_t end = startIndex < 0 ? TMAX(pLeft->numOfRows, pRight->numOfRows) : start + numOfRows;
  pOut->numOfRows = startIndex < 0 ? end : pOut->numOfRows;
  for (int32_t row = start; row < end; ++row) {
    int32_t leftRow = pLeft->numOfRows == 1 ? 0 : row;
    int32_t rightRow = pRight->numOfRows == 1 ? 0 : row;
    if (colDataIsNull_s(pLeft->columnData, leftRow) || colDataIsNull_s(pRight->columnData, rightRow)) {
      colDataSetNULL(pOut->columnData, row);
      continue;
    }
    int64_t left = 0, right = 0;
    int32_t comparison = 0;
    TAOS_MEMCPY(&left, colDataGetData(pLeft->columnData, leftRow), sizeof(left));
    TAOS_MEMCPY(&right, colDataGetData(pRight->columnData, rightRow), sizeof(right));
    SCL_ERR_RET(compareTimestampPrecision(left, pLeft->columnData->info.precision, right,
                                          pRight->columnData->info.precision, &comparison));
    bool result = false;
    switch (optr) {
      case OP_TYPE_GREATER_THAN: result = comparison > 0; break;
      case OP_TYPE_GREATER_EQUAL: result = comparison >= 0; break;
      case OP_TYPE_LOWER_THAN: result = comparison < 0; break;
      case OP_TYPE_LOWER_EQUAL: result = comparison <= 0; break;
      case OP_TYPE_EQUAL: result = comparison == 0; break;
      case OP_TYPE_NOT_EQUAL: result = comparison != 0; break;
      default: return TSDB_CODE_QRY_INVALID_INPUT;
    }
    if (pRight->remoteParam.hasRemoteParam && pRight->remoteParam.hasNull) {
      bool isAny = ((optr == OP_TYPE_GREATER_EQUAL || optr == OP_TYPE_GREATER_THAN) &&
                    pRight->remoteParam.isMinVal) ||
                   ((optr == OP_TYPE_LOWER_EQUAL || optr == OP_TYPE_LOWER_THAN) &&
                    !pRight->remoteParam.isMinVal);
      if (result != isAny) {
        colDataSetNULL(pOut->columnData, row);
        continue;
      }
    }
    colDataSetInt8(pOut->columnData, row, (int8_t*)&result);
    pOut->numOfQualified += result;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t vectorCompareImpl(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t startIndex,
                          int32_t numOfRows, int32_t optr) {
  SScalarParam   pLeftOut = {0};
  SScalarParam   pRightOut = {0};
  SSclCompareCtx ctx = {0};
  int32_t        code = TSDB_CODE_SUCCESS;

  // Only a one-row value can be broadcast. Set parameters do not use numOfRows
  // to represent their contents, so an empty right-hand set must still be evaluated.
  if (pLeft->numOfRows == 0 ||
      (pRight->numOfRows == 0 && !pRight->hashParam.hasHashParam && !pRight->remoteParam.hasRemoteParam)) {
    pOut->numOfRows = 0;
    pOut->numOfQualified = 0;
    return TSDB_CODE_SUCCESS;
  }

  if (pOut->hashParam.timestampCompare && !pRight->hashParam.hasHashParam &&
      !pRight->remoteParam.hasRemoteParam && GET_PARAM_TYPE(pLeft) == TSDB_DATA_TYPE_TIMESTAMP &&
      GET_PARAM_TYPE(pRight) == TSDB_DATA_TYPE_TIMESTAMP &&
      pLeft->columnData->info.precision != pRight->columnData->info.precision) {
    return vectorCompareTimestampPrecision(pLeft, pRight, pOut, startIndex, numOfRows, optr);
  }

  ctx.pOut = pOut;
  ctx.optr = optr;
  ctx.qualifiedNum = &pOut->numOfQualified;

  setTzCharset(&pLeftOut, pLeft->tz, pLeft->charsetCxt);
  setTzCharset(&pRightOut, pLeft->tz, pLeft->charsetCxt);
  if (noConvertBeforeCompare(GET_PARAM_TYPE(pLeft), GET_PARAM_TYPE(pRight), optr)) {
    ctx.pLeft = pLeft;
    ctx.pRight = pRight;
  } else {
    SCL_ERR_JRET(vectorConvertCols(pLeft, pRight, &pLeftOut, &pRightOut, startIndex, numOfRows));
    ctx.pLeft = (pLeftOut.columnData != NULL) ? &pLeftOut : pLeft;
    if (pRightOut.columnData != NULL) {
      ctx.pRight = &pRightOut;
      if (pRight->hashParam.hasHashParam) {
        pRightOut.hashParam = pRight->hashParam;
      }
      if (pRight->remoteParam.hasRemoteParam) {
        pRightOut.remoteParam = pRight->remoteParam;
      }
    } else {
      ctx.pRight = pRight;
    }
    if (pRight->hashParam.pHashFilterOthers != NULL) {
      ctx.pLeftVar = pLeft;
    }
  }

  int32_t lType = GET_PARAM_TYPE(ctx.pLeft);
  int32_t rType = GET_PARAM_TYPE(ctx.pRight);
  if (lType == TSDB_DATA_TYPE_NULL || rType == TSDB_DATA_TYPE_NULL) {
    ctx.fp = NULL;
  } else if (lType == rType) {
    SCL_ERR_JRET(filterGetCompFunc(&ctx.fp, lType, optr));
  } else {
    ctx.fp = filterGetCompFuncEx(lType, rType, optr);
    if (ctx.fp == NULL && optr != OP_TYPE_MATCH && optr != OP_TYPE_NMATCH &&
        lType != TSDB_DATA_TYPE_JSON && rType != TSDB_DATA_TYPE_JSON) {
      code = TSDB_CODE_QRY_INVALID_INPUT;
      goto _return;
    }
  }

  if (startIndex < 0) {
    ctx.startIndex = 0;
    pOut->numOfRows = TMAX(pLeft->numOfRows, pRight->numOfRows);
    ctx.endIndex = pOut->numOfRows;
  } else {
    ctx.endIndex = startIndex + numOfRows;
    ctx.startIndex = startIndex;
  }

  SCL_ERR_JRET(doVectorCompare(&ctx));

_return:

  sclFreeParam(&pLeftOut);
  sclFreeParam(&pRightOut);

  SCL_RET(code);
}

int32_t vectorCompare(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord, int32_t optr) {
  SCL_RET(vectorCompareImpl(pLeft, pRight, pOut, -1, -1, optr));
}

int32_t vectorGreater(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SCL_RET(vectorCompare(pLeft, pRight, pOut, _ord, OP_TYPE_GREATER_THAN));
}

int32_t vectorGreaterEqual(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SCL_RET(vectorCompare(pLeft, pRight, pOut, _ord, OP_TYPE_GREATER_EQUAL));
}

int32_t vectorLower(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SCL_RET(vectorCompare(pLeft, pRight, pOut, _ord, OP_TYPE_LOWER_THAN));
}

int32_t vectorLowerEqual(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SCL_RET(vectorCompare(pLeft, pRight, pOut, _ord, OP_TYPE_LOWER_EQUAL));
}

int32_t vectorEqual(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SCL_RET(vectorCompare(pLeft, pRight, pOut, _ord, OP_TYPE_EQUAL));
}

int32_t vectorNotEqual(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SCL_RET(vectorCompare(pLeft, pRight, pOut, _ord, OP_TYPE_NOT_EQUAL));
}

int32_t vectorIn(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SCL_RET(vectorCompare(pLeft, pRight, pOut, _ord, OP_TYPE_IN));
}

int32_t vectorNotIn(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SCL_RET(vectorCompare(pLeft, pRight, pOut, _ord, OP_TYPE_NOT_IN));
}

int32_t vectorLike(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SCL_RET(vectorCompare(pLeft, pRight, pOut, _ord, OP_TYPE_LIKE));
}

int32_t vectorNotLike(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SCL_RET(vectorCompare(pLeft, pRight, pOut, _ord, OP_TYPE_NOT_LIKE));
}

int32_t vectorMatch(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SCL_RET(vectorCompare(pLeft, pRight, pOut, _ord, OP_TYPE_MATCH));
}

int32_t vectorNotMatch(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SCL_RET(vectorCompare(pLeft, pRight, pOut, _ord, OP_TYPE_NMATCH));
}

int32_t vectorIsNull(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  for (int32_t i = 0; i < pLeft->numOfRows; ++i) {
    int8_t v = IS_HELPER_NULL(pLeft->columnData, i) ? 1 : 0;
    if (v) {
      ++pOut->numOfQualified;
    }
    colDataSetInt8(pOut->columnData, i, &v);
    colDataClearNull_f(pOut->columnData->nullbitmap, i);
  }
  pOut->numOfRows = pLeft->numOfRows;
  return TSDB_CODE_SUCCESS;
}

int32_t vectorNotNull(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  for (int32_t i = 0; i < pLeft->numOfRows; ++i) {
    int8_t v = IS_HELPER_NULL(pLeft->columnData, i) ? 0 : 1;
    if (v) {
      ++pOut->numOfQualified;
    }
    colDataSetInt8(pOut->columnData, i, &v);
    colDataClearNull_f(pOut->columnData->nullbitmap, i);
  }
  pOut->numOfRows = pLeft->numOfRows;
  return TSDB_CODE_SUCCESS;
}

int32_t vectorIsTrue(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SCL_ERR_RET(vectorConvertSingleColImpl(pLeft, pOut, NULL, -1, -1));
  for (int32_t i = 0; i < pOut->numOfRows; ++i) {
    if (colDataIsNull_s(pOut->columnData, i)) {
      int8_t v = 0;
      colDataSetInt8(pOut->columnData, i, &v);
      // colDataClearNull_f(pOut->columnData->nullbitmap, i);
    }
    {
      bool v = false;
      GET_TYPED_DATA(v, bool, pOut->columnData->info.type, colDataGetData(pOut->columnData, i),
                     typeGetTypeModFromColInfo(&pOut->columnData->info));
      if (v) {
        ++pOut->numOfQualified;
      }
    }
  }
  pOut->columnData->hasNull = false;
  return TSDB_CODE_SUCCESS;
}

int32_t getJsonValue(char *json, int32_t availableLen, char *key, bool *isExist, STagVal *val) {
  val->pKey = key;
  bool find = false;
  if (!tTagGetJsonBounded((const STag *)json, availableLen, val, &find)) {
    if (isExist) {
      *isExist = false;
    }
    SCL_ERR_RET(TSDB_CODE_QRY_JSON_NOT_SUPPORT_ERROR);
  }

  if (isExist) {
    *isExist = find;
  }
  SCL_RET(TSDB_CODE_SUCCESS);
}

static int32_t compareJsonOffsets(const void *pLeft, const void *pRight) {
  int32_t left = *(const int32_t *)pLeft;
  int32_t right = *(const int32_t *)pRight;
  return (left > right) - (left < right);
}

static int32_t buildJsonOffsets(const SColumnInfoData *pColumn, int32_t numOfRows, int32_t **ppOffsets,
                                int32_t *pCount, bool *pMonotonic) {
  *ppOffsets = NULL;
  *pCount = 0;
  *pMonotonic = true;
  if (pColumn == NULL || numOfRows < 0) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (numOfRows == 0) {
    return TSDB_CODE_SUCCESS;
  }
  if (pColumn->varmeta.offset == NULL) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  int32_t *offsets = taosMemoryMalloc((size_t)numOfRows * sizeof(*offsets));
  if (offsets == NULL) {
    return terrno;
  }
  int32_t previousOffset = -1;
  for (int32_t row = 0; row < numOfRows; ++row) {
    int32_t offset = pColumn->varmeta.offset[row];
    if (offset == -1) {
      continue;
    }
    if (offset < 0 || offset > pColumn->varmeta.length) {
      taosMemoryFree(offsets);
      return TSDB_CODE_QRY_JSON_NOT_SUPPORT_ERROR;
    }
    if (offset <= previousOffset) {
      *pMonotonic = false;
    }
    previousOffset = offset;
    offsets[(*pCount)++] = offset;
  }
  if (*pMonotonic) {
    int32_t nextEnd = pColumn->varmeta.length;
    for (int32_t row = numOfRows - 1; row >= 0; --row) {
      int32_t offset = pColumn->varmeta.offset[row];
      offsets[row] = nextEnd;
      if (offset >= 0) {
        nextEnd = offset;
      }
    }
  } else if (*pCount > 1) {
    taosSort(offsets, *pCount, sizeof(*offsets), compareJsonOffsets);
  }
  *ppOffsets = offsets;
  return TSDB_CODE_SUCCESS;
}

static int32_t jsonRecordAvailable(const SColumnInfoData *pColumn, int32_t row, const int32_t *offsets,
                                   int32_t count, bool monotonic) {
  if (pColumn == NULL || pColumn->varmeta.offset == NULL || row < 0 || offsets == NULL) {
    return 0;
  }
  int32_t offset = pColumn->varmeta.offset[row];
  if (offset < 0 || offset >= pColumn->varmeta.length) {
    return 0;
  }
  if (monotonic) {
    return offsets[row] - offset;
  }
  int32_t first = 0;
  int32_t last = count;
  while (first < last) {
    int32_t middle = first + (last - first) / 2;
    if (offsets[middle] <= offset) {
      first = middle + 1;
    } else {
      last = middle;
    }
  }
  int32_t end = first < count ? offsets[first] : pColumn->varmeta.length;
  return end - offset;
}

int32_t vectorJsonContains(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SColumnInfoData *pOutputCol = pOut->columnData;

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t i = ((_ord) == TSDB_ORDER_ASC) ? 0 : TMAX(pLeft->numOfRows, pRight->numOfRows) - 1;
  int32_t step = ((_ord) == TSDB_ORDER_ASC) ? 1 : -1;

  int16_t leftType = pLeft->columnData->info.type;
  int32_t *jsonOffsets = NULL;
  int32_t jsonOffsetCount = 0;
  bool jsonOffsetsMonotonic = true;
  if (leftType == TSDB_DATA_TYPE_JSON) {
    SCL_ERR_RET(buildJsonOffsets(pLeft->columnData, pLeft->numOfRows, &jsonOffsets, &jsonOffsetCount,
                                 &jsonOffsetsMonotonic));
  }

  pOut->numOfRows = TMAX(pLeft->numOfRows, pRight->numOfRows);

  char *pRightData = colDataGetVarData(pRight->columnData, 0);
  char *jsonKey = taosMemoryCalloc(1, varDataLen(pRightData) + 1);
  if (NULL == jsonKey) {
    taosMemoryFree(jsonOffsets);
    SCL_ERR_RET(terrno);
  }
  (void)memcpy(jsonKey, varDataVal(pRightData), varDataLen(pRightData));
  for (; i >= 0 && i < pLeft->numOfRows; i += step) {
    bool isExist = false;

    if (!colDataIsNull_var(pLeft->columnData, i)) {
      char *pLeftData = colDataGetVarData(pLeft->columnData, i);
      if (leftType == TSDB_DATA_TYPE_VARCHAR) {
        // VARCHAR path: left operand is a text JSON string (e.g. from
        // CAST(NCHAR -> VARCHAR) applied to InfluxDB JSON fields).
        // Use tjsonParse to check key existence in the JSON text.
        char *jsonText = taosMemoryCalloc(1, varDataLen(pLeftData) + 1);
        if (NULL == jsonText) {
          code = terrno;
          goto _return;
        }
        (void)memcpy(jsonText, varDataVal(pLeftData), varDataLen(pLeftData));
        SJson *pJson = tjsonParse(jsonText);
        taosMemoryFree(jsonText);
        if (pJson != NULL) {
          isExist = (tjsonGetObjectItem(pJson, jsonKey) != NULL);
          tjsonDelete(pJson);
        }
      } else {
        // Native JSON (STag binary) path  -  unchanged.
        STagVal value;
        int32_t available = jsonRecordAvailable(pLeft->columnData, i, jsonOffsets, jsonOffsetCount,
                                                jsonOffsetsMonotonic);
        SCL_ERR_JRET(getJsonValue(pLeftData, available, jsonKey, &isExist, &value));
      }
    }
    if (isExist) {
      ++pOut->numOfQualified;
    }
    SCL_ERR_JRET(colDataSetVal(pOutputCol, i, (const char *)(&isExist), false));
  }

_return:
  taosMemoryFree(jsonOffsets);
  taosMemoryFree(jsonKey);
  SCL_RET(code);
}

int32_t vectorJsonArrow(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t _ord) {
  SColumnInfoData *pOutputCol = pOut->columnData;

  int32_t code = TSDB_CODE_SUCCESS;
  int32_t i = ((_ord) == TSDB_ORDER_ASC) ? 0 : TMAX(pLeft->numOfRows, pRight->numOfRows) - 1;
  int32_t step = ((_ord) == TSDB_ORDER_ASC) ? 1 : -1;
  int32_t *jsonOffsets = NULL;
  int32_t jsonOffsetCount = 0;
  bool jsonOffsetsMonotonic = true;
  SCL_ERR_RET(buildJsonOffsets(pLeft->columnData, pLeft->numOfRows, &jsonOffsets, &jsonOffsetCount,
                               &jsonOffsetsMonotonic));

  pOut->numOfRows = TMAX(pLeft->numOfRows, pRight->numOfRows);

  char *pRightData = colDataGetVarData(pRight->columnData, 0);
  char *jsonKey = taosMemoryCalloc(1, varDataLen(pRightData) + 1);
  if (NULL == jsonKey) {
    taosMemoryFree(jsonOffsets);
    SCL_ERR_RET(terrno);
  }
  (void)memcpy(jsonKey, varDataVal(pRightData), varDataLen(pRightData));
  for (; i >= 0 && i < pLeft->numOfRows; i += step) {
    if (colDataIsNull_var(pLeft->columnData, i)) {
      colDataSetNull_var(pOutputCol, i);
      pOutputCol->hasNull = true;
      continue;
    }
    char   *pLeftData = colDataGetVarData(pLeft->columnData, i);
    bool    isExist = false;
    STagVal value;
    int32_t available = jsonRecordAvailable(pLeft->columnData, i, jsonOffsets, jsonOffsetCount,
                                            jsonOffsetsMonotonic);
    SCL_ERR_JRET(getJsonValue(pLeftData, available, jsonKey, &isExist, &value));
    char *data = isExist ? tTagValToData(&value, true) : NULL;
    code = colDataSetVal(pOutputCol, i, data, data == NULL);
    if (isExist && IS_VAR_DATA_TYPE(value.type) && data) {
      taosMemoryFree(data);
    }
    SCL_ERR_JRET(code);
  }

_return:
  taosMemoryFree(jsonOffsets);
  taosMemoryFree(jsonKey);
  SCL_RET(code);
}

_bin_scalar_fn_t getBinScalarOperatorFn(int32_t binFunctionId) {
  switch (binFunctionId) {
    case OP_TYPE_ADD:
      return vectorMathAdd;
    case OP_TYPE_SUB:
      return vectorMathSub;
    case OP_TYPE_MULTI:
      return vectorMathMultiply;
    case OP_TYPE_DIV:
      return vectorMathDivide;
    case OP_TYPE_REM:
      return vectorMathRemainder;
    case OP_TYPE_MINUS:
      return vectorMathMinus;
    case OP_TYPE_ASSIGN:
      return vectorAssign;
    case OP_TYPE_GREATER_THAN:
      return vectorGreater;
    case OP_TYPE_GREATER_EQUAL:
      return vectorGreaterEqual;
    case OP_TYPE_LOWER_THAN:
      return vectorLower;
    case OP_TYPE_LOWER_EQUAL:
      return vectorLowerEqual;
    case OP_TYPE_EQUAL:
      return vectorEqual;
    case OP_TYPE_NOT_EQUAL:
      return vectorNotEqual;
    case OP_TYPE_IN:
      return vectorIn;
    case OP_TYPE_NOT_IN:
      return vectorNotIn;
    case OP_TYPE_LIKE:
      return vectorLike;
    case OP_TYPE_NOT_LIKE:
      return vectorNotLike;
    case OP_TYPE_MATCH:
      return vectorMatch;
    case OP_TYPE_NMATCH:
      return vectorNotMatch;
    case OP_TYPE_IS_NULL:
      return vectorIsNull;
    case OP_TYPE_IS_NOT_NULL:
      return vectorNotNull;
    case OP_TYPE_BIT_AND:
      return vectorBitAnd;
    case OP_TYPE_BIT_OR:
      return vectorBitOr;
    case OP_TYPE_IS_TRUE:
      return vectorIsTrue;
    case OP_TYPE_JSON_GET_VALUE:
      return vectorJsonArrow;
    case OP_TYPE_JSON_CONTAINS:
      return vectorJsonContains;
    default:
      return NULL;
  }
}

bool checkOperatorRestypeIsTimestamp(EOperatorType opType, int32_t lType, int32_t rType) {
  if (opType != OP_TYPE_ADD && opType != OP_TYPE_SUB && opType != OP_TYPE_MINUS) {
    return false;
  }
  if ((TSDB_DATA_TYPE_TIMESTAMP == lType && IS_INTEGER_TYPE(rType) && rType != TSDB_DATA_TYPE_UBIGINT) ||
      (TSDB_DATA_TYPE_TIMESTAMP == rType && IS_INTEGER_TYPE(lType) && lType != TSDB_DATA_TYPE_UBIGINT) ||
      (TSDB_DATA_TYPE_TIMESTAMP == lType && TSDB_DATA_TYPE_BOOL == rType) ||
      (TSDB_DATA_TYPE_TIMESTAMP == rType && TSDB_DATA_TYPE_BOOL == lType)) {
    return true;
  }
  return false;
}

static int32_t vectorMathOpOneRowForDecimal(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t step,
                                            int32_t i, EOperatorType op, SScalarParam *pOneRowParam) {
  SScalarParam *pNotOneRowParam = pLeft == pOneRowParam ? pRight : pLeft;
  Decimal      *output = (Decimal *)pOut->columnData->pData;
  int32_t       code = 0;
  SDataType     leftType = GET_COL_DATA_TYPE(pLeft->columnData->info),
            rightType = GET_COL_DATA_TYPE(pRight->columnData->info),
            outType = GET_COL_DATA_TYPE(pOut->columnData->info);
  if (IS_HELPER_NULL(pOneRowParam->columnData, 0)) {
    colDataSetNNULL(pOut->columnData, 0, pNotOneRowParam->numOfRows);
  }
  Decimal   oneRowData = {0};
  SDataType oneRowType = outType;
  oneRowType.precision = TSDB_DECIMAL_MAX_PRECISION;
  if (pLeft == pOneRowParam) {
    oneRowType.scale = leftType.scale;
    code = convertToDecimal(colDataGetData(pLeft->columnData, 0), &leftType, &oneRowData, &oneRowType);
  } else {
    oneRowType.scale = rightType.scale;
    code = convertToDecimal(colDataGetData(pRight->columnData, 0), &rightType, &oneRowData, &oneRowType);
  }
  if (code != 0) return code;

  for (; i < pNotOneRowParam->numOfRows && i >= 0 && TSDB_CODE_SUCCESS == code; i += step, output += 1) {
    if (IS_HELPER_NULL(pNotOneRowParam->columnData, i)) {
      colDataSetNULL(pOut->columnData, i);
      continue;
    }
    if (pOneRowParam == pLeft) {
      code =
          decimalOp(op, &oneRowType, &rightType, &outType, &oneRowData, colDataGetData(pRight->columnData, i), output);
    } else {
      code = decimalOp(op, &leftType, &oneRowType, &outType, colDataGetData(pLeft->columnData, i), &oneRowData, output);
    }
  }
  return code;
}

static int32_t vectorMathUnaryOpForDecimal(SScalarParam *pCol, SScalarParam *pOut, int32_t step, int32_t i,
                                           EOperatorType op) {
  int32_t          code = 0;
  SColumnInfoData *pOutputCol = pOut->columnData;
  char            *pDec = pOutputCol->pData;
  for (; i < pCol->numOfRows && i >= 0; i += step, pDec += tDataTypes[pOutputCol->info.type].bytes) {
    if (IS_HELPER_NULL(pCol->columnData, i)) {
      colDataSetNULL(pOutputCol, i);
      continue;
    }
    SDataType colDt = GET_COL_DATA_TYPE(pCol->columnData->info), outDt = GET_COL_DATA_TYPE(pOutputCol->info);

    code = decimalOp(op, &colDt, NULL, &outDt, colDataGetData(pCol->columnData, i), NULL, pDec);
  }
  return code;
}

static int32_t vectorMathBinaryOpForDecimal(SScalarParam *pLeft, SScalarParam *pRight, SScalarParam *pOut, int32_t step,
                                            int32_t i, EOperatorType op) {
  Decimal  *output = (Decimal *)pOut->columnData->pData;
  int32_t   code = 0;
  SDataType leftType = GET_COL_DATA_TYPE(pLeft->columnData->info),
            rightType = GET_COL_DATA_TYPE(pRight->columnData->info),
            outType = GET_COL_DATA_TYPE(pOut->columnData->info);
  if (pLeft->numOfRows == pRight->numOfRows) {
    for (; i < pRight->numOfRows && i >= 0 && TSDB_CODE_SUCCESS == code; i += step, output += 1) {
      if (IS_NULL) {
        colDataSetNULL(pOut->columnData, i);
        continue;
      }
      code = decimalOp(op, &leftType, &rightType, &outType, colDataGetData(pLeft->columnData, i),
                       colDataGetData(pRight->columnData, i), output);
    }
  } else if (pLeft->numOfRows == 1) {
    code = vectorMathOpOneRowForDecimal(pLeft, pRight, pOut, step, i, op, pLeft);
  } else if (pRight->numOfRows == 1) {
    code = vectorMathOpOneRowForDecimal(pLeft, pRight, pOut, step, i, op, pRight);
  }
  return code;
}

bool compareForType(__compar_fn_t fp, int32_t optr, SColumnInfoData *pColL, int32_t idxL, SColumnInfoData *pColR,
                    int32_t idxR) {
  void *pLeftData = colDataGetData(pColL, idxL), *pRightData = colDataGetData(pColR, idxR);
  if (IS_DECIMAL_TYPE(pColL->info.type) || IS_DECIMAL_TYPE(pColR->info.type)) {
    SDecimalCompareCtx ctxL = {.pData = pLeftData,
                               .type = pColL->info.type,
                               .typeMod = typeGetTypeModFromColInfo(&pColL->info)},
                       ctxR = {.pData = pRightData,
                               .type = pColR->info.type,
                               .typeMod = typeGetTypeModFromColInfo(&pColR->info)};
    return filterDoCompare(fp, optr, &ctxL, &ctxR);
  } else {
    return filterDoCompare(fp, optr, pLeftData, pRightData);
  }
}

bool compareForTypeWithColAndHash(__compar_fn_t fp, int32_t optr, SColumnInfoData *pColL, int32_t idxL,
                                  const void *pHashData, int32_t hashType, STypeMod hashTypeMod) {
  void *pLeftData = colDataGetData(pColL, idxL);
  if (IS_DECIMAL_TYPE(pColL->info.type) || IS_DECIMAL_TYPE(hashType)) {
    SDecimalCompareCtx ctxL = {.pData = pLeftData,
                               .type = pColL->info.type,
                               .typeMod = typeGetTypeModFromColInfo(&pColL->info)},
                       ctxR = {.pData = (void *)pHashData, .type = hashType, .typeMod = hashTypeMod};
    return filterDoCompare(fp, optr, &ctxL, &ctxR);
  } else {
    return filterDoCompare(fp, optr, pLeftData, (void *)pHashData);
  }
}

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

#include "command.h"
#include "catalog.h"
#include "commandInt.h"
#include "decimal.h"
#include "nodes.h"
#include "querynodes.h"
#include "osMemory.h"
#include "osString.h"
#include "scheduler.h"
#include "systable.h"
#include "taosdef.h"
#include "tdatablock.h"
#include "tdataformat.h"
#include "tglobal.h"
#include "tgrant.h"
#include <stdarg.h>

#define COL_DATA_SET_VAL_AND_CHECK(pCol, rows, buf, isNull) \
  do {                                                      \
    int _code = colDataSetVal(pCol, rows, buf, isNull);     \
    if (TSDB_CODE_SUCCESS != _code) {                       \
      terrno = _code;                                       \
      return _code;                                         \
    }                                                       \
  } while (0)

extern SConfig* tsCfg;

static int32_t appendFmt(char* buf, int32_t bufSize, int32_t* len, const char* fmt, ...) {
  if (buf == NULL || len == NULL || *len < 0 || *len >= bufSize) return TSDB_CODE_OUT_OF_BUFFER;
  va_list ap;
  va_start(ap, fmt);
  int n = vsnprintf(buf + *len, (size_t)(bufSize - *len), fmt, ap);
  va_end(ap);
  if (n < 0 || n >= bufSize - *len) return TSDB_CODE_OUT_OF_BUFFER;
  *len += n;
  return TSDB_CODE_SUCCESS;
}

static int32_t checkTagValueSpace(int8_t type, int32_t dataLen, int64_t leftSize) {
  if (dataLen < 0) return TSDB_CODE_TSC_INVALID_VALUE;
  int64_t maxLen = dataLen;
  if (type == TSDB_DATA_TYPE_VARBINARY) maxLen = maxLen * 2 + 2;
  if (type == TSDB_DATA_TYPE_BINARY || type == TSDB_DATA_TYPE_GEOMETRY ||
      type == TSDB_DATA_TYPE_NCHAR || type == TSDB_DATA_TYPE_VARBINARY) {
    maxLen += 2;
  }
  return maxLen < leftSize ? TSDB_CODE_SUCCESS : TSDB_CODE_OUT_OF_BUFFER;
}

// Format pTagCond (SOperatorNode or SLogicConditionNode) to "tag1='v1',tag2='v2'" display string
static int32_t tagCondToDisplayStr(const SNode* pTagCond, TSlice* pBuf) {
  if (!pTagCond) return TSDB_CODE_SUCCESS;

  if (nodeType(pTagCond) == QUERY_NODE_OPERATOR) {
    SOperatorNode* pOp = (SOperatorNode*)pTagCond;
    if (pOp->pLeft && nodeType(pOp->pLeft) == QUERY_NODE_COLUMN &&
        pOp->pRight && nodeType(pOp->pRight) == QUERY_NODE_VALUE) {
      SColumnNode* pCol = (SColumnNode*)pOp->pLeft;
      SValueNode*  pVal = (SValueNode*)pOp->pRight;
      const char*  valStr = pVal->literal ? pVal->literal : "";
      QRY_ERR_RET(sliceAppend(pBuf, pCol->colName, strlen(pCol->colName)));
      QRY_ERR_RET(sliceAppend(pBuf, "='", 2));
      QRY_ERR_RET(sliceAppend(pBuf, valStr, strlen(valStr)));
      QRY_ERR_RET(sliceAppend(pBuf, "'", 1));
    }
  } else if (nodeType(pTagCond) == QUERY_NODE_LOGIC_CONDITION) {
    SLogicConditionNode* pLogic = (SLogicConditionNode*)pTagCond;
    SNode* pChild = NULL;
    bool   first = true;
    FOREACH(pChild, pLogic->pParameterList) {
      if (!first) {
        QRY_ERR_RET(sliceAppend(pBuf, ",", 1));
      }
      QRY_ERR_RET(tagCondToDisplayStr(pChild, pBuf));
      first = false;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t buildRetrieveTableRsp(SSDataBlock* pBlock, int32_t numOfCols, SRetrieveTableRsp** pRsp) {
  if (NULL == pBlock || NULL == pRsp) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t dataEncodeBufSize = blockGetEncodeSize(pBlock);
  if (dataEncodeBufSize < 0) {
    return terrno;
  }
  size_t rspSize = sizeof(SRetrieveTableRsp) + dataEncodeBufSize + PAYLOAD_PREFIX_LEN;
  *pRsp = taosMemoryCalloc(1, rspSize);
  if (NULL == *pRsp) {
    return terrno;
  }

  (*pRsp)->useconds = 0;
  (*pRsp)->completed = 1;
  (*pRsp)->precision = 0;
  (*pRsp)->compressed = 0;

  (*pRsp)->numOfRows = htobe64((int64_t)pBlock->info.rows);
  (*pRsp)->numOfCols = htonl(numOfCols);

  int32_t len = 0;
  if (pBlock->info.rows > 0) {
    len = blockEncode(pBlock, (*pRsp)->data + PAYLOAD_PREFIX_LEN, dataEncodeBufSize, numOfCols);
    if (len < 0) {
      taosMemoryFree(*pRsp);
      *pRsp = NULL;
      return terrno;
    }
    SET_PAYLOAD_LEN((*pRsp)->data, len, len);
  }

  int32_t payloadLen = len + PAYLOAD_PREFIX_LEN;
  (*pRsp)->payloadLen = htonl(payloadLen);
  (*pRsp)->compLen = htonl(payloadLen);

  return TSDB_CODE_SUCCESS;
}

static int32_t getSchemaBytes(const SSchema* pSchema) {
  if (IS_DECIMAL_TYPE(pSchema->type) && (((uint32_t)pSchema->bytes >> 24) != 0)) {
    int32_t bytes = pSchema->bytes;
    uint8_t precision = 0;
    uint8_t scale = 0;
    extractDecimalTypeInfoFromBytes(&bytes, &precision, &scale);
    return bytes;
  }

  switch (pSchema->type) {
    case TSDB_DATA_TYPE_BINARY:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_GEOMETRY:
      return (pSchema->bytes - VARSTR_HEADER_SIZE);
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_JSON:
      return (pSchema->bytes - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE;
    default:
      return pSchema->bytes;
  }
}

static const char* expandIdentifier(const char* name, char* output) {
  if (NULL == name) return "";
  bool containsEscapeChar = false;
  for (const char* p = name; *p != '\0'; ++p) {
    if (*p == TS_ESCAPE_CHAR) {
      containsEscapeChar = true;
      break;
    }
  }
  if (!containsEscapeChar) return name;
  if (NULL == output) return "";
  char* out_ptr = output;
  for (const char* src = name; *src != '\0'; ++src) {
    if (*src == TS_ESCAPE_CHAR) {
      *out_ptr++ = TS_ESCAPE_CHAR;
      *out_ptr++ = TS_ESCAPE_CHAR;
    } else {
      *out_ptr++ = *src;
    }
  }
  *out_ptr = '\0';
  return output;
}

static int32_t buildDescResultDataBlock(const STableMeta* pMeta, SSDataBlock** pOutput) {
  QRY_PARAM_CHECK(pOutput);

  SSDataBlock* pBlock = NULL;
  int32_t      code = createDataBlock(&pBlock);
  if (code) {
    return code;
  }

  SColumnInfoData infoData = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, DESCRIBE_RESULT_FIELD_LEN, 1);
  code = blockDataAppendColInfo(pBlock, &infoData);
  if (TSDB_CODE_SUCCESS == code) {
    infoData = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, DESCRIBE_RESULT_TYPE_LEN, 2);
    code = blockDataAppendColInfo(pBlock, &infoData);
  }
  if (TSDB_CODE_SUCCESS == code) {
    infoData = createColumnInfoData(TSDB_DATA_TYPE_INT, tDataTypes[TSDB_DATA_TYPE_INT].bytes, 3);
    code = blockDataAppendColInfo(pBlock, &infoData);
  }
  if (TSDB_CODE_SUCCESS == code) {
    infoData = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, DESCRIBE_RESULT_NOTE_LEN, 4);
    code = blockDataAppendColInfo(pBlock, &infoData);
  }
  bool showRef = hasColRef(pMeta->tableType);
  bool showCompress = !showRef && tableMetaShowCompressOptions(pMeta);
  if (TSDB_CODE_SUCCESS == code && (showRef || showCompress)) {
    int32_t bytes = showRef ? DESCRIBE_RESULT_COL_REF_LEN : DESCRIBE_RESULT_COPRESS_OPTION_LEN;
    infoData = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, bytes, 5);
    code = blockDataAppendColInfo(pBlock, &infoData);
  }
  if (TSDB_CODE_SUCCESS == code && showCompress) {
    infoData = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, DESCRIBE_RESULT_COPRESS_OPTION_LEN, 6);
    code = blockDataAppendColInfo(pBlock, &infoData);
  }
  if (TSDB_CODE_SUCCESS == code && showCompress) {
    infoData = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, DESCRIBE_RESULT_COPRESS_OPTION_LEN, 7);
    code = blockDataAppendColInfo(pBlock, &infoData);
  }
  if (TSDB_CODE_SUCCESS == code) {
    *pOutput = pBlock;
  } else {
    (void)blockDataDestroy(pBlock);
  }
  return code;
}

// Find the first SColRef entry whose id matches colId.  Returns NULL if not found.
static const SColRef* findTagRefByColId(const SColRef* refs, int32_t count, col_id_t colId) {
  for (int32_t r = 0; r < count; r++) {
    if (refs[r].id == colId) return &refs[r];
  }
  return NULL;
}

static int32_t setDescResultIntoDataBlock(bool sysInfoUser, SSDataBlock* pBlock, int32_t numOfRows, STableMeta* pMeta,
                                          int8_t biMode) {
  int32_t blockCap = (biMode != 0) ? numOfRows + 1 : numOfRows;
  QRY_ERR_RET(blockDataEnsureCapacity(pBlock, blockCap));
  pBlock->info.rows = 0;

  // field
  SColumnInfoData* pCol1 = taosArrayGet(pBlock->pDataBlock, 0);
  // Type
  SColumnInfoData* pCol2 = taosArrayGet(pBlock->pDataBlock, 1);
  // Length
  SColumnInfoData* pCol3 = taosArrayGet(pBlock->pDataBlock, 2);
  // Note
  SColumnInfoData* pCol4 = taosArrayGet(pBlock->pDataBlock, 3);
  // encode
  SColumnInfoData* pCol5 = NULL;
  // compress
  SColumnInfoData* pCol6 = NULL;
  // level
  SColumnInfoData* pCol7 = NULL;
  // colref
  SColumnInfoData* pCol8 = NULL;
  if (tableMetaShowCompressOptions(pMeta)) {
    pCol5 = taosArrayGet(pBlock->pDataBlock, 4);
    pCol6 = taosArrayGet(pBlock->pDataBlock, 5);
    pCol7 = taosArrayGet(pBlock->pDataBlock, 6);
  }

  if (hasColRef(pMeta->tableType)) {
    pCol8 = taosArrayGet(pBlock->pDataBlock, 4);
  }

  int32_t fillTagCol = 0;
  char    buf[DESCRIBE_RESULT_FIELD_LEN] = {0};
  for (int32_t i = 0; i < numOfRows; ++i) {
    if (invisibleColumn(sysInfoUser, pMeta->tableType, pMeta->schema[i].flags)) {
      continue;
    }
    STR_TO_VARSTR(buf, pMeta->schema[i].name);
    COL_DATA_SET_VAL_AND_CHECK(pCol1, pBlock->info.rows, buf, false);

    if (IS_DECIMAL_TYPE(pMeta->schema[i].type) && withExtSchema(pMeta->tableType)) {
      uint8_t prec = 0, scale = 0;
      if (pMeta->schemaExt != NULL && i < pMeta->tableInfo.numOfColumns) {
        decimalFromTypeMod(pMeta->schemaExt[i].typeMod, &prec, &scale);
      } else if (((uint32_t)pMeta->schema[i].bytes >> 24) != 0) {
        int32_t bytes = pMeta->schema[i].bytes;
        extractDecimalTypeInfoFromBytes(&bytes, &prec, &scale);
      }
      size_t len = snprintf(buf + VARSTR_HEADER_SIZE, DESCRIBE_RESULT_FIELD_LEN - VARSTR_HEADER_SIZE, "%s(%hhu, %hhu)",
                            tDataTypes[pMeta->schema[i].type].name, prec, scale);
      varDataSetLen(buf, len);
    } else {
      STR_TO_VARSTR(buf, tDataTypes[pMeta->schema[i].type].name);
    }
    COL_DATA_SET_VAL_AND_CHECK(pCol2, pBlock->info.rows, buf, false);
    int32_t bytes = getSchemaBytes(pMeta->schema + i);
    COL_DATA_SET_VAL_AND_CHECK(pCol3, pBlock->info.rows, (const char*)&bytes, false);
    if (TSDB_VIEW_TABLE != pMeta->tableType) {
      if (i >= pMeta->tableInfo.numOfColumns) {
        STR_TO_VARSTR(buf, "TAG");
        fillTagCol = 1;
      } else if (i == 1 && pMeta->schema[i].flags & COL_IS_KEY) {
        STR_TO_VARSTR(buf, "COMPOSITE KEY")
      } else {
        STR_TO_VARSTR(buf, "");
      }
    } else {
      STR_TO_VARSTR(buf, "VIEW COL");
    }
    COL_DATA_SET_VAL_AND_CHECK(pCol4, pBlock->info.rows, buf, false);
    if (tableMetaShowCompressOptions(pMeta)) {
      if (i < pMeta->tableInfo.numOfColumns) {
        STR_TO_VARSTR(buf, columnEncodeStr(COMPRESS_L1_TYPE_U32(pMeta->schemaExt[i].compress)));
        COL_DATA_SET_VAL_AND_CHECK(pCol5, pBlock->info.rows, buf, false);
        STR_TO_VARSTR(buf, columnCompressStr(COMPRESS_L2_TYPE_U32(pMeta->schemaExt[i].compress)));
        COL_DATA_SET_VAL_AND_CHECK(pCol6, pBlock->info.rows, buf, false);
        STR_TO_VARSTR(buf, columnLevelStr(COMPRESS_L2_TYPE_LEVEL_U32(pMeta->schemaExt[i].compress)));
        COL_DATA_SET_VAL_AND_CHECK(pCol7, pBlock->info.rows, buf, false);
      } else {
        STR_TO_VARSTR(buf, fillTagCol == 0 ? "" : "disabled");
        COL_DATA_SET_VAL_AND_CHECK(pCol5, pBlock->info.rows, buf, false);
        STR_TO_VARSTR(buf, fillTagCol == 0 ? "" : "disabled");
        COL_DATA_SET_VAL_AND_CHECK(pCol6, pBlock->info.rows, buf, false);
        STR_TO_VARSTR(buf, fillTagCol == 0 ? "" : "disabled");
        COL_DATA_SET_VAL_AND_CHECK(pCol7, pBlock->info.rows, buf, false);
      }
    } else if (hasColRef(pMeta->tableType) && (pMeta->colRef || pMeta->tagRef)) {
      bool isTagRow = (i >= pMeta->tableInfo.numOfColumns);
      STR_TO_VARSTR(buf, "");  // default: empty ref

      const SColRef* pRef = NULL;
      if (!isTagRow && pMeta->colRef && i < pMeta->numOfColRefs) {
        // column: match by position (colRef is always aligned with schema columns)
        pRef = &pMeta->colRef[i];
      } else if (isTagRow && pMeta->tagRef) {
        // tag: match by colId  -  tagRef is appended in SET TAG order, not schema position order
        pRef = findTagRefByColId(pMeta->tagRef, pMeta->numOfTagRefs, pMeta->schema[i].colId);
      }

      if (pRef && pRef->hasRef) {
        char refColName[TSDB_EXT_SOURCE_NAME_LEN + TSDB_DB_NAME_LEN + TSDB_NAME_DELIMITER_LEN + TSDB_COL_FNAME_LEN +
                        1024 + 4] = {0};

        TSlice strBuf = {0};
        sliceInit(&strBuf, refColName, sizeof(refColName));

        if (pRef->refType == 1 && pRef->refSourceName[0] != '\0') {
          QRY_ERR_RET(sliceAppend(&strBuf, pRef->refSourceName, strlen(pRef->refSourceName)));
          QRY_ERR_RET(sliceAppend(&strBuf, ".", 1));
        }
        QRY_ERR_RET(sliceAppend(&strBuf, pRef->refDbName, strlen(pRef->refDbName)));
        QRY_ERR_RET(sliceAppend(&strBuf, ".", 1));
        QRY_ERR_RET(sliceAppend(&strBuf, pRef->refTableName, strlen(pRef->refTableName)));
        QRY_ERR_RET(sliceAppend(&strBuf, ".", 1));
        QRY_ERR_RET(sliceAppend(&strBuf, pRef->refColName, strlen(pRef->refColName)));
        if (pRef->tagCondJson) {
          SNode* pTagCond = NULL;
          if (TSDB_CODE_SUCCESS == nodesStringToNode(pRef->tagCondJson, &pTagCond)) {
            QRY_ERR_RET(sliceAppend(&strBuf, " (", 2));
            QRY_ERR_RET(tagCondToDisplayStr(pTagCond, &strBuf));
            QRY_ERR_RET(sliceAppend(&strBuf, ")", 1));
            nodesDestroyNode(pTagCond);
          }
        }
        const SReferenceEntry *pReference =
            tVtableReferenceForColumn(&pMeta->referenceExt, pRef->id);
        if (pReference != NULL) {
          QRY_ERR_RET(nodesFormatReferenceSource(pRef, pReference, refColName,
                                                DESCRIBE_RESULT_COL_REF_LEN - VARSTR_HEADER_SIZE + 1));
        }
        STR_TO_VARSTR(buf, refColName);
      }

      COL_DATA_SET_VAL_AND_CHECK(pCol8, pBlock->info.rows, buf, false);
    }

    fillTagCol = 0;

    ++(pBlock->info.rows);
  }
  if (pMeta->tableType == TSDB_SUPER_TABLE && biMode != 0) {
    STR_TO_VARSTR(buf, "tbname");
    COL_DATA_SET_VAL_AND_CHECK(pCol1, pBlock->info.rows, buf, false);
    STR_TO_VARSTR(buf, "VARCHAR");
    COL_DATA_SET_VAL_AND_CHECK(pCol2, pBlock->info.rows, buf, false);
    int32_t bytes = TSDB_TABLE_NAME_LEN - 1;
    COL_DATA_SET_VAL_AND_CHECK(pCol3, pBlock->info.rows, (const char*)&bytes, false);
    STR_TO_VARSTR(buf, "TAG");
    COL_DATA_SET_VAL_AND_CHECK(pCol4, pBlock->info.rows, buf, false);
    ++(pBlock->info.rows);
  }
  if (pBlock->info.rows <= 0) {
    qError("no permission to view any columns");
    return TSDB_CODE_PAR_PERMISSION_DENIED;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t execDescribe(bool sysInfoUser, SNode* pStmt, SRetrieveTableRsp** pRsp, int8_t biMode) {
  SDescribeStmt* pDesc = (SDescribeStmt*)pStmt;
  if (NULL == pDesc || NULL == pDesc->pMeta) {
    return TSDB_CODE_INVALID_PARA;
  }
  int32_t numOfRows = TABLE_TOTAL_COL_NUM(pDesc->pMeta);

  SSDataBlock* pBlock = NULL;
  int32_t      code = buildDescResultDataBlock(pDesc->pMeta, &pBlock);
  if (TSDB_CODE_SUCCESS == code) {
    code = setDescResultIntoDataBlock(sysInfoUser, pBlock, numOfRows, pDesc->pMeta, biMode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (pDesc->pMeta) {
      if (hasColRef(pDesc->pMeta->tableType)) {
        code = buildRetrieveTableRsp(pBlock, DESCRIBE_RESULT_COLS_REF, pRsp);
      } else if (tableMetaShowCompressOptions(pDesc->pMeta)) {
        code = buildRetrieveTableRsp(pBlock, DESCRIBE_RESULT_COLS_COMPRESS, pRsp);
      } else {
        code = buildRetrieveTableRsp(pBlock, DESCRIBE_RESULT_COLS, pRsp);
      }
    } else {
      code = buildRetrieveTableRsp(pBlock, DESCRIBE_RESULT_COLS, pRsp);
    }
  }
  (void)blockDataDestroy(pBlock);
  return code;
}

static int32_t execResetQueryCache(SResetQueryCacheStmt* pStmt) {
  if (NULL != pStmt && pStmt->forExtSource) {
    return TSDB_CODE_INVALID_PARA;
  }
  return catalogClearCache();
}

static int32_t buildCreateDBResultDataBlock(SSDataBlock** pOutput) {
  QRY_PARAM_CHECK(pOutput);

  SSDataBlock* pBlock = NULL;
  int32_t      code = createDataBlock(&pBlock);
  if (code) {
    return code;
  }

  SColumnInfoData infoData = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, SHOW_CREATE_DB_RESULT_FIELD1_LEN, 1);
  code = blockDataAppendColInfo(pBlock, &infoData);
  if (TSDB_CODE_SUCCESS == code) {
    infoData = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, SHOW_CREATE_DB_RESULT_FIELD2_LEN, 2);
    code = blockDataAppendColInfo(pBlock, &infoData);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pOutput = pBlock;
  } else {
    (void)blockDataDestroy(pBlock);
  }
  return code;
}

int64_t getValOfDiffPrecision(int8_t unit, int64_t val) {
  int64_t v = 0;
  switch (unit) {
    case 's':
      v = val / 1000;
      break;
    case 'm':
      v = val / tsTickPerMin[TSDB_TIME_PRECISION_MILLI];
      break;
    case 'h':
      v = val / (tsTickPerMin[TSDB_TIME_PRECISION_MILLI] * 60);
      break;
    case 'd':
      v = val / (tsTickPerMin[TSDB_TIME_PRECISION_MILLI] * 24 * 60);
      break;
    case 'w':
      v = val / (tsTickPerMin[TSDB_TIME_PRECISION_MILLI] * 24 * 60 * 7);
      break;
    default:
      break;
  }

  return v;
}

static int32_t buildRetension(SArray* pRetension, char** ppRetentions) {
  size_t size = taosArrayGetSize(pRetension);
  if (size == 0) {
    *ppRetentions = NULL;
    return TSDB_CODE_SUCCESS;
  }

  if (size > TSDB_RETENTION_MAX) {
    return TSDB_CODE_TSC_INVALID_VALUE;
  }
  size_t lMaxLen = size * 64 + 1;
  char*  p1 = taosMemoryCalloc(1, lMaxLen);
  if (NULL == p1) {
    return terrno;
  }
  int32_t len = 0;

  for (int32_t i = 0; i < size; ++i) {
    SRetention* p = TARRAY_GET_ELEM(pRetension, i);
    if (p->freqUnit == 0 || p->keepUnit == 0 || strchr("smhdw", p->freqUnit) == NULL ||
        strchr("smhdw", p->keepUnit) == NULL) {
      taosMemoryFree(p1);
      return TSDB_CODE_TSC_INVALID_VALUE;
    }
    int64_t     v1 = getValOfDiffPrecision(p->freqUnit, p->freq);
    int64_t     v2 = getValOfDiffPrecision(p->keepUnit, p->keep);
    int32_t    code;
    if (i == 0) {
      code = appendFmt(p1, lMaxLen, &len, "-:%" PRId64 "%c", v2, p->keepUnit);
    } else {
      code = appendFmt(p1, lMaxLen, &len, "%" PRId64 "%c:%" PRId64 "%c", v1, p->freqUnit, v2, p->keepUnit);
    }
    if (code == TSDB_CODE_SUCCESS && i < size - 1) {
      code = appendFmt(p1, lMaxLen, &len, ",");
    }
    if (code != TSDB_CODE_SUCCESS) {
      taosMemoryFree(p1);
      return code;
    }
  }

  *ppRetentions = p1;
  return TSDB_CODE_SUCCESS;
}

static const char* cacheModelStr(int8_t cacheModel) {
  switch (cacheModel) {
    case TSDB_CACHE_MODEL_NONE:
      return TSDB_CACHE_MODEL_NONE_STR;
    case TSDB_CACHE_MODEL_LAST_ROW:
      return TSDB_CACHE_MODEL_LAST_ROW_STR;
    case TSDB_CACHE_MODEL_LAST_VALUE:
      return TSDB_CACHE_MODEL_LAST_VALUE_STR;
    case TSDB_CACHE_MODEL_BOTH:
      return TSDB_CACHE_MODEL_BOTH_STR;
    default:
      break;
  }
  return TSDB_CACHE_MODEL_NONE_STR;
}

static const char* encryptAlgorithmStr(int8_t encryptAlgorithm, char* algorithmsId) {
  if (algorithmsId[0] != '\0') {
    return algorithmsId;
  } else if (encryptAlgorithm != 0) {
    switch (encryptAlgorithm) {
      case TSDB_ENCRYPT_ALGO_NONE:
        return TSDB_ENCRYPT_ALGO_NONE_STR;
      case TSDB_ENCRYPT_ALGO_SM4:
        return TSDB_ENCRYPT_ALGO_SM4_STR;
      default:
        break;
    }
    return TSDB_CACHE_MODEL_NONE_STR;
  }

  return TSDB_CACHE_MODEL_NONE_STR;
}

int32_t formatDurationOrKeep(char* buffer, int64_t bufSize, int32_t timeInMinutes) {
  if (buffer == NULL || bufSize <= 0) {
    return 0;
  }
  int32_t len = 0;
  if (timeInMinutes % 1440 == 0) {
    int32_t days = timeInMinutes / 1440;
    len = snprintf(buffer, bufSize, "%dd", days);
  } else if (timeInMinutes % 60 == 0) {
    int32_t hours = timeInMinutes / 60;
    len = snprintf(buffer, bufSize, "%dh", hours);
  } else {
    len = snprintf(buffer, bufSize, "%dm", timeInMinutes);
  }
  return len;
}

static int32_t setCreateDBResultIntoDataBlock(SSDataBlock* pBlock, char* dbName, char* dbFName, SDbCfgInfo* pCfg) {
  QRY_ERR_RET(blockDataEnsureCapacity(pBlock, 1));
  pBlock->info.rows = 1;

  SColumnInfoData* pCol1 = taosArrayGet(pBlock->pDataBlock, 0);
  char             buf1[SHOW_CREATE_DB_RESULT_FIELD1_LEN] = {0};
  STR_TO_VARSTR(buf1, dbName);
  COL_DATA_SET_VAL_AND_CHECK(pCol1, 0, buf1, false);

  SColumnInfoData* pCol2 = taosArrayGet(pBlock->pDataBlock, 1);
  char             buf2[SHOW_CREATE_DB_RESULT_FIELD2_LEN] = {0};
  int32_t          len = 0;
  char*            prec = NULL;
  switch (pCfg->precision) {
    case TSDB_TIME_PRECISION_MILLI:
      prec = TSDB_TIME_PRECISION_MILLI_STR;
      break;
    case TSDB_TIME_PRECISION_MICRO:
      prec = TSDB_TIME_PRECISION_MICRO_STR;
      break;
    case TSDB_TIME_PRECISION_NANO:
      prec = TSDB_TIME_PRECISION_NANO_STR;
      break;
    default:
      prec = "none";
      break;
  }

  char* pRetentions = NULL;
  QRY_ERR_RET(buildRetension(pCfg->pRetensions, &pRetentions));
  int32_t dbFNameLen = strlen(dbFName);
  int32_t hashPrefix = 0;
  if (pCfg->hashPrefix > 0) {
    hashPrefix = pCfg->hashPrefix - dbFNameLen - 1;
  } else if (pCfg->hashPrefix < 0) {
    hashPrefix = pCfg->hashPrefix + dbFNameLen + 1;
  }
  char durationStr[128] = {0};
  char keep0Str[128] = {0};
  char keep1Str[128] = {0};
  char keep2Str[128] = {0};
  char compactIntervalStr[13] = {0};
  char compactStartTimeStr[13] = {0};
  char compactEndTimeStr[13] = {0};

  int32_t lenDuration = formatDurationOrKeep(durationStr, sizeof(durationStr), pCfg->daysPerFile);
  int32_t lenKeep0 = formatDurationOrKeep(keep0Str, sizeof(keep0Str), pCfg->daysToKeep0);
  int32_t lenKeep1 = formatDurationOrKeep(keep1Str, sizeof(keep1Str), pCfg->daysToKeep1);
  int32_t lenKeep2 = formatDurationOrKeep(keep2Str, sizeof(keep2Str), pCfg->daysToKeep2);
  UNUSED(formatDurationOrKeep(compactIntervalStr, sizeof(compactIntervalStr), pCfg->compactInterval));
  UNUSED(formatDurationOrKeep(compactStartTimeStr, sizeof(compactStartTimeStr), pCfg->compactStartTime));
  UNUSED(formatDurationOrKeep(compactEndTimeStr, sizeof(compactEndTimeStr), pCfg->compactEndTime));

  if (IS_SYS_DBNAME(dbName)) {
    int32_t code = appendFmt(buf2 + VARSTR_HEADER_SIZE, SHOW_CREATE_DB_RESULT_FIELD2_LEN - VARSTR_HEADER_SIZE,
                             &len, "CREATE DATABASE `%s`", dbName);
    if (code != TSDB_CODE_SUCCESS) {
      taosMemoryFree(pRetentions);
      return code;
    }
  } else {
    int32_t code =
        appendFmt(buf2 + VARSTR_HEADER_SIZE, SHOW_CREATE_DB_RESULT_FIELD2_LEN - VARSTR_HEADER_SIZE, &len,
                  "CREATE DATABASE `%s` BUFFER %d CACHESIZE %d CACHEMODEL '%s' CACHESHARDBITS %d COMP %d DURATION %s "
                  "WAL_FSYNC_PERIOD %d MAXROWS %d MINROWS %d STT_TRIGGER %d KEEP %s,%s,%s PAGES %d PAGESIZE %d "
                  "PRECISION '%s' REPLICA %d "
                  "WAL_LEVEL %d VGROUPS %d SINGLE_STABLE %d TABLE_PREFIX %d TABLE_SUFFIX %d TSDB_PAGESIZE %d "
                  "WAL_RETENTION_PERIOD %d WAL_RETENTION_SIZE %" PRId64
                  " KEEP_TIME_OFFSET %d ENCRYPT_ALGORITHM '%s' SS_CHUNKPAGES %d SS_KEEPLOCAL %dm SS_COMPACT %d "
                  "COMPACT_INTERVAL %s COMPACT_TIME_RANGE %s,%s COMPACT_TIME_OFFSET %" PRIi8
                  "h IS_AUDIT %d SECURE_DELETE %d ALLOW_DROP %d SECURITY_LEVEL %d",
                  dbName, pCfg->buffer, pCfg->cacheSize, cacheModelStr(pCfg->cacheLast), pCfg->cacheShardBits,
                  pCfg->compression, durationStr, pCfg->walFsyncPeriod, pCfg->maxRows, pCfg->minRows, pCfg->sstTrigger,
                  keep0Str, keep1Str, keep2Str, pCfg->pages, pCfg->pageSize, prec, pCfg->replications, pCfg->walLevel,
                  pCfg->numOfVgroups, 1 == pCfg->numOfStables, hashPrefix, pCfg->hashSuffix, pCfg->tsdbPageSize,
                  pCfg->walRetentionPeriod, pCfg->walRetentionSize, pCfg->keepTimeOffset,
                  encryptAlgorithmStr(pCfg->encryptAlgr, pCfg->algorithmsId), pCfg->ssChunkSize, pCfg->ssKeepLocal,
                  pCfg->ssCompact, compactIntervalStr, compactStartTimeStr, compactEndTimeStr, pCfg->compactTimeOffset,
                  pCfg->isAudit, pCfg->secureDelete, pCfg->allowDrop, pCfg->securityLevel);
    if (code != TSDB_CODE_SUCCESS) {
      taosMemoryFree(pRetentions);
      return code;
    }

    if (pRetentions) {
      code = appendFmt(buf2 + VARSTR_HEADER_SIZE, SHOW_CREATE_DB_RESULT_FIELD2_LEN - VARSTR_HEADER_SIZE, &len,
                       " RETENTIONS %s", pRetentions);
      if (code != TSDB_CODE_SUCCESS) {
        taosMemoryFree(pRetentions);
        return code;
      }
    }
  }

  taosMemoryFree(pRetentions);

  (varDataLen(buf2)) = len;

  COL_DATA_SET_VAL_AND_CHECK(pCol2, 0, buf2, false);

  return TSDB_CODE_SUCCESS;
}

static int32_t execShowCreateDatabase(SShowCreateDatabaseStmt* pStmt, SRetrieveTableRsp** pRsp) {
  SSDataBlock* pBlock = NULL;
  int32_t      code = buildCreateDBResultDataBlock(&pBlock);
  if (TSDB_CODE_SUCCESS == code) {
    code = setCreateDBResultIntoDataBlock(pBlock, pStmt->dbName, pStmt->dbFName, pStmt->pCfg);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildRetrieveTableRsp(pBlock, SHOW_CREATE_DB_RESULT_COLS, pRsp);
  }
  (void)blockDataDestroy(pBlock);
  return code;
}

static int32_t buildCreateTbResultDataBlock(SSDataBlock** pOutput, bool useBlob) {
  QRY_PARAM_CHECK(pOutput);

  SSDataBlock* pBlock = NULL;
  int32_t      code = createDataBlock(&pBlock);
  if (code) {
    return code;
  }

  SColumnInfoData infoData = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, SHOW_CREATE_TB_RESULT_FIELD1_LEN, 1);
  code = blockDataAppendColInfo(pBlock, &infoData);
  if (TSDB_CODE_SUCCESS == code) {
    // The "Create Table" column is BLOB (4-byte length header) only when the DDL can
    // exceed the 2-byte varstr cap; otherwise it stays VARCHAR (the historical type).
    int8_t  col2Type = useBlob ? TSDB_DATA_TYPE_BLOB : TSDB_DATA_TYPE_VARCHAR;
    int32_t col2Bytes = useBlob ? SHOW_CREATE_TB_RESULT_FIELD2_BYTES : SHOW_CREATE_TB_RESULT_FIELD2_LEN;
    infoData = createColumnInfoData(col2Type, col2Bytes, 2);
    code = blockDataAppendColInfo(pBlock, &infoData);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pOutput = pBlock;
  } else {
    (void)blockDataDestroy(pBlock);
  }
  return code;
}

static int32_t buildCreateViewResultDataBlock(SSDataBlock** pOutput) {
  QRY_PARAM_CHECK(pOutput);

  SSDataBlock* pBlock = NULL;
  int32_t      code = createDataBlock(&pBlock);
  if (code) {
    return code;
  }

  SColumnInfoData infoData = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, SHOW_CREATE_VIEW_RESULT_FIELD1_LEN, 1);
  code = blockDataAppendColInfo(pBlock, &infoData);
  if (TSDB_CODE_SUCCESS == code) {
    infoData = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, SHOW_CREATE_VIEW_RESULT_FIELD2_LEN, 2);
    code = blockDataAppendColInfo(pBlock, &infoData);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pOutput = pBlock;
  } else {
    (void)blockDataDestroy(pBlock);
  }
  return code;
}

static int32_t buildColRefFilterSQL(STableCfg* pCfg, char*** ppFilterSQL, int32_t* pBufSize) {
  const int32_t whereLen = sizeof(" WHERE ") - 1;
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t decodeCode = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SNode*  pCond = NULL;

  if (!hasColRef(pCfg->tableType) || NULL == pCfg->pColRefs) {
    goto _return;
  }
  int32_t start = TSDB_VIRTUAL_CHILD_TABLE == pCfg->tableType ? 1 : 0;
  for (int32_t i = start; i < pCfg->numOfColumns; ++i) {
    const SColRef* pRef = &pCfg->pColRefs[i];
    if (!pRef->hasRef || 1 != pRef->refType || (0 == pRef->filterCondLen && NULL == pRef->filterCondJson)) {
      continue;
    }
    QUERY_CHECK_NULL(pRef->filterCondJson, code, lino, _return, TSDB_CODE_VTABLE_INVALID_EXT_FILTER);
    QUERY_CHECK_CONDITION(pRef->filterCondLen > 0 && strlen(pRef->filterCondJson) == pRef->filterCondLen, code, lino,
                          _return, TSDB_CODE_VTABLE_INVALID_EXT_FILTER);
    decodeCode = nodesStringToNode(pRef->filterCondJson, &pCond);
    code = TSDB_CODE_SUCCESS != decodeCode && TSDB_CODE_OUT_OF_MEMORY != decodeCode
               ? TSDB_CODE_VTABLE_INVALID_EXT_FILTER
               : decodeCode;
    QUERY_CHECK_CODE(code, lino, _return);
    QUERY_CHECK_NULL(pCond, code, lino, _return, TSDB_CODE_VTABLE_INVALID_EXT_FILTER);
    code = nodesRestoreExternalFilterLiterals(&pCond, true);
    QUERY_CHECK_CODE(code, lino, _return);

    // TDengine DDL uses the same backtick and string escaping as the MySQL renderer.
    // This fragment is echoed back into SHOW CREATE TABLE as part of the virtual
    // table definition, so it is TDengine syntax that the user can re-issue against
    // TDengine - it never becomes remote SQL and must NOT follow the source dialect
    // (an Oracle virtual table still needs backtick identifiers here).  The remote
    // side renders the pushed filter through the plan renderer instead.
    int32_t sqlLen = 0;
    code = nodesExprToExtSQL(pCond, EXT_SQL_DIALECT_MYSQL, NULL, 0, &sqlLen);
    QUERY_CHECK_CODE(code, lino, _return);
    QUERY_CHECK_CONDITION(sqlLen > 0 && sqlLen <= UINT16_MAX, code, lino, _return, TSDB_CODE_OUT_OF_BUFFER);
    QUERY_CHECK_CONDITION(*pBufSize <= INT32_MAX - sqlLen - whereLen, code, lino, _return, TSDB_CODE_OUT_OF_BUFFER);
    if (NULL == *ppFilterSQL) {
      *ppFilterSQL = taosMemoryCalloc(pCfg->numOfColumns, sizeof(char*));
      QUERY_CHECK_NULL(*ppFilterSQL, code, lino, _return, terrno);
    }
    (*ppFilterSQL)[i] = taosMemoryMalloc(sqlLen + 1);
    QUERY_CHECK_NULL((*ppFilterSQL)[i], code, lino, _return, terrno);
    code = nodesExprToExtSQL(pCond, EXT_SQL_DIALECT_MYSQL, (*ppFilterSQL)[i], sqlLen + 1, &sqlLen);
    QUERY_CHECK_CODE(code, lino, _return);
    *pBufSize += sqlLen + whereLen;
    nodesDestroyNode(pCond);
    pCond = NULL;
  }

_return:
  nodesDestroyNode(pCond);
  if (TSDB_CODE_SUCCESS != code) {
    if (TSDB_CODE_SUCCESS != decodeCode) {
      qError("%s failed at line %d since %s, decode error:%s", __func__, lino, tstrerror(code), tstrerror(decodeCode));
    } else {
      qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    }
  }
  return code;
}

static int32_t appendColumnFields(char* buf, int32_t bufSize, int32_t* len, STableCfg* pCfg, char** pFilterSQL) {
  char expandName[(SHOW_CREATE_TB_RESULT_FIELD1_LEN << 1) + 1] = {0};
  // For an inherited virtual super table, columns [1, ownColStart) are inherited
  // from parents and must NOT be listed inline (they are expressed by BASE ON).
  // Emit only ts (index 0) plus own columns [ownColStart, numOfColumns).
  int32_t inheritStart = 0, inheritEnd = 0;
  if (TSDB_SUPER_TABLE == pCfg->tableType && pCfg->numParents > 0 && pCfg->ownColStart > 1) {
    inheritStart = 1;
    inheritEnd = pCfg->ownColStart;
  }
  bool emitted = false;
  for (int32_t i = 0; i < pCfg->numOfColumns; ++i) {
    if (i >= inheritStart && i < inheritEnd) {
      continue;
    }
    SSchema* pSchema = pCfg->pSchemas + i;
    SColRef* pRef = pCfg->pColRefs ? pCfg->pColRefs + i : NULL;
#define LTYPE_LEN                                    \
  (32 + 60 + TSDB_COL_FNAME_LEN + TSDB_DB_NAME_LEN + \
   10)  // 60 byte for compress info, TSDB_COL_FNAME_LEN + TSDB_DB_NAME_LEN for column ref
    char type[LTYPE_LEN];
    int typeLen = 0;
    if (appendFmt(type, LTYPE_LEN, &typeLen, "%s", tDataTypes[pSchema->type].name) != TSDB_CODE_SUCCESS) return TSDB_CODE_OUT_OF_BUFFER;
    if (TSDB_DATA_TYPE_VARCHAR == pSchema->type || TSDB_DATA_TYPE_VARBINARY == pSchema->type ||
        TSDB_DATA_TYPE_GEOMETRY == pSchema->type) {
      if (appendFmt(type, LTYPE_LEN, &typeLen, "(%d)", (int32_t)(pSchema->bytes - VARSTR_HEADER_SIZE)) != TSDB_CODE_SUCCESS) return TSDB_CODE_OUT_OF_BUFFER;
    } else if (TSDB_DATA_TYPE_NCHAR == pSchema->type) {
      if (appendFmt(type, LTYPE_LEN, &typeLen, "(%d)",
                    (int32_t)((pSchema->bytes - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE)) != TSDB_CODE_SUCCESS) return TSDB_CODE_OUT_OF_BUFFER;
    } else if (IS_DECIMAL_TYPE(pSchema->type)) {
      uint8_t precision = 0, scale = 0;
      if (pCfg->pSchemaExt) {
        decimalFromTypeMod(pCfg->pSchemaExt[i].typeMod, &precision, &scale);
      } else if ((((uint32_t)pSchema->bytes) >> 24) != 0) {
        int32_t bytes = pSchema->bytes;
        extractDecimalTypeInfoFromBytes(&bytes, &precision, &scale);
      }
      if (appendFmt(type, LTYPE_LEN, &typeLen, "(%d,%d)", precision, scale) != TSDB_CODE_SUCCESS) return TSDB_CODE_OUT_OF_BUFFER;
    }

    if (tsShowFullCreateTableColumn && pCfg->pSchemaExt && pCfg->pSchemaExt[i].compress != 0) {
      if (appendFmt(type, LTYPE_LEN, &typeLen, " ENCODE \'%s\'", columnEncodeStr(COMPRESS_L1_TYPE_U32(pCfg->pSchemaExt[i].compress))) != TSDB_CODE_SUCCESS ||
          appendFmt(type, LTYPE_LEN, &typeLen, " COMPRESS \'%s\'", columnCompressStr(COMPRESS_L2_TYPE_U32(pCfg->pSchemaExt[i].compress))) != TSDB_CODE_SUCCESS ||
          appendFmt(type, LTYPE_LEN, &typeLen, " LEVEL \'%s\'", columnLevelStr(COMPRESS_L2_TYPE_LEVEL_U32(pCfg->pSchemaExt[i].compress))) != TSDB_CODE_SUCCESS) return TSDB_CODE_OUT_OF_BUFFER;
    }

    if (hasColRef(pCfg->tableType) && pRef && pRef->hasRef) {
      const SVtableBindingLink *pLink = tVtableBindingForColumn(&pCfg->referenceExt, pRef->id);
      if (pLink != NULL && (pLink->bindingKind == VTABLE_BINDING_REFERENCE ||
                            pLink->bindingKind == VTABLE_BINDING_SERIES)) {
        if (appendFmt(type, LTYPE_LEN, &typeLen, " FROM `%s`.", expandIdentifier(pLink->alias, expandName)) != TSDB_CODE_SUCCESS ||
            appendFmt(type, LTYPE_LEN, &typeLen, "`%s`", expandIdentifier(pRef->refColName, expandName)) != TSDB_CODE_SUCCESS)
          return TSDB_CODE_OUT_OF_BUFFER;
      } else {
      if (pRef->refType == 1 && pRef->refSourceName[0] != '\0') {
        /* Render the schema explicitly when the reference carries one: a
         * four-part SQL Server display form is re-parsed with the middle
         * segment as the schema, so replaying a rendered statement without it
         * would silently bind another namespace.  SQL Server only stores a
         * schema here when the reference path named one; PostgreSQL stores its
         * creation-time default schema, whose five-part form also replays. */
        if (appendFmt(type, LTYPE_LEN, &typeLen, " FROM `%s`", pRef->refSourceName) != TSDB_CODE_SUCCESS ||
            appendFmt(type, LTYPE_LEN, &typeLen, ".`%s`", pRef->refDbName) != TSDB_CODE_SUCCESS) return TSDB_CODE_OUT_OF_BUFFER;
        if (pRef->refSchemaName[0] != '\0' &&
            appendFmt(type, LTYPE_LEN, &typeLen, ".`%s`", pRef->refSchemaName) != TSDB_CODE_SUCCESS) return TSDB_CODE_OUT_OF_BUFFER;
      } else {
        if (appendFmt(type, LTYPE_LEN, &typeLen, " FROM `%s`", pRef->refDbName) != TSDB_CODE_SUCCESS) return TSDB_CODE_OUT_OF_BUFFER;
      }
      if (appendFmt(type, LTYPE_LEN, &typeLen, ".") != TSDB_CODE_SUCCESS || appendFmt(type, LTYPE_LEN, &typeLen, "`%s`", expandIdentifier(pRef->refTableName, expandName)) != TSDB_CODE_SUCCESS || appendFmt(type, LTYPE_LEN, &typeLen, ".") != TSDB_CODE_SUCCESS || appendFmt(type, LTYPE_LEN, &typeLen, "`%s`", expandIdentifier(pRef->refColName, expandName)) != TSDB_CODE_SUCCESS) return TSDB_CODE_OUT_OF_BUFFER;
      }
    }

    if (!(pSchema->flags & COL_IS_KEY)) {
      if (appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len, "%s`%s` %s", (emitted ? ", " : ""), expandIdentifier(pSchema->name, expandName), type) != TSDB_CODE_SUCCESS) return TSDB_CODE_OUT_OF_BUFFER;
    } else {
      char* pk = "COMPOSITE KEY";
      if (appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len, "%s`%s` %s %s", (emitted ? ", " : ""), expandIdentifier(pSchema->name, expandName), type, pk) != TSDB_CODE_SUCCESS) return TSDB_CODE_OUT_OF_BUFFER;
    }
    if (NULL != pFilterSQL && NULL != pFilterSQL[i]) {
      if (appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len, " WHERE %s", pFilterSQL[i]) != TSDB_CODE_SUCCESS) return TSDB_CODE_OUT_OF_BUFFER;
    }
    emitted = true;
  }
  return TSDB_CODE_SUCCESS;
}

// Render the declared type of an own (extension) column/tag of a virtual child table
// (colId >= TSDB_VCHILD_OWN_COL_ID_BASE). Own schemas are not part of the vstb definition,
// so SHOW CREATE must spell the type out for the output to stay replayable.
static int32_t formatOwnSchemaType(char* type, int32_t cap, const SSchema* pSchema, const SSchemaExt* pSchemaExt) {
  int32_t typeLen = 0;
  int32_t code = appendFmt(type, cap, &typeLen, "%s", tDataTypes[pSchema->type].name);
  if (code != TSDB_CODE_SUCCESS) return code;
  if (TSDB_DATA_TYPE_VARCHAR == pSchema->type || TSDB_DATA_TYPE_VARBINARY == pSchema->type ||
      TSDB_DATA_TYPE_GEOMETRY == pSchema->type) {
    code = appendFmt(type, cap, &typeLen, "(%d)", (int32_t)(pSchema->bytes - VARSTR_HEADER_SIZE));
  } else if (TSDB_DATA_TYPE_NCHAR == pSchema->type) {
    code = appendFmt(type, cap, &typeLen, "(%d)",
                     (int32_t)((pSchema->bytes - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE));
  } else if (IS_DECIMAL_TYPE(pSchema->type)) {
    uint8_t precision = 0, scale = 0;
    if (pSchemaExt && pSchemaExt->typeMod) {
      decimalFromTypeMod(pSchemaExt->typeMod, &precision, &scale);
    } else if ((((uint32_t)pSchema->bytes) >> 24) != 0) {
      int32_t bytes = pSchema->bytes;
      extractDecimalTypeInfoFromBytes(&bytes, &precision, &scale);
    }
    // skip the (precision,scale) suffix when it cannot be resolved; DECIMAL(0,0) is not replayable
    if (precision > 0) {
      code = appendFmt(type, cap, &typeLen, "(%d,%d)", (int32_t)precision, (int32_t)scale);
    }
  }
  return code;
}

static int32_t appendColRefFields(char* buf, int32_t bufSize, int32_t* len, STableCfg* pCfg, char** pFilterSQL) {
  char expandName[(SHOW_CREATE_TB_RESULT_FIELD1_LEN << 1) + 1] = {0};
  bool firstRef = true;
  for (int32_t i = 1; i < pCfg->numOfColumns; ++i) {
    SSchema* pSchema = pCfg->pSchemas + i;
    SColRef* pRef = pCfg->pColRefs ? pCfg->pColRefs + i : NULL;
    char     type[TSDB_EXT_SOURCE_NAME_LEN + TSDB_DB_NAME_LEN + TSDB_EXT_SOURCE_SCHEMA_LEN + TSDB_COL_FNAME_LEN + 24];
    int      typeLen = 0;

    bool bound = hasColRef(pCfg->tableType) && pCfg->pColRefs && pRef->hasRef;
    bool ownCol = pSchema->colId >= TSDB_VCHILD_OWN_COL_ID_BASE;
    if (bound) {
      if (ownCol) {
        // own (extension) column of a vchild: spell out the declared type before FROM
        char ownType[64];
        int32_t code = formatOwnSchemaType(ownType, sizeof(ownType), pSchema,
                                           pCfg->pSchemaExt ? pCfg->pSchemaExt + i : NULL);
        if (code != TSDB_CODE_SUCCESS) return code;
        code = appendFmt(type, sizeof(type), &typeLen, "%s ", ownType);
        if (code != TSDB_CODE_SUCCESS) return code;
      }
      const SVtableBindingLink *pLink = tVtableBindingForColumn(&pCfg->referenceExt, pRef->id);
      if (pLink != NULL && (pLink->bindingKind == VTABLE_BINDING_REFERENCE ||
                            pLink->bindingKind == VTABLE_BINDING_SERIES)) {
        if (appendFmt(type, sizeof(type), &typeLen, "FROM `%s`.", expandIdentifier(pLink->alias, expandName)) != TSDB_CODE_SUCCESS ||
            appendFmt(type, sizeof(type), &typeLen, "`%s`", expandIdentifier(pRef->refColName, expandName)) != TSDB_CODE_SUCCESS)
          return TSDB_CODE_OUT_OF_BUFFER;
      } else if (pRef->refType == 1 && pRef->refSourceName[0] != '\0') {
        // External ref: emit the full path source.[db.][schema.]table.col.
        // The schema is rendered when the reference carries one; dropping it
        // on replay would silently bind another namespace (same rule as
        // appendColumnFields above).
        if (appendFmt(type, sizeof(type), &typeLen, "FROM `%s`", pRef->refSourceName) != TSDB_CODE_SUCCESS ||
            appendFmt(type, sizeof(type), &typeLen, ".`%s`", pRef->refDbName) != TSDB_CODE_SUCCESS)
          return TSDB_CODE_OUT_OF_BUFFER;
        if (pRef->refSchemaName[0] != '\0' &&
            appendFmt(type, sizeof(type), &typeLen, ".`%s`", pRef->refSchemaName) != TSDB_CODE_SUCCESS)
          return TSDB_CODE_OUT_OF_BUFFER;
        if (appendFmt(type, sizeof(type), &typeLen, ".`%s`", expandIdentifier(pRef->refTableName, expandName)) != TSDB_CODE_SUCCESS ||
            appendFmt(type, sizeof(type), &typeLen, ".`%s`", expandIdentifier(pRef->refColName, expandName)) != TSDB_CODE_SUCCESS)
          return TSDB_CODE_OUT_OF_BUFFER;
      } else {
        // Internal ref: db.table.col
        if (appendFmt(type, sizeof(type), &typeLen, "FROM `%s`.", pRef->refDbName) != TSDB_CODE_SUCCESS ||
            appendFmt(type, sizeof(type), &typeLen, "`%s`.", expandIdentifier(pRef->refTableName, expandName)) != TSDB_CODE_SUCCESS ||
            appendFmt(type, sizeof(type), &typeLen, "`%s`", expandIdentifier(pRef->refColName, expandName)) != TSDB_CODE_SUCCESS)
          return TSDB_CODE_OUT_OF_BUFFER;
      }
    } else if (ownCol) {
      // An unbound own (extension) column must still be emitted with its declared type: the
      // column lives only in the vchild's own area, not in the vstb definition, so omitting the
      // field would drop the column when the SHOW CREATE output is replayed. No FROM is emitted
      // because the column has no binding. Cascaded columns stay skipped when unbound - their
      // schema is inherited from the vstb, so the replayed table keeps them regardless.
      char ownType[64];
      int32_t code = formatOwnSchemaType(ownType, sizeof(ownType), pSchema,
                                         pCfg->pSchemaExt ? pCfg->pSchemaExt + i : NULL);
      if (code != TSDB_CODE_SUCCESS) return code;
      code = appendFmt(type, sizeof(type), &typeLen, "%s", ownType);
      if (code != TSDB_CODE_SUCCESS) return code;
    } else {
      continue;
    }

    if (appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len, "%s`%s` %s",
                  (!firstRef ? ", " : " ("), expandIdentifier(pSchema->name, expandName), type) != TSDB_CODE_SUCCESS)
      return TSDB_CODE_OUT_OF_BUFFER;
    if (NULL != pFilterSQL && NULL != pFilterSQL[i]) {
      if (appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len, " WHERE %s", pFilterSQL[i]) != TSDB_CODE_SUCCESS)
        return TSDB_CODE_OUT_OF_BUFFER;
    }
    firstRef = false;
  }
  if (!firstRef) {
    if (appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len, ")") != TSDB_CODE_SUCCESS)
      return TSDB_CODE_OUT_OF_BUFFER;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t appendTagFields(char* buf, int32_t bufSize, int32_t* len, STableCfg* pCfg) {
  char expandName[(TSDB_COL_NAME_LEN << 1) + 1] = {0};
  // For an inherited virtual super table, tags [0, ownTagStart) are inherited from
  // parents and are expressed by BASE ON, not listed inline. Emit only own tags.
  int32_t tagStart = 0;
  if (TSDB_SUPER_TABLE == pCfg->tableType && pCfg->numParents > 0 && pCfg->ownTagStart > 0) {
    tagStart = pCfg->ownTagStart;
  }
  bool emitted = false;
  for (int32_t i = tagStart; i < pCfg->numOfTags; ++i) {
    SSchema* pSchema = pCfg->pSchemas + pCfg->numOfColumns + i;
    char     type[32];
    int32_t  typeLen = 0;
    if (appendFmt(type, sizeof(type), &typeLen, "%s", tDataTypes[pSchema->type].name) != TSDB_CODE_SUCCESS)
      return TSDB_CODE_OUT_OF_BUFFER;
    if (TSDB_DATA_TYPE_VARCHAR == pSchema->type || TSDB_DATA_TYPE_VARBINARY == pSchema->type ||
        TSDB_DATA_TYPE_GEOMETRY == pSchema->type) {
      if (appendFmt(type, sizeof(type), &typeLen, "(%d)",
                    (int32_t)(pSchema->bytes - VARSTR_HEADER_SIZE)) != TSDB_CODE_SUCCESS)
        return TSDB_CODE_OUT_OF_BUFFER;
    } else if (TSDB_DATA_TYPE_NCHAR == pSchema->type) {
      if (appendFmt(type, sizeof(type), &typeLen, "(%d)",
                    (int32_t)((pSchema->bytes - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE)) != TSDB_CODE_SUCCESS)
        return TSDB_CODE_OUT_OF_BUFFER;
    }

    if (appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len, "%s`%s` %s",
                  (emitted ? ", " : ""), expandIdentifier(pSchema->name, expandName), type) != TSDB_CODE_SUCCESS)
      return TSDB_CODE_OUT_OF_BUFFER;
    emitted = true;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t appendTagNameFields(char* buf, int32_t bufSize, int32_t* len, STableCfg* pCfg) {
  char expandName[(TSDB_COL_NAME_LEN << 1) + 1] = {0};
  for (int32_t i = 0; i < pCfg->numOfTags; ++i) {
    SSchema* pSchema = pCfg->pSchemas + pCfg->numOfColumns + i;
    // Own (extension) tags carry colId >= TSDB_VCHILD_OWN_COL_ID_BASE and need an explicit type
    // for SHOW CREATE replay: the USING tag list declares own tags as `name TYPE`, while vstb
    // tags are referenced by name only. Reuse formatOwnSchemaType (same as the column path) so
    // all types  -  including decimal (precision,scale)  -  stay replayable.
    char typeDecl[64] = {0};
    if (pSchema->colId >= TSDB_VCHILD_OWN_COL_ID_BASE) {
      char ownType[64];
      int32_t code = formatOwnSchemaType(ownType, sizeof(ownType), pSchema,
                                         pCfg->pSchemaExt ? pCfg->pSchemaExt + pCfg->numOfColumns + i : NULL);
      if (code != TSDB_CODE_SUCCESS) return code;
      int32_t typeLen = 0;
      code = appendFmt(typeDecl, sizeof(typeDecl), &typeLen, " %s", ownType);
      if (code != TSDB_CODE_SUCCESS) return code;
    }
    if (appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len, "%s`%s`%s",
                  ((i > 0) ? ", " : ""), expandIdentifier(pSchema->name, expandName), typeDecl) != TSDB_CODE_SUCCESS)
      return TSDB_CODE_OUT_OF_BUFFER;
  }
  return TSDB_CODE_SUCCESS;
}

// Appends a JSON tag blob as a single-quoted string ('...'), escaping embedded single
// quotes by doubling them so the output stays replayable as a SQL literal.
static int32_t appendJsonTagValue(char* buf, int32_t bufSize, int32_t* len, STag* pTag, void* charsetCxt) {
  // guard the write space up front: once *len exceeds the bound, the size argument of the
  // snprintf below would go negative and be read as SIZE_MAX, overflowing buf
  if (*len >= bufSize - VARSTR_HEADER_SIZE) {
    qError("not enough space to store json tag value, len:%d", *len);
    return TSDB_CODE_APP_ERROR;
  }
  char* pJson = NULL;
  parseTagDatatoJson(pTag, &pJson, charsetCxt);
  if (NULL == pJson) {
    qError("failed to parse tag to json, pJson is NULL");
    return terrno;
  }
  char* escapedJson = taosMemCalloc(sizeof(char), strlen(pJson) * 2 + 1);
  if (NULL == escapedJson) {
    taosMemoryFree(pJson);
    return terrno;
  }
  char* writer = escapedJson;
  for (char* reader = pJson; *reader; ++reader) {
    if (*reader == '\'') {
      *writer++ = '\'';  // Escape single quote by doubling it
    }
    *writer++ = *reader;
  }
  *writer = '\0';

  int32_t code = appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len, "'%s'", escapedJson);
  taosMemoryFree(escapedJson);
  taosMemoryFree(pJson);

  return code;
}

static int32_t appendTagValues(char* buf, int32_t bufSize, int32_t* len, STableCfg* pCfg, void* charsetCxt) {
  int32_t code = TSDB_CODE_SUCCESS;
  SArray* pTagVals = NULL;
  STag*   pTag = (STag*)pCfg->pTags;

  if (NULL == pCfg->pTags || pCfg->numOfTags <= 0) {
    qError("tag missed in table cfg, pointer:%p, numOfTags:%d", pCfg->pTags, pCfg->numOfTags);
    return TSDB_CODE_APP_ERROR;
  }

  if (tTagIsJson(pTag)) {
    return appendJsonTagValue(buf, bufSize, len, pTag, charsetCxt);
  }

  QRY_ERR_RET(tTagToValArray((const STag*)pCfg->pTags, &pTagVals));
  int16_t valueNum = taosArrayGetSize(pTagVals);
  int32_t num = 0;
  int32_t j = 0;
  for (int32_t i = 0; i < pCfg->numOfTags; ++i) {
    // guard the write space up front: once *len exceeds the bound, the size argument of the
    // snprintf calls below would go negative and be read as SIZE_MAX, overflowing buf
    if (*len >= bufSize - VARSTR_HEADER_SIZE) {
      qError("not enough space to store tag value, len:%d", *len);
      code = TSDB_CODE_APP_ERROR;
      TAOS_CHECK_ERRNO(code);
    }
    SSchema* pSchema = pCfg->pSchemas + pCfg->numOfColumns + i;
    if (i > 0) {
      code = appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len, ", ");
      TAOS_CHECK_ERRNO(code);
    }

    // Match tag ref by colId rather than array position: SET TAG appends refs in
    // assignment order, which may differ from the tag schema position order when
    // tags are added via ALTER TABLE after the vtable was created.
    const SColRef* pTagRef = pCfg->pTagRefs
                                 ? findTagRefByColId(pCfg->pTagRefs, pCfg->numOfTagRefs, pSchema->colId)
                                 : NULL;
    if (pTagRef && pTagRef->hasRef) {
      char expandRefTable[(SHOW_CREATE_TB_RESULT_FIELD1_LEN << 1) + 1] = {0};
      char expandRefCol[(SHOW_CREATE_TB_RESULT_FIELD1_LEN << 1) + 1] = {0};
      if (pTagRef->refType == 1 && pTagRef->refSourceName[0] != '\0') {
        /* Same re-parseability rule as the column references above: render the
         * schema whenever the reference carries one. */
        if (pTagRef->refSchemaName[0] != '\0') {
          code = appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len,
                           "FROM `%s`.`%s`.`%s`.`%s`.`%s`", pTagRef->refSourceName, pTagRef->refDbName,
                           pTagRef->refSchemaName, expandIdentifier(pTagRef->refTableName, expandRefTable),
                           expandIdentifier(pTagRef->refColName, expandRefCol));
        } else {
          code = appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len,
                           "FROM `%s`.`%s`.`%s`.`%s`", pTagRef->refSourceName, pTagRef->refDbName,
                           expandIdentifier(pTagRef->refTableName, expandRefTable),
                           expandIdentifier(pTagRef->refColName, expandRefCol));
        }
      } else {
        code = appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len, "FROM `%s`.`%s`.`%s`",
                         pTagRef->refDbName, expandIdentifier(pTagRef->refTableName, expandRefTable),
                         expandIdentifier(pTagRef->refColName, expandRefCol));
      }
      TAOS_CHECK_ERRNO(code);
      continue;
    }

    while (j < valueNum) {
      STagVal* pTagVal = (STagVal*)taosArrayGet(pTagVals, j);
      if (pTagVal->cid >= pSchema->colId) {
        break;
      }
      j++;
    }

    if (j >= valueNum) {
      code = appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len, "NULL");
      TAOS_CHECK_ERRNO(code);
      continue;
    }

    STagVal* pTagVal = (STagVal*)taosArrayGet(pTagVals, j);
    if (pSchema->colId == pTagVal->cid) {
      char    type = pTagVal->type;
      int32_t tlen = 0;

      int64_t leftSize = bufSize - (VARSTR_HEADER_SIZE + *len);
      if (leftSize <= 0) {
        qError("not enough space to store tag value, leftSize:%" PRId64, leftSize);
        code = TSDB_CODE_APP_ERROR;
        TAOS_CHECK_ERRNO(code);
      }
      if (IS_VAR_DATA_TYPE(type)) {
        code = checkTagValueSpace(type, pTagVal->nData, leftSize);
        TAOS_CHECK_ERRNO(code);
        code = dataConverToStr(buf + VARSTR_HEADER_SIZE + *len, leftSize, type, pTagVal->pData, pTagVal->nData, &tlen, charsetCxt);
        TAOS_CHECK_ERRNO(code);
      } else {
        code = dataConverToStr(buf + VARSTR_HEADER_SIZE + *len, leftSize, type, &pTagVal->i64, tDataTypes[type].bytes,
                               &tlen, charsetCxt);
        TAOS_CHECK_ERRNO(code);
      }
      if (tlen < 0 || tlen >= leftSize) {
        code = TSDB_CODE_OUT_OF_BUFFER;
        TAOS_CHECK_ERRNO(code);
      }
      *len += tlen;
      j++;
    } else {
      code = appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len, "NULL");
      TAOS_CHECK_ERRNO(code);
    }
  }
_exit:
  taosArrayDestroy(pTagVals);

  return code;
}

// Inline TAGS clause for SHOW CREATE round-trip (virtual-normal AND normal tables): emits
// `name TYPE`, plus ` FROM db.tb.tag` for tag-refs and ` = value` for owned tags. A NULL-
// valued owned tag renders ` = NULL` (not omitted) because the inline CREATE form requires
// an explicit tag value  -  a bare `name TYPE` would be rejected on replay. Normal tables have
// no tag-refs, so only the owned branch applies there.
static int32_t appendInlineTagFields(char* buf, int32_t bufSize, int32_t* len, STableCfg* pCfg, void* charsetCxt) {
  int32_t code = TSDB_CODE_SUCCESS;
#define APPEND_INLINE_TAG(...)                                                                        \
  do {                                                                                                \
    code = appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len, __VA_ARGS__);    \
    TAOS_CHECK_ERRNO(code);                                                                           \
  } while (0)
  SArray* pTagVals = NULL;
  char    expandName[(TSDB_COL_NAME_LEN << 1) + 1] = {0};
  char    expandRefTable[(SHOW_CREATE_TB_RESULT_FIELD1_LEN << 1) + 1] = {0};
  char    expandRefCol[(SHOW_CREATE_TB_RESULT_FIELD1_LEN << 1) + 1] = {0};

  STag* pTag = (STag*)pCfg->pTags;
  if (pTag != NULL && !tTagIsJson(pTag)) {
    code = tTagToValArray((const STag*)pCfg->pTags, &pTagVals);
    TAOS_CHECK_ERRNO(code);
  }
  int32_t valueNum = pTagVals ? taosArrayGetSize(pTagVals) : 0;
  int32_t j = 0;

  for (int32_t i = 0; i < pCfg->numOfTags; ++i) {
    // guard the write space up front: once *len exceeds the bound, the size argument of the
    // snprintf calls below would go negative and be read as SIZE_MAX, overflowing buf
    if (*len >= bufSize - VARSTR_HEADER_SIZE) {
      qError("not enough space to build inline tags clause, len:%d", *len);
      code = TSDB_CODE_APP_ERROR;
      TAOS_CHECK_ERRNO(code);
    }
    SSchema* pSchema = pCfg->pSchemas + pCfg->numOfColumns + i;

    if (i > 0) {
      APPEND_INLINE_TAG(", ");
    }

    char type[64];
    int32_t typeLen = 0;
    code = appendFmt(type, sizeof(type), &typeLen, "%s", tDataTypes[pSchema->type].name);
    TAOS_CHECK_ERRNO(code);
    if (TSDB_DATA_TYPE_VARCHAR == pSchema->type || TSDB_DATA_TYPE_VARBINARY == pSchema->type ||
        TSDB_DATA_TYPE_GEOMETRY == pSchema->type) {
      code = appendFmt(type, sizeof(type), &typeLen, "(%d)", (int32_t)(pSchema->bytes - VARSTR_HEADER_SIZE));
      TAOS_CHECK_ERRNO(code);
    } else if (TSDB_DATA_TYPE_NCHAR == pSchema->type) {
      code = appendFmt(type, sizeof(type), &typeLen, "(%d)",
                       (int32_t)((pSchema->bytes - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE));
      TAOS_CHECK_ERRNO(code);
    }

    APPEND_INLINE_TAG("`%s` %s", expandIdentifier(pSchema->name, expandName), type);

    const SColRef* pTagRef = pCfg->pTagRefs
                                 ? findTagRefByColId(pCfg->pTagRefs, pCfg->numOfTagRefs, pSchema->colId)
                                 : NULL;
    if (pTagRef && pTagRef->hasRef) {
      APPEND_INLINE_TAG(" FROM `%s`.`%s`.`%s`", expandIdentifier(pTagRef->refDbName, expandName),
                        expandIdentifier(pTagRef->refTableName, expandRefTable),
                        expandIdentifier(pTagRef->refColName, expandRefCol));
      continue;
    }

    // JSON owned tag: its value lives in the JSON STag blob (skipped by tTagToValArray
    // above), so render it from the blob directly, with the same quote escaping as
    // appendTagValues; without a blob the tag is NULL.
    if (TSDB_DATA_TYPE_JSON == pSchema->type) {
      if (pTag != NULL && tTagIsJson(pTag)) {
        APPEND_INLINE_TAG(" = ");
        code = appendJsonTagValue(buf, bufSize, len, pTag, charsetCxt);
        TAOS_CHECK_ERRNO(code);
      } else {
        APPEND_INLINE_TAG(" = NULL");
      }
      continue;
    }

    // owned tag: append ` = value` when a value is present; otherwise ` = NULL`. pTagVals is
    // sorted by cid and holds only set (non-NULL) values, so a NULL-owned tag is absent and
    // falls through to the ` = NULL` fallback below.
    bool valueEmitted = false;
    while (j < valueNum) {
      STagVal* v = (STagVal*)taosArrayGet(pTagVals, j);
      if (v->cid < pSchema->colId) {
        j++;
        continue;
      }
      if (v->cid > pSchema->colId) break;  // no value for this tag (NULL)
      APPEND_INLINE_TAG(" = ");
      int32_t tlen = 0;
      int64_t leftSize = bufSize - (VARSTR_HEADER_SIZE + *len);
      if (leftSize <= 0) {
        code = TSDB_CODE_APP_ERROR;
        TAOS_CHECK_ERRNO(code);
      }
      if (IS_VAR_DATA_TYPE(v->type)) {
        code = checkTagValueSpace(v->type, v->nData, leftSize);
        TAOS_CHECK_ERRNO(code);
        code = dataConverToStr(buf + VARSTR_HEADER_SIZE + *len, leftSize, v->type, v->pData, v->nData, &tlen, charsetCxt);
      } else {
        code = dataConverToStr(buf + VARSTR_HEADER_SIZE + *len, leftSize, v->type, &v->i64, tDataTypes[v->type].bytes,
                               &tlen, charsetCxt);
      }
      TAOS_CHECK_ERRNO(code);
      if (tlen < 0 || tlen >= leftSize) {
        code = TSDB_CODE_OUT_OF_BUFFER;
        TAOS_CHECK_ERRNO(code);
      }
      *len += tlen;
      j++;
      valueEmitted = true;
      break;
    }
    if (!valueEmitted) {
      APPEND_INLINE_TAG(" = NULL");
    }
  }

_exit:
#undef APPEND_INLINE_TAG
  taosArrayDestroy(pTagVals);
  return code;
}

static int32_t appendTableOptions(char* buf, int32_t bufSize, int32_t* len, SDbCfgInfo* pDbCfg, STableCfg* pCfg) {
#define APPEND_OPTION(...)                                                                                  \
  do {                                                                                                      \
    int32_t appendCode = appendFmt(buf + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, len, __VA_ARGS__); \
    if (appendCode != TSDB_CODE_SUCCESS) return appendCode;                                                \
  } while (0)
  if (pCfg->commentLen > 0) {
    if (pCfg->pComment == NULL) return TSDB_CODE_TSC_INVALID_VALUE;
    APPEND_OPTION(" COMMENT '%s'", pCfg->pComment);
  } else if (0 == pCfg->commentLen) {
    APPEND_OPTION(" COMMENT ''");
  }

  if (NULL != pDbCfg->pRetensions && pCfg->watermark1 > 0) {
    APPEND_OPTION(" WATERMARK %" PRId64 "a", pCfg->watermark1);
    if (pCfg->watermark2 > 0) {
      APPEND_OPTION(", %" PRId64 "a", pCfg->watermark2);
    }
  }

  if (NULL != pDbCfg->pRetensions && pCfg->delay1 > 0) {
    APPEND_OPTION(" MAX_DELAY %" PRId64 "a", pCfg->delay1);
    if (pCfg->delay2 > 0) {
      APPEND_OPTION(", %" PRId64 "a", pCfg->delay2);
    }
  }

  int32_t funcNum = taosArrayGetSize(pCfg->pFuncs);
  if (NULL != pDbCfg->pRetensions && funcNum > 0) {
    APPEND_OPTION(" ROLLUP(");
    for (int32_t i = 0; i < funcNum; ++i) {
      char* pFunc = taosArrayGet(pCfg->pFuncs, i);
      APPEND_OPTION("%s%s", ((i > 0) ? ", " : ""), pFunc);
    }
    APPEND_OPTION(")");
  }

  if (pCfg->ttl > 0) {
    APPEND_OPTION(" TTL %d", pCfg->ttl);
  }

  if (pCfg->keep > 0) {
    APPEND_OPTION(" KEEP %dm", pCfg->keep);
  }

  if (TSDB_SUPER_TABLE == pCfg->tableType || TSDB_NORMAL_TABLE == pCfg->tableType) {
    int32_t nSma = 0;
    for (int32_t i = 0; i < pCfg->numOfColumns; ++i) {
      if (IS_BSMA_ON(pCfg->pSchemas + i)) {
        ++nSma;
      }
    }

    if (nSma < pCfg->numOfColumns && nSma > 0) {
      bool smaOn = false;
      APPEND_OPTION(" SMA(");
      for (int32_t i = 0; i < pCfg->numOfColumns; ++i) {
        if (IS_BSMA_ON(pCfg->pSchemas + i)) {
          if (smaOn) {
            APPEND_OPTION(",`%s`", (pCfg->pSchemas + i)->name);
          } else {
            smaOn = true;
            APPEND_OPTION("`%s`", (pCfg->pSchemas + i)->name);
          }
        }
      }
      APPEND_OPTION(")");
    }
  }

  if (pCfg->virtualStb) {
    APPEND_OPTION(" VIRTUAL %d", pCfg->virtualStb);
  }

  if (TSDB_SUPER_TABLE == pCfg->tableType) {
    APPEND_OPTION(" SECURE_DELETE %d", pCfg->secureDelete);
    // super table level RECORD_RECV_TIME is always emitted: 0 off, 1 on
    if (!pCfg->virtualStb) {
      APPEND_OPTION(" RECORD_RECV_TIME %d", (int32_t)pCfg->recordRecvTime);
    }
  } else if (TSDB_NORMAL_TABLE == pCfg->tableType && pCfg->recordRecvTime == RECV_TIME_ON) {
    // the vnode does not store the table level value of a normal table, it only reports whether the hidden column
    // exists (RECV_TIME_ON), so emit the option only when it is on to keep the output replayable
    APPEND_OPTION(" RECORD_RECV_TIME 1");
  }
#undef APPEND_OPTION
  return TSDB_CODE_SUCCESS;
}

// Finalizes the assembled DDL text for the "Create Table" result column.
//
// The append helpers write the text right after the VARSTR_HEADER_SIZE offset of buf2
// (a layout shared by every assembly site). For a BLOB result column the text must sit
// behind a 4-byte blob length header instead, so it is shifted in place; for VARCHAR the
// offset already matches and only the 2-byte header is written.
//
// `len` accumulates snprintf-style would-be lengths on the TABLE path, so once an
// snprintf truncates, it over-counts the bytes actually written (the RSMA path's
// tsnprintf already clamps its return to the written count). Precondition for the
// strlen below: the assembly sites stay within capacity, i.e. their running len never
// overshoots (an overshoot would feed a negative size to a later snprintf -- a
// pre-existing upstream assembly pattern, out of this change's scope; it needs a DDL
// larger than SHOW_CREATE_TB_RESULT_FIELD2_LEN, which the minimum tsMaxSQLLength
// (1MB -> 3MB buffer) keeps unreachable for schema-bound DDLs, though extreme JSON
// tag payloads could in principle exceed it). Within the precondition the text is
// NUL-terminated inside buf2 (a truncating write leaves its NUL at the buffer end),
// so the real length is recovered with strlen before any byte is moved; otherwise
// the memmove below could copy uninitialized heap bytes into the BLOB payload.
//
// The two clamps differ in observability on purpose: the non-FULL form clamps
// at the varstr cap silently in the RESULT (byte-identical with pre-BLOB
// releases -- that compatibility is the point of the default form) with only a
// qWarn, while the FULL form clamps at the BLOB layout cap (~tsMaxSQLLength*3,
// reachable only by legitimately extreme schemas) with the same observability.
// Which branch runs is decided purely by the statement's FULL suffix.
static int32_t setShowCreateDdlIntoResultBuf(char* buf2, int32_t len, bool useBlob, const char* objName) {
  int32_t written = (int32_t)strlen(buf2 + VARSTR_HEADER_SIZE);
  if (len > written) {
    len = written;
  }

  if (useBlob) {
    // SHOW_CREATE_TB_BLOB_RESULT_MAX_PAYLOAD == min(assembler buffer, BLOB
    // limit) - header, i.e. exactly the payload cap the declared column width
    // (SHOW_CREATE_TB_RESULT_FIELD2_BYTES) advertises. See cmdnodes.h.
    int32_t maxLen = SHOW_CREATE_TB_BLOB_RESULT_MAX_PAYLOAD;
    if (len > maxLen) {
      qWarn("SHOW CREATE %s FULL: DDL of %d bytes exceeds the largest result layout (buffer %d), truncated to %d bytes. "
            "Consider enlarging SHOW_CREATE_TB_RESULT_FIELD2_LEN (tsMaxSQLLength).",
            objName, len, SHOW_CREATE_TB_RESULT_FIELD2_LEN, maxLen);
      len = maxLen;
    }
    memmove(buf2 + BLOBSTR_HEADER_SIZE, buf2 + VARSTR_HEADER_SIZE, len);
    blobDataSetLen(buf2, len);
  } else if (len > SHOW_CREATE_VARSTR_RESULT_MAX_LEN) {
    // Non-FULL form on an over-cap DDL: clamp silently to the varstr limit,
    // byte-identical with pre-BLOB releases (old consumers keep their exact
    // historical result shape). The qWarn keeps the clamp observable so users
    // hitting it can re-issue the statement with the FULL suffix.
    qWarn("SHOW CREATE %s: DDL of %d bytes exceeds the VARCHAR cap; clamped to %d. "
          "Re-issue with the FULL suffix to get the complete DDL as BLOB.",
          objName, len, SHOW_CREATE_VARSTR_RESULT_MAX_LEN);
    len = SHOW_CREATE_VARSTR_RESULT_MAX_LEN;
    varDataSetLen(buf2, len);
  } else {
    varDataSetLen(buf2, len);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t appendBindingDeclaration(char *buf, int32_t cap, int32_t *len,
                                         const STableCfg *pCfg, int8_t kind, const char *alias) {
  char expanded[(TSDB_TABLE_NAME_LEN << 1) + 1];
  if (kind == VTABLE_BINDING_REFERENCE) {
    for (int32_t i = 0; i < pCfg->referenceExt.nReferences; ++i) {
      const SReferenceEntry *p = &pCfg->referenceExt.pReferences[i];
      if (strcmp(alias, p->alias) != 0) continue;
      TAOS_CHECK_RETURN(appendFmt(buf, cap, len, " REFERENCE `%s` AS ", expandIdentifier(p->alias, expanded)));
      const char *parts[] = {p->sourceName, p->dbName, p->schemaName, p->objectName};
      bool first = true;
      for (int32_t part = 0; part < 4; ++part) {
        if (parts[part][0] == '\0') continue;
        TAOS_CHECK_RETURN(appendFmt(buf, cap, len, "%s`%s`", first ? "" : ".",
                                   expandIdentifier(parts[part], expanded)));
        first = false;
      }
      return appendFmt(buf, cap, len, " TIMESTAMP `%s`", expandIdentifier(p->timeColumn, expanded));
    }
  } else if (kind == VTABLE_BINDING_SERIES) {
    for (int32_t i = 0; i < pCfg->numOfSeries; ++i) {
      const SSeriesEntry *p = &pCfg->pSeries[i];
      if (strcmp(alias, p->alias) != 0) continue;
      TAOS_CHECK_RETURN(appendFmt(buf, cap, len, " SERIES `%s` AS ", expandIdentifier(p->alias, expanded)));
      const char *parts[] = {p->sourceName, p->dbName, p->measurementName};
      for (int32_t part = 0; part < 3; ++part) {
        TAOS_CHECK_RETURN(appendFmt(buf, cap, len, "%s`%s`", part == 0 ? "" : ".",
                                   expandIdentifier(parts[part], expanded)));
      }
      if (p->tagCondJson != NULL && p->tagCondJson[0] != '\0') {
        SNode *condition = NULL;
        TAOS_CHECK_RETURN(nodesStringToNode(p->tagCondJson, &condition));
        TSlice output = {.buf = buf + *len, .cap = cap - *len};
        int32_t code = sliceAppend(&output, " (", 2);
        if (code == TSDB_CODE_SUCCESS) code = tagCondToDisplayStr(condition, &output);
        if (code == TSDB_CODE_SUCCESS) code = sliceAppend(&output, ")", 1);
        nodesDestroyNode(condition);
        TAOS_CHECK_RETURN(code);
        *len += output.len;
      }
      return TSDB_CODE_SUCCESS;
    }
  }
  return TSDB_CODE_INVALID_MSG;
}

static int32_t appendBindingDeclarations(char *buf, int32_t cap, int32_t *len, const STableCfg *pCfg) {
  if (pCfg->referenceExt.nDeclarations > 0) {
    for (int32_t i = 0; i < pCfg->referenceExt.nDeclarations; ++i) {
      const SVtableDeclOrder *p = &pCfg->referenceExt.pDeclarations[i];
      TAOS_CHECK_RETURN(appendBindingDeclaration(buf, cap, len, pCfg, p->bindingKind, p->alias));
    }
  } else {
    for (int32_t i = 0; i < pCfg->numOfSeries; ++i) {
      TAOS_CHECK_RETURN(appendBindingDeclaration(buf, cap, len, pCfg, VTABLE_BINDING_SERIES,
                                                pCfg->pSeries[i].alias));
    }
    for (int32_t i = 0; i < pCfg->referenceExt.nReferences; ++i) {
      TAOS_CHECK_RETURN(appendBindingDeclaration(buf, cap, len, pCfg, VTABLE_BINDING_REFERENCE,
                                                pCfg->referenceExt.pReferences[i].alias));
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t setCreateTBResultIntoDataBlock(SSDataBlock* pBlock, SDbCfgInfo* pDbCfg, char* tbName, STableCfg* pCfg,
                                              void* charsetCxt, bool useBlob) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t bufSize = SHOW_CREATE_TB_RESULT_FIELD2_LEN;
  char*   buf2 = NULL;
  char**  pFilterSQL = NULL;
  code = blockDataEnsureCapacity(pBlock, 1);
  QUERY_CHECK_CODE(code, lino, _return);
  pBlock->info.rows = 1;

  SColumnInfoData* pCol1 = taosArrayGet(pBlock->pDataBlock, 0);
  char             buf1[(SHOW_CREATE_TB_RESULT_FIELD1_LEN << 1)] = {0};
  STR_TO_VARSTR(buf1, tbName);
  code = colDataSetVal(pCol1, 0, buf1, false);
  QUERY_CHECK_CODE(code, lino, _return);

  SColumnInfoData* pCol2 = taosArrayGet(pBlock->pDataBlock, 1);
  code = buildColRefFilterSQL(pCfg, &pFilterSQL, &bufSize);
  QUERY_CHECK_CODE(code, lino, _return);
  buf2 = taosMemoryMalloc(bufSize);
  QUERY_CHECK_NULL(buf2, code, lino, _return, terrno);
  // Guarantee the text region starts NUL-terminated even when no assembly
  // branch below matches this tableType (e.g. a future TSDB_TSMA_TABLE cfg):
  // setShowCreateDdlIntoResultBuf() strlen()s the assembled text, and with
  // nothing written that strlen would scan uninitialized heap memory.
  buf2[VARSTR_HEADER_SIZE] = '\0';

  int32_t len = 0;
#define APPEND_CREATE_SQL(...)                                                                      \
  do {                                                                                              \
    code = appendFmt(buf2 + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, &len, __VA_ARGS__); \
    QUERY_CHECK_CODE(code, lino, _return);                                                          \
  } while (0)

  if (TSDB_SUPER_TABLE == pCfg->tableType) {
    APPEND_CREATE_SQL("CREATE STABLE `%s` (", expandIdentifier(tbName, buf1));
    code = appendColumnFields(buf2, bufSize, &len, pCfg, pFilterSQL);
    QUERY_CHECK_CODE(code, lino, _return);
    // For an inherited VST with no own tags (ownTagStart == numOfTags), the grammar
    // "CREATE STABLE ... BASE ON" accepts an omitted TAGS clause (sql.y:1069).
    // Emitting "TAGS ()" (empty list) is invalid syntax  -  tag_def_list requires  >= 1 entry.
    int32_t numOwnTags = (pCfg->numParents > 0) ? (pCfg->numOfTags - pCfg->ownTagStart) : pCfg->numOfTags;
    if (numOwnTags > 0) {
      APPEND_CREATE_SQL(") TAGS (");
      code = appendTagFields(buf2, bufSize, &len, pCfg);
      QUERY_CHECK_CODE(code, lino, _return);
      APPEND_CREATE_SQL(")");
    } else {
      APPEND_CREATE_SQL(")");
    }
    if (pCfg->numParents > 0) {
      APPEND_CREATE_SQL(" BASE ON ");
      for (int8_t i = 0; i < pCfg->numParents; ++i) {
        if (i > 0) {
          APPEND_CREATE_SQL(", ");
        }
        APPEND_CREATE_SQL("`%s`", pCfg->parentStbNames[i]);
      }
    }
    // Note: VIRTUAL is emitted by appendTableOptions() below; do not duplicate it here.
    APPEND_CREATE_SQL(" SECURITY_LEVEL %d", pCfg->securityLevel);
    code = appendTableOptions(buf2, bufSize, &len, pDbCfg, pCfg);
    QUERY_CHECK_CODE(code, lino, _return);
  } else if (TSDB_CHILD_TABLE == pCfg->tableType) {
    APPEND_CREATE_SQL("CREATE TABLE `%s` ", expandIdentifier(tbName, buf1));
    APPEND_CREATE_SQL("USING `%s` (", expandIdentifier(pCfg->stbName, buf1));
    code = appendTagNameFields(buf2, bufSize, &len, pCfg);
    QUERY_CHECK_CODE(code, lino, _return);
    APPEND_CREATE_SQL(") TAGS (");
    code = appendTagValues(buf2, bufSize, &len, pCfg, charsetCxt);
    QUERY_CHECK_CODE(code, lino, _return);
    APPEND_CREATE_SQL(")");
    code = appendTableOptions(buf2, bufSize, &len, pDbCfg, pCfg);
    QUERY_CHECK_CODE(code, lino, _return);
  } else if (TSDB_NORMAL_TABLE == pCfg->tableType) {
    APPEND_CREATE_SQL("CREATE TABLE `%s` (", expandIdentifier(tbName, buf1));
    code = appendColumnFields(buf2, bufSize, &len, pCfg, pFilterSQL);
    QUERY_CHECK_CODE(code, lino, _return);
    if (pCfg->numOfTags > 0) {
      // SHOW CREATE emits the table's final form: an inline TAGS clause. Every owned tag
      // carries `= value` (NULL renders `= NULL`); all tags valued selects the normal-table
      // path on replay, not the all-valueless super-table path.
      APPEND_CREATE_SQL(") TAGS (");
      code = appendInlineTagFields(buf2, bufSize, &len, pCfg, charsetCxt);
      QUERY_CHECK_CODE(code, lino, _return);
      APPEND_CREATE_SQL(")");
    } else {
      APPEND_CREATE_SQL(")");
    }
    code = appendTableOptions(buf2, bufSize, &len, pDbCfg, pCfg);
    QUERY_CHECK_CODE(code, lino, _return);
  } else if (TSDB_VIRTUAL_NORMAL_TABLE == pCfg->tableType) {
    APPEND_CREATE_SQL("CREATE VTABLE `%s` (", expandIdentifier(tbName, buf1));
    code = appendColumnFields(buf2, bufSize, &len, pCfg, pFilterSQL);
    QUERY_CHECK_CODE(code, lino, _return);
    APPEND_CREATE_SQL(")");
    code = appendBindingDeclarations(buf2 + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, &len, pCfg);
    QUERY_CHECK_CODE(code, lino, _return);
    if (pCfg->numOfTags > 0) {
      APPEND_CREATE_SQL(" TAGS (");
      code = appendInlineTagFields(buf2, bufSize, &len, pCfg, charsetCxt);
      QUERY_CHECK_CODE(code, lino, _return);
      APPEND_CREATE_SQL(")");
    }
  } else if (TSDB_VIRTUAL_CHILD_TABLE == pCfg->tableType) {
    APPEND_CREATE_SQL("CREATE VTABLE `%s`", expandIdentifier(tbName, buf1));
    code = appendColRefFields(buf2, bufSize, &len, pCfg, pFilterSQL);
    QUERY_CHECK_CODE(code, lino, _return);
    APPEND_CREATE_SQL(" USING `%s` (", expandIdentifier(pCfg->stbName, buf1));
    code = appendTagNameFields(buf2, bufSize, &len, pCfg);
    QUERY_CHECK_CODE(code, lino, _return);
    APPEND_CREATE_SQL(") TAGS (");
    code = appendTagValues(buf2, bufSize, &len, pCfg, charsetCxt);
    QUERY_CHECK_CODE(code, lino, _return);
    APPEND_CREATE_SQL(")");
    code = appendBindingDeclarations(buf2 + VARSTR_HEADER_SIZE, bufSize - VARSTR_HEADER_SIZE, &len, pCfg);
    QUERY_CHECK_CODE(code, lino, _return);
  }
#undef APPEND_CREATE_SQL

  code = setShowCreateDdlIntoResultBuf(buf2, len, useBlob, tbName);
  QUERY_CHECK_CODE(code, lino, _return);

  code = colDataSetVal(pCol2, 0, buf2, false);
  QUERY_CHECK_CODE(code, lino, _return);

_return:
  taosMemoryFree(buf2);
  if (NULL != pFilterSQL) {
    for (int32_t i = 0; i < pCfg->numOfColumns; ++i) {
      taosMemoryFree(pFilterSQL[i]);
    }
    taosMemoryFree(pFilterSQL);
  }
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t setCreateViewResultIntoDataBlock(SSDataBlock* pBlock, SShowCreateViewStmt* pStmt) {
  int32_t code = 0;
  QRY_ERR_RET(blockDataEnsureCapacity(pBlock, 1));
  pBlock->info.rows = 1;

  SColumnInfoData* pCol1 = taosArrayGet(pBlock->pDataBlock, 0);
  char             buf1[SHOW_CREATE_VIEW_RESULT_FIELD1_LEN + 1] = {0};
  snprintf(varDataVal(buf1), TSDB_VIEW_FNAME_LEN + 4, "`%s`.`%s`", pStmt->dbName, pStmt->viewName);
  varDataSetLen(buf1, strlen(varDataVal(buf1)));
  QRY_ERR_RET(colDataSetVal(pCol1, 0, buf1, false));

  SColumnInfoData* pCol2 = taosArrayGet(pBlock->pDataBlock, 1);
  char*            buf2 = taosMemoryMalloc(SHOW_CREATE_VIEW_RESULT_FIELD2_LEN);
  if (NULL == buf2) {
    return terrno;
  }

  SViewMeta* pMeta = pStmt->pViewMeta;
  if (NULL == pMeta) {
    qError("exception: view meta is null");
    taosMemoryFree(buf2);
    return TSDB_CODE_APP_ERROR;
  }
  snprintf(varDataVal(buf2), SHOW_CREATE_VIEW_RESULT_FIELD2_LEN - VARSTR_HEADER_SIZE, "CREATE VIEW `%s`.`%s` AS %s",
           pStmt->dbName, pStmt->viewName, pMeta->querySql);
  int32_t len = strlen(varDataVal(buf2));
  varDataLen(buf2) = (len > SHOW_CREATE_VARSTR_RESULT_MAX_LEN) ? SHOW_CREATE_VARSTR_RESULT_MAX_LEN : len;
  code = colDataSetVal(pCol2, 0, buf2, false);
  taosMemoryFree(buf2);

  return code;
}

extern const char* fmGetFuncName(int32_t funcId);
static int32_t     setCreateRsmaResultIntoDataBlock(SSDataBlock* pBlock, SShowCreateRsmaStmt* pStmt, bool useBlob) {
  int32_t       code = 0, lino = 0;
  char*         buf2 = NULL;
  SRsmaInfoRsp* pMeta = pStmt->pRsmaMeta;

  if (pMeta->nFuncs != pMeta->nColNames) {
    qError("exception: rsma meta is invalid, nFuncs:%d != nColNames:%d", pMeta->nFuncs, pMeta->nColNames);
    return TSDB_CODE_APP_ERROR;
  }

  TAOS_CHECK_EXIT(blockDataEnsureCapacity(pBlock, 1));
  pBlock->info.rows = 1;

  SColumnInfoData* pCol1 = taosArrayGet(pBlock->pDataBlock, 0);
  char             buf1[SHOW_CREATE_TB_RESULT_FIELD1_LEN << 1] = {0};
  snprintf(varDataVal(buf1), TSDB_TABLE_FNAME_LEN + 4, "`%s`", expandIdentifier(pStmt->rsmaName, buf1));
  varDataSetLen(buf1, strlen(varDataVal(buf1)));
  TAOS_CHECK_EXIT(colDataSetVal(pCol1, 0, buf1, false));

  SColumnInfoData* pCol2 = taosArrayGet(pBlock->pDataBlock, 1);
  if (!(buf2 = taosMemoryMalloc(SHOW_CREATE_TB_RESULT_FIELD2_LEN))) {
    return terrno;
  }
  // Same defensive prime as the TABLE path: the first tsnprintf below always
  // writes today, but setShowCreateDdlIntoResultBuf() strlen()s the text
  // region and must not scan uninitialized heap if a future branch ever
  // writes nothing.
  buf2[VARSTR_HEADER_SIZE] = '\0';

  SName name = {0};
  TAOS_CHECK_EXIT(tNameFromString(&name, pMeta->tbFName, T_NAME_ACCT | T_NAME_DB | T_NAME_TABLE));

  int32_t len = 0;
  code = appendFmt(varDataVal(buf2), SHOW_CREATE_TB_RESULT_FIELD2_LEN - VARSTR_HEADER_SIZE, &len,
                   "CREATE RSMA `%s` ON `%s`.`%s` FUNCTION(", expandIdentifier(pStmt->rsmaName, buf1),
                   expandIdentifier(name.dbname, buf1), expandIdentifier(name.tname, buf1));
  TAOS_CHECK_EXIT(code);
  for (int32_t i = 0; i < pMeta->nFuncs; ++i) {
    code = appendFmt(varDataVal(buf2), SHOW_CREATE_TB_RESULT_FIELD2_LEN - VARSTR_HEADER_SIZE, &len,
                     "%s%s(`%s`)", (i > 0) ? "," : "", fmGetFuncName(pMeta->funcIds[i]),
                     expandIdentifier(*(char**)TARRAY_GET_ELEM(pMeta->colNames, i), buf1));
    TAOS_CHECK_EXIT(code);
  }
  code = appendFmt(varDataVal(buf2), SHOW_CREATE_TB_RESULT_FIELD2_LEN - VARSTR_HEADER_SIZE, &len,
                   ") INTERVAL(%d%c", pMeta->interval[0], pMeta->intervalUnit);
  TAOS_CHECK_EXIT(code);
  if (pMeta->interval[1] > 0) {
    code = appendFmt(varDataVal(buf2), SHOW_CREATE_TB_RESULT_FIELD2_LEN - VARSTR_HEADER_SIZE, &len, ",%d%c",
                     pMeta->interval[1], pMeta->intervalUnit);
    TAOS_CHECK_EXIT(code);
  }
  code = appendFmt(varDataVal(buf2), SHOW_CREATE_TB_RESULT_FIELD2_LEN - VARSTR_HEADER_SIZE, &len, ")");
  TAOS_CHECK_EXIT(code);
  TAOS_CHECK_EXIT(setShowCreateDdlIntoResultBuf(buf2, len, useBlob, pStmt->rsmaName));
  code = colDataSetVal(pCol2, 0, buf2, false);
_exit:
  taosMemoryFree(buf2);
  return code;
}

static int32_t execShowCreateTable(SShowCreateTableStmt* pStmt, SRetrieveTableRsp** pRsp, void* charsetCxt) {
  SSDataBlock* pBlock = NULL;
  int32_t      code = buildCreateTbResultDataBlock(&pBlock, pStmt->fullResult);
  if (TSDB_CODE_SUCCESS == code) {
    code = setCreateTBResultIntoDataBlock(pBlock, pStmt->pDbCfg, pStmt->tableName, pStmt->pTableCfg, charsetCxt,
                                          pStmt->fullResult);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildRetrieveTableRsp(pBlock, SHOW_CREATE_TB_RESULT_COLS, pRsp);
  }
  (void)blockDataDestroy(pBlock);
  return code;
}

static int32_t execShowCreateVTable(SShowCreateTableStmt* pStmt, SRetrieveTableRsp** pRsp, void* charsetCxt) {
  SSDataBlock* pBlock = NULL;
  int32_t      code = buildCreateTbResultDataBlock(&pBlock, pStmt->fullResult);
  if (TSDB_CODE_SUCCESS == code) {
    code = setCreateTBResultIntoDataBlock(pBlock, pStmt->pDbCfg, pStmt->tableName, pStmt->pTableCfg, charsetCxt,
                                          pStmt->fullResult);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildRetrieveTableRsp(pBlock, SHOW_CREATE_TB_RESULT_COLS, pRsp);
  }
  (void)blockDataDestroy(pBlock);
  return code;
}

static int32_t execShowCreateSTable(SShowCreateTableStmt* pStmt, SRetrieveTableRsp** pRsp, void* charsetCxt) {
  STableCfg* pCfg = (STableCfg*)pStmt->pTableCfg;
  if (TSDB_SUPER_TABLE != pCfg->tableType) {
    terrno = TSDB_CODE_TSC_NOT_STABLE_ERROR;
    return terrno;
  }

  return execShowCreateTable(pStmt, pRsp, charsetCxt);
}

static int32_t execAlterCmd(char* cmd, char* value, bool* processed) {
  int32_t code = 0;

  if (0 == strcasecmp(cmd, COMMAND_RESET_LOG)) {
    taosResetLog();
    cfgDumpCfg(tsCfg, 0, false);
  } else if (0 == strcasecmp(cmd, COMMAND_SCHEDULE_POLICY)) {
    int32_t tmp = 0;
    code = taosStr2int32(value, &tmp);
    if (code) {
      qError("invalid value:%s, error:%s", value, tstrerror(code));
      return code;
    }
    code = schedulerUpdatePolicy(tmp);
  } else if (0 == strcasecmp(cmd, COMMAND_ENABLE_RESCHEDULE)) {
    int32_t tmp = 0;
    code = taosStr2int32(value, &tmp);
    if (code) {
      qError("invalid value:%s, error:%s", value, tstrerror(code));
      return code;
    }
    code = schedulerEnableReSchedule(tmp != 0);
  } else if (0 == strcasecmp(cmd, COMMAND_CATALOG_DEBUG)) {
    code = ctgdHandleDbgCommand(value);
  } else if (0 == strcasecmp(cmd, COMMAND_ENABLE_MEM_DEBUG)) {
    code = taosMemoryDbgInit();
    if (code) {
      qError("failed to init memory dbg, error:%s", tstrerror(code));
      return code;
    }
    tsAsyncLog = false;
    qInfo("memory dbg enabled");
  } else if (0 == strcasecmp(cmd, COMMAND_DISABLE_MEM_DEBUG)) {
    code = taosMemoryDbgInitRestore();
    if (code) {
      qError("failed to restore from memory dbg, error:%s", tstrerror(code));
      return code;
    }
    qInfo("memory dbg disabled");
  } else {
    goto _return;
  }

  *processed = true;

_return:

  if (code) {
    terrno = code;
  }

  return code;
}

static int32_t execAlterLocal(SAlterLocalStmt* pStmt) {
  bool processed = false;

  if (execAlterCmd(pStmt->config, pStmt->value, &processed)) {
    return terrno;
  }

  if (processed) {
    goto _return;
  }

  if (cfgCheckRangeForDynUpdate(tsCfg, pStmt->config, pStmt->value, false, CFG_ALTER_LOCAL)) {
    return terrno;
  }

  if (cfgSetItem(tsCfg, pStmt->config, pStmt->value, CFG_STYPE_ALTER_CLIENT_CMD, true)) {
    return terrno;
  }

  TAOS_CHECK_RETURN(taosCfgDynamicOptions(tsCfg, pStmt->config, false));

_return:

  return TSDB_CODE_SUCCESS;
}

static int32_t buildLocalVariablesResultDataBlock(SSDataBlock** pOutput) {
  SSDataBlock* pBlock = taosMemoryCalloc(1, sizeof(SSDataBlock));
  if (NULL == pBlock) {
    return terrno;
  }

  pBlock->info.hasVarCol = true;

  pBlock->pDataBlock = taosArrayInit(SHOW_LOCAL_VARIABLES_RESULT_COLS, sizeof(SColumnInfoData));
  if (NULL == pBlock->pDataBlock) {
    taosMemoryFree(pBlock);
    return terrno;
  }

  SColumnInfoData infoData = {0};

  infoData.info.type = TSDB_DATA_TYPE_VARCHAR;
  infoData.info.bytes = SHOW_LOCAL_VARIABLES_RESULT_FIELD1_LEN;
  if (taosArrayPush(pBlock->pDataBlock, &infoData) == NULL) {
    goto _exit;
  }

  infoData.info.type = TSDB_DATA_TYPE_VARCHAR;
  infoData.info.bytes = SHOW_LOCAL_VARIABLES_RESULT_FIELD2_LEN;
  if (taosArrayPush(pBlock->pDataBlock, &infoData) == NULL) {
    goto _exit;
  }

  infoData.info.type = TSDB_DATA_TYPE_VARCHAR;
  infoData.info.bytes = SHOW_LOCAL_VARIABLES_RESULT_FIELD3_LEN;
  if (taosArrayPush(pBlock->pDataBlock, &infoData) == NULL) {
    goto _exit;
  }

  infoData.info.type = TSDB_DATA_TYPE_VARCHAR;
  infoData.info.bytes = SHOW_LOCAL_VARIABLES_RESULT_FIELD4_LEN;
  if (taosArrayPush(pBlock->pDataBlock, &infoData) == NULL) {
    goto _exit;
  }

  infoData.info.type = TSDB_DATA_TYPE_VARCHAR;
  infoData.info.bytes = SHOW_LOCAL_VARIABLES_RESULT_FIELD5_LEN;
  if (taosArrayPush(pBlock->pDataBlock, &infoData) == NULL) {
    goto _exit;
  }

  infoData.info.type = TSDB_DATA_TYPE_VARCHAR;
  infoData.info.bytes = SHOW_LOCAL_VARIABLES_RESULT_FIELD6_LEN;
  if (taosArrayPush(pBlock->pDataBlock, &infoData) == NULL) {
    goto _exit;
  }

  *pOutput = pBlock;

_exit:
  if (terrno != TSDB_CODE_SUCCESS) {
    taosArrayDestroy(pBlock->pDataBlock);
    taosMemoryFree(pBlock);
  }
  return terrno;
}

static int32_t execShowLocalVariables(SShowStmt* pStmt, uint8_t showVarPrivMask, SRetrieveTableRsp** pRsp) {
  SSDataBlock* pBlock = NULL;
  char*        likePattern = NULL;
  int32_t      code = buildLocalVariablesResultDataBlock(&pBlock);
  if (TSDB_CODE_SUCCESS == code) {
    if (pStmt->tableCondType == OP_TYPE_LIKE) {
      likePattern = ((SValueNode*)pStmt->pTbName)->literal;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = dumpConfToDataBlock(pBlock, 0, likePattern, showVarPrivMask);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildRetrieveTableRsp(pBlock, SHOW_LOCAL_VARIABLES_RESULT_COLS, pRsp);
  }
  (void)blockDataDestroy(pBlock);
  return code;
}

static int32_t createSelectResultDataBlock(SNodeList* pProjects, SSDataBlock** pOutput) {
  QRY_PARAM_CHECK(pOutput);

  SSDataBlock* pBlock = NULL;
  int32_t      code = createDataBlock(&pBlock);
  if (code) {
    return code;
  }

  SNode* pProj = NULL;
  FOREACH(pProj, pProjects) {
    SExprNode*      pExpr = (SExprNode*)pProj;
    SColumnInfoData infoData = {0};
    if (TSDB_DATA_TYPE_NULL == pExpr->resType.type) {
      infoData.info.type = TSDB_DATA_TYPE_VARCHAR;
      infoData.info.bytes = 0;
    } else {
      infoData.info.type = pExpr->resType.type;
      infoData.info.bytes = pExpr->resType.bytes;
      infoData.info.precision = pExpr->resType.precision;
      infoData.info.scale = pExpr->resType.scale;
    }
    QRY_ERR_RET(blockDataAppendColInfo(pBlock, &infoData));
  }

  *pOutput = pBlock;
  return code;
}

static int32_t buildSelectResultDataBlock(SNodeList* pProjects, SSDataBlock* pBlock) {
  QRY_ERR_RET(blockDataEnsureCapacity(pBlock, 1));

  int32_t index = 0;
  SNode*  pProj = NULL;
  FOREACH(pProj, pProjects) {
    if (QUERY_NODE_VALUE != nodeType(pProj)) {
      return TSDB_CODE_PAR_INVALID_SELECTED_EXPR;
    } else {
      if (((SValueNode*)pProj)->isNull) {
        QRY_ERR_RET(colDataSetVal(taosArrayGet(pBlock->pDataBlock, index++), 0, NULL, true));
      } else {
        QRY_ERR_RET(colDataSetVal(taosArrayGet(pBlock->pDataBlock, index++), 0,
                                  nodesGetValueFromNode((SValueNode*)pProj), false));
      }
    }
  }

  pBlock->info.rows = 1;
  return TSDB_CODE_SUCCESS;
}

static int32_t execSelectWithoutFrom(SSelectStmt* pSelect, SRetrieveTableRsp** pRsp) {
  SSDataBlock* pBlock = NULL;
  int32_t      code = createSelectResultDataBlock(pSelect->pProjectionList, &pBlock);
  if (TSDB_CODE_SUCCESS == code) {
    code = buildSelectResultDataBlock(pSelect->pProjectionList, pBlock);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildRetrieveTableRsp(pBlock, LIST_LENGTH(pSelect->pProjectionList), pRsp);
  }
  (void)blockDataDestroy(pBlock);
  return code;
}

static int32_t execShowCreateView(SShowCreateViewStmt* pStmt, SRetrieveTableRsp** pRsp) {
  SSDataBlock* pBlock = NULL;
  int32_t      code = buildCreateViewResultDataBlock(&pBlock);
  if (TSDB_CODE_SUCCESS == code) {
    code = setCreateViewResultIntoDataBlock(pBlock, pStmt);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildRetrieveTableRsp(pBlock, SHOW_CREATE_VIEW_RESULT_COLS, pRsp);
  }
  (void)blockDataDestroy(pBlock);
  return code;
}

static int32_t execShowCreateRsma(SShowCreateRsmaStmt* pStmt, SRetrieveTableRsp** pRsp) {
  SSDataBlock* pBlock = NULL;
  int32_t      code = buildCreateTbResultDataBlock(&pBlock, pStmt->fullResult);
  if (TSDB_CODE_SUCCESS == code) {
    code = setCreateRsmaResultIntoDataBlock(pBlock, pStmt, pStmt->fullResult);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildRetrieveTableRsp(pBlock, SHOW_CREATE_TB_RESULT_COLS, pRsp);
  }
  (void)blockDataDestroy(pBlock);
  return code;
}

// ============================================================
// DESCRIBE EXTERNAL SOURCE  -  LOCAL execution
// Returns one row with all ins_ext_sources columns for the named source.
// ============================================================

// Number of columns returned by DESCRIBE EXTERNAL SOURCE (matches ins_ext_sources schema).
#define EXT_SOURCE_RESULT_COLS 10

static const char* extSrcTypeToStr(int8_t srcType) {
  switch (srcType) {
    case 0: return "mysql";
    case 1: return "postgresql";
    case 2: return "influxdb";
    case EXT_SOURCE_SQLSERVER: return "sqlserver";
    case EXT_SOURCE_ORACLE: return "oracle";
    default: return "unknown";
  }
}

// Mask sensitive keys inside an OPTIONS JSON string (replicates mndExtSource.c logic).
static void maskExtSrcSensitiveOpts(const char *src, char *dst, int32_t dstLen) {
  static const char *sensitiveKeys[] = {
    "tls_client_key", "tls_ca_cert", "tls_client_cert", "api_token", NULL
  };
  if (!src || !dst || dstLen <= 0) {
    if (dst && dstLen > 0) dst[0] = '\0';
    return;
  }
  int32_t sLen = (int32_t)strlen(src);
  int32_t wi = 0, ri = 0;
  while (ri < sLen && wi < dstLen - 1) {
    bool replaced = false;
    if (src[ri] == '"') {
      for (int32_t k = 0; sensitiveKeys[k] && !replaced; ++k) {
        const char *key = sensitiveKeys[k];
        int32_t kl = (int32_t)strlen(key);
        int32_t pattLen = kl + 4;
        if (ri + pattLen <= sLen &&
            src[ri + 1 + kl] == '"' && src[ri + 1 + kl + 1] == ':' && src[ri + 1 + kl + 2] == '"' &&
            memcmp(src + ri + 1, key, (size_t)kl) == 0) {
          if (wi + pattLen >= dstLen - 1) break;
          (void)memcpy(dst + wi, src + ri, (size_t)pattLen);
          wi += pattLen;
          ri += pattLen;
          while (ri < sLen && src[ri] != '"') ri++;
          const char *mask = "******\"";
          int32_t ml = (int32_t)strlen(mask);
          if (wi + ml < dstLen - 1) { (void)memcpy(dst + wi, mask, (size_t)ml); wi += ml; }
          if (ri < sLen) ri++;
          replaced = true;
        }
      }
    }
    if (!replaced) dst[wi++] = src[ri++];
  }
  dst[wi] = '\0';
}

static int32_t buildExtSrcResultDataBlock(SSDataBlock** pOutput) {
  QRY_PARAM_CHECK(pOutput);
  SSDataBlock* pBlock = NULL;
  TAOS_CHECK_RETURN(createDataBlock(&pBlock));

  int32_t          code = TSDB_CODE_SUCCESS;
  SColumnInfoData  col;

  col = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, (TSDB_EXT_SOURCE_NAME_LEN - 1) + VARSTR_HEADER_SIZE, 1);
  code = blockDataAppendColInfo(pBlock, &col);
  if (code) { (void)blockDataDestroy(pBlock); return code; }

  col = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, 16 + VARSTR_HEADER_SIZE, 2);
  code = blockDataAppendColInfo(pBlock, &col);
  if (code) { (void)blockDataDestroy(pBlock); return code; }

  col = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, (TSDB_EXT_SOURCE_HOST_LEN - 1) + VARSTR_HEADER_SIZE, 3);
  code = blockDataAppendColInfo(pBlock, &col);
  if (code) { (void)blockDataDestroy(pBlock); return code; }

  col = createColumnInfoData(TSDB_DATA_TYPE_INT, sizeof(int32_t), 4);
  code = blockDataAppendColInfo(pBlock, &col);
  if (code) { (void)blockDataDestroy(pBlock); return code; }

  col = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, (TSDB_EXT_SOURCE_USER_LEN - 1) + VARSTR_HEADER_SIZE, 5);
  code = blockDataAppendColInfo(pBlock, &col);
  if (code) { (void)blockDataDestroy(pBlock); return code; }

  col = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, 8 + VARSTR_HEADER_SIZE, 6);
  code = blockDataAppendColInfo(pBlock, &col);
  if (code) { (void)blockDataDestroy(pBlock); return code; }

  col = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, (TSDB_EXT_SOURCE_DATABASE_LEN - 1) + VARSTR_HEADER_SIZE, 7);
  code = blockDataAppendColInfo(pBlock, &col);
  if (code) { (void)blockDataDestroy(pBlock); return code; }

  col = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, (TSDB_EXT_SOURCE_SCHEMA_LEN - 1) + VARSTR_HEADER_SIZE, 8);
  code = blockDataAppendColInfo(pBlock, &col);
  if (code) { (void)blockDataDestroy(pBlock); return code; }

  col = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, (TSDB_EXT_SOURCE_OPTIONS_LEN - 1) + VARSTR_HEADER_SIZE, 9);
  code = blockDataAppendColInfo(pBlock, &col);
  if (code) { (void)blockDataDestroy(pBlock); return code; }

  col = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), 10);
  code = blockDataAppendColInfo(pBlock, &col);
  if (code) { (void)blockDataDestroy(pBlock); return code; }

  *pOutput = pBlock;
  return TSDB_CODE_SUCCESS;
}

static int32_t setResultColVal(SSDataBlock* pBlock, int32_t colIdx, int32_t row, const char* pVal, bool isNull) {
  if (NULL == pBlock || NULL == pBlock->pDataBlock) {
    return TSDB_CODE_INVALID_PARA;
  }

  SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, colIdx);
  if (NULL == pCol) {
    return TSDB_CODE_INVALID_PARA;
  }

  return colDataSetVal(pCol, row, pVal, isNull);
}

static int32_t setResultStrCol(SSDataBlock* pBlock, int32_t colIdx, int32_t row, const char* cstr, int32_t maxBytes) {
  if (maxBytes <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  int32_t totalBytes = maxBytes + VARSTR_HEADER_SIZE;
  char*   buf = taosMemoryMalloc(totalBytes);
  if (NULL == buf) {
    return terrno;
  }

  STR_WITH_MAXSIZE_TO_VARSTR(buf, (NULL != cstr ? cstr : ""), totalBytes);
  int32_t code = setResultColVal(pBlock, colIdx, row, buf, false);
  taosMemoryFree(buf);
  return code;
}

static int32_t execDescribeExtSource(SNode* pStmt, SRetrieveTableRsp** pRsp) {
  SDescribeExtSourceStmt* pDesc = (SDescribeExtSourceStmt*)pStmt;
  SExtSourceInfo*         pSrc  = (SExtSourceInfo*)pDesc->pExtSrcInfo;
  if (NULL == pSrc) {
    return TSDB_CODE_INVALID_PARA;
  }

  SSDataBlock* pBlock = NULL;
  int32_t      code = buildExtSrcResultDataBlock(&pBlock);
  if (code) return code;

  code = blockDataEnsureCapacity(pBlock, 1);
  if (code) { (void)blockDataDestroy(pBlock); return code; }

  // col 0: source_name
  code = setResultStrCol(pBlock, 0, 0, pDesc->sourceName, TSDB_EXT_SOURCE_NAME_LEN - 1);
  if (TSDB_CODE_SUCCESS != code) goto _exit;

  // col 1: type (string)
  code = setResultStrCol(pBlock, 1, 0, extSrcTypeToStr(pSrc->type), 16);
  if (TSDB_CODE_SUCCESS != code) goto _exit;

  // col 2: host
  code = setResultStrCol(pBlock, 2, 0, pSrc->host, TSDB_EXT_SOURCE_HOST_LEN - 1);
  if (TSDB_CODE_SUCCESS != code) goto _exit;

  // col 3: port (INT)
  code = setResultColVal(pBlock, 3, 0, (const char*)&pSrc->port, false);
  if (TSDB_CODE_SUCCESS != code) goto _exit;

  // col 4: user
  code = setResultStrCol(pBlock, 4, 0, pSrc->user, TSDB_EXT_SOURCE_USER_LEN - 1);
  if (TSDB_CODE_SUCCESS != code) goto _exit;

  // col 5: password - always "******"
  code = setResultStrCol(pBlock, 5, 0, "******", 8);
  if (TSDB_CODE_SUCCESS != code) goto _exit;

  // col 6: database
  code = setResultStrCol(pBlock, 6, 0, pSrc->database, TSDB_EXT_SOURCE_DATABASE_LEN - 1);
  if (TSDB_CODE_SUCCESS != code) goto _exit;

  // col 7: schema
  code = setResultStrCol(pBlock, 7, 0, pSrc->schema_name, TSDB_EXT_SOURCE_SCHEMA_LEN - 1);
  if (TSDB_CODE_SUCCESS != code) goto _exit;

  // col 8: options (sensitive values masked)
  {
    char maskedOpts[TSDB_EXT_SOURCE_OPTIONS_LEN] = {0};
    maskExtSrcSensitiveOpts(pSrc->options, maskedOpts, sizeof(maskedOpts));
    code = setResultStrCol(pBlock, 8, 0, maskedOpts, TSDB_EXT_SOURCE_OPTIONS_LEN - 1);
    if (TSDB_CODE_SUCCESS != code) goto _exit;
  }

  // col 9: create_time (TIMESTAMP)
  code = setResultColVal(pBlock, 9, 0, (const char*)&pSrc->create_time, false);
  if (TSDB_CODE_SUCCESS != code) goto _exit;

  pBlock->info.rows = 1;
  code = buildRetrieveTableRsp(pBlock, EXT_SOURCE_RESULT_COLS, pRsp);

_exit:
  (void)blockDataDestroy(pBlock);
  return code;
}

#define EXT_SOURCE_CAPABILITY_RESULT_COLS 5

static const char* extCapKindToText(EExtCapDemoteKind kind) {
  switch (kind) {
    case EXT_DEMOTE_KIND_FUNC:
      return "FUNCTION";
    case EXT_DEMOTE_KIND_OP:
      return "OPERATOR";
    case EXT_DEMOTE_KIND_CLAUSE:
      return "CLAUSE";
    case EXT_DEMOTE_KIND_TYPE:
      return "TYPE";
    default:
      return "UNKNOWN";
  }
}

static void extCapClauseToText(EExtClauseKind clauseKind, char* buf, int32_t bufLen) {
  if (NULL == buf || bufLen <= 0) {
    return;
  }

  const char* name = NULL;
  switch (clauseKind) {
    case EXT_CLAUSE_FILTER:
      name = "FILTER";
      break;
    case EXT_CLAUSE_PROJECTION:
      name = "PROJECTION";
      break;
    case EXT_CLAUSE_AGG:
      name = "AGG";
      break;
    case EXT_CLAUSE_ORDER:
      name = "ORDER";
      break;
    case EXT_CLAUSE_LIMIT:
      name = "LIMIT";
      break;
    case EXT_CLAUSE_JOIN:
      name = "JOIN";
      break;
    case EXT_CLAUSE_GROUP_ROLLUP:
      name = "GROUP_ROLLUP";
      break;
    case EXT_CLAUSE_HAVING:
      name = "HAVING";
      break;
    case EXT_CLAUSE_ORDER_NULLS_FIRST:
      name = "ORDER_NULLS_FIRST";
      break;
    case EXT_CLAUSE_ORDER_NULLS_LAST:
      name = "ORDER_NULLS_LAST";
      break;
    case EXT_CLAUSE_OFFSET:
      name = "OFFSET";
      break;
    case EXT_CLAUSE_DISTINCT:
      name = "DISTINCT";
      break;
    case EXT_CLAUSE_INNER_JOIN:
      name = "INNER_JOIN";
      break;
    case EXT_CLAUSE_LEFT_JOIN:
      name = "LEFT_JOIN";
      break;
    case EXT_CLAUSE_RIGHT_JOIN:
      name = "RIGHT_JOIN";
      break;
    case EXT_CLAUSE_FULL_OUTER_JOIN:
      name = "FULL_OUTER_JOIN";
      break;
    case EXT_CLAUSE_SEMI_JOIN:
      name = "SEMI_JOIN";
      break;
    case EXT_CLAUSE_ANTI_JOIN:
      name = "ANTI_JOIN";
      break;
    case EXT_CLAUSE_FROM_SUBQUERY:
      name = "FROM_SUBQUERY";
      break;
    case EXT_CLAUSE_SCALAR_SUBQUERY:
      name = "SCALAR_SUBQUERY";
      break;
    case EXT_CLAUSE_INTERVAL_TUMBLING:
      name = "INTERVAL_TUMBLING";
      break;
    case EXT_CLAUSE_INTERVAL_SLIDING:
      name = "INTERVAL_SLIDING";
      break;
    case EXT_CLAUSE_PARTITION_TBNAME:
      name = "PARTITION_TBNAME";
      break;
    case EXT_CLAUSE_PARTITION_COLUMN:
      name = "PARTITION_COLUMN";
      break;
    case EXT_CLAUSE_FEAT_CTE:
      name = "FEAT_CTE";
      break;
    case EXT_CLAUSE_FEAT_WINDOW_FUNCTIONS:
      name = "FEAT_WINDOW_FUNCTIONS";
      break;
    case EXT_CLAUSE_FEAT_LARGE_IN_LIST:
      name = "FEAT_LARGE_IN_LIST";
      break;
    case EXT_CLAUSE_IN_SUBQUERY:
      name = "IN_SUBQUERY";
      break;
    case EXT_CLAUSE_ALL_ANY_SUBQUERY:
      name = "ALL_ANY_SUBQUERY";
      break;
    case EXT_CLAUSE_ASOF_JOIN:
      name = "ASOF_JOIN";
      break;
    case EXT_CLAUSE_WINDOW_JOIN:
      name = "WINDOW_JOIN";
      break;
    case EXT_CLAUSE_STATE_WINDOW:
      name = "STATE_WINDOW";
      break;
    case EXT_CLAUSE_SESSION_WINDOW:
      name = "SESSION_WINDOW";
      break;
    case EXT_CLAUSE_EVENT_WINDOW:
      name = "EVENT_WINDOW";
      break;
    case EXT_CLAUSE_COUNT_WINDOW:
      name = "COUNT_WINDOW";
      break;
    case EXT_CLAUSE_FILL:
      name = "FILL";
      break;
    case EXT_CLAUSE_INTERP:
      name = "INTERP";
      break;
    case EXT_CLAUSE_SLIMIT:
      name = "SLIMIT";
      break;
    default:
      break;
  }

  if (NULL != name) {
    (void)snprintf(buf, bufLen, "%s", name);
  } else {
    (void)snprintf(buf, bufLen, "CLAUSE_%d", (int32_t)clauseKind);
  }
}

static void extCapOperatorToText(EOperatorType opType, char* buf, int32_t bufLen) {
  if (NULL == buf || bufLen <= 0) {
    return;
  }

  const char* name = NULL;
  switch (opType) {
    case OP_TYPE_ADD:
      name = "ADD";
      break;
    case OP_TYPE_SUB:
      name = "SUB";
      break;
    case OP_TYPE_MULTI:
      name = "MULTI";
      break;
    case OP_TYPE_DIV:
      name = "DIV";
      break;
    case OP_TYPE_REM:
      name = "REM";
      break;
    case OP_TYPE_MINUS:
      name = "MINUS";
      break;
    case OP_TYPE_BIT_AND:
      name = "BIT_AND";
      break;
    case OP_TYPE_BIT_OR:
      name = "BIT_OR";
      break;
    case OP_TYPE_BIT_XOR:
      name = "BIT_XOR";
      break;
    case OP_TYPE_BIT_LSHIFT:
      name = "BIT_LSHIFT";
      break;
    case OP_TYPE_BIT_RSHIFT:
      name = "BIT_RSHIFT";
      break;
    case OP_TYPE_BIT_NOT:
      name = "BIT_NOT";
      break;
    case OP_TYPE_GREATER_THAN:
      name = "GREATER_THAN";
      break;
    case OP_TYPE_GREATER_EQUAL:
      name = "GREATER_EQUAL";
      break;
    case OP_TYPE_LOWER_THAN:
      name = "LOWER_THAN";
      break;
    case OP_TYPE_LOWER_EQUAL:
      name = "LOWER_EQUAL";
      break;
    case OP_TYPE_EQUAL:
      name = "EQUAL";
      break;
    case OP_TYPE_NOT_EQUAL:
      name = "NOT_EQUAL";
      break;
    case OP_TYPE_IN:
      name = "IN";
      break;
    case OP_TYPE_NOT_IN:
      name = "NOT_IN";
      break;
    case OP_TYPE_LIKE:
      name = "LIKE";
      break;
    case OP_TYPE_NOT_LIKE:
      name = "NOT_LIKE";
      break;
    case OP_TYPE_MATCH:
      name = "MATCH";
      break;
    case OP_TYPE_NMATCH:
      name = "NMATCH";
      break;
    case OP_TYPE_IS_NULL:
      name = "IS_NULL";
      break;
    case OP_TYPE_IS_NOT_NULL:
      name = "IS_NOT_NULL";
      break;
    case OP_TYPE_IS_TRUE:
      name = "IS_TRUE";
      break;
    case OP_TYPE_IS_FALSE:
      name = "IS_FALSE";
      break;
    case OP_TYPE_IS_UNKNOWN:
      name = "IS_UNKNOWN";
      break;
    case OP_TYPE_IS_NOT_TRUE:
      name = "IS_NOT_TRUE";
      break;
    case OP_TYPE_IS_NOT_FALSE:
      name = "IS_NOT_FALSE";
      break;
    case OP_TYPE_IS_NOT_UNKNOWN:
      name = "IS_NOT_UNKNOWN";
      break;
    case OP_TYPE_EXISTS:
      name = "EXISTS";
      break;
    case OP_TYPE_NOT_EXISTS:
      name = "NOT_EXISTS";
      break;
    case OP_TYPE_JSON_GET_VALUE:
      name = "JSON_GET_VALUE";
      break;
    case OP_TYPE_JSON_CONTAINS:
      name = "JSON_CONTAINS";
      break;
    case OP_TYPE_ASSIGN:
      name = "ASSIGN";
      break;
    default:
      break;
  }

  if (NULL != name) {
    (void)snprintf(buf, bufLen, "%s", name);
  } else {
    (void)snprintf(buf, bufLen, "OP_%d", (int32_t)opType);
  }
}

static void extCapTypeToText(int8_t typeCode, char* buf, int32_t bufLen) {
  if (NULL == buf || bufLen <= 0) {
    return;
  }

  if (typeCode > TSDB_DATA_TYPE_NULL && typeCode < TSDB_DATA_TYPE_MAX) {
    (void)snprintf(buf, bufLen, "%s", tDataTypes[typeCode].name);
  } else {
    (void)snprintf(buf, bufLen, "TYPE_%d", (int32_t)typeCode);
  }
}

static int32_t buildExtSourceCapabilityResultDataBlock(SSDataBlock** pOutput) {
  QRY_PARAM_CHECK(pOutput);

  SSDataBlock* pBlock = NULL;
  TAOS_CHECK_RETURN(createDataBlock(&pBlock));

  int32_t         code = TSDB_CODE_SUCCESS;
  SColumnInfoData col;

  col = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, 16 + VARSTR_HEADER_SIZE, 1);
  code = blockDataAppendColInfo(pBlock, &col);
  if (code) {
    (void)blockDataDestroy(pBlock);
    return code;
  }

  col = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, 128 + VARSTR_HEADER_SIZE, 2);
  code = blockDataAppendColInfo(pBlock, &col);
  if (code) {
    (void)blockDataDestroy(pBlock);
    return code;
  }

  col = createColumnInfoData(TSDB_DATA_TYPE_TINYINT, tDataTypes[TSDB_DATA_TYPE_TINYINT].bytes, 3);
  code = blockDataAppendColInfo(pBlock, &col);
  if (code) {
    (void)blockDataDestroy(pBlock);
    return code;
  }

  col = createColumnInfoData(TSDB_DATA_TYPE_INT, tDataTypes[TSDB_DATA_TYPE_INT].bytes, 4);
  code = blockDataAppendColInfo(pBlock, &col);
  if (code) {
    (void)blockDataDestroy(pBlock);
    return code;
  }

  col = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), 5);
  code = blockDataAppendColInfo(pBlock, &col);
  if (code) {
    (void)blockDataDestroy(pBlock);
    return code;
  }

  *pOutput = pBlock;
  return TSDB_CODE_SUCCESS;
}

static int32_t appendExtCapabilityRows(SSDataBlock* pBlock, SHashObj* pHash, EExtCapDemoteKind kind, int32_t* pRow) {
  if (NULL == pBlock || NULL == pRow || NULL == pHash) {
    return TSDB_CODE_SUCCESS;
  }

  void* pIter = taosHashIterate(pHash, NULL);
  while (NULL != pIter) {
    size_t                 keyLen = 0;
    const void*            pKey = taosHashGetKey(pIter, &keyLen);
    SExtCapDisabledEntry*  pEntry = (SExtCapDisabledEntry*)pIter;
    if (NULL == pKey || NULL == pEntry) {
      pIter = taosHashIterate(pHash, pIter);
      continue;
    }

    char item[128] = {0};
    switch (kind) {
      case EXT_DEMOTE_KIND_FUNC:
        tstrncpy(item, (const char*)pKey, sizeof(item));
        break;
      case EXT_DEMOTE_KIND_OP:
        if (keyLen == sizeof(EOperatorType)) {
          extCapOperatorToText(*(const EOperatorType*)pKey, item, sizeof(item));
        }
        break;
      case EXT_DEMOTE_KIND_CLAUSE:
        if (keyLen == sizeof(EExtClauseKind)) {
          extCapClauseToText(*(const EExtClauseKind*)pKey, item, sizeof(item));
        }
        break;
      case EXT_DEMOTE_KIND_TYPE:
        if (keyLen == sizeof(int8_t)) {
          extCapTypeToText(*(const int8_t*)pKey, item, sizeof(item));
        }
        break;
      default:
        break;
    }
    if (item[0] == '\0') {
      (void)snprintf(item, sizeof(item), "N/A");
    }

    int32_t code = setResultStrCol(pBlock, 0, *pRow, extCapKindToText(kind), 16);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    code = setResultStrCol(pBlock, 1, *pRow, item, 128);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }

    int8_t reason = (int8_t)pEntry->reasonCode;
    code = setResultColVal(pBlock, 2, *pRow, (const char*)&reason, false);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }

    int32_t hitCount = (int32_t)pEntry->hitCount;
    code = setResultColVal(pBlock, 3, *pRow, (const char*)&hitCount, false);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }

    int64_t firstHitMs = pEntry->firstHitMs;
    code = setResultColVal(pBlock, 4, *pRow, (const char*)&firstHitMs, false);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }

    ++(*pRow);
    pIter = taosHashIterate(pHash, pIter);
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t execShowExtSourceCapability(SNode* pStmt, SRetrieveTableRsp** pRsp) {
  SShowExtSourceCapabilityStmt* pCapStmt = (SShowExtSourceCapabilityStmt*)pStmt;
  SExtSourceCapability*         pCap = (SExtSourceCapability*)pCapStmt->pExtCapability;
  if (NULL == pCap) {
    return TSDB_CODE_INVALID_PARA;
  }

  SSDataBlock* pBlock = NULL;
  int32_t      code = buildExtSourceCapabilityResultDataBlock(&pBlock);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  int32_t totalRows = 0;
  totalRows += (NULL != pCap->disabledFuncs) ? (int32_t)taosHashGetSize(pCap->disabledFuncs) : 0;
  totalRows += (NULL != pCap->disabledOps) ? (int32_t)taosHashGetSize(pCap->disabledOps) : 0;
  totalRows += (NULL != pCap->disabledClauses) ? (int32_t)taosHashGetSize(pCap->disabledClauses) : 0;
  totalRows += (NULL != pCap->disabledTypes) ? (int32_t)taosHashGetSize(pCap->disabledTypes) : 0;

  if (totalRows > 0) {
    code = blockDataEnsureCapacity(pBlock, totalRows);
    if (TSDB_CODE_SUCCESS != code) {
      (void)blockDataDestroy(pBlock);
      return code;
    }

    int32_t row = 0;
    TAOS_CHECK_GOTO(appendExtCapabilityRows(pBlock, pCap->disabledFuncs, EXT_DEMOTE_KIND_FUNC, &row), NULL, _exit);
    TAOS_CHECK_GOTO(appendExtCapabilityRows(pBlock, pCap->disabledOps, EXT_DEMOTE_KIND_OP, &row), NULL, _exit);
    TAOS_CHECK_GOTO(appendExtCapabilityRows(pBlock, pCap->disabledClauses, EXT_DEMOTE_KIND_CLAUSE, &row), NULL, _exit);
    TAOS_CHECK_GOTO(appendExtCapabilityRows(pBlock, pCap->disabledTypes, EXT_DEMOTE_KIND_TYPE, &row), NULL, _exit);
    pBlock->info.rows = row;
  } else {
    pBlock->info.rows = 0;
  }

  code = buildRetrieveTableRsp(pBlock, EXT_SOURCE_CAPABILITY_RESULT_COLS, pRsp);

_exit:
  (void)blockDataDestroy(pBlock);
  return code;
}

static int32_t buildCreateStreamResultDataBlock(SSDataBlock** pOutput) {
  QRY_PARAM_CHECK(pOutput);

  SSDataBlock* pBlock = NULL;
  int32_t      code = createDataBlock(&pBlock);
  if (code) {
    return code;
  }

  SColumnInfoData infoData = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, SHOW_CREATE_STREAM_RESULT_FIELD1_LEN, 1);
  code = blockDataAppendColInfo(pBlock, &infoData);
  if (TSDB_CODE_SUCCESS == code) {
    infoData = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, SHOW_CREATE_STREAM_RESULT_FIELD2_LEN, 2);
    code = blockDataAppendColInfo(pBlock, &infoData);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pOutput = pBlock;
  } else {
    (void)blockDataDestroy(pBlock);
  }
  return code;
}

static int32_t setCreateStreamResultIntoDataBlock(SSDataBlock* pBlock, SShowCreateStreamStmt* pStmt) {
  int32_t code = 0;
  QRY_ERR_RET(blockDataEnsureCapacity(pBlock, 1));
  pBlock->info.rows = 1;

  SColumnInfoData* pCol1 = taosArrayGet(pBlock->pDataBlock, 0);
  char             buf1[SHOW_CREATE_STREAM_RESULT_FIELD1_LEN + 1] = {0};
  snprintf(varDataVal(buf1), SHOW_CREATE_STREAM_RESULT_FIELD1_LEN - VARSTR_HEADER_SIZE, "`%s`.`%s`", pStmt->dbName,
           pStmt->streamName);
  varDataSetLen(buf1, strlen(varDataVal(buf1)));
  QRY_ERR_RET(colDataSetVal(pCol1, 0, buf1, false));

  SColumnInfoData* pCol2 = taosArrayGet(pBlock->pDataBlock, 1);
  const char*      sql = pStmt->sql ? pStmt->sql : "";
  int32_t          sqlLen = (int32_t)strlen(sql);
  int32_t          bufLen = sqlLen + VARSTR_HEADER_SIZE + 1;
  char*            buf2 = taosMemoryMalloc(bufLen);
  if (NULL == buf2) {
    return terrno;
  }
  (void)memcpy(varDataVal(buf2), sql, sqlLen);
  ((char*)varDataVal(buf2))[sqlLen] = '\0';
  varDataSetLen(buf2, sqlLen);
  code = colDataSetVal(pCol2, 0, buf2, false);
  taosMemoryFree(buf2);
  return code;
}

static int32_t execShowCreateStream(SShowCreateStreamStmt* pStmt, SRetrieveTableRsp** pRsp) {
  SSDataBlock* pBlock = NULL;
  int32_t      code = buildCreateStreamResultDataBlock(&pBlock);
  if (TSDB_CODE_SUCCESS == code) {
    code = setCreateStreamResultIntoDataBlock(pBlock, pStmt);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildRetrieveTableRsp(pBlock, SHOW_CREATE_STREAM_RESULT_COLS, pRsp);
  }
  (void)blockDataDestroy(pBlock);
  return code;
}

static int32_t execDescribeStream(const SDescribeStreamStmt* pStmt, SRetrieveTableRsp** pRsp) {
  int32_t      lino = 0;
  SSDataBlock* pBlock = NULL;
  int32_t      code = createDataBlock(&pBlock);
  if (code != TSDB_CODE_SUCCESS) return code;
  for (int32_t i = 0; i < DESCRIBE_STREAM_RESULT_COLS; ++i) {
    const SSchema*  schema = &describeStreamResultSchema[i];
    SColumnInfoData col = createColumnInfoData(schema->type, schema->bytes, schema->colId);
    TAOS_CHECK_EXIT(blockDataAppendColInfo(pBlock, &col));
  }
  int32_t rows = LIST_LENGTH(pStmt->pResultCols);
  if (rows > 0) {
    TAOS_CHECK_EXIT(blockDataEnsureCapacity(pBlock, rows));
  }
  SNode* pNode = NULL;
  FOREACH(pNode, pStmt->pResultCols) {
    const SColumnDefNode* pCol = (const SColumnDefNode*)pNode;
    const SDataType*      type = &pCol->dataType;
    bool                  timestamp = type->type == TSDB_DATA_TYPE_TIMESTAMP;
    bool                  decimal = IS_DECIMAL_TYPE(type->type);
    const char*           typeName = decimal ? "DECIMAL" : tDataTypes[type->type].name;
    SSchema               schema = {.type = type->type, .bytes = type->bytes};
    int32_t               length = getSchemaBytes(&schema);
    int32_t               precision = timestamp ? 3 * (1 + type->precision) : type->precision;
    int32_t               scale = type->scale;
    int32_t               row = pBlock->info.rows;
    TAOS_CHECK_EXIT(setResultStrCol(pBlock, 0, row, pCol->colName, TSDB_COL_NAME_LEN - 1));
    TAOS_CHECK_EXIT(setResultStrCol(pBlock, 1, row, typeName, DESCRIBE_RESULT_TYPE_LEN - VARSTR_HEADER_SIZE));
    TAOS_CHECK_EXIT(setResultColVal(pBlock, 2, row, (const char*)&length, false));
    TAOS_CHECK_EXIT(setResultColVal(pBlock, 3, row, (const char*)&precision, !timestamp && !decimal));
    TAOS_CHECK_EXIT(setResultColVal(pBlock, 4, row, (const char*)&scale, !decimal));
    TAOS_CHECK_EXIT(setResultColVal(pBlock, 5, row, (const char*)&timestamp, false));
    ++pBlock->info.rows;
  }
  code = buildRetrieveTableRsp(pBlock, DESCRIBE_STREAM_RESULT_COLS, pRsp);
_exit:
  if (code != TSDB_CODE_SUCCESS) qError("%s failed at line %d: %s", __func__, lino, tstrerror(code));
  blockDataDestroy(pBlock);
  return code;
}

int32_t qExecCommand(int64_t* pConnId, bool sysInfoUser, uint8_t showVarPrivMask, SNode* pStmt,
                     SRetrieveTableRsp** pRsp, int8_t biMode, void* charsetCxt) {
  switch (nodeType(pStmt)) {
    case QUERY_NODE_DESCRIBE_STREAM_STMT:
      return execDescribeStream((const SDescribeStreamStmt*)pStmt, pRsp);
    case QUERY_NODE_DESCRIBE_STMT:
      return execDescribe(sysInfoUser, pStmt, pRsp, biMode);
    case QUERY_NODE_DESCRIBE_EXT_SOURCE_STMT:
      return execDescribeExtSource(pStmt, pRsp);
    case QUERY_NODE_SHOW_EXT_SOURCE_CAPABILITY_STMT:
      return execShowExtSourceCapability(pStmt, pRsp);
    case QUERY_NODE_RESET_QUERY_CACHE_STMT:
      return execResetQueryCache((SResetQueryCacheStmt*)pStmt);
    case QUERY_NODE_SHOW_CREATE_DATABASE_STMT:
      return execShowCreateDatabase((SShowCreateDatabaseStmt*)pStmt, pRsp);
    case QUERY_NODE_SHOW_CREATE_TABLE_STMT:
      return execShowCreateTable((SShowCreateTableStmt*)pStmt, pRsp, charsetCxt);
    case QUERY_NODE_SHOW_CREATE_VTABLE_STMT:
      return execShowCreateVTable((SShowCreateTableStmt*)pStmt, pRsp, charsetCxt);
    case QUERY_NODE_SHOW_CREATE_STABLE_STMT:
      return execShowCreateSTable((SShowCreateTableStmt*)pStmt, pRsp, charsetCxt);
    case QUERY_NODE_SHOW_CREATE_VIEW_STMT:
      return execShowCreateView((SShowCreateViewStmt*)pStmt, pRsp);
    case QUERY_NODE_SHOW_CREATE_RSMA_STMT:
      return execShowCreateRsma((SShowCreateRsmaStmt*)pStmt, pRsp);
    case QUERY_NODE_SHOW_CREATE_STREAM_STMT:
      return execShowCreateStream((SShowCreateStreamStmt*)pStmt, pRsp);
    case QUERY_NODE_ALTER_LOCAL_STMT:
      return execAlterLocal((SAlterLocalStmt*)pStmt);
    case QUERY_NODE_SHOW_LOCAL_VARIABLES_STMT:
      return execShowLocalVariables((SShowStmt*)pStmt, showVarPrivMask, pRsp);
    case QUERY_NODE_SELECT_STMT:
      return execSelectWithoutFrom((SSelectStmt*)pStmt, pRsp);
    default:
      break;
  }
  return TSDB_CODE_FAILED;
}

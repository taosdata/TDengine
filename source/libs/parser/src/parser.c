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

#include "parser.h"
#include "os.h"

#include <stdio.h>
#include <string.h>
#include "decimal.h"
#include "parInsertUtil.h"
#include "parInt.h"
#include "parToken.h"
#include "parUtil.h"
#include "tglobal.h"
#include "tname.h"
#include "ttime.h"

bool qIsLiteralSql(const char* pStr) {
  if (NULL == pStr || !*pStr) {
    return false;
  }

  const char* pSql = pStr;
  SToken t;

again:

  t.n = tGetToken(pSql, &t.type, NULL);
  if (t.n == 0) return true;
  if (t.type == TK_NK_QUESTION) return false;

  pSql += t.n;

  goto again;
}

#define MATCH(t) (token.type == t)
#define ADVANCE() pSql = qNextToken(pSql, &token)
#define RETURN_EXPECTING(msg) do {                                             \
  (void)snprintf(pCtx->buf, sizeof(pCtx->buf),                                 \
      "expecting %s, but got `%.*s`",                                          \
      msg, token.n < 10 ? 10 : token.n, token.z);                              \
  return TSDB_CODE_PAR_SYNTAX_ERROR;                                           \
} while (0)

static inline const char* qNextToken(const char *pStr, SToken *t) {
again:
  t->z = (char*)pStr;
  t->n = tGetToken(pStr, &t->type, NULL);
  if (t->n == 0) return pStr;
  if (t->type != TK_NK_SPACE) return pStr + t->n;
  pStr += t->n;
  goto again;
}

int32_t qPureParseInsert(SPureInsertParserCtx *pCtx, const char *pStr) {
  // NOTE: only for insert into [db.]? (...) values (...)
  pCtx->nr_params  = 0;

  int nr_names = 0;
  int nr_values = 0;
  int32_t code = TSDB_CODE_SUCCESS;

  const char* pSql = pStr;
  SToken token;

  ADVANCE();
  if (!MATCH(TK_INSERT)) {
    RETURN_EXPECTING("`insert`");
  }

  ADVANCE();
  if (!MATCH(TK_INTO)) {
    RETURN_EXPECTING("`into`");
  }

  ADVANCE();
  if (MATCH(TK_NK_ID)) {
    SToken db = token;
    ADVANCE();
    if (!MATCH(TK_NK_DOT)) {
      RETURN_EXPECTING("`.`");
    }
    ADVANCE();
    if (!MATCH(TK_NK_QUESTION)) {
      return TSDB_CODE_TSC_STMT_TBNAME_ERROR;
    }
    if (db.z + db.n + 1 + token.n != token.z + token.n) {
      token.n = token.z + token.n - db.z;
      token.z = db.z;
      RETURN_EXPECTING("<ID>.?");
    }
    ++pCtx->nr_params;
  } else if (MATCH(TK_NK_QUESTION)) {
    ++pCtx->nr_params;
  } else {
    return TSDB_CODE_TSC_STMT_TBNAME_ERROR;
  }

  ADVANCE();
  if (MATCH(TK_USING)) {
    return TSDB_CODE_TSC_STMT_TBNAME_ERROR;
  }
  if (MATCH(TK_NK_LP)) {
    ADVANCE();
again:
    if (!MATCH(TK_NK_ID)) {
      RETURN_EXPECTING("<ID>");
    }
    ++nr_names;
    ADVANCE();
    if (MATCH(TK_NK_COMMA)) {
      ADVANCE();
      if (!MATCH(TK_NK_ID)) {
        RETURN_EXPECTING("`<ID>`");
      }
      goto again;
    } else if (!MATCH(TK_NK_RP)) {
      RETURN_EXPECTING("`,` or `)`");
    }
    ADVANCE();
  } else if (!MATCH(TK_VALUES)) {
    RETURN_EXPECTING("`(` or `values`");
  }

  if (!MATCH(TK_VALUES)) {
    if (MATCH(TK_USING)) {
      return TSDB_CODE_TSC_STMT_TBNAME_ERROR;
    }
    RETURN_EXPECTING("`values`");
  }

  ADVANCE();
  if (!MATCH(TK_NK_LP)) {
    RETURN_EXPECTING("`(`");
  }

  ADVANCE();

next_value:
  if (MATCH(TK_NK_QUESTION)) {
    ++pCtx->nr_params;
    ++nr_values;
    ADVANCE();
  } else if (MATCH(TK_NK_INTEGER)
      || MATCH(TK_NK_FLOAT)
      || MATCH(TK_NK_STRING)
      || MATCH(TK_NK_BOOL)
      || MATCH(TK_NULL)) {
    if (nr_values == nr_names) {
      RETURN_EXPECTING("`)`");
    }
    ++nr_values;
    ADVANCE();
  } else if (MATCH(TK_NK_MINUS)) {
    SToken t1 = token;
    ADVANCE();
    if (!MATCH(TK_NK_INTEGER) && !MATCH(TK_NK_FLOAT)) {
      RETURN_EXPECTING("<integer>|<float>");
    }
    if (t1.n + token.n != token.z + token.n - t1.z) {
      token = t1;
      RETURN_EXPECTING("<integer>|<float>");
    }
    ADVANCE();
    ++nr_values;
  } else if (MATCH(TK_NOW)) {
    ADVANCE();
    if (MATCH(TK_NK_LP)) {
      ADVANCE();
      if (!MATCH(TK_NK_RP)) {
        if (!MATCH(TK_NK_INTEGER)) {
          RETURN_EXPECTING("`)`");
        }
        // Accept only fsp 0..6 here, so the fallback reports the same parameter
        // error as the full parser instead of deferring it to translation.
        int64_t fsp = 0;
        bool    fspValid = token.n > 0;
        for (int32_t i = 0; fspValid && i < token.n; ++i) {
          if (token.z[i] < '0' || token.z[i] > '9') {
            fspValid = false;
          } else {
            fsp = fsp * 10 + (token.z[i] - '0');
            fspValid = fsp <= 6;
          }
        }
        if (!fspValid) {
          (void)snprintf(pCtx->buf, sizeof(pCtx->buf), "Invalid parameter data type : %s", "now");
          return TSDB_CODE_FUNC_FUNTION_PARA_TYPE;
        }
        ADVANCE();
        if (!MATCH(TK_NK_RP)) {
          RETURN_EXPECTING("`)`");
        }
      }
      ADVANCE();
    }
    ++nr_values;
  } else if (MATCH(TK_TODAY)) {
    ADVANCE();
    if (MATCH(TK_NK_LP)) {
      ADVANCE();
      if (!MATCH(TK_NK_RP)) {
        RETURN_EXPECTING("`)`");
      }
      ADVANCE();
    }
    ++nr_values;
  } else {
    RETURN_EXPECTING("`?` or <INTEGER> or <FLOAT> or <STRING>");
  }

  if (MATCH(TK_NK_COMMA)) {
    if (nr_values == nr_names) {
      RETURN_EXPECTING("`)`");
    }
    ADVANCE();
    goto next_value;
  } else if (MATCH(TK_NK_RP)) {
    if (nr_names && nr_values != nr_names) {
      RETURN_EXPECTING("`,`");
    }
  } else {
    if (nr_values == nr_names) {
      RETURN_EXPECTING("`)`");
    } else {
      RETURN_EXPECTING("`,`");
    }
  }

  ADVANCE();
  if (MATCH(TK_NK_SEMI)) return TSDB_CODE_SUCCESS;
  if (token.n) {
    RETURN_EXPECTING("<EOF>");
  }

  return TSDB_CODE_SUCCESS;
}

bool qIsInsertValuesSql(const char* pStr, size_t length) {
  if (NULL == pStr) {
    return false;
  }

  const char* pSql = pStr;

  int32_t index = 0;
  SToken  t = tStrGetToken((char*)pStr, &index, false, NULL);
  if (TK_INSERT != t.type && TK_IMPORT != t.type) {
    return false;
  }

  do {
    pStr += index;
    index = 0;
    t = tStrGetToken((char*)pStr, &index, false, NULL);
    if (TK_USING == t.type || TK_VALUES == t.type || TK_FILE == t.type) {
      return true;
    } else if (TK_SELECT == t.type) {
      return false;
    }
    if (0 == t.type || 0 == t.n) {
      break;
    }
  } while (pStr - pSql < length);
  return false;
}

bool qIsUpdateSetSql(const char* pStr, size_t length, SName* pTableName, int32_t acctId, const char* dbName,
                     char* msgBuf, int32_t msgBufLen, int* pCode) {
                        if (NULL == pStr) {
    return false;
  }

  const char* pSql = pStr;

  int32_t index = 0;
  SToken  t = tStrGetToken((char*)pStr, &index, false, NULL);
    if (TK_UPDATE != t.type) {
    return false;
  }
  SMsgBuf pMsgBuf = {.len = msgBufLen, .buf = msgBuf};
  pStr += index;
  index = 0;
  t = tStrGetToken((char*)pStr, &index, false, NULL);
  if (t.n == 0 || t.z == NULL) {
    *pCode = generateSyntaxErrMsgExt(&pMsgBuf, TSDB_CODE_TSC_STMT_TBNAME_ERROR, "Invalid table name");
    return false;
  }

  if (pTableName != NULL) {
    *pCode = insCreateSName(pTableName, &t, acctId, dbName, &pMsgBuf);
    if ((*pCode) != TSDB_CODE_SUCCESS) {
      return false;
    }
  }
    do {
    pStr += index;
    index = 0;
    t = tStrGetToken((char*)pStr, &index, false, NULL);
        if (TK_SET == t.type) {
      return true;
    }
    if (0 == t.type || 0 == t.n) {
      break;
    }
  } while (pStr - pSql < length);
  return false;
}

bool qIsSelectFromSql(const char* pStr, size_t length) {
  if (NULL == pStr) {
    return false;
  }

  const char* pSql = pStr;

  int32_t index = 0;
  SToken  t = tStrGetToken((char*)pStr, &index, false, NULL);
  if (TK_SELECT != t.type) {
    return false;
  }

  do {
    pStr += index;
    index = 0;
    t = tStrGetToken((char*)pStr, &index, false, NULL);
    if (TK_FROM == t.type) {
      return true;
    }
    if (0 == t.type || 0 == t.n) {
      break;
    }
  } while (pStr - pSql < length);

  return false;
}

static bool isColumnPrimaryKey(const STableMeta* pTableMeta, const char* colName, int32_t colNameLen, int32_t* colId) {
  if (pTableMeta == NULL || colName == NULL) {
    return false;
  }

  for (int32_t i = 0; i < pTableMeta->tableInfo.numOfColumns; i++) {
    const SSchema* pSchema = &pTableMeta->schema[i];
    if (strncmp(pSchema->name, colName, colNameLen) == 0 && strlen(pSchema->name) == colNameLen) {
      if (colId) {
        *colId = i;
      }
      if ((pSchema->flags & COL_IS_KEY || pSchema->colId == PRIMARYKEY_TIMESTAMP_COL_ID)) {
        return true;
      }
      return false;
    }
  }
  return false;
}

int32_t convertUpdateToInsert(const char* pSql, char** pNewSql, STableMeta* pTableMeta, SSHashObj* predicateCols,
                              char* msgBuf, int32_t msgBufLen) {
  if (NULL == pSql || NULL == pNewSql) {
    return TSDB_CODE_INVALID_PARA;
  }

  const char* pEnd = pSql + strlen(pSql);
  size_t      maxSqlLen = strlen(pSql) * 2;
  char*  newSql = taosMemoryMalloc(maxSqlLen);
  if (newSql == NULL) {
    return terrno;
  }
  char*   p = newSql;
  int32_t index = 0;
  SToken  t;
  int32_t code = TSDB_CODE_SUCCESS;
  SMsgBuf pMsgBuf = {msgBufLen, msgBuf};

  // UPDATE
  t = tStrGetToken((char*)pSql, &index, false, NULL);
  if (TK_UPDATE != t.type) {
    taosMemoryFree(newSql);
    code = generateSyntaxErrMsgExt(&pMsgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Expected UPDATE keyword");
    return code;
  }
  pSql += index;

  // tbname
  index = 0;
  t = tStrGetToken((char*)pSql, &index, false, NULL);
  if (t.n == 0 || t.z == NULL) {
    taosMemoryFree(newSql);
    code = generateSyntaxErrMsgExt(&pMsgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Invalid table name");
    return code;
  }

  {
    size_t rem = maxSqlLen - (p - newSql);
    int written = snprintf(p, rem, "INSERT INTO %.*s (", (int)t.n, t.z);
    if (written < 0 || (size_t)written >= rem) {
      taosMemoryFree(newSql);
      code = generateSyntaxErrMsgExt(&pMsgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "sql too long");
      return code;
    }
    p += written;
  }
  pSql += index;

  // SET
  index = 0;
  t = tStrGetToken((char*)pSql, &index, false, NULL);
  if (TK_SET != t.type) {
    taosMemoryFree(newSql);
    code = generateSyntaxErrMsgExt(&pMsgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Expected SET keyword");
    return code;
  }
  pSql += index;

  bool    firstColumn = true;
  int32_t columnCount = 0;
  bool inSetClause = true;
  int32_t numOfCols = 0;

  // col name
  while (inSetClause && pSql < pEnd) {
    index = 0;
    t = tStrGetToken((char*)pSql, &index, false, NULL);
    if (t.n == 0 || t.z == NULL) {
      break;
    }

    // pk can't set
    if (pTableMeta != NULL && isColumnPrimaryKey(pTableMeta, t.z, t.n, NULL)) {
      taosMemoryFree(newSql);
      code = generateSyntaxErrMsgExt(&pMsgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Cannot update primary key column '%.*s'",
                                     t.n, t.z);
      return code;
    }

    if (!firstColumn) {
      *p++ = ',';
    }
    numOfCols++;
    memcpy(p, t.z, t.n);
    p += t.n;
    firstColumn = false;
    columnCount++;
    pSql += index;

    index = 0;
    t = tStrGetToken((char*)pSql, &index, false, NULL);
    if (t.type != TK_NK_EQ) {
      taosMemoryFree(newSql);
      code = generateSyntaxErrMsgExt(&pMsgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Expected '=' after column name");
      return code;
    }
    pSql += index;

    // value must be ?
    index = 0;
    t = tStrGetToken((char*)pSql, &index, false, NULL);
    if (t.n == 0 || t.z == NULL) {
      break;
    }
    if (t.type != TK_NK_QUESTION) {
      taosMemoryFree(newSql);
      code = generateSyntaxErrMsgExt(&pMsgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Expected '?' placeholder");
      return code;
    }
    pSql += index;

    index = 0;
    t = tStrGetToken((char*)pSql, &index, false, NULL);
    if (t.type == TK_WHERE) {
      inSetClause = false;
      pSql += index;
    }
  }

  // where clause
  if (pSql < pEnd) {
    bool inWhereClause = true;
    int32_t bracketLevel = 0;

    while (inWhereClause && pSql < pEnd) {
      index = 0;
      t = tStrGetToken((char*)pSql, &index, false, NULL);
      if (t.n == 0 || t.z == NULL) {
        break;
      }

      if (t.type == TK_NK_LP) {
        bracketLevel++;
        pSql += index;
        continue;
      } else if (t.type == TK_NK_RP) {
        bracketLevel--;
        pSql += index;
        continue;
      } else if (t.type == TK_IN || t.type == TK_EXISTS) {
        while (pSql < pEnd) {
          pSql += index;
          index = 0;
          t = tStrGetToken((char*)pSql, &index, false, NULL);
          if (t.type == TK_AND || t.type == TK_OR || t.n == 0 || t.z == NULL) {
            break;
          }
        }
        continue;
      }

      const char* colName = t.z;
      int32_t     colNameLen = t.n;
      pSql += index;

      index = 0;
      t = tStrGetToken((char*)pSql, &index, false, NULL);
      if (t.n == 0 || t.z == NULL) {
        break;
      }
      pSql += index;

      index = 0;
      t = tStrGetToken((char*)pSql, &index, false, NULL);
      if (t.n == 0 || t.z == NULL) {
        break;
      }

      // where cols muset be pk, ignore others
      int32_t colId = -1;
      if (t.type == TK_NK_QUESTION) {
        if (pTableMeta != NULL && isColumnPrimaryKey(pTableMeta, colName, colNameLen, &colId)) {
          if (!firstColumn) {
            *p++ = ',';
          }
          memcpy(p, colName, colNameLen);
          p += colNameLen;
          firstColumn = false;
          columnCount++;
        } else {
          if (tSimpleHashPut(predicateCols, &numOfCols, sizeof(int32_t), &colId, sizeof(int32_t))) {
            taosMemoryFree(newSql);
            code = generateSyntaxErrMsgExt(&pMsgBuf, TSDB_CODE_PAR_SYNTAX_ERROR, "Expected '?' placeholder");
            return code;
          }
        }
        numOfCols++;
      }
      pSql += index;

      index = 0;
      t = tStrGetToken((char*)pSql, &index, false, NULL);
      if (t.type == TK_AND || t.type == TK_OR) {
        pSql += index;
      } else {
        if (bracketLevel == 0) {
          break;
        }
        pSql += index;
      }
    }
  }

  p += snprintf(p, maxSqlLen - (p - newSql), ") VALUES (");
  for (int32_t i = 0; i < columnCount; i++) {
    if (i > 0) {
      *p++ = ',';
    }
    *p++ = '?';
  }
  *p++ = ')';
  *p = '\0';

  *pNewSql = newSql;
  return code;
}

bool qIsCreateTopicSql(const char* pSql) {
  const uint32_t prefix[] = {TK_CREATE, TK_TOPIC};
  for (size_t index = 0; index < ARRAY_SIZE(prefix); ++index) {
    uint32_t type = 0;
    do {
      uint32_t length = tGetToken(pSql, &type, NULL);
      if (0 == length) {
        return false;
      }
      pSql += length;
    } while (TK_NK_SPACE == type || TK_NK_COMMENT == type);
    if (prefix[index] != type) {
      return false;
    }
  }
  return true;
}

bool qIsCreateTbFromFileSql(const char* pStr, size_t length) {
  if (NULL == pStr) {
    return false;
  }

  const char* pSql = pStr;

  int32_t index = 0;
  SToken  t = tStrGetToken((char*)pStr, &index, false, NULL);
  if (TK_CREATE != t.type) {
    return false;
  }

  do {
    pStr += index;
    index = 0;
    t = tStrGetToken((char*)pStr, &index, false, NULL);
    if (TK_FILE == t.type) {
      return true;
    }
    if (0 == t.type || 0 == t.n) {
      break;
    }
  } while (pStr - pSql < length);
  return false;
}

bool qParseDbName(const char* pStr, size_t length, char** pDbName) {
  (void)length;
  int32_t index = 0;
  SToken  t;

  if (NULL == pStr) {
    *pDbName = NULL;
    return false;
  }

  t = tStrGetToken((char*)pStr, &index, false, NULL);
  if (TK_INSERT != t.type && TK_IMPORT != t.type) {
    *pDbName = NULL;
    return false;
  }

  t = tStrGetToken((char*)pStr, &index, false, NULL);
  if (TK_INTO != t.type) {
    *pDbName = NULL;
    return false;
  }

  t = tStrGetToken((char*)pStr, &index, false, NULL);
  if (t.n == 0 || t.z == NULL) {
    *pDbName = NULL;
    return false;
  }
  char* dotPos = strnchr(t.z, '.', t.n, true);
  if (dotPos != NULL) {
    int dbNameLen = dotPos - t.z;
    *pDbName = taosMemoryMalloc(dbNameLen + 1);
    if (*pDbName == NULL) {
      return false;
    }
    tstrncpy(*pDbName, t.z, dbNameLen + 1);
    return true;
  }
  return false;
}

static int32_t analyseSemantic(SParseContext* pCxt, SQuery* pQuery, SParseMetaCache* pMetaCache) {
  int32_t code = authenticate(pCxt, pQuery, pMetaCache);

  if (pCxt->parseOnly) {
    return code;
  }

  if (TSDB_CODE_SUCCESS == code && pQuery->placeholderNum > 0) {
    if (QUERY_NODE_CREATE_TOPIC_STMT == nodeType(pQuery->pRoot) &&
        NULL != ((SCreateTopicStmt*)pQuery->pRoot)->pCqOptions) {
      return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
    }
    TSWAP(pQuery->pPrepareRoot, pQuery->pRoot);
    return TSDB_CODE_SUCCESS;
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = translate(pCxt, pQuery, pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = calculateConstant(pCxt, pQuery, NULL);
  }
  return code;
}

static int32_t parseSqlIntoAst(SParseContext* pCxt, SQuery** pQuery) {
  int32_t code = parse(pCxt, pQuery);
  if (code == TSDB_CODE_SUCCESS && pCxt->pCqContext != NULL &&
      pCxt->pCqContext->mode == CQ_QUERY_EXECUTE && pCxt->pCqContext->pDefinition != NULL) {
    code = cqBindQuerySources(pCxt, (*pQuery)->pRoot, pCxt->pCqContext->parentBindingId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = analyseSemantic(pCxt, *pQuery, NULL);
  }
  return code;
}

static int32_t parseSqlSyntax(SParseContext* pCxt, SQuery** pQuery, SParseMetaCache* pMetaCache) {
  int32_t code = parse(pCxt, pQuery);
  if (TSDB_CODE_SUCCESS == code) {
    code = collectMetaKey(pCxt, *pQuery, pMetaCache);
  }
  return code;
}

static uint8_t inferTimestampPrecision(int64_t tsVal) {
  // Preserve the timestamp precision convention used by statement bindings.
  int64_t absVal = (tsVal >= 0) ? tsVal : (tsVal > INT64_MIN ? -tsVal : INT64_MAX);
  if (absVal < 10000000000000LL) {
    return TSDB_TIME_PRECISION_MILLI;
  }
  if (absVal < 10000000000000000LL) {
    return TSDB_TIME_PRECISION_MICRO;
  }
  return TSDB_TIME_PRECISION_NANO;
}

static int32_t setValueByBindParam(SValueNode* pVal, TAOS_MULTI_BIND* pParam, void *charsetCxt) {
  if (!pParam || IS_NULL_TYPE(pParam->buffer_type)) {
    return TSDB_CODE_APP_ERROR;
  }
  if (IS_VAR_DATA_TYPE(pVal->node.resType.type)) {
    taosMemoryFreeClear(pVal->datum.p);
  }

  if (pParam->is_null && 1 == *(pParam->is_null)) {
    pVal->node.resType.type = TSDB_DATA_TYPE_NULL;
    pVal->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_NULL].bytes;
    return TSDB_CODE_SUCCESS;
  }

  int32_t inputSize = (NULL != pParam->length ? *(pParam->length) : tDataTypes[pParam->buffer_type].bytes);
  pVal->node.resType.type = pParam->buffer_type;
  pVal->node.resType.bytes = inputSize;

  switch (pParam->buffer_type) {
    case TSDB_DATA_TYPE_VARBINARY:
      pVal->datum.p = taosMemoryCalloc(1, pVal->node.resType.bytes + VARSTR_HEADER_SIZE + 1);
      if (NULL == pVal->datum.p) {
        return terrno;
      }
      varDataSetLen(pVal->datum.p, pVal->node.resType.bytes);
      memcpy(varDataVal(pVal->datum.p), pParam->buffer, pVal->node.resType.bytes);
      pVal->node.resType.bytes += VARSTR_HEADER_SIZE;
      break;
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_GEOMETRY:
      pVal->datum.p = taosMemoryCalloc(1, pVal->node.resType.bytes + VARSTR_HEADER_SIZE + 1);
      if (NULL == pVal->datum.p) {
        return terrno;
      }
      varDataSetLen(pVal->datum.p, pVal->node.resType.bytes);
      TAOS_STRNCPY(varDataVal(pVal->datum.p), (const char*)pParam->buffer, pVal->node.resType.bytes);
      pVal->node.resType.bytes += VARSTR_HEADER_SIZE;
      break;
    case TSDB_DATA_TYPE_NCHAR: {
      pVal->node.resType.bytes *= TSDB_NCHAR_SIZE;
      pVal->datum.p = taosMemoryCalloc(1, pVal->node.resType.bytes + VARSTR_HEADER_SIZE + 1);
      if (NULL == pVal->datum.p) {
        return terrno;
      }

      int32_t output = 0;
      if (!taosMbsToUcs4(pParam->buffer, inputSize, (TdUcs4*)varDataVal(pVal->datum.p), pVal->node.resType.bytes,
                         &output, charsetCxt)) {
        return terrno;
      }
      varDataSetLen(pVal->datum.p, output);
      pVal->node.resType.bytes = output + VARSTR_HEADER_SIZE;
      break;
    }
    case TSDB_DATA_TYPE_TIMESTAMP: {
      int64_t tsVal = *(int64_t*)pParam->buffer;
      pVal->node.resType.precision = inferTimestampPrecision(tsVal);
      pVal->datum.i = tsVal;
      *(int64_t*)&pVal->typeData = tsVal;
      break;
    }
    default: {
      int32_t code = nodesSetValueNodeValue(pVal, pParam->buffer);
      if (code) {
        return code;
      }
      break;
    }
  }
  pVal->translate = true;
  return TSDB_CODE_SUCCESS;
}

static uint8_t getDecimalBindScale(const char* value, int32_t len, uint8_t maxScale) {
  int32_t fractionDigits = 0;
  int32_t trailingZeros = 0;
  int32_t exponentSign = 1;
  int32_t exponentPos = len;
  int64_t exponent = 0;
  bool    afterPoint = false;

  for (int32_t i = 0; i < len; ++i) {
    if (value[i] == 'e' || value[i] == 'E') {
      exponentPos = i + 1;
      break;
    }
    if (value[i] == '.') {
      afterPoint = true;
    } else if (isdigit((unsigned char)value[i])) {
      if (afterPoint) {
        ++fractionDigits;
      }
      trailingZeros = value[i] == '0' ? trailingZeros + 1 : 0;
    }
  }

  if (exponentPos < len && (value[exponentPos] == '+' || value[exponentPos] == '-')) {
    exponentSign = value[exponentPos] == '-' ? -1 : 1;
    ++exponentPos;
  }
  // Account for significand zeros even when a negative exponent shifts them
  // into the fractional part. The bound still keeps exponent parsing safe.
  int64_t exponentLimit = (int64_t)TMAX(fractionDigits, trailingZeros) + maxScale;
  for (int32_t i = exponentPos; i < len && isdigit((unsigned char)value[i]); ++i) {
    exponent = TMIN(exponent * 10 + value[i] - '0', exponentLimit);
  }

  int64_t scale = (int64_t)fractionDigits - trailingZeros - exponentSign * exponent;
  return (uint8_t)TMAX(0, TMIN(scale, maxScale));
}

static EDealRes rewriteQueryExprAliasImpl(SNode* pNode, void* pContext) {
  if (nodesIsExprNode(pNode) && QUERY_NODE_COLUMN != nodeType(pNode)) {
    snprintf(((SExprNode*)pNode)->aliasName, TSDB_COL_NAME_LEN, "#%d", *(int32_t*)pContext);
    ++(*(int32_t*)pContext);
  }
  return DEAL_RES_CONTINUE;
}

static void rewriteQueryExprAlias(SNode* pRoot, int32_t* pNo) {
  switch (nodeType(pRoot)) {
    case QUERY_NODE_SELECT_STMT:
      nodesWalkSelectStmt((SSelectStmt*)pRoot, SQL_CLAUSE_FROM, rewriteQueryExprAliasImpl, pNo);
      break;
    case QUERY_NODE_SET_OPERATOR: {
      SSetOperator* pSetOper = (SSetOperator*)pRoot;
      for (int32_t i = 0; i < setOperatorChildCount(pSetOper); ++i)
        rewriteQueryExprAlias(setOperatorChildAt(pSetOper, i), pNo);
      break;
    }
    default:
      break;
  }
}

static void rewriteExprAlias(SNode* pRoot) {
  int32_t no = 1;
  rewriteQueryExprAlias(pRoot, &no);
}

int32_t qParseSql(SParseContext* pCxt, SQuery** pQuery) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (qIsInsertValuesSql(pCxt->pSql, pCxt->sqlLen)) {
    code = parseInsertSql(pCxt, pQuery, NULL, NULL);
  } else {
    code = parseSqlIntoAst(pCxt, pQuery);
  }
  terrno = code;
  return code;
}

/*
 * A column-range sample is requested only when parallel execution is enabled and the statement
 * groups or partitions by exactly one plain ordinary column of one native table, or orders by
 * one plain ascending ordinary column. The sampled domain then decides, at plan time, between
 * the value-range and the hash output routing, and gives a multi-task sort one shared domain.
 */
static bool paraHintEnablesParallel(const SSelectStmt* pSelect) {
  if (NULL == pSelect->pHint) {
    return false;
  }
  SNode* pNode = NULL;
  FOREACH(pNode, pSelect->pHint) {
    if (NULL == pNode || QUERY_NODE_HINT != nodeType(pNode)) {
      continue;
    }
    const SHintNode* pHint = (const SHintNode*)pNode;
    if (HINT_PARA_CONTROL == pHint->option && NULL != pHint->value) {
      const SParaControlHint* pControl = (const SParaControlHint*)pHint->value;
      if (pControl->enabled) {
        return true;
      }
    }
  }
  return false;
}

static const SColumnNode* paraSingleGroupKey(const SSelectStmt* pSelect) {
  if (NULL != pSelect->pWindow || NULL != pSelect->pWindowList) {
    return NULL;
  }
  if (NULL != pSelect->pGroupByList) {
    if (1 != LIST_LENGTH(pSelect->pGroupByList)) {
      return NULL;
    }
    SNode* pSetNode = nodesListGetNode(pSelect->pGroupByList, 0);
    if (NULL == pSetNode || QUERY_NODE_GROUPING_SET != nodeType(pSetNode)) {
      return NULL;
    }
    const SGroupingSetNode* pSet = (const SGroupingSetNode*)pSetNode;
    if (GP_TYPE_NORMAL != pSet->groupingSetType || NULL == pSet->pParameterList ||
        1 != LIST_LENGTH(pSet->pParameterList)) {
      return NULL;
    }
    SNode* pExpr = nodesListGetNode(pSet->pParameterList, 0);
    return (NULL != pExpr && QUERY_NODE_COLUMN == nodeType(pExpr)) ? (const SColumnNode*)pExpr : NULL;
  }
  if (NULL != pSelect->pPartitionByList) {
    if (1 != LIST_LENGTH(pSelect->pPartitionByList)) {
      return NULL;
    }
    SNode* pExpr = nodesListGetNode(pSelect->pPartitionByList, 0);
    return (NULL != pExpr && QUERY_NODE_COLUMN == nodeType(pExpr)) ? (const SColumnNode*)pExpr : NULL;
  }
  return NULL;
}

/* A plain ascending single-column ORDER BY of an ungrouped, unwindowed SELECT. */
static const SColumnNode* paraSingleOrderKey(const SSelectStmt* pSelect) {
  if (NULL != pSelect->pWindow || NULL != pSelect->pWindowList || NULL != pSelect->pGroupByList ||
      NULL != pSelect->pPartitionByList || NULL != pSelect->pLimit || NULL != pSelect->pSlimit) {
    return NULL;
  }
  if (NULL == pSelect->pOrderByList || 1 != LIST_LENGTH(pSelect->pOrderByList)) {
    return NULL;
  }
  SNode* pNode = nodesListGetNode(pSelect->pOrderByList, 0);
  if (NULL == pNode || QUERY_NODE_ORDER_BY_EXPR != nodeType(pNode)) {
    return NULL;
  }
  const SOrderByExprNode* pOrder = (const SOrderByExprNode*)pNode;
  if (ORDER_ASC != pOrder->order || NULL == pOrder->pExpr ||
      QUERY_NODE_COLUMN != nodeType(pOrder->pExpr)) {
    return NULL;
  }
  const SColumnNode* pKey = (const SColumnNode*)pOrder->pExpr;
  if (COLUMN_TYPE_TAG == pKey->colType || '\0' == pKey->colName[0]) {
    return NULL;
  }
  return pKey;
}

/*
 * Find the plain single-column group/partition key (or ascending ORDER BY key) of this SELECT,
 * or of a derived table it reads from. A subquery wrapper (projection/scalar layer) hides the
 * grouping table from the outer SELECT, but the flattened plan still groups that same
 * base-table column; requesting its range lets a multi-vgroup scan use value-range sharding
 * for the inner aggregate. The sort key request gives a multi-task scan one shared domain for
 * value-range sort bounds.
 */
static bool paraFindColumnRangeTarget(const SSelectStmt* pSelect, const SColumnNode** ppKey,
                                      const SRealTableNode** ppTable, bool* pSortKey) {
  if (NULL == pSelect || NULL != pSelect->pSubQueries) {
    return false;
  }
  const SColumnNode* pKey = paraSingleGroupKey(pSelect);
  if (NULL != pKey && COLUMN_TYPE_TAG != pKey->colType && '\0' != pKey->colName[0] &&
      NULL != pSelect->pFromTable && QUERY_NODE_REAL_TABLE == nodeType(pSelect->pFromTable)) {
    *ppKey = pKey;
    *ppTable = (const SRealTableNode*)pSelect->pFromTable;
    *pSortKey = false;
    return true;
  }
  const SColumnNode* pOrderKey = paraSingleOrderKey(pSelect);
  if (NULL != pOrderKey && NULL != pSelect->pFromTable &&
      QUERY_NODE_REAL_TABLE == nodeType(pSelect->pFromTable)) {
    *ppKey = pOrderKey;
    *ppTable = (const SRealTableNode*)pSelect->pFromTable;
    *pSortKey = true;
    return true;
  }
  if (NULL != pSelect->pFromTable && QUERY_NODE_TEMP_TABLE == nodeType(pSelect->pFromTable)) {
    const STempTableNode* pTemp = (const STempTableNode*)pSelect->pFromTable;
    if (NULL != pTemp->pSubquery && QUERY_NODE_SELECT_STMT == nodeType(pTemp->pSubquery)) {
      return paraFindColumnRangeTarget((const SSelectStmt*)pTemp->pSubquery, ppKey, ppTable, pSortKey);
    }
  }
  return false;
}

/* Locate the first real table in a FROM tree and report whether the statement joins sources. */
static bool paraFindJoinTable(const SNode* pFrom, const SRealTableNode** ppTable, bool* pHasJoin) {
  if (NULL == pFrom) {
    return false;
  }
  if (QUERY_NODE_REAL_TABLE == nodeType((SNode*)pFrom)) {
    if (NULL == *ppTable) {
      *ppTable = (const SRealTableNode*)pFrom;
    }
    return true;
  }
  if (QUERY_NODE_TEMP_TABLE == nodeType((SNode*)pFrom)) {
    const STempTableNode* pTemp = (const STempTableNode*)pFrom;
    if (NULL != pTemp->pSubquery && QUERY_NODE_SELECT_STMT == nodeType(pTemp->pSubquery)) {
      return paraFindJoinTable(((const SSelectStmt*)pTemp->pSubquery)->pFromTable, ppTable, pHasJoin);
    }
    return false;
  }
  if (QUERY_NODE_JOIN_TABLE == nodeType((SNode*)pFrom)) {
    const SJoinTableNode* pJoin = (const SJoinTableNode*)pFrom;
    *pHasJoin = true;
    bool left = paraFindJoinTable(pJoin->pLeft, ppTable, pHasJoin);
    bool right = paraFindJoinTable(pJoin->pRight, ppTable, pHasJoin);
    return left || right;
  }
  return false;
}

static int32_t addColumnRangeReq(SParseContext* pCxt, SQuery* pQuery, struct SCatalogReq* pCatalogReq) {
  if (NULL == pQuery || NULL == pCatalogReq || NULL == pQuery->pRoot ||
      QUERY_NODE_SELECT_STMT != nodeType(pQuery->pRoot)) {
    return TSDB_CODE_SUCCESS;
  }
  SSelectStmt* pSelect = (SSelectStmt*)pQuery->pRoot;
  if (NULL != pSelect->pSubQueries || (!tsQueryParaAutoEnable && !paraHintEnablesParallel(pSelect))) {
    return TSDB_CODE_SUCCESS;
  }
  const SColumnNode* pKey = NULL;
  const SRealTableNode* pRealTable = NULL;
  const char*        rangeCol = NULL;
  bool               sortKeyTarget = false;
  bool               timeRangeTarget = false;
  if (paraFindColumnRangeTarget(pSelect, &pKey, &pRealTable, &sortKeyTarget)) {
    rangeCol = pKey->colName;
  } else if (NULL != pSelect->pWindow && NULL != pSelect->pFromTable) {
    /*
     * A super-table merge join rewrites its scan producer into aligned time windows. Request
     * the primary timestamp domain so the planner can place the interior windows on the data
     * instead of splitting the unbounded scan range evenly. Tables whose timestamp column is
     * not named ts simply return no sample and leave the duration-anchored fallback.
     */
    bool hasJoin = false;
    if (!paraFindJoinTable(pSelect->pFromTable, &pRealTable, &hasJoin) || !hasJoin ||
        NULL == pRealTable) {
      return TSDB_CODE_SUCCESS;
    }
    rangeCol = "ts";
    timeRangeTarget = true;
  } else {
    return TSDB_CODE_SUCCESS;
  }
  const STableNode* pTable = &pRealTable->table;
  if (NULL != pRealTable->pMeta &&
      (pRealTable->pMeta->virtualStb ||
       TSDB_VIRTUAL_NORMAL_TABLE == pRealTable->pMeta->tableType ||
       TSDB_VIRTUAL_CHILD_TABLE == pRealTable->pMeta->tableType)) {
    return TSDB_CODE_SUCCESS;
  }
  const char*       db = pTable->dbName[0] != '\0' ? pTable->dbName : pCxt->db;
  if (NULL == db || '\0' == db[0] || '\0' == pTable->tableName[0]) {
    return TSDB_CODE_SUCCESS;
  }

  if (NULL == pCatalogReq->pTableRanges) {
    pCatalogReq->pTableRanges = taosArrayInit(1, sizeof(STableRangeReq));
    if (NULL == pCatalogReq->pTableRanges) {
      return terrno;
    }
  }

  STableRangeReq req = {0};
  toName(pCxt->acctId, db, pTable->tableName, &req.name);
  tstrncpy(req.colName, rangeCol, sizeof(req.colName));
  req.flags = TABLE_COLUMN_RANGE_FLAG_DISTINCT |
              (sortKeyTarget ? TABLE_COLUMN_RANGE_FLAG_SORT_KEY : 0) |
              (timeRangeTarget ? TABLE_COLUMN_RANGE_FLAG_TIME_RANGE : 0);
  if (NULL == taosArrayPush(pCatalogReq->pTableRanges, &req)) {
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t parseQuerySyntax(SParseContext* pCxt, SQuery** pQuery, struct SCatalogReq* pCatalogReq) {
  SParseMetaCache metaCache = {0};
  int32_t         code = parseSqlSyntax(pCxt, pQuery, &metaCache);
  if (code == TSDB_CODE_SUCCESS && pCxt->pCqContext != NULL &&
      pCxt->pCqContext->mode == CQ_QUERY_EXECUTE && pCxt->pCqContext->pDefinition != NULL) {
    code = cqBindQuerySources(pCxt, (*pQuery)->pRoot, pCxt->pCqContext->parentBindingId);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = buildCatalogReq(&metaCache, pCatalogReq);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = addColumnRangeReq(pCxt, *pQuery, pCatalogReq);
  }
  destoryParseMetaCache(&metaCache, true);
  return code;
}

static int32_t parseCreateTbFromFileSyntax(SParseContext* pCxt, SQuery** pQuery, struct SCatalogReq* pCatalogReq) {
  if (NULL == *pQuery) return parseQuerySyntax(pCxt, pQuery, pCatalogReq);

  return continueCreateTbFromFile(pCxt, pQuery);
}

int32_t qParseSqlSyntax(SParseContext* pCxt, SQuery** pQuery, struct SCatalogReq* pCatalogReq) {
  int32_t code = nodesAcquireAllocator(pCxt->allocatorId);
  if (TSDB_CODE_SUCCESS == code) {
    if (qIsInsertValuesSql(pCxt->pSql, pCxt->sqlLen)) {
      code = parseInsertSql(pCxt, pQuery, pCatalogReq, NULL);
    } else if (qIsCreateTbFromFileSql(pCxt->pSql, pCxt->sqlLen)) {
      code = parseCreateTbFromFileSyntax(pCxt, pQuery, pCatalogReq);
    } else {
      code = parseQuerySyntax(pCxt, pQuery, pCatalogReq);
    }
  }
  (void)nodesReleaseAllocator(pCxt->allocatorId);
  terrno = code;
  return code;
}

int32_t qAnalyseSqlSemantic(SParseContext* pCxt, const struct SCatalogReq* pCatalogReq,
                            struct SMetaData* pMetaData, SQuery* pQuery) {
  SParseMetaCache metaCache = {0};
  int32_t         code = nodesAcquireAllocator(pCxt->allocatorId);
  if (TSDB_CODE_SUCCESS == code && pCatalogReq) {
    code = putMetaDataToCache(pCatalogReq, pMetaData, &metaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = analyseSemantic(pCxt, pQuery, &metaCache);
  }
  (void)nodesReleaseAllocator(pCxt->allocatorId);
  destoryParseMetaCache(&metaCache, false);
  terrno = code;
  return code;
}

int32_t qContinueParseSql(SParseContext* pCxt, struct SCatalogReq* pCatalogReq, const struct SMetaData* pMetaData,
                          SQuery* pQuery) {
  return parseInsertSql(pCxt, &pQuery, pCatalogReq, pMetaData);
}

int32_t qContinueParsePostQuery(SParseContext* pCxt, SQuery* pQuery, SSDataBlock* pBlock) {
  int32_t code = TSDB_CODE_SUCCESS;
  switch (nodeType(pQuery->pRoot)) {
    default:
      break;
  }

  return code;
}

static void destoryTablesReq(void* p) {
  STablesReq* pRes = (STablesReq*)p;
  taosArrayDestroy(pRes->pTables);
}

void destoryCatalogReq(SCatalogReq* pCatalogReq) {
  if (NULL == pCatalogReq) {
    return;
  }
  taosArrayDestroy(pCatalogReq->pDbVgroup);
  taosArrayDestroy(pCatalogReq->pDbCfg);
  taosArrayDestroy(pCatalogReq->pDbInfo);
  if (pCatalogReq->cloned) {
    taosArrayDestroy(pCatalogReq->pTableMeta);
    taosArrayDestroy(pCatalogReq->pTableHash);
#ifdef TD_ENTERPRISE
    taosArrayDestroy(pCatalogReq->pView);
#endif
    taosArrayDestroy(pCatalogReq->pTableTSMAs);
    taosArrayDestroy(pCatalogReq->pTSMAs);
    taosArrayDestroy(pCatalogReq->pTableName);
  } else {
    taosArrayDestroyEx(pCatalogReq->pTableMeta, destoryTablesReq);
    taosArrayDestroyEx(pCatalogReq->pTableHash, destoryTablesReq);
#ifdef TD_ENTERPRISE
    taosArrayDestroyEx(pCatalogReq->pView, destoryTablesReq);
#endif
    taosArrayDestroyEx(pCatalogReq->pTableTSMAs, destoryTablesReq);
    taosArrayDestroyEx(pCatalogReq->pTSMAs, destoryTablesReq);
    taosArrayDestroyEx(pCatalogReq->pTableName, destoryTablesReq);
  }
  taosArrayDestroy(pCatalogReq->pUdf);
  taosArrayDestroy(pCatalogReq->pIndex);
  taosArrayDestroy(pCatalogReq->pUser);
  taosArrayDestroy(pCatalogReq->pTableIndex);
  taosArrayDestroy(pCatalogReq->pTableCfg);
  taosArrayDestroy(pCatalogReq->pTableTag);
  taosArrayDestroy(pCatalogReq->pVStbRefDbs);
  taosArrayDestroy(pCatalogReq->pExtSourceCheck);
  taosArrayDestroy(pCatalogReq->pExtTableMeta);
  taosArrayDestroy(pCatalogReq->pTableRanges);
}

void tfreeSParseQueryRes(void* p) {
  if (NULL == p) {
    return;
  }

  SParseQueryRes* pRes = p;
  destoryCatalogReq(pRes->pCatalogReq);
  taosMemoryFree(pRes->pCatalogReq);
  catalogFreeMetaData(&pRes->meta);
}

void qDestroyParseContext(SParseContext* pCxt) {
  if (NULL == pCxt) {
    return;
  }

  taosArrayDestroyEx(pCxt->pSubMetaList, tfreeSParseQueryRes);
  taosArrayDestroy(pCxt->pTableMetaPos);
  taosArrayDestroy(pCxt->pTableVgroupPos);
  taosMemoryFree(pCxt);
}

void qDestroyQuery(SQuery* pQueryNode) { nodesDestroyNode((SNode*)pQueryNode); }

int32_t qExtractResultSchema(const SNode* pRoot, int32_t* numOfCols, SSchema** pSchema) {
  return extractResultSchema(pRoot, numOfCols, pSchema, NULL);
}

int32_t qSetSTableIdForRsma(SNode* pStmt, int64_t uid) {
  if (QUERY_NODE_SELECT_STMT == nodeType(pStmt)) {
    SNode* pTable = ((SSelectStmt*)pStmt)->pFromTable;
    if (QUERY_NODE_REAL_TABLE == nodeType(pTable)) {
      ((SRealTableNode*)pTable)->pMeta->uid = uid;
      ((SRealTableNode*)pTable)->pMeta->suid = uid;
      return TSDB_CODE_SUCCESS;
    }
  }
  return TSDB_CODE_FAILED;
}

int32_t qInitKeywordsTable() { return taosInitKeywordsTable(); }

void qCleanupKeywordsTable() { taosCleanupKeywordsTable(); }

int32_t qStmtBindParams(SQuery* pQuery, TAOS_MULTI_BIND* pParams, int32_t colIdx, void *charsetCxt) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (colIdx < 0) {
    int32_t size = taosArrayGetSize(pQuery->pPlaceholderValues);
    for (int32_t i = 0; i < size; ++i) {
      code = setValueByBindParam((SValueNode*)taosArrayGetP(pQuery->pPlaceholderValues, i), pParams + i, charsetCxt);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
  } else {
    code = setValueByBindParam((SValueNode*)taosArrayGetP(pQuery->pPlaceholderValues, colIdx), pParams, charsetCxt);
  }

  if (TSDB_CODE_SUCCESS == code && (colIdx < 0 || colIdx + 1 == pQuery->placeholderNum)) {
    nodesDestroyNode(pQuery->pRoot);
    pQuery->pRoot = NULL;
    code = nodesCloneNode(pQuery->pPrepareRoot, &pQuery->pRoot);
  }
  if (TSDB_CODE_SUCCESS == code) {
    rewriteExprAlias(pQuery->pRoot);
  }
  return code;
}

static int32_t setValueByBindParam2(SValueNode* pVal, TAOS_STMT2_BIND* pParam, void* charsetCxt) {
  if (!pParam || IS_NULL_TYPE(pParam->buffer_type)) {
    return TSDB_CODE_APP_ERROR;
  }
  if (IS_VAR_DATA_TYPE(pVal->node.resType.type) || pVal->node.resType.type == TSDB_DATA_TYPE_DECIMAL) {
    taosMemoryFreeClear(pVal->datum.p);
  }

  if (pParam->is_null && 1 == *(pParam->is_null)) {
    pVal->node.resType.type = TSDB_DATA_TYPE_NULL;
    pVal->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_NULL].bytes;
    return TSDB_CODE_SUCCESS;
  }

  int32_t inputSize = (NULL != pParam->length ? *(pParam->length) : tDataTypes[pParam->buffer_type].bytes);
  pVal->node.resType.type = pParam->buffer_type;
  pVal->node.resType.bytes = inputSize;

  switch (pParam->buffer_type) {
    case TSDB_DATA_TYPE_VARBINARY:
      pVal->datum.p = taosMemoryCalloc(1, pVal->node.resType.bytes + VARSTR_HEADER_SIZE + 1);
      if (NULL == pVal->datum.p) {
        return terrno;
      }
      varDataSetLen(pVal->datum.p, pVal->node.resType.bytes);
      memcpy(varDataVal(pVal->datum.p), pParam->buffer, pVal->node.resType.bytes);
      pVal->node.resType.bytes += VARSTR_HEADER_SIZE;
      break;
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_GEOMETRY:
      pVal->datum.p = taosMemoryCalloc(1, pVal->node.resType.bytes + VARSTR_HEADER_SIZE + 1);
      if (NULL == pVal->datum.p) {
        return terrno;
      }
      varDataSetLen(pVal->datum.p, pVal->node.resType.bytes);
      TAOS_STRNCPY(varDataVal(pVal->datum.p), (const char*)pParam->buffer, pVal->node.resType.bytes);
      pVal->node.resType.bytes += VARSTR_HEADER_SIZE;
      if (IS_DURATION_VAL(pVal->flag)) {
        taosMemoryFreeClear(pVal->literal);
        taosMemoryFreeClear(pVal->datum.p);
        pVal->literal = taosStrndup((const char*)pParam->buffer, pVal->node.resType.bytes - VARSTR_HEADER_SIZE);
        if (!pVal->literal) {
          return terrno;
        }
        int64_t duration = 0;
        char    unit = 0;
        if (parseNatualDuration(pVal->literal, strlen(pVal->literal), &duration, &unit,
                                pVal->node.resType.precision, true) != TSDB_CODE_SUCCESS) {
          return TSDB_CODE_PAR_WRONG_VALUE_TYPE;
        }
        pVal->datum.i = duration;
        pVal->unit = unit;
        *(int64_t*)&pVal->typeData = duration;
        pVal->node.resType.type = TSDB_DATA_TYPE_BIGINT;
        pVal->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
      }
      break;
    case TSDB_DATA_TYPE_NCHAR: {
      pVal->node.resType.bytes *= TSDB_NCHAR_SIZE;
      pVal->datum.p = taosMemoryCalloc(1, pVal->node.resType.bytes + VARSTR_HEADER_SIZE + 1);
      if (NULL == pVal->datum.p) {
        return terrno;
      }

      int32_t output = 0;
      if (!taosMbsToUcs4(pParam->buffer, inputSize, (TdUcs4*)varDataVal(pVal->datum.p), pVal->node.resType.bytes,
                         &output, charsetCxt)) {
        return terrno;
      }
      varDataSetLen(pVal->datum.p, output);
      pVal->node.resType.bytes = output + VARSTR_HEADER_SIZE;
      break;
    }
    case TSDB_DATA_TYPE_DECIMAL64: {
      int32_t   strLen = pParam->length ? *(pParam->length) : 0;
      uint8_t   precision = TSDB_DECIMAL64_MAX_PRECISION;
      uint8_t   scale = getDecimalBindScale((const char*)pParam->buffer, strLen, precision);
      Decimal64 dec = {0};
      int32_t   code = decimal64FromStr((const char*)pParam->buffer, strLen, precision, scale, &dec);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      int64_t value = DECIMAL64_GET_VALUE(&dec);
      pVal->datum.i = value;
      pVal->typeData = value;
      pVal->node.resType.bytes = sizeof(int64_t);
      pVal->node.resType.precision = precision;
      pVal->node.resType.scale = scale;
      break;
    }
    case TSDB_DATA_TYPE_DECIMAL: {
      // Conversion can fail after rebinding a scalar whose union held no pointer.
      pVal->datum.p = NULL;
      pVal->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_DECIMAL].bytes;
      int32_t    strLen = pParam->length ? *(pParam->length) : 0;
      uint8_t    precision = TSDB_DECIMAL128_MAX_PRECISION;
      uint8_t    scale = getDecimalBindScale((const char*)pParam->buffer, strLen, precision);
      Decimal128 dec = {0};
      int32_t    code = decimal128FromStr((const char*)pParam->buffer, strLen, precision, scale, &dec);
      if (code != TSDB_CODE_SUCCESS) {
        return code;
      }
      pVal->datum.p = taosMemoryMalloc(pVal->node.resType.bytes);
      if (NULL == pVal->datum.p) {
        return terrno;
      }
      memcpy(pVal->datum.p, &dec, sizeof(Decimal128));
      pVal->node.resType.precision = precision;
      pVal->node.resType.scale = scale;
      break;
    }
    case TSDB_DATA_TYPE_BLOB:
    case TSDB_DATA_TYPE_MEDIUMBLOB:
      return TSDB_CODE_BLOB_NOT_SUPPORT;  // BLOB data type is not supported in stmt2
    case TSDB_DATA_TYPE_TIMESTAMP: {
      // Auto-detect source precision from the magnitude of the int64 value.
      //
      int64_t tsVal = *(int64_t*)pParam->buffer;
      pVal->node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
      pVal->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_TIMESTAMP].bytes;
      pVal->node.resType.precision = inferTimestampPrecision(tsVal);
      pVal->datum.i = tsVal;
      *(int64_t*)&pVal->typeData = tsVal;
      break;
    }
    default: {
      int32_t code = nodesSetValueNodeValue(pVal, pParam->buffer);
      if (code) {
        return code;
      }
      break;
    }
  }
  pVal->translate = true;
  return TSDB_CODE_SUCCESS;
}

int32_t qStmtRefreshQuery2(SQuery* pQuery) {
  nodesDestroyNode(pQuery->pRoot);
  pQuery->pRoot = NULL;
  int32_t code = nodesCloneNode(pQuery->pPrepareRoot, &pQuery->pRoot);
  if (code == TSDB_CODE_SUCCESS) rewriteExprAlias(pQuery->pRoot);
  return code;
}

int32_t qStmtBindParams2(SQuery* pQuery, TAOS_STMT2_BIND* pParams, int32_t colIdx, void* charsetCxt) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (colIdx < 0) {
    int32_t size = taosArrayGetSize(pQuery->pPlaceholderValues);
    for (int32_t i = 0; i < size; ++i) {
      code = setValueByBindParam2((SValueNode*)taosArrayGetP(pQuery->pPlaceholderValues, i), pParams + i, charsetCxt);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
  } else {
    code = setValueByBindParam2((SValueNode*)taosArrayGetP(pQuery->pPlaceholderValues, colIdx), pParams, charsetCxt);
  }

  // The caller refreshes the executable tree once the complete batch is bound.
  return code;
}

int32_t qStmtParseQuerySql(SParseContext* pCxt, SQuery* pQuery, SMetaData* pMetaData) {
  SParseMetaCache metaCache = {0};
  int32_t         code = TSDB_CODE_SUCCESS;

  // If metaData is provided, we need to collect metadata keys first to build SCatalogReq
  // Then put the metaData into cache
  if (pMetaData) {
    SCatalogReq catalogReq = {0};
    // After collectMetaKey/buildCatalogReq, metaCache contains "request/reserved" hashes.
    // We must clear them before putMetaDataToCache, otherwise the hash ends up mixed
    // (db-keyed request entries + tb-keyed metadata entries) and destoryParseMetaCache(false)
    // will not release nested request hashes (leading to LeakSanitizer reports).
    bool metaCacheIsRequest = true;
    // Collect metadata requirements from query
    code = collectMetaKey(pCxt, pQuery, &metaCache);
    if (TSDB_CODE_SUCCESS == code) {
      // Build catalog request from collected metadata requirements
      code = buildCatalogReq(&metaCache, &catalogReq);
    }
    if (TSDB_CODE_SUCCESS == code) {
      // Switch metaCache from request-mode to metadata-mode.
      destoryParseMetaCache(&metaCache, true);
      (void)memset(&metaCache, 0, sizeof(metaCache));
      metaCacheIsRequest = false;

      // Put metadata to cache using the catalogReq to match data
      code = putMetaDataToCache(&catalogReq, pMetaData, &metaCache);
    }
    // Clean up catalog request
    destoryCatalogReq(&catalogReq);
    if (TSDB_CODE_SUCCESS != code) {
      destoryParseMetaCache(&metaCache, metaCacheIsRequest);
      return code;
    }
  }

  code = translate(pCxt, pQuery, &metaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = calculateConstant(pCxt, pQuery, NULL);
  }
  destoryParseMetaCache(&metaCache, false);
  return code;
}

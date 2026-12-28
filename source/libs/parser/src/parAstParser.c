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

#include "cmdnodes.h"
#include "functionMgt.h"
#include "os.h"
#include "parAst.h"
#include "parInt.h"
#include "parToken.h"
#include "systable.h"
#include "tglobal.h"
#include "tmsg.h"

typedef void* (*FMalloc)(size_t);
typedef void (*FFree)(void*);

extern SConfig* tsCfg;

extern void* ParseAlloc(FMalloc);
extern void  Parse(void*, int, SToken, void*);
extern void  ParseFree(void*, FFree);
extern void  ParseTrace(FILE*, char*);

static bool containsWordIgnoreCase(const char* s, const char* word) {
  if (s == NULL || word == NULL || word[0] == '\0') {
    return false;
  }
  size_t wordLen = strlen(word);
  for (const char* p = s; *p != '\0'; ++p) {
    if (strncasecmp(p, word, wordLen) == 0) {
      /* verify word boundary (not part of a longer identifier) */
      const char* after = p + wordLen;
      bool boundary = (*after == '\0' || !(*after == '_' ||
                       (*after >= '0' && *after <= '9') ||
                       (*after >= 'A' && *after <= 'Z') ||
                       (*after >= 'a' && *after <= 'z')));
      if (boundary) {
        return true;
      }
    }
  }
  return false;
}

/* Returns true when the SQL is a CREATE EXTERNAL SOURCE statement
 * (any incomplete or missing-field variant). */
static bool isCreateExtSourceStatement(const char* sql) {
  if (sql == NULL) {
    return false;
  }
  return containsWordIgnoreCase(sql, "create") &&
         containsWordIgnoreCase(sql, "external") &&
         containsWordIgnoreCase(sql, "source");
}

int32_t buildQueryAfterParse(SQuery** pQuery, SNode* pRootNode, int16_t placeholderNo, SArray** pPlaceholderValues) {
  *pQuery = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_QUERY, (SNode**)pQuery);
  if (NULL == *pQuery) {
    return code;
  }
  (*pQuery)->pRoot = pRootNode;
  (*pQuery)->placeholderNum = placeholderNo;
  TSWAP((*pQuery)->pPlaceholderValues, *pPlaceholderValues);
  (*pQuery)->execStage = QUERY_EXEC_STAGE_ANALYSE;

  return TSDB_CODE_SUCCESS;
}

static void destroyParserStreamTimeInfo(SStreamCreateTimeInfo* pInfo) {
  if (pInfo == NULL) {
    return;
  }
  if (pInfo->timezone != NULL) {
    tzfree(pInfo->timezone);
  }
  taosArrayDestroy(pInfo->pNonConfigOptionSpans);
  taosMemoryFree(pInfo);
}

// Pre-scan the token stream for XOR. MySQL-style truthy boolean operands are
// only enabled for statements containing XOR; every other statement must follow
// the original strict predicate grammar so legacy syntax errors stay intact.
// pSql is NUL-terminated at pSql[sqlLen], as guaranteed by the parse() caller.
static bool sqlContainsXorToken(const char* pSql, size_t sqlLen) {
  size_t i = 0;
  while (i < sqlLen && '\0' != pSql[i]) {
    SToken   t0 = {0};
    uint32_t n = tGetToken((char*)&pSql[i], &t0.type, NULL);
    // Match the main parse loop: stop at the statement boundary so a later
    // statement containing XOR does not relax the grammar for this one.
    if (TK_NK_SEMI == t0.type) break;
    if (TK_XOR == t0.type) return true;
    // tGetToken returns 0 on an illegal token; advance one byte instead of
    // stalling on the same position.
    i += (0 == n) ? 1 : n;
  }
  return false;
}

int32_t parse(SParseContext* pParseCxt, SQuery** pQuery) {
  SAstCreateContext cxt;
  initAstCreateContext(pParseCxt, &cxt);
  cxt.hasXor = sqlContainsXorToken(cxt.pQueryCxt->pSql, pParseCxt->sqlLen);
  if (cxt.hasXor) {
    parserDebug("XOR-aware boolean grammar enabled");
  }
  void* pParser = ParseAlloc((FMalloc)taosMemMalloc);
  if (!pParser) return terrno;
  int32_t i = 0;
  bool afterSampleM4 = false;
  while (1) {
    SToken t0 = {0};
    if (cxt.pQueryCxt->pSql[i] == 0) {
      cxt.statementEnd = i;
      cxt.lookaheadPos = cxt.trailingTriviaPos >= 0 ? cxt.trailingTriviaPos : pParseCxt->sqlLen;
      Parse(pParser, 0, t0, &cxt);
      goto abort_parse;
    }
    if (!pParseCxt->hasDupQuoteChar) {
      char dupQuoteChar = 0;
      t0.n = tGetToken((char*)&cxt.pQueryCxt->pSql[i], &t0.type, &dupQuoteChar);
      if (dupQuoteChar) pParseCxt->hasDupQuoteChar = true;
    } else {
      t0.n = tGetToken((char*)&cxt.pQueryCxt->pSql[i], &t0.type, NULL);
    }
    t0.z = (char*)(cxt.pQueryCxt->pSql + i);
    i += t0.n;

    switch (t0.type) {
      case TK_NK_SPACE:
      case TK_NK_COMMENT: {
        if (cxt.trailingTriviaPos < 0) {
          cxt.trailingTriviaPos = i - (int32_t)t0.n;
        }
        break;
      }
      case TK_NK_SEMI: {
        cxt.statementEnd = i - t0.n;
        cxt.lookaheadPos = cxt.trailingTriviaPos >= 0 ? cxt.trailingTriviaPos : i - (int32_t)t0.n;
        Parse(pParser, 0, t0, &cxt);
        goto abort_parse;
      }
      case TK_NK_ILLEGAL: {
        snprintf(cxt.pQueryCxt->pMsg, cxt.pQueryCxt->msgLen, "unrecognized token: \"%s\"", t0.z);
        cxt.errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
        goto abort_parse;
      }
      case TK_NK_OCT: {
        snprintf(cxt.pQueryCxt->pMsg, cxt.pQueryCxt->msgLen, "unsupported token: \"%s\"", t0.z);
        cxt.errCode = TSDB_CODE_PAR_SYNTAX_ERROR;
        goto abort_parse;
      }
      default:
        // ParseTrace(stdout, "");
        cxt.lookaheadPos = i - (int32_t)t0.n;
        cxt.trailingTriviaPos = -1;
        // Keep SAMPLE_M4 usable as an identifier outside a function call.
        int token = afterSampleM4 && t0.type == TK_NK_LP
                        ? TK_SAMPLE_M4_LP : t0.type;
        afterSampleM4 = t0.type == TK_NK_ID && t0.n == 9 &&
                        strncasecmp(t0.z, "sample_m4", 9) == 0;
        Parse(pParser, token, t0, &cxt);
        if (TSDB_CODE_SUCCESS != cxt.errCode) {
          goto abort_parse;
        }
    }
  }

abort_parse:
  ParseFree(pParser, (FFree)taosAutoMemoryFree);
  /* PAR_INCOMPLETE_SQL means the grammar hit EOF while expecting more tokens.
   * For CREATE EXTERNAL SOURCE this means a missing mandatory field, which
   * semantically is a syntax error  -  map it to PAR_SYNTAX_ERROR so callers
   * see a consistent error code. */
  if (cxt.errCode == TSDB_CODE_PAR_INCOMPLETE_SQL && isCreateExtSourceStatement(cxt.pQueryCxt->pSql)) {
    SMsgBuf msgBuf = {.len = cxt.pQueryCxt->msgLen, .buf = cxt.pQueryCxt->pMsg};
    cxt.errCode = generateSyntaxErrMsgExt(&msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                          "Incomplete CREATE EXTERNAL SOURCE statement, missing mandatory fields");
  }
  if (TSDB_CODE_SUCCESS == cxt.errCode) {
    int32_t code = buildQueryAfterParse(pQuery, cxt.pRootNode, cxt.placeholderNo, &cxt.pPlaceholderValues);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    // FQ diagnostic: log pWindow state right after AST build
    if (*pQuery && (*pQuery)->pRoot && QUERY_NODE_SELECT_STMT == nodeType((*pQuery)->pRoot)) {
      SSelectStmt* pSel = (SSelectStmt*)(*pQuery)->pRoot;
      parserDebug("FQ-AFTERPARSE: pWindow=%p(%d) hasAggFuncs=%d",
                  pSel->pWindow,
                  pSel->pWindow ? (int)nodeType(pSel->pWindow) : -1,
                  (int)pSel->hasAggFuncs);
    }
  }
  if (TSDB_CODE_SUCCESS != cxt.errCode) {
    destroyParserStreamTimeInfo(cxt.pStreamTimeInfo);
  }
  taosArrayDestroy(cxt.pPlaceholderValues);
  return cxt.errCode;
}

typedef struct SCollectMetaKeyCxt {
  SParseContext*   pParseCxt;
  SParseMetaCache* pMetaCache;
  SNode*           pStmt;
  bool             collectVStbRefDbs;
  bool             createStream;
} SCollectMetaKeyCxt;

typedef struct SCollectMetaKeyFromExprCxt {
  SCollectMetaKeyCxt* pComCxt;
  bool                hasLastRowOrLast;
  bool                tbnameCollect;
  int32_t             errCode;
} SCollectMetaKeyFromExprCxt;

static int32_t collectMetaKeyFromQuery(SCollectMetaKeyCxt* pCxt, SNode* pStmt);
static int32_t collectMetaKeyFromSetOperator(SCollectMetaKeyCxt* pCxt, SSetOperator* pStmt);
static int32_t collectMetaKeyFromSelect(SCollectMetaKeyCxt* pCxt, SSelectStmt* pStmt);

static EDealRes collectMetaKeyFromFunction(SCollectMetaKeyFromExprCxt* pCxt, SFunctionNode* pFunc) {
  switch (fmGetFuncType(pFunc->functionName)) {
    case FUNCTION_TYPE_LAST_ROW:
    case FUNCTION_TYPE_LAST:
      pCxt->hasLastRowOrLast = true;
      break;
    case FUNCTION_TYPE_UDF:
      pCxt->errCode = reserveUdfInCache(pFunc->functionName, pCxt->pComCxt->pMetaCache);
      break;
    default:
      break;
  }
  return TSDB_CODE_SUCCESS == pCxt->errCode ? DEAL_RES_CONTINUE : DEAL_RES_ERROR;
}

static int32_t collectMetaKeyFromInsTagsImpl(SCollectMetaKeyCxt* pCxt, SName* pName) {
  if (0 == pName->type) {
    return TSDB_CODE_SUCCESS;
  }
  if (TSDB_DB_NAME_T == pName->type) {
    return reserveDbVgInfoInCache(pName->acctId, pName->dbname, pCxt->pMetaCache);
  }
  return reserveTableVgroupInCacheExt(pName, pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromInsTags(SCollectMetaKeyCxt* pCxt) {
  SSelectStmt* pSelect = (SSelectStmt*)pCxt->pStmt;
  SName        name = {0};
  int32_t      code =
      getVnodeSysTableTargetName(pCxt->pParseCxt->acctId, pCxt->pParseCxt->db, pSelect->pWhere, &name);
  if (TSDB_CODE_SUCCESS == code) {
    code = collectMetaKeyFromInsTagsImpl(pCxt, &name);
  }
  return code;
}

static int32_t collectMetaKeyFromVirtualTableReferencing(SCollectMetaKeyCxt* pCxt) {
  SSelectStmt* pSelect = (SSelectStmt*)pCxt->pStmt;
  SName        name = {0};
  int32_t      code =
      getVnodeSysTableTargetName(pCxt->pParseCxt->acctId, pCxt->pParseCxt->db, pSelect->pWhere, &name);
  if (TSDB_CODE_SUCCESS == code && name.dbname[0] != '\0') {
    name.type = TSDB_DB_NAME_T;
    name.tname[0] = '\0';
    code = collectMetaKeyFromInsTagsImpl(pCxt, &name);
  }
  return code;
}

static int32_t collectMetaKeyFromRealTableImpl(SCollectMetaKeyCxt* pCxt, const char* pDb, const char* pTable,
                                               EPrivType privType, EPrivObjType objType) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pDb, pTable, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code && pCxt->pMetaCache->cqSourceBinding) {
    code = reserveDbVgVersionInCache(pCxt->pParseCxt->acctId, pDb, pCxt->pMetaCache);
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pDb, NULL,
                                    PRIV_TOPIC_CREATE, PRIV_OBJ_DB, pCxt->pMetaCache);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pDb, NULL, PRIV_DB_USE, PRIV_OBJ_DB,
                                  pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pDb, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pDb, pTable, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pDb, pTable, privType, objType,
                                  pCxt->pMetaCache);
  }
#ifdef TD_ENTERPRISE
  if (TSDB_CODE_SUCCESS == code && NULL != pCxt->pParseCxt->pEffectiveUser) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pEffectiveUser, pDb, pTable, privType,
                                  objType, pCxt->pMetaCache);
  }
#endif
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbVgInfoInCache(pCxt->pParseCxt->acctId, pDb, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code && (0 == strcmp(pTable, TSDB_INS_TABLE_DNODE_VARIABLES) ||
                                     0 == strcmp(pTable, TSDB_INS_TABLE_CPU_ALLOCATION))) {
    code = reserveDnodeRequiredInCache(pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code && 0 == strcmp(pTable, TSDB_INS_TABLE_VIRTUAL_TABLES_REFERENCING) &&
      QUERY_NODE_SELECT_STMT == nodeType(pCxt->pStmt)) {
    code = collectMetaKeyFromVirtualTableReferencing(pCxt);
  }
  if (TSDB_CODE_SUCCESS == code &&
      (0 == strcmp(pTable, TSDB_INS_TABLE_TAGS) || 0 == strcmp(pTable, TSDB_INS_TABLE_TABLES) ||
       0 == strcmp(pTable, TSDB_INS_TABLE_COLS) || 0 == strcmp(pTable, TSDB_INS_TABLE_VC_COLS) ||
       0 == strcmp(pTable, TSDB_INS_DISK_USAGE) || 0 == strcmp(pTable, TSDB_INS_TABLE_LAST_CACHE_STATS) ||
       0 == strcmp(pTable, TSDB_INS_TABLE_FILESETS) ||
       0 == strcmp(pTable, TSDB_INS_TABLE_VIRTUAL_TABLES_REFERENCING) ||
       0 == strcmp(pTable, TSDB_INS_TABLE_TABLE_FIXED_DISTRIBUTED)) &&
      QUERY_NODE_SELECT_STMT == nodeType(pCxt->pStmt)) {
    code = collectMetaKeyFromInsTags(pCxt);
  }
  // ins_table_fixed_distributed: reserve DB vgroup info + target table meta
  if (TSDB_CODE_SUCCESS == code &&
      0 == strcmp(pTable, TSDB_INS_TABLE_TABLE_FIXED_DISTRIBUTED) &&
      QUERY_NODE_SELECT_STMT == nodeType(pCxt->pStmt)) {
    SSelectStmt* pSelect = (SSelectStmt*)pCxt->pStmt;
    SName        targetName = {0};
    code = getVnodeSysTableTargetName(pCxt->pParseCxt->acctId, pCxt->pParseCxt->db, pSelect->pWhere, &targetName);
    if (TSDB_CODE_SUCCESS == code && targetName.dbname[0] != '\0') {
      code = reserveDbVgInfoInCache(targetName.acctId, targetName.dbname, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code && targetName.tname[0] != '\0' && targetName.dbname[0] != '\0') {
      code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, targetName.dbname, targetName.tname, pCxt->pMetaCache);
    }
  }
  if (TSDB_CODE_SUCCESS == code && QUERY_SMA_OPTIMIZE_ENABLE == tsQuerySmaOptimize &&
      QUERY_NODE_SELECT_STMT == nodeType(pCxt->pStmt)) {
    code = reserveTableTSMAInfoInCache(pCxt->pParseCxt->acctId, pDb, pTable, pCxt->pMetaCache);
  }
  return code;
}

static EDealRes collectMetaKeyFromRealTable(SCollectMetaKeyFromExprCxt* pCxt, SRealTableNode* pRealTable) {
  int8_t rawNSeg = pRealTable->numPathSegments;
  int8_t nSeg = rawNSeg;
  if (nSeg == 0) {
    if (pRealTable->extSeg[0][0] != '\0') {
      nSeg = (pRealTable->table.dbName[0] != '\0') ? 4 : 3;
    } else {
      nSeg = (pRealTable->table.dbName[0] != '\0') ? 2 : 1;
    }
  } else if (nSeg == 1 && pRealTable->table.dbName[0] != '\0') {
    nSeg = 2;
  }

  parserDebug("collectMetaKeyFromRealTable enter: rawNSeg:%d resolvedNSeg:%d db:%s table:%s ext0:%s ext1:%s useSrc:%s useNs1:%s useNs2:%s fqEnable:%d",
              (int)rawNSeg, (int)nSeg, pRealTable->table.dbName, pRealTable->table.tableName,
              pRealTable->extSeg[0], pRealTable->extSeg[1],
              pCxt->pComCxt->pParseCxt->currentExtSource, pCxt->pComCxt->pParseCxt->currentExtNs1,
              pCxt->pComCxt->pParseCxt->currentExtNs2, tsFederatedQueryEnable ? 1 : 0);

#ifndef TD_ENTERPRISE
  if (nSeg >= 3) {
    parserDebug("collectMetaKeyFromRealTable reject: multi-segment path in non-enterprise, nSeg:%d db:%s table:%s",
                (int)nSeg, pRealTable->table.dbName, pRealTable->table.tableName);
    pCxt->errCode = TSDB_CODE_EXT_FEDERATED_DISABLED;
    return DEAL_RES_ERROR;
  }
#endif

  if (nSeg <= 2 && pRealTable->table.dbName[0] != '\0') {
    parserDebug("collectMetaKeyFromRealTable reserve local meta: db:%s table:%s", pRealTable->table.dbName,
                pRealTable->table.tableName);
    pCxt->errCode = collectMetaKeyFromRealTableImpl(pCxt->pComCxt, pRealTable->table.dbName,
                                                    pRealTable->table.tableName, PRIV_TBL_SELECT, PRIV_OBJ_TBL);
    if (TSDB_CODE_SUCCESS == pCxt->errCode && pCxt->pComCxt->collectVStbRefDbs) {
      pCxt->errCode = reserveVStbRefDbsInCache(pCxt->pComCxt->pParseCxt->acctId, pRealTable->table.dbName,
                                               pRealTable->table.tableName, pCxt->pComCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS != pCxt->errCode) {
      parserDebug("collectMetaKeyFromRealTable reserve local meta failed: db:%s table:%s code:0x%x",
                  pRealTable->table.dbName, pRealTable->table.tableName, pCxt->errCode);
      return DEAL_RES_ERROR;
    }
  }

#ifdef TD_ENTERPRISE
  if (tsFederatedQueryEnable && nSeg >= 3) {
    const char* sourceName = pRealTable->extSeg[0];
    if (sourceName && sourceName[0] != '\0') {
      parserDebug("collectMetaKeyFromRealTable reserve ext source: source:%s table:%s resolvedNSeg:%d",
                  sourceName, pRealTable->table.tableName, (int)nSeg);
      pCxt->errCode = reserveExtSourceInCache(sourceName, pCxt->pComCxt->pMetaCache);
      if (TSDB_CODE_SUCCESS != pCxt->errCode) {
        parserDebug("collectMetaKeyFromRealTable reserve ext source failed: source:%s code:0x%x",
                    sourceName, pCxt->errCode);
        return DEAL_RES_ERROR;
      }

      {
        const char* mid0 = (nSeg >= 3) ? pRealTable->extSeg[1] : "";
        const char* mid1 = (nSeg >= 4) ? pRealTable->extSeg[2] : "";
        parserDebug("collectMetaKeyFromRealTable reserve ext table meta: source:%s mid0:%s mid1:%s table:%s",
                    sourceName, mid0, mid1, pRealTable->table.tableName);
        pCxt->errCode = reserveExtTableMetaInCache(sourceName, mid0, mid1,
                                                   pRealTable->table.tableName,
                                                   pCxt->pComCxt->pMetaCache);
        if (TSDB_CODE_SUCCESS != pCxt->errCode) {
          parserDebug("collectMetaKeyFromRealTable reserve ext table meta failed: source:%s table:%s code:0x%x",
                      sourceName, pRealTable->table.tableName, pCxt->errCode);
          return DEAL_RES_ERROR;
        }
      }

    }
  }

  if (tsFederatedQueryEnable && rawNSeg == 1) {
    const SParseContext* pParCxt = pCxt->pComCxt->pParseCxt;
    if (pParCxt->currentExtSource[0] != '\0') {
      parserDebug("collectMetaKeyFromRealTable reserve raw-1seg ext(use ctx): source:%s ns1:%s ns2:%s table:%s db:%s",
                  pParCxt->currentExtSource, pParCxt->currentExtNs1,
                  pParCxt->currentExtNs2, pRealTable->table.tableName, pRealTable->table.dbName);
      pCxt->errCode = reserveExtSourceInCache(pParCxt->currentExtSource, pCxt->pComCxt->pMetaCache);
      if (TSDB_CODE_SUCCESS != pCxt->errCode) {
        parserDebug("collectMetaKeyFromRealTable reserve raw-1seg ext source failed: source:%s code:0x%x",
                    pParCxt->currentExtSource, pCxt->errCode);
        return DEAL_RES_ERROR;
      }
      pCxt->errCode = reserveExtTableMetaInCache(pParCxt->currentExtSource,
                                                 pParCxt->currentExtNs1, pParCxt->currentExtNs2,
                                                 pRealTable->table.tableName,
                                                 pCxt->pComCxt->pMetaCache);
      if (TSDB_CODE_SUCCESS != pCxt->errCode) {
        parserDebug("collectMetaKeyFromRealTable reserve raw-1seg ext table meta failed: source:%s table:%s code:0x%x",
                    pParCxt->currentExtSource, pRealTable->table.tableName, pCxt->errCode);
        return DEAL_RES_ERROR;
      }
    }
  }

  // 2-segment path (source.table): dbName may actually be an ext source name rather
  // than a local db name. Speculatively reserve it too - if it isn't a real ext
  // source, getExternalSourceInfo reports not-found later and the local-table
  // reservation already done above is used instead. This mirrors translateRealTable's
  // 2-seg precheck/fallback and createStreamReqBuildTriggerAst's EXT precheck, both
  // of which read this same cache entry but were never being fed data for nSeg==2.
  if (tsFederatedQueryEnable && rawNSeg == 2 && pRealTable->table.dbName[0] != '\0') {
    const char* sourceName = pRealTable->table.dbName;
    parserDebug("collectMetaKeyFromRealTable reserve 2-seg ext(speculative): source:%s table:%s",
                sourceName, pRealTable->table.tableName);
    pCxt->errCode = reserveExtSourceInCache(sourceName, pCxt->pComCxt->pMetaCache);
    if (TSDB_CODE_SUCCESS != pCxt->errCode) {
      parserDebug("collectMetaKeyFromRealTable reserve 2-seg ext source failed: source:%s code:0x%x",
                  sourceName, pCxt->errCode);
      return DEAL_RES_ERROR;
    }
    pCxt->errCode = reserveExtTableMetaInCache(sourceName, "", "", pRealTable->table.tableName,
                                                pCxt->pComCxt->pMetaCache);
    if (TSDB_CODE_SUCCESS != pCxt->errCode) {
      parserDebug("collectMetaKeyFromRealTable reserve 2-seg ext table meta failed: source:%s table:%s code:0x%x",
                  sourceName, pRealTable->table.tableName, pCxt->errCode);
      return DEAL_RES_ERROR;
    }

    const SParseContext* pParCxt = pCxt->pComCxt->pParseCxt;
    if (pParCxt->currentExtNs1[0] != '\0' &&
        0 == strcasecmp(pParCxt->currentExtSource, sourceName)) {
      pCxt->errCode = reserveExtTableMetaInCache(sourceName, pParCxt->currentExtNs1, "",
                                                  pRealTable->table.tableName,
                                                  pCxt->pComCxt->pMetaCache);
      if (TSDB_CODE_SUCCESS != pCxt->errCode) {
        parserDebug("collectMetaKeyFromRealTable reserve 2-seg ext(use ctx) table meta failed: "
                    "source:%s ns:%s table:%s code:0x%x",
                    sourceName, pParCxt->currentExtNs1, pRealTable->table.tableName, pCxt->errCode);
        return DEAL_RES_ERROR;
      }
    }
  }
#endif

  return DEAL_RES_CONTINUE;
}

static EDealRes collectMetaKeyFromTempTable(SCollectMetaKeyFromExprCxt* pCxt, STempTableNode* pTempTable) {
  pCxt->errCode = collectMetaKeyFromQuery(pCxt->pComCxt, pTempTable->pSubquery);
  return TSDB_CODE_SUCCESS == pCxt->errCode ? DEAL_RES_CONTINUE : DEAL_RES_ERROR;
}

static int32_t isTbnameEqCondOperator(SOperatorNode* pOperator, char** ppTableName) {
  if (pOperator->opType != OP_TYPE_EQUAL) {
    return TSDB_CODE_SUCCESS;
  }

  SValueNode* pValueNode = NULL;
  if (nodeType(pOperator->pLeft) == QUERY_NODE_FUNCTION &&
      0 == strcasecmp(((SFunctionNode*)(pOperator->pLeft))->functionName, "tbname") &&
      nodeType(pOperator->pRight) == QUERY_NODE_VALUE) {
    pValueNode = (SValueNode*)pOperator->pRight;
  } else if (nodeType(pOperator->pRight) == QUERY_NODE_FUNCTION &&
             0 == strcasecmp(((SFunctionNode*)(pOperator->pRight))->functionName, "tbname") &&
             nodeType(pOperator->pLeft) == QUERY_NODE_VALUE) {
    pValueNode = (SValueNode*)pOperator->pLeft;
  } else {
    return TSDB_CODE_SUCCESS;
  }

  *ppTableName = pValueNode->literal;

  return TSDB_CODE_SUCCESS;
}

/* -- Phase-1 correlated-EXISTS detection -------------------------------------
 * Walk an expression looking for SColumnNode whose tableAlias matches the
 * outer query's FROM table alias (while excluding the inner SELECT's own alias).
 * This is used to detect correlated EXISTS/NOT EXISTS during the metadata-key
 * collection phase so that the rejection error is raised before any external
 * source metadata fetch  -  ensuring all FQ sources (including InfluxDB) return
 * the same errno (PAR_INVALID_EXPR_SUBQ) instead of connector-level errors.
 */
typedef struct SPhase1CorrelCxt {
  const char* pOuterAlias;
  const char* pInnerAlias;
  bool        found;
} SPhase1CorrelCxt;

static EDealRes walkPhase1CorrelCheck(SNode* pNode, void* pContext) {
  if (QUERY_NODE_COLUMN != nodeType(pNode)) return DEAL_RES_CONTINUE;
  SPhase1CorrelCxt* pCxt = (SPhase1CorrelCxt*)pContext;
  SColumnNode*      pCol = (SColumnNode*)pNode;
  if (pCol->isTbnamePlaceholder || '\0' == pCol->tableAlias[0]) return DEAL_RES_CONTINUE;
  if (pCxt->pInnerAlias && pCxt->pInnerAlias[0] != '\0' &&
      0 == strcmp(pCxt->pInnerAlias, pCol->tableAlias))
    return DEAL_RES_CONTINUE;
  if (0 == strcmp(pCxt->pOuterAlias, pCol->tableAlias)) {
    pCxt->found = true;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

static bool phaseOneIsCorrelatedExists(SSelectStmt* pOuter, SSelectStmt* pInner) {
  if (!pInner->pWhere || !pOuter->pFromTable) return false;
  if (QUERY_NODE_REAL_TABLE != nodeType(pOuter->pFromTable)) return false;
  const char* pOuterAlias = ((SRealTableNode*)pOuter->pFromTable)->table.tableAlias;
  if ('\0' == pOuterAlias[0]) return false;
  const char* pInnerAlias = NULL;
  if (pInner->pFromTable && QUERY_NODE_REAL_TABLE == nodeType(pInner->pFromTable)) {
    pInnerAlias = ((SRealTableNode*)pInner->pFromTable)->table.tableAlias;
  }
  SPhase1CorrelCxt cxt = {.pOuterAlias = pOuterAlias, .pInnerAlias = pInnerAlias, .found = false};
  nodesWalkExpr(pInner->pWhere, walkPhase1CorrelCheck, &cxt);
  return cxt.found;
}

static EDealRes collectMetaKeyFromOperator(SCollectMetaKeyFromExprCxt* pCxt, SOperatorNode* pOpNode) {
  /* Reject correlated EXISTS/NOT EXISTS in Phase 1 so all FQ sources (including
   * InfluxDB whose connector-level error would differ) return the same errno. */
  if ((OP_TYPE_EXISTS == pOpNode->opType || OP_TYPE_NOT_EXISTS == pOpNode->opType) &&
      NULL != pOpNode->pLeft && QUERY_NODE_SELECT_STMT == nodeType(pOpNode->pLeft) &&
      NULL != pCxt->pComCxt->pStmt && QUERY_NODE_SELECT_STMT == nodeType(pCxt->pComCxt->pStmt) &&
      phaseOneIsCorrelatedExists((SSelectStmt*)pCxt->pComCxt->pStmt,
                                 (SSelectStmt*)pOpNode->pLeft)) {
    pCxt->errCode = TSDB_CODE_PAR_INVALID_EXPR_SUBQ;
    return DEAL_RES_ERROR;
  }
  if (!pCxt->tbnameCollect) {
    return DEAL_RES_CONTINUE;
  }

  char*   pTableName = NULL;
  int32_t code = isTbnameEqCondOperator((SOperatorNode*)pOpNode, &pTableName);
  if (TSDB_CODE_SUCCESS != code) return DEAL_RES_CONTINUE;
  if (pTableName) {
    SSelectStmt* pSelect = (SSelectStmt*)pCxt->pComCxt->pStmt;
    pCxt->errCode = collectMetaKeyFromRealTableImpl(pCxt->pComCxt, ((SRealTableNode*)pSelect->pFromTable)->table.dbName,
                                                    pTableName, PRIV_TBL_SELECT, PRIV_OBJ_TBL);
  }

  return TSDB_CODE_SUCCESS == pCxt->errCode ? DEAL_RES_CONTINUE : DEAL_RES_ERROR;
}

static EDealRes collectMetaKeyFromExprImpl(SNode* pNode, void* pContext) {
  SCollectMetaKeyFromExprCxt* pCxt = pContext;
  switch (nodeType(pNode)) {
    case QUERY_NODE_FUNCTION:
      return collectMetaKeyFromFunction(pCxt, (SFunctionNode*)pNode);
    case QUERY_NODE_REAL_TABLE:
      return collectMetaKeyFromRealTable(pCxt, (SRealTableNode*)pNode);
    case QUERY_NODE_TIME_ALIGN_TABLE: {
      if (pCxt->pComCxt->createStream) pCxt->pComCxt->pMetaCache->deferMissingVtableSources = true;
      STimeAlignTableNode* pAlign = (STimeAlignTableNode*)pNode;
      if (pAlign->pRealTableNode != NULL) {
        return DEAL_RES_CONTINUE;  // The type-aware walker visits the input child.
      }
      SRealTableNode* pReal = NULL;
      if (nodesMakeNode(QUERY_NODE_REAL_TABLE, (SNode**)&pReal) != TSDB_CODE_SUCCESS) {
        pCxt->errCode = terrno;
        return DEAL_RES_ERROR;
      }
      tstrncpy(pReal->table.dbName, pAlign->dbName, sizeof(pReal->table.dbName));
      tstrncpy(pReal->table.tableName, pAlign->tbName, sizeof(pReal->table.tableName));
      tstrncpy(pReal->table.tableAlias, pAlign->table.tableAlias, sizeof(pReal->table.tableAlias));
      pReal->numPathSegments = (pAlign->dbName[0] != '\0') ? 2 : 1;
      EDealRes res = collectMetaKeyFromRealTable(pCxt, pReal);
      nodesDestroyNode((SNode*)pReal);
      return res;
    }
    case QUERY_NODE_TEMP_TABLE:
      return collectMetaKeyFromTempTable(pCxt, (STempTableNode*)pNode);
    case QUERY_NODE_OPERATOR:
      return collectMetaKeyFromOperator(pCxt, (SOperatorNode*)pNode);
    case QUERY_NODE_SET_OPERATOR:
      return collectMetaKeyFromSetOperator(pCxt->pComCxt, (SSetOperator*)pNode);
    case QUERY_NODE_SELECT_STMT:
      return collectMetaKeyFromQuery(pCxt->pComCxt, pNode);
    default:
      break;
  }
  return DEAL_RES_CONTINUE;
}

static int32_t collectMetaKeyFromExprs(SCollectMetaKeyCxt* pCxt, SNodeList* pList) {
  SCollectMetaKeyFromExprCxt cxt = {.pComCxt = pCxt, .errCode = TSDB_CODE_SUCCESS, .tbnameCollect = false};
  nodesWalkExprs(pList, collectMetaKeyFromExprImpl, &cxt);
  return cxt.errCode;
}

static int32_t collectMetaKeyFromSetOperator(SCollectMetaKeyCxt* pCxt, SSetOperator* pStmt) {
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < setOperatorChildCount(pStmt) && TSDB_CODE_SUCCESS == code; ++i) {
    code = collectMetaKeyFromQuery(pCxt, setOperatorChildAt(pStmt, i));
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = collectMetaKeyFromExprs(pCxt, pStmt->pOrderByList);
  }
  return code;
}

static int32_t reserveDbCfgForLastRow(SCollectMetaKeyCxt* pCxt, SNode* pTable) {
  if (NULL == pTable || QUERY_NODE_REAL_TABLE != nodeType(pTable)) {
    return TSDB_CODE_SUCCESS;
  }
  return reserveDbCfgInCache(pCxt->pParseCxt->acctId, ((SRealTableNode*)pTable)->table.dbName, pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromSelect(SCollectMetaKeyCxt* pCxt, SSelectStmt* pStmt) {
  SCollectMetaKeyFromExprCxt cxt = {.pComCxt = pCxt, .hasLastRowOrLast = false, .errCode = TSDB_CODE_SUCCESS};
  if (pStmt->pFromTable && QUERY_NODE_REAL_TABLE == nodeType(pStmt->pFromTable)) {
    cxt.tbnameCollect = true;
  }
  if (pStmt->pFromTable) {
    cxt.pComCxt->collectVStbRefDbs = true;
  }
  nodesWalkSelectStmt(pStmt, SQL_CLAUSE_FROM, collectMetaKeyFromExprImpl, &cxt);
  if (TSDB_CODE_SUCCESS == cxt.errCode && cxt.hasLastRowOrLast) {
    cxt.errCode = reserveDbCfgForLastRow(pCxt, pStmt->pFromTable);
  }
  return cxt.errCode;
}

static int32_t collectMetaKeyFromCreateDatabase(SCollectMetaKeyCxt* pCxt, SCreateDatabaseStmt* pStmt) {
  int32_t code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_DB_CREATE, 0,
                                        pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    // pre-fetch PRIV_SECURITY_POLICY_ALTER for CREATE DATABASE ... SECURITY_LEVEL X (MAC mode)
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL,
                                  PRIV_SECURITY_POLICY_ALTER, 0, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromAlterDatabase(SCollectMetaKeyCxt* pCxt, SAlterDatabaseStmt* pStmt) {
  int32_t code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_CM_ALTER,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    // ALTER DATABASE ... SECURITY_LEVEL uses PRIV_SECURITY_POLICY_ALTER as primary check: pre-fetch unconditionally.
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL,
                                  PRIV_SECURITY_POLICY_ALTER, 0, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromDropDatabase(SCollectMetaKeyCxt* pCxt, SDropDatabaseStmt* pStmt) {
  int32_t code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_CM_DROP,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromFlushDatabase(SCollectMetaKeyCxt* pCxt, SFlushDatabaseStmt* pStmt) {
  int32_t code = reserveDbVgInfoInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_FLUSH,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromCreateTable(SCollectMetaKeyCxt* pCxt, SCreateTableStmt* pStmt) {
#ifdef TD_ENTERPRISE
  if (tsFederatedQueryEnable && pStmt->dbName[0] != '\0') {
    reserveExtSourceInCache(pStmt->dbName, pCxt->pMetaCache);
  }
#endif
  // CREATE TABLE with TAGS goes down the vnode normal-table path when every tag carries an
  // inline `= literal` value (valueless TAGS keeps the mnode super-table path)  -  mirror the
  // rewrite gate in parTranslater.c so the table vgroup is pre-fetched for the normal-table
  // path; otherwise the async meta cache misses and translate yields PAR_INTERNAL_ERROR.
  // CREATE STABLE never takes the normal-table path, whatever the tag values are.
  bool vnodePath = !pStmt->stableKeyword;
  if (vnodePath && pStmt->pTags != NULL) {
    SNode* pTag = NULL;
    FOREACH(pTag, pStmt->pTags) {
      if (((SColumnDefNode*)pTag)->pTagVal == NULL) {
        vnodePath = false;
        break;
      }
    }
  }
  int32_t code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code && vnodePath) {
    code = reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_USE,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_TBL_CREATE,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromSeriesList(SCollectMetaKeyCxt* pCxt, SNodeList* pSeriesList) {
  int32_t code = TSDB_CODE_SUCCESS;
  SNode*  pSeriesNode = NULL;

  FOREACH(pSeriesNode, pSeriesList) {
    if (nodeType(pSeriesNode) == QUERY_NODE_REFERENCE_DECL) {
      const SReferenceEntry* pEntry = &((SReferenceDeclNode*)pSeriesNode)->entry;
      PAR_ERR_RET(reserveExtSourceInCache(pEntry->sourceName, pCxt->pMetaCache));
      PAR_ERR_RET(reserveExtTableMetaInCache(pEntry->sourceName, pEntry->dbName, pEntry->schemaName,
                                             pEntry->objectName, pCxt->pMetaCache));
      continue;
    }
    SSeriesDeclNode* pDecl = (SSeriesDeclNode*)pSeriesNode;
    PAR_ERR_RET(reserveExtSourceInCache(pDecl->sourceName, pCxt->pMetaCache));
    PAR_ERR_RET(reserveExtTableMetaInCache(pDecl->sourceName, pDecl->dbName, "",
                                           pDecl->measurementName, pCxt->pMetaCache));
  }

  return code;
}

static bool isSeriesAliasInCreateVTable(SNodeList* pSeriesList, const char* pRefTable, int8_t parts) {
  if (NULL == pSeriesList || NULL == pRefTable) {
    return false;
  }

  SNode* pSNode = NULL;
  FOREACH(pSNode, pSeriesList) {
    if (nodeType(pSNode) == QUERY_NODE_REFERENCE_DECL && parts != 2) continue;
    const char* alias = nodeType(pSNode) == QUERY_NODE_REFERENCE_DECL
                            ? ((SReferenceDeclNode*)pSNode)->entry.alias : ((SSeriesDeclNode*)pSNode)->alias;
    if (0 == strcmp(pRefTable, alias)) {
      return true;
    }
  }
  return false;
}

// A column reference may name an external source in its first segment
// (col TYPE FROM source.table.col). Whether that segment is an external source
// or a local database is only decided at translate time, so reserve the
// external interpretation speculatively here; a name that is not a registered
// source leaves the reservation unused and the caller's local reservation
// wins. Mirrors the 2-segment speculative reservation in
// collectMetaKeyFromRealTable.
static int32_t collectMetaKeyFromPossibleExtRef(SCollectMetaKeyCxt* pCxt, const char* dbName,
                                               const char* tableName) {
#ifdef TD_ENTERPRISE
  if (tsFederatedQueryEnable && dbName[0] != '\0') {
    PAR_ERR_RET(reserveExtSourceInCache(dbName, pCxt->pMetaCache));
    PAR_ERR_RET(reserveExtTableMetaInCache(dbName, "", "", tableName, pCxt->pMetaCache));
  }
#endif
  return TSDB_CODE_SUCCESS;
}

static int32_t collectMetaKeyFromCreateVTable(SCollectMetaKeyCxt* pCxt, SCreateVTableStmt* pStmt) {
  int32_t code = TSDB_CODE_SUCCESS;
  PAR_ERR_RET(reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache));
  PAR_ERR_RET(reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache));
  PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_USE,
                                     PRIV_OBJ_DB, pCxt->pMetaCache));
  PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_TBL_CREATE,
                                     PRIV_OBJ_DB, pCxt->pMetaCache));

  SNode* pNode = NULL;
  FOREACH(pNode, pStmt->pCols) {
    SColumnDefNode* pCol = (SColumnDefNode*)pNode;
    if (NULL == pCol) {
      PAR_ERR_RET(TSDB_CODE_PAR_INVALID_COLUMN);
    }

    SColumnOptions* pOptions = (SColumnOptions*)pCol->pOptions;
    if (NULL == pOptions || !pOptions->hasRef) {
      continue;
    }

    if (pOptions->refSourceName[0] != '\0') {
      PAR_ERR_RET(reserveExtSourceInCache(pOptions->refSourceName, pCxt->pMetaCache));
      PAR_ERR_RET(reserveExtTableMetaInCache(pOptions->refSourceName, pOptions->refDb,
                                             pOptions->refSchema,
                                             pOptions->refTable, pCxt->pMetaCache));
      continue;
    }

    if (isSeriesAliasInCreateVTable(pStmt->pSeriesList, pOptions->refTable, pOptions->refPathParts)) {
      continue;
    }

    PAR_ERR_RET(collectMetaKeyFromPossibleExtRef(pCxt, pOptions->refDb, pOptions->refTable));
    PAR_ERR_RET(reserveTableMetaInCache(pCxt->pParseCxt->acctId, pOptions->refDb, pOptions->refTable, pCxt->pMetaCache));
    PAR_ERR_RET(
        reserveVStbRefDbsInCache(pCxt->pParseCxt->acctId, pOptions->refDb, pOptions->refTable, pCxt->pMetaCache));
    PAR_ERR_RET(reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pOptions->refDb, pOptions->refTable, pCxt->pMetaCache));
    PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pOptions->refDb,
                                       pOptions->refTable, PRIV_TBL_SELECT, PRIV_OBJ_TBL, pCxt->pMetaCache));
  }

  PAR_ERR_RET(collectMetaKeyFromSeriesList(pCxt, pStmt->pSeriesList));
  // tag-ref source tables must be pre-fetched too (symmetric with column refs above):
  // TAGS(name TYPE FROM src.tag) references a source child table whose meta is read in the
  // translate phase via getTableMetaFromCache. Without pre-fetch, a tag-ref whose source differs
  // from any column-ref source misses the async meta cache and yields PAR_INTERNAL_ERROR.
  if (TSDB_CODE_SUCCESS == code && pStmt->pTags != NULL) {
    SNode* pNode = NULL;
    FOREACH(pNode, pStmt->pTags) {
      SColumnDefNode* pTag = (SColumnDefNode*)pNode;
      if (NULL == pTag) {
        code = TSDB_CODE_PAR_INVALID_COLUMN;
        break;
      }
      SColumnOptions* pTagOptions = (SColumnOptions*)pTag->pOptions;
      if (pTagOptions && pTagOptions->hasRef) {
        code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pTagOptions->refDb, pTagOptions->refTable,
                                       pCxt->pMetaCache);
        if (TSDB_CODE_SUCCESS == code) {
          code = reserveVStbRefDbsInCache(pCxt->pParseCxt->acctId, pTagOptions->refDb, pTagOptions->refTable,
                                          pCxt->pMetaCache);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pTagOptions->refDb, pTagOptions->refTable,
                                           pCxt->pMetaCache);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pTagOptions->refDb,
                                        pTagOptions->refTable, PRIV_TBL_SELECT, PRIV_OBJ_TBL, pCxt->pMetaCache);
        }
        if (TSDB_CODE_SUCCESS != code) {
          break;
        }
      }
    }
  }
  return code;
}

static int32_t collectMetaKeyFromCreateVSubTable(SCollectMetaKeyCxt* pCxt, SCreateVSubTableStmt* pStmt) {
  int32_t code = TSDB_CODE_SUCCESS;
  PAR_ERR_RET(reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache));
  // super table's meta
  PAR_ERR_RET(
      reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->useDbName, pStmt->useTableName, pCxt->pMetaCache));
  // child table's meta
  PAR_ERR_RET(reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache));
  // check db's write auth
  PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_USE,
                                     PRIV_OBJ_DB, pCxt->pMetaCache));
  PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL,
                                     PRIV_TBL_CREATE, PRIV_OBJ_DB, pCxt->pMetaCache));
  // check org table's read auth for column references
  SNode*     pNode = NULL;
  SNodeList* pTmpNodeList = pStmt->pSpecificColRefs ? pStmt->pSpecificColRefs : pStmt->pColRefs;
  if (pTmpNodeList) {
    FOREACH(pNode, pTmpNodeList) {
      SColumnRefNode* pColRef = (SColumnRefNode*)pNode;
      if (NULL == pColRef) {
        code = TSDB_CODE_PAR_INVALID_COLUMN;
        break;
      }

      // a bare `name TYPE` own-column declaration carries no binding: there is no source
      // table whose meta, vgroup or read auth could be reserved (it is created unbound,
      // same as after ALTER VTABLE ... SET NULL)
      if (vtableColRefWithoutBinding(pColRef)) {
        continue;
      }
      // binding artifacts without a complete reference (a condition or a partial path,
      // e.g. a source name without a table name): unreachable through the grammar; fail
      // closed here instead of reserving meta for whatever partial names are set
      if (vtableColRefIncomplete(pColRef)) {
        code = TSDB_CODE_PAR_INVALID_COLUMN;
        break;
      }

      // Expand empty refDbName to vtable's database for 2-segment refs
      if (pColRef->refDbName[0] == '\0' && pColRef->refTableName[0] != '\0' && pColRef->refSourceName[0] == '\0') {
        tstrncpy(pColRef->refDbName, pStmt->dbName, TSDB_DB_NAME_LEN);
      }

      // External source 4-part refs: reserve ext source + ext table meta for DDL validation.
      if (pColRef->refSourceName[0] != '\0') {
        PAR_ERR_RET(reserveExtSourceInCache(pColRef->refSourceName, pCxt->pMetaCache));
        PAR_ERR_RET(reserveExtTableMetaInCache(pColRef->refSourceName, pColRef->refDbName,
                                               pColRef->refSchemaName,
                                               pColRef->refTableName, pCxt->pMetaCache));
        continue;
      }

      // Check if refTableName matches a SERIES alias - skip internal table lookup if so
      if (isSeriesAliasInCreateVTable(pStmt->pSeriesList, pColRef->refTableName, pColRef->refPathParts)) {
        continue;
      }

      PAR_ERR_RET(collectMetaKeyFromPossibleExtRef(pCxt, pColRef->refDbName, pColRef->refTableName));
      PAR_ERR_RET(
          reserveTableMetaInCache(pCxt->pParseCxt->acctId, pColRef->refDbName, pColRef->refTableName, pCxt->pMetaCache));
      PAR_ERR_RET(
          reserveVStbRefDbsInCache(pCxt->pParseCxt->acctId, pColRef->refDbName, pColRef->refTableName, pCxt->pMetaCache));
      PAR_ERR_RET(reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pColRef->refDbName, pColRef->refTableName,
                                            pCxt->pMetaCache));
      PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pColRef->refDbName,
                                         pColRef->refTableName, PRIV_TBL_SELECT, PRIV_OBJ_TBL, pCxt->pMetaCache));
    }
  }

  // Handle pColDefs: column_def_list with FROM clauses (used for ext source refs with explicit types).
  // Skip TDengine table meta reservation for external source (4-part) refs.
  if (pStmt->pColDefs) {
    FOREACH(pNode, pStmt->pColDefs) {
      SColumnDefNode* pColDef = (SColumnDefNode*)pNode;
      SColumnOptions* pOptions = (SColumnOptions*)pColDef->pOptions;
      if (pOptions && pOptions->hasRef && pOptions->refSourceName[0] != '\0') {
        PAR_ERR_RET(reserveExtSourceInCache(pOptions->refSourceName, pCxt->pMetaCache));
        PAR_ERR_RET(reserveExtTableMetaInCache(pOptions->refSourceName, pOptions->refDb,
                                               pOptions->refSchema, pOptions->refTable, pCxt->pMetaCache));
        continue;
      }
      if (pOptions && isSeriesAliasInCreateVTable(pStmt->pSeriesList, pOptions->refTable, pOptions->refPathParts)) {
        continue;
      }
      if (pOptions && pOptions->hasRef && pOptions->refSourceName[0] == '\0') {
        PAR_ERR_RET(collectMetaKeyFromPossibleExtRef(pCxt, pOptions->refDb, pOptions->refTable));
        PAR_ERR_RET(reserveTableMetaInCache(pCxt->pParseCxt->acctId, pOptions->refDb, pOptions->refTable,
                                            pCxt->pMetaCache));
        PAR_ERR_RET(reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pOptions->refDb, pOptions->refTable,
                                              pCxt->pMetaCache));
        PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pOptions->refDb,
                                           pOptions->refTable, PRIV_TBL_SELECT, PRIV_OBJ_TBL, pCxt->pMetaCache));
      }
    }
  }

  // collect metadata for tag reference tables (SColumnRefNode nodes in pValsOfTags)
  // Handles all tag ref syntax forms: legacy (FROM db.table.tag), specific (tag_name FROM db.table.tag),
  // and positional (db.table.tag) - all produce SColumnRefNode in pValsOfTags.
  if (pStmt->pValsOfTags) {
    FOREACH(pNode, pStmt->pValsOfTags) {
      if (nodeType(pNode) == QUERY_NODE_COLUMN_REF) {
        SColumnRefNode* pTagRef = (SColumnRefNode*)pNode;
        if (pTagRef->refDbName[0] == '\0') {
          tstrncpy(pTagRef->refDbName, pStmt->dbName, TSDB_DB_NAME_LEN);
        }
        PAR_ERR_RET(
            reserveTableMetaInCache(pCxt->pParseCxt->acctId, pTagRef->refDbName, pTagRef->refTableName, pCxt->pMetaCache));
        PAR_ERR_RET(reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pTagRef->refDbName, pTagRef->refTableName,
                                              pCxt->pMetaCache));
        PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pTagRef->refDbName,
                                           pTagRef->refTableName, PRIV_TBL_SELECT, PRIV_OBJ_TBL, pCxt->pMetaCache));
      }
    }
  }

  // Reserve ext source/table metadata for each SERIES declaration
  PAR_ERR_RET(collectMetaKeyFromSeriesList(pCxt, pStmt->pSeriesList));

  return code;
}

static int32_t collectMetaKeyFromCreateMultiTable(SCollectMetaKeyCxt* pCxt, SCreateMultiTablesStmt* pStmt) {
  int32_t code = TSDB_CODE_SUCCESS;
  SNode*  pNode = NULL;
  FOREACH(pNode, pStmt->pSubTables) {
    switch (nodeType(pNode)) {
      case QUERY_NODE_CREATE_SUBTABLE_CLAUSE: {
        SCreateSubTableClause* pClause = (SCreateSubTableClause*)pNode;
        code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pClause->dbName, pCxt->pMetaCache);
        if (TSDB_CODE_SUCCESS == code) {
          code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pClause->useDbName, pClause->useTableName,
                                         pCxt->pMetaCache);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code =
              reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pClause->dbName, pClause->tableName, pCxt->pMetaCache);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pClause->dbName, NULL,
                                        PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pClause->dbName, NULL,
                                        PRIV_TBL_CREATE, PRIV_OBJ_DB, pCxt->pMetaCache);
        }
        break;
      }
      case QUERY_NODE_CREATE_SUBTABLE_FROM_FILE_CLAUSE: {
        SCreateSubTableFromFileClause* pClause = (SCreateSubTableFromFileClause*)pNode;
        code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pClause->useDbName, pCxt->pMetaCache);
        if (TSDB_CODE_SUCCESS == code) {
          code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pClause->useDbName, pClause->useTableName,
                                         pCxt->pMetaCache);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pClause->useDbName, NULL,
                                        PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
        }
        if (TSDB_CODE_SUCCESS == code) {
          code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pClause->useDbName, NULL,
                                        PRIV_TBL_CREATE, PRIV_OBJ_DB, pCxt->pMetaCache);
        }
        break;
      }
      case QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT:
        code = collectMetaKeyFromCreateVSubTable(pCxt, (SCreateVSubTableStmt*)pNode);
        break;
      default:
        code = TSDB_CODE_PAR_INTERNAL_ERROR;
        break;
    }

    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
  }
  return code;
}

static int32_t collectMetaKeyFromCreateSubTableFromFile(SCollectMetaKeyCxt*            pCxt,
                                                        SCreateSubTableFromFileClause* pClause) {
  int32_t code = TSDB_CODE_SUCCESS;
  SNode*  pNode = NULL;

  code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pClause->useDbName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code =
        reserveTableMetaInCache(pCxt->pParseCxt->acctId, pClause->useDbName, pClause->useTableName, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pClause->useDbName, NULL,
                                  PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pClause->useDbName, NULL,
                                  PRIV_TBL_CREATE, PRIV_OBJ_DB, pCxt->pMetaCache);
  }

  return code;
}

// Per-clause meta-cache reservation shared by DROP TABLE and DROP VTABLE.
// The reserved key sets are historical and preserve each pre-refactor
// collector exactly:
// - DROP TABLE (isVirtual=false): DbCfg + DB_USE auth (+ enterprise ext-source)
//   on BOTH the withOpt and non-withOpt paths, as the original
//   collectMetaKeyFromDropTable always reserved them after the branch.
// - DROP VTABLE (isVirtual=true): reserves DbCfg only on the WITH path, adds
//   VStbRefDbs + DB_USE auth on the plain path, and never reserves ext-source.
static int32_t reserveDropClauseMetaKeys(SCollectMetaKeyCxt* pCxt, SDropTableClause* pClause, bool withOpt,
                                         bool isVirtual) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (withOpt) {
    code = reserveTableUidInCache(pCxt->pParseCxt->acctId, pClause->dbName, pClause->tableName, pCxt->pMetaCache);
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveDbVgInfoInCache(pCxt->pParseCxt->acctId, pClause->dbName, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code && isVirtual) {
      code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pClause->dbName, pCxt->pMetaCache);
    }
  } else {
    code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pClause->dbName, pClause->tableName, pCxt->pMetaCache);
    if (TSDB_CODE_SUCCESS == code && isVirtual) {
      code = reserveVStbRefDbsInCache(pCxt->pParseCxt->acctId, pClause->dbName, pClause->tableName, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pClause->dbName, pClause->tableName, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code && isVirtual) {
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pClause->dbName, NULL,
                                    PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pClause->dbName,
                                    pClause->tableName, PRIV_CM_DROP, PRIV_OBJ_TBL, pCxt->pMetaCache);
    }
  }
  if (TSDB_CODE_SUCCESS == code && !isVirtual) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pClause->dbName, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code && !isVirtual) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pClause->dbName, NULL, PRIV_DB_USE,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
#ifdef TD_ENTERPRISE
  if (TSDB_CODE_SUCCESS == code && !isVirtual && tsFederatedQueryEnable && pClause->dbName[0] != '\0') {
    code = reserveExtSourceInCache(pClause->dbName, pCxt->pMetaCache);
  }
#endif
  return code;
}

static int32_t collectMetaKeyFromDropTable(SCollectMetaKeyCxt* pCxt, SDropTableStmt* pStmt) {
  int32_t code = TSDB_CODE_SUCCESS;
  SNode*  pNode = NULL;
  FOREACH(pNode, pStmt->pTables) {
    code = reserveDropClauseMetaKeys(pCxt, (SDropTableClause*)pNode, pStmt->withOpt, false);
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
  }
  return code;
}

static int32_t collectMetaKeyFromDropStable(SCollectMetaKeyCxt* pCxt, SDropSuperTableStmt* pStmt) {
#ifdef TD_ENTERPRISE
  if (tsFederatedQueryEnable && pStmt->dbName[0] != '\0') {
    reserveExtSourceInCache(pStmt->dbName, pCxt->pMetaCache);
  }
#endif
  int32_t code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL,
                                        PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (pStmt->withOpt) {
      code = reserveTableUidInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
    } else {
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->tableName,
                                    PRIV_CM_DROP, PRIV_OBJ_TBL, pCxt->pMetaCache);
    }
  }
  return code;
}

static int32_t collectMetaKeyFromDropVtable(SCollectMetaKeyCxt* pCxt, SDropVirtualTableStmt* pStmt) {
  int32_t code = TSDB_CODE_SUCCESS;
  SNode*  pNode = NULL;
  FOREACH(pNode, pStmt->pTables) {
    code = reserveDropClauseMetaKeys(pCxt, (SDropTableClause*)pNode, pStmt->withOpt, true);
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
  }
  return code;
}

static int32_t collectMetaKeyFromAlterTable(SCollectMetaKeyCxt* pCxt, SAlterTableStmt* pStmt) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (pStmt->alterType == TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL) {
    SNode*  pNode = NULL;
    FOREACH(pNode, pStmt->pList) {
      SAlterTableUpdateTagValClause* pClause = (SAlterTableUpdateTagValClause*)pNode;
      code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pClause->dbName, pCxt->pMetaCache);
      if (code != TSDB_CODE_SUCCESS) {
        break;
      }

      SName name = {.type = TSDB_TABLE_NAME_T, .acctId = pCxt->pParseCxt->acctId};
      tstrncpy(name.dbname, pClause->dbName, TSDB_DB_NAME_LEN);
      tstrncpy(name.tname, pClause->tableName, TSDB_TABLE_NAME_LEN);
      code = catalogRemoveTableRelatedMeta(pCxt->pParseCxt->pCatalog, &name);
      if (code != TSDB_CODE_SUCCESS) {
        break;
      }

      code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pClause->dbName, pClause->tableName, pCxt->pMetaCache);
      if (code != TSDB_CODE_SUCCESS) {
        break;
      }

      code = reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pClause->dbName, pClause->tableName, pCxt->pMetaCache);
      if (code != TSDB_CODE_SUCCESS) {
        break;
      }

      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pClause->dbName, NULL, PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
      if (code != TSDB_CODE_SUCCESS) {
        break;
      }
                                      
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pClause->dbName, pClause->tableName, PRIV_CM_ALTER, PRIV_OBJ_TBL, pCxt->pMetaCache);
      if (code != TSDB_CODE_SUCCESS) {
        break;
      }
    }

    return code;
  }
  
  if (pStmt->alterType == TSDB_ALTER_TABLE_UPDATE_CHILD_TABLE_TAG_VAL) {
    code = reserveDbVgInfoInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }

    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }

    code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }

    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }

    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->tableName, PRIV_CM_ALTER, PRIV_OBJ_TBL, pCxt->pMetaCache);
    return code;
  }

  code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  code = reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }

  code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
                                  
  code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->tableName, PRIV_CM_ALTER, PRIV_OBJ_TBL, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    // ALTER TABLE ... SECURITY_LEVEL uses PRIV_SECURITY_POLICY_ALTER as primary check: pre-fetch unconditionally.
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL,
                                  PRIV_SECURITY_POLICY_ALTER, 0, pCxt->pMetaCache);
  }
#ifdef TD_ENTERPRISE
  if (TSDB_CODE_SUCCESS == code && tsFederatedQueryEnable && pStmt->dbName[0] != '\0') {
    code = reserveExtSourceInCache(pStmt->dbName, pCxt->pMetaCache);
  }
#endif
  if (TSDB_CODE_SUCCESS == code &&
      (pStmt->alterType == TSDB_ALTER_TABLE_ALTER_COLUMN_REF ||
       pStmt->alterType == TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COLUMN_REF ||
       pStmt->alterType == TSDB_ALTER_TABLE_ALTER_TAG_REF ||
       pStmt->alterType == TSDB_ALTER_TABLE_ADD_TAG_WITH_TAG_REF)) {
    code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->refDbName, pStmt->refTableName, pCxt->pMetaCache);
    // The auth phase (authAlterTable) also requires USE on the source db and SELECT on the
    // source table for reference alters; pre-fetch both like collectMetaKeyFromAlterVtable
    // does, otherwise the cached-auth check always fails for non-root users.
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->refDbName, NULL,
                                    PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->refDbName,
                                    pStmt->refTableName, PRIV_TBL_SELECT, PRIV_OBJ_TBL, pCxt->pMetaCache);
    }
#ifdef TD_ENTERPRISE
    if (TSDB_CODE_SUCCESS == code && tsFederatedQueryEnable && pStmt->refType == 1) {
      // External column reference: the auth phase and checkExternalColRef both read the
      // ext source info from the parse meta cache, so pre-fetch it like
      // collectMetaKeyFromAlterVtable does for the ALTER VTABLE form.
      code = reserveExtSourceInCache(pStmt->refSourceName, pCxt->pMetaCache);
      if (TSDB_CODE_SUCCESS == code) {
        code = reserveExtTableMetaInCache(pStmt->refSourceName, pStmt->refDbName, "", pStmt->refTableName,
                                          pCxt->pMetaCache);
      }
    }
#endif
  }
  return code;
}



static int32_t collectMetaKeyFromAlterStable(SCollectMetaKeyCxt* pCxt, SAlterTableStmt* pStmt) {
  if (pStmt->alterType == TSDB_ALTER_TABLE_UPDATE_MULTI_TABLE_TAG_VAL) {
    // TODO: should return TSDB_CODE_PAR_INVALID_ALTER_TABLE directly
    int32_t code = TSDB_CODE_SUCCESS;
    SNode*  pNode = NULL;
    FOREACH(pNode, pStmt->pList) {
      SAlterTableUpdateTagValClause* pClause = (SAlterTableUpdateTagValClause*)pNode;
      code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pClause->dbName, pCxt->pMetaCache);
      if (code != TSDB_CODE_SUCCESS) break;
      code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pClause->dbName, pClause->tableName, pCxt->pMetaCache);
      if (code != TSDB_CODE_SUCCESS) break;
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pClause->dbName, NULL, PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
      if (code != TSDB_CODE_SUCCESS) break;
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pClause->dbName, pClause->tableName, PRIV_CM_ALTER, PRIV_OBJ_TBL, pCxt->pMetaCache);
      if (code != TSDB_CODE_SUCCESS) break;
    }
    return code;
  }

  int32_t code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_USE,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->tableName,
                                  PRIV_CM_ALTER, PRIV_OBJ_TBL, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    // ALTER TABLE ... SECURITY_LEVEL uses PRIV_SECURITY_POLICY_ALTER as primary check: pre-fetch unconditionally.
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL,
                                  PRIV_SECURITY_POLICY_ALTER, 0, pCxt->pMetaCache);
  }
#ifdef TD_ENTERPRISE
  if (TSDB_CODE_SUCCESS == code && tsFederatedQueryEnable && pStmt->dbName[0] != '\0') {
    code = reserveExtSourceInCache(pStmt->dbName, pCxt->pMetaCache);
  }
#endif
  return code;
}



static int32_t collectMetaKeyFromAlterVtable(SCollectMetaKeyCxt* pCxt, SAlterTableStmt* pStmt) {
  PAR_ERR_RET(collectMetaKeyFromAlterTable(pCxt, pStmt));

  if ((pStmt->alterType == TSDB_ALTER_TABLE_ADD_REFERENCE ||
       pStmt->alterType == TSDB_ALTER_TABLE_MODIFY_REFERENCE) && pStmt->pSeriesDecl) {
    SReferenceEntry* pEntry = &((SReferenceDeclNode*)pStmt->pSeriesDecl)->entry;
    PAR_ERR_RET(reserveExtSourceInCache(pEntry->sourceName, pCxt->pMetaCache));
    PAR_ERR_RET(reserveExtTableMetaInCache(pEntry->sourceName, pEntry->dbName, pEntry->schemaName,
                                           pEntry->objectName, pCxt->pMetaCache));
  }

  if (pStmt->alterType == TSDB_ALTER_TABLE_ADD_SERIES && pStmt->pSeriesDecl) {
    SSeriesDeclNode* pDecl = (SSeriesDeclNode*)pStmt->pSeriesDecl;
    PAR_ERR_RET(reserveExtSourceInCache(pDecl->sourceName, pCxt->pMetaCache));
    PAR_ERR_RET(reserveExtTableMetaInCache(pDecl->sourceName, pDecl->dbName, "",
                                           pDecl->measurementName, pCxt->pMetaCache));
  }

  if (pStmt->alterType == TSDB_ALTER_TABLE_ALTER_COLUMN_REF ||
      pStmt->alterType == TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COLUMN_REF ||
      pStmt->alterType == TSDB_ALTER_TABLE_ALTER_TAG_REF ||
      pStmt->alterType == TSDB_ALTER_TABLE_ADD_TAG_WITH_TAG_REF) {
    if (pStmt->refType == 1) {
      // External reference: pre-fetch ext source info and ext table meta.
      // The cache key is (database, schema)  -  the schema segment must be part of
      // the reservation, otherwise a 5-part SQL Server reference registers (db, "")
      // while translate-time looks it up as (db, schema) and reports the table as
      // missing (same rule as the CREATE VTABLE reservations above).
      PAR_ERR_RET(reserveExtSourceInCache(pStmt->refSourceName, pCxt->pMetaCache));
      PAR_ERR_RET(reserveExtTableMetaInCache(pStmt->refSourceName, pStmt->refDbName,
                                             pStmt->refSchemaName,
                                             pStmt->refTableName, pCxt->pMetaCache));
    } else if (pStmt->alterType == TSDB_ALTER_TABLE_ALTER_TAG_REF ||
               pStmt->alterType == TSDB_ALTER_TABLE_ADD_TAG_WITH_TAG_REF) {
      // Tag ref always points to a concrete table; reserve its metadata.
      PAR_ERR_RET(
          reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->refDbName, pStmt->refTableName, pCxt->pMetaCache));
      PAR_ERR_RET(
          reserveVStbRefDbsInCache(pCxt->pParseCxt->acctId, pStmt->refDbName, pStmt->refTableName, pCxt->pMetaCache));
      PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->refDbName, NULL,
                                         PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache));
      PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->refDbName,
                                         pStmt->refTableName, PRIV_TBL_SELECT, PRIV_OBJ_TBL, pCxt->pMetaCache));
    } else if (pStmt->refDbName[0] != '\0' && pStmt->refTableName[0] != '\0') {
      // Column refs may name an external source in their first segment; the
      // local interpretation is already reserved by collectMetaKeyFromAlterTable.
      if (pStmt->alterType == TSDB_ALTER_TABLE_ALTER_COLUMN_REF ||
          pStmt->alterType == TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COLUMN_REF) {
        PAR_ERR_RET(collectMetaKeyFromPossibleExtRef(pCxt, pStmt->refDbName, pStmt->refTableName));
      }
      PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->refDbName, NULL,
                                         PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache));
      PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->refDbName,
                                         pStmt->refTableName, PRIV_TBL_SELECT, PRIV_OBJ_TBL, pCxt->pMetaCache));
    }
    // When refType == 0 for a column ref, the reference may be either a local table ref OR a
    // series alias. We cannot distinguish at pre-fetch time because series entries are only
    // available after the vtable's own metadata is fetched. buildAlterTableColumnRef will resolve
    // this during the rewrite phase using the vtable's series entries from its already-fetched metadata.
  }

  return TSDB_CODE_SUCCESS;
}



static int32_t collectMetaKeyFromUseDatabase(SCollectMetaKeyCxt* pCxt, SUseDatabaseStmt* pStmt) {
  int32_t code = reserveDbVgVersionInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_USE,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
#ifdef TD_ENTERPRISE
  // Also prefetch ext source info so that translateUseDatabase can fall back
  // to treating `USE name` as `USE ext_source` when no matching local DB exists.
  if (TSDB_CODE_SUCCESS == code && tsFederatedQueryEnable) {
    int32_t extCode = reserveExtSourceInCache(pStmt->dbName, pCxt->pMetaCache);
    // Ignore TSDB_CODE_EXT_SOURCE_NOT_FOUND  -  it simply means no ext source with this name.
    if (extCode != TSDB_CODE_SUCCESS && extCode != TSDB_CODE_EXT_SOURCE_NOT_FOUND) {
      code = extCode;
    }
  }
#endif
  return code;
}

#ifdef TD_ENTERPRISE
static int32_t collectMetaKeyFromUseExtSource(SCollectMetaKeyCxt* pCxt, SUseExtSourceStmt* pStmt) {
  // Request ext source info from catalog (Phase A) so the translator can validate it.
  if (!tsFederatedQueryEnable) return TSDB_CODE_EXT_FEDERATED_DISABLED;
  return reserveExtSourceInCache(pStmt->sourceName, pCxt->pMetaCache);
}
#endif

static int32_t collectMetaKeyFromCreateIndex(SCollectMetaKeyCxt* pCxt, SCreateIndexStmt* pStmt) {
#ifdef TD_ENTERPRISE
  if (tsFederatedQueryEnable && pStmt->dbName[0] != '\0') {
    reserveExtSourceInCache(pStmt->dbName, pCxt->pMetaCache);
  }
#endif
  int32_t code = TSDB_CODE_SUCCESS;
  if (INDEX_TYPE_NORMAL == pStmt->indexType) {
    code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveDbVgInfoInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->tableName,
                                    PRIV_TBL_SELECT, PRIV_OBJ_TBL, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->tableName,
                                    PRIV_IDX_CREATE, PRIV_OBJ_TBL, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_USE,
                                    PRIV_OBJ_DB, pCxt->pMetaCache);
    }
  }
  return code;
}

static int32_t collectMetaKeyFromDropIndex(SCollectMetaKeyCxt* pCxt, SDropIndexStmt* pStmt) {
  int32_t code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->indexDbName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->indexDbName, NULL,
                                  PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->indexDbName, pStmt->indexName,
                                  PRIV_CM_DROP, PRIV_OBJ_IDX, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromCreateTopic(SCollectMetaKeyCxt* pCxt, SCreateTopicStmt* pStmt) {
  int32_t code = 0;
  if (NULL != pStmt->pCqOptions) {
    pCxt->pMetaCache->cqSourceBinding = true;
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, "*", NULL,
                                  PRIV_TOPIC_CREATE, PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pStmt->pQuery) {
    code = collectMetaKeyFromQuery(pCxt, pStmt->pQuery);
  }
  if (NULL != pStmt->pWhere) {
    code = collectMetaKeyFromRealTableImpl(pCxt, pStmt->subDbName, pStmt->subSTbName, PRIV_TBL_SELECT, PRIV_OBJ_TBL);
  }
  if (pStmt->subDbName[0] != '\0') {
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->subDbName, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->subDbName, NULL,
                                    PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->subDbName, NULL,
                                    PRIV_TOPIC_CREATE, PRIV_OBJ_DB, pCxt->pMetaCache);
    }
  }
  return code;
}

static int32_t collectMetaKeyFromExplain(SCollectMetaKeyCxt* pCxt, SExplainStmt* pStmt) {
  return collectMetaKeyFromQuery(pCxt, pStmt->pQuery);
}

static int32_t collectMetaKeyFromDescribe(SCollectMetaKeyCxt* pCxt, SDescribeStmt* pStmt) {
  SName name = {.type = TSDB_TABLE_NAME_T, .acctId = pCxt->pParseCxt->acctId};
  tstrncpy(name.dbname, pStmt->dbName, TSDB_DB_NAME_LEN);
  tstrncpy(name.tname, pStmt->tableName, TSDB_TABLE_NAME_LEN);
  int8_t rawNSeg = pStmt->numPathSegments;
  int8_t nSeg = rawNSeg;
  if (nSeg == 0) {
    if (pStmt->extSeg[0][0] != '\0') {
      nSeg = (pStmt->dbName[0] != '\0') ? 4 : 3;
    } else {
      nSeg = (pStmt->dbName[0] != '\0') ? 2 : 1;
    }
  } else if (nSeg == 1 && pStmt->dbName[0] != '\0') {
    nSeg = 2;
  }
  parserDebug("collectMetaKeyFromDescribe enter: rawNSeg:%d resolvedNSeg:%d db:%s table:%s ext0:%s ext1:%s fqEnable:%d",
              (int)rawNSeg, (int)nSeg, pStmt->dbName, pStmt->tableName,
              pStmt->extSeg[0], pStmt->extSeg[1], tsFederatedQueryEnable ? 1 : 0);
  int32_t code = catalogRemoveTableRelatedMeta(pCxt->pParseCxt->pCatalog, &name);
#ifdef TD_ENTERPRISE
  if (TSDB_CODE_SUCCESS == code) {
    char dbFName[TSDB_DB_FNAME_LEN];
    (void)tNameGetFullDbName(&name, dbFName);
    code = catalogRemoveViewMeta(pCxt->pParseCxt->pCatalog, dbFName, 0, pStmt->tableName, 0);
  }
  // For external source paths, reserve ext source + ext table meta so that
  // translateDescribe can resolve the schema via translateExternalTableImpl.
  // 2-seg is speculative (dbName may be an ext source or a local db); 3+-seg is always ext.
  if (TSDB_CODE_SUCCESS == code && tsFederatedQueryEnable && nSeg >= 2) {
    const char* srcName = (nSeg == 2) ? pStmt->dbName : pStmt->extSeg[0];
    if (srcName && srcName[0] != '\0') {
      parserDebug("collectMetaKeyFromDescribe reserve ext source/meta: source:%s table:%s resolvedNSeg:%d",
                  srcName, pStmt->tableName, (int)nSeg);
      code = reserveExtSourceInCache(srcName, pCxt->pMetaCache);
      if (TSDB_CODE_SUCCESS == code) {
        const char* mid0 = (nSeg >= 3) ? pStmt->extSeg[1] : "";
        const char* mid1 = (nSeg >= 4) ? pStmt->extSeg[2] : "";
        parserDebug("collectMetaKeyFromDescribe reserve ext table meta: source:%s mid0:%s mid1:%s table:%s",
                    srcName, mid0, mid1, pStmt->tableName);
        code = reserveExtTableMetaInCache(srcName, mid0, mid1, pStmt->tableName, pCxt->pMetaCache);
      }
      if (TSDB_CODE_SUCCESS != code) {
        parserDebug("collectMetaKeyFromDescribe reserve ext cache failed: source:%s table:%s code:0x%x",
                    srcName, pStmt->tableName, code);
      }
    }
  }
#endif
  // For 3+-seg paths the target is always external; skip the local catalog reservation.
  if (TSDB_CODE_SUCCESS == code && nSeg < 3) {
    code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code && nSeg < 3) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromCreateStream(SCollectMetaKeyCxt* pCxt, SCreateStreamStmt* pStmt) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (strcmp(pStmt->targetTabName, "") != 0) {
    PAR_ERR_RET(
        reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->targetDbName, pStmt->targetTabName, pCxt->pMetaCache));
    (void)reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pStmt->targetDbName, pStmt->targetTabName,
                                    pCxt->pMetaCache);
    PAR_ERR_RET(reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->targetDbName, pCxt->pMetaCache));
  }
  PAR_ERR_RET(reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->streamDbName, pCxt->pMetaCache));
  SNode* pTriggerSource = ((SStreamTriggerNode*)pStmt->pTrigger)->pTrigerTable;
  pCxt->createStream = true;
  if (pTriggerSource != NULL && nodeType(pTriggerSource) == QUERY_NODE_TIME_ALIGN_TABLE) {
    pCxt->pMetaCache->deferMissingVtableSources = true;
    pTriggerSource = ((STimeAlignTableNode*)pTriggerSource)->pRealTableNode;
  }
  SRealTableNode* pTriggerTable = (SRealTableNode*)pTriggerSource;
  if (pTriggerTable) {
    SCollectMetaKeyFromExprCxt cxt = {
        .pComCxt = pCxt, .hasLastRowOrLast = false, .tbnameCollect = true, .errCode = TSDB_CODE_SUCCESS};
    cxt.pComCxt->collectVStbRefDbs = true;
    EDealRes res = collectMetaKeyFromRealTable(&cxt, pTriggerTable);
    PAR_ERR_RET(cxt.errCode);
    PAR_ERR_RET(reserveDbVgInfoInCache(pCxt->pParseCxt->acctId, pTriggerTable->table.dbName, pCxt->pMetaCache));
    PAR_ERR_RET(reserveDbCfgInCache(pCxt->pParseCxt->acctId, pTriggerTable->table.dbName, pCxt->pMetaCache));
    PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pTriggerTable->table.dbName,
                                       pTriggerTable->table.tableName, PRIV_TBL_SELECT, PRIV_OBJ_TBL,
                                       pCxt->pMetaCache));
    PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pTriggerTable->table.dbName,
                                       NULL, PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache));
  }
  if (pStmt->pQuery) {
    PAR_ERR_RET(collectMetaKeyFromQuery(pCxt, pStmt->pQuery));
  }
  PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->streamDbName, NULL,
                                     PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache));
  PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->streamDbName, NULL,
                                     PRIV_STREAM_CREATE, PRIV_OBJ_DB, pCxt->pMetaCache));
  if (pStmt->targetDbName[0] != '\0') {
    PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->targetDbName, NULL,
                                       PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache));
    PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->targetDbName, NULL,
                                       PRIV_TBL_CREATE, PRIV_OBJ_DB, pCxt->pMetaCache));
  }

  return code;
}

static int32_t collectMetaKeyFromRecalculateStream(SCollectMetaKeyCxt* pCxt, SRecalcStreamStmt* pStmt) {
  return reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->streamDbName, pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromShowDnodes(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_DNODES,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_NODES_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowMnodes(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_MNODES,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_NODES_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowModules(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_MODULES,
                                         pCxt->pMetaCache);
  return code;
}

static int32_t collectMetaKeyFromShowQnodes(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_QNODES,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_NODES_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowSnodes(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_SNODES,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_NODES_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowAnodes(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_ANODES,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_NODES_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowAnodesFull(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_ANODES_FULL, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_NODES_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowBnodes(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_BNODES,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_NODES_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowBackupNodes(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_BACKUP_NODES, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_NODES_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowXnodes(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_XNODES,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_NODES_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowXnodeTasks(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_XNODE_TASKS, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_CM_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}
static int32_t collectMetaKeyFromShowXnodeAgents(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_XNODE_AGENTS, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_NODES_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}
static int32_t collectMetaKeyFromShowXnodeJobs(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_XNODE_JOBS,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_CM_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowVirtualTablesReferencing(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_VIRTUAL_TABLES_REFERENCING, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_NODES_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowCpuAllocation(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_CPU_ALLOCATION, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDnodeRequiredInCache(pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowArbGroups(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_ARBGROUPS,
                                         pCxt->pMetaCache);
  return code;
}

static int32_t collectMetaKeyFromShowCluster(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_CLUSTER,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_CLUSTER_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowSecurityPolicies(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_SECURITY_POLICIES,
                                   pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_SECURITY_POLICIES_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowDatabases(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  return reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_DATABASES,
                                 pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromShowFunctions(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_FUNCTIONS,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_FUNC_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowIndexes(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_INDEXES,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code =
        reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, ((SValueNode*)pStmt->pDbName)->literal,
                               NULL, PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowStables(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_STABLES,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code =
        reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, ((SValueNode*)pStmt->pDbName)->literal,
                               NULL, PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowStreams(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_STREAMS,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code && pStmt->pDbName != NULL) {
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveDbVgInfoInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser,
                                    ((SValueNode*)pStmt->pDbName)->literal, NULL, PRIV_DB_USE, PRIV_OBJ_DB,
                                    pCxt->pMetaCache);
    }
  }
  return code;
}

static int32_t collectMetaKeyFromShowTables(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_TABLES,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbVgInfoInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal, pCxt->pMetaCache);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code =
        reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, ((SValueNode*)pStmt->pDbName)->literal,
                               NULL, PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowFilesets(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_FILESETS,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbVgInfoInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code =
        reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, ((SValueNode*)pStmt->pDbName)->literal,
                               NULL, PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowTags(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_TAGS,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal,
                                   ((SValueNode*)pStmt->pTbName)->literal, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbVgInfoInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pStmt->pTbName) {
    code = reserveTableVgroupInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal,
                                     ((SValueNode*)pStmt->pTbName)->literal, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowStableTags(SCollectMetaKeyCxt* pCxt, SShowTableTagsStmt* pStmt) {
  return collectMetaKeyFromRealTableImpl(pCxt, ((SValueNode*)pStmt->pDbName)->literal,
                                         ((SValueNode*)pStmt->pTbName)->literal, PRIV_TBL_SELECT, PRIV_OBJ_TBL);
}

static int32_t collectMetaKeyFromShowUsers(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_USERS,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_USER_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowUsersFull(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_USERS_FULL,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_USER_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowRoles(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_ROLES,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_ROLE_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowVstableInherits(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  return reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                 TSDB_INS_TABLE_VSTABLE_INHERITS, pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromShowLicence(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_LICENCES,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_GRANTS_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowVgroups(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_VGROUPS,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    // just to verify whether the database exists
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowTopics(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  return reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_TOPICS,
                                 pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromShowConsumers(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_PERFORMANCE_SCHEMA_DB,
                                         TSDB_PERFS_TABLE_CONSUMERS, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_CONSUMER_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowConnections(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_PERFORMANCE_SCHEMA_DB,
                                         TSDB_PERFS_TABLE_CONNECTIONS, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_CONN_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowQueries(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_PERFORMANCE_SCHEMA_DB, TSDB_PERFS_TABLE_QUERIES,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_QUERY_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowVariables(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  return reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_CONFIGS,
                                 pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromShowDnodeVariables(SCollectMetaKeyCxt* pCxt, SShowDnodeVariablesStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_DNODE_VARIABLES, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDnodeRequiredInCache(pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowVnodes(SCollectMetaKeyCxt* pCxt, SShowVnodesStmt* pStmt) {
  return reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_VNODES,
                                 pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromShowUserPrivileges(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_USER_PRIVILEGES, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_SHOW_PRIVILEGES, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowRolePrivileges(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_ROLE_PRIVILEGES, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_SHOW_PRIVILEGES, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowRoleColPrivileges(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_ROLE_COL_PRIVILEGES, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_SHOW_PRIVILEGES, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowViews(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_VIEWS,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code =
        reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, ((SValueNode*)pStmt->pDbName)->literal,
                               NULL, PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowCompacts(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_COMPACTS,
                                         pCxt->pMetaCache);
  return code;
}

static int32_t collectMetaKeyFromShowScans(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_SCANS,
                                         pCxt->pMetaCache);
  return code;
}

static int32_t collectMetaKeyFromShowBackups(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_BACKUPS,
                                         pCxt->pMetaCache);
  return code;
}

static int32_t collectMetaKeyFromShowRebuilds(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  return reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                 TSDB_INS_TABLE_LAST_CACHE_BUILDS, pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromShowRebuildDetails(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  return reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                 TSDB_INS_TABLE_LAST_CACHE_BUILD_DETAILS, pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromShowCompactDetails(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_COMPACT_DETAILS, pCxt->pMetaCache);
  return code;
}

static int32_t collectMetaKeyFromShowScanDetails(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_SCAN_DETAILS, pCxt->pMetaCache);
  return code;
}

static int32_t collectMetaKeyFromShowSsMigrates(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_SSMIGRATES,
                                         pCxt->pMetaCache);
  return code;
}

static int32_t collectMetaKeyFromShowTokens(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_TOKENS,
                                         pCxt->pMetaCache);
  return code;
}

static int32_t collectMetaKeyFromShowTransactionDetails(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_TRANSACTION_DETAILS, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_TRANS_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowGrantsFull(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_GRANTS_FULL, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_GRANTS_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowGrantsLogs(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_GRANTS_LOGS, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_GRANTS_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowClusterMachines(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_MACHINES,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_GRANTS_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowEncryptions(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  return reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_ENCRYPTIONS,
                                 pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromShowEncryptAlgorithms(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_ENCRYPT_ALGORITHMS, pCxt->pMetaCache);
  return code;
}

static int32_t collectMetaKeyFromShowEncryptStatus(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_ENCRYPT_STATUS, pCxt->pMetaCache);
  return code;
}

static int32_t collectMetaKeyFromShowMounts(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_MOUNTS,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_MOUNT_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowCreateDatabase(SCollectMetaKeyCxt* pCxt, SShowCreateDatabaseStmt* pStmt) {
  int32_t code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL,
                                  PRIV_CM_SHOW_CREATE, PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowCreateTable(SCollectMetaKeyCxt* pCxt, SShowCreateTableStmt* pStmt) {
  SName name = {.type = TSDB_TABLE_NAME_T, .acctId = pCxt->pParseCxt->acctId};
  tstrncpy(name.dbname, pStmt->dbName, TSDB_DB_NAME_LEN);
  tstrncpy(name.tname, pStmt->tableName, TSDB_TABLE_NAME_LEN);
  int32_t code = catalogRemoveTableMeta(pCxt->pParseCxt->pCatalog, &name);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveTableCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  }
  // if (TSDB_CODE_SUCCESS == code) {
  //   code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->tableName,
  //                                 AUTH_TYPE_READ, pCxt->pMetaCache);
  // }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_USE,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->tableName,
                                  PRIV_CM_SHOW_CREATE, PRIV_OBJ_TBL, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowCreateView(SCollectMetaKeyCxt* pCxt, SShowCreateViewStmt* pStmt) {
  SName name = {.type = TSDB_TABLE_NAME_T, .acctId = pCxt->pParseCxt->acctId};
  tstrncpy(name.dbname, pStmt->dbName, TSDB_DB_NAME_LEN);
  tstrncpy(name.tname, pStmt->viewName, TSDB_TABLE_NAME_LEN);
  char dbFName[TSDB_DB_FNAME_LEN];
  (void)tNameGetFullDbName(&name, dbFName);
  int32_t code = catalogRemoveViewMeta(pCxt->pParseCxt->pCatalog, dbFName, 0, pStmt->viewName, 0);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_USE,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveViewUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->viewName,
                                      PRIV_CM_SHOW_CREATE, PRIV_OBJ_VIEW, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->viewName, pCxt->pMetaCache);
  }
  pCxt->pMetaCache->forceFetchViewMeta = true;
  return code;
}

static int32_t collectMetaKeyFromShowCreateRsma(SCollectMetaKeyCxt* pCxt, SShowCreateRsmaStmt* pStmt) {
  int32_t code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL,
                                        PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->rsmaName,
                                  PRIV_CM_SHOW_CREATE, PRIV_OBJ_RSMA, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowCreateStream(SCollectMetaKeyCxt* pCxt, SShowCreateStreamStmt* pStmt) {
  int32_t code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL,
                                        PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->streamName,
                                  PRIV_CM_SHOW_CREATE, PRIV_OBJ_STREAM, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowApps(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_PERFORMANCE_SCHEMA_DB, TSDB_PERFS_TABLE_APPS,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_APPS_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowInstances(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  return reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_PERFORMANCE_SCHEMA_DB, TSDB_PERFS_TABLE_INSTANCES,
                                 pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromShowTransactions(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_PERFORMANCE_SCHEMA_DB, TSDB_PERFS_TABLE_TRANS,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_TRANS_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowTransactionLogs(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_TRANSACTION_LOGS,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_TRANS_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowTransactionOrphans(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                         TSDB_INS_TABLE_TRANSACTION_ORPHANS, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, PRIV_TRANS_SHOW, 0,
                                  pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromDelete(SCollectMetaKeyCxt* pCxt, SDeleteStmt* pStmt) {
  STableNode* pTable = (STableNode*)pStmt->pFromTable;
  int32_t code = collectMetaKeyFromRealTableImpl(pCxt, pTable->dbName, pTable->tableName, PRIV_TBL_DELETE, PRIV_OBJ_TBL);
#ifdef TD_ENTERPRISE
  if (TSDB_CODE_SUCCESS == code && tsFederatedQueryEnable) {
    SRealTableNode* pReal = (SRealTableNode*)pStmt->pFromTable;
    int8_t nSeg = pReal->numPathSegments;
    if (nSeg == 0) nSeg = (pReal->table.dbName[0] != '\0') ? 2 : 1;
    bool isSystemDbDel = (nSeg == 2) && (strcasecmp(pReal->table.dbName, TSDB_INFORMATION_SCHEMA_DB) == 0 ||
                                          strcasecmp(pReal->table.dbName, TSDB_PERFORMANCE_SCHEMA_DB) == 0);
    if (nSeg >= 2 && pReal->table.dbName[0] != '\0' && !isSystemDbDel) {
      code = reserveExtSourceInCache(pReal->table.dbName, pCxt->pMetaCache);
    }
  }
#endif
  return code;
}

static int32_t collectMetaKeyFromInsert(SCollectMetaKeyCxt* pCxt, SInsertStmt* pStmt) {
  STableNode* pTable = (STableNode*)pStmt->pTable;
  int32_t     code =
      collectMetaKeyFromRealTableImpl(pCxt, pTable->dbName, pTable->tableName, PRIV_TBL_INSERT, PRIV_OBJ_TBL);
#ifdef TD_ENTERPRISE
  if (TSDB_CODE_SUCCESS == code && tsFederatedQueryEnable) {
    SRealTableNode* pReal = (SRealTableNode*)pStmt->pTable;
    int8_t nSeg = pReal->numPathSegments;
    if (nSeg == 0) nSeg = (pReal->table.dbName[0] != '\0') ? 2 : 1;
    bool isSystemDbIns = (nSeg == 2) && (strcasecmp(pReal->table.dbName, TSDB_INFORMATION_SCHEMA_DB) == 0 ||
                                           strcasecmp(pReal->table.dbName, TSDB_PERFORMANCE_SCHEMA_DB) == 0);
    if (nSeg >= 2 && pReal->table.dbName[0] != '\0' && !isSystemDbIns) {
      code = reserveExtSourceInCache(pReal->table.dbName, pCxt->pMetaCache);
    }
  }
#endif
  if (TSDB_CODE_SUCCESS == code) {
    code = collectMetaKeyFromQuery(pCxt, pStmt->pQuery);
  }
  return code;
}

static int32_t collectMetaKeyFromShowBlockDist(SCollectMetaKeyCxt* pCxt, SShowTableDistributedStmt* pStmt) {
  SName name = {.type = TSDB_TABLE_NAME_T, .acctId = pCxt->pParseCxt->acctId};
  tstrncpy(name.dbname, pStmt->dbName, TSDB_DB_NAME_LEN);
  tstrncpy(name.tname, pStmt->tableName, TSDB_TABLE_NAME_LEN);
  int32_t code = catalogRemoveTableMeta(pCxt->pParseCxt->pCatalog, &name);
  if (TSDB_CODE_SUCCESS == code) {
    code = collectMetaKeyFromRealTableImpl(pCxt, pStmt->dbName, pStmt->tableName, PRIV_TBL_SELECT, PRIV_OBJ_TBL);
  }
  return code;
}
static int32_t collectMetaKeyFromShowValidateVtable(SCollectMetaKeyCxt* pCxt, SShowValidateVirtualTable* pStmt) {
  // Collect database information
  int32_t code = 0;

  code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                 TSDB_INS_TABLE_VIRTUAL_TABLES_REFERENCING, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code && pStmt->tableName[0] != 0) {
    code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code && pStmt->tableName[0] != 0) {
    code = reserveVStbRefDbsInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbVgInfoInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code && pStmt->tableName[0] != 0) {
    code = reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowSubscriptions(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  return reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_SUBSCRIPTIONS,
                                 pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromCompactDatabase(SCollectMetaKeyCxt* pCxt, SCompactDatabaseStmt* pStmt) {
  int32_t code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_COMPACT,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromRollupDatabase(SCollectMetaKeyCxt* pCxt, SRollupDatabaseStmt* pStmt) {
  int32_t code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_ROLLUP,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromScanDatabase(SCollectMetaKeyCxt* pCxt, SScanDatabaseStmt* pStmt) {
  int32_t code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_SCAN,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromSsmigrateDatabase(SCollectMetaKeyCxt* pCxt, SSsMigrateDatabaseStmt* pStmt) {
  int32_t code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL,
                                  PRIV_DB_SSMIGRATE, PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromTrimDatabase(SCollectMetaKeyCxt* pCxt, STrimDatabaseStmt* pStmt) {
  int32_t code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_TRIM,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromCompactVgroups(SCollectMetaKeyCxt* pCxt, SCompactVgroupsStmt* pStmt) {
  return reserveDbCfgInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal, pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromRollupVgroups(SCollectMetaKeyCxt* pCxt, SRollupVgroupsStmt* pStmt) {
  return reserveDbCfgInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal, pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromScanVgroups(SCollectMetaKeyCxt* pCxt, SScanVgroupsStmt* pStmt) {
  return reserveDbCfgInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal, pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromGrantImpl(SCollectMetaKeyCxt* pCxt, SGrantStmt* pStmt, bool grant) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (pStmt->optrType == TSDB_ALTER_ROLE_ROLE) {
    if (pStmt->roleName[0] == 'S' && pStmt->roleName[1] == 'Y' && pStmt->roleName[2] == 'S') {
      if (strcmp(pStmt->roleName, TSDB_ROLE_SYSDBA) == 0) {
        return reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL,
                                      grant ? PRIV_GRANT_SYSDBA : PRIV_REVOKE_SYSDBA, 0, pCxt->pMetaCache);
      }
      if (strcmp(pStmt->roleName, TSDB_ROLE_SYSSEC) == 0) {
        return reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL,
                                      grant ? PRIV_GRANT_SYSSEC : PRIV_REVOKE_SYSSEC, 0, pCxt->pMetaCache);
      }
      if (strcmp(pStmt->roleName, TSDB_ROLE_SYSAUDIT) == 0) {
        return reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL,
                                      grant ? PRIV_GRANT_SYSAUDIT : PRIV_REVOKE_SYSAUDIT, 0, pCxt->pMetaCache);
      }
    }
  } else if (TSDB_ALTER_ROLE_PRIVILEGES == pStmt->optrType) {
    bool isRealObj = IS_SPECIFIC_OBJ(pStmt->objName);
    if (isRealObj) {
      code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->objName, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code) {
      if (isRealObj && IS_SPECIFIC_OBJ(pStmt->tabName)) {
        if (PRIV_OBJ_TBL == pStmt->privileges.objType) {
          code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->objName, pStmt->tabName, pCxt->pMetaCache);
        } else if (PRIV_OBJ_VIEW == pStmt->privileges.objType || PRIV_OBJ_NONE == pStmt->privileges.objType) {
          code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->objName, pStmt->tabName, pCxt->pMetaCache);
          pCxt->pMetaCache->forceFetchViewMeta = true;
        } else {
          // TODO: other object types
        }
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL,
                                  grant ? PRIV_GRANT_PRIVILEGE : PRIV_REVOKE_PRIVILEGE, 0, pCxt->pMetaCache);
  }

  return code;
}

static int32_t collectMetaKeyFromGrant(SCollectMetaKeyCxt* pCxt, SGrantStmt* pStmt) {
  return collectMetaKeyFromGrantImpl(pCxt, pStmt, true);
}

static int32_t collectMetaKeyFromRevoke(SCollectMetaKeyCxt* pCxt, SRevokeStmt* pStmt) {
  return collectMetaKeyFromGrantImpl(pCxt, (SGrantStmt*)pStmt, false);
}

static int32_t collectMetaKeyFromCreateViewStmt(SCollectMetaKeyCxt* pCxt, SCreateViewStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->viewName, pCxt->pMetaCache);

  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_USE,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL,
                                  PRIV_VIEW_CREATE, PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code && pStmt->orReplace) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->viewName,
                                  PRIV_CM_ALTER, PRIV_OBJ_VIEW, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    if (!pStmt->pQuery ||
        (QUERY_NODE_SELECT_STMT != nodeType(pStmt->pQuery) && QUERY_NODE_SET_OPERATOR != nodeType(pStmt->pQuery))) {
      code = TSDB_CODE_PAR_INVALID_VIEW_QUERY;
    } else {
      code = collectMetaKeyFromQuery(pCxt, pStmt->pQuery);
    }
  }

  return code;
}

static int32_t collectMetaKeyFromDropViewStmt(SCollectMetaKeyCxt* pCxt, SDropViewStmt* pStmt) {
  int32_t code = reserveViewUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName,
                                            pStmt->viewName, PRIV_CM_DROP, PRIV_OBJ_VIEW, pCxt->pMetaCache);
  pCxt->pMetaCache->forceFetchViewMeta = true;
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_USE,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->viewName, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromCreateTSMAStmt(SCollectMetaKeyCxt* pCxt, SCreateTSMAStmt* pStmt) {
  int32_t code;
  if (pStmt->pOptions->recursiveTsma) {
    // if creating recursive tsma, the tablename is tsmaName
    code = reserveTSMAInfoInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
    if (TSDB_CODE_SUCCESS == code) {
      char dstTbName[TSDB_TABLE_NAME_LEN] = {0};
      snprintf(dstTbName, TSDB_TABLE_NAME_LEN, "%s" TSMA_RES_STB_POSTFIX, pStmt->tableName);
      code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->dbName, dstTbName, pCxt->pMetaCache);
      if (TSDB_CODE_SUCCESS == code) {
        code = reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pStmt->dbName, dstTbName, pCxt->pMetaCache);
      }
    }
  } else {
    code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveTableVgroupInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->tableName,
                                    PRIV_TBL_SELECT, PRIV_OBJ_TBL, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL,
                                    PRIV_STREAM_CREATE, PRIV_OBJ_DB, pCxt->pMetaCache);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->tableName,
                                    PRIV_TSMA_CREATE, PRIV_OBJ_TBL, pCxt->pMetaCache);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbVgInfoInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_USE,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_TBL_CREATE,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }

  return code;
}

static int32_t collectMetaKeyFromDropTSMAStmt(SCollectMetaKeyCxt* pCxt, SDropTSMAStmt* pStmt) {
  int32_t code;
  code = reserveTSMAInfoInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tsmaName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbVgInfoInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_USE,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->tsmaName,
                                  PRIV_CM_DROP, PRIV_OBJ_TSMA, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowUsage(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_DISK_USAGE,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbVgInfoInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, ((SValueNode*)pStmt->pDbName)->literal, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code =
        reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, ((SValueNode*)pStmt->pDbName)->literal,
                               NULL, PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowTSMASStmt(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  return reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_TSMAS,
                                 pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromCreateRsmaStmt(SCollectMetaKeyCxt* pCxt, SCreateRsmaStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pStmt->tableName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_USE,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->tableName,
                                  PRIV_TBL_SELECT, PRIV_OBJ_TBL, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->tableName,
                                  PRIV_TBL_INSERT, PRIV_OBJ_TBL, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->tableName,
                                  PRIV_RSMA_CREATE, PRIV_OBJ_TBL, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromDropRsmaStmt(SCollectMetaKeyCxt* pCxt, SDropRsmaStmt* pStmt) {
  int32_t code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, NULL, PRIV_DB_USE,
                                  PRIV_OBJ_DB, pCxt->pMetaCache);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->rsmaName,
                                  PRIV_CM_DROP, PRIV_OBJ_RSMA, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromAlterRsmaStmt(SCollectMetaKeyCxt* pCxt, SAlterRsmaStmt* pStmt) {
  int32_t code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code) {
    code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, pStmt->dbName, pStmt->rsmaName,
                                  PRIV_CM_ALTER, PRIV_OBJ_RSMA, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromShowRsmasStmt(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  return reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_RSMAS,
                                 pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromShowRetentionsStmt(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  return reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_RETENTIONS,
                                 pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromShowRetentionDetailsStmt(SCollectMetaKeyCxt* pCxt, SShowStmt* pStmt) {
  return reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_RETENTION_DETAILS,
                                 pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromShowAlive(SCollectMetaKeyCxt* pCxt, SShowAliveStmt* pStmt) {
  int32_t code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB, TSDB_INS_TABLE_VGROUPS,
                                         pCxt->pMetaCache);
  if (TSDB_CODE_SUCCESS == code && pStmt->dbName[0]) {
    // just to verify whether the database exists
    code = reserveDbCfgInCache(pCxt->pParseCxt->acctId, pStmt->dbName, pCxt->pMetaCache);
  }
  return code;
}

static int32_t collectMetaKeyFromAlterLocalStmt(SCollectMetaKeyCxt* pCxt, SAlterLocalStmt* pStmt) {
  if ('\0' == pStmt->value[0]) {
    char* p = strchr(pStmt->config, ' ');
    if (NULL != p) {
      *p = 0;
      tstrncpy(pStmt->value, p + 1, sizeof(pStmt->value));
    }
  }
  int32_t privType = cfgGetPrivType(tsCfg, pStmt->config, 0);
  return reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, privType, 0,
                                pCxt->pMetaCache);
  return TSDB_CODE_SUCCESS;
}

EPrivType getAlterUserPrivType(const char* pCurrentUser, const SAlterUserStmt* pStmt) {
  EPrivType     privType = PRIV_USER_ALTER;
  SUserOptions* pOptions = pStmt->pUserOptions;
  if ((pOptions->hasPassword) &&
      !(pOptions->hasTotpseed || pOptions->hasEnable || pOptions->hasSysinfo || pOptions->hasIsImport ||
        pOptions->hasChangepass || pOptions->hasCreatedb || pOptions->hasSessionPerUser || pOptions->hasConnectTime ||
        pOptions->hasConnectIdleTime || pOptions->hasCallPerSession || pOptions->hasVnodePerCall ||
        pOptions->hasFailedLoginAttempts || pOptions->hasPasswordLifeTime || pOptions->hasPasswordReuseTime ||
        pOptions->hasPasswordReuseMax || pOptions->hasPasswordLockTime || pOptions->hasPasswordGraceTime ||
        pOptions->hasInactiveAccountTime || pOptions->hasAllowTokenNum || pOptions->pSecurityLevels)) {
    if (pCurrentUser && strncmp(pCurrentUser, pStmt->userName, TSDB_USER_LEN) == 0) {
      privType = PRIV_PASS_ALTER_SELF;
    } else {
      privType = PRIV_PASS_ALTER;
    }
  }
  return privType;
}

static int32_t collectMetaKeyFromAlterUserStmt(SCollectMetaKeyCxt* pCxt, SAlterUserStmt* pStmt) {
  EPrivType privType = getAlterUserPrivType(pCxt->pParseCxt->pUser, pStmt);
  return reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, privType, 0,
                                pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromSysPrivStmt(SCollectMetaKeyCxt* pCxt, EPrivType privType) {
  return reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, NULL, NULL, privType, 0,
                                pCxt->pMetaCache);
}

static int32_t collectMetaKeyFromQuery(SCollectMetaKeyCxt* pCxt, SNode* pStmt) {
  int32_t code = 0;
  SNode*  pOrigStmt = pCxt->pStmt;
  pCxt->pStmt = pStmt;

  switch (nodeType(pStmt)) {
    case QUERY_NODE_SET_OPERATOR:
      code = collectMetaKeyFromSetOperator(pCxt, (SSetOperator*)pStmt);
      break;
    case QUERY_NODE_SELECT_STMT:
      code = collectMetaKeyFromSelect(pCxt, (SSelectStmt*)pStmt);
      break;
    case QUERY_NODE_ALTER_DATABASE_STMT:
      code = collectMetaKeyFromAlterDatabase(pCxt, (SAlterDatabaseStmt*)pStmt);
      break;
    case QUERY_NODE_FLUSH_DATABASE_STMT:
      code = collectMetaKeyFromFlushDatabase(pCxt, (SFlushDatabaseStmt*)pStmt);
      break;
    case QUERY_NODE_CREATE_TABLE_STMT:
      code = collectMetaKeyFromCreateTable(pCxt, (SCreateTableStmt*)pStmt);
      break;
    case QUERY_NODE_CREATE_VIRTUAL_TABLE_STMT:
      code = collectMetaKeyFromCreateVTable(pCxt, (SCreateVTableStmt*)pStmt);
      break;
    case QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT:
      code = collectMetaKeyFromCreateVSubTable(pCxt, (SCreateVSubTableStmt*)pStmt);
      break;
    case QUERY_NODE_CREATE_MULTI_TABLES_STMT:
      code = collectMetaKeyFromCreateMultiTable(pCxt, (SCreateMultiTablesStmt*)pStmt);
      break;
    case QUERY_NODE_CREATE_SUBTABLE_FROM_FILE_CLAUSE:
      code = collectMetaKeyFromCreateSubTableFromFile(pCxt, (SCreateSubTableFromFileClause*)pStmt);
      break;
    case QUERY_NODE_DROP_TABLE_STMT:
      code = collectMetaKeyFromDropTable(pCxt, (SDropTableStmt*)pStmt);
      break;
    case QUERY_NODE_DROP_SUPER_TABLE_STMT:
      code = collectMetaKeyFromDropStable(pCxt, (SDropSuperTableStmt*)pStmt);
      break;
    case QUERY_NODE_DROP_VIRTUAL_TABLE_STMT:
      code = collectMetaKeyFromDropVtable(pCxt, (SDropVirtualTableStmt*)pStmt);
      break;
    case QUERY_NODE_ALTER_TABLE_STMT:
      code = collectMetaKeyFromAlterTable(pCxt, (SAlterTableStmt*)pStmt);
      break;
    case QUERY_NODE_ALTER_SUPER_TABLE_STMT:
      code = collectMetaKeyFromAlterStable(pCxt, (SAlterTableStmt*)pStmt);
      break;
    case QUERY_NODE_ALTER_VIRTUAL_TABLE_STMT:
      code = collectMetaKeyFromAlterVtable(pCxt, (SAlterTableStmt*)pStmt);
      break;
    case QUERY_NODE_USE_DATABASE_STMT:
      code = collectMetaKeyFromUseDatabase(pCxt, (SUseDatabaseStmt*)pStmt);
      break;
#ifdef TD_ENTERPRISE
    case QUERY_NODE_USE_EXT_SOURCE_STMT:
      code = collectMetaKeyFromUseExtSource(pCxt, (SUseExtSourceStmt*)pStmt);
      break;
#endif
    case QUERY_NODE_CREATE_INDEX_STMT:
      code = collectMetaKeyFromCreateIndex(pCxt, (SCreateIndexStmt*)pStmt);
      break;
    case QUERY_NODE_DROP_INDEX_STMT:
      code = collectMetaKeyFromDropIndex(pCxt, (SDropIndexStmt*)pStmt);
      break;
    case QUERY_NODE_CREATE_TOPIC_STMT:
      code = collectMetaKeyFromCreateTopic(pCxt, (SCreateTopicStmt*)pStmt);
      break;
    case QUERY_NODE_SEEK_TOPIC_STMT:
      break;
    case QUERY_NODE_EXPLAIN_STMT:
      code = collectMetaKeyFromExplain(pCxt, (SExplainStmt*)pStmt);
      break;
    case QUERY_NODE_DESCRIBE_STMT:
      code = collectMetaKeyFromDescribe(pCxt, (SDescribeStmt*)pStmt);
      break;
    case QUERY_NODE_COMPACT_DATABASE_STMT:
      code = collectMetaKeyFromCompactDatabase(pCxt, (SCompactDatabaseStmt*)pStmt);
      break;
    case QUERY_NODE_ROLLUP_DATABASE_STMT:
      code = collectMetaKeyFromRollupDatabase(pCxt, (SRollupDatabaseStmt*)pStmt);
      break;
    case QUERY_NODE_SCAN_DATABASE_STMT:
      code = collectMetaKeyFromScanDatabase(pCxt, (SScanDatabaseStmt*)pStmt);
      break;
    case QUERY_NODE_SSMIGRATE_DATABASE_STMT:
      code = collectMetaKeyFromSsmigrateDatabase(pCxt, (SSsMigrateDatabaseStmt*)pStmt);
      break;
    case QUERY_NODE_TRIM_DATABASE_STMT:
      code = collectMetaKeyFromTrimDatabase(pCxt, (STrimDatabaseStmt*)pStmt);
      break;
    case QUERY_NODE_COMPACT_VGROUPS_STMT:
      code = collectMetaKeyFromCompactVgroups(pCxt, (SCompactVgroupsStmt*)pStmt);
      break;
    case QUERY_NODE_ROLLUP_VGROUPS_STMT:
      code = collectMetaKeyFromRollupVgroups(pCxt, (SRollupVgroupsStmt*)pStmt);
      break;
    case QUERY_NODE_SCAN_VGROUPS_STMT:
      code = collectMetaKeyFromScanVgroups(pCxt, (SScanVgroupsStmt*)pStmt);
      break;
    case QUERY_NODE_DESCRIBE_STREAM_STMT:
      code = collectMetaKeyFromCreateStream(pCxt, (SCreateStreamStmt*)((SDescribeStreamStmt*)pStmt)->pCreate);
      break;
    case QUERY_NODE_CREATE_STREAM_STMT:
      code = collectMetaKeyFromCreateStream(pCxt, (SCreateStreamStmt*)pStmt);
      break;
    case QUERY_NODE_RELOAD_STREAM_STMT: {
      const char* db = ((SReloadStreamStmt*)pStmt)->dbName;
      PAR_ERR_RET(reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, db, NULL,
                                         PRIV_DB_USE, PRIV_OBJ_DB, pCxt->pMetaCache));
      code = reserveUserAuthInCache(pCxt->pParseCxt->acctId, pCxt->pParseCxt->pUser, db, NULL,
                                    PRIV_STREAM_CREATE, PRIV_OBJ_DB, pCxt->pMetaCache);
      break;
    }
    case QUERY_NODE_RECALCULATE_STREAM_STMT:
      code = collectMetaKeyFromRecalculateStream(pCxt, (SRecalcStreamStmt*)pStmt);
      break;
    case QUERY_NODE_GRANT_STMT:
      code = collectMetaKeyFromGrant(pCxt, (SGrantStmt*)pStmt);
      break;
    case QUERY_NODE_REVOKE_STMT:
      code = collectMetaKeyFromRevoke(pCxt, (SRevokeStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_DNODES_STMT:
      code = collectMetaKeyFromShowDnodes(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_MNODES_STMT:
      code = collectMetaKeyFromShowMnodes(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_MODULES_STMT:
      code = collectMetaKeyFromShowModules(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_QNODES_STMT:
      code = collectMetaKeyFromShowQnodes(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_SNODES_STMT:
      code = collectMetaKeyFromShowSnodes(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_ANODES_STMT:
      code = collectMetaKeyFromShowAnodes(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_ANODES_FULL_STMT:
      code = collectMetaKeyFromShowAnodesFull(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_BNODES_STMT:
      code = collectMetaKeyFromShowBnodes(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_BACKUP_NODES_STMT:
      code = collectMetaKeyFromShowBackupNodes(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_XNODES_STMT:
      code = collectMetaKeyFromShowXnodes(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_XNODE_TASKS_STMT:
      code = collectMetaKeyFromShowXnodeTasks(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_XNODE_AGENTS_STMT:
      code = collectMetaKeyFromShowXnodeAgents(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_XNODE_JOBS_STMT:
      code = collectMetaKeyFromShowXnodeJobs(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_ARBGROUPS_STMT:
      code = collectMetaKeyFromShowArbGroups(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_CLUSTER_STMT:
      code = collectMetaKeyFromShowCluster(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_SECURITY_POLICIES_STMT:
      code = collectMetaKeyFromShowSecurityPolicies(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_DATABASES_STMT:
      code = collectMetaKeyFromShowDatabases(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_FUNCTIONS_STMT:
      code = collectMetaKeyFromShowFunctions(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_INDEXES_STMT:
      code = collectMetaKeyFromShowIndexes(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_STABLES_STMT:
      code = collectMetaKeyFromShowStables(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_STREAMS_STMT:
      code = collectMetaKeyFromShowStreams(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_TABLES_STMT:
    case QUERY_NODE_SHOW_VTABLES_STMT:
      code = collectMetaKeyFromShowTables(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_FILESETS_STMT:
      code = collectMetaKeyFromShowFilesets(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_TAGS_STMT:
      code = collectMetaKeyFromShowTags(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_TABLE_TAGS_STMT:
      code = collectMetaKeyFromShowStableTags(pCxt, (SShowTableTagsStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_USERS_STMT:
      code = collectMetaKeyFromShowUsers(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_USERS_FULL_STMT:
      code = collectMetaKeyFromShowUsersFull(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_ROLES_STMT:
      code = collectMetaKeyFromShowRoles(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_LICENCES_STMT:
      code = collectMetaKeyFromShowLicence(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_VGROUPS_STMT:
      code = collectMetaKeyFromShowVgroups(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_TOPICS_STMT:
      code = collectMetaKeyFromShowTopics(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_CONSUMERS_STMT:
      code = collectMetaKeyFromShowConsumers(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_CONNECTIONS_STMT:
      code = collectMetaKeyFromShowConnections(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_QUERIES_STMT:
      code = collectMetaKeyFromShowQueries(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_VARIABLES_STMT:
      code = collectMetaKeyFromShowVariables(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_DNODE_VARIABLES_STMT:
      code = collectMetaKeyFromShowDnodeVariables(pCxt, (SShowDnodeVariablesStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_VNODES_STMT:
      code = collectMetaKeyFromShowVnodes(pCxt, (SShowVnodesStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_USER_PRIVILEGES_STMT:
      code = collectMetaKeyFromShowUserPrivileges(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_ROLE_PRIVILEGES_STMT:
      code = collectMetaKeyFromShowRolePrivileges(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_ROLE_COL_PRIVILEGES_STMT:
      code = collectMetaKeyFromShowRoleColPrivileges(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_VIEWS_STMT:
      code = collectMetaKeyFromShowViews(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_COMPACTS_STMT:
      code = collectMetaKeyFromShowCompacts(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_BACKUPS_STMT:
      code = collectMetaKeyFromShowBackups(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_SCANS_STMT:
      code = collectMetaKeyFromShowScans(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_COMPACT_DETAILS_STMT:
      code = collectMetaKeyFromShowCompactDetails(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_REBUILDS_STMT:
      code = collectMetaKeyFromShowRebuilds(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_REBUILD_DETAILS_STMT:
      code = collectMetaKeyFromShowRebuildDetails(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_SCAN_DETAILS_STMT:
      code = collectMetaKeyFromShowScanDetails(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_SSMIGRATES_STMT:
      code = collectMetaKeyFromShowSsMigrates(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_TOKENS_STMT:
      code = collectMetaKeyFromShowTokens(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_TRANSACTION_DETAILS_STMT:
      code = collectMetaKeyFromShowTransactionDetails(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_GRANTS_FULL_STMT:
      code = collectMetaKeyFromShowGrantsFull(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_GRANTS_LOGS_STMT:
      code = collectMetaKeyFromShowGrantsLogs(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_CLUSTER_MACHINES_STMT:
      code = collectMetaKeyFromShowClusterMachines(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_ENCRYPTIONS_STMT:
      code = collectMetaKeyFromShowEncryptions(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_ENCRYPT_ALGORITHMS_STMT:
      code = collectMetaKeyFromShowEncryptAlgorithms(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_ENCRYPT_STATUS_STMT:
      code = collectMetaKeyFromShowEncryptStatus(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_MOUNTS_STMT:
      code = collectMetaKeyFromShowMounts(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_CREATE_DATABASE_STMT:
      code = collectMetaKeyFromShowCreateDatabase(pCxt, (SShowCreateDatabaseStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_CREATE_TABLE_STMT:
    case QUERY_NODE_SHOW_CREATE_VTABLE_STMT:
    case QUERY_NODE_SHOW_CREATE_STABLE_STMT:
      code = collectMetaKeyFromShowCreateTable(pCxt, (SShowCreateTableStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_CREATE_VIEW_STMT:
      code = collectMetaKeyFromShowCreateView(pCxt, (SShowCreateViewStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_CREATE_RSMA_STMT:
      code = collectMetaKeyFromShowCreateRsma(pCxt, (SShowCreateRsmaStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_CREATE_STREAM_STMT:
      code = collectMetaKeyFromShowCreateStream(pCxt, (SShowCreateStreamStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_APPS_STMT:
      code = collectMetaKeyFromShowApps(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_INSTANCES_STMT:
      code = collectMetaKeyFromShowInstances(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_TRANSACTIONS_STMT:
      code = collectMetaKeyFromShowTransactions(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_TRANSACTION_LOGS_STMT:
      code = collectMetaKeyFromShowTransactionLogs(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_TRANSACTION_ORPHANS_STMT:
      code = collectMetaKeyFromShowTransactionOrphans(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_USAGE_STMT:
      code = collectMetaKeyFromShowUsage(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_DELETE_STMT:
      code = collectMetaKeyFromDelete(pCxt, (SDeleteStmt*)pStmt);
      break;
    case QUERY_NODE_INSERT_STMT:
      code = collectMetaKeyFromInsert(pCxt, (SInsertStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_TABLE_DISTRIBUTED_STMT:
      code = collectMetaKeyFromShowBlockDist(pCxt, (SShowTableDistributedStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_VALIDATE_VTABLE_STMT:
      code = collectMetaKeyFromShowValidateVtable(pCxt, (SShowValidateVirtualTable*)pStmt);
      break;
    case QUERY_NODE_SHOW_VSTABLE_INHERITS_STMT:
      code = collectMetaKeyFromShowVstableInherits(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_CPU_ALLOCATION_STMT:
      code = collectMetaKeyFromShowCpuAllocation(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_SUBSCRIPTIONS_STMT:
      code = collectMetaKeyFromShowSubscriptions(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_CREATE_VIEW_STMT:
      code = collectMetaKeyFromCreateViewStmt(pCxt, (SCreateViewStmt*)pStmt);
      break;
    case QUERY_NODE_DROP_VIEW_STMT:
      code = collectMetaKeyFromDropViewStmt(pCxt, (SDropViewStmt*)pStmt);
      break;
    case QUERY_NODE_CREATE_TSMA_STMT:
      code = collectMetaKeyFromCreateTSMAStmt(pCxt, (SCreateTSMAStmt*)pStmt);
      break;
    case QUERY_NODE_DROP_TSMA_STMT:
      code = collectMetaKeyFromDropTSMAStmt(pCxt, (SDropTSMAStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_TSMAS_STMT:
      code = collectMetaKeyFromShowTSMASStmt(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_CREATE_RSMA_STMT:
      code = collectMetaKeyFromCreateRsmaStmt(pCxt, (SCreateRsmaStmt*)pStmt);
      break;
    case QUERY_NODE_DROP_RSMA_STMT:
      code = collectMetaKeyFromDropRsmaStmt(pCxt, (SDropRsmaStmt*)pStmt);
      break;
    case QUERY_NODE_ALTER_RSMA_STMT:
      code = collectMetaKeyFromAlterRsmaStmt(pCxt, (SAlterRsmaStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_RSMAS_STMT:
      code = collectMetaKeyFromShowRsmasStmt(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_RETENTIONS_STMT:
      code = collectMetaKeyFromShowRetentionsStmt(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_RETENTION_DETAILS_STMT:
      code = collectMetaKeyFromShowRetentionDetailsStmt(pCxt, (SShowStmt*)pStmt);
      break;
    case QUERY_NODE_SHOW_DB_ALIVE_STMT:
    case QUERY_NODE_SHOW_CLUSTER_ALIVE_STMT:
      code = collectMetaKeyFromShowAlive(pCxt, (SShowAliveStmt*)pStmt);
      break;
    case QUERY_NODE_CREATE_DATABASE_STMT:
      code = collectMetaKeyFromCreateDatabase(pCxt, (SCreateDatabaseStmt*)pStmt);
      break;
    case QUERY_NODE_DROP_DATABASE_STMT:
      code = collectMetaKeyFromDropDatabase(pCxt, (SDropDatabaseStmt*)pStmt);
      break;
    case QUERY_NODE_BALANCE_VGROUP_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_VG_BALANCE);
      break;
    case QUERY_NODE_BALANCE_VGROUP_LEADER_DATABASE_STMT:
    case QUERY_NODE_BALANCE_VGROUP_LEADER_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_VG_BALANCE_LEADER);
      break;
    case QUERY_NODE_MERGE_VGROUP_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_VG_MERGE);
      break;
    case QUERY_NODE_SPLIT_VGROUP_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_VG_SPLIT);
      break;
    case QUERY_NODE_REDISTRIBUTE_VGROUP_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_VG_REDISTRIBUTE);
      break;
    case QUERY_NODE_CREATE_FUNCTION_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_FUNC_CREATE);
      break;
    case QUERY_NODE_DROP_FUNCTION_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_FUNC_DROP);
      break;
    case QUERY_NODE_CREATE_MOUNT_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_MOUNT_CREATE);
      break;
    case QUERY_NODE_DROP_MOUNT_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_MOUNT_DROP);
      break;
    case QUERY_NODE_CREATE_ROLE_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_ROLE_CREATE);
      break;
    case QUERY_NODE_DROP_ROLE_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_ROLE_DROP);
      break;
    case QUERY_NODE_CREATE_USER_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_USER_CREATE);
      break;
    case QUERY_NODE_ALTER_USER_STMT:
      code = collectMetaKeyFromAlterUserStmt(pCxt, (SAlterUserStmt*)pStmt);
      break;
    case QUERY_NODE_DROP_USER_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_USER_DROP);
      break;
    case QUERY_NODE_ALTER_LOCAL_STMT:
      return collectMetaKeyFromAlterLocalStmt(pCxt, (SAlterLocalStmt*)pStmt);
    case QUERY_NODE_SET_TIMEZONE_STMT:
    case QUERY_NODE_SET_FIRST_DAY_OF_WEEK_STMT:
      return TSDB_CODE_SUCCESS;
    case QUERY_NODE_CREATE_DNODE_STMT:
    case QUERY_NODE_CREATE_MNODE_STMT:
    case QUERY_NODE_CREATE_QNODE_STMT:
    case QUERY_NODE_CREATE_SNODE_STMT:
    case QUERY_NODE_CREATE_BNODE_STMT:
    case QUERY_NODE_CREATE_ANODE_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_NODE_CREATE);
      break;
    case QUERY_NODE_DROP_DNODE_STMT:
    case QUERY_NODE_DROP_MNODE_STMT:
    case QUERY_NODE_DROP_QNODE_STMT:
    case QUERY_NODE_DROP_SNODE_STMT:
    case QUERY_NODE_DROP_BNODE_STMT:
    case QUERY_NODE_DROP_ANODE_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_NODE_DROP);
      break;
    case QUERY_NODE_KILL_TRANSACTION_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_TRANS_KILL);
      break;
    case QUERY_NODE_KILL_QUERY_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_QUERY_KILL);
      break;
    case QUERY_NODE_KILL_CONNECTION_STMT:
      code = collectMetaKeyFromSysPrivStmt(pCxt, PRIV_CONN_KILL);
      break;
#ifdef TD_ENTERPRISE
    case QUERY_NODE_ALTER_EXT_SOURCE_STMT: {
      // Pre-fetch the existing source metadata so that translateAlterExtSource
      // can retrieve its EExtSourceType for OPTIONS key validation.
      SAlterExtSourceStmt* pAlt = (SAlterExtSourceStmt*)pStmt;
      if (tsFederatedQueryEnable) {
        code = reserveExtSourceInCache(pAlt->sourceName, pCxt->pMetaCache);
      }
      break;
    }
    case QUERY_NODE_SHOW_EXT_SOURCES_STMT:
      // Pre-fetch ins_ext_sources system table metadata so that the rewritten
      // SELECT * FROM information_schema.ins_ext_sources can be translated.
      code = reserveTableMetaInCache(pCxt->pParseCxt->acctId, TSDB_INFORMATION_SCHEMA_DB,
                                     TSDB_INS_TABLE_EXT_SOURCES, pCxt->pMetaCache);
      break;
    case QUERY_NODE_DESCRIBE_EXT_SOURCE_STMT:
      // Pre-fetch the external source info so the rewrite can populate the stmt
      // (LOCAL execution  -  no SELECT rewrite, no ins_ext_sources table meta needed).
      if (tsFederatedQueryEnable) {
        SDescribeExtSourceStmt* pDescStmt = (SDescribeExtSourceStmt*)pStmt;
        code = reserveExtSourceInCache(pDescStmt->sourceName, pCxt->pMetaCache);
      }
      break;
    case QUERY_NODE_SHOW_EXT_SOURCE_CAPABILITY_STMT:
      // Pre-fetch external source info so rewrite can clone capability snapshot
      // into the statement for local execution.
      if (tsFederatedQueryEnable) {
        SShowExtSourceCapabilityStmt* pCapStmt = (SShowExtSourceCapabilityStmt*)pStmt;
        code = reserveExtSourceInCache(pCapStmt->sourceName, pCxt->pMetaCache);
      }
      break;
#endif
    default:
      break;
  }

  pCxt->pStmt = pOrigStmt;

  return code;
}

int32_t collectMetaKey(SParseContext* pParseCxt, SQuery* pQuery, SParseMetaCache* pMetaCache) {
  pMetaCache->cqSourceBinding = pParseCxt->cqSourceBinding || NULL != pParseCxt->pCqContext;
  SCollectMetaKeyCxt cxt = {.pParseCxt = pParseCxt, .pMetaCache = pMetaCache, .pStmt = pQuery->pRoot};
  return collectMetaKeyFromQuery(&cxt, pQuery->pRoot);
}

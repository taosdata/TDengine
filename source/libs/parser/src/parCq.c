#include "parInt.h"
#include "extConnector.h"
#include "tglobal.h"

typedef struct SCqBindingWalker {
  SParseContext* pParseCxt;
  int32_t parentBindingId;
  int32_t code;
  const SCqDefinition* expected;
  int32_t cursor;
  validateCqExternalBindingFn validateExternal;
  void* context;
} SCqBindingWalker;

static int32_t cqAppendNameSegment(char* pOutput, size_t capacity, const char* pSegment) {
  size_t length = strlen(pOutput);
  size_t required = length + (length != 0) + 2;
  for (const char* pChar = pSegment; *pChar != '\0'; ++pChar) required += *pChar == '`' ? 2 : 1;
  if (required >= capacity) return TSDB_CODE_PAR_NAME_OR_PASSWD_TOO_LONG;
  if (length != 0) pOutput[length++] = '.';
  pOutput[length++] = '`';
  for (const char* pChar = pSegment; *pChar != '\0'; ++pChar) {
    pOutput[length++] = *pChar;
    if (*pChar == '`') pOutput[length++] = '`';
  }
  pOutput[length++] = '`';
  pOutput[length] = '\0';
  return TSDB_CODE_SUCCESS;
}

static int32_t cqBindRealTable(SCqBindingWalker* pWalker, SRealTableNode* pTable) {
  SCqDefinition* pDefinition = pWalker->pParseCxt->pCqContext->pDefinition;
  SCqSourceBinding binding = {0};
  binding.bindingId = taosArrayGetSize(pDefinition->sourceBindings) + 1;
  binding.parentBindingId = pWalker->parentBindingId;
  const SCqSourceBinding* expected = NULL;
  if (pWalker->expected != NULL) {
    while (pWalker->cursor < taosArrayGetSize(pWalker->expected->sourceBindings)) {
      const SCqSourceBinding* candidate = taosArrayGet(pWalker->expected->sourceBindings, pWalker->cursor++);
      if (candidate->parentBindingId == pWalker->parentBindingId) {
        expected = candidate;
        binding.bindingId = candidate->bindingId;
        break;
      }
    }
    if (expected == NULL) return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  if (binding.bindingId > CQ_MAX_SOURCE_BINDINGS) return TSDB_CODE_PAR_TOO_MANY_COLUMNS;
  int32_t length = 0;
  if (binding.parentBindingId != 0) {
    const SCqSourceBinding* pParent = taosArrayGet(pDefinition->sourceBindings, binding.parentBindingId - 1);
    if (NULL == pParent) return TSDB_CODE_TMQ_CQ_STALE_STATE;
    length = snprintf(binding.syntaxPath, sizeof(binding.syntaxPath), "%s/d/%d", pParent->syntaxPath, binding.bindingId);
  } else {
    length = snprintf(binding.syntaxPath, sizeof(binding.syntaxPath), "q/%d", binding.bindingId);
  }
  if (length < 0 || length >= sizeof(binding.syntaxPath)) return TSDB_CODE_PAR_NAME_OR_PASSWD_TOO_LONG;
  if (pTable->numPathSegments >= 3) {
    PAR_ERR_RET(cqAppendNameSegment(binding.originalName, sizeof(binding.originalName), pTable->extSeg[0]));
    PAR_ERR_RET(cqAppendNameSegment(binding.originalName, sizeof(binding.originalName), pTable->extSeg[1]));
    if (pTable->numPathSegments == 4) {
      PAR_ERR_RET(cqAppendNameSegment(binding.originalName, sizeof(binding.originalName), pTable->extSeg[2]));
    }
  } else if (pTable->numPathSegments == 2) {
    PAR_ERR_RET(cqAppendNameSegment(binding.originalName, sizeof(binding.originalName), pTable->table.dbName));
  }
  PAR_ERR_RET(cqAppendNameSegment(binding.originalName, sizeof(binding.originalName), pTable->table.tableName));
  if (expected != NULL) {
    if (strcmp(binding.originalName, expected->originalName) != 0 ||
        strcmp(binding.syntaxPath, expected->syntaxPath) != 0 ||
        strcmp(pTable->table.tableName, expected->table) != 0) return TSDB_CODE_TMQ_CQ_STALE_STATE;
    if (expected->sourceKind == CQ_SOURCE_EXTERNAL_TABLE) {
      const char* source = pTable->numPathSegments >= 3 ? pTable->extSeg[0]
                              : pTable->numPathSegments == 2 ? pTable->table.dbName
                              : pWalker->pParseCxt->currentExtSource[0] != '\0'
                                  ? pWalker->pParseCxt->currentExtSource
                                  : pWalker->pParseCxt->db;
      if (source == NULL || strcasecmp(source, expected->sourceName) != 0) {
        return TSDB_CODE_TMQ_CQ_STALE_STATE;
      }
      if (pWalker->validateExternal != NULL) {
        PAR_ERR_RET(pWalker->validateExternal(pTable, pWalker->pParseCxt, expected, pWalker->context));
      }
    } else {
      if (pTable->numPathSegments >= 3) return TSDB_CODE_TMQ_CQ_STALE_STATE;
      const char* database = pTable->numPathSegments == 2 ? pTable->table.dbName : pWalker->pParseCxt->db;
      char fullDatabase[TSDB_DB_FNAME_LEN] = {0};
      snprintf(fullDatabase, sizeof(fullDatabase), "%d.%s", pWalker->pParseCxt->acctId,
               database == NULL ? "" : database);
      if (strcmp(fullDatabase, expected->database) != 0) return TSDB_CODE_TMQ_CQ_STALE_STATE;
    }
    pTable->cqBindingId = expected->bindingId;
    return 0;
  }
  if (NULL == taosArrayPush(pDefinition->sourceBindings, &binding)) return terrno;
  pTable->cqBindingId = binding.bindingId;
  return TSDB_CODE_SUCCESS;
}

static EDealRes cqBindSourceWalker(SNode* pNode, void* pContext) {
  SCqBindingWalker* pWalker = pContext;
  if (pWalker->code != TSDB_CODE_SUCCESS) return DEAL_RES_ERROR;
  switch (nodeType(pNode)) {
    case QUERY_NODE_REAL_TABLE:
      pWalker->code = cqBindRealTable(pWalker, (SRealTableNode*)pNode);
      break;
    case QUERY_NODE_SELECT_STMT: {
      SSelectStmt* pSelect = (SSelectStmt*)pNode;
      nodesWalkSelectStmt(pSelect, SQL_CLAUSE_FROM, cqBindSourceWalker, pWalker);
      nodesWalkExpr(pSelect->pRange, cqBindSourceWalker, pWalker);
      break;
    }
    case QUERY_NODE_SET_OPERATOR: {
      SSetOperator* pSet = (SSetOperator*)pNode;
      for (int32_t index = 0; index < setOperatorChildCount(pSet); ++index) {
        nodesWalkExpr(setOperatorChildAt(pSet, index), cqBindSourceWalker, pWalker);
      }
      nodesWalkExprs(pSet->pOrderByList, cqBindSourceWalker, pWalker);
      break;
    }
    case QUERY_NODE_TEMP_TABLE:
      nodesWalkExpr(((STempTableNode*)pNode)->pSubquery, cqBindSourceWalker, pWalker);
      break;
    case QUERY_NODE_TIME_ALIGN_TABLE: {
      STimeAlignTableNode* pAlign = (STimeAlignTableNode*)pNode;
      if (NULL == pAlign->pRealTableNode) {
        pWalker->code = nodesMakeNode(QUERY_NODE_REAL_TABLE, &pAlign->pRealTableNode);
        if (pWalker->code != TSDB_CODE_SUCCESS) break;
        SRealTableNode* pReal = (SRealTableNode*)pAlign->pRealTableNode;
        tstrncpy(pReal->table.dbName, pAlign->dbName, sizeof(pReal->table.dbName));
        tstrncpy(pReal->table.tableName, pAlign->tbName, sizeof(pReal->table.tableName));
        pReal->numPathSegments = pAlign->dbName[0] == '\0' ? 1 : 2;
      }
      nodesWalkExpr(pAlign->pRealTableNode, cqBindSourceWalker, pWalker);
      break;
    }
    default:
      return DEAL_RES_CONTINUE;
  }
  return pWalker->code == TSDB_CODE_SUCCESS ? DEAL_RES_IGNORE_CHILD : DEAL_RES_ERROR;
}

int32_t cqBindQuerySources(SParseContext* pParseCxt, SNode* pQuery, int32_t parentBindingId) {
  if (NULL == pParseCxt->pCqContext) return TSDB_CODE_SUCCESS;
  SCqBindingWalker walker = {.pParseCxt = pParseCxt, .parentBindingId = parentBindingId};
  if (pParseCxt->pCqContext->mode == CQ_QUERY_EXECUTE) {
    walker.expected = pParseCxt->pCqContext->pDefinition;
  }
  nodesWalkExpr(pQuery, cqBindSourceWalker, &walker);
  return walker.code;
}

int32_t qValidateCqSourceBindings(const SCqDefinition* definition, const char* sql, const char* database,
                                  int32_t accountId, int32_t parentBindingId,
                                  validateCqExternalBindingFn validateExternal, void* validatorContext) {
  if (definition == NULL || sql == NULL) return TSDB_CODE_INVALID_PARA;
  char* normalized = taosMemoryMalloc(strlen(sql) + 1);
  if (normalized == NULL) return terrno;
  strntolower(normalized, sql, strlen(sql));
  const char* localDatabase = database == NULL ? NULL : strchr(database, '.');
  localDatabase = localDatabase == NULL ? database : localDatabase + 1;
  char error[512] = {0};
  SCqParseContext cqContext = {.mode = CQ_QUERY_ANALYSE, .pDefinition = (SCqDefinition*)definition};
  SParseContext parseContext = {.acctId = accountId, .db = localDatabase, .pSql = normalized,
                                .pOriginalSql = sql, .sqlLen = strlen(sql), .pMsg = error, .msgLen = sizeof(error),
                                .pCqContext = &cqContext};
  tstrncpy(parseContext.currentExtSource, definition->externalSource, sizeof(parseContext.currentExtSource));
  tstrncpy(parseContext.currentExtNs1, definition->externalNs1, sizeof(parseContext.currentExtNs1));
  tstrncpy(parseContext.currentExtNs2, definition->externalNs2, sizeof(parseContext.currentExtNs2));
  SQuery* query = NULL;
  int32_t code = parse(&parseContext, &query);
  if (code == 0 && nodeType(query->pRoot) != QUERY_NODE_SELECT_STMT &&
      nodeType(query->pRoot) != QUERY_NODE_SET_OPERATOR) code = TSDB_CODE_TMQ_CQ_STALE_STATE;
  if (code == 0) {
    SCqBindingWalker walker = {.pParseCxt = &parseContext,
                               .parentBindingId = parentBindingId,
                               .expected = definition,
                               .validateExternal = validateExternal,
                               .context = validatorContext};
    nodesWalkExpr(query->pRoot, cqBindSourceWalker, &walker);
    code = walker.code;
    for (int32_t index = walker.cursor; code == 0 && index < taosArrayGetSize(definition->sourceBindings); ++index) {
      const SCqSourceBinding* binding = taosArrayGet(definition->sourceBindings, index);
      if (binding->parentBindingId == parentBindingId) code = TSDB_CODE_TMQ_CQ_STALE_STATE;
    }
  }
  parserDebug("CQ source syntax validation, parent:%d, result:%s", parentBindingId, tstrerror(code));
  qDestroyQuery(query);
  taosMemoryFree(normalized);
  return code;
}

int32_t qValidateCqExecutionLocalBinding(const SCqSourceBinding* binding, int8_t sourceKind, int64_t dbUid,
                                         int64_t tableUid, int64_t suid, int8_t tableType,
                                         const char* database, const char* table) {
  if (binding == NULL || database == NULL || table == NULL) return TSDB_CODE_INVALID_PARA;
  if (binding->sourceKind != sourceKind || binding->dbUid != dbUid || binding->tableUid != tableUid ||
      binding->suid != suid || binding->tableType != tableType ||
      strcmp(binding->database, database) != 0 || strcmp(binding->table, table) != 0) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t qValidateCqExecutionExternalBinding(const SCqSourceBinding* binding, int64_t sourceInstanceId,
                                            const char* sourceName, const char* database, const char* schema,
                                            const char* table) {
  if (binding == NULL || sourceName == NULL || database == NULL || schema == NULL || table == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (binding->sourceKind != CQ_SOURCE_EXTERNAL_TABLE ||
      binding->sourceInstanceId != sourceInstanceId || strcmp(binding->sourceName, sourceName) != 0 ||
      strcmp(binding->database, database) != 0 || strcmp(binding->schema, schema) != 0 ||
      strcmp(binding->table, table) != 0) {
    return TSDB_CODE_TMQ_CQ_STALE_STATE;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t cqRecordExternalSource(SParseContext* pParseCxt, SRealTableNode* pTable,
                               const SExtSourceInfo* pSource, const SExtTableNode* pExternal) {
  SCqParseContext* pCq = pParseCxt->pCqContext;
  if (NULL == pCq || pCq->dynamicSourceExpansion) return TSDB_CODE_SUCCESS;
  if (pSource->sourceInstanceId == 0) return TSDB_CODE_TMQ_CQ_NOT_SUPPORTED;
  if (pTable->cqBindingId == 0) {
    if (pCq->mode == CQ_QUERY_EXECUTE) return TSDB_CODE_TMQ_CQ_STALE_STATE;
    PAR_ERR_RET(cqBindQuerySources(pParseCxt, (SNode*)pTable, pCq->parentBindingId));
  }
  SCqSourceBinding* pBinding = taosArrayGet(pCq->pDefinition->sourceBindings, pTable->cqBindingId - 1);
  if (NULL == pBinding) return TSDB_CODE_TMQ_CQ_STALE_STATE;
  const char* remoteTable = pExternal->remoteTableName[0] ? pExternal->remoteTableName : pExternal->table.tableName;
  if (pCq->mode == CQ_QUERY_EXECUTE) {
    if (qValidateCqExecutionExternalBinding(pBinding, pSource->sourceInstanceId, pExternal->sourceName,
                                            pExternal->table.dbName, pExternal->schemaName, remoteTable) != 0) {
      parserError("QID:0x%" PRIx64 " CQ execution external source identity changed, binding:%d",
                  pParseCxt->requestId, pBinding->bindingId);
      return TSDB_CODE_TMQ_CQ_STALE_STATE;
    }
    parserDebug("QID:0x%" PRIx64 " CQ execution external source identity verified, binding:%d",
                pParseCxt->requestId, pBinding->bindingId);
    return TSDB_CODE_SUCCESS;
  }
  pBinding->sourceKind = CQ_SOURCE_EXTERNAL_TABLE;
  pBinding->sourceInstanceId = pSource->sourceInstanceId;
  tstrncpy(pBinding->sourceName, pExternal->sourceName, sizeof(pBinding->sourceName));
  tstrncpy(pBinding->database, pExternal->table.dbName, sizeof(pBinding->database));
  tstrncpy(pBinding->schema, pExternal->schemaName, sizeof(pBinding->schema));
  tstrncpy(pBinding->table, remoteTable, sizeof(pBinding->table));
  parserDebug("QID:0x%" PRIx64 " CQ external source bound, binding:%d, instance:%" PRId64,
              pParseCxt->requestId, pBinding->bindingId, pBinding->sourceInstanceId);
  return TSDB_CODE_SUCCESS;
}

static int32_t cqParseInteger(const char* pLiteral, int64_t* pValue, const char** ppEnd) {
  if (NULL == pLiteral || !isdigit((unsigned char)*pLiteral)) return TSDB_CODE_TMQ_CQ_INVALID_TIME;
  int64_t value = 0;
  const char* pEnd = pLiteral;
  while (isdigit((unsigned char)*pEnd)) {
    int32_t digit = *pEnd++ - '0';
    if (value > (INT64_MAX - digit) / 10) return TSDB_CODE_TMQ_CQ_TIME_OVERFLOW;
    value = value * 10 + digit;
  }
  if (NULL == ppEnd && *pEnd != '\0') return TSDB_CODE_TMQ_CQ_INVALID_TIME;
  if (NULL != ppEnd) *ppEnd = pEnd;
  *pValue = value;
  return TSDB_CODE_SUCCESS;
}

static int32_t cqParseOptionTime(const SValueNode* pValue, SParseContext* pContext, int8_t precision, int64_t* pTime) {
  SCqTimeInput input = {0};
  if (IS_VAR_DATA_TYPE(pValue->node.resType.type)) {
    input.type = CQ_TIME_INPUT_STRING;
    input.string = pValue->literal;
  } else {
    input.type = CQ_TIME_INPUT_MILLISECONDS;
    PAR_ERR_RET(cqParseInteger(pValue->literal, &input.milliseconds, NULL));
  }
  return cqParseTimeInput(&input, precision, pContext->timezone, pTime);
}

static int32_t cqCompleteDefinition(SParseContext* pContext, SCreateTopicStmt* pStmt, SCqDefinition* pDefinition) {
  const SCqTopicOptions* pOptions = pStmt->pCqOptions;
  PAR_ERR_RET(cqParseOptionTime((SValueNode*)pOptions->pStart, pContext, pDefinition->precision, &pDefinition->start));
  pDefinition->hasEnd = NULL != pOptions->pEnd;
  if (pDefinition->hasEnd) {
    PAR_ERR_RET(cqParseOptionTime((SValueNode*)pOptions->pEnd, pContext, pDefinition->precision, &pDefinition->end));
  }
  int64_t seconds = 0;
  PAR_ERR_RET(cqParseInteger(((SValueNode*)pOptions->pDelay)->literal, &seconds, NULL));
  PAR_ERR_RET(cqDelaySecondsToTicks(seconds, pDefinition->precision, &pDefinition->delayTicks));
  const char* pUnit = NULL;
  PAR_ERR_RET(cqParseInteger(((SValueNode*)pOptions->pInterval)->literal, &pDefinition->intervalValue, &pUnit));
  if (*pUnit != '\0' && pUnit[1] != '\0') return TSDB_CODE_TMQ_CQ_INVALID_TIME;
  pDefinition->intervalUnit = *pUnit == '\0' ? 'a' : *pUnit;
  tstrncpy(pDefinition->creationDb, NULL == pContext->db ? "" : pContext->db, sizeof(pDefinition->creationDb));
  tstrncpy(pDefinition->externalSource, pContext->currentExtSource, sizeof(pDefinition->externalSource));
  tstrncpy(pDefinition->externalNs1, pContext->currentExtNs1, sizeof(pDefinition->externalNs1));
  tstrncpy(pDefinition->externalNs2, pContext->currentExtNs2, sizeof(pDefinition->externalNs2));
  tstrncpy(pDefinition->timezoneName, pContext->timezoneName[0] ? pContext->timezoneName : tsTimezoneStr,
           sizeof(pDefinition->timezoneName));
  pDefinition->firstDayOfWeek = pContext->firstDayOfWeek < 0 ? tsFirstDayOfWeek : pContext->firstDayOfWeek;
  tstrncpy(pDefinition->charset, taosConvCharset(pContext->charsetCxt), sizeof(pDefinition->charset));
  pDefinition->querySql = taosStrdup(pStmt->pQuerySql);
  if (NULL == pDefinition->querySql) return terrno;
  for (int32_t index = 0; index < taosArrayGetSize(pDefinition->sourceBindings); ++index) {
    const SCqSourceBinding* pBinding = taosArrayGet(pDefinition->sourceBindings, index);
    if (pBinding->sourceKind != CQ_SOURCE_LOCAL_TABLE && pBinding->sourceKind != CQ_SOURCE_LOCAL_VIEW) continue;
    if (pDefinition->ownerDb[0] == '\0') {
      tstrncpy(pDefinition->ownerDb, pBinding->database, sizeof(pDefinition->ownerDb));
      pDefinition->ownerDbUid = pBinding->dbUid;
    }
    bool exists = false;
    for (int32_t dbIndex = 0; dbIndex < taosArrayGetSize(pDefinition->databaseDependencies); ++dbIndex) {
      const SCqDatabaseDependency* pDependency = taosArrayGet(pDefinition->databaseDependencies, dbIndex);
      if (strcmp(pBinding->database, pDependency->database) == 0) {
        if (pDependency->dbUid != pBinding->dbUid) return TSDB_CODE_TMQ_CQ_STALE_STATE;
        exists = true;
        break;
      }
    }
    if (!exists) {
      SCqDatabaseDependency dependency = {.dbUid = pBinding->dbUid};
      tstrncpy(dependency.database, pBinding->database, sizeof(dependency.database));
      if (NULL == taosArrayPush(pDefinition->databaseDependencies, &dependency)) return terrno;
    }
  }
  return cqValidateDefinition(pDefinition, pContext->timezone);
}

static void cqFreeTableSnapshot(void* pValue) { queryFreeTableMeta(*(STableMeta**)pValue); }
static void cqFreeExtSourceSnapshot(void* pValue) { freeExtSourceInfo(*(SExtSourceInfo**)pValue); }
static void cqFreeExtTableSnapshot(void* pValue) { extConnectorFreeTableSchema(*(SExtTableMeta**)pValue); }

int32_t buildCqCreateRequest(STranslateContext* pCxt, SCreateTopicStmt* pStmt, SCqCreateReq* pRequest) {
  int32_t code = TSDB_CODE_SUCCESS;
  SParseContext context = *pCxt->pParseCxt;
  SCqDefinition* pDefinition = &pRequest->definition;
  cqInitDefinition(pDefinition);
  pDefinition->sourceBindings = taosArrayInit(4, sizeof(SCqSourceBinding));
  pDefinition->databaseDependencies = taosArrayInit(4, sizeof(SCqDatabaseDependency));
  SCqParseContext cqContext = {.mode = CQ_QUERY_ANALYSE, .pDefinition = pDefinition};
  cqContext.pTableSnapshots = taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  cqContext.pExtSourceSnapshots = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  cqContext.pExtTableSnapshots = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  context.pCqContext = &cqContext;
  SArray* pOriginalBindings = NULL;
  SArray* pFirstBindings = NULL;
  SQuery* pAnalysis = NULL;
  SQuery* pReparsed = NULL;
  char* pNormalizedSql = NULL;
  if (NULL == pDefinition->sourceBindings || NULL == pDefinition->databaseDependencies ||
      NULL == cqContext.pTableSnapshots || NULL == cqContext.pExtSourceSnapshots || NULL == cqContext.pExtTableSnapshots) {
    code = terrno;
    goto _return;
  }
  taosHashSetFreeFp(cqContext.pTableSnapshots, cqFreeTableSnapshot);
  taosHashSetFreeFp(cqContext.pExtSourceSnapshots, cqFreeExtSourceSnapshot);
  taosHashSetFreeFp(cqContext.pExtTableSnapshots, cqFreeExtTableSnapshot);
  PAR_ERR_JRET(cqBindQuerySources(&context, pStmt->pQuery, 0));
  pOriginalBindings = taosArrayDup(pDefinition->sourceBindings, NULL);
  if (NULL == pOriginalBindings) { code = terrno; goto _return; }
  pNormalizedSql = taosMemoryMalloc(strlen(pStmt->pQuerySql) + 1);
  if (NULL == pNormalizedSql) { code = terrno; goto _return; }
  strntolower(pNormalizedSql, pStmt->pQuerySql, strlen(pStmt->pQuerySql));
  context.pSql = pNormalizedSql;
  context.pOriginalSql = pStmt->pQuerySql;
  context.sqlLen = strlen(pStmt->pQuerySql);
  PAR_ERR_JRET(parse(&context, &pReparsed));
  taosArrayClear(pDefinition->sourceBindings);
  PAR_ERR_JRET(cqBindQuerySources(&context, pReparsed->pRoot, 0));
  if (taosArrayGetSize(pOriginalBindings) != taosArrayGetSize(pDefinition->sourceBindings)) {
    code = TSDB_CODE_TMQ_CQ_STALE_STATE;
    goto _return;
  }
  for (int32_t index = 0; index < taosArrayGetSize(pOriginalBindings); ++index) {
    if (memcmp(taosArrayGet(pOriginalBindings, index), taosArrayGet(pDefinition->sourceBindings, index),
               sizeof(SCqSourceBinding)) != 0) {
      code = TSDB_CODE_TMQ_CQ_STALE_STATE;
      goto _return;
    }
  }
  for (int32_t pass = 0; pass < 2; ++pass) {
    taosArrayDestroy(pDefinition->sourceBindings);
    pDefinition->sourceBindings = taosArrayDup(pOriginalBindings, NULL);
    if (NULL == pDefinition->sourceBindings) { code = terrno; goto _return; }
    PAR_ERR_JRET(nodesMakeNode(QUERY_NODE_QUERY, (SNode**)&pAnalysis));
    PAR_ERR_JRET(nodesCloneNode(pReparsed->pRoot, &pAnalysis->pRoot));
    PAR_ERR_JRET(authenticate(&context, pAnalysis, pCxt->pMetaCache));
    PAR_ERR_JRET(translate(&context, pAnalysis, pCxt->pMetaCache));
    int8_t precision = nodeType(pAnalysis->pRoot) == QUERY_NODE_SELECT_STMT ?
        ((SSelectStmt*)pAnalysis->pRoot)->precision : ((SSetOperator*)pAnalysis->pRoot)->precision;
    if (pass == 0) {
      cqContext.precision = precision;
      cqContext.fixedPrecision = true;
      pDefinition->precision = precision;
      pFirstBindings = taosArrayDup(pDefinition->sourceBindings, NULL);
      if (NULL == pFirstBindings) { code = terrno; goto _return; }
    } else {
      if (precision != cqContext.precision) { code = TSDB_CODE_TMQ_CQ_PRECISION_CHANGED; goto _return; }
      if (taosArrayGetSize(pFirstBindings) != taosArrayGetSize(pDefinition->sourceBindings)) {
        code = TSDB_CODE_TMQ_CQ_STALE_STATE;
        goto _return;
      }
      for (int32_t index = 0; index < taosArrayGetSize(pFirstBindings); ++index) {
        if (memcmp(taosArrayGet(pFirstBindings, index), taosArrayGet(pDefinition->sourceBindings, index),
                   sizeof(SCqSourceBinding)) != 0) {
          code = TSDB_CODE_TMQ_CQ_STALE_STATE;
          goto _return;
        }
      }
    }
    qDestroyQuery(pAnalysis);
    pAnalysis = NULL;
  }
  PAR_ERR_JRET(cqCompleteDefinition(&context, pStmt, pDefinition));
  PAR_ERR_JRET(authenticateCqCreate(&context, pDefinition, pCxt->pMetaCache));
  pRequest->protocolVersion = CQ_PROTOCOL_VERSION;
  pRequest->ifNotExists = pStmt->ignoreExists;
  snprintf(pRequest->topic, sizeof(pRequest->topic), "%d.%s", context.acctId, pStmt->topicName);
  parserDebug("QID:0x%" PRIx64 " CQ definition validated, precision:%d, bindings:%d", context.requestId,
              pDefinition->precision, (int32_t)taosArrayGetSize(pDefinition->sourceBindings));
_return:
  pCxt->pParseCxt->pSubMetaList = context.pSubMetaList;
  if (code != TSDB_CODE_SUCCESS) {
    parserError("QID:0x%" PRIx64 " CQ definition rejected, code:%s", context.requestId, tstrerror(code));
  }
  qDestroyQuery(pAnalysis);
  qDestroyQuery(pReparsed);
  taosMemoryFree(pNormalizedSql);
  taosArrayDestroy(pOriginalBindings);
  taosArrayDestroy(pFirstBindings);
  taosHashCleanup(cqContext.pTableSnapshots);
  taosHashCleanup(cqContext.pExtSourceSnapshots);
  taosHashCleanup(cqContext.pExtTableSnapshots);
  return code;
}

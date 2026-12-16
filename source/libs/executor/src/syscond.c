#include "syscond.h"

static EOperatorType sysCondFlipOp(EOperatorType op) {
  switch (op) {
    case OP_TYPE_GREATER_THAN: return OP_TYPE_LOWER_THAN;
    case OP_TYPE_GREATER_EQUAL: return OP_TYPE_LOWER_EQUAL;
    case OP_TYPE_LOWER_THAN: return OP_TYPE_GREATER_THAN;
    case OP_TYPE_LOWER_EQUAL: return OP_TYPE_GREATER_EQUAL;
    default: return op;
  }
}

static int32_t sysCondColIndex(const SSysTableMeta *pMeta, const SColumnNode *pCol) {
  if (pMeta == NULL || pCol == NULL) return -1;
  for (int32_t i = 0; i < pMeta->colNum; ++i) {
    if (pCol->colName[0] != '\0' && strcasecmp(pMeta->schema[i].name, pCol->colName) == 0) return i;
    if (pCol->node.userAlias[0] != '\0' && strcasecmp(pMeta->schema[i].name, pCol->node.userAlias) == 0) return i;
  }
  return -1;
}

static bool sysCondRejectValue(const SValueNode *pValue) {
  if (pValue == NULL) return true;
  if (pValue->isNull || pValue->placeholderNo >= 1 || IS_VAL_UNSET(pValue->flag)) return true;
  return IS_DECIMAL_TYPE(pValue->node.resType.type);
}

static void sysCondFreeUnit(SSysCondUnit *pUnit);

static int32_t sysCondAddUnit(SSysTableCond *pCond, const SSysCondUnit *pUnit) {
  if (pCond->nUnits == pCond->cap) {
    int32_t       cap = pCond->cap == 0 ? 8 : pCond->cap * 2;
    SSysCondUnit *p = taosMemoryRealloc(pCond->units, (size_t)cap * sizeof(SSysCondUnit));
    if (p == NULL) return terrno != 0 ? terrno : TSDB_CODE_OUT_OF_MEMORY;
    pCond->units = p;
    pCond->cap = cap;
  }
  pCond->units[pCond->nUnits++] = *pUnit;
  return TSDB_CODE_SUCCESS;
}

static int32_t sysCondAddNameBuf(SSysCondUnit *pUnit, const char *val) {
  if (pUnit->values == NULL) {
    pUnit->values = taosArrayInit(1, sizeof(char *));
    if (pUnit->values == NULL) return terrno;
  }
  if (val == NULL) return TSDB_CODE_QRY_INVALID_INPUT;
  int32_t len = (int32_t)varDataLen((char *)val);
  char   *name = taosMemoryMalloc(len + 1);
  if (name == NULL) return terrno;
  memcpy(name, varDataVal((char *)val), len);
  name[len] = '\0';
  if (taosArrayPush(pUnit->values, &name) == NULL) {
    taosMemoryFree(name);
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t sysCondAddName(SSysCondUnit *pUnit, const SValueNode *pValue) {
  return sysCondAddNameBuf(pUnit, (const char *)nodesGetValueFromNode((SValueNode *)pValue));
}

static int32_t sysCondExtractSingle(SSysTableCond *pCond, SNode *pNode) {
  if (nodeType(pNode) != QUERY_NODE_OPERATOR) return TSDB_CODE_SUCCESS;
  SOperatorNode *pOp = (SOperatorNode *)pNode;
  SNode         *pLeft = pOp->pLeft;
  SNode         *pRight = pOp->pRight;
  if (pLeft == NULL || pRight == NULL) return TSDB_CODE_SUCCESS;
  bool swapped = false;
  if (nodeType(pLeft) == QUERY_NODE_VALUE && nodeType(pRight) == QUERY_NODE_COLUMN) {
    // `literal LIKE column` is not equivalent to `column LIKE literal`; leave it
    // to the block filter instead of mirroring it. Equality and the ordering
    // comparisons are symmetric/invertible and are handled below.
    if (pOp->opType == OP_TYPE_LIKE) return TSDB_CODE_SUCCESS;
    SNode *tmp = pLeft;
    pLeft = pRight;
    pRight = tmp;
    swapped = true;
  }
  if (nodeType(pLeft) != QUERY_NODE_COLUMN) return TSDB_CODE_SUCCESS;
  if (nodeType(pRight) != QUERY_NODE_VALUE && nodeType(pRight) != QUERY_NODE_NODE_LIST) return TSDB_CODE_SUCCESS;

  int32_t idx = sysCondColIndex(pCond->pMeta, (SColumnNode *)pLeft);
  if (idx < 0) return TSDB_CODE_SUCCESS;
  int32_t colType = pCond->pMeta->schema[idx].type;
  if (IS_DECIMAL_TYPE(colType)) return TSDB_CODE_SUCCESS;

  EOperatorType op = swapped ? sysCondFlipOp(pOp->opType) : pOp->opType;
  if (op != OP_TYPE_EQUAL && op != OP_TYPE_LIKE && op != OP_TYPE_LOWER_THAN && op != OP_TYPE_LOWER_EQUAL &&
      op != OP_TYPE_GREATER_THAN && op != OP_TYPE_GREATER_EQUAL && op != OP_TYPE_IN) {
    return TSDB_CODE_SUCCESS;
  }
  if (op == OP_TYPE_LIKE && !IS_VAR_DATA_TYPE(colType)) return TSDB_CODE_SUCCESS;

  SSysCondUnit unit = {0};
  unit.colId = idx + 1;
  unit.colType = (int8_t)colType;
  unit.opType = op;
  unit.cmpFn = getComparFunc(colType, op);
  if (unit.cmpFn == NULL) return TSDB_CODE_SUCCESS;

  if (nodeType(pRight) == QUERY_NODE_VALUE) {
    if (op == OP_TYPE_IN) return TSDB_CODE_SUCCESS;
    SValueNode *pValue = (SValueNode *)pRight;
    if (sysCondRejectValue(pValue)) return TSDB_CODE_SUCCESS;
    int32_t operandLen = 0;
    int32_t code = scalarConvertValueToColumn(pValue, colType, 0, &unit.operand, &operandLen);
    if (code != TSDB_CODE_SUCCESS) return TSDB_CODE_SUCCESS;  // conservative fallback
    // The name list is only meaningful when the *column* is a string type. The
    // literal may itself be VARCHAR while the column is numeric/timestamp (for
    // example `uid = '5'`); in that case the converted operand is a fixed-size
    // value, not a var-length buffer, and must not be read as one.
    if (IS_VAR_DATA_TYPE(colType)) {
      code = sysCondAddNameBuf(&unit, (const char *)unit.operand);
      if (code != TSDB_CODE_SUCCESS) {
        taosMemoryFree(unit.operand);
        taosArrayDestroyEx(unit.values, sysCondNameValueFree);
        return code;
      }
    }
  } else {
    SNodeListNode *pList = (SNodeListNode *)pRight;
    if (op != OP_TYPE_IN) return TSDB_CODE_SUCCESS;
    int32_t n = LIST_LENGTH(pList->pNodeList);
    if (pList->node.hasNull || n == 0 || n > 10) return TSDB_CODE_SUCCESS;
    SNode *pItem = NULL;
    FOREACH(pItem, pList->pNodeList) {
      if (nodeType(pItem) != QUERY_NODE_VALUE) return TSDB_CODE_SUCCESS;
      SValueNode *pValue = (SValueNode *)pItem;
      if (sysCondRejectValue(pValue)) return TSDB_CODE_SUCCESS;
      if (pValue->node.resType.type != colType) return TSDB_CODE_SUCCESS;
    }
    int32_t code = scalarGenerateSetFromList((void **)&unit.operandSet, pList, colType, 0, 0);
    if (code != TSDB_CODE_SUCCESS) return TSDB_CODE_SUCCESS;
    if (IS_VAR_DATA_TYPE(colType)) {
      FOREACH(pItem, pList->pNodeList) {
        code = sysCondAddName(&unit, (SValueNode *)pItem);
        if (code != TSDB_CODE_SUCCESS) {
          taosHashCleanup(unit.operandSet);
          taosArrayDestroyEx(unit.values, sysCondNameValueFree);
          return code;
        }
      }
    }
  }

  int32_t addCode = sysCondAddUnit(pCond, &unit);
  if (addCode != TSDB_CODE_SUCCESS) sysCondFreeUnit(&unit);
  return addCode;
}

// Top-level OR whose children are all `sameCol = literal` folds into one IN unit.
static int32_t sysCondExtractOrFold(SSysTableCond *pCond, SNode *pNode) {
  if (nodeType(pNode) != QUERY_NODE_LOGIC_CONDITION) return TSDB_CODE_SUCCESS;
  SLogicConditionNode *pOr = (SLogicConditionNode *)pNode;
  if (pOr->condType != LOGIC_COND_TYPE_OR) return TSDB_CODE_SUCCESS;

  int32_t colIdx = -1;
  int32_t count = 0;
  SNode  *pItem = NULL;
  FOREACH(pItem, pOr->pParameterList) {
    if (nodeType(pItem) != QUERY_NODE_OPERATOR) return TSDB_CODE_SUCCESS;
    SOperatorNode *pOp = (SOperatorNode *)pItem;
    if (pOp->opType != OP_TYPE_EQUAL || pOp->pLeft == NULL || pOp->pRight == NULL) return TSDB_CODE_SUCCESS;
    if (nodeType(pOp->pLeft) != QUERY_NODE_COLUMN || nodeType(pOp->pRight) != QUERY_NODE_VALUE) return TSDB_CODE_SUCCESS;
    int32_t idx = sysCondColIndex(pCond->pMeta, (SColumnNode *)pOp->pLeft);
    if (idx < 0 || (colIdx >= 0 && idx != colIdx)) return TSDB_CODE_SUCCESS;
    colIdx = idx;
    ++count;
  }
  if (colIdx < 0 || count < 2) return TSDB_CODE_SUCCESS;

  int32_t colType = pCond->pMeta->schema[colIdx].type;
  if (IS_DECIMAL_TYPE(colType)) return TSDB_CODE_SUCCESS;
  // The IN set is probed by raw bytes, while the block filter compares FLOAT/DOUBLE
  // values numerically (-0.0 == 0.0, NaN ordering). Leave those to the block filter.
  if (colType == TSDB_DATA_TYPE_FLOAT || colType == TSDB_DATA_TYPE_DOUBLE) return TSDB_CODE_SUCCESS;
  __compar_fn_t cmpFn = getComparFunc(colType, OP_TYPE_IN);
  if (cmpFn == NULL) return TSDB_CODE_SUCCESS;

  SNodeList  list = {0};
  SListCell *cells = taosMemoryCalloc(count, sizeof(SListCell));
  if (cells == NULL) return terrno;
  int32_t ci = 0;
  FOREACH(pItem, pOr->pParameterList) {
    SValueNode *pValue = (SValueNode *)((SOperatorNode *)pItem)->pRight;
    if (sysCondRejectValue(pValue) || pValue->node.resType.type != colType) {
      taosMemoryFree(cells);
      return TSDB_CODE_SUCCESS;
    }
    cells[ci].pNode = (SNode *)pValue;
    cells[ci].pPrev = ci > 0 ? &cells[ci - 1] : NULL;
    cells[ci].pNext = (ci + 1 < count) ? &cells[ci + 1] : NULL;
    ++ci;
  }
  list.length = count;
  list.pHead = &cells[0];
  list.pTail = &cells[count - 1];

  SNodeListNode listNode = {0};
  listNode.node.type = QUERY_NODE_NODE_LIST;
  listNode.node.resType.type = colType;
  listNode.pNodeList = &list;

  SSysCondUnit unit = {0};
  unit.colId = colIdx + 1;
  unit.colType = (int8_t)colType;
  unit.opType = OP_TYPE_IN;
  unit.cmpFn = cmpFn;
  int32_t code = scalarGenerateSetFromList((void **)&unit.operandSet, &listNode, colType, 0, 0);
  if (code == TSDB_CODE_SUCCESS && IS_VAR_DATA_TYPE(colType)) {
    for (int32_t i = 0; i < count; ++i) {
      code = sysCondAddName(&unit, (SValueNode *)cells[i].pNode);
      if (code != TSDB_CODE_SUCCESS) break;
    }
  }
  taosMemoryFree(cells);
  if (code != TSDB_CODE_SUCCESS) {
    taosHashCleanup(unit.operandSet);
    taosArrayDestroyEx(unit.values, sysCondNameValueFree);
    return code;
  }
  int32_t addCode = sysCondAddUnit(pCond, &unit);
  if (addCode != TSDB_CODE_SUCCESS) sysCondFreeUnit(&unit);
  return addCode;
}

int32_t sysCondExtract(SNode *pCondition, const SSysTableMeta *pMeta, bool scalarMode, SSysTableCond *pCond) {
  if (pCond == NULL) return TSDB_CODE_QRY_INVALID_INPUT;
  memset(pCond, 0, sizeof(*pCond));
  pCond->pMeta = pMeta;
  if (pCondition == NULL || pMeta == NULL || scalarMode) return TSDB_CODE_SUCCESS;

  if (nodeType(pCondition) == QUERY_NODE_OPERATOR) {
    return sysCondExtractSingle(pCond, pCondition);
  }

  if (nodeType(pCondition) == QUERY_NODE_LOGIC_CONDITION) {
    SLogicConditionNode *pLogic = (SLogicConditionNode *)pCondition;
    if (pLogic->condType == LOGIC_COND_TYPE_AND) {
      SNode *pItem = NULL;
      FOREACH(pItem, pLogic->pParameterList) {
        int32_t code = nodeType(pItem) == QUERY_NODE_LOGIC_CONDITION ? sysCondExtractOrFold(pCond, pItem)
                                                                     : sysCondExtractSingle(pCond, pItem);
        if (code != TSDB_CODE_SUCCESS) return code;
      }
      return TSDB_CODE_SUCCESS;
    }
  }
  return sysCondExtractOrFold(pCond, pCondition);
}

static bool sysCondKeepUnit(const SSysCondUnit *pUnit, const void *val) {
  void *operand = pUnit->operandSet != NULL ? (void *)pUnit->operandSet : pUnit->operand;
  return filterDoCompare(pUnit->cmpFn, (uint8_t)pUnit->opType, (void *)val, operand);
}

bool sysCondKeep(const SSysTableCond *pCond, int32_t colId, const void *val) {
  if (pCond == NULL || colId <= 0) return true;
  bool matched = false;
  for (int32_t i = 0; i < pCond->nUnits; ++i) {
    const SSysCondUnit *pUnit = &pCond->units[i];
    if (pUnit->colId != colId) continue;
    matched = true;
    if (val == NULL) return false;  // every extracted operator is false for NULL
    if (!sysCondKeepUnit(pUnit, val)) return false;
  }
  return true;
}

bool sysCondHasCol(const SSysTableCond *pCond, int32_t colId) {
  if (pCond == NULL || colId <= 0) return false;
  for (int32_t i = 0; i < pCond->nUnits; ++i) {
    if (pCond->units[i].colId == colId) return true;
  }
  return false;
}

int32_t sysCondColId(const SSysTableCond *pCond, const char *colName) {
  if (pCond == NULL || pCond->pMeta == NULL || colName == NULL) return -1;
  for (int32_t i = 0; i < pCond->pMeta->colNum; ++i) {
    if (strcasecmp(pCond->pMeta->schema[i].name, colName) == 0) return i + 1;
  }
  return -1;
}

void sysCondResolveCols(const SSysTableCond *pCond, SSysCondColMap *pMap) {
  memset(pMap, 0, sizeof(*pMap));
  pMap->table_name = sysCondColId(pCond, "table_name");
  pMap->stable_name = sysCondColId(pCond, "stable_name");
  pMap->type = sysCondColId(pCond, "type");
  pMap->uid = sysCondColId(pCond, "uid");
  pMap->ttl = sysCondColId(pCond, "ttl");
  pMap->create_time = sysCondColId(pCond, "create_time");
  pMap->db_name = sysCondColId(pCond, "db_name");
  pMap->vgroup_id = sysCondColId(pCond, "vgroup_id");
  pMap->tag_name = sysCondColId(pCond, "tag_name");
  pMap->tag_type = sysCondColId(pCond, "tag_type");
  pMap->col_name = sysCondColId(pCond, "col_name");
  pMap->col_type = sysCondColId(pCond, "col_type");
  pMap->col_id = sysCondColId(pCond, "col_id");
  pMap->col_source = sysCondColId(pCond, "col_source");
  pMap->table_type = sysCondColId(pCond, "table_type");
  pMap->virtual_table_name = sysCondColId(pCond, "virtual_table_name");
  pMap->virtual_stable_name = sysCondColId(pCond, "virtual_stable_name");
  pMap->virtual_db_name = sysCondColId(pCond, "virtual_db_name");
  pMap->virtual_col_name = sysCondColId(pCond, "virtual_col_name");
}

bool sysCondGetEqString(const SSysTableCond *pCond, int32_t colId, char *out, int32_t outLen) {
  if (pCond == NULL || colId <= 0 || out == NULL || outLen <= 0) return false;
  int32_t             seen = 0;
  const SSysCondUnit *pUnit = NULL;
  for (int32_t i = 0; i < pCond->nUnits; ++i) {
    if (pCond->units[i].colId != colId) continue;
    ++seen;
    pUnit = &pCond->units[i];
  }
  if (seen != 1 || pUnit->opType != OP_TYPE_EQUAL || pUnit->values == NULL || taosArrayGetSize(pUnit->values) != 1) {
    return false;
  }
  char *name = *(char **)taosArrayGet(pUnit->values, 0);
  tstrncpy(out, name, outLen);
  return true;
}

bool sysCondGetEqInt64(const SSysTableCond *pCond, int32_t colId, int64_t *out) {
  if (pCond == NULL || colId <= 0 || out == NULL) return false;
  int32_t             seen = 0;
  const SSysCondUnit *pUnit = NULL;
  for (int32_t i = 0; i < pCond->nUnits; ++i) {
    if (pCond->units[i].colId != colId) continue;
    ++seen;
    pUnit = &pCond->units[i];
  }
  if (seen != 1 || pUnit->opType != OP_TYPE_EQUAL || pUnit->operand == NULL) return false;
  switch (pUnit->colType) {
    case TSDB_DATA_TYPE_TINYINT: *out = *(int8_t *)pUnit->operand; return true;
    case TSDB_DATA_TYPE_SMALLINT: *out = *(int16_t *)pUnit->operand; return true;
    case TSDB_DATA_TYPE_INT: *out = *(int32_t *)pUnit->operand; return true;
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP: *out = *(int64_t *)pUnit->operand; return true;
    default: return false;
  }
}

SArray *sysCondGetNameList(const SSysTableCond *pCond, int32_t colId) {
  if (pCond == NULL || colId <= 0) return NULL;
  SArray *pOut = taosArrayInit(4, sizeof(char *));
  if (pOut == NULL) return NULL;
  bool any = false;
  for (int32_t i = 0; i < pCond->nUnits; ++i) {
    const SSysCondUnit *pUnit = &pCond->units[i];
    if (pUnit->colId != colId) continue;
    if ((pUnit->opType != OP_TYPE_EQUAL && pUnit->opType != OP_TYPE_IN) || pUnit->values == NULL) {
      taosArrayDestroyEx(pOut, sysCondNameValueFree);
      return NULL;
    }
    any = true;
    for (int32_t j = 0; j < taosArrayGetSize(pUnit->values); ++j) {
      char *src = *(char **)taosArrayGet(pUnit->values, j);
      char *dup = taosStrdup(src);
      if (dup == NULL || taosArrayPush(pOut, &dup) == NULL) {
        taosMemoryFree(dup);
        taosArrayDestroyEx(pOut, sysCondNameValueFree);
        return NULL;
      }
    }
  }
  if (!any) {
    taosArrayDestroy(pOut);
    return NULL;
  }
  return pOut;
}

void sysCondNameValueFree(void *p) {
  if (p == NULL) return;
  taosMemoryFree(*(void **)p);
}

void sysCondNameFreeDirect(void *p) { taosMemoryFree(p); }

static void sysCondFreeUnit(SSysCondUnit *pUnit) {
  taosMemoryFreeClear(pUnit->operand);
  taosHashCleanup(pUnit->operandSet);
  pUnit->operandSet = NULL;
  taosArrayDestroyEx(pUnit->values, sysCondNameValueFree);
  pUnit->values = NULL;
}

void sysCondDestroy(SSysTableCond *pCond) {
  if (pCond == NULL) return;
  for (int32_t i = 0; i < pCond->nUnits; ++i) {
    sysCondFreeUnit(&pCond->units[i]);
  }
  taosMemoryFreeClear(pCond->units);
  pCond->nUnits = 0;
  pCond->cap = 0;
}

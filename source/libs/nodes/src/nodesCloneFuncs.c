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
#include "nodesUtil.h"
#include "plannodes.h"
#include "query.h"
#include "querynodes.h"
#include "taos.h"
#include "taoserror.h"
#include "tdatablock.h"

#define COPY_SCALAR_FIELD(fldname)     \
  do {                                 \
    (pDst)->fldname = (pSrc)->fldname; \
  } while (0)

#define COPY_CHAR_ARRAY_FIELD(fldname)                                   \
  do {                                                                   \
    tstrncpy((pDst)->fldname, (pSrc)->fldname, sizeof((pDst)->fldname)); \
  } while (0)

#define COPY_OBJECT_FIELD(fldname, size)                  \
  do {                                                    \
    memcpy(&((pDst)->fldname), &((pSrc)->fldname), size); \
  } while (0)

#define COPY_CHAR_POINT_FIELD(fldname)             \
  do {                                             \
    if (NULL == (pSrc)->fldname) {                 \
      break;                                       \
    }                                              \
    (pDst)->fldname = taosStrdup((pSrc)->fldname); \
    if (NULL == (pDst)->fldname) {                 \
      return TSDB_CODE_OUT_OF_MEMORY;              \
    }                                              \
  } while (0)

#define CLONE_NODE_FIELD(fldname)                                       \
  do {                                                                  \
    if (NULL == (pSrc)->fldname) {                                      \
      break;                                                            \
    }                                                                   \
    int32_t code = nodesCloneNode((SNode*)(pSrc)->fldname, (SNode**)&((pDst)->fldname)); \
    if (NULL == (pDst)->fldname) {                                      \
      return code;                                                      \
    }                                                                   \
  } while (0)

#define CLONE_NODE_FIELD_EX(fldname, nodePtrType)                                        \
  do {                                                                                   \
    if (NULL == (pSrc)->fldname) {                                                       \
      break;                                                                             \
    }                                                                                    \
    int32_t code = nodesCloneNode((SNode*)(pSrc)->fldname, (SNode**)&((pDst)->fldname)); \
    if (NULL == (pDst)->fldname) {                                                       \
      return code;                                                                       \
    }                                                                                    \
  } while (0)

#define CLONE_NODE_LIST_FIELD(fldname)                                  \
  do {                                                                  \
    if (NULL == (pSrc)->fldname) {                                      \
      break;                                                            \
    }                                                                   \
    int32_t code = nodesCloneList((pSrc)->fldname, &((pDst)->fldname)); \
    if (TSDB_CODE_SUCCESS != code) {                                    \
      return code;                                                      \
    }                                                                   \
  } while (0)

#define CLONE_OBJECT_FIELD(fldname, cloneFunc)    \
  do {                                            \
    if (NULL == (pSrc)->fldname) {                \
      break;                                      \
    }                                             \
    (pDst)->fldname = cloneFunc((pSrc)->fldname); \
    if (NULL == (pDst)->fldname) {                \
      return TSDB_CODE_OUT_OF_MEMORY;             \
    }                                             \
  } while (0)

#define COPY_BASE_OBJECT_FIELD(fldname, copyFunc)                                \
  do {                                                                           \
    if (TSDB_CODE_SUCCESS != copyFunc(&((pSrc)->fldname), &((pDst)->fldname))) { \
      return TSDB_CODE_OUT_OF_MEMORY;                                            \
    }                                                                            \
  } while (0)

// The timezone handle is never shared with the source node: the clone
// re-decodes its own handle from the name and owns it.
#define CLONE_TIMEZONE_FIELD()                                              \
  do {                                                                      \
    (pDst)->timezone = NULL;                                                \
    (pDst)->ownsTimezone = false;                                           \
    (pDst)->timezoneName[0] = '\0';                                         \
    if ((pSrc)->timezoneName[0] != '\0') {                                  \
      int32_t code =                                                        \
          nodesDecodeTimezoneName((pSrc)->timezoneName,                     \
                                  (pDst)->timezoneName,                     \
                                  sizeof((pDst)->timezoneName),             \
                                  &((pDst)->timezone),                      \
                                  &((pDst)->ownsTimezone));                 \
      if (TSDB_CODE_SUCCESS != code) {                                      \
        return code;                                                        \
      }                                                                     \
    }                                                                       \
  } while (0)

static int32_t exprNodeCopy(const SExprNode* pSrc, SExprNode* pDst) {
  COPY_OBJECT_FIELD(resType, sizeof(SDataType));
  COPY_CHAR_ARRAY_FIELD(aliasName);
  COPY_CHAR_ARRAY_FIELD(userAlias);
  COPY_CHAR_ARRAY_FIELD(srcTable);
  COPY_SCALAR_FIELD(asAlias);
  COPY_SCALAR_FIELD(asParam);
  COPY_SCALAR_FIELD(asPosition);
  COPY_SCALAR_FIELD(joinSrc);
  COPY_SCALAR_FIELD(hasNull);
  COPY_SCALAR_FIELD(projIdx);
  COPY_SCALAR_FIELD(relatedTo);
  COPY_SCALAR_FIELD(bindExprID);
  return TSDB_CODE_SUCCESS;
}

static int32_t cqWindowParamNodeCopy(const SCqWindowParamNode* pSrc, SCqWindowParamNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, exprNodeCopy);
  COPY_SCALAR_FIELD(kind);
  return TSDB_CODE_SUCCESS;
}

static int32_t outerRefNodeCopy(const SOuterRefNode* pSrc, SOuterRefNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, exprNodeCopy);
  COPY_SCALAR_FIELD(scopeId);
  COPY_SCALAR_FIELD(bindingId);
  COPY_SCALAR_FIELD(tableRefId);
  COPY_CHAR_ARRAY_FIELD(tableAlias);
  COPY_CHAR_ARRAY_FIELD(colName);
  return TSDB_CODE_SUCCESS;
}

static int32_t correlationParamNodeCopy(const SCorrelationParamNode* pSrc, SCorrelationParamNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, exprNodeCopy);
  COPY_SCALAR_FIELD(paramId);
  return TSDB_CODE_SUCCESS;
}

static int32_t correlationParamBindingNodeCopy(const SCorrelationParamBindingNode* pSrc,
                                              SCorrelationParamBindingNode* pDst) {
  COPY_SCALAR_FIELD(paramId);
  COPY_OBJECT_FIELD(dataType, sizeof(SDataType));
  COPY_SCALAR_FIELD(sourceKind);
  COPY_SCALAR_FIELD(scopeId);
  COPY_SCALAR_FIELD(bindingId);
  COPY_SCALAR_FIELD(tableRefId);
  COPY_SCALAR_FIELD(sourceBlockId);
  COPY_SCALAR_FIELD(sourceSlotId);
  COPY_SCALAR_FIELD(inheritedParamId);
  CLONE_NODE_FIELD(pSource);
  return TSDB_CODE_SUCCESS;
}

static int32_t correlatedSubqueryNodeCopy(const SCorrelatedSubqueryNode* pSrc, SCorrelatedSubqueryNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, exprNodeCopy);
  COPY_SCALAR_FIELD(templateId);
  COPY_SCALAR_FIELD(exprId);
  COPY_SCALAR_FIELD(scopeId);
  COPY_SCALAR_FIELD(parentScopeId);
  CLONE_NODE_LIST_FIELD(pParamBindings);
  COPY_CHAR_POINT_FIELD(pSubquerySql);
  return TSDB_CODE_SUCCESS;
}

static int32_t correlationTemplateNodeCopy(const SCorrelationTemplateNode* pSrc, SCorrelationTemplateNode* pDst) {
  if (pSrc->planLen < 0 || ((pSrc->planLen > 0) != (NULL != pSrc->pPlan))) {
    return TSDB_CODE_INVALID_MSG;
  }
  COPY_SCALAR_FIELD(templateId);
  COPY_SCALAR_FIELD(scopeId);
  COPY_OBJECT_FIELD(resultType, sizeof(SDataType));
  COPY_CHAR_ARRAY_FIELD(resultName);
  CLONE_NODE_LIST_FIELD(pParams);
  CLONE_NODE_LIST_FIELD(pNestedTemplates);
  CLONE_NODE_LIST_FIELD(pTimeRangeInit);
  if (pSrc->planLen > 0) {
    pDst->pPlan = taosMemoryMalloc(pSrc->planLen);
    if (NULL == pDst->pPlan) {
      return TSDB_CODE_OUT_OF_MEMORY;
    }
    memcpy(pDst->pPlan, pSrc->pPlan, pSrc->planLen);
    COPY_SCALAR_FIELD(planLen);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t correlationTimeRangeInitNodeCopy(const SCorrelationTimeRangeInitNode* pSrc,
                                                SCorrelationTimeRangeInitNode* pDst) {
  COPY_SCALAR_FIELD(scopeId);
  COPY_SCALAR_FIELD(precision);
  COPY_SCALAR_FIELD(interpRange);
  COPY_SCALAR_FIELD(allowNoTimeRange);
  COPY_OBJECT_FIELD(targetSubplanId, sizeof(SSubplanId));
  COPY_SCALAR_FIELD(targetBlockId);
  COPY_SCALAR_FIELD(targetNodeType);
  CLONE_NODE_FIELD(pRangeExpr);
  return TSDB_CODE_SUCCESS;
}

static int32_t columnNodeCopy(const SColumnNode* pSrc, SColumnNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, exprNodeCopy);
  COPY_SCALAR_FIELD(tableId);
  COPY_SCALAR_FIELD(tableType);
  COPY_SCALAR_FIELD(colId);
  COPY_SCALAR_FIELD(projIdx);
  COPY_SCALAR_FIELD(colType);
  COPY_SCALAR_FIELD(hasIndex);
  COPY_SCALAR_FIELD(isPrimTs);
  COPY_CHAR_ARRAY_FIELD(dbName);
  COPY_CHAR_ARRAY_FIELD(tableName);
  COPY_CHAR_ARRAY_FIELD(tableAlias);
  COPY_CHAR_ARRAY_FIELD(colName);
  COPY_SCALAR_FIELD(dataBlockId);
  COPY_SCALAR_FIELD(slotId);
  COPY_SCALAR_FIELD(tableHasPk);
  COPY_SCALAR_FIELD(isPk);
  COPY_SCALAR_FIELD(numOfPKs);
  COPY_SCALAR_FIELD(projRefIdx);
  COPY_SCALAR_FIELD(resIdx);
  COPY_SCALAR_FIELD(hasDep);
  COPY_SCALAR_FIELD(hasRef);
  COPY_SCALAR_FIELD(isDerivedPrimaryTs);
  COPY_SCALAR_FIELD(flags);
  COPY_SCALAR_FIELD(alignSpanValue);
  COPY_SCALAR_FIELD(alignSpanUnit);
  COPY_CHAR_ARRAY_FIELD(refSourceName);
  COPY_CHAR_ARRAY_FIELD(refSchemaName);
  COPY_CHAR_ARRAY_FIELD(refDbName);
  COPY_CHAR_ARRAY_FIELD(refTableName);
  COPY_CHAR_ARRAY_FIELD(refColName);
  return TSDB_CODE_SUCCESS;
}

static int32_t tagRefColumnCopy(const STagRefColumn* pSrc, STagRefColumn* pDst) {
  COPY_SCALAR_FIELD(colId);
  COPY_SCALAR_FIELD(sourceColId);
  COPY_CHAR_ARRAY_FIELD(colName);
  COPY_CHAR_ARRAY_FIELD(sourceColName);
  COPY_SCALAR_FIELD(bytes);
  COPY_SCALAR_FIELD(dataType);
  return TSDB_CODE_SUCCESS;
}

static int32_t columnDefNodeCopy(const SColumnDefNode* pSrc, SColumnDefNode* pDst) {
  COPY_CHAR_ARRAY_FIELD(colName);
  COPY_OBJECT_FIELD(dataType, sizeof(SDataType));
  COPY_SCALAR_FIELD(sma);;
  CLONE_NODE_FIELD(pOptions);
  CLONE_NODE_FIELD(pTagVal);
  return TSDB_CODE_SUCCESS;
}

static int32_t columnOptionsCopy(const SColumnOptions* pSrc, SColumnOptions* pDst) {
  COPY_SCALAR_FIELD(commentNull);
  COPY_CHAR_ARRAY_FIELD(comment);
  COPY_CHAR_ARRAY_FIELD(encode);
  COPY_CHAR_ARRAY_FIELD(compress);
  COPY_CHAR_ARRAY_FIELD(compressLevel);
  COPY_SCALAR_FIELD(bPrimaryKey);
  COPY_SCALAR_FIELD(hasRef);
  COPY_SCALAR_FIELD(refType);
  COPY_SCALAR_FIELD(refPathParts);
  COPY_SCALAR_FIELD(bindingKind);
  COPY_CHAR_ARRAY_FIELD(referenceAlias);
  COPY_CHAR_ARRAY_FIELD(timeColumn);
  COPY_CHAR_ARRAY_FIELD(refSourceName);
  COPY_CHAR_ARRAY_FIELD(refSchema);
  COPY_CHAR_ARRAY_FIELD(refDb);
  COPY_CHAR_ARRAY_FIELD(refTable);
  COPY_CHAR_ARRAY_FIELD(refColumn);
  CLONE_NODE_FIELD(pTagCond);
  CLONE_NODE_FIELD(pFilterCond);
  return TSDB_CODE_SUCCESS;
}

static int32_t cqTopicOptionsCopy(const SCqTopicOptions* pSrc, SCqTopicOptions* pDst) {
  CLONE_NODE_FIELD(pType);
  CLONE_NODE_FIELD(pStart);
  CLONE_NODE_FIELD(pEnd);
  CLONE_NODE_FIELD(pInterval);
  CLONE_NODE_FIELD(pDelay);
  return TSDB_CODE_SUCCESS;
}

static int32_t createTopicCopy(const SCreateTopicStmt* pSrc, SCreateTopicStmt* pDst) {
  COPY_CHAR_ARRAY_FIELD(topicName);
  COPY_CHAR_ARRAY_FIELD(subDbName);
  COPY_CHAR_ARRAY_FIELD(subSTbName);
  COPY_SCALAR_FIELD(ignoreExists);
  COPY_SCALAR_FIELD(withMeta);
  COPY_SCALAR_FIELD(reload);
  CLONE_NODE_FIELD(pQuery);
  CLONE_NODE_FIELD(pWhere);
  COPY_CHAR_POINT_FIELD(pQuerySql);
  if (NULL == pSrc->pCqOptions) {
    return TSDB_CODE_SUCCESS;
  }
  pDst->pCqOptions = taosMemoryCalloc(1, sizeof(*pDst->pCqOptions));
  if (NULL == pDst->pCqOptions) {
    return terrno;
  }
  return cqTopicOptionsCopy(pSrc->pCqOptions, pDst->pCqOptions);
}

static int32_t seekTopicCopy(const SSeekTopicStmt* pSrc, SSeekTopicStmt* pDst) {
  COPY_CHAR_ARRAY_FIELD(topicName);
  CLONE_NODE_FIELD(pTime);
  return TSDB_CODE_SUCCESS;
}

static int32_t createVtableCopy(const SCreateVTableStmt* pSrc, SCreateVTableStmt* pDst) {
  COPY_CHAR_ARRAY_FIELD(dbName);
  COPY_CHAR_ARRAY_FIELD(tableName);
  COPY_SCALAR_FIELD(ignoreExists);
  CLONE_NODE_LIST_FIELD(pCols);
  CLONE_NODE_LIST_FIELD(pTags);
  CLONE_NODE_LIST_FIELD(pSeriesList);
  return TSDB_CODE_SUCCESS;
}

static int32_t createVchildCopy(const SCreateVSubTableStmt* pSrc, SCreateVSubTableStmt* pDst) {
  COPY_CHAR_ARRAY_FIELD(dbName);
  COPY_CHAR_ARRAY_FIELD(tableName);
  COPY_CHAR_ARRAY_FIELD(useDbName);
  COPY_CHAR_ARRAY_FIELD(useTableName);
  COPY_SCALAR_FIELD(ignoreExists);
  CLONE_NODE_LIST_FIELD(pSpecificTags);
  CLONE_NODE_LIST_FIELD(pValsOfTags);
  CLONE_NODE_LIST_FIELD(pSpecificColRefs);
  CLONE_NODE_LIST_FIELD(pColRefs);
  CLONE_NODE_LIST_FIELD(pSpecificTagRefs);
  CLONE_NODE_LIST_FIELD(pTagRefs);
  CLONE_NODE_LIST_FIELD(pSeriesList);
  CLONE_NODE_LIST_FIELD(pColDefs);
  return TSDB_CODE_SUCCESS;
}

static int32_t seriesDeclCopy(const SSeriesDeclNode* pSrc, SSeriesDeclNode* pDst) {
  COPY_CHAR_ARRAY_FIELD(alias);
  COPY_CHAR_ARRAY_FIELD(sourceName);
  COPY_CHAR_ARRAY_FIELD(dbName);
  COPY_CHAR_ARRAY_FIELD(measurementName);
  CLONE_NODE_FIELD(pTagCond);
  return TSDB_CODE_SUCCESS;
}

static int32_t columnReferenceCopy(const SColumnRefNode* pSrc, SColumnRefNode* pDst) {
  COPY_CHAR_ARRAY_FIELD(colName);
  COPY_SCALAR_FIELD(hasDataType);
  COPY_OBJECT_FIELD(dataType, sizeof(SDataType));
  COPY_SCALAR_FIELD(refType);
  COPY_SCALAR_FIELD(refPathParts);
  COPY_SCALAR_FIELD(bindingKind);
  COPY_CHAR_ARRAY_FIELD(referenceAlias);
  COPY_CHAR_ARRAY_FIELD(timeColumn);
  COPY_CHAR_ARRAY_FIELD(refDbName);
  COPY_CHAR_ARRAY_FIELD(refTableName);
  COPY_CHAR_ARRAY_FIELD(refColName);
  COPY_CHAR_ARRAY_FIELD(refSourceName);
  COPY_CHAR_ARRAY_FIELD(refSchemaName);
  CLONE_NODE_FIELD(pTagCond);
  CLONE_NODE_FIELD(pFilterCond);
  return TSDB_CODE_SUCCESS;
}

int32_t valueNodeCopy(const SValueNode* pSrc, SValueNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, exprNodeCopy);
  COPY_CHAR_POINT_FIELD(literal);
  COPY_SCALAR_FIELD(flag);
  COPY_SCALAR_FIELD(translate);
  COPY_SCALAR_FIELD(notReserved);
  COPY_SCALAR_FIELD(isNull);
  COPY_SCALAR_FIELD(placeholderNo);
  COPY_SCALAR_FIELD(typeData);
  COPY_SCALAR_FIELD(unit);
  COPY_SCALAR_FIELD(tz);
  COPY_SCALAR_FIELD(charsetCxt);
  if (!pSrc->translate || pSrc->isNull) {
    return TSDB_CODE_SUCCESS;
  }
  switch (pSrc->node.resType.type) {
    case TSDB_DATA_TYPE_BOOL:
      COPY_SCALAR_FIELD(datum.b);
      break;
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
      COPY_SCALAR_FIELD(datum.i);
      break;
    case TSDB_DATA_TYPE_FLOAT:
    case TSDB_DATA_TYPE_DOUBLE:
      COPY_SCALAR_FIELD(datum.d);
      break;
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
      COPY_SCALAR_FIELD(datum.u);
      break;
    case TSDB_DATA_TYPE_NCHAR:
    case TSDB_DATA_TYPE_VARCHAR:
    case TSDB_DATA_TYPE_VARBINARY:
    case TSDB_DATA_TYPE_GEOMETRY: {
      int32_t len = varDataTLen(pSrc->datum.p);
      pDst->datum.p = taosMemoryCalloc(1, len + 1);
      if (NULL == pDst->datum.p) {
        return terrno;
      }
      memcpy(pDst->datum.p, pSrc->datum.p, len);
      break;
    }
    case TSDB_DATA_TYPE_JSON: {
      int32_t len = getJsonValueLen(pSrc->datum.p);
      pDst->datum.p = taosMemoryCalloc(1, len);
      if (NULL == pDst->datum.p) {
        return terrno;
      }
      memcpy(pDst->datum.p, pSrc->datum.p, len);
      break;
    }
    case TSDB_DATA_TYPE_DECIMAL64:
      COPY_SCALAR_FIELD(datum.d);
      break;
    case TSDB_DATA_TYPE_DECIMAL:
      pDst->datum.p = taosMemCalloc(1, pSrc->node.resType.bytes);
      if (!pDst->datum.p) return terrno;
      memcpy(pDst->datum.p, pSrc->datum.p, pSrc->node.resType.bytes);
      break;
    case TSDB_DATA_TYPE_BLOB:
    case TSDB_DATA_TYPE_MEDIUMBLOB: {
      int32_t len = blobDataTLen(pSrc->datum.p);
      pDst->datum.p = taosMemoryCalloc(1, len + 1);
      if (NULL == pDst->datum.p) {
        return terrno;
      }
      memcpy(pDst->datum.p, pSrc->datum.p, len);
    }
    default:
      break;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t operatorNodeCopy(const SOperatorNode* pSrc, SOperatorNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, exprNodeCopy);
  COPY_SCALAR_FIELD(opType);
  COPY_SCALAR_FIELD(flag);
  CLONE_NODE_FIELD(pLeft);
  CLONE_NODE_FIELD(pRight);
  pDst->tz = NULL;
  pDst->ownsTimezone = false;
  pDst->timezoneName[0] = '\0';
  if (pSrc->timezoneName[0] != '\0') {
    int32_t code = nodesDecodeTimezoneName(pSrc->timezoneName,
                                           pDst->timezoneName,
                                           sizeof(pDst->timezoneName),
                                           (void**)&pDst->tz,
                                           &pDst->ownsTimezone);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  } else {
    pDst->tz = pSrc->tz;
  }
  COPY_SCALAR_FIELD(charsetCxt);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicConditionNodeCopy(const SLogicConditionNode* pSrc, SLogicConditionNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, exprNodeCopy);
  COPY_SCALAR_FIELD(condType);
  CLONE_NODE_LIST_FIELD(pParameterList);
  return TSDB_CODE_SUCCESS;
}

static int32_t functionNodeCopy(const SFunctionNode* pSrc, SFunctionNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, exprNodeCopy);
  COPY_CHAR_ARRAY_FIELD(functionName);
  COPY_SCALAR_FIELD(funcId);
  COPY_SCALAR_FIELD(funcType);
  CLONE_NODE_LIST_FIELD(pParameterList);
  CLONE_NODE_FIELD(pOver);
  COPY_SCALAR_FIELD(udfBufSize);
  COPY_SCALAR_FIELD(hasPk);
  COPY_SCALAR_FIELD(pkBytes);
  COPY_SCALAR_FIELD(hasOriginalFunc);
  COPY_SCALAR_FIELD(sampleParamIdx);
  COPY_SCALAR_FIELD(ignoreResultRowCount);
  COPY_SCALAR_FIELD(originalFuncId);
  COPY_SCALAR_FIELD(trimType);
  COPY_OBJECT_FIELD(srcFuncInputType, sizeof(SDataType));
  COPY_SCALAR_FIELD(tz);
  COPY_SCALAR_FIELD(isDistinct);
  COPY_SCALAR_FIELD(isCountStar);
  COPY_CHAR_ARRAY_FIELD(tzName);
  // Do not share the timezone handle. The clone initializes its own handle
  // lazily when the function is evaluated.
  pDst->tz = NULL;
  pDst->tzAllocated = false;
  COPY_SCALAR_FIELD(firstDayOfWeek);
  COPY_SCALAR_FIELD(charsetCxt);
  return TSDB_CODE_SUCCESS;
}

static int32_t tableNodeCopy(const STableNode* pSrc, STableNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, exprNodeCopy);
  COPY_CHAR_ARRAY_FIELD(dbName);
  COPY_CHAR_ARRAY_FIELD(tableName);
  COPY_CHAR_ARRAY_FIELD(tableAlias);
  COPY_SCALAR_FIELD(precision);
  COPY_SCALAR_FIELD(singleTable);
  COPY_SCALAR_FIELD(inJoin);
  return TSDB_CODE_SUCCESS;
}

static STableMeta* tableMetaClone(const STableMeta* pSrc) {
  STableMeta* pDst = NULL;
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  code = cloneTableMeta(pSrc, &pDst);
  QUERY_CHECK_CODE(code, lino, _return);

_return:
  if (TSDB_CODE_SUCCESS != code) {
    terrno = code;
    qError("%s failed at line %d, code:%s", __func__, lino, tstrerror(code));
  }
  return pDst;
}

static SVgroupsInfo* vgroupsInfoClone(const SVgroupsInfo* pSrc) {
  int32_t       len = VGROUPS_INFO_SIZE(pSrc);
  SVgroupsInfo* pDst = taosMemoryMalloc(len);
  if (NULL == pDst) {
    return NULL;
  }
  memcpy(pDst, pSrc, len);
  return pDst;
}

static SArray* functParamClone(const SArray* pSrc) {
  int32_t       len = sizeof(SArray) + pSrc->capacity * pSrc->elemSize;

  SArray* pDst = taosArrayInit(pSrc->capacity, pSrc->elemSize);
  if (NULL == pDst) {
    return NULL;
  }
  int32_t code = 0;
  for (int i = 0; i < TARRAY_SIZE(pSrc); ++i) {
    SFunctParam* pFunctParam = taosArrayGet(pSrc, i);
    SFunctParam* pNewFunctParam = (SFunctParam*)taosArrayPush(pDst, pFunctParam);

    if (NULL == pNewFunctParam) {
      return NULL;
    }
    pNewFunctParam->type = pFunctParam->type;
    pNewFunctParam->pCol = taosMemoryCalloc(1, sizeof(SColumn));
    if (!pNewFunctParam->pCol) {
      code = terrno;
      break;
    }
    memcpy(pNewFunctParam->pCol, pFunctParam->pCol, sizeof(SColumn));
  }
  if (TSDB_CODE_SUCCESS != code) {
    taosArrayDestroyEx(pDst, destroyFuncParam);
    return NULL;
  }

  return pDst;
}


static int32_t realTableNodeCopy(const SRealTableNode* pSrc, SRealTableNode* pDst) {
  COPY_BASE_OBJECT_FIELD(table, tableNodeCopy);
  COPY_SCALAR_FIELD(cqBindingId);
  CLONE_OBJECT_FIELD(pMeta, tableMetaClone);
  CLONE_OBJECT_FIELD(pVgroupList, vgroupsInfoClone);
  COPY_CHAR_ARRAY_FIELD(qualDbName);
  COPY_SCALAR_FIELD(ratio);
  // Copy external-source routing fields so cloned nodes (e.g. %%trows trigger table copy)
  // preserve the 3-seg path and route through translateExternalTableImpl correctly.
  COPY_SCALAR_FIELD(numPathSegments);
  memcpy(pDst->extSeg, pSrc->extSeg, sizeof(pSrc->extSeg));
  CLONE_NODE_FIELD(pExtTableNode);
  COPY_SCALAR_FIELD(placeholderType);
  if (pSrc->pAlignCols != NULL) {
    pDst->pAlignCols = taosArrayDup(pSrc->pAlignCols, NULL);
    if (NULL == pDst->pAlignCols) return terrno;
  }
  COPY_SCALAR_FIELD(outputRaw);
  COPY_SCALAR_FIELD(timeAlignRowOrder);
  return TSDB_CODE_SUCCESS;
}

static int32_t tempTableNodeCopy(const STempTableNode* pSrc, STempTableNode* pDst) {
  COPY_BASE_OBJECT_FIELD(table, tableNodeCopy);
  CLONE_NODE_FIELD(pSubquery);
  COPY_SCALAR_FIELD(hasExplicitAlias);
  if (pSrc->pAlignCols != NULL) {
    pDst->pAlignCols = taosArrayDup(pSrc->pAlignCols, NULL);
    if (NULL == pDst->pAlignCols) return terrno;
  }
  COPY_SCALAR_FIELD(outputRaw);
  COPY_SCALAR_FIELD(fromVstExpansion);
  return TSDB_CODE_SUCCESS;
}

static int32_t textTableNodeCopy(const STextTableNode* pSrc, STextTableNode* pDst) {
  COPY_BASE_OBJECT_FIELD(table, tableNodeCopy);
  CLONE_NODE_LIST_FIELD(pColDefs);
  // pRows: if non-NULL (before normalization), deep-clone; if NULL, skip
  if (pSrc->pRows != NULL) {
    CLONE_NODE_LIST_FIELD(pRows);
  } else {
    pDst->pRows = NULL;
  }
  COPY_SCALAR_FIELD(colCount);
  COPY_SCALAR_FIELD(rowCount);
  COPY_SCALAR_FIELD(primaryTsSlot);
  COPY_SCALAR_FIELD(hasPrimaryTs);
  COPY_SCALAR_FIELD(isSortedByTs);
  COPY_SCALAR_FIELD(blockBufLen);
  COPY_SCALAR_FIELD(numBlocks);
  // deep-copy pBlockBuf if present
  if (pSrc->pBlockBuf != NULL && pSrc->blockBufLen > 0) {
    pDst->pBlockBuf = taosMemoryMalloc(pSrc->blockBufLen);
    if (NULL == pDst->pBlockBuf) return TSDB_CODE_OUT_OF_MEMORY;
    memcpy(pDst->pBlockBuf, pSrc->pBlockBuf, pSrc->blockBufLen);
  } else {
    pDst->pBlockBuf = NULL;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t fileTableNodeCopy(const SFileTableNode* pSrc, SFileTableNode* pDst) {
  COPY_BASE_OBJECT_FIELD(table, tableNodeCopy);
  if (pSrc->path != NULL) {
    pDst->path = taosStrdup(pSrc->path);
    if (NULL == pDst->path) return TSDB_CODE_OUT_OF_MEMORY;
  }
  if (pSrc->schemaDecl != NULL) {
    pDst->schemaDecl = taosStrdup(pSrc->schemaDecl);
    if (NULL == pDst->schemaDecl) return TSDB_CODE_OUT_OF_MEMORY;
  }
  COPY_SCALAR_FIELD(header);
  COPY_SCALAR_FIELD(delimiter);
  if (pSrc->pColDefs != NULL) {
    CLONE_NODE_LIST_FIELD(pColDefs);
  }
  COPY_SCALAR_FIELD(colCount);
  COPY_SCALAR_FIELD(rowCount);
  COPY_SCALAR_FIELD(hasPrimaryTs);
  COPY_SCALAR_FIELD(primaryTsSlot);
  COPY_SCALAR_FIELD(isSortedByTs);
  COPY_SCALAR_FIELD(blockBufLen);
  COPY_SCALAR_FIELD(numBlocks);
  if (pSrc->pBlockBuf != NULL && pSrc->blockBufLen > 0) {
    pDst->pBlockBuf = taosMemoryMalloc(pSrc->blockBufLen);
    if (NULL == pDst->pBlockBuf) return TSDB_CODE_OUT_OF_MEMORY;
    memcpy(pDst->pBlockBuf, pSrc->pBlockBuf, pSrc->blockBufLen);
  } else {
    pDst->pBlockBuf = NULL;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t timeAlignTableNodeCopy(const STimeAlignTableNode* pSrc, STimeAlignTableNode* pDst) {
  COPY_BASE_OBJECT_FIELD(table, tableNodeCopy);
  COPY_CHAR_ARRAY_FIELD(dbName);
  COPY_CHAR_ARRAY_FIELD(tbName);
  COPY_SCALAR_FIELD(outputRaw);
  COPY_CHAR_POINT_FIELD(columnList);
  CLONE_NODE_FIELD(pRealTableNode);
  return TSDB_CODE_SUCCESS;
}

static int32_t joinTableNodeCopy(const SJoinTableNode* pSrc, SJoinTableNode* pDst) {
  COPY_BASE_OBJECT_FIELD(table, tableNodeCopy);
  COPY_SCALAR_FIELD(joinType);
  COPY_SCALAR_FIELD(subType);
  CLONE_NODE_LIST_FIELD(pWindowTime);
  CLONE_NODE_FIELD(pWindowOffset);
  CLONE_NODE_FIELD(pJLimit);
  CLONE_NODE_FIELD(addPrimCond);
  COPY_SCALAR_FIELD(hasSubQuery);
  COPY_SCALAR_FIELD(isCrossJoin);
  COPY_SCALAR_FIELD(isLowLevelJoin);
  COPY_SCALAR_FIELD(leftNoOrderedSubQuery);
  COPY_SCALAR_FIELD(rightNoOrderedSubQuery);
  //COPY_SCALAR_FIELD(condAlwaysTrue);
  //COPY_SCALAR_FIELD(condAlwaysFalse);
  CLONE_NODE_FIELD(pLeft);
  CLONE_NODE_FIELD(pRight);
  CLONE_NODE_FIELD(pOnCond);
  return TSDB_CODE_SUCCESS;
}

static int32_t placeHolderTableNodeCopy(const SPlaceHolderTableNode* pSrc, SPlaceHolderTableNode* pDst) {
  COPY_BASE_OBJECT_FIELD(table, tableNodeCopy);
  CLONE_OBJECT_FIELD(pMeta, tableMetaClone);
  CLONE_OBJECT_FIELD(pVgroupList, vgroupsInfoClone);
  COPY_SCALAR_FIELD(placeholderType);
  return TSDB_CODE_SUCCESS;
}

static int32_t targetNodeCopy(const STargetNode* pSrc, STargetNode* pDst) {
  COPY_SCALAR_FIELD(dataBlockId);
  COPY_SCALAR_FIELD(slotId);
  CLONE_NODE_FIELD(pExpr);
  return TSDB_CODE_SUCCESS;
}

static int32_t groupingSetNodeCopy(const SGroupingSetNode* pSrc, SGroupingSetNode* pDst) {
  COPY_SCALAR_FIELD(groupingSetType);
  CLONE_NODE_LIST_FIELD(pParameterList);
  return TSDB_CODE_SUCCESS;
}

static int32_t orderByExprNodeCopy(const SOrderByExprNode* pSrc, SOrderByExprNode* pDst) {
  CLONE_NODE_FIELD(pExpr);
  COPY_SCALAR_FIELD(order);
  COPY_SCALAR_FIELD(nullOrder);
  COPY_SCALAR_FIELD(isWindowKey);
  COPY_SCALAR_FIELD(isQueryPartitionKey);
  return TSDB_CODE_SUCCESS;
}

static int32_t limitNodeCopy(const SLimitNode* pSrc, SLimitNode* pDst) {
  CLONE_NODE_FIELD(limit);
  CLONE_NODE_FIELD(offset);
  return TSDB_CODE_SUCCESS;
}

static int32_t stateWindowNodeCopy(const SStateWindowNode* pSrc, SStateWindowNode* pDst) {
  CLONE_NODE_FIELD(pCol);
  CLONE_NODE_LIST_FIELD(pExprList);
  CLONE_NODE_FIELD(pTrueForLimit);
  CLONE_NODE_FIELD(pExtend);
  CLONE_NODE_LIST_FIELD(pZerothList);
  return TSDB_CODE_SUCCESS;
}

static int32_t eventWindowNodeCopy(const SEventWindowNode* pSrc, SEventWindowNode* pDst) {
  CLONE_NODE_FIELD(pCol);
  CLONE_NODE_FIELD(pStartCond);
  CLONE_NODE_FIELD(pEndCond);
  CLONE_NODE_FIELD(pTrueForLimit);
  return TSDB_CODE_SUCCESS;
}

static int32_t eventStartLeafNodeCopy(const SEventStartLeafNode* pSrc, SEventStartLeafNode* pDst) {
  CLONE_NODE_FIELD(pCond);
  CLONE_NODE_FIELD(pTrueFor);
  return TSDB_CODE_SUCCESS;
}

static int32_t countWindowNodeCopy(const SCountWindowNode* pSrc, SCountWindowNode* pDst) {
  CLONE_NODE_FIELD(pCol);
  COPY_SCALAR_FIELD(windowCount);
  COPY_SCALAR_FIELD(windowSliding);
  return TSDB_CODE_SUCCESS;
}

static int32_t anomalyWindowNodeCopy(const SAnomalyWindowNode* pSrc, SAnomalyWindowNode* pDst) {
  CLONE_NODE_FIELD(pCol);
  CLONE_NODE_LIST_FIELD(pExpr);
  COPY_CHAR_ARRAY_FIELD(anomalyOpt);
  return TSDB_CODE_SUCCESS;
}

static int32_t externalWindowNodeCopy(const SExternalWindowNode* pSrc, SExternalWindowNode* pDst) {
  CLONE_NODE_FIELD(pCol);
  CLONE_NODE_LIST_FIELD(pProjectionList);
  CLONE_NODE_LIST_FIELD(pAggFuncList);
  COPY_OBJECT_FIELD(timeRange, sizeof(STimeWindow));
  CLONE_NODE_FIELD(pTimeRange);
  // timezone is never set for external_window nodes; propagate NULL
  pDst->timezone = NULL;
  CLONE_NODE_FIELD(pSubquery);
  CLONE_NODE_FIELD(pFill);
  COPY_CHAR_ARRAY_FIELD(aliasName);
  return TSDB_CODE_SUCCESS;
}

static int32_t sessionWindowNodeCopy(const SSessionWindowNode* pSrc, SSessionWindowNode* pDst) {
  CLONE_NODE_FIELD_EX(pCol, SColumnNode*);
  CLONE_NODE_FIELD_EX(pGap, SValueNode*);
  return TSDB_CODE_SUCCESS;
}

static int32_t intervalWindowNodeCopy(const SIntervalWindowNode* pSrc, SIntervalWindowNode* pDst) {
  pDst->pSourceCols = NULL;
  CLONE_NODE_FIELD(pCol);
  CLONE_NODE_FIELD(pInterval);
  CLONE_NODE_FIELD(pOffset);
  CLONE_NODE_FIELD(pSliding);
  CLONE_NODE_FIELD(pSOffset);
  CLONE_NODE_LIST_FIELD(pSourceCols);
  CLONE_NODE_FIELD(pFill);
  COPY_OBJECT_FIELD(timeRange, sizeof(STimeWindow));
  pDst->timezone = NULL;
  return TSDB_CODE_SUCCESS;
}

static int32_t streamTriggerOptionsCopy(const SStreamTriggerOptions* pSrc, SStreamTriggerOptions* pDst) {
  CLONE_NODE_FIELD(pPreFilter);
  CLONE_NODE_FIELD(pWaterMark);
  CLONE_NODE_FIELD(pMaxDelay);
  CLONE_NODE_FIELD(pExpiredTime);
  CLONE_NODE_FIELD(pFillHisStartTime);
  CLONE_NODE_FIELD(pIdleTimeout);
  COPY_SCALAR_FIELD(pEventType);
  COPY_SCALAR_FIELD(fillHistoryStartTime);
  COPY_SCALAR_FIELD(ignoreDisorder);
  COPY_SCALAR_FIELD(deleteRecalc);
  COPY_SCALAR_FIELD(deleteOutputTable);
  COPY_SCALAR_FIELD(fillHistory);
  COPY_SCALAR_FIELD(fillHistoryFirst);
  COPY_SCALAR_FIELD(calcNotifyOnly);
  COPY_SCALAR_FIELD(lowLatencyCalc);
  COPY_SCALAR_FIELD(forceOutput);
  COPY_SCALAR_FIELD(ignoreNoDataTrigger);
  COPY_SCALAR_FIELD(flushOnOuterClose);
  return TSDB_CODE_SUCCESS;
}

static int32_t streamNotifyOptionsCopy(const SStreamNotifyOptions* pSrc, SStreamNotifyOptions* pDst) {
  CLONE_NODE_LIST_FIELD(pAddrUrls);
  CLONE_NODE_FIELD(pWhere);
  COPY_SCALAR_FIELD(eventType);
  COPY_SCALAR_FIELD(notifyType);
  COPY_SCALAR_FIELD(hasNotifyPersist);
  COPY_SCALAR_FIELD(hasNotifyDb);
  COPY_CHAR_ARRAY_FIELD(notifyDb);
  return TSDB_CODE_SUCCESS;
}

static int32_t streamTriggerNodeCopy(const SStreamTriggerNode* pSrc, SStreamTriggerNode* pDst) {
  CLONE_NODE_FIELD(pTriggerWindow);
  CLONE_NODE_FIELD(pTrigerTable);
  CLONE_NODE_FIELD(pOptions);
  CLONE_NODE_FIELD(pNotify);
  CLONE_NODE_LIST_FIELD(pPartitionList);
  CLONE_NODE_LIST_FIELD(pRollupTagList);
  return TSDB_CODE_SUCCESS;
}

static int32_t streamTagDefNodeCopy(const SStreamTagDefNode* pSrc, SStreamTagDefNode* pDst) {
  COPY_CHAR_ARRAY_FIELD(tagName);
  COPY_OBJECT_FIELD(dataType, sizeof(SDataType));
  CLONE_NODE_FIELD(pTagExpr);
  return TSDB_CODE_SUCCESS;
}

static int32_t periodWindowNodeCopy(const SPeriodWindowNode* pSrc, SPeriodWindowNode* pDst) {
  CLONE_NODE_FIELD(pPeroid);
  CLONE_NODE_FIELD(pOffset);
  return TSDB_CODE_SUCCESS;
}

static int32_t streamWindowPlanNodeCopy(const SStreamWindowPlanNode* pSrc, SStreamWindowPlanNode* pDst) {
  CLONE_NODE_LIST_FIELD(pLayers);
  return TSDB_CODE_SUCCESS;
}

static int32_t streamWindowLayerNodeCopy(const SStreamWindowLayerNode* pSrc, SStreamWindowLayerNode* pDst) {
  COPY_CHAR_ARRAY_FIELD(name);
  CLONE_NODE_FIELD(pWindow);
  return TSDB_CODE_SUCCESS;
}

static int32_t nodeListNodeCopy(const SNodeListNode* pSrc, SNodeListNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, exprNodeCopy);
  CLONE_NODE_LIST_FIELD(pNodeList);
  return TSDB_CODE_SUCCESS;
}

static int32_t fillNodeCopy(const SFillNode* pSrc, SFillNode* pDst) {
  COPY_SCALAR_FIELD(mode);
  CLONE_NODE_FIELD(pValues);
  CLONE_NODE_FIELD(pWStartTs);
  COPY_OBJECT_FIELD(timeRange, sizeof(STimeWindow));
  CLONE_NODE_FIELD(pTimeRange);
  CLONE_NODE_FIELD(pSurroundingTime);
  return TSDB_CODE_SUCCESS;
}

static int32_t whenThenNodeCopy(const SWhenThenNode* pSrc, SWhenThenNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, exprNodeCopy);
  CLONE_NODE_FIELD(pWhen);
  CLONE_NODE_FIELD(pThen);
  return TSDB_CODE_SUCCESS;
}

static int32_t caseWhenNodeCopy(const SCaseWhenNode* pSrc, SCaseWhenNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, exprNodeCopy);
  CLONE_NODE_FIELD(pCase);
  CLONE_NODE_FIELD(pElse);
  CLONE_NODE_LIST_FIELD(pWhenThenList);
  COPY_SCALAR_FIELD(tz);
  COPY_SCALAR_FIELD(charsetCxt);
  return TSDB_CODE_SUCCESS;
}

static void destroyHintParam(void* pParam) { taosMemoryFree(((SHintParam*)pParam)->value); }

static SArray* hintParamsClone(const SArray* pSrc) {
  SArray* pDst = taosArrayInit(taosArrayGetSize(pSrc), sizeof(SHintParam));
  if (NULL == pDst) {
    return NULL;
  }

  for (int32_t i = 0; i < taosArrayGetSize(pSrc); ++i) {
    const SHintParam* pParam = taosArrayGet(pSrc, i);
    SHintParam        param = {.type = pParam->type};
    if (NULL != pParam->value) {
      param.value = taosStrdup(pParam->value);
      if (NULL == param.value) {
        taosArrayDestroyEx(pDst, destroyHintParam);
        return NULL;
      }
    }
    if (NULL == taosArrayPush(pDst, &param)) {
      taosMemoryFree(param.value);
      taosArrayDestroyEx(pDst, destroyHintParam);
      return NULL;
    }
  }

  return pDst;
}

static int32_t copyHintParams(const SHintNode* pSrc, SHintNode* pDst) {
  if (NULL == pSrc->pParams) {
    pDst->pParams = NULL;
  } else {
    pDst->pParams = hintParamsClone(pSrc->pParams);
    if (NULL == pDst->pParams) {
      return terrno;
    }
  }
  if (HINT_PARA_CONTROL == pSrc->option && NULL != pSrc->value) {
    const SParaControlHint* src = (const SParaControlHint*)pSrc->value;
    SParaControlHint* dst = taosMemoryCalloc(1, sizeof(*dst));
    if (NULL == dst) return terrno;
    *dst = *src;
    if (src->rawRules != NULL) {
      dst->rawRules = taosStrdup(src->rawRules);
      if (dst->rawRules == NULL) {
        taosMemoryFree(dst);
        return terrno;
      }
    }
    if (src->pOperatorRules != NULL) {
      dst->pOperatorRules = taosArrayInit(taosArrayGetSize(src->pOperatorRules), sizeof(SParaOperatorRuleHint));
      if (NULL == dst->pOperatorRules) {
        taosMemoryFree(dst->rawRules);
        taosMemoryFree(dst);
        return terrno;
      }
      for (int32_t i = 0; i < taosArrayGetSize(src->pOperatorRules); ++i) {
        const SParaOperatorRuleHint* srcRule = taosArrayGet(src->pOperatorRules, i);
        SParaOperatorRuleHint        dstRule = *srcRule;
        dstRule.pOrdinals = srcRule->pOrdinals == NULL ? NULL : taosArrayDup(srcRule->pOrdinals, NULL);
        if ((srcRule->pOrdinals != NULL && NULL == dstRule.pOrdinals) ||
            NULL == taosArrayPush(dst->pOperatorRules, &dstRule)) {
          taosArrayDestroy(dstRule.pOrdinals);
          for (int32_t j = 0; j < taosArrayGetSize(dst->pOperatorRules); ++j) {
            SParaOperatorRuleHint* pRule = taosArrayGet(dst->pOperatorRules, j);
            taosArrayDestroy(pRule->pOrdinals);
          }
          taosArrayDestroy(dst->pOperatorRules);
          taosMemoryFree(dst->rawRules);
          taosMemoryFree(dst);
          return terrno;
        }
      }
    }
    pDst->value = dst;
    return TSDB_CODE_SUCCESS;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t hintNodeCopy(const SHintNode* pSrc, SHintNode* pDst) {
  COPY_SCALAR_FIELD(type);
  COPY_SCALAR_FIELD(option);
  return copyHintParams(pSrc, pDst);
}

static int32_t windowOffsetCopy(const SWindowOffsetNode* pSrc, SWindowOffsetNode* pDst) {
  COPY_SCALAR_FIELD(type);
  CLONE_NODE_FIELD(pStartOffset);
  CLONE_NODE_FIELD(pEndOffset);
  return TSDB_CODE_SUCCESS;
}

static int32_t sqlWindowBoundCopy(const SSqlWindowBound* pSrc, SSqlWindowBound* pDst) {
  COPY_SCALAR_FIELD(boundType);
  CLONE_NODE_FIELD(pOffset);
  return TSDB_CODE_SUCCESS;
}

static int32_t sqlWindowFrameCopy(const SWindowFrameNode* pSrc, SWindowFrameNode* pDst) {
  COPY_SCALAR_FIELD(frameUnit);
  COPY_SCALAR_FIELD(explicitFrame);
  int32_t code = sqlWindowBoundCopy(&pSrc->start, &pDst->start);
  if (TSDB_CODE_SUCCESS == code) {
    code = sqlWindowBoundCopy(&pSrc->end, &pDst->end);
  }
  return code;
}

static int32_t sqlWindowSpecCopy(const SWindowSpecNode* pSrc, SWindowSpecNode* pDst) {
  COPY_CHAR_ARRAY_FIELD(refWindowName);
  CLONE_NODE_LIST_FIELD(pPartitionByList);
  CLONE_NODE_LIST_FIELD(pOrderByList);
  CLONE_NODE_FIELD(pFrame);
  return TSDB_CODE_SUCCESS;
}

static int32_t sqlNamedWindowCopy(const SNamedWindowNode* pSrc, SNamedWindowNode* pDst) {
  COPY_CHAR_ARRAY_FIELD(windowName);
  CLONE_NODE_FIELD(pSpec);
  return TSDB_CODE_SUCCESS;
}

static int32_t virtualTableNodeCopy(const SVirtualTableNode * pSrc, SVirtualTableNode* pDst) {
  COPY_BASE_OBJECT_FIELD(table, tableNodeCopy);
  COPY_SCALAR_FIELD(cqBindingId);
  COPY_SCALAR_FIELD(placeholderType);
  COPY_SCALAR_FIELD(hasFilterCond);
  COPY_SCALAR_FIELD(hasReferenceBinding);
  COPY_SCALAR_FIELD(sameRefPrecision);
  CLONE_OBJECT_FIELD(pMeta, tableMetaClone);
  CLONE_OBJECT_FIELD(pVgroupList, vgroupsInfoClone);
  CLONE_NODE_LIST_FIELD(refTables);
  if (pSrc->pExtSourceNames) {
    int32_t sz = taosArrayGetSize(pSrc->pExtSourceNames);
    pDst->pExtSourceNames = taosArrayInit(sz, POINTER_BYTES);
    if (NULL == pDst->pExtSourceNames) return terrno;
    for (int32_t i = 0; i < sz; i++) {
      char* s = taosStrdup(taosArrayGetP(pSrc->pExtSourceNames, i));
      if (NULL == s) return terrno;
      if (NULL == taosArrayPush(pDst->pExtSourceNames, &s)) return terrno;
    }
  }
  if (pSrc->pAlignCols != NULL) {
    pDst->pAlignCols = taosArrayDup(pSrc->pAlignCols, NULL);
    if (NULL == pDst->pAlignCols) return terrno;
  }
  COPY_SCALAR_FIELD(outputRaw);
  return TSDB_CODE_SUCCESS;
}

static int32_t timeRangeNodeCopy(const STimeRangeNode* pSrc, STimeRangeNode* pDst) {
  COPY_SCALAR_FIELD(type);
  CLONE_NODE_FIELD(pStart);
  CLONE_NODE_FIELD(pEnd);
  CLONE_NODE_LIST_FIELD(pAlignRangeCols);
  COPY_SCALAR_FIELD(needCalc);
  return TSDB_CODE_SUCCESS;
}

static int32_t remoteValueCopy(const SRemoteValueNode* pSrc, SRemoteValueNode* pDst) {
  COPY_BASE_OBJECT_FIELD(val, valueNodeCopy);
  //COPY_SCALAR_FIELD(valSet);
  COPY_SCALAR_FIELD(subQIdx);
  COPY_SCALAR_FIELD(renderMode);
  CLONE_NODE_FIELD(pRemotePlan);
  return TSDB_CODE_SUCCESS;
}

static int32_t remoteValueListCopy(const SRemoteValueListNode* pSrc, SRemoteValueListNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, exprNodeCopy);
  COPY_SCALAR_FIELD(flag);
  COPY_SCALAR_FIELD(targetType);
  COPY_SCALAR_FIELD(targetTypeMod);
  COPY_SCALAR_FIELD(hasValue);
  COPY_SCALAR_FIELD(filterValueType);
  COPY_SCALAR_FIELD(filterValueTypeMod);
  COPY_SCALAR_FIELD(subQIdx);
  if (pSrc->inSubquerySql) {
    pDst->inSubquerySql = taosStrdup(pSrc->inSubquerySql);
    if (!pDst->inSubquerySql) return TSDB_CODE_OUT_OF_MEMORY;
  }
  COPY_SCALAR_FIELD(renderMode);
  CLONE_NODE_FIELD(pRemotePlan);
  return TSDB_CODE_SUCCESS;
}

static int32_t remoteRowCopy(const SRemoteRowNode* pSrc, SRemoteRowNode* pDst) {
  COPY_BASE_OBJECT_FIELD(val, valueNodeCopy);
  COPY_SCALAR_FIELD(isMinVal);
  COPY_SCALAR_FIELD(valSet);
  COPY_SCALAR_FIELD(hasValue);
  COPY_SCALAR_FIELD(hasNull);
  COPY_SCALAR_FIELD(subQIdx);
  if (pSrc->pSubquerySql) {
    pDst->pSubquerySql = taosStrdup(pSrc->pSubquerySql);
    if (!pDst->pSubquerySql) return TSDB_CODE_OUT_OF_MEMORY;
  }
  COPY_SCALAR_FIELD(renderMode);
  CLONE_NODE_FIELD(pRemotePlan);
  return TSDB_CODE_SUCCESS;
}

static int32_t remoteZeroRowsCopy(const SRemoteZeroRowsNode* pSrc, SRemoteZeroRowsNode* pDst) {
  COPY_BASE_OBJECT_FIELD(val, valueNodeCopy);
  COPY_SCALAR_FIELD(subQIdx);
  COPY_SCALAR_FIELD(renderMode);
  CLONE_NODE_FIELD(pRemotePlan);
  return TSDB_CODE_SUCCESS;
}

static int32_t remoteTableCopy(const SRemoteTableNode* pSrc, SRemoteTableNode* pDst) {
  COPY_SCALAR_FIELD(type);
  COPY_SCALAR_FIELD(flag);
  COPY_SCALAR_FIELD(resCols);
  // pResBlks is runtime-owned result storage and must not be shared across clones.
  pDst->pResBlks = NULL;
  pDst->flag &= ~REMOTE_TABLE_FLAG_RES_ALLOCED;
  COPY_SCALAR_FIELD(subQIdx);
  return TSDB_CODE_SUCCESS;
}

static int32_t updateTagValueNodeCopy(const SUpdateTagValueNode* pSrc, SUpdateTagValueNode* pDst) {
  COPY_CHAR_ARRAY_FIELD(tagName);
  CLONE_NODE_FIELD(pVal);
  if (pSrc->regexp != NULL) {
    pDst->regexp = taosStrdup(pSrc->regexp);
    if (NULL == pDst->regexp) {
      return TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  if (pSrc->replacement != NULL) {
    pDst->replacement = taosStrdup(pSrc->replacement);
    if (NULL == pDst->replacement) {
      taosMemoryFreeClear(pDst->regexp);
      return TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t alterTableUpdateTagValClauseCopy(const SAlterTableUpdateTagValClause* pSrc, SAlterTableUpdateTagValClause* pDst) {
  COPY_CHAR_ARRAY_FIELD(dbName);
  COPY_CHAR_ARRAY_FIELD(tableName);
  CLONE_NODE_LIST_FIELD(pTagList);
  return TSDB_CODE_SUCCESS;
}

static int32_t alterTableStmtCopy(const SAlterTableStmt* pSrc, SAlterTableStmt* pDst) {
  COPY_CHAR_ARRAY_FIELD(dbName);
  COPY_CHAR_ARRAY_FIELD(tableName);
  COPY_SCALAR_FIELD(alterType);
  COPY_CHAR_ARRAY_FIELD(colName);
  COPY_CHAR_ARRAY_FIELD(newColName);
  CLONE_NODE_FIELD(pOptions);
  COPY_OBJECT_FIELD(dataType, sizeof(SDataType));
  CLONE_NODE_FIELD(pVal);
  CLONE_NODE_FIELD(pColOptions);
  CLONE_NODE_LIST_FIELD(pList);
  COPY_CHAR_ARRAY_FIELD(refSourceName);
  COPY_CHAR_ARRAY_FIELD(refSchemaName);
  COPY_CHAR_ARRAY_FIELD(refDbName);
  COPY_CHAR_ARRAY_FIELD(refTableName);
  COPY_CHAR_ARRAY_FIELD(refColName);
  COPY_SCALAR_FIELD(refType);
  COPY_SCALAR_FIELD(refPathParts);
  COPY_SCALAR_FIELD(bindingKind);
  COPY_CHAR_ARRAY_FIELD(referenceAlias);
  COPY_CHAR_ARRAY_FIELD(timeColumn);
  CLONE_NODE_FIELD(pWhere);
  CLONE_NODE_FIELD(pFilterCond);
  CLONE_NODE_FIELD(pSeriesDecl);
  COPY_CHAR_ARRAY_FIELD(seriesAlias);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicNodeCopy(const SLogicNode* pSrc, SLogicNode* pDst) {
  COPY_OBJECT_FIELD(paraPlan, sizeof(SParaOperatorPlanInfo));
  pDst->paraPlan.para.pRangeBounds = NULL;
  pDst->paraPlan.para.pRangeBoundsOwned = false;
  if (pSrc->paraPlan.para.pRangeBounds != NULL) {
    pDst->paraPlan.para.pRangeBounds = taosArrayDup(pSrc->paraPlan.para.pRangeBounds, NULL);
    if (NULL == pDst->paraPlan.para.pRangeBounds) return terrno;
    pDst->paraPlan.para.pRangeBoundsOwned = true;
  }
  CLONE_NODE_LIST_FIELD(pTargets);
  CLONE_NODE_FIELD(pConditions);
  CLONE_NODE_LIST_FIELD(pChildren);
  COPY_SCALAR_FIELD(optimizedFlag);
  COPY_SCALAR_FIELD(precision);
  CLONE_NODE_FIELD(pLimit);
  CLONE_NODE_FIELD(pSlimit);
  COPY_SCALAR_FIELD(requireDataOrder);
  COPY_SCALAR_FIELD(resultDataOrder);
  COPY_SCALAR_FIELD(groupAction);
  COPY_SCALAR_FIELD(inputTsOrder);
  COPY_SCALAR_FIELD(outputTsOrder);
  COPY_SCALAR_FIELD(dynamicOp);
  COPY_SCALAR_FIELD(forceCreateNonBlockingOptr);
  COPY_SCALAR_FIELD(preserveGroupId);
  CLONE_NODE_LIST_FIELD(pHint);
  return TSDB_CODE_SUCCESS;
}


static STimeWindow* timeWindowClone(const STimeWindow* pSrc) {
  STimeWindow* pDst = taosMemoryMalloc(sizeof(*pSrc));
  if (NULL == pDst) {
    return NULL;
  }
  memcpy(pDst, pSrc, sizeof(*pSrc));
  return pDst;
}

static SArray* alignSeedColsClone(const SArray* pSrc) {
  return taosArrayDup(pSrc, NULL);
}

static int32_t logicScanCopy(const SScanLogicNode* pSrc, SScanLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  CLONE_NODE_LIST_FIELD(pScanCols);
  CLONE_NODE_LIST_FIELD(pScanPseudoCols);
  CLONE_NODE_LIST_FIELD(pAlignCols);
  COPY_SCALAR_FIELD(tableType);
  COPY_SCALAR_FIELD(tableId);
  COPY_SCALAR_FIELD(stableId);
  COPY_SCALAR_FIELD(tableHasPk);
  CLONE_OBJECT_FIELD(pVgroupList, vgroupsInfoClone);
  COPY_SCALAR_FIELD(scanType);
  COPY_OBJECT_FIELD(scanSeq[0], sizeof(uint8_t) * 2);
  COPY_SCALAR_FIELD(twoPassRescanSource);
  COPY_SCALAR_FIELD(temporalCarry);
  COPY_SCALAR_FIELD(temporalWinExpand);
  COPY_SCALAR_FIELD(temporalWinBeginOffset);
  COPY_SCALAR_FIELD(temporalWinEndOffset);
  COPY_OBJECT_FIELD(scanRange, sizeof(STimeWindow));
  CLONE_OBJECT_FIELD(pExtScanRange, timeWindowClone);
  COPY_SCALAR_FIELD(interpMode);
  COPY_SCALAR_FIELD(interpFillMode);
  CLONE_NODE_FIELD(pTimeRange);
  CLONE_NODE_FIELD(pExtTimeRange);
  CLONE_NODE_FIELD(pPrimaryCond);
  COPY_OBJECT_FIELD(tableName, sizeof(SName));
  COPY_SCALAR_FIELD(showRewrite);
  COPY_SCALAR_FIELD(xnodeDsnOutputMode);
  COPY_SCALAR_FIELD(ratio);
  CLONE_NODE_LIST_FIELD(pDynamicScanFuncs);
  COPY_SCALAR_FIELD(dataRequired);
  COPY_SCALAR_FIELD(lastScanType);
  COPY_SCALAR_FIELD(alignSourceRange);
  COPY_SCALAR_FIELD(alignSeedMode);
  CLONE_OBJECT_FIELD(pAlignSeedPrevCols, alignSeedColsClone);
  CLONE_OBJECT_FIELD(pAlignSeedNextCols, alignSeedColsClone);
  COPY_SCALAR_FIELD(intervalLimit);
  COPY_SCALAR_FIELD(interval);
  COPY_SCALAR_FIELD(offset);
  COPY_SCALAR_FIELD(sliding);
  COPY_SCALAR_FIELD(intervalUnit);
  COPY_SCALAR_FIELD(slidingUnit);
  COPY_SCALAR_FIELD(fastInterval);
  COPY_SCALAR_FIELD(exInterval);
  COPY_SCALAR_FIELD(firstDayOfWeek);
  COPY_SCALAR_FIELD(timezone);
  COPY_CHAR_ARRAY_FIELD(timezoneName);
  CLONE_NODE_FIELD(pTagCond);
  CLONE_NODE_FIELD(pTagIndexCond);
  COPY_SCALAR_FIELD(triggerType);
  COPY_SCALAR_FIELD(watermark);
  COPY_SCALAR_FIELD(deleteMark);
  COPY_SCALAR_FIELD(igExpired);
  COPY_SCALAR_FIELD(igCheckUpdate);
  CLONE_NODE_LIST_FIELD(pGroupTags);
  COPY_SCALAR_FIELD(groupSort);
  COPY_SCALAR_FIELD(cacheLastMode);
  COPY_SCALAR_FIELD(igLastNull);
  COPY_SCALAR_FIELD(groupOrderScan);
  COPY_SCALAR_FIELD(onlyMetaCtbIdx);
  COPY_SCALAR_FIELD(filesetDelimited);
  COPY_SCALAR_FIELD(isCountByTag);
  CLONE_NODE_LIST_FIELD(pEmptyGroupTags);
  CLONE_OBJECT_FIELD(pFuncTypes, functParamClone);
  COPY_SCALAR_FIELD(paraTablesSort);
  COPY_SCALAR_FIELD(smallDataTsSort);
  COPY_SCALAR_FIELD(smallDataScanSort);
  COPY_SCALAR_FIELD(needSplit);
  COPY_SCALAR_FIELD(noPseudoRefAfterGrp);
  COPY_SCALAR_FIELD(virtualStableScan);
  COPY_SCALAR_FIELD(outputTsPrecision);
  COPY_SCALAR_FIELD(placeholderType);
  COPY_SCALAR_FIELD(phTbnameScan);
  // --- external scan extension ---
  COPY_SCALAR_FIELD(fqPushdownFlags);
  CLONE_NODE_FIELD(pExtTableNode);
  CLONE_NODE_LIST_FIELD(pFqAggFuncs);
  CLONE_NODE_LIST_FIELD(pFqGroupKeys);
  CLONE_NODE_LIST_FIELD(pFqSortKeys);
  CLONE_NODE_FIELD(pFqLimit);
  CLONE_NODE_LIST_FIELD(pFqJoinTables);
  CLONE_NODE_FIELD(pRemoteLogicPlan);
  CLONE_NODE_FIELD(pPushedConditions);
  COPY_SCALAR_FIELD(bindingKind);
  COPY_CHAR_ARRAY_FIELD(referenceAlias);
  COPY_CHAR_ARRAY_FIELD(timeColumn);
  COPY_SCALAR_FIELD(referenceUid);
  COPY_SCALAR_FIELD(expectedRversion);
  COPY_SCALAR_FIELD(referenceVgId);
  COPY_SCALAR_FIELD(referenceEpSet);
  COPY_CHAR_ARRAY_FIELD(referenceDbFName);
  CLONE_NODE_FIELD(pReferenceFilter);
  // --- table count scan extension ---
  COPY_SCALAR_FIELD(tbCountType);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicVirtualScanCopy(const SVirtualScanLogicNode * pSrc, SVirtualScanLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  COPY_SCALAR_FIELD(hasFilterCond);
  CLONE_NODE_LIST_FIELD(pDeferredSourceScans);
  CLONE_NODE_FIELD(pDeferredPrimaryCond);
  CLONE_NODE_FIELD(deferredSourceLimit);
  COPY_SCALAR_FIELD(deferredScanRange);
  COPY_SCALAR_FIELD(deferredScanOrder);
  COPY_SCALAR_FIELD(hasDeferredScanRange);
  COPY_SCALAR_FIELD(deferredScanPathDone);
  COPY_SCALAR_FIELD(canDeferSources);
  COPY_SCALAR_FIELD(hasReferenceBinding);
  COPY_SCALAR_FIELD(sameRefPrecision);
  COPY_SCALAR_FIELD(scanAllCols);
  COPY_SCALAR_FIELD(prunedDataScan);
  CLONE_NODE_LIST_FIELD(pScanCols);
  CLONE_NODE_LIST_FIELD(pScanPseudoCols);
  CLONE_NODE_LIST_FIELD(pAlignCols);
  COPY_SCALAR_FIELD(tableType);
  COPY_SCALAR_FIELD(tableId);
  COPY_SCALAR_FIELD(stableId);
  CLONE_OBJECT_FIELD(pVgroupList, vgroupsInfoClone);
  COPY_SCALAR_FIELD(scanType);
  COPY_OBJECT_FIELD(tableName, sizeof(SName));
  CLONE_NODE_LIST_FIELD(pTagRefSources);
  CLONE_NODE_LIST_FIELD(pLocalTags);
  CLONE_NODE_LIST_FIELD(pRefTagCols);
  CLONE_NODE_LIST_FIELD(pConstRefTags);
  CLONE_NODE_FIELD(pTagFilterCond);
  COPY_SCALAR_FIELD(hasTagRef);
  COPY_SCALAR_FIELD(hasLocalTag);
  COPY_SCALAR_FIELD(twoPassMode);
  COPY_SCALAR_FIELD(hasConstRefTag);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicJoinCopy(const SJoinLogicNode* pSrc, SJoinLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  COPY_SCALAR_FIELD(joinType);
  COPY_SCALAR_FIELD(subType);
  COPY_SCALAR_FIELD(joinAlgo);
  CLONE_NODE_FIELD(pWindowOffset);
  CLONE_NODE_FIELD(pJLimit);
  CLONE_NODE_FIELD(addPrimEqCond);
  CLONE_NODE_FIELD(pPrimKeyEqCond);
  CLONE_NODE_FIELD(pColEqCond);
  CLONE_NODE_FIELD(pColOnCond);
  CLONE_NODE_FIELD(pTagEqCond);
  CLONE_NODE_FIELD(pTagOnCond);
  CLONE_NODE_FIELD(pFullOnCond);
  CLONE_NODE_LIST_FIELD(pLeftEqNodes);
  CLONE_NODE_LIST_FIELD(pRightEqNodes);
  COPY_SCALAR_FIELD(allEqTags);
  COPY_SCALAR_FIELD(isSingleTableJoin);
  COPY_SCALAR_FIELD(scalarSubqueryJoin);
  COPY_SCALAR_FIELD(hasSubQuery);
  COPY_SCALAR_FIELD(isCrossJoin);
  COPY_SCALAR_FIELD(isLowLevelJoin);
  COPY_SCALAR_FIELD(seqWinGroup);
  COPY_SCALAR_FIELD(grpJoin);
  COPY_SCALAR_FIELD(multiGroupJoin);
  COPY_SCALAR_FIELD(countOnly);
  COPY_SCALAR_FIELD(countOnlyTsSet);
  COPY_SCALAR_FIELD(countOnlyTsCounted);
  COPY_SCALAR_FIELD(joinAlgoHint);
  COPY_SCALAR_FIELD(batchScanHint);
  COPY_SCALAR_FIELD(noPrimKeyEqCond);
  COPY_SCALAR_FIELD(leftConstPrimGot);
  COPY_SCALAR_FIELD(rightConstPrimGot);
  COPY_SCALAR_FIELD(leftNoOrderedSubQuery);
  COPY_SCALAR_FIELD(rightNoOrderedSubQuery);
  CLONE_NODE_FIELD(pLeftOnCond);
  CLONE_NODE_FIELD(pRightOnCond);
  COPY_SCALAR_FIELD(timeRangeTarget);
  COPY_OBJECT_FIELD(timeRange, sizeof(STimeWindow));  
  return TSDB_CODE_SUCCESS;
}

static int32_t logicAggCopy(const SAggLogicNode* pSrc, SAggLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  CLONE_NODE_LIST_FIELD(pGroupKeys);
  CLONE_NODE_LIST_FIELD(pAggFuncs);
  COPY_SCALAR_FIELD(hasLastRow);
  COPY_SCALAR_FIELD(hasLast);
  COPY_SCALAR_FIELD(hasTimeLineFunc);
  COPY_SCALAR_FIELD(onlyHasKeepOrderFunc);
  COPY_SCALAR_FIELD(hasGroupKeyOptimized);
  COPY_SCALAR_FIELD(isGroupTb);
  COPY_SCALAR_FIELD(isPartTb);
  COPY_SCALAR_FIELD(hasGroup);
  COPY_SCALAR_FIELD(concurrentLastScan);
  COPY_SCALAR_FIELD(partialAgg);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicRowsetSourceCopy(const SRowsetSourceLogicNode* pSrc, SRowsetSourceLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  COPY_SCALAR_FIELD(colCount);
  COPY_SCALAR_FIELD(numBlocks);
  COPY_SCALAR_FIELD(totalRows);
  COPY_SCALAR_FIELD(hasPrimaryTs);
  COPY_SCALAR_FIELD(isSortedByTs);
  COPY_SCALAR_FIELD(primaryTsSlot);
  COPY_SCALAR_FIELD(blockBufLen);
  if (pSrc->pBlockBuf != NULL && pSrc->blockBufLen > 0) {
    pDst->pBlockBuf = taosMemoryMalloc(pSrc->blockBufLen);
    if (NULL == pDst->pBlockBuf) return TSDB_CODE_OUT_OF_MEMORY;
    memcpy(pDst->pBlockBuf, pSrc->pBlockBuf, pSrc->blockBufLen);
  } else {
    pDst->pBlockBuf = NULL;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t logicProjectCopy(const SProjectLogicNode* pSrc, SProjectLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  CLONE_NODE_LIST_FIELD(pProjections);
  COPY_CHAR_ARRAY_FIELD(stmtName);
  COPY_SCALAR_FIELD(ignoreGroupId);
  COPY_SCALAR_FIELD(inputIgnoreGroup);
  COPY_SCALAR_FIELD(isSetOpProj);
  COPY_SCALAR_FIELD(isUnionDedup);
  COPY_SCALAR_FIELD(timeAlignProject);
  COPY_SCALAR_FIELD(timeAlignOutputOrder);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicVnodeModifCopy(const SVnodeModifyLogicNode* pSrc, SVnodeModifyLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  COPY_SCALAR_FIELD(modifyType);
  COPY_SCALAR_FIELD(msgType);
  CLONE_NODE_FIELD(pAffectedRows);
  CLONE_NODE_FIELD(pStartTs);
  CLONE_NODE_FIELD(pEndTs);
  COPY_SCALAR_FIELD(tableId);
  COPY_SCALAR_FIELD(stableId);
  COPY_SCALAR_FIELD(tableType);
  COPY_CHAR_ARRAY_FIELD(tableName);
  COPY_CHAR_ARRAY_FIELD(tsColName);
  COPY_OBJECT_FIELD(deleteTimeRange, sizeof(STimeWindow));
  CLONE_OBJECT_FIELD(pVgroupList, vgroupsInfoClone);
  CLONE_NODE_LIST_FIELD(pInsertCols);
  COPY_SCALAR_FIELD(deleteRangeMode);
  COPY_SCALAR_FIELD(archive);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicExchangeCopy(const SExchangeLogicNode* pSrc, SExchangeLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  COPY_OBJECT_FIELD(paraContract, sizeof(SExchangeParaContract));
  COPY_SCALAR_FIELD(srcStartGroupId);
  COPY_SCALAR_FIELD(srcEndGroupId);
  COPY_SCALAR_FIELD(seqRecvData);
  COPY_SCALAR_FIELD(dynTbname);
  COPY_SCALAR_FIELD(fastInterval);
  COPY_SCALAR_FIELD(localBlockExchange);
  COPY_SCALAR_FIELD(broadcastSources);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicMergeCopy(const SMergeLogicNode* pSrc, SMergeLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  CLONE_NODE_LIST_FIELD(pMergeKeys);
  CLONE_NODE_LIST_FIELD(pInputs);
  COPY_SCALAR_FIELD(numOfChannels);
  COPY_SCALAR_FIELD(srcGroupId);
  COPY_SCALAR_FIELD(srcEndGroupId);
  COPY_SCALAR_FIELD(numOfSubplans);
  COPY_SCALAR_FIELD(colsMerge);
  COPY_SCALAR_FIELD(needSort);
  COPY_SCALAR_FIELD(groupSort);
  COPY_SCALAR_FIELD(ignoreGroupId);
  COPY_SCALAR_FIELD(inputWithGroupId);
  COPY_SCALAR_FIELD(outerGroupPhaseMode);
  COPY_SCALAR_FIELD(localBlockExchange);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicWindowCopy(const SWindowLogicNode* pSrc, SWindowLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  COPY_SCALAR_FIELD(winType);
  CLONE_NODE_LIST_FIELD(pFuncs);
  COPY_SCALAR_FIELD(interval);
  COPY_SCALAR_FIELD(offset);
  COPY_SCALAR_FIELD(sliding);
  COPY_SCALAR_FIELD(intervalUnit);
  COPY_SCALAR_FIELD(slidingUnit);
  COPY_SCALAR_FIELD(hasFill);
  COPY_OBJECT_FIELD(timeRange, sizeof(STimeWindow));
  CLONE_NODE_FIELD(pTimeRange);
  COPY_SCALAR_FIELD(sessionGap);
  CLONE_NODE_FIELD(pTspk);
  CLONE_NODE_FIELD(pTsEnd);
  CLONE_NODE_LIST_FIELD(pStateExprs);
  CLONE_NODE_LIST_FIELD(pStateZeroths);
  CLONE_NODE_FIELD(pStartCond);
  CLONE_NODE_FIELD(pEndCond);
  COPY_SCALAR_FIELD(trueForType);
  COPY_SCALAR_FIELD(trueForCount);
  COPY_SCALAR_FIELD(trueForDuration);
  COPY_SCALAR_FIELD(startTrueForType);
  COPY_SCALAR_FIELD(startTrueForCount);
  COPY_SCALAR_FIELD(startTrueForDuration);
  COPY_SCALAR_FIELD(endTrueForType);
  COPY_SCALAR_FIELD(endTrueForCount);
  COPY_SCALAR_FIELD(endTrueForDuration);
  COPY_SCALAR_FIELD(windowAlgo);
  COPY_SCALAR_FIELD(fastInterval);
  COPY_SCALAR_FIELD(exInterval);
  COPY_SCALAR_FIELD(intervalLimitHint);
  COPY_SCALAR_FIELD(windowCount);
  COPY_SCALAR_FIELD(windowSliding);
  COPY_SCALAR_FIELD(indefRowsFunc);
  CLONE_NODE_LIST_FIELD(pAnomalyExpr);
  COPY_CHAR_ARRAY_FIELD(anomalyOpt);
  CLONE_NODE_LIST_FIELD(pProjs);
  COPY_SCALAR_FIELD(isSingleTable);
  COPY_SCALAR_FIELD(inputHasOrder);
  COPY_SCALAR_FIELD(needGroupSort);
  COPY_SCALAR_FIELD(extWinSplit);
  COPY_SCALAR_FIELD(calcWithPartition);
  COPY_SCALAR_FIELD(extWinInputMode);
  CLONE_NODE_FIELD(pWindowConditions);
  COPY_SCALAR_FIELD(extFill.mode);
  CLONE_NODE_LIST_FIELD(extFill.pFillExprs);
  CLONE_NODE_FIELD(extFill.pFillValues);
  COPY_SCALAR_FIELD(extendOption);
  COPY_SCALAR_FIELD(orgTableUid);
  COPY_SCALAR_FIELD(orgTableVgId);
  CLONE_NODE_FIELD(pSubquery);
  COPY_SCALAR_FIELD(firstDayOfWeek);
  COPY_SCALAR_FIELD(timezone);
  COPY_CHAR_ARRAY_FIELD(timezoneName);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicWindowFuncCopy(const SWindowFuncLogicNode* pSrc, SWindowFuncLogicNode* pDst) {
  COPY_SCALAR_FIELD(numValuePartitionKeys);
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  CLONE_NODE_LIST_FIELD(pPartitionKeys);
  CLONE_NODE_LIST_FIELD(pOrderKeys);
  CLONE_NODE_LIST_FIELD(pFuncs);
  CLONE_NODE_FIELD(pFrame);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicFillCopy(const SFillLogicNode* pSrc, SFillLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  COPY_SCALAR_FIELD(mode);
  CLONE_NODE_LIST_FIELD(pFillExprs);
  CLONE_NODE_LIST_FIELD(pNotFillExprs);
  CLONE_NODE_FIELD(pWStartTs);
  CLONE_NODE_FIELD(pValues);
  COPY_SCALAR_FIELD(interval);
  COPY_SCALAR_FIELD(offset);
  COPY_SCALAR_FIELD(sliding);
  COPY_SCALAR_FIELD(intervalUnit);
  COPY_SCALAR_FIELD(slidingUnit);
  COPY_SCALAR_FIELD(firstDayOfWeek);
  if (pSrc->ownsTimezone) {
    // The source owns its handle, so the clone must not share it: re-decode its own.
    CLONE_TIMEZONE_FIELD();
  } else {
    pDst->timezone = pSrc->timezone;  // borrowed from the plan context or the timezone cache
    pDst->ownsTimezone = false;
    COPY_CHAR_ARRAY_FIELD(timezoneName);
  }
  COPY_OBJECT_FIELD(timeRange, sizeof(STimeWindow));
  CLONE_NODE_FIELD(pTimeRange);
  CLONE_NODE_LIST_FIELD(pFillNullExprs);
  CLONE_NODE_FIELD(pSurroundingTime);
  COPY_SCALAR_FIELD(indefRowsMode);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicSortCopy(const SSortLogicNode* pSrc, SSortLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  CLONE_NODE_LIST_FIELD(pSortKeys);
  COPY_SCALAR_FIELD(groupSort);
  COPY_SCALAR_FIELD(joinInputSort);
  COPY_SCALAR_FIELD(calcGroupId);
  COPY_SCALAR_FIELD(excludePkCol);
  COPY_SCALAR_FIELD(numOfGroupKeys);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicPartitionCopy(const SPartitionLogicNode* pSrc, SPartitionLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  CLONE_NODE_LIST_FIELD(pPartitionKeys);
  CLONE_NODE_LIST_FIELD(pTags);
  CLONE_NODE_FIELD(pSubtable);
  CLONE_NODE_LIST_FIELD(pAggFuncs);
  CLONE_NODE_LIST_FIELD(pInterpPreSplitPartitionKeys);
  CLONE_NODE_LIST_FIELD(pInterpPreSplitGroupTags);
  COPY_SCALAR_FIELD(partitionFirstAgg);
  COPY_SCALAR_FIELD(interpPreSplitGroupSort);
  COPY_SCALAR_FIELD(phasedMode);
  COPY_SCALAR_FIELD(extWinGroupBatch);
  COPY_SCALAR_FIELD(needBlockOutputTsOrder);
  COPY_SCALAR_FIELD(pkTsColId);
  COPY_SCALAR_FIELD(pkTsColTbId);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicDistinctFilterCopy(const SDistinctFilterLogicNode* pSrc, SDistinctFilterLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  CLONE_NODE_FIELD(pDistinctCol);
  CLONE_NODE_LIST_FIELD(pGroupKeys);
  COPY_SCALAR_FIELD(colType);
  COPY_SCALAR_FIELD(colBytes);
  COPY_SCALAR_FIELD(hasInterval);
  COPY_SCALAR_FIELD(interval);
  COPY_SCALAR_FIELD(offset);
  COPY_SCALAR_FIELD(sliding);
  COPY_SCALAR_FIELD(intervalUnit);
  COPY_SCALAR_FIELD(slidingUnit);
  COPY_SCALAR_FIELD(precision);
  COPY_SCALAR_FIELD(firstDayOfWeek);
  COPY_SCALAR_FIELD(timezone);
  COPY_CHAR_ARRAY_FIELD(timezoneName);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicIndefRowsFuncCopy(const SIndefRowsFuncLogicNode* pSrc, SIndefRowsFuncLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  CLONE_NODE_LIST_FIELD(pFuncs);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicInterpFuncCopy(const SInterpFuncLogicNode* pSrc, SInterpFuncLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  CLONE_NODE_LIST_FIELD(pFuncs);
  COPY_OBJECT_FIELD(timeRange, sizeof(STimeWindow));
  CLONE_NODE_FIELD(pTimeRange);
  COPY_SCALAR_FIELD(interval);
  COPY_SCALAR_FIELD(intervalUnit);
  COPY_SCALAR_FIELD(precision);
  COPY_SCALAR_FIELD(fillMode);
  CLONE_NODE_FIELD(pFillValues);
  CLONE_NODE_FIELD(pTimeSeries);
  COPY_SCALAR_FIELD(timelineSource);
  COPY_SCALAR_FIELD(interpMode);
  COPY_SCALAR_FIELD(requireMainMembership);
  COPY_SCALAR_FIELD(surroundingTime);
  COPY_SCALAR_FIELD(timezone);  // borrowed from the plan context; logic nodes never own it
  COPY_CHAR_ARRAY_FIELD(timezoneName);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicForecastFuncCopy(const SForecastFuncLogicNode* pSrc, SForecastFuncLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  CLONE_NODE_LIST_FIELD(pFuncs);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicTagRefSourceCopy(const STagRefSourceLogicNode* pSrc, STagRefSourceLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  COPY_OBJECT_FIELD(sourceTableName, sizeof(SName));
  COPY_SCALAR_FIELD(sourceSuid);
  COPY_SCALAR_FIELD(sourceId);
  CLONE_NODE_LIST_FIELD(pRefCols);
  CLONE_OBJECT_FIELD(pVgroupList, vgroupsInfoClone);
  COPY_SCALAR_FIELD(isUsedInFilter);
  COPY_SCALAR_FIELD(isUsedInProjection);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicGroupCacheCopy(const SGroupCacheLogicNode* pSrc, SGroupCacheLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  COPY_SCALAR_FIELD(grpColsMayBeNull);
  COPY_SCALAR_FIELD(grpByUid);
  COPY_SCALAR_FIELD(globalGrp);
  COPY_SCALAR_FIELD(batchFetch);
  CLONE_NODE_LIST_FIELD(pGroupCols);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiNodeCopy(const SPhysiNode* pSrc, SPhysiNode* pDst);

static int32_t physiGroupCacheCopy(const SGroupCachePhysiNode* pSrc, SGroupCachePhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  COPY_SCALAR_FIELD(grpColsMayBeNull);
  COPY_SCALAR_FIELD(grpByUid);
  COPY_SCALAR_FIELD(globalGrp);
  COPY_SCALAR_FIELD(batchFetch);
  COPY_SCALAR_FIELD(twoPassMode);
  CLONE_NODE_LIST_FIELD(pGroupCols);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicDynQueryCtrlCopy(const SDynQueryCtrlLogicNode* pSrc, SDynQueryCtrlLogicNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, logicNodeCopy);
  COPY_SCALAR_FIELD(dynTbname);
  COPY_SCALAR_FIELD(qType);
  COPY_SCALAR_FIELD(stbJoin.batchFetch);
  CLONE_NODE_LIST_FIELD(stbJoin.pVgList);
  CLONE_NODE_LIST_FIELD(stbJoin.pUidList);
  COPY_OBJECT_FIELD(stbJoin.srcScan, sizeof(pDst->stbJoin.srcScan));
  COPY_SCALAR_FIELD(vtbScan.batchProcessChild);
  COPY_SCALAR_FIELD(vtbScan.hasPartition);
  COPY_SCALAR_FIELD(vtbScan.scanAllCols);
  COPY_SCALAR_FIELD(vtbScan.isSuperTable);
  COPY_SCALAR_FIELD(vtbScan.hasLocalTag);
  COPY_SCALAR_FIELD(vtbScan.useTagScan);
  COPY_SCALAR_FIELD(vtbScan.numValueCols);
  COPY_SCALAR_FIELD(vtbScan.rversion);
  COPY_SCALAR_FIELD(vtbScan.suid);
  COPY_SCALAR_FIELD(vtbScan.uid);
  COPY_CHAR_ARRAY_FIELD(vtbScan.dbName);
  COPY_CHAR_ARRAY_FIELD(vtbScan.tbName);
  CLONE_OBJECT_FIELD(vtbScan.pVgroupList, vgroupsInfoClone);
  CLONE_NODE_LIST_FIELD(vtbScan.pOrgVgIds);
  CLONE_NODE_LIST_FIELD(vtbScan.pScanCols);
  COPY_SCALAR_FIELD(vtbScan.tagRefSourceSuid);
  COPY_SCALAR_FIELD(vtbScan.tagRefSourceColId);
  COPY_SCALAR_FIELD(vtbScan.tagRefSourceColType);
  COPY_CHAR_ARRAY_FIELD(vtbScan.tagRefTerminalColName);
  COPY_SCALAR_FIELD(vtbWindow.wstartSlotId);
  COPY_SCALAR_FIELD(vtbWindow.wendSlotId);
  COPY_SCALAR_FIELD(vtbWindow.wdurationSlotId);
  COPY_SCALAR_FIELD(vtbWindow.isVstb);
  COPY_SCALAR_FIELD(vtbWindow.extendOption);
  return TSDB_CODE_SUCCESS;
}

static int32_t logicSubplanCopy(const SLogicSubplan* pSrc, SLogicSubplan* pDst) {
  COPY_SCALAR_FIELD(isTemplate);
  COPY_SCALAR_FIELD(baseSubplanId);
  COPY_OBJECT_FIELD(id, sizeof(SSubplanId));
  CLONE_NODE_FIELD_EX(pNode, SLogicNode*);
  COPY_SCALAR_FIELD(subplanType);
  COPY_SCALAR_FIELD(level);
  COPY_SCALAR_FIELD(splitFlag);
  COPY_SCALAR_FIELD(processOneBlock);
  COPY_SCALAR_FIELD(dynTbname);
  COPY_SCALAR_FIELD(pushedDown);
  COPY_SCALAR_FIELD(execOnChildNode);
  CLONE_OBJECT_FIELD(pVgroupList, vgroupsInfoClone);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiNodeCopy(const SPhysiNode* pSrc, SPhysiNode* pDst) {
  COPY_OBJECT_FIELD(paraPlan, sizeof(SParaOperatorPlanInfo));
  pDst->paraPlan.para.pRangeBounds = NULL;
  pDst->paraPlan.para.pRangeBoundsOwned = false;
  if (pSrc->paraPlan.para.pRangeBounds != NULL) {
    pDst->paraPlan.para.pRangeBounds = taosArrayDup(pSrc->paraPlan.para.pRangeBounds, NULL);
    if (NULL == pDst->paraPlan.para.pRangeBounds) return terrno;
    pDst->paraPlan.para.pRangeBoundsOwned = true;
  }
  CLONE_NODE_FIELD_EX(pOutputDataBlockDesc, SDataBlockDescNode*);
  CLONE_NODE_FIELD(pConditions);
  CLONE_NODE_LIST_FIELD(pChildren);
  COPY_SCALAR_FIELD(inputTsOrder);
  COPY_SCALAR_FIELD(outputTsOrder);
  COPY_SCALAR_FIELD(requireDataOrder);
  COPY_SCALAR_FIELD(resultDataOrder);
  COPY_SCALAR_FIELD(dynamicOp);
  COPY_SCALAR_FIELD(forceCreateNonBlockingOptr);
  COPY_SCALAR_FIELD(blockHandoff);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiScanCopy(const SScanPhysiNode* pSrc, SScanPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  CLONE_NODE_LIST_FIELD(pScanCols);
  CLONE_NODE_LIST_FIELD(pScanPseudoCols);
  COPY_SCALAR_FIELD(uid);
  COPY_SCALAR_FIELD(suid);
  COPY_SCALAR_FIELD(tableType);
  COPY_OBJECT_FIELD(tableName, sizeof(SName));
  COPY_SCALAR_FIELD(groupOrderScan);
  COPY_SCALAR_FIELD(virtualStableScan);
  COPY_SCALAR_FIELD(outputTsPrecision);
  COPY_SCALAR_FIELD(useTriggerTableList);
  CLONE_NODE_FIELD(pTagCond);
  CLONE_NODE_FIELD(pTagIndexCond);
  COPY_SCALAR_FIELD(tagCondOnScans);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiExchangeCopy(const SExchangePhysiNode* pSrc, SExchangePhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  COPY_OBJECT_FIELD(paraContract, sizeof(SExchangeParaContract));
  COPY_SCALAR_FIELD(srcStartGroupId);
  COPY_SCALAR_FIELD(srcEndGroupId);
  CLONE_NODE_LIST_FIELD(pSrcEndPoints);
  COPY_SCALAR_FIELD(grpSingleChannel);
  COPY_SCALAR_FIELD(singleSrc);
  COPY_SCALAR_FIELD(seqRecvData);
  COPY_SCALAR_FIELD(dynTbname);
  COPY_SCALAR_FIELD(fastInterval);
  COPY_SCALAR_FIELD(localBlockExchange);
  COPY_SCALAR_FIELD(broadcastSources);
  COPY_SCALAR_FIELD(filterSourcesByShard);
  if (NULL != pSrc->childrenVgIds) {
    pDst->childrenVgIds = taosArrayDup(pSrc->childrenVgIds, NULL);
    if (NULL == pDst->childrenVgIds) {
      return terrno;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t physiVirtualTableScanCopy(const SVirtualScanPhysiNode* pSrc, SVirtualScanPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(scan, physiScanCopy);
  CLONE_NODE_LIST_FIELD(pAlignCols);
  COPY_CHAR_ARRAY_FIELD(timezoneName);
  CLONE_NODE_LIST_FIELD(pGroupTags);
  COPY_SCALAR_FIELD(groupSort);
  COPY_SCALAR_FIELD(scanAllCols);
  COPY_SCALAR_FIELD(prunedDataScan);
  CLONE_NODE_LIST_FIELD(pTargets);
  CLONE_NODE_LIST_FIELD(pTags);
  CLONE_NODE_FIELD(pSubtable);
  COPY_SCALAR_FIELD(igExpired);
  COPY_SCALAR_FIELD(igCheckUpdate);
  CLONE_NODE_LIST_FIELD(pTagRefSources);
  CLONE_NODE_LIST_FIELD(pLocalTags);
  CLONE_NODE_LIST_FIELD(pRefTagCols);
  CLONE_NODE_LIST_FIELD(pConstRefTags);
  CLONE_NODE_FIELD(pTagFilterCond);
  COPY_SCALAR_FIELD(hasTagRef);
  COPY_SCALAR_FIELD(hasLocalTag);
  COPY_SCALAR_FIELD(twoPassMode);
  COPY_SCALAR_FIELD(hasConstRefTag);
  COPY_OBJECT_FIELD(mgmtEpSet, sizeof(SEpSet));
  return TSDB_CODE_SUCCESS;
}

static int32_t physiTagRefSourceCopy(const STagRefSourcePhysiNode* pSrc, STagRefSourcePhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  COPY_OBJECT_FIELD(sourceTableName, sizeof(SName));
  COPY_SCALAR_FIELD(sourceSuid);
  COPY_SCALAR_FIELD(sourceId);
  CLONE_NODE_LIST_FIELD(pRefCols);
  CLONE_OBJECT_FIELD(pVgroupList, vgroupsInfoClone);
  CLONE_NODE_LIST_FIELD(pScanCols);
  COPY_SCALAR_FIELD(isUsedInFilter);
  COPY_SCALAR_FIELD(isUsedInProjection);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiRowsetSourceCopy(const SRowsetSourcePhysiNode* pSrc, SRowsetSourcePhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  COPY_SCALAR_FIELD(colCount);
  COPY_SCALAR_FIELD(numBlocks);
  COPY_SCALAR_FIELD(totalRows);
  COPY_SCALAR_FIELD(hasPrimaryTs);
  COPY_SCALAR_FIELD(isSortedByTs);
  COPY_SCALAR_FIELD(primaryTsSlot);
  COPY_SCALAR_FIELD(blockBufLen);
  if (pSrc->pBlockBuf != NULL && pSrc->blockBufLen > 0) {
    pDst->pBlockBuf = taosMemoryMalloc(pSrc->blockBufLen);
    if (NULL == pDst->pBlockBuf) return TSDB_CODE_OUT_OF_MEMORY;
    memcpy(pDst->pBlockBuf, pSrc->pBlockBuf, pSrc->blockBufLen);
  } else {
    pDst->pBlockBuf = NULL;
  }
  return TSDB_CODE_SUCCESS;
}
static int32_t federatedScanPhysiNodeCopy(const SFederatedScanPhysiNode* pSrc, SFederatedScanPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  CLONE_NODE_FIELD(pExtTable);
  CLONE_NODE_LIST_FIELD(pScanCols);
  CLONE_NODE_FIELD(pRemotePlan);
  CLONE_NODE_FIELD(pTimeRange);
  COPY_SCALAR_FIELD(pushdownFlags);
  COPY_SCALAR_FIELD(sourceType);
  COPY_CHAR_ARRAY_FIELD(srcHost);
  COPY_SCALAR_FIELD(srcPort);
  COPY_CHAR_ARRAY_FIELD(srcUser);
  COPY_CHAR_ARRAY_FIELD(srcPassword);
  COPY_CHAR_ARRAY_FIELD(srcDatabase);
  COPY_CHAR_ARRAY_FIELD(srcSchema);
  COPY_CHAR_ARRAY_FIELD(srcOptions);
  COPY_SCALAR_FIELD(metaVersion);
  COPY_SCALAR_FIELD(twoPassMode);
  COPY_CHAR_ARRAY_FIELD(timezone);
  COPY_SCALAR_FIELD(scanRange);
  COPY_SCALAR_FIELD(underVTableScan);
  COPY_SCALAR_FIELD(bindingKind);
  COPY_CHAR_ARRAY_FIELD(referenceAlias);
  COPY_CHAR_ARRAY_FIELD(timeColumn);
  COPY_SCALAR_FIELD(referenceUid);
  COPY_SCALAR_FIELD(expectedRversion);
  COPY_SCALAR_FIELD(referenceVgId);
  COPY_SCALAR_FIELD(referenceEpSet);
  COPY_CHAR_ARRAY_FIELD(referenceDbFName);
  CLONE_NODE_FIELD(pReferenceFilter);
  // pColTypeMappings: deep copy if present
  if (pSrc->pColTypeMappings && pSrc->numColTypeMappings > 0) {
    pDst->pColTypeMappings = (SExtColTypeMapping*)taosMemoryMalloc(
        sizeof(SExtColTypeMapping) * pSrc->numColTypeMappings);
    if (!pDst->pColTypeMappings) return terrno;
    memcpy(pDst->pColTypeMappings, pSrc->pColTypeMappings,
           sizeof(SExtColTypeMapping) * pSrc->numColTypeMappings);
    pDst->numColTypeMappings = pSrc->numColTypeMappings;
  }
  if (pSrc->pTimestampTypeHints && pSrc->numTimestampTypeHints > 0) {
    pDst->pTimestampTypeHints = (SExtTimestampTypeHint*)taosMemoryMalloc(
        sizeof(SExtTimestampTypeHint) * pSrc->numTimestampTypeHints);
    if (!pDst->pTimestampTypeHints) return terrno;
    memcpy(pDst->pTimestampTypeHints, pSrc->pTimestampTypeHints,
           sizeof(SExtTimestampTypeHint) * pSrc->numTimestampTypeHints);
    pDst->numTimestampTypeHints = pSrc->numTimestampTypeHints;
  }
  if (pSrc->pColumnRenderHints && pSrc->numColumnRenderHints > 0) {
    pDst->pColumnRenderHints = (SExtColumnRenderHint*)taosMemoryMalloc(
        sizeof(SExtColumnRenderHint) * pSrc->numColumnRenderHints);
    if (!pDst->pColumnRenderHints) return terrno;
    memcpy(pDst->pColumnRenderHints, pSrc->pColumnRenderHints,
           sizeof(SExtColumnRenderHint) * pSrc->numColumnRenderHints);
    pDst->numColumnRenderHints = pSrc->numColumnRenderHints;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t extTableNodeCopy(const SExtTableNode* pSrc, SExtTableNode* pDst) {
  COPY_BASE_OBJECT_FIELD(table, tableNodeCopy);
  COPY_CHAR_ARRAY_FIELD(sourceName);
  COPY_CHAR_ARRAY_FIELD(schemaName);
  COPY_SCALAR_FIELD(sourceType);
  COPY_CHAR_ARRAY_FIELD(srcHost);
  COPY_SCALAR_FIELD(srcPort);
  COPY_CHAR_ARRAY_FIELD(srcUser);
  COPY_CHAR_ARRAY_FIELD(srcPassword);
  COPY_CHAR_ARRAY_FIELD(srcDatabase);
  COPY_CHAR_ARRAY_FIELD(srcSchema);
  COPY_CHAR_ARRAY_FIELD(srcOptions);
  COPY_SCALAR_FIELD(metaVersion);
  int32_t code = extCapClone(&pSrc->capability, &pDst->capability);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  COPY_SCALAR_FIELD(tsPrimaryColIdx);
  COPY_CHAR_ARRAY_FIELD(remoteTableName);
  COPY_SCALAR_FIELD(srcNameFromPath);
  COPY_SCALAR_FIELD(nsFromPathOnly);
  CLONE_NODE_FIELD(pSeriesCondition);
  CLONE_NODE_LIST_FIELD(pInfluxSchema);
  COPY_CHAR_ARRAY_FIELD(influxRp);
  // pExtMeta: deep-copied so the planner can translate TDengine column names to
  // remote column names (e.g. 'ts'  ->  'time' for InfluxDB) before serialization.
  if (pSrc->pExtMeta) {
    pDst->pExtMeta = (SExtTableMeta*)taosMemoryMalloc(sizeof(SExtTableMeta));
    if (!pDst->pExtMeta) return TSDB_CODE_OUT_OF_MEMORY;
    TAOS_MEMCPY(pDst->pExtMeta, pSrc->pExtMeta, sizeof(SExtTableMeta));
    if (pSrc->pExtMeta->pCols && pSrc->pExtMeta->numOfCols > 0) {
      pDst->pExtMeta->pCols = (SExtColumnDef*)taosMemoryMalloc(
          (size_t)pSrc->pExtMeta->numOfCols * sizeof(SExtColumnDef));
      if (!pDst->pExtMeta->pCols) {
        taosMemoryFree(pDst->pExtMeta);
        pDst->pExtMeta = NULL;
        return TSDB_CODE_OUT_OF_MEMORY;
      }
      TAOS_MEMCPY(pDst->pExtMeta->pCols, pSrc->pExtMeta->pCols,
                  (size_t)pSrc->pExtMeta->numOfCols * sizeof(SExtColumnDef));
    } else {
      pDst->pExtMeta->pCols = NULL;
    }
  } else {
    pDst->pExtMeta = NULL;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t physiTagScanCopy(const STagScanPhysiNode* pSrc, STagScanPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(scan, physiScanCopy);
  COPY_SCALAR_FIELD(onlyMetaCtbIdx);
  CLONE_NODE_LIST_FIELD(pGroupTags);
  COPY_SCALAR_FIELD(groupSort);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiLastRowScanCopy(const SLastRowScanPhysiNode* pSrc, SLastRowScanPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(scan, physiScanCopy);
  CLONE_NODE_LIST_FIELD(pGroupTags);
  COPY_SCALAR_FIELD(groupSort);
  COPY_SCALAR_FIELD(ignoreNull);
  COPY_SCALAR_FIELD(batchMultiTableRead);
  CLONE_NODE_LIST_FIELD(pTargets);
  pDst->pFuncTypes = taosArrayDup(pSrc->pFuncTypes, NULL);
  if (NULL != pSrc->pFuncTypes && NULL == pDst->pFuncTypes) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t physiTableScanCopy(const STableScanPhysiNode* pSrc, STableScanPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(scan, physiScanCopy);
  CLONE_NODE_LIST_FIELD(pAlignCols);
  COPY_OBJECT_FIELD(scanSeq[0], sizeof(uint8_t) * 2);
  COPY_OBJECT_FIELD(scanRange, sizeof(STimeWindow));
  CLONE_OBJECT_FIELD(pExtScanRange, timeWindowClone);
  COPY_SCALAR_FIELD(interpMode);
  COPY_SCALAR_FIELD(interpFillMode);
  CLONE_NODE_FIELD(pTimeRange);
  CLONE_NODE_FIELD(pExtTimeRange);
  CLONE_NODE_FIELD(pPrimaryCond);
  COPY_SCALAR_FIELD(ratio);
  COPY_SCALAR_FIELD(dataRequired);
  COPY_SCALAR_FIELD(lastScanType);
  COPY_SCALAR_FIELD(alignSourceRange);
  COPY_SCALAR_FIELD(alignSeedMode);
  CLONE_OBJECT_FIELD(pAlignSeedPrevCols, alignSeedColsClone);
  CLONE_OBJECT_FIELD(pAlignSeedNextCols, alignSeedColsClone);
  COPY_SCALAR_FIELD(intervalLimit);
  CLONE_NODE_LIST_FIELD(pDynamicScanFuncs);
  CLONE_NODE_LIST_FIELD(pGroupTags);
  COPY_SCALAR_FIELD(groupSort);
  CLONE_NODE_LIST_FIELD(pTags);
  CLONE_NODE_FIELD(pSubtable);
  COPY_SCALAR_FIELD(interval);
  COPY_SCALAR_FIELD(offset);
  COPY_SCALAR_FIELD(sliding);
  COPY_SCALAR_FIELD(intervalUnit);
  COPY_SCALAR_FIELD(slidingUnit);
  COPY_SCALAR_FIELD(fastInterval);
  COPY_SCALAR_FIELD(exInterval);
  COPY_SCALAR_FIELD(triggerType);
  COPY_SCALAR_FIELD(watermark);
  COPY_SCALAR_FIELD(igExpired);
  COPY_SCALAR_FIELD(assignBlockUid);
  COPY_SCALAR_FIELD(igCheckUpdate);
  COPY_SCALAR_FIELD(filesetDelimited);
  COPY_SCALAR_FIELD(needCountEmptyTable);
  CLONE_NODE_LIST_FIELD(pEmptyGroupTags);
  COPY_SCALAR_FIELD(paraTablesSort);
  COPY_SCALAR_FIELD(smallDataTsSort);
  COPY_SCALAR_FIELD(twoPassRescanSource);
  COPY_SCALAR_FIELD(temporalCarry);
  COPY_SCALAR_FIELD(temporalWinExpand);
  COPY_SCALAR_FIELD(temporalWinBeginOffset);
  COPY_SCALAR_FIELD(temporalWinEndOffset);
  COPY_SCALAR_FIELD(firstDayOfWeek);
  CLONE_TIMEZONE_FIELD();
  return TSDB_CODE_SUCCESS;
}

static int32_t physiInterpFuncCopy(const SInterpFuncPhysiNode* pSrc,
                                   SInterpFuncPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  CLONE_NODE_LIST_FIELD(pExprs);
  CLONE_NODE_LIST_FIELD(pFuncs);
  COPY_OBJECT_FIELD(timeRange, sizeof(STimeWindow));
  CLONE_NODE_FIELD(pTimeRange);
  COPY_SCALAR_FIELD(interval);
  COPY_SCALAR_FIELD(intervalUnit);
  COPY_SCALAR_FIELD(precision);
  COPY_SCALAR_FIELD(fillMode);
  CLONE_NODE_FIELD(pFillValues);
  CLONE_NODE_FIELD(pTimeSeries);
  COPY_SCALAR_FIELD(timelineSource);
  COPY_SCALAR_FIELD(interpMode);
  COPY_SCALAR_FIELD(requireMainMembership);
  COPY_SCALAR_FIELD(surroundingTime);
  CLONE_TIMEZONE_FIELD();
  return TSDB_CODE_SUCCESS;
}

static int32_t physiSysTableScanCopy(const SSystemTableScanPhysiNode* pSrc, SSystemTableScanPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(scan, physiScanCopy);
  COPY_OBJECT_FIELD(mgmtEpSet, sizeof(SEpSet));
  COPY_SCALAR_FIELD(showRewrite);
  COPY_SCALAR_FIELD(xnodeDsnOutputMode);
  COPY_SCALAR_FIELD(accountId);
  COPY_SCALAR_FIELD(sysInfo);
  COPY_SCALAR_FIELD(privInfo);
  COPY_CHAR_ARRAY_FIELD(charsetName);
  pDst->pTxnStbSchemas = NULL;
  pDst->txnStbSchemasLen = 0;
  if (pSrc->pTxnStbSchemas != NULL && pSrc->txnStbSchemasLen > 0) {
    pDst->pTxnStbSchemas = taosMemoryMalloc(pSrc->txnStbSchemasLen);
    if (NULL == pDst->pTxnStbSchemas) return terrno;
    memcpy(pDst->pTxnStbSchemas, pSrc->pTxnStbSchemas, pSrc->txnStbSchemasLen);
    pDst->txnStbSchemasLen = pSrc->txnStbSchemasLen;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t physiAggCopy(const SAggPhysiNode* pSrc, SAggPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  CLONE_NODE_LIST_FIELD(pExprs);
  CLONE_NODE_LIST_FIELD(pGroupKeys);
  CLONE_NODE_LIST_FIELD(pAggFuncs);
  COPY_SCALAR_FIELD(mergeDataBlock);
  COPY_SCALAR_FIELD(groupKeyOptimized);
  COPY_SCALAR_FIELD(hasCountLikeFunc);
  COPY_SCALAR_FIELD(hasMixedDistinct);
  COPY_SCALAR_FIELD(numDistinctFuncs);
  COPY_SCALAR_FIELD(partialAgg);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiWindowCopy(const SWindowPhysiNode* pSrc, SWindowPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  CLONE_NODE_LIST_FIELD(pExprs);
  CLONE_NODE_LIST_FIELD(pFuncs);
  CLONE_NODE_LIST_FIELD(pProjs);
  CLONE_NODE_FIELD(pTspk);
  CLONE_NODE_FIELD(pTsEnd);
  COPY_SCALAR_FIELD(indefRowsFunc);
  COPY_SCALAR_FIELD(mergeDataBlock);
  COPY_SCALAR_FIELD(preserveGroupId);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiWindowFuncCopy(const SWindowFuncPhysiNode* pSrc, SWindowFuncPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  COPY_SCALAR_FIELD(numValuePartitionKeys);
  CLONE_NODE_LIST_FIELD(pExprs);
  CLONE_NODE_LIST_FIELD(pPartitionKeys);
  CLONE_NODE_LIST_FIELD(pOrderKeys);
  CLONE_NODE_LIST_FIELD(pFuncs);
  CLONE_NODE_FIELD(pFrame);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiIntervalCopy(const SIntervalPhysiNode* pSrc, SIntervalPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(window, physiWindowCopy);
  COPY_SCALAR_FIELD(interval);
  COPY_SCALAR_FIELD(offset);
  COPY_SCALAR_FIELD(sliding);
  COPY_SCALAR_FIELD(intervalUnit);
  COPY_SCALAR_FIELD(slidingUnit);
  COPY_SCALAR_FIELD(firstDayOfWeek);
  COPY_SCALAR_FIELD(fastInterval);
  COPY_SCALAR_FIELD(exInterval);
  CLONE_TIMEZONE_FIELD();
  COPY_OBJECT_FIELD(timeRange, sizeof(STimeWindow));
  return TSDB_CODE_SUCCESS;
}

static int32_t physiExternalCopy(const SExternalWindowPhysiNode* pSrc, SExternalWindowPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(window, physiWindowCopy);
  COPY_OBJECT_FIELD(timeRange, sizeof(STimeWindow));
  CLONE_NODE_FIELD(pTimeRange);
  COPY_SCALAR_FIELD(isSingleTable);
  COPY_SCALAR_FIELD(inputHasOrder);
  COPY_SCALAR_FIELD(extWinSplit);
  COPY_SCALAR_FIELD(needGroupSort);
  COPY_SCALAR_FIELD(calcWithPartition);
  COPY_SCALAR_FIELD(matchPartitionBy);
  COPY_SCALAR_FIELD(extWinInputMode);
  CLONE_NODE_FIELD(pWindowConditions);
  COPY_SCALAR_FIELD(extFill.mode);
  CLONE_NODE_LIST_FIELD(extFill.pFillExprs);
  CLONE_NODE_FIELD(extFill.pFillValues);
  COPY_SCALAR_FIELD(orgTableVgId);
  COPY_SCALAR_FIELD(orgTableUid);
  CLONE_NODE_FIELD(pSubquery);
  COPY_SCALAR_FIELD(broadcastInputReusable);
  COPY_SCALAR_FIELD(broadcastReaderBatch);
  COPY_SCALAR_FIELD(extWinRowStart);
  COPY_SCALAR_FIELD(extWinRowCount);
  COPY_SCALAR_FIELD(timeRangePushDownTarget);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiFillCopy(const SFillPhysiNode* pSrc, SFillPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  COPY_SCALAR_FIELD(mode);
  CLONE_NODE_LIST_FIELD(pFillExprs);
  CLONE_NODE_LIST_FIELD(pNotFillExprs);
  CLONE_NODE_FIELD(pWStartTs);
  CLONE_NODE_FIELD(pValues);
  COPY_SCALAR_FIELD(interval);
  COPY_SCALAR_FIELD(offset);
  COPY_SCALAR_FIELD(sliding);
  COPY_SCALAR_FIELD(intervalUnit);
  COPY_SCALAR_FIELD(slidingUnit);
  COPY_SCALAR_FIELD(firstDayOfWeek);
  pDst->timezone = NULL;
  pDst->ownsTimezone = false;
  pDst->timezoneName[0] = '\0';
  if (pSrc->timezoneName[0] != '\0') {
    int32_t code = nodesDecodeTimezoneName(pSrc->timezoneName, pDst->timezoneName, sizeof(pDst->timezoneName),
                                           &pDst->timezone, &pDst->ownsTimezone);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  COPY_OBJECT_FIELD(timeRange, sizeof(STimeWindow));
  CLONE_NODE_FIELD(pTimeRange);
  CLONE_NODE_LIST_FIELD(pFillNullExprs);
  CLONE_NODE_FIELD(pSurroundingTime);
  COPY_SCALAR_FIELD(indefRowsMode);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiHashJoinCopy(const SHashJoinPhysiNode* pSrc, SHashJoinPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  COPY_SCALAR_FIELD(joinType);
  COPY_SCALAR_FIELD(subType);
  CLONE_NODE_FIELD(pWindowOffset);
  CLONE_NODE_FIELD(pJLimit);
  CLONE_NODE_LIST_FIELD(pOnLeft);
  CLONE_NODE_LIST_FIELD(pOnRight);
  CLONE_NODE_FIELD(leftPrimExpr);
  CLONE_NODE_FIELD(rightPrimExpr);
  COPY_SCALAR_FIELD(leftPrimSlotId);
  COPY_SCALAR_FIELD(rightPrimSlotId);
  COPY_SCALAR_FIELD(timeRangeTarget);
  COPY_OBJECT_FIELD(timeRange, sizeof(STimeWindow));
  CLONE_NODE_FIELD(pLeftOnCond);
  CLONE_NODE_FIELD(pRightOnCond);
  CLONE_NODE_FIELD(pFullOnCond);
  CLONE_NODE_LIST_FIELD(pTargets);
  COPY_OBJECT_FIELD(inputStat, sizeof(SQueryStat) * 2);
  CLONE_NODE_FIELD(pPrimKeyCond);
  CLONE_NODE_FIELD(pColEqCond);
  CLONE_NODE_FIELD(pTagEqCond);
  COPY_SCALAR_FIELD(multiGroupJoin);
  COPY_SCALAR_FIELD(countOnly);
  COPY_SCALAR_FIELD(countSlotId);
  COPY_SCALAR_FIELD(countOnlyTsSet);
  COPY_SCALAR_FIELD(countOnlyTsCounted);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiMergeJoinCopy(const SSortMergeJoinPhysiNode* pSrc, SSortMergeJoinPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  COPY_SCALAR_FIELD(joinType);
  COPY_SCALAR_FIELD(subType);
  CLONE_NODE_FIELD(pWindowOffset);
  CLONE_NODE_FIELD(pJLimit);
  COPY_SCALAR_FIELD(asofOpType);
  CLONE_NODE_FIELD(leftPrimExpr);
  CLONE_NODE_FIELD(rightPrimExpr);
  COPY_SCALAR_FIELD(leftPrimSlotId);
  COPY_SCALAR_FIELD(rightPrimSlotId);
  CLONE_NODE_LIST_FIELD(pEqLeft);
  CLONE_NODE_LIST_FIELD(pEqRight);
  CLONE_NODE_FIELD(pPrimKeyCond);
  CLONE_NODE_FIELD(pColEqCond);
  CLONE_NODE_FIELD(pColOnCond);
  CLONE_NODE_FIELD(pFullOnCond);
  CLONE_NODE_LIST_FIELD(pTargets);
  COPY_OBJECT_FIELD(inputStat, sizeof(SQueryStat) * 2);
  COPY_SCALAR_FIELD(seqWinGroup);
  COPY_SCALAR_FIELD(grpJoin);
  COPY_SCALAR_FIELD(countOnly);
  COPY_SCALAR_FIELD(countSlotId);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiSessionCopy(const SSessionWinodwPhysiNode* pSrc, SSessionWinodwPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(window, physiWindowCopy);
  COPY_SCALAR_FIELD(gap);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiPartitionCopy(const SPartitionPhysiNode* pSrc, SPartitionPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  CLONE_NODE_LIST_FIELD(pExprs);
  CLONE_NODE_LIST_FIELD(pPartitionKeys);
  CLONE_NODE_LIST_FIELD(pTargets);
  COPY_SCALAR_FIELD(phasedMode);
  COPY_SCALAR_FIELD(extWinGroupBatch);
  COPY_SCALAR_FIELD(needBlockOutputTsOrder);
  COPY_SCALAR_FIELD(tsSlotId);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiMergeCopy(const SMergePhysiNode* pSrc, SMergePhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  COPY_SCALAR_FIELD(type);
  CLONE_NODE_LIST_FIELD(pMergeKeys);
  CLONE_NODE_LIST_FIELD(pTargets);
  COPY_SCALAR_FIELD(numOfChannels);
  COPY_SCALAR_FIELD(numOfSubplans);
  COPY_SCALAR_FIELD(srcGroupId);
  COPY_SCALAR_FIELD(srcEndGroupId);
  COPY_SCALAR_FIELD(groupSort);
  COPY_SCALAR_FIELD(ignoreGroupId);
  COPY_SCALAR_FIELD(inputWithGroupId);
  COPY_SCALAR_FIELD(localBlockExchange);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiDynQueryCtrlCopy(const SDynQueryCtrlPhysiNode* pSrc, SDynQueryCtrlPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  COPY_SCALAR_FIELD(qType);
  COPY_SCALAR_FIELD(dynTbname);

  COPY_SCALAR_FIELD(stbJoin.batchFetch);
  for (int32_t i = 0; i < 2; ++i) {
    pDst->stbJoin.vgSlot[i] = pSrc->stbJoin.vgSlot[i];
    pDst->stbJoin.uidSlot[i] = pSrc->stbJoin.uidSlot[i];
    pDst->stbJoin.srcScan[i] = pSrc->stbJoin.srcScan[i];
  }

  COPY_SCALAR_FIELD(vtbScan.batchProcessChild);
  COPY_SCALAR_FIELD(vtbScan.hasPartition);
  COPY_SCALAR_FIELD(vtbScan.scanAllCols);
  COPY_SCALAR_FIELD(vtbScan.isSuperTable);
  COPY_SCALAR_FIELD(vtbScan.hasLocalTag);
  COPY_CHAR_ARRAY_FIELD(vtbScan.dbName);
  COPY_CHAR_ARRAY_FIELD(vtbScan.tbName);
  COPY_SCALAR_FIELD(vtbScan.suid);
  COPY_SCALAR_FIELD(vtbScan.uid);
  COPY_SCALAR_FIELD(vtbScan.rversion);
  COPY_SCALAR_FIELD(vtbScan.accountId);
  COPY_OBJECT_FIELD(vtbScan.mgmtEpSet, sizeof(SEpSet));
  CLONE_NODE_LIST_FIELD(vtbScan.pScanCols);
  CLONE_NODE_LIST_FIELD(vtbScan.pOrgVgIds);
  CLONE_NODE_FIELD(vtbScan.pTagFilterCond);
  CLONE_NODE_LIST_FIELD(vtbScan.pRefTagCols);
  COPY_SCALAR_FIELD(vtbScan.tagRefSourceSuid);
  COPY_SCALAR_FIELD(vtbScan.tagRefSourceColId);
  COPY_SCALAR_FIELD(vtbScan.tagRefSourceColType);
  COPY_CHAR_ARRAY_FIELD(vtbScan.tagRefTerminalColName);

  COPY_SCALAR_FIELD(vtbWindow.wstartSlotId);
  COPY_SCALAR_FIELD(vtbWindow.wendSlotId);
  COPY_SCALAR_FIELD(vtbWindow.wdurationSlotId);
  COPY_SCALAR_FIELD(vtbWindow.isVstb);
  COPY_SCALAR_FIELD(vtbWindow.extendOption);
  CLONE_NODE_LIST_FIELD(vtbWindow.pTargets);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiSortCopy(const SSortPhysiNode* pSrc, SSortPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  CLONE_NODE_LIST_FIELD(pExprs);
  CLONE_NODE_LIST_FIELD(pSortKeys);
  CLONE_NODE_LIST_FIELD(pTargets);
  COPY_SCALAR_FIELD(calcGroupId);
  COPY_SCALAR_FIELD(excludePkCol);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiProjectCopy(const SProjectPhysiNode* pSrc, SProjectPhysiNode* pDst) {
  COPY_BASE_OBJECT_FIELD(node, physiNodeCopy);
  CLONE_NODE_LIST_FIELD(pProjections);
  COPY_SCALAR_FIELD(mergeDataBlock);
  COPY_SCALAR_FIELD(ignoreGroupId);
  COPY_SCALAR_FIELD(inputIgnoreGroup);
  COPY_SCALAR_FIELD(timeAlignProject);
  COPY_SCALAR_FIELD(timeAlignOutputOrder);
  return TSDB_CODE_SUCCESS;
}

static int32_t dataSinkNodeCopy(const SDataSinkNode* pSrc, SDataSinkNode* pDst) {
  CLONE_NODE_FIELD_EX(pInputDataBlockDesc, SDataBlockDescNode*);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiDispatchCopy(const SDataDispatcherNode* pSrc, SDataDispatcherNode* pDst) {
  COPY_BASE_OBJECT_FIELD(sink, dataSinkNodeCopy);
  COPY_SCALAR_FIELD(dynamicSchema);
  COPY_SCALAR_FIELD(localBlockExchange);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiSharderCopy(const SDataSharderNode* pSrc, SDataSharderNode* pDst) {
  COPY_BASE_OBJECT_FIELD(sink, dataSinkNodeCopy);
  COPY_SCALAR_FIELD(localBlockExchange);
  COPY_SCALAR_FIELD(dynamicSchema);
  COPY_SCALAR_FIELD(outputMode);
  COPY_SCALAR_FIELD(outputShardCount);
  COPY_SCALAR_FIELD(inputShardCount);
  COPY_SCALAR_FIELD(rangeKeySlot);
  COPY_SCALAR_FIELD(rangeKeyType);
  COPY_SCALAR_FIELD(rangeBoundsSampled);
  COPY_SCALAR_FIELD(shardOrderedOutput);
  COPY_SCALAR_FIELD(replayOutput);
  COPY_SCALAR_FIELD(rangeDomainValid);
  COPY_SCALAR_FIELD(rangeDomainLo);
  COPY_SCALAR_FIELD(rangeDomainHi);
  if (NULL != pSrc->pGroupKeySlots) {
    pDst->pGroupKeySlots = taosArrayDup(pSrc->pGroupKeySlots, NULL);
    if (NULL == pDst->pGroupKeySlots) {
      return terrno;
    }
  }
  if (NULL != pSrc->pRangeBounds) {
    pDst->pRangeBounds = taosArrayDup(pSrc->pRangeBounds, NULL);
    if (NULL == pDst->pRangeBounds) {
      return terrno;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t physiQueryInserterCopy(const SQueryInserterNode* pSrc, SQueryInserterNode* pDst) {
  COPY_BASE_OBJECT_FIELD(sink, dataSinkNodeCopy);
  CLONE_NODE_LIST_FIELD(pCols);
  COPY_SCALAR_FIELD(tableId);
  COPY_SCALAR_FIELD(stableId);
  COPY_SCALAR_FIELD(tableType);
  COPY_CHAR_ARRAY_FIELD(tableName);
  COPY_SCALAR_FIELD(vgId);
  COPY_OBJECT_FIELD(epSet, sizeof(SEpSet));
  COPY_SCALAR_FIELD(explain);
  COPY_SCALAR_FIELD(archive);
  return TSDB_CODE_SUCCESS;
}

static int32_t physiDeleterCopy(const SDataDeleterNode* pSrc, SDataDeleterNode* pDst) {
  COPY_BASE_OBJECT_FIELD(sink, dataSinkNodeCopy);
  COPY_SCALAR_FIELD(tableId);
  COPY_SCALAR_FIELD(tableType);
  COPY_CHAR_ARRAY_FIELD(tableFName);
  COPY_CHAR_ARRAY_FIELD(tsColName);
  COPY_OBJECT_FIELD(deleteTimeRange, sizeof(STimeWindow));
  return TSDB_CODE_SUCCESS;
}

static int32_t physiSubplanCopy(const SSubplan* pSrc, SSubplan* pDst) {
  pDst->execNodeStat = pSrc->execNodeStat;
  if (pSrc->pExecTargets) {
    pDst->pExecTargets = taosArrayDup(pSrc->pExecTargets, NULL);
    if (!pDst->pExecTargets) return terrno;
  }
  CLONE_NODE_LIST_FIELD(pSubQ);
  COPY_OBJECT_FIELD(charsetName, sizeof(pSrc->charsetName));
  COPY_SCALAR_FIELD(type);
  COPY_OBJECT_FIELD(id, sizeof(SSubplanId));
  COPY_SCALAR_FIELD(subplanType);
  COPY_SCALAR_FIELD(msgType);
  COPY_SCALAR_FIELD(level);
  COPY_CHAR_ARRAY_FIELD(dbFName);
  COPY_CHAR_ARRAY_FIELD(user);
  COPY_OBJECT_FIELD(execNode, sizeof(SQueryNodeAddr));
  CLONE_NODE_LIST_FIELD(pChildren);
  CLONE_NODE_LIST_FIELD(pParents);
  CLONE_NODE_FIELD(pNode);
  CLONE_NODE_FIELD(pDataSink);
  CLONE_NODE_FIELD(pTagCond);
  CLONE_NODE_FIELD(pTagIndexCond);
  COPY_OBJECT_FIELD(para, sizeof(SParaExecDesc));
  pDst->para.pRangeBounds = NULL;
  pDst->para.pRangeBoundsOwned = false;
  if (NULL != pSrc->para.pGroupKeySlots) {
    pDst->para.pGroupKeySlots = taosArrayDup(pSrc->para.pGroupKeySlots, NULL);
    if (NULL == pDst->para.pGroupKeySlots) return terrno;
  }
  if (NULL != pSrc->para.pRangeBounds) {
    pDst->para.pRangeBounds = taosArrayDup(pSrc->para.pRangeBounds, NULL);
    if (NULL == pDst->para.pRangeBounds) return terrno;
    pDst->para.pRangeBoundsOwned = true;
  }
  if (NULL != pSrc->pLocalMergeContract) {
    pDst->pLocalMergeContract = taosMemoryCalloc(1, sizeof(*pDst->pLocalMergeContract));
    if (NULL == pDst->pLocalMergeContract) return terrno;
    *pDst->pLocalMergeContract = *pSrc->pLocalMergeContract;
    if (NULL != pSrc->pLocalMergeContract->pProducerIds) {
      pDst->pLocalMergeContract->pProducerIds = taosArrayDup(pSrc->pLocalMergeContract->pProducerIds, NULL);
      if (NULL == pDst->pLocalMergeContract->pProducerIds) return terrno;
    }
  }
  //STREAMTODO pVTables
  COPY_SCALAR_FIELD(showRewrite);
  COPY_SCALAR_FIELD(isView);
  COPY_SCALAR_FIELD(isAudit);
  COPY_SCALAR_FIELD(dynamicRowThreshold);
  COPY_SCALAR_FIELD(rowsThreshold);
  COPY_SCALAR_FIELD(processOneBlock);
  COPY_SCALAR_FIELD(streamSubquery);
  COPY_SCALAR_FIELD(streamScalarSubquery);
  COPY_SCALAR_FIELD(streamRunnerDeploys);
  COPY_SCALAR_FIELD(streamRunnerReplicas);
  COPY_SCALAR_FIELD(delayFreeTask);
  COPY_SCALAR_FIELD(requiresAncestorContext);
  COPY_SCALAR_FIELD(inheritedMultiGroupJoin);
  COPY_SCALAR_FIELD(dynTbname);
  COPY_SCALAR_FIELD(localBlockExchange);
  COPY_SCALAR_FIELD(execOnChildNode);
  COPY_SCALAR_FIELD(subqueryDepsKnown);
  if (pSrc->pSubqueryDeps) {
    pDst->pSubqueryDeps = taosArrayDup(pSrc->pSubqueryDeps, NULL);
    if (!pDst->pSubqueryDeps) return terrno;
  }
  COPY_SCALAR_FIELD(userAppId);
  return TSDB_CODE_SUCCESS;
}


static int32_t dataBlockDescCopy(const SDataBlockDescNode* pSrc, SDataBlockDescNode* pDst) {
  COPY_SCALAR_FIELD(dataBlockId);
  CLONE_NODE_LIST_FIELD(pSlots);
  COPY_SCALAR_FIELD(totalRowSize);
  COPY_SCALAR_FIELD(outputRowSize);
  COPY_SCALAR_FIELD(precision);
  return TSDB_CODE_SUCCESS;
}

static int32_t slotDescCopy(const SSlotDescNode* pSrc, SSlotDescNode* pDst) {
  COPY_SCALAR_FIELD(slotId);
  COPY_OBJECT_FIELD(dataType, sizeof(SDataType));
  COPY_SCALAR_FIELD(reserve);
  COPY_SCALAR_FIELD(output);
  COPY_SCALAR_FIELD(tag);
  return TSDB_CODE_SUCCESS;
}

static int32_t downstreamSourceCopy(const SDownstreamSourceNode* pSrc, SDownstreamSourceNode* pDst) {
  COPY_OBJECT_FIELD(addr, sizeof(SQueryNodeAddr));
  COPY_SCALAR_FIELD(clientId);
  COPY_SCALAR_FIELD(taskId);
  COPY_SCALAR_FIELD(sId);
  COPY_SCALAR_FIELD(execId);
  COPY_SCALAR_FIELD(fetchMsgType);
  COPY_SCALAR_FIELD(localExec);
  COPY_SCALAR_FIELD(producerQueryId);
  COPY_SCALAR_FIELD(outputShardId);
  COPY_SCALAR_FIELD(exchangeId);
  COPY_SCALAR_FIELD(outputShardVersion);
  COPY_SCALAR_FIELD(routeId);
  COPY_SCALAR_FIELD(routeVersion);
  COPY_OBJECT_FIELD(sourceRange, sizeof(SParaRange));
  COPY_SCALAR_FIELD(allowFollowerRead);
  COPY_SCALAR_FIELD(cqMode);
  COPY_SCALAR_FIELD(cqVersion);
  COPY_SCALAR_FIELD(cqFetchRole);
  COPY_SCALAR_FIELD(cqStartupId);
  COPY_SCALAR_FIELD(blockHandoff);
  return TSDB_CODE_SUCCESS;
}

// NOTE: every field of SSelectStmt is copied by hand below, and a field
// added to SSelectStmt MUST be added here as well. The destination node
// comes from calloc, so a field left out does not keep its initial value,
// it becomes zero - and the parser sets several fields to something else
// than zero (lastProcessByRowFuncId to -1, onlyHasKeepOrderFunc to true,
// timeRange to TSWINDOW_INITIALIZER, ...). Forgetting one is silent: the
// compiler accepts it and it surfaces far away as a statement that runs
// fine on its own but misbehaves once it reaches translate through a
// clone, which is what view expansion (clientView.c) and prepared
// statement bind (qStmtBindParams) do. Fields translate derives are zero
// at parse time, so copying them is harmless and keeps this list complete.
// See NodesCloneTest.selectStmtKeeps* for the regression tests.
static int32_t selectStmtCopy(const SSelectStmt* pSrc, SSelectStmt* pDst) {
  COPY_BASE_OBJECT_FIELD(node, exprNodeCopy);
  COPY_SCALAR_FIELD(subQType);
  COPY_SCALAR_FIELD(quantify);
  COPY_SCALAR_FIELD(isDistinct);
  CLONE_NODE_LIST_FIELD(pProjectionList);
  CLONE_NODE_LIST_FIELD(pProjectionBindList);
  CLONE_NODE_FIELD(pFromTable);
  CLONE_NODE_FIELD(pWhere);
  CLONE_NODE_LIST_FIELD(pPartitionByList);
  CLONE_NODE_FIELD(pWindow);
  CLONE_NODE_LIST_FIELD(pWindowList);
  CLONE_NODE_LIST_FIELD(pGroupByList);
  CLONE_NODE_FIELD(pHaving);
  CLONE_NODE_FIELD(pRange);
  CLONE_NODE_FIELD(pRangeAround);
  CLONE_NODE_FIELD(pEvery);
  CLONE_NODE_FIELD(pFill);
  CLONE_NODE_LIST_FIELD(pOrderByList);
  CLONE_NODE_FIELD_EX(pLimit, SLimitNode*);
  CLONE_NODE_FIELD_EX(pSlimit, SLimitNode*);
  COPY_CHAR_ARRAY_FIELD(stmtName);
  COPY_SCALAR_FIELD(precision);
  COPY_SCALAR_FIELD(isSubquery);
  COPY_OBJECT_FIELD(timeRange, sizeof(STimeWindow));
  CLONE_NODE_FIELD(pTimeRange);
  COPY_SCALAR_FIELD(timeRangeParamDependent);
  COPY_SCALAR_FIELD(interpRangeParamDependent);
  COPY_SCALAR_FIELD(deferredFillAllowNoTimeRange);
  CLONE_NODE_LIST_FIELD(pSubQueries);
  COPY_SCALAR_FIELD(selectFuncNum);
  COPY_SCALAR_FIELD(returnRows);
  COPY_SCALAR_FIELD(multiRowsFuncKParam);
  COPY_SCALAR_FIELD(hasSampleSelectors);
  COPY_SCALAR_FIELD(hasNonLocalSubQ);
  COPY_SCALAR_FIELD(hasGenericAnalysisFunc);
  COPY_SCALAR_FIELD(isEmptyResult);
  COPY_SCALAR_FIELD(keepAllProjections);
  COPY_SCALAR_FIELD(implicitPartitionHaving);
  COPY_SCALAR_FIELD(timeLineResMode);
  COPY_SCALAR_FIELD(timeLineFromOrderBy);
  COPY_SCALAR_FIELD(timeLineCurMode);
  COPY_SCALAR_FIELD(lastProcessByRowFuncId);
  COPY_SCALAR_FIELD(windowMode);
  COPY_SCALAR_FIELD(hasAggFuncs);
  COPY_SCALAR_FIELD(hasRepeatScanFuncs);
  COPY_SCALAR_FIELD(hasIndefiniteRowsFunc);
  COPY_SCALAR_FIELD(hasMultiRowsFunc);
  COPY_SCALAR_FIELD(mavgFuncKParam);
  COPY_SCALAR_FIELD(hasSelectFunc);
  COPY_SCALAR_FIELD(hasSelectValFunc);
  COPY_SCALAR_FIELD(hasOtherVectorFunc);
  COPY_SCALAR_FIELD(hasUniqueFunc);
  COPY_SCALAR_FIELD(hasTailFunc);
  COPY_SCALAR_FIELD(hasInterpFunc);
  COPY_SCALAR_FIELD(hasInterpPseudoColFunc);
  COPY_SCALAR_FIELD(hasForecastFunc);
  COPY_SCALAR_FIELD(hasForecastPseudoColFunc);
  COPY_SCALAR_FIELD(hasLastRowFunc);
  COPY_SCALAR_FIELD(hasLastFunc);
  COPY_SCALAR_FIELD(hasTimeLineFunc);
  COPY_SCALAR_FIELD(hasCountFunc);
  COPY_SCALAR_FIELD(hasUdaf);
  COPY_SCALAR_FIELD(hasStateKey);
  COPY_SCALAR_FIELD(hasTwaOrElapsedFunc);
  COPY_SCALAR_FIELD(onlyHasKeepOrderFunc);
  COPY_SCALAR_FIELD(groupSort);
  COPY_SCALAR_FIELD(tagScan);
  COPY_SCALAR_FIELD(joinContains);
  COPY_SCALAR_FIELD(hasWhereCond);
  COPY_SCALAR_FIELD(hasScalarExpr);
  COPY_SCALAR_FIELD(windowScalarMode);
  COPY_SCALAR_FIELD(mixSysTableAndActualTable);

  CLONE_NODE_LIST_FIELD(pHint);
  COPY_CHAR_POINT_FIELD(pOrigSubquerySql);
  return TSDB_CODE_SUCCESS;
}

static int32_t setOperatorCopy(const SSetOperator* pSrc, SSetOperator* pDst) {
  COPY_BASE_OBJECT_FIELD(node, exprNodeCopy);
  COPY_SCALAR_FIELD(opType);
  COPY_SCALAR_FIELD(subQType);
  COPY_SCALAR_FIELD(quantify);
  CLONE_NODE_LIST_FIELD(pSubQueries);
  CLONE_NODE_LIST_FIELD(pProjectionList);
  CLONE_NODE_LIST_FIELD(pOperands);
  CLONE_NODE_FIELD(pLeft);
  CLONE_NODE_FIELD(pRight);
  CLONE_NODE_LIST_FIELD(pOrderByList);
  CLONE_NODE_FIELD(pLimit);
  COPY_CHAR_ARRAY_FIELD(stmtName);
  COPY_SCALAR_FIELD(precision);
  COPY_SCALAR_FIELD(timeLineResMode);
  COPY_SCALAR_FIELD(timeLineFromOrderBy);
  COPY_SCALAR_FIELD(joinContains);
  COPY_CHAR_POINT_FIELD(pOrigSubquerySql);

  return TSDB_CODE_SUCCESS;
}

static int32_t trueForNodeCopy(const STrueForNode* pSrc, STrueForNode* pDst) {
  COPY_SCALAR_FIELD(trueForType);
  COPY_SCALAR_FIELD(count);
  CLONE_NODE_FIELD(pDuration);
  CLONE_NODE_FIELD(pCount);
  CLONE_NODE_FIELD(pStartLimit);
  CLONE_NODE_FIELD(pEndLimit);

  return TSDB_CODE_SUCCESS;
}

static int32_t showStmtCopy(const SShowStmt* pSrc, SShowStmt* pDst) {
  COPY_SCALAR_FIELD(tableCondType);
  COPY_SCALAR_FIELD(showKind);
  COPY_SCALAR_FIELD(withFull);
  COPY_SCALAR_FIELD(xnodeDsnOutputMode);
  CLONE_NODE_FIELD(pDbName);
  CLONE_NODE_FIELD(pTbName);
  CLONE_NODE_FIELD(pWhere);
  return TSDB_CODE_SUCCESS;
}

static int32_t cloneStreamCreateTimeInfo(const SStreamCreateTimeInfo* pSrc, SStreamCreateTimeInfo** ppDst) {
  if (pSrc == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  SStreamCreateTimeInfo* pDst = taosMemoryCalloc(1, sizeof(SStreamCreateTimeInfo));
  if (pDst == NULL) {
    return terrno;
  }
  *pDst = *pSrc;
  pDst->pNonConfigOptionSpans = NULL;
  pDst->timezone = NULL;

  if (pSrc->pNonConfigOptionSpans != NULL) {
    pDst->pNonConfigOptionSpans = taosArrayDup(pSrc->pNonConfigOptionSpans, NULL);
    if (pDst->pNonConfigOptionSpans == NULL) {
      taosMemoryFree(pDst);
      return terrno;
    }
  }
  if (pSrc->timezone != NULL) {
    pDst->timezone = tzalloc(pSrc->config.timezone);
    if (pDst->timezone == NULL) {
      taosArrayDestroy(pDst->pNonConfigOptionSpans);
      taosMemoryFree(pDst);
      return TSDB_CODE_OUT_OF_MEMORY;
    }
  }
  *ppDst = pDst;
  return TSDB_CODE_SUCCESS;
}

static void rebindStreamCreateTimeQuery(SNode* pNode, SStreamCreateTimeInfo* pInfo);

static EDealRes rebindStreamCreateTimeNode(SNode* pNode, void* pContext) {
  SStreamCreateTimeInfo* pInfo = (SStreamCreateTimeInfo*)pContext;
  switch (nodeType(pNode)) {
    case QUERY_NODE_VALUE:
      ((SValueNode*)pNode)->tz = pInfo->timezone;
      break;
    case QUERY_NODE_OPERATOR: {
      SOperatorNode* pOperator = (SOperatorNode*)pNode;
      if (pOperator->ownsTimezone && pOperator->tz != NULL) {
        tzfree(pOperator->tz);
      }
      pOperator->tz = pInfo->timezone;
      tstrncpy(pOperator->timezoneName, pInfo->config.timezone, sizeof(pOperator->timezoneName));
      pOperator->ownsTimezone = false;
      break;
    }
    case QUERY_NODE_FUNCTION: {
      SFunctionNode* pFunction = (SFunctionNode*)pNode;
      if (pFunction->tzAllocated && pFunction->tz != NULL) {
        tzfree(pFunction->tz);
      }
      pFunction->tz = pInfo->timezone;
      tstrncpy(pFunction->tzName, pInfo->config.timezone, sizeof(pFunction->tzName));
      pFunction->tzAllocated = false;
      pFunction->firstDayOfWeek = pInfo->config.firstDayOfWeek;
      break;
    }
    case QUERY_NODE_CASE_WHEN:
      ((SCaseWhenNode*)pNode)->tz = pInfo->timezone;
      break;
    case QUERY_NODE_STREAM_TRIGGER:
      nodesWalkExpr(((SStreamTriggerNode*)pNode)->pNotify, rebindStreamCreateTimeNode, pInfo);
      break;
    case QUERY_NODE_STREAM_TRIGGER_OPTIONS: {
      SStreamTriggerOptions* pOptions = (SStreamTriggerOptions*)pNode;
      nodesWalkExpr(pOptions->pWaterMark, rebindStreamCreateTimeNode, pInfo);
      nodesWalkExpr(pOptions->pMaxDelay, rebindStreamCreateTimeNode, pInfo);
      nodesWalkExpr(pOptions->pExpiredTime, rebindStreamCreateTimeNode, pInfo);
      nodesWalkExpr(pOptions->pFillHisStartTime, rebindStreamCreateTimeNode, pInfo);
      nodesWalkExpr(pOptions->pIdleTimeout, rebindStreamCreateTimeNode, pInfo);
      break;
    }
    case QUERY_NODE_STREAM_NOTIFY_OPTIONS:
      nodesWalkExpr(((SStreamNotifyOptions*)pNode)->pWhere, rebindStreamCreateTimeNode, pInfo);
      return DEAL_RES_IGNORE_CHILD;
    case QUERY_NODE_STREAM_TAG_DEF:
      nodesWalkExpr(((SStreamTagDefNode*)pNode)->pTagExpr, rebindStreamCreateTimeNode, pInfo);
      return DEAL_RES_IGNORE_CHILD;
    case QUERY_NODE_TEMP_TABLE:
      rebindStreamCreateTimeQuery(((STempTableNode*)pNode)->pSubquery, pInfo);
      return DEAL_RES_IGNORE_CHILD;
    case QUERY_NODE_SELECT_STMT:
    case QUERY_NODE_SET_OPERATOR:
      rebindStreamCreateTimeQuery(pNode, pInfo);
      return DEAL_RES_IGNORE_CHILD;
    case QUERY_NODE_JOIN_TABLE: {
      SJoinTableNode* pJoin = (SJoinTableNode*)pNode;
      nodesWalkExpr(pJoin->pWindowOffset, rebindStreamCreateTimeNode, pInfo);
      nodesWalkExpr(pJoin->pJLimit, rebindStreamCreateTimeNode, pInfo);
      nodesWalkExpr(pJoin->addPrimCond, rebindStreamCreateTimeNode, pInfo);
      break;
    }
    case QUERY_NODE_EXTERNAL_WINDOW: {
      SExternalWindowNode* pExternal = (SExternalWindowNode*)pNode;
      pExternal->timezone = pInfo->timezone;
      nodesWalkExprs(pExternal->pProjectionList, rebindStreamCreateTimeNode, pInfo);
      nodesWalkExprs(pExternal->pAggFuncList, rebindStreamCreateTimeNode, pInfo);
      nodesWalkExpr(pExternal->pTimeRange, rebindStreamCreateTimeNode, pInfo);
      rebindStreamCreateTimeQuery(pExternal->pSubquery, pInfo);
      nodesWalkExpr(pExternal->pFill, rebindStreamCreateTimeNode, pInfo);
      break;
    }
    case QUERY_NODE_INTERVAL_WINDOW:
      ((SIntervalWindowNode*)pNode)->timezone = pInfo->timezone;
      nodesWalkExpr(((SIntervalWindowNode*)pNode)->pSOffset, rebindStreamCreateTimeNode, pInfo);
      break;
    case QUERY_NODE_FILL:
      nodesWalkExpr(((SFillNode*)pNode)->pTimeRange, rebindStreamCreateTimeNode, pInfo);
      break;
    case QUERY_NODE_SLIDING_WINDOW: {
      SSlidingWindowNode* pSliding = (SSlidingWindowNode*)pNode;
      nodesWalkExpr(pSliding->pSlidingVal, rebindStreamCreateTimeNode, pInfo);
      nodesWalkExpr(pSliding->pOffset, rebindStreamCreateTimeNode, pInfo);
      return DEAL_RES_IGNORE_CHILD;
    }
    case QUERY_NODE_WINDOW_OFFSET: {
      SWindowOffsetNode* pOffset = (SWindowOffsetNode*)pNode;
      nodesWalkExpr(pOffset->pStartOffset, rebindStreamCreateTimeNode, pInfo);
      nodesWalkExpr(pOffset->pEndOffset, rebindStreamCreateTimeNode, pInfo);
      return DEAL_RES_IGNORE_CHILD;
    }
    case QUERY_NODE_RANGE_AROUND: {
      SRangeAroundNode* pRange = (SRangeAroundNode*)pNode;
      nodesWalkExpr(pRange->pRange, rebindStreamCreateTimeNode, pInfo);
      nodesWalkExpr(pRange->pInterval, rebindStreamCreateTimeNode, pInfo);
      return DEAL_RES_IGNORE_CHILD;
    }
    case QUERY_NODE_TIME_RANGE: {
      STimeRangeNode* pRange = (STimeRangeNode*)pNode;
      nodesWalkExpr(pRange->pStart, rebindStreamCreateTimeNode, pInfo);
      nodesWalkExpr(pRange->pEnd, rebindStreamCreateTimeNode, pInfo);
      return DEAL_RES_IGNORE_CHILD;
    }
    case QUERY_NODE_LIMIT: {
      SLimitNode* pLimit = (SLimitNode*)pNode;
      nodesWalkExpr((SNode*)pLimit->limit, rebindStreamCreateTimeNode, pInfo);
      nodesWalkExpr((SNode*)pLimit->offset, rebindStreamCreateTimeNode, pInfo);
      return DEAL_RES_IGNORE_CHILD;
    }
    default:
      break;
  }
  return DEAL_RES_CONTINUE;
}

static void rebindStreamCreateTimeQuery(SNode* pNode, SStreamCreateTimeInfo* pInfo) {
  if (pNode == NULL) {
    return;
  }

  if (QUERY_NODE_SELECT_STMT == nodeType(pNode)) {
    SSelectStmt* pSelect = (SSelectStmt*)pNode;
    nodesWalkExprs(pSelect->pProjectionList, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExprs(pSelect->pProjectionBindList, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExpr(pSelect->pFromTable, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExpr(pSelect->pWhere, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExpr(pSelect->pTimeRange, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExprs(pSelect->pPartitionByList, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExpr(pSelect->pWindow, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExprs(pSelect->pWindowList, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExprs(pSelect->pGroupByList, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExpr(pSelect->pHaving, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExpr(pSelect->pRange, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExpr(pSelect->pRangeAround, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExpr(pSelect->pEvery, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExpr(pSelect->pFill, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExprs(pSelect->pOrderByList, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExpr((SNode*)pSelect->pLimit, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExpr((SNode*)pSelect->pSlimit, rebindStreamCreateTimeNode, pInfo);
    SNode* pSubquery = NULL;
    FOREACH(pSubquery, pSelect->pSubQueries) { rebindStreamCreateTimeQuery(pSubquery, pInfo); }
  } else if (QUERY_NODE_SET_OPERATOR == nodeType(pNode)) {
    SSetOperator* pSet = (SSetOperator*)pNode;
    nodesWalkExprs(pSet->pProjectionList, rebindStreamCreateTimeNode, pInfo);
    for (int32_t i = 0; i < setOperatorChildCount(pSet); ++i)
      rebindStreamCreateTimeQuery(setOperatorChildAt(pSet, i), pInfo);
    nodesWalkExprs(pSet->pOrderByList, rebindStreamCreateTimeNode, pInfo);
    nodesWalkExpr(pSet->pLimit, rebindStreamCreateTimeNode, pInfo);
    SNode* pSubquery = NULL;
    FOREACH(pSubquery, pSet->pSubQueries) { rebindStreamCreateTimeQuery(pSubquery, pInfo); }
  }
}

static void rebindStreamCreateTimeInfo(SCreateStreamStmt* pStmt) {
  if (pStmt->pTimeInfo == NULL || pStmt->pTimeInfo->timezone == NULL) {
    return;
  }
  nodesWalkExpr(pStmt->pTrigger, rebindStreamCreateTimeNode, pStmt->pTimeInfo);
  nodesWalkExpr(pStmt->pSubtable, rebindStreamCreateTimeNode, pStmt->pTimeInfo);
  nodesWalkExprs(pStmt->pTags, rebindStreamCreateTimeNode, pStmt->pTimeInfo);
  rebindStreamCreateTimeQuery(pStmt->pQuery, pStmt->pTimeInfo);
}

static int32_t describeStreamStmtCopy(const SDescribeStreamStmt* pSrc, SDescribeStreamStmt* pDst) {
  CLONE_NODE_FIELD(pCreate);
  CLONE_NODE_LIST_FIELD(pResultCols);
  return TSDB_CODE_SUCCESS;
}

static int32_t createStreamStmtCopy(const SCreateStreamStmt* pSrc, SCreateStreamStmt* pDst) {
  COPY_CHAR_ARRAY_FIELD(streamDbName);
  COPY_CHAR_ARRAY_FIELD(streamName);
  COPY_CHAR_ARRAY_FIELD(targetDbName);
  COPY_CHAR_ARRAY_FIELD(targetTabName);
  COPY_SCALAR_FIELD(ignoreExists);
  COPY_SCALAR_FIELD(nodelayCreateSubtable);
  int32_t code = cloneStreamCreateTimeInfo(pSrc->pTimeInfo, &pDst->pTimeInfo);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  CLONE_NODE_FIELD(pTrigger);
  CLONE_NODE_FIELD(pQuery);
  CLONE_NODE_FIELD(pSubtable);
  CLONE_NODE_LIST_FIELD(pTags);
  CLONE_NODE_LIST_FIELD(pCols);
  rebindStreamCreateTimeInfo(pDst);
  return TSDB_CODE_SUCCESS;
}

int32_t nodesCloneNode(const SNode* pNode, SNode** ppNode) {
  if (NULL == pNode) {
    return TSDB_CODE_SUCCESS;
  }

  SNode* pDst = NULL;
  int32_t code = nodesMakeNode(nodeType(pNode), &pDst);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  switch (nodeType(pNode)) {
    case QUERY_NODE_CQ_WINDOW_PARAM:
      code = cqWindowParamNodeCopy((const SCqWindowParamNode*)pNode, (SCqWindowParamNode*)pDst);
      break;
    case QUERY_NODE_OUTER_REF:
      code = outerRefNodeCopy((const SOuterRefNode*)pNode, (SOuterRefNode*)pDst);
      break;
    case QUERY_NODE_CORRELATION_PARAM:
      code = correlationParamNodeCopy((const SCorrelationParamNode*)pNode, (SCorrelationParamNode*)pDst);
      break;
    case QUERY_NODE_CORRELATION_PARAM_BINDING:
      code = correlationParamBindingNodeCopy((const SCorrelationParamBindingNode*)pNode,
                                            (SCorrelationParamBindingNode*)pDst);
      break;
    case QUERY_NODE_CORRELATED_SUBQUERY:
      code = correlatedSubqueryNodeCopy((const SCorrelatedSubqueryNode*)pNode, (SCorrelatedSubqueryNode*)pDst);
      break;
    case QUERY_NODE_CORRELATION_TEMPLATE:
      code = correlationTemplateNodeCopy((const SCorrelationTemplateNode*)pNode, (SCorrelationTemplateNode*)pDst);
      break;
    case QUERY_NODE_CORRELATION_TIME_RANGE_INIT:
      code = correlationTimeRangeInitNodeCopy((const SCorrelationTimeRangeInitNode*)pNode,
                                              (SCorrelationTimeRangeInitNode*)pDst);
      break;
    case QUERY_NODE_COLUMN:
      code = columnNodeCopy((const SColumnNode*)pNode, (SColumnNode*)pDst);
      break;
    case QUERY_NODE_TAG_REF_COLUMN:
      code = tagRefColumnCopy((const STagRefColumn*)pNode, (STagRefColumn*)pDst);
      break;
    case QUERY_NODE_COLUMN_DEF:
      code = columnDefNodeCopy((const SColumnDefNode*)pNode, (SColumnDefNode*)pDst);
      break;
    case QUERY_NODE_COLUMN_OPTIONS:
      code = columnOptionsCopy((const SColumnOptions*)pNode, (SColumnOptions*)pDst);
      break;
    case QUERY_NODE_CREATE_TOPIC_STMT:
      code = createTopicCopy((const SCreateTopicStmt*)pNode, (SCreateTopicStmt*)pDst);
      break;
    case QUERY_NODE_SEEK_TOPIC_STMT:
      code = seekTopicCopy((const SSeekTopicStmt*)pNode, (SSeekTopicStmt*)pDst);
      break;
    case QUERY_NODE_CREATE_VIRTUAL_TABLE_STMT:
      code = createVtableCopy((const SCreateVTableStmt*)pNode, (SCreateVTableStmt*)pDst);
      break;
    case QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT:
      code = createVchildCopy((const SCreateVSubTableStmt*)pNode, (SCreateVSubTableStmt*)pDst);
      break;
    case QUERY_NODE_SERIES_DECL:
      code = seriesDeclCopy((const SSeriesDeclNode*)pNode, (SSeriesDeclNode*)pDst);
      break;
    case QUERY_NODE_REFERENCE_DECL:
      memcpy(pDst, pNode, sizeof(SReferenceDeclNode));
      break;
    case QUERY_NODE_COLUMN_REF:
      code = columnReferenceCopy((const SColumnRefNode*)pNode, (SColumnRefNode*)pDst);
      break;
    case QUERY_NODE_VALUE:
      code = valueNodeCopy((const SValueNode*)pNode, (SValueNode*)pDst);
      ((SValueNode*)pDst)->flag &= ~VALUE_FLAG_REMOTE_PLAN;
      break;
    case QUERY_NODE_OPERATOR:
      code = operatorNodeCopy((const SOperatorNode*)pNode, (SOperatorNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_CONDITION:
      code = logicConditionNodeCopy((const SLogicConditionNode*)pNode, (SLogicConditionNode*)pDst);
      break;
    case QUERY_NODE_FUNCTION:
      code = functionNodeCopy((const SFunctionNode*)pNode, (SFunctionNode*)pDst);
      break;
    case QUERY_NODE_REAL_TABLE:
      code = realTableNodeCopy((const SRealTableNode*)pNode, (SRealTableNode*)pDst);
      break;
    case QUERY_NODE_TEMP_TABLE:
      code = tempTableNodeCopy((const STempTableNode*)pNode, (STempTableNode*)pDst);
      break;
    case QUERY_NODE_TEXT_TABLE:
      code = textTableNodeCopy((const STextTableNode*)pNode, (STextTableNode*)pDst);
      break;
    case QUERY_NODE_FILE_TABLE:
      code = fileTableNodeCopy((const SFileTableNode*)pNode, (SFileTableNode*)pDst);
      break;
    case QUERY_NODE_TIME_ALIGN_TABLE:
      code = timeAlignTableNodeCopy((const STimeAlignTableNode*)pNode, (STimeAlignTableNode*)pDst);
      break;
    case QUERY_NODE_JOIN_TABLE:
      code = joinTableNodeCopy((const SJoinTableNode*)pNode, (SJoinTableNode*)pDst);
      break;
    case QUERY_NODE_PLACE_HOLDER_TABLE:
      code = placeHolderTableNodeCopy((const SPlaceHolderTableNode*)pNode, (SPlaceHolderTableNode*)pDst);
      break;
    case QUERY_NODE_GROUPING_SET:
      code = groupingSetNodeCopy((const SGroupingSetNode*)pNode, (SGroupingSetNode*)pDst);
      break;
    case QUERY_NODE_ORDER_BY_EXPR:
      code = orderByExprNodeCopy((const SOrderByExprNode*)pNode, (SOrderByExprNode*)pDst);
      break;
    case QUERY_NODE_LIMIT:
      code = limitNodeCopy((const SLimitNode*)pNode, (SLimitNode*)pDst);
      break;
    case QUERY_NODE_STATE_WINDOW:
      code = stateWindowNodeCopy((const SStateWindowNode*)pNode, (SStateWindowNode*)pDst);
      break;
    case QUERY_NODE_EVENT_WINDOW:
      code = eventWindowNodeCopy((const SEventWindowNode*)pNode, (SEventWindowNode*)pDst);
      break;
    case QUERY_NODE_EVENT_START_LEAF:
      code = eventStartLeafNodeCopy((const SEventStartLeafNode*)pNode, (SEventStartLeafNode*)pDst);
      break;
    case QUERY_NODE_COUNT_WINDOW:
      code = countWindowNodeCopy((const SCountWindowNode*)pNode, (SCountWindowNode*)pDst);
      break;
    case QUERY_NODE_ANOMALY_WINDOW:
      code = anomalyWindowNodeCopy((const SAnomalyWindowNode*)pNode, (SAnomalyWindowNode*)pDst);
      break;
    case QUERY_NODE_EXTERNAL_WINDOW:
      code = externalWindowNodeCopy((const SExternalWindowNode*)pNode, (SExternalWindowNode*)pDst);
      break;
    case QUERY_NODE_SESSION_WINDOW:
      code = sessionWindowNodeCopy((const SSessionWindowNode*)pNode, (SSessionWindowNode*)pDst);
      break;
    case QUERY_NODE_INTERVAL_WINDOW:
      code = intervalWindowNodeCopy((const SIntervalWindowNode*)pNode, (SIntervalWindowNode*)pDst);
      break;
    case QUERY_NODE_PERIOD_WINDOW:
      code = periodWindowNodeCopy((const SPeriodWindowNode*)pNode, (SPeriodWindowNode*)pDst);
      break;
    case QUERY_NODE_STREAM_WINDOW_PLAN:
      code = streamWindowPlanNodeCopy((const SStreamWindowPlanNode*)pNode, (SStreamWindowPlanNode*)pDst);
      break;
    case QUERY_NODE_STREAM_WINDOW_LAYER:
      code = streamWindowLayerNodeCopy((const SStreamWindowLayerNode*)pNode, (SStreamWindowLayerNode*)pDst);
      break;
    case QUERY_NODE_STREAM_TRIGGER:
      code = streamTriggerNodeCopy((const SStreamTriggerNode*)pNode, (SStreamTriggerNode*)pDst);
      break;
    case QUERY_NODE_STREAM_TRIGGER_OPTIONS:
      code = streamTriggerOptionsCopy((const SStreamTriggerOptions*)pNode, (SStreamTriggerOptions*)pDst);
      break;
    case QUERY_NODE_STREAM_NOTIFY_OPTIONS:
      code = streamNotifyOptionsCopy((const SStreamNotifyOptions*)pNode, (SStreamNotifyOptions*)pDst);
      break;
    case QUERY_NODE_STREAM_TAG_DEF:
      code = streamTagDefNodeCopy((const SStreamTagDefNode*)pNode, (SStreamTagDefNode*)pDst);
      break;
    case QUERY_NODE_NODE_LIST:
      code = nodeListNodeCopy((const SNodeListNode*)pNode, (SNodeListNode*)pDst);
      break;
    case QUERY_NODE_FILL:
      code = fillNodeCopy((const SFillNode*)pNode, (SFillNode*)pDst);
      break;
    case QUERY_NODE_TARGET:
      code = targetNodeCopy((const STargetNode*)pNode, (STargetNode*)pDst);
      break;
    case QUERY_NODE_DATABLOCK_DESC:
      code = dataBlockDescCopy((const SDataBlockDescNode*)pNode, (SDataBlockDescNode*)pDst);
      break;
    case QUERY_NODE_SLOT_DESC:
      code = slotDescCopy((const SSlotDescNode*)pNode, (SSlotDescNode*)pDst);
      break;
    case QUERY_NODE_DOWNSTREAM_SOURCE:
      code = downstreamSourceCopy((const SDownstreamSourceNode*)pNode, (SDownstreamSourceNode*)pDst);
      break;
    case QUERY_NODE_LEFT_VALUE:
      code = TSDB_CODE_SUCCESS;
      break;
    case QUERY_NODE_WHEN_THEN:
      code = whenThenNodeCopy((const SWhenThenNode*)pNode, (SWhenThenNode*)pDst);
      break;
    case QUERY_NODE_CASE_WHEN:
      code = caseWhenNodeCopy((const SCaseWhenNode*)pNode, (SCaseWhenNode*)pDst);
      break;
    case QUERY_NODE_HINT:
      code = hintNodeCopy((const SHintNode*)pNode, (SHintNode*)pDst);
      break;
    case QUERY_NODE_WINDOW_OFFSET:
      code = windowOffsetCopy((const SWindowOffsetNode*)pNode, (SWindowOffsetNode*)pDst);
      break;
    case QUERY_NODE_SQL_WINDOW_SPEC:
      code = sqlWindowSpecCopy((const SWindowSpecNode*)pNode, (SWindowSpecNode*)pDst);
      break;
    case QUERY_NODE_SQL_WINDOW_FRAME:
      code = sqlWindowFrameCopy((const SWindowFrameNode*)pNode, (SWindowFrameNode*)pDst);
      break;
    case QUERY_NODE_SQL_NAMED_WINDOW:
      code = sqlNamedWindowCopy((const SNamedWindowNode*)pNode, (SNamedWindowNode*)pDst);
      break;
    case QUERY_NODE_VIRTUAL_TABLE:
      code = virtualTableNodeCopy((const SVirtualTableNode*)pNode, (SVirtualTableNode*)pDst);
      break;
    case QUERY_NODE_TIME_RANGE:
      code = timeRangeNodeCopy((const STimeRangeNode*)pNode, (STimeRangeNode*)pDst);
      break;
    case QUERY_NODE_REMOTE_VALUE:
      code = remoteValueCopy((const SRemoteValueNode*)pNode, (SRemoteValueNode*)pDst);
      break;
    case QUERY_NODE_REMOTE_VALUE_LIST:
      code = remoteValueListCopy((const SRemoteValueListNode*)pNode, (SRemoteValueListNode*)pDst);
      break;
    case QUERY_NODE_REMOTE_ROW:
      code = remoteRowCopy((const SRemoteRowNode*)pNode, (SRemoteRowNode*)pDst);
      break;
    case QUERY_NODE_REMOTE_ZERO_ROWS:
      code = remoteZeroRowsCopy((const SRemoteZeroRowsNode*)pNode, (SRemoteZeroRowsNode*)pDst);
      break;
    case QUERY_NODE_REMOTE_TABLE:
      code = remoteTableCopy((const SRemoteTableNode*)pNode, (SRemoteTableNode*)pDst);
      break;
    case QUERY_NODE_UPDATE_TAG_VALUE:
      code = updateTagValueNodeCopy((const SUpdateTagValueNode*)pNode, (SUpdateTagValueNode*)pDst);
      break;
    case QUERY_NODE_ALTER_TABLE_UPDATE_TAG_VAL_CLAUSE:
      code = alterTableUpdateTagValClauseCopy((const SAlterTableUpdateTagValClause*)pNode, (SAlterTableUpdateTagValClause*)pDst);
      break;
    case QUERY_NODE_ALTER_TABLE_STMT:
    case QUERY_NODE_ALTER_SUPER_TABLE_STMT:
    case QUERY_NODE_ALTER_VIRTUAL_TABLE_STMT:
      code = alterTableStmtCopy((const SAlterTableStmt*)pNode, (SAlterTableStmt*)pDst);
      break;
    case QUERY_NODE_TRUE_FOR:
      code = trueForNodeCopy((const STrueForNode*)pNode, (STrueForNode*)pDst);
      break;
    case QUERY_NODE_SET_OPERATOR:
      code = setOperatorCopy((const SSetOperator*)pNode, (SSetOperator*)pDst);
      break;
    case QUERY_NODE_SHOW_XNODES_STMT:
    case QUERY_NODE_SHOW_XNODE_TASKS_STMT:
    case QUERY_NODE_SHOW_XNODE_AGENTS_STMT:
    case QUERY_NODE_SHOW_XNODE_JOBS_STMT:
      code = showStmtCopy((const SShowStmt*)pNode, (SShowStmt*)pDst);
      break;
    case QUERY_NODE_SHOW_VALIDATE_VTABLE_STMT: {
      // pDbCfg/pTableCfg are translation-time cache objects and are not owned by this node, so they are
      // intentionally left NULL here. Copy only the parse-time fields.
      const SShowValidateVirtualTable* pSrcStmt = (const SShowValidateVirtualTable*)pNode;
      SShowValidateVirtualTable*       pDstStmt = (SShowValidateVirtualTable*)pDst;
      tstrncpy(pDstStmt->dbName, pSrcStmt->dbName, sizeof(pDstStmt->dbName));
      tstrncpy(pDstStmt->tableName, pSrcStmt->tableName, sizeof(pDstStmt->tableName));
      pDstStmt->superTable = pSrcStmt->superTable;
      code = nodesCloneNode(pSrcStmt->pLikePattern, &pDstStmt->pLikePattern);
      break;
    }
    case QUERY_NODE_SELECT_STMT:
      code = selectStmtCopy((const SSelectStmt*)pNode, (SSelectStmt*)pDst);
      break;
    case QUERY_NODE_DESCRIBE_STREAM_STMT:
      code = describeStreamStmtCopy((const SDescribeStreamStmt*)pNode, (SDescribeStreamStmt*)pDst);
      break;
    case QUERY_NODE_CREATE_STREAM_STMT:
      code = createStreamStmtCopy((const SCreateStreamStmt*)pNode, (SCreateStreamStmt*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_SCAN:
      code = logicScanCopy((const SScanLogicNode*)pNode, (SScanLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_JOIN:
      code = logicJoinCopy((const SJoinLogicNode*)pNode, (SJoinLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_AGG:
      code = logicAggCopy((const SAggLogicNode*)pNode, (SAggLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_SCALAR_CHECK:
    case QUERY_NODE_LOGIC_PLAN_PROJECT:
      code = logicProjectCopy((const SProjectLogicNode*)pNode, (SProjectLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_VNODE_MODIFY:
      code = logicVnodeModifCopy((const SVnodeModifyLogicNode*)pNode, (SVnodeModifyLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_EXCHANGE:
      code = logicExchangeCopy((const SExchangeLogicNode*)pNode, (SExchangeLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_MERGE:
      code = logicMergeCopy((const SMergeLogicNode*)pNode, (SMergeLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_WINDOW:
      code = logicWindowCopy((const SWindowLogicNode*)pNode, (SWindowLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_WINDOW_FUNC:
      code = logicWindowFuncCopy((const SWindowFuncLogicNode*)pNode, (SWindowFuncLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_FILL:
      code = logicFillCopy((const SFillLogicNode*)pNode, (SFillLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_SORT:
      code = logicSortCopy((const SSortLogicNode*)pNode, (SSortLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_PARTITION:
      code = logicPartitionCopy((const SPartitionLogicNode*)pNode, (SPartitionLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_DISTINCT_FILTER:
      code = logicDistinctFilterCopy((const SDistinctFilterLogicNode*)pNode, (SDistinctFilterLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC:
      code = logicIndefRowsFuncCopy((const SIndefRowsFuncLogicNode*)pNode, (SIndefRowsFuncLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_INTERP_FUNC:
      code = logicInterpFuncCopy((const SInterpFuncLogicNode*)pNode, (SInterpFuncLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_FORECAST_FUNC:
      code = logicForecastFuncCopy((const SForecastFuncLogicNode*)pNode, (SForecastFuncLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_ANALYSIS_FUNC:
      code = logicForecastFuncCopy((const SForecastFuncLogicNode*)pNode, (SForecastFuncLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_ROWSET_SOURCE:
      code = logicRowsetSourceCopy((const SRowsetSourceLogicNode*)pNode, (SRowsetSourceLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_GROUP_CACHE:
      code = logicGroupCacheCopy((const SGroupCacheLogicNode*)pNode, (SGroupCacheLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_TAG_REF_SOURCE:
      code = logicTagRefSourceCopy((const STagRefSourceLogicNode*)pNode, (STagRefSourceLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL:
      code = logicDynQueryCtrlCopy((const SDynQueryCtrlLogicNode*)pNode, (SDynQueryCtrlLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN:
      code = logicVirtualScanCopy((const SVirtualScanLogicNode *)pNode, (SVirtualScanLogicNode*)pDst);
      break;
    case QUERY_NODE_LOGIC_SUBPLAN:
      code = logicSubplanCopy((const SLogicSubplan*)pNode, (SLogicSubplan*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE:
      code = physiGroupCacheCopy((const SGroupCachePhysiNode*)pNode, (SGroupCachePhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN:
      code = physiTagScanCopy((const STagScanPhysiNode*)pNode, (STagScanPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SEQ_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN:
      code = physiTableScanCopy((const STableScanPhysiNode*)pNode, (STableScanPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN:
      code = physiSysTableScanCopy((const SSystemTableScanPhysiNode*)pNode, (SSystemTableScanPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN:
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN:
      code = physiLastRowScanCopy((const SLastRowScanPhysiNode*)pNode, (SLastRowScanPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
      code = physiIntervalCopy((const SIntervalPhysiNode*)pNode, (SIntervalPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG:
      code = physiAggCopy((const SAggPhysiNode*)pNode, (SAggPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL:
      code = physiExternalCopy((const SExternalWindowPhysiNode*)pNode, (SExternalWindowPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_FILL:
      code = physiFillCopy((const SFillPhysiNode*)pNode, (SFillPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION:
      code = physiPartitionCopy((const SPartitionPhysiNode*)pNode, (SPartitionPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC:
      code = physiInterpFuncCopy((const SInterpFuncPhysiNode*)pNode,
                                 (SInterpFuncPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE:
      code = physiMergeCopy((const SMergePhysiNode*)pNode, (SMergePhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL:
      code = physiDynQueryCtrlCopy((const SDynQueryCtrlPhysiNode*)pNode, (SDynQueryCtrlPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT:
      code = physiSortCopy((const SSortPhysiNode*)pNode, (SSortPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN:
      code = physiVirtualTableScanCopy((const SVirtualScanPhysiNode*)pNode, (SVirtualScanPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TAG_REF_SOURCE:
      code = physiTagRefSourceCopy((const STagRefSourcePhysiNode*)pNode, (STagRefSourcePhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_ROWSET_SOURCE:
      code = physiRowsetSourceCopy((const SRowsetSourcePhysiNode*)pNode, (SRowsetSourcePhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN:
      code = federatedScanPhysiNodeCopy((const SFederatedScanPhysiNode*)pNode, (SFederatedScanPhysiNode*)pDst);
      break;
    case QUERY_NODE_EXTERNAL_TABLE:
      code = extTableNodeCopy((const SExtTableNode*)pNode, (SExtTableNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SCALAR_CHECK:
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
      code = physiProjectCopy((const SProjectPhysiNode*)pNode, (SProjectPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_EXCHANGE:
      code = physiExchangeCopy((const SExchangePhysiNode*)pNode, (SExchangePhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN:
      code = physiMergeJoinCopy((const SSortMergeJoinPhysiNode*)pNode, (SSortMergeJoinPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN:
    case QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN:
      /* SThetaJoinPhysiNode is an SHashJoinPhysiNode; a theta join was previously not cloned at
       * all, so a parallel shard clone lost the node's whole payload (output descriptor above
       * all) and the executor rejected the shard. */
      code = physiHashJoinCopy((const SHashJoinPhysiNode*)pNode, (SHashJoinPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC:
      code = physiWindowFuncCopy((const SWindowFuncPhysiNode*)pNode, (SWindowFuncPhysiNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DISPATCH:
      code = physiDispatchCopy((const SDataDispatcherNode*)pNode, (SDataDispatcherNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SHARDER:
      code = physiSharderCopy((const SDataSharderNode*)pNode, (SDataSharderNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT:
      code = physiQueryInserterCopy((const SQueryInserterNode*)pNode, (SQueryInserterNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_PLAN_DELETE:
      code = physiDeleterCopy((const SDataDeleterNode*)pNode, (SDataDeleterNode*)pDst);
      break;
    case QUERY_NODE_PHYSICAL_SUBPLAN:
      code = physiSubplanCopy((const SSubplan*)pNode, (SSubplan*)pDst);
      break;
    default:
      break;
  }

  if (TSDB_CODE_SUCCESS != code) {
    terrno = TSDB_CODE_OUT_OF_MEMORY;
    nodesDestroyNode(pDst);
    nodesError("nodesCloneNode failed node = %s", nodesNodeName(nodeType(pNode)));
    return code;
  }
  *ppNode = pDst;
  return code;
}

int32_t nodesCloneList(const SNodeList* pList, SNodeList** ppList) {
  if (NULL == pList) {
    return TSDB_CODE_SUCCESS;
  }

  SNodeList* pDst = NULL;
  SNode*     pNode;
  FOREACH(pNode, pList) {
    SNode* pNew = NULL;
    int32_t code = nodesCloneNode(pNode, &pNew);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyList(pDst);
      return code;
    }
    code = nodesListMakeStrictAppend(&pDst, pNew);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyList(pDst);
      return code;
    }
  }
  *ppList = pDst;
  return TSDB_CODE_SUCCESS;
}

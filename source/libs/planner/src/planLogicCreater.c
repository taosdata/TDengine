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

#include "../../parser/inc/parUtil.h"
#include "cmdnodes.h"
#include "extConnector.h"
#include "filter.h"
#include "functionMgt.h"
#include "parser.h"
#include "planInt.h"
#include "planner.h"
#include "plannodes.h"
#include "querynodes.h"
#include "systable.h"
#include "tdataformat.h"
#include "tglobal.h"
#include "ttime.h"

#include <stdarg.h>
#include <string.h>

// primary key column always the second column if exists
#define PRIMARY_COLUMN_SLOT 1

/* Common descriptor for building SRowsetSourceLogicNode from either TEXT or FILE */
typedef struct SRowsetSourceDesc {
  SNodeList* pColDefs;
  int32_t    colCount;
  int32_t    rowCount;
  bool       hasPrimaryTs;
  bool       isSortedByTs;
  int16_t    primaryTsSlot;
  int32_t    blockBufLen;
  uint8_t*   pBlockBuf;   // ownership transferred to logic node; caller sets source field to NULL
  char       tableAlias[TSDB_TABLE_NAME_LEN];
} SRowsetSourceDesc;

typedef struct SLogicPlanContext {
  SPlanContext* pPlanCxt;
  SMsgBuf       msgBuf;
  SLogicNode*   pCurrRoot;
  SSHashObj*    pChildTables;
  SSHashObj*    pInheritedPrunedCols;
  SSHashObj*    pInheritedRowsetCols;  // explicit TIME_ALIGN timestamp sources
  bool          inheritedPrunedData;  // pruned data columns still contribute timestamps
  const SArray* pInheritedAlignRules;
  const SNode*  pInheritedRange;
  int32_t       nextExtScanAliasId;
  bool          streamExtWindowTreeChecked;
  bool          streamExtWindowTreeEnabled;
  bool          streamWindowBatchSingleGroup;
  int32_t       setOpDepth;
} SLogicPlanContext;

typedef int32_t (*FCreateLogicNode)(SLogicPlanContext*, void*, SLogicNode**);
typedef int32_t (*FCreateSelectLogicNode)(SLogicPlanContext*, SSelectStmt*, SLogicNode**);
typedef int32_t (*FCreateSetOpLogicNode)(SLogicPlanContext*, SSetOperator*, SLogicNode**);
typedef int32_t (*FCreateDeleteLogicNode)(SLogicPlanContext*, SDeleteStmt*, SLogicNode**);
typedef int32_t (*FCreateInsertLogicNode)(SLogicPlanContext*, SInsertStmt*, SLogicNode**);

static int32_t doCreateLogicNodeByTable(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SNode* pTable,
                                        SLogicNode** pLogicNode);
static int32_t createQueryLogicNode(SLogicPlanContext* pCxt, SNode* pStmt, SLogicNode** pLogicNode);
static int32_t collectFillExprs(SSelectStmt* pSelect, SNodeList** pFillExprs, SNodeList** pNotFillExprs,
                                SNodeList** pPossibleFillNullCols);

typedef struct SRewriteExprCxt {
  int32_t    errCode;
  SNodeList* pExprs;
  bool*      pOutputs;
  bool       isPartitionBy;
  SNode*     pOrderByFirstExpr;  // May be invalid after rewriting, use getOrderByFirstExpr() instead
  SSelectStmt* pSelect;  // Used to get the current first order by expr after rewriting
} SRewriteExprCxt;

static bool hasEffectivePartition(const SSelectStmt* pSelect) {
  return NULL != pSelect->pPartitionByList || pSelect->implicitPartitionHaving;
}

// Helper function to safely get the first order by expression after rewriting
static SNode* getOrderByFirstExpr(SRewriteExprCxt* pCxt) {
  if (pCxt->pSelect && pCxt->pSelect->pOrderByList && pCxt->pSelect->pOrderByList->length > 0) {
    SOrderByExprNode* pOrderByExpr = (SOrderByExprNode*)nodesListGetNode(pCxt->pSelect->pOrderByList, 0);
    if (pOrderByExpr && pOrderByExpr->pExpr) {
      return pOrderByExpr->pExpr;
    }
  }
  return NULL;
}

static bool streamWindowPlaceholderIsCurrent(const SFunctionNode* pFunc) {
  // Explicit layer references have a second parameter; this AST has no leaf identity proof.
  if (1 != LIST_LENGTH(pFunc->pParameterList)) {
    return false;
  }
  SNode* pValue = nodesListGetNode(pFunc->pParameterList, 0);
  return QUERY_NODE_VALUE == nodeType(pValue) && ((SValueNode*)pValue)->notReserved;
}

static void setColumnInfo(SFunctionNode* pFunc, SColumnNode* pCol, bool isPartitionBy, SRewriteExprCxt* pCxt) {
  // Get the current first order by expression (may have been rewritten)
  SNode* pOrderByFirstExpr = getOrderByFirstExpr(pCxt);
  
  switch (pFunc->funcType) {
    case FUNCTION_TYPE_TBNAME:
      pCol->colType = COLUMN_TYPE_TBNAME;
      SValueNode* pVal = (SValueNode*)nodesListGetNode(pFunc->pParameterList, 0);
      if (pVal) {
        snprintf(pCol->tableName, sizeof(pCol->tableName), "%s", pVal->literal);
        snprintf(pCol->tableAlias, sizeof(pCol->tableAlias), "%s", pVal->literal);
      }
      break;
    case FUNCTION_TYPE_WSTART:
      pCol->colId = PRIMARYKEY_TIMESTAMP_COL_ID;
      pCol->colType = COLUMN_TYPE_WINDOW_START;
      break;
    case FUNCTION_TYPE_WEND:
      pCol->colId = PRIMARYKEY_TIMESTAMP_COL_ID;
      pCol->colType = COLUMN_TYPE_WINDOW_END;
      break;
    case FUNCTION_TYPE_WDURATION:
      pCol->colType = COLUMN_TYPE_WINDOW_DURATION;
      break;
    case FUNCTION_TYPE_GROUP_KEY:
      pCol->colType = COLUMN_TYPE_GROUP_KEY;
      break;
    case FUNCTION_TYPE_IS_WINDOW_FILLED:
      pCol->colType = COLUMN_TYPE_IS_WINDOW_FILLED;
      break;
    case FUNCTION_TYPE_TPREV_TS:
    case FUNCTION_TYPE_TCURRENT_TS:
    case FUNCTION_TYPE_TNEXT_TS:
      pCol->colId = PRIMARYKEY_TIMESTAMP_COL_ID;
      pCol->isPrimTs = true;
      break;
    case FUNCTION_TYPE_TWSTART:
      pCol->colId = PRIMARYKEY_TIMESTAMP_COL_ID;
      pCol->isPrimTs = true;
      if (streamWindowPlaceholderIsCurrent(pFunc)) {
        pCol->colType = COLUMN_TYPE_WINDOW_START;
      }
      break;
    case FUNCTION_TYPE_TWEND:
      pCol->colId = PRIMARYKEY_TIMESTAMP_COL_ID;
      pCol->isPrimTs = true;
      if (streamWindowPlaceholderIsCurrent(pFunc)) {
        pCol->colType = COLUMN_TYPE_WINDOW_END;
      }
      break;
    case FUNCTION_TYPE_TPREV_LOCALTIME:
    case FUNCTION_TYPE_TNEXT_LOCALTIME:
    case FUNCTION_TYPE_TLOCALTIME:
    case FUNCTION_TYPE_TIDLESTART:
    case FUNCTION_TYPE_TIDLEEND:
      pCol->colId = PRIMARYKEY_TIMESTAMP_COL_ID;
      pCol->isPrimTs = true;
      break;
    default:
      break;
  }
  if (fmIsKeepOrderFunc(pFunc) && isPrimaryKeyImpl((SNode*)pFunc)) {
    if (!isPartitionBy || (pOrderByFirstExpr && ((SExprNode*)pOrderByFirstExpr)->projIdx == pCol->node.projIdx &&
                           isPrimaryKeyImpl(pOrderByFirstExpr))) {
      pCol->isPrimTs = true;
    }
  }
}

static EDealRes doRewriteExpr(SNode** pNode, void* pContext) {
  SRewriteExprCxt* pCxt = (SRewriteExprCxt*)pContext;
  switch (nodeType(*pNode)) {
    case QUERY_NODE_COLUMN: {
      if (NULL != pCxt->pOutputs) {
        SNode*  pExpr;
        int32_t index = 0;
        FOREACH(pExpr, pCxt->pExprs) {
          if (QUERY_NODE_GROUPING_SET == nodeType(pExpr)) {
            pExpr = nodesListGetNode(((SGroupingSetNode*)pExpr)->pParameterList, 0);
          }
          if (nodesEqualNode(pExpr, *pNode)) {
            pCxt->pOutputs[index] = true;
            break;
          }
          index++;
        }
      }
      break;
    }
    case QUERY_NODE_OPERATOR:
    case QUERY_NODE_LOGIC_CONDITION:
    case QUERY_NODE_FUNCTION:
    case QUERY_NODE_CASE_WHEN: {
      SNode*  pExpr;
      int32_t index = 0;
      FOREACH(pExpr, pCxt->pExprs) {
        if (QUERY_NODE_GROUPING_SET == nodeType(pExpr)) {
          pExpr = nodesListGetNode(((SGroupingSetNode*)pExpr)->pParameterList, 0);
        }
        if (nodesEqualNode(pExpr, *pNode)) {
          SColumnNode* pCol = NULL;
          pCxt->errCode = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
          if (NULL == pCol) {
            return DEAL_RES_ERROR;
          }
          SExprNode* pToBeRewrittenExpr = (SExprNode*)(*pNode);
          pCol->node.resType = pToBeRewrittenExpr->resType;
          tstrncpy(pCol->node.aliasName, pToBeRewrittenExpr->aliasName, TSDB_COL_NAME_LEN);
          tstrncpy(pCol->node.userAlias, ((SExprNode*)pExpr)->userAlias, TSDB_COL_NAME_LEN);
          tstrncpy(pCol->colName, ((SExprNode*)pExpr)->aliasName, TSDB_COL_NAME_LEN);
          pCol->node.projIdx = ((SExprNode*)(*pNode))->projIdx;
          pCol->node.relatedTo = ((SExprNode*)(*pNode))->relatedTo;
          if (QUERY_NODE_FUNCTION == nodeType(pExpr)) {
            setColumnInfo((SFunctionNode*)pExpr, pCol, pCxt->isPartitionBy, pCxt);
          }
          nodesDestroyNode(*pNode);
          *pNode = (SNode*)pCol;
          if (NULL != pCxt->pOutputs) {
            pCxt->pOutputs[index] = true;
          }
          return DEAL_RES_IGNORE_CHILD;
        }
        ++index;
      }
      break;
    }
    default:
      break;
  }

  return DEAL_RES_CONTINUE;
}

static EDealRes doNameExpr(SNode* pNode, void* pContext) {
  switch (nodeType(pNode)) {
    case QUERY_NODE_OPERATOR:
    case QUERY_NODE_LOGIC_CONDITION:
    case QUERY_NODE_FUNCTION: {
      if ('\0' == ((SExprNode*)pNode)->aliasName[0]) {
        rewriteExprAliasName((SExprNode*)pNode, (int64_t)pNode);
      }
      return DEAL_RES_IGNORE_CHILD;
    }
    default:
      break;
  }

  return DEAL_RES_CONTINUE;
}

static EDealRes detectDistinctAggregate(SNode* pNode, void* pContext) {
  bool* hasDistinct = (bool*)pContext;
  if (QUERY_NODE_FUNCTION == nodeType(pNode) && ((SFunctionNode*)pNode)->isDistinct &&
      ((SFunctionNode*)pNode)->pOver == NULL) {
    *hasDistinct = true;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

static int32_t generatePlanErrMsg(SLogicPlanContext* pCxt, int32_t errCode, const char* pFormat, ...) {
  if (pCxt && pCxt->pPlanCxt && pCxt->pPlanCxt->pMsg && pCxt->pPlanCxt->msgLen > 0 && pFormat) {
    va_list args;
    va_start(args, pFormat);
    (void)vsnprintf(pCxt->pPlanCxt->pMsg, pCxt->pPlanCxt->msgLen, pFormat, args);
    va_end(args);
  }
  return errCode;
}

static int32_t rewriteExprForSelect(SNode* pExpr, SSelectStmt* pSelect, ESqlClause clause) {
  nodesWalkExpr(pExpr, doNameExpr, NULL);
  bool isPartitionBy = hasEffectivePartition(pSelect);
  SNode*          pOrderByFirstExpr = (pSelect->pOrderByList && pSelect->pOrderByList->length > 0)
                                          ? ((SOrderByExprNode*)nodesListGetNode(pSelect->pOrderByList, 0))->pExpr
                                          : NULL;
  SRewriteExprCxt cxt = {.errCode = TSDB_CODE_SUCCESS,
                         .pExprs = NULL,
                         .pOutputs = NULL,
                         .isPartitionBy = isPartitionBy,
                         .pOrderByFirstExpr = pOrderByFirstExpr,
                         .pSelect = pSelect};
  cxt.errCode = nodesListMakeAppend(&cxt.pExprs, pExpr);
  if (TSDB_CODE_SUCCESS == cxt.errCode) {
    nodesRewriteSelectStmt(pSelect, clause, doRewriteExpr, &cxt);
    nodesClearList(cxt.pExprs);
  }
  return cxt.errCode;
}

static int32_t cloneRewriteExprs(SNodeList* pExprs, bool* pOutputs, SNodeList** pRewriteExpr) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t index = 0;
  SNode*  pExpr = NULL;
  FOREACH(pExpr, pExprs) {
    if (pOutputs[index]) {
      SNode* pNew = NULL;
      code = nodesCloneNode(pExpr, &pNew);
      if (TSDB_CODE_SUCCESS == code) {
        code = nodesListMakeStrictAppend(pRewriteExpr, pNew);
      }
      if (TSDB_CODE_SUCCESS != code) {
        NODES_DESTORY_LIST(*pRewriteExpr);
        break;
      }
    }
    index++;
  }
  return code;
}

static SNode* unwrapComparableExpr(SNode* pNode) {
  if (NULL == pNode) {
    return NULL;
  }

  if (QUERY_NODE_TARGET == nodeType(pNode)) {
    pNode = ((STargetNode*)pNode)->pExpr;
  }

  if (NULL != pNode && QUERY_NODE_GROUPING_SET == nodeType(pNode)) {
    pNode = nodesListGetNode(((SGroupingSetNode*)pNode)->pParameterList, 0);
  }

  return pNode;
}

static bool aggProjectRefersToTarget(const SColumnNode* pCol, const SExprNode* pTarget) {
  if (NULL == pCol || NULL == pTarget) {
    return false;
  }

  if (isColRefExpr(pCol, pTarget)) {
    return true;
  }

  if (QUERY_NODE_COLUMN != nodeType((SNode*)pTarget)) {
    return false;
  }

  const SColumnNode* pTargetCol = (const SColumnNode*)pTarget;
  return '\0' != pCol->colName[0] && '\0' != pTargetCol->colName[0] && 0 == strcmp(pCol->colName, pTargetCol->colName);
}

static bool logicNodeHasExternalScan(const SLogicNode* pLogicNode) {
  if (NULL == pLogicNode) {
    return false;
  }

  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pLogicNode) &&
      SCAN_TYPE_EXTERNAL == ((const SScanLogicNode*)pLogicNode)->scanType) {
    return true;
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pLogicNode->pChildren) {
    if (logicNodeHasExternalScan((const SLogicNode*)pChild)) {
      return true;
    }
  }

  return false;
}

static int32_t rewriteExprsForSelect(SNodeList* pExprs, SSelectStmt* pSelect, ESqlClause clause,
                                     SNodeList** pRewriteExprs) {
  nodesWalkExprs(pExprs, doNameExpr, NULL);
  bool isPartitionBy = hasEffectivePartition(pSelect);
  SNode*     pOrderByFirstExpr =
      (pSelect->pOrderByList && pSelect->pOrderByList->length > 0)
          ? ((SOrderByExprNode*)nodesListGetNode(pSelect->pOrderByList, 0))->pExpr : NULL;

  SRewriteExprCxt cxt = {.errCode = TSDB_CODE_SUCCESS,
                         .pExprs = pExprs,
                         .pOutputs = NULL,
                         .isPartitionBy = isPartitionBy,
                         .pOrderByFirstExpr = pOrderByFirstExpr,
                         .pSelect = pSelect};
  if (NULL != pRewriteExprs) {
    cxt.pOutputs = taosMemoryCalloc(LIST_LENGTH(pExprs), sizeof(bool));
    if (NULL == cxt.pOutputs) {
      return terrno;
    }
  }
  nodesRewriteSelectStmt(pSelect, clause, doRewriteExpr, &cxt);
  if (TSDB_CODE_SUCCESS == cxt.errCode && NULL != pRewriteExprs) {
    cxt.errCode = cloneRewriteExprs(pExprs, cxt.pOutputs, pRewriteExprs);
  }
  taosMemoryFree(cxt.pOutputs);
  return cxt.errCode;
}

static int32_t rewriteExpr(SNodeList* pExprs, SNode** pTarget) {
  nodesWalkExprs(pExprs, doNameExpr, NULL);
  SRewriteExprCxt cxt = {.errCode = TSDB_CODE_SUCCESS,
                         .pExprs = pExprs,
                         .pOutputs = NULL,
                         .isPartitionBy = false,
                         .pOrderByFirstExpr = NULL,
                         .pSelect = NULL};
  nodesRewriteExpr(pTarget, doRewriteExpr, &cxt);
  return cxt.errCode;
}

static int32_t rewriteExprs(SNodeList* pExprs, SNodeList* pTarget) {
  nodesWalkExprs(pExprs, doNameExpr, NULL);
  SRewriteExprCxt cxt = {.errCode = TSDB_CODE_SUCCESS,
                         .pExprs = pExprs,
                         .pOutputs = NULL,
                         .isPartitionBy = false,
                         .pOrderByFirstExpr = NULL,
                         .pSelect = NULL};
  nodesRewriteExprs(pTarget, doRewriteExpr, &cxt);
  return cxt.errCode;
}

static int32_t pushLogicNode(SLogicPlanContext* pCxt, SLogicNode** pOldRoot, SLogicNode* pNewRoot) {
  if (NULL == pNewRoot->pChildren) {
    int32_t code = nodesMakeList(&pNewRoot->pChildren);
    if (NULL == pNewRoot->pChildren) {
      return code;
    }
  }
  if (TSDB_CODE_SUCCESS != nodesListAppend(pNewRoot->pChildren, (SNode*)*pOldRoot)) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  (*pOldRoot)->pParent = pNewRoot;
  *pOldRoot = pNewRoot;

  return TSDB_CODE_SUCCESS;
}

static int32_t createRootLogicNode(SLogicPlanContext* pCxt, void* pStmt, uint8_t precision, FCreateLogicNode func,
                                   SLogicNode** pRoot) {
  SLogicNode* pNode = NULL;
  int32_t     code = func(pCxt, pStmt, &pNode);
  if (TSDB_CODE_SUCCESS == code && NULL != pNode) {
    pNode->precision = precision;
    // A JOIN's statement precision can differ from the window's time key.
    if (nodeType(pNode) == QUERY_NODE_LOGIC_PLAN_WINDOW) {
      SWindowLogicNode* window = (SWindowLogicNode*)pNode;
      if (window->winType != WINDOW_TYPE_EXTERNAL && window->pTspk) {
        pNode->precision = ((SExprNode*)window->pTspk)->resType.precision;
      }
    } else if (nodeType(pNode) == QUERY_NODE_LOGIC_PLAN_FILL && *pRoot) {
      pNode->precision = (*pRoot)->precision;
    }
    code = pushLogicNode(pCxt, pRoot, pNode);
    pCxt->pCurrRoot = pNode;
  }
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pNode);
  }
  return code;
}

static int32_t createSelectRootLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, FCreateSelectLogicNode func,
                                         SLogicNode** pRoot) {
  return createRootLogicNode(pCxt, pSelect, pSelect->precision, (FCreateLogicNode)func, pRoot);
}

static int32_t createColumnByProjections(SLogicPlanContext* pCxt, const char* pStmtName, SNodeList* pExprs,
                                         SNodeList** pCols);

static EScanType getScanType(SLogicPlanContext* pCxt, SNodeList* pScanPseudoCols, SNodeList* pScanCols,
                             int8_t tableType, bool tagScan) {
  if (pCxt->pPlanCxt->topicQuery) {
    return SCAN_TYPE_STREAM;
  }

  if (TSDB_SYSTEM_TABLE == tableType) {
    return SCAN_TYPE_SYSTEM_TABLE;
  }

  if (tagScan && 0 == LIST_LENGTH(pScanCols) && 0 != LIST_LENGTH(pScanPseudoCols)) {
    return SCAN_TYPE_TAG;
  }

  if (NULL == pScanCols) {
    if (NULL == pScanPseudoCols) {
      return (!tagScan) ? SCAN_TYPE_TABLE : SCAN_TYPE_TAG;
    }
    return FUNCTION_TYPE_BLOCK_DIST_INFO == ((SFunctionNode*)nodesListGetNode(pScanPseudoCols, 0))->funcType
               ? SCAN_TYPE_BLOCK_INFO
               : SCAN_TYPE_TABLE;
  }

  return SCAN_TYPE_TABLE;
}

static bool hasPkInTable(const STableMeta* pTableMeta) {
  return pTableMeta->tableInfo.numOfColumns >= 2 && pTableMeta->schema[1].flags & COL_IS_KEY;
}

static bool isVirtualTableMeta(const STableMeta* meta) {
  return meta->virtualStb || meta->tableType == TSDB_VIRTUAL_NORMAL_TABLE ||
         meta->tableType == TSDB_VIRTUAL_CHILD_TABLE;
}

static SNode* createFirstCol(SRealTableNode* pTable, const SSchema* pSchema) {
  SColumnNode* pCol = NULL;
  terrno = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  if (NULL == pCol) {
    return NULL;
  }
  pCol->isVirtualTable = isVirtualTableMeta(pTable->pMeta);
  pCol->node.resType.type = pSchema->type;
  pCol->node.resType.bytes = pSchema->bytes;
  if (TSDB_DATA_TYPE_TIMESTAMP == pSchema->type) {
    pCol->node.resType.precision = pTable->pMeta->tableInfo.precision;
  }
  pCol->tableId = pTable->pMeta->uid;
  pCol->colId = pSchema->colId;
  pCol->colType = COLUMN_TYPE_COLUMN;
  tstrncpy(pCol->tableAlias, pTable->table.tableAlias, TSDB_TABLE_NAME_LEN);
  tstrncpy(pCol->tableName, pTable->table.tableName, TSDB_TABLE_NAME_LEN);
  pCol->isPk = pSchema->flags & COL_IS_KEY;
  pCol->tableHasPk = hasPkInTable(pTable->pMeta);
  pCol->numOfPKs = pTable->pMeta->tableInfo.numOfPKs;
  tstrncpy(pCol->colName, pSchema->name, TSDB_COL_NAME_LEN);
  return (SNode*)pCol;
}

static SNode* createInsColsScanCol(SRealTableNode* pTable, const SSchema* pSchema) {
  SColumnNode* pCol = NULL;
  terrno = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  if (NULL == pCol) {
    return NULL;
  }
  pCol->isVirtualTable = isVirtualTableMeta(pTable->pMeta);
  pCol->node.resType.type = pSchema->type;
  pCol->node.resType.bytes = pSchema->bytes;
  if (TSDB_DATA_TYPE_TIMESTAMP == pSchema->type) {
    pCol->node.resType.precision = pTable->pMeta->tableInfo.precision;
  }
  pCol->tableId = pTable->pMeta->uid;
  pCol->colId = pSchema->colId;
  pCol->colType = COLUMN_TYPE_COLUMN;
  tstrncpy(pCol->tableAlias, pTable->table.tableAlias, TSDB_TABLE_NAME_LEN);
  tstrncpy(pCol->tableName, pTable->table.tableName, TSDB_TABLE_NAME_LEN);
  tstrncpy(pCol->colName, pSchema->name, TSDB_COL_NAME_LEN);
  return (SNode*)pCol;
}

static SNode* createVtbFirstCol(SVirtualTableNode* pTable, const SSchema* pSchema) {
  SColumnNode* pCol = NULL;
  terrno = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  if (NULL == pCol) {
    return NULL;
  }
  pCol->isVirtualTable = true;
  pCol->node.resType.type = pSchema->type;
  pCol->node.resType.bytes = pSchema->bytes;
  if (TSDB_DATA_TYPE_TIMESTAMP == pSchema->type) {
    pCol->node.resType.precision = pTable->pMeta->tableInfo.precision;
  }
  pCol->tableId = pTable->pMeta->uid;
  pCol->colId = pSchema->colId;
  pCol->colType = COLUMN_TYPE_COLUMN;
  tstrncpy(pCol->tableAlias, pTable->table.tableAlias, TSDB_TABLE_NAME_LEN);
  tstrncpy(pCol->tableName, pTable->table.tableName, TSDB_TABLE_NAME_LEN);
  pCol->isPk = pSchema->flags & COL_IS_KEY;
  pCol->tableHasPk = false;
  pCol->numOfPKs = 0;
  pCol->isPrimTs = true;
  tstrncpy(pCol->colName, pSchema->name, TSDB_COL_NAME_LEN);
  return (SNode*)pCol;
}

static SNode* createVtbDataCol(SVirtualTableNode* pTable, const SSchema* pSchema) {
  SColumnNode* pCol = NULL;
  terrno = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  if (NULL == pCol) return NULL;
  pCol->isVirtualTable = true;
  pCol->node.resType.type = pSchema->type;
  pCol->node.resType.bytes = pSchema->bytes;
  if (IS_DECIMAL_TYPE(pSchema->type) && hasDecimalBytesTypeInfo(pSchema->bytes)) {
    extractDecimalTypeInfoFromBytes(&pCol->node.resType.bytes, &pCol->node.resType.precision,
                                    &pCol->node.resType.scale);
  }
  if (pTable->pMeta->schemaExt && IS_DECIMAL_TYPE(pSchema->type)) {
    int32_t colIdx = (int32_t)(pSchema - pTable->pMeta->schema);
    if (colIdx >= 0 && colIdx < pTable->pMeta->tableInfo.numOfColumns) {
      fillTypeFromTypeMod(&pCol->node.resType, pTable->pMeta->schemaExt[colIdx].typeMod);
    }
  }
  if (TSDB_DATA_TYPE_TIMESTAMP == pSchema->type) {
    pCol->node.resType.precision = pTable->pMeta->tableInfo.precision;
  }
  pCol->tableId = pTable->pMeta->uid;
  pCol->tableType = pTable->pMeta->tableType;
  pCol->colId = pSchema->colId;
  pCol->colType = COLUMN_TYPE_COLUMN;
  tstrncpy(pCol->tableAlias, pTable->table.tableAlias, TSDB_TABLE_NAME_LEN);
  tstrncpy(pCol->tableName, pTable->table.tableName, TSDB_TABLE_NAME_LEN);
  tstrncpy(pCol->colName, pSchema->name, TSDB_COL_NAME_LEN);
  tstrncpy(pCol->node.aliasName, pSchema->name, TSDB_COL_NAME_LEN);
  tstrncpy(pCol->node.userAlias, pSchema->name, TSDB_COL_NAME_LEN);
  for (int32_t i = 0; i < pTable->pMeta->numOfColRefs; ++i) {
    if (pTable->pMeta->colRef[i].hasRef && pTable->pMeta->colRef[i].id == pSchema->colId) {
      pCol->hasRef = true;
      tstrncpy(pCol->refDbName, pTable->pMeta->colRef[i].refDbName, TSDB_DB_NAME_LEN);
      tstrncpy(pCol->refTableName, pTable->pMeta->colRef[i].refTableName, TSDB_TABLE_NAME_LEN);
      tstrncpy(pCol->refColName, pTable->pMeta->colRef[i].refColName, TSDB_COL_NAME_LEN);
      break;
    }
  }
  return (SNode*)pCol;
}

static SNode* createVtbAlignOutCol(SVirtualTableNode* pTable, const SSchema* pSchema, const SAlignOutCol* pOut) {
  SNode*      pNode = createVtbDataCol(pTable, pSchema);
  if (NULL == pNode) return NULL;
  SColumnNode* pCol = (SColumnNode*)pNode;
  pCol->colType = COLUMN_TYPE_COLUMN;
  pCol->isAlignOut = true;
  pCol->alignMethod = pOut->method;
  pCol->alignHasSpan = pOut->hasSpan;
  pCol->alignSpanValue = pOut->spanValue;
  pCol->alignSpanUnit = pOut->spanUnit;
  pCol->hasRef = false;
  pCol->refDbName[0] = '\0';
  pCol->refTableName[0] = '\0';
  pCol->refColName[0] = '\0';
  tstrncpy(pCol->colName, pOut->outName, TSDB_COL_NAME_LEN);
  tstrncpy(pCol->node.aliasName, pOut->outName, TSDB_COL_NAME_LEN);
  tstrncpy(pCol->node.userAlias, pOut->outName, TSDB_COL_NAME_LEN);
  return pNode;
}

static SNode* createVtbTagCol(SVirtualTableNode* pTable, const SSchema* pSchema) {
  SColumnNode* pCol = NULL;
  terrno = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  if (NULL == pCol) return NULL;
  pCol->isVirtualTable = true;
  pCol->node.resType.type = pSchema->type;
  pCol->node.resType.bytes = pSchema->bytes;
  pCol->tableId = pTable->pMeta->uid;
  pCol->tableType = pTable->pMeta->tableType;
  pCol->colId = pSchema->colId;
  pCol->colType = COLUMN_TYPE_TAG;
  tstrncpy(pCol->tableAlias, pTable->table.tableAlias, TSDB_TABLE_NAME_LEN);
  tstrncpy(pCol->tableName, pTable->table.tableName, TSDB_TABLE_NAME_LEN);
  tstrncpy(pCol->colName, pSchema->name, TSDB_COL_NAME_LEN);
  tstrncpy(pCol->node.aliasName, pSchema->name, TSDB_COL_NAME_LEN);
  tstrncpy(pCol->node.userAlias, pSchema->name, TSDB_COL_NAME_LEN);
  for (int32_t i = 0; i < pTable->pMeta->numOfTagRefs; ++i) {
    if (pTable->pMeta->tagRef[i].hasRef && pTable->pMeta->tagRef[i].id == pSchema->colId) {
      pCol->hasRef = true;
      tstrncpy(pCol->refDbName, pTable->pMeta->tagRef[i].refDbName, TSDB_DB_NAME_LEN);
      tstrncpy(pCol->refTableName, pTable->pMeta->tagRef[i].refTableName, TSDB_TABLE_NAME_LEN);
      tstrncpy(pCol->refColName, pTable->pMeta->tagRef[i].refColName, TSDB_COL_NAME_LEN);
      break;
    }
  }
  return (SNode*)pCol;
}

static bool timeAlignScanColExists(const SNodeList* pCols, col_id_t colId) {
  if (pCols == NULL) return false;
  SNode* pNode = NULL;
  FOREACH(pNode, (SNodeList*)pCols) {
    if (QUERY_NODE_COLUMN != nodeType(pNode)) continue;
    const SColumnNode* col = (const SColumnNode*)pNode;
    if (col->colId == colId && !col->isAlignOut) return true;
  }
  return false;
}

static bool timeAlignOutNameExists(const SNodeList* pCols, const char* outName) {
  if (pCols == NULL) return false;
  SNode* pNode = NULL;
  FOREACH(pNode, (SNodeList*)pCols) {
    if (QUERY_NODE_COLUMN != nodeType(pNode)) continue;
    if (0 == strcasecmp(((SColumnNode*)pNode)->colName, outName)) return true;
  }
  return false;
}

static bool referencesAlignOutput(const SNodeList* cols, const char* name) {
  SNode* node = NULL;
  FOREACH(node, cols) {
    if (nodeType(node) == QUERY_NODE_COLUMN && ((SColumnNode*)node)->isAlignOut &&
        strcasecmp(((SColumnNode*)node)->colName, name) == 0)
      return true;
  }
  return false;
}

// The scan reads only real table columns.  Align outputs are recorded in pAlignCols and
// appended to the scan's output targets later; they are never scan columns.
static int32_t prepareTimeAlignScanCols(SVirtualTableNode* pTable, SNodeList** ppScanCols, SNodeList** ppScanPseudoCols,
                                        SNodeList** ppAlignCols, bool prune) {
  if (pTable->pAlignCols == NULL || pTable->pMeta == NULL) return TSDB_CODE_SUCCESS;
  if (*ppScanCols == NULL) {
    int32_t code = nodesMakeList(ppScanCols);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  if (*ppAlignCols == NULL) {
    int32_t code = nodesMakeList(ppAlignCols);
    if (code != TSDB_CODE_SUCCESS) return code;
  }

  const STableMeta* pMeta = pTable->pMeta;
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pTable->pAlignCols); ++i) {
    const SAlignOutCol* pOut = taosArrayGet(pTable->pAlignCols, i);
    if (prune && !referencesAlignOutput(*ppScanCols, pOut->outName)) continue;
    const SSchema*      pSrc = NULL;
    for (int32_t j = 1; j < pMeta->tableInfo.numOfColumns; ++j) {
      if (pMeta->schema[j].colId == pOut->srcColId) {
        pSrc = &pMeta->schema[j];
        break;
      }
    }
    if (pSrc == NULL) return TSDB_CODE_PAR_INVALID_COLUMN;

    if (!timeAlignScanColExists(*ppScanCols, pOut->srcColId)) {
      SNode* pCol = createVtbDataCol(pTable, pSrc);
      if (pCol == NULL) return terrno;
      int32_t code = nodesListStrictAppend(*ppScanCols, pCol);
      if (code != TSDB_CODE_SUCCESS) { nodesDestroyNode(pCol); return code; }
    }
    if (!timeAlignOutNameExists(*ppAlignCols, pOut->outName)) {
      SNode* pCol = createVtbAlignOutCol(pTable, pSrc, pOut);
      if (pCol == NULL) return terrno;
      int32_t code = nodesListStrictAppend(*ppAlignCols, pCol);
      if (code != TSDB_CODE_SUCCESS) { nodesDestroyNode(pCol); return code; }
    }
  }

  if (prune) {
    SNode* col = NULL;
    FOREACH(col, *ppScanCols) {
      if (((SColumnNode*)col)->isAlignOut) ERASE_NODE(*ppScanCols);
    }
  }

  if (pTable->outputRaw && !prune) {
    if (TSDB_SUPER_TABLE == pMeta->tableType) {
      if (*ppScanPseudoCols == NULL) {
        int32_t code = nodesMakeList(ppScanPseudoCols);
        if (code != TSDB_CODE_SUCCESS) return code;
      }
      for (int32_t i = pMeta->tableInfo.numOfColumns;
           i < pMeta->tableInfo.numOfColumns + pMeta->tableInfo.numOfTags; ++i) {
        if (timeAlignScanColExists(*ppScanPseudoCols, pMeta->schema[i].colId)) continue;
        SNode* pCol = createVtbTagCol(pTable, &pMeta->schema[i]);
        if (pCol == NULL) return terrno;
        int32_t code = nodesListStrictAppend(*ppScanPseudoCols, pCol);
        if (code != TSDB_CODE_SUCCESS) { nodesDestroyNode(pCol); return code; }
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

static void filterTimeAlignNodes(SNodeList* pCols) {
  if (pCols == NULL) return;
  SNode* pNode = NULL;
  FOREACH(pNode, pCols) {
    if (QUERY_NODE_COLUMN == nodeType(pNode) && ((SColumnNode*)pNode)->isAlignOut) {
      ERASE_NODE(pCols);
    }
  }
}

// Record the output slot of every align column after the scan targets are complete, and
// break the slot-key collision between an align output and its same-named source column by
// giving the source target a private table alias (the source target only exists to carry the
// value into the merged block; nothing references it by name).
static int32_t finalizeTimeAlignOutSlots(SVirtualTableNode* pTable, SNodeList* pAlignCols, SNodeList* pTargets) {
  if (pTable->pAlignCols == NULL || pAlignCols == NULL || pTargets == NULL) return TSDB_CODE_SUCCESS;
  int32_t numTargets = LIST_LENGTH(pTargets);
  SNode*  pNode = NULL;
  FOREACH(pNode, pAlignCols) {
    SColumnNode* pAlignCol = (SColumnNode*)pNode;
    int32_t      slot = -1;
    for (int32_t j = numTargets - 1; j >= 0; --j) {
      SNode* pT = nodesListGetNode(pTargets, j);
      SNode* pE = (QUERY_NODE_TARGET == nodeType(pT)) ? ((STargetNode*)pT)->pExpr : pT;
      if (QUERY_NODE_COLUMN != nodeType(pE)) continue;
      SColumnNode* pC = (SColumnNode*)pE;
      if (pC->colId == pAlignCol->colId && 0 == strcasecmp(pC->colName, pAlignCol->colName)) {
        slot = j;
        break;
      }
    }
    if (slot < 0) return TSDB_CODE_PLAN_INTERNAL_ERROR;
    pAlignCol->slotId = slot;

    for (int32_t j = 0; j < slot; ++j) {
      SNode* pT = nodesListGetNode(pTargets, j);
      SNode* pE = (QUERY_NODE_TARGET == nodeType(pT)) ? ((STargetNode*)pT)->pExpr : pT;
      if (QUERY_NODE_COLUMN != nodeType(pE)) continue;
      SColumnNode* pC = (SColumnNode*)pE;
      if (pC->colId == pAlignCol->colId && 0 == strcasecmp(pC->colName, pAlignCol->colName)) {
        pC->tableAlias[0] = '\x01';
        pC->tableAlias[1] = '\0';
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

// References to TIME_ALIGN outputs are resolved into plain columns by the translator; drop
// them from the scan column list so that only source table columns remain there.  The scan's
// output targets get them back through appendTimeAlignTargets.
static void filterTimeAlignOutputCols(SVirtualTableNode* pTable, SNodeList** ppScanCols) {
  if (pTable->pAlignCols == NULL || ppScanCols == NULL || *ppScanCols == NULL) return;
  SNode* pNode = NULL;
  FOREACH(pNode, *ppScanCols) {
    if (QUERY_NODE_COLUMN != nodeType(pNode)) continue;
    if (((SColumnNode*)pNode)->isAlignOut) {
      ERASE_NODE(*ppScanCols);
    }
  }
}

// Append the TIME_ALIGN output columns to the scan's output targets.  They are regular
// columns (colType COLUMN, hasRef false) named by the column definition.
static int32_t appendTimeAlignTargets(SVirtualTableNode* pTable, SNodeList** ppTargets) {
  if (pTable->pAlignCols == NULL || pTable->pMeta == NULL) return TSDB_CODE_SUCCESS;
  if (*ppTargets == NULL) {
    int32_t code = nodesMakeList(ppTargets);
    if (code != TSDB_CODE_SUCCESS) return code;
  }
  const STableMeta* pMeta = pTable->pMeta;
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pTable->pAlignCols); ++i) {
    const SAlignOutCol* pOut = taosArrayGet(pTable->pAlignCols, i);
    const SSchema*      pSrc = NULL;
    for (int32_t j = 1; j < pMeta->tableInfo.numOfColumns; ++j) {
      if (pMeta->schema[j].colId == pOut->srcColId) {
        pSrc = &pMeta->schema[j];
        break;
      }
    }
    if (pSrc == NULL) return TSDB_CODE_PAR_INVALID_COLUMN;
    SNode* pCol = createVtbAlignOutCol(pTable, pSrc, pOut);
    if (pCol == NULL) return terrno;
    int32_t code = nodesListStrictAppend(*ppTargets, pCol);
    if (code != TSDB_CODE_SUCCESS) { nodesDestroyNode(pCol); return code; }
  }
  return TSDB_CODE_SUCCESS;
}

static SNode* createRealTableDataCol(SRealTableNode* pTable, const SSchema* pSchema) {
  SColumnNode* pCol = NULL;
  terrno = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  if (NULL == pCol) return NULL;
  pCol->node.resType.type = pSchema->type;
  pCol->node.resType.bytes = pSchema->bytes;
  if (IS_DECIMAL_TYPE(pSchema->type) && hasDecimalBytesTypeInfo(pSchema->bytes)) {
    extractDecimalTypeInfoFromBytes(&pCol->node.resType.bytes, &pCol->node.resType.precision,
                                    &pCol->node.resType.scale);
  }
  if (pTable->pMeta->schemaExt && IS_DECIMAL_TYPE(pSchema->type)) {
    int32_t colIdx = (int32_t)(pSchema - pTable->pMeta->schema);
    if (colIdx >= 0 && colIdx < pTable->pMeta->tableInfo.numOfColumns) {
      fillTypeFromTypeMod(&pCol->node.resType, pTable->pMeta->schemaExt[colIdx].typeMod);
    }
  }
  if (TSDB_DATA_TYPE_TIMESTAMP == pSchema->type) {
    pCol->node.resType.precision = pTable->pMeta->tableInfo.precision;
  }
  pCol->tableId = pTable->pMeta->uid;
  pCol->tableType = pTable->pMeta->tableType;
  pCol->colId = pSchema->colId;
  pCol->colType = COLUMN_TYPE_COLUMN;
  pCol->isPk = pSchema->flags & COL_IS_KEY;
  pCol->tableHasPk = hasPkInTable(pTable->pMeta);
  pCol->numOfPKs = pTable->pMeta->tableInfo.numOfPKs;
  tstrncpy(pCol->tableAlias, pTable->table.tableAlias, TSDB_TABLE_NAME_LEN);
  tstrncpy(pCol->tableName, pTable->table.tableName, TSDB_TABLE_NAME_LEN);
  tstrncpy(pCol->colName, pSchema->name, TSDB_COL_NAME_LEN);
  tstrncpy(pCol->node.aliasName, pSchema->name, TSDB_COL_NAME_LEN);
  tstrncpy(pCol->node.userAlias, pSchema->name, TSDB_COL_NAME_LEN);
  return (SNode*)pCol;
}

// Keep collected columns in place, then append the remaining timestamp contributors in schema order.
static int32_t appendTimeAlignRawScanCols(SRealTableNode* pTable, SNodeList* pScanCols) {
  uint8_t seen[BIT1_SIZE(UINT16_MAX + 1)] = {0};
  SNode*  pNode = NULL;
  FOREACH(pNode, pScanCols) {
    if (nodeType(pNode) == QUERY_NODE_COLUMN) {
      uint16_t id = (uint16_t)((SColumnNode*)pNode)->colId;
      SET_BIT1(seen, id, 1);
    }
  }
  for (int32_t i = 1; i < pTable->pMeta->tableInfo.numOfColumns; ++i) {
    const SSchema* pSchema = &pTable->pMeta->schema[i];
    uint16_t       id = (uint16_t)pSchema->colId;
    if (GET_BIT1(seen, id)) continue;
    bool referenced = false;
    for (int32_t j = 0; j < taosArrayGetSize(pTable->pAlignCols); ++j) {
      const SAlignOutCol* pOut = taosArrayGet(pTable->pAlignCols, j);
      if (pOut->srcColId == pSchema->colId) {
        referenced = true;
        break;
      }
    }
    if (!referenced) continue;
    SNode* pCol = createRealTableDataCol(pTable, pSchema);
    if (pCol == NULL) return terrno;
    TAOS_CHECK_RETURN(nodesListStrictAppend(pScanCols, pCol));
    SET_BIT1(seen, id, 1);
  }
  return TSDB_CODE_SUCCESS;
}

static SNode* createRealAlignOutCol(SRealTableNode* pTable, const SSchema* pSchema, const SAlignOutCol* pOut) {
  SNode*      pNode = createRealTableDataCol(pTable, pSchema);
  if (NULL == pNode) return NULL;
  SColumnNode* pCol = (SColumnNode*)pNode;
  pCol->colType = COLUMN_TYPE_COLUMN;
  pCol->isAlignOut = true;
  pCol->alignMethod = pOut->method;
  pCol->alignHasSpan = pOut->hasSpan;
  pCol->alignSpanValue = pOut->spanValue;
  pCol->alignSpanUnit = pOut->spanUnit;
  pCol->hasRef = false;
  pCol->refDbName[0] = '\0';
  pCol->refTableName[0] = '\0';
  pCol->refColName[0] = '\0';
  tstrncpy(pCol->colName, pOut->outName, TSDB_COL_NAME_LEN);
  tstrncpy(pCol->node.aliasName, pOut->outName, TSDB_COL_NAME_LEN);
  tstrncpy(pCol->node.userAlias, pOut->outName, TSDB_COL_NAME_LEN);
  return pNode;
}

static const SSchema* findRealAlignSrcSchema(const STableMeta* pMeta, col_id_t colId) {
  for (int32_t i = 0; i < pMeta->tableInfo.numOfColumns; ++i) {
    if (pMeta->schema[i].colId == colId) return &pMeta->schema[i];
  }
  return NULL;
}

// The scan reads only real table columns.  Align outputs are recorded in
// pAlignCols and appended to the scan's output targets later.
static int32_t prepareRealTimeAlignScanCols(SRealTableNode* pTable, bool prune,
                                            SNodeList** ppScanCols, SNodeList** ppAlignCols) {
  if (!pTable->pAlignCols || !pTable->pMeta) return TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < taosArrayGetSize(pTable->pAlignCols); ++i) {
    const SAlignOutCol* out = taosArrayGet(pTable->pAlignCols, i);
    if (prune && !referencesAlignOutput(*ppScanCols, out->outName)) continue;
    if (timeAlignOutNameExists(*ppAlignCols, out->outName)) continue;
    const SSchema* src = findRealAlignSrcSchema(pTable->pMeta, out->srcColId);
    if (!src) return TSDB_CODE_PAR_INVALID_COLUMN;
    SNode* col = createRealAlignOutCol(pTable, src, out);
    if (!col) return terrno;
    TAOS_CHECK_RETURN(nodesListMakeStrictAppend(ppAlignCols, col));
  }

  filterTimeAlignNodes(*ppScanCols);
  SNode* node = NULL;
  FOREACH(node, *ppAlignCols) {
    col_id_t id = ((SColumnNode*)node)->colId;
    if (timeAlignScanColExists(*ppScanCols, id)) continue;
    const SSchema* src = findRealAlignSrcSchema(pTable->pMeta, id);
    SNode* col = createRealTableDataCol(pTable, src);
    if (!col) return terrno;
    TAOS_CHECK_RETURN(nodesListMakeStrictAppend(ppScanCols, col));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t appendRealTimeAlignTargets(SNodeList* cols, SNodeList** targets) {
  SNode* node = NULL;
  FOREACH(node, cols) {
    SNode* copy = NULL;
    TAOS_CHECK_RETURN(nodesCloneNode(node, &copy));
    TAOS_CHECK_RETURN(nodesListMakeStrictAppend(targets, copy));
  }
  return TSDB_CODE_SUCCESS;
}

// Record the output slot of every align column and break the slot-key collision
// between an align output and its same-named source column (see
// finalizeTimeAlignOutSlots for the virtual-table variant).
static int32_t finalizeRealTimeAlignOutSlots(SNodeList* pAlignCols, SNodeList* pScanCols, SNodeList* pTargets) {
  if (pAlignCols == NULL || pTargets == NULL) return TSDB_CODE_SUCCESS;
  int32_t numTargets = LIST_LENGTH(pTargets);
  SNode*  pNode = NULL;
  FOREACH(pNode, pAlignCols) {
    SColumnNode* pAlignCol = (SColumnNode*)pNode;
    int32_t      slot = -1;
    // The query's original target list may already contain the align outputs,
    // so the appendRealTimeAlignTargets copies are not necessarily last.  Pick
    // the align target explicitly: choosing a same-named source target would
    // make the executor fill the source slot and leave the output column empty.
    for (int32_t j = numTargets - 1; j >= 0; --j) {
      SNode* pT = nodesListGetNode(pTargets, j);
      SNode* pE = (QUERY_NODE_TARGET == nodeType(pT)) ? ((STargetNode*)pT)->pExpr : pT;
      if (QUERY_NODE_COLUMN != nodeType(pE)) continue;
      SColumnNode* pC = (SColumnNode*)pE;
      if (pC->isAlignOut && pC->colId == pAlignCol->colId &&
          0 == strcasecmp(pC->colName, pAlignCol->colName)) {
        slot = j;
        break;
      }
    }
    if (slot < 0) {
      // Older plans may not carry the isAlignOut marker on the target copy;
      // fall back to the last same-named column.
      for (int32_t j = numTargets - 1; j >= 0; --j) {
        SNode* pT = nodesListGetNode(pTargets, j);
        SNode* pE = (QUERY_NODE_TARGET == nodeType(pT)) ? ((STargetNode*)pT)->pExpr : pT;
        if (QUERY_NODE_COLUMN != nodeType(pE)) continue;
        SColumnNode* pC = (SColumnNode*)pE;
        if (pC->colId == pAlignCol->colId && 0 == strcasecmp(pC->colName, pAlignCol->colName)) {
          slot = j;
          break;
        }
      }
    }
    if (slot < 0) return TSDB_CODE_PLAN_INTERNAL_ERROR;
    pAlignCol->slotId = slot;

    for (int32_t j = 0; j < slot; ++j) {
      SNode* pT = nodesListGetNode(pTargets, j);
      SNode* pE = (QUERY_NODE_TARGET == nodeType(pT)) ? ((STargetNode*)pT)->pExpr : pT;
      if (QUERY_NODE_COLUMN != nodeType(pE)) continue;
      SColumnNode* pC = (SColumnNode*)pE;
      if (pC->colId == pAlignCol->colId && 0 == strcasecmp(pC->colName, pAlignCol->colName)) {
        pC->tableAlias[0] = '\x01';
        pC->tableAlias[1] = '\0';
      }
    }

    // The physical scan columns are cloned from pScanCols, separately from the
    // target list rewritten above.  Mark the same-named source scan column too:
    // otherwise its slot key still collides with the align output and the
    // executor resolves the source slot to the output slot (leaving the real
    // output column empty).
    if (pScanCols != NULL) {
      SNode* pScanNode = NULL;
      FOREACH(pScanNode, pScanCols) {
        SNode* pE = (QUERY_NODE_TARGET == nodeType(pScanNode)) ? ((STargetNode*)pScanNode)->pExpr : pScanNode;
        if (QUERY_NODE_COLUMN != nodeType(pE)) continue;
        SColumnNode* pC = (SColumnNode*)pE;
        if (!pC->isAlignOut && pC->colId == pAlignCol->colId &&
            0 == strcasecmp(pC->colName, pAlignCol->colName)) {
          pC->tableAlias[0] = '\x01';
          pC->tableAlias[1] = '\0';
        }
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

static SNode* unwrapAlignTargetExpr(SNode* pNode);

static bool alignScanColExists(SNodeList* pCols, col_id_t colId) {
  if (pCols == NULL) return false;
  SNode* pNode = NULL;
  FOREACH(pNode, pCols) {
    SNode* pExpr = unwrapAlignTargetExpr(pNode);
    if (pExpr != NULL && QUERY_NODE_COLUMN == nodeType(pExpr) && ((SColumnNode*)pExpr)->colId == colId) {
      return true;
    }
  }
  return false;
}

// Ensure the external scan reads the primary timestamp and every align source
// column.  The scan's normal column collection only walks the outer SELECT,
// which references the align outputs, not their sources.  Row-order input
// (external table without a remote primary key) has no forced timestamp.
static int32_t appendExternalTimeAlignSourceCols(SRealTableNode* pTable, SScanLogicNode* pScan, bool rowOrder) {
  const STableMeta* pMeta = pTable->pMeta;
  if (!rowOrder) {
    SNode* pPrimTsCol = NULL;
    for (int32_t i = 0; i < pMeta->tableInfo.numOfColumns; ++i) {
      if (pMeta->schema[i].colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
        pPrimTsCol = createRealTableDataCol(pTable, &pMeta->schema[i]);
        break;
      }
    }
    if (pPrimTsCol == NULL) {
      return TSDB_CODE_PAR_INVALID_COLUMNS_NUM;
    }
    if (!alignScanColExists(pScan->pScanCols, PRIMARYKEY_TIMESTAMP_COL_ID)) {
      if (nodesListStrictAppend(pScan->pScanCols, pPrimTsCol) != TSDB_CODE_SUCCESS) {
        nodesDestroyNode(pPrimTsCol);
        return terrno;
      }
    } else {
      nodesDestroyNode(pPrimTsCol);
    }
  }

  for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pTable->pAlignCols); ++i) {
    const SAlignOutCol* pOut = taosArrayGet(pTable->pAlignCols, i);
    const SSchema*      pSrc = findRealAlignSrcSchema(pMeta, pOut->srcColId);
    if (pSrc == NULL) {
      return TSDB_CODE_PAR_INVALID_COLUMN;
    }
    if (alignScanColExists(pScan->pScanCols, pOut->srcColId)) continue;
    SNode* pCol = createRealTableDataCol(pTable, pSrc);
    if (pCol == NULL) {
      return terrno;
    }
    if (nodesListStrictAppend(pScan->pScanCols, pCol) != TSDB_CODE_SUCCESS) {
      nodesDestroyNode(pCol);
      return terrno;
    }
  }

  // Rebuild the scan output targets from the widened column list so the new
  // columns have slots the align Projection can reference.
  SNodeList* pTargets = NULL;
  int32_t    code = createColumnByRewriteExprs(pScan->pScanCols, &pTargets);
  if (TSDB_CODE_SUCCESS != code) return code;
  if (pScan->pScanPseudoCols != NULL) {
    code = createColumnByRewriteExprs(pScan->pScanPseudoCols, &pTargets);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyList(pTargets);
      return code;
    }
  }
  nodesDestroyList(pScan->node.pTargets);
  pScan->node.pTargets = pTargets;
  return TSDB_CODE_SUCCESS;
}

static SNode* unwrapAlignTargetExpr(SNode* pNode) {
  if (pNode != NULL && QUERY_NODE_TARGET == nodeType(pNode)) {
    return ((STargetNode*)pNode)->pExpr;
  }
  return pNode;
}

static SNode* findAlignInputTarget(SNodeList* pTargets, const char* name) {
  if (pTargets == NULL || name == NULL) return NULL;
  SNode* pNode = NULL;
  FOREACH(pNode, pTargets) {
    SNode* pExpr = unwrapAlignTargetExpr(pNode);
    if (QUERY_NODE_COLUMN != nodeType(pExpr)) continue;
    if (0 == strcasecmp(((SColumnNode*)pExpr)->colName, name)) return pExpr;
  }
  return NULL;
}

static SNode* findAlignInputPrimTs(SNodeList* pTargets) {
  if (pTargets == NULL) return NULL;
  SNode*  pNode = NULL;
  SNode*  pFirstTs = NULL;
  FOREACH(pNode, pTargets) {
    SNode* pExpr = unwrapAlignTargetExpr(pNode);
    if (pExpr == NULL || QUERY_NODE_VALUE == nodeType(pExpr)) continue;
    if (QUERY_NODE_COLUMN == nodeType(pExpr) && ((SColumnNode*)pExpr)->colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
      return pExpr;
    }
    if (pFirstTs == NULL && TSDB_DATA_TYPE_TIMESTAMP == ((SExprNode*)pExpr)->resType.type) {
      pFirstTs = pExpr;
    }
  }
  return pFirstTs;
}

// Views have no primary timestamp: the time axis of a time-range parameter is
// the first TIMESTAMP data column in view output order (FS 4.6).  Tag columns
// and constant projections are not data columns.
static SNode* findAlignInputFirstTs(SNodeList* pTargets) {
  SNode* pNode = NULL;
  FOREACH(pNode, pTargets) {
    SNode* pExpr = unwrapAlignTargetExpr(pNode);
    if (pExpr == NULL || QUERY_NODE_COLUMN != nodeType(pExpr)) continue;
    if (((SColumnNode*)pExpr)->colType == COLUMN_TYPE_TAG) continue;
    if (TSDB_DATA_TYPE_TIMESTAMP == ((SExprNode*)pExpr)->resType.type) return pExpr;
  }
  return NULL;
}

static SNode* makeAlignTinyIntValue(int8_t value) {
  SValueNode* pVal = NULL;
  if (TSDB_CODE_SUCCESS != nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pVal)) {
    return NULL;
  }
  pVal->node.resType = (SDataType){.type = TSDB_DATA_TYPE_TINYINT,
                                   .bytes = tDataTypes[TSDB_DATA_TYPE_TINYINT].bytes};
  if (TSDB_CODE_SUCCESS != nodesSetValueNodeValue(pVal, &value)) {
    nodesDestroyNode((SNode*)pVal);
    return NULL;
  }
  pVal->translate = true;
  pVal->isNull = false;
  return (SNode*)pVal;
}

// Append the optional time-range arguments of one align column:
//   fill_forward(src, ts, spanValue, spanUnit, tzName, mono)
// spanUnit and the monotonic flag are TINYINT values; tzName is the session
// timezone name (only used by calendar units n/y); mono tells fill_next that
// the input timestamps are non-decreasing, enabling early range resolution.
// LINEAR always carries the six-argument form: spanUnit 0 means no duration
// limit, while the timestamp argument is still needed as the interpolation axis.
static int32_t appendAlignSpanParams(SFunctionNode* pFunc, SNode* pTimeAxis, const SAlignOutCol* pOut,
                                     const char* tzName, bool mono) {
  if (pOut == NULL) return TSDB_CODE_SUCCESS;
  bool linear = pOut->method == ALIGN_METHOD_LINEAR;
  if (!pOut->hasSpan && !linear) return TSDB_CODE_SUCCESS;
  if (pTimeAxis == NULL) return TSDB_CODE_PAR_INVALID_COLUMNS_NUM;

  SNode*  pNode = NULL;
  int32_t code = nodesCloneNode(pTimeAxis, &pNode);
  if (TSDB_CODE_SUCCESS != code) return code;
  code = nodesListMakeStrictAppend(&pFunc->pParameterList, pNode);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(pNode);
    return code;
  }

  bool    hasSpan = pOut->hasSpan;
  code = nodesMakeValueNodeFromInt64(hasSpan ? pOut->spanValue : 0, &pNode);
  if (TSDB_CODE_SUCCESS != code) return code;
  code = nodesListMakeStrictAppend(&pFunc->pParameterList, pNode);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(pNode);
    return code;
  }

  pNode = makeAlignTinyIntValue(hasSpan ? (int8_t)pOut->spanUnit : 0);
  if (pNode == NULL) return terrno;
  code = nodesListMakeStrictAppend(&pFunc->pParameterList, pNode);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(pNode);
    return code;
  }

  char tzBuf[TD_TIMEZONE_LEN] = {0};
  if (tzName != NULL) {
    tstrncpy(tzBuf, tzName, sizeof(tzBuf));
  }
  SValueNode* pTz = NULL;
  code = nodesMakeValueNodeFromString(tzBuf, &pTz);
  if (TSDB_CODE_SUCCESS != code) return code;
  code = nodesListMakeStrictAppend(&pFunc->pParameterList, (SNode*)pTz);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pTz);
    return code;
  }

  pNode = makeAlignTinyIntValue(mono ? 1 : 0);
  if (pNode == NULL) return terrno;
  code = nodesListMakeStrictAppend(&pFunc->pParameterList, pNode);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(pNode);
    return code;
  }
  return TSDB_CODE_SUCCESS;
}

// Build the TIME_ALIGN Projection used for view and external-table inputs.
// Projections: every input column passthrough + one fill_forward/fill_next
// expression per align output.  External tables with a remote primary key
// additionally emit the primary timestamp first (FS table semantics).  Views,
// and external tables without a remote primary key, follow output row order
// and have no primary timestamp column.  The executor recognizes
// timeAlignProject and runs the shared align stage over these expressions.
static int32_t createTimeAlignProjectLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SLogicNode* pInput,
                                               const SArray* pAlignCols, const char* stmtName, bool viewInput,
                                               SLogicNode** ppProject) {
  *ppProject = NULL;
  int32_t            code = TSDB_CODE_SUCCESS;
  SProjectLogicNode* pProject = NULL;
  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_PROJECT, (SNode**)&pProject));
  PLAN_ERR_JRET(nodesMakeList(&pProject->pProjections));
  PLAN_ERR_JRET(nodesListMakeStrictAppend(&pProject->node.pChildren, (SNode*)pInput));
  pInput->pParent = (SLogicNode*)pProject;

  pProject->ignoreGroupId = true;
  pProject->node.groupAction = GROUP_ACTION_CLEAR;
  pProject->node.requireDataOrder = DATA_ORDER_LEVEL_NONE;
  pProject->node.resultDataOrder = DATA_ORDER_LEVEL_NONE;
  pProject->node.precision = pSelect->precision;
  pProject->timeAlignProject = true;
  pProject->timeAlignOutputOrder = viewInput;
  tstrncpy(pProject->stmtName, stmtName, TSDB_TABLE_NAME_LEN);

  SNode* pPrimTs = NULL;
  if (!viewInput) {
    pPrimTs = findAlignInputPrimTs(pInput->pTargets);
    if (pPrimTs == NULL) {
      return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_COLUMNS_NUM,
                                     "TIME_ALIGN: input has no TIMESTAMP column");
    }

    // Primary timestamp first.
    SNode* pTsClone = NULL;
    PLAN_ERR_JRET(nodesCloneNode(pPrimTs, &pTsClone));
    ((SExprNode*)pTsClone)->aliasName[0] = '\0';
    tstrncpy(((SExprNode*)pTsClone)->aliasName, ((SColumnNode*)pPrimTs)->colName, TSDB_COL_NAME_LEN);
    tstrncpy(((SExprNode*)pTsClone)->userAlias, ((SColumnNode*)pPrimTs)->colName, TSDB_COL_NAME_LEN);
    PLAN_ERR_JRET(nodesListStrictAppend(pProject->pProjections, pTsClone));
  }

  // The optional time-range parameter needs a time axis for table input.
  // View input interpolates by output row order, so the range is ignored.
  bool   needTimeAxis = false;
  SNode* pTimeAxis = pPrimTs;
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize((SArray*)pAlignCols); ++i) {
    const SAlignOutCol* pOut = taosArrayGet((SArray*)pAlignCols, i);
    if (!viewInput && (pOut->hasSpan || pOut->method == ALIGN_METHOD_LINEAR)) {
      needTimeAxis = true;
      break;
    }
  }
  if (needTimeAxis && pTimeAxis == NULL) {
    pTimeAxis = findAlignInputFirstTs(pInput->pTargets);
  }
  if (needTimeAxis && pTimeAxis == NULL) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_COLUMNS_NUM,
                                   "TIME_ALIGN: input has no TIMESTAMP column for the time range");
  }

  // Input columns as passthrough (the align source values).  When the align
  // output reuses the source name (default empty suffix, output_raw FALSE),
  // the passthrough is internal only and gets a private alias; a Sort/Project
  // above would otherwise bind to the raw passthrough instead of the filled
  // column.  With output_raw TRUE the name is user-visible and the parser
  // already guarantees it does not collide, so keep it.
  SNode* pNode = NULL;
  FOREACH(pNode, pInput->pTargets) {
    SNode* pExpr = unwrapAlignTargetExpr(pNode);
    if (pExpr == NULL || pExpr == pPrimTs) continue;
    if (QUERY_NODE_COLUMN != nodeType(pExpr)) continue;
    SNode* pClone = NULL;
    PLAN_ERR_JRET(nodesCloneNode(pExpr, &pClone));
    const char* srcName = ((SColumnNode*)pExpr)->colName;
    bool        collides = false;
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize((SArray*)pAlignCols); ++i) {
      const SAlignOutCol* pOut = taosArrayGet((SArray*)pAlignCols, i);
      if (0 == strcasecmp(pOut->outName, srcName)) {
        collides = true;
        break;
      }
    }
    char outAlias[TSDB_COL_NAME_LEN];
    if (collides) {
      snprintf(outAlias, sizeof(outAlias), "\x01%s", srcName);
    } else {
      tstrncpy(outAlias, srcName, sizeof(outAlias));
    }
    ((SExprNode*)pClone)->aliasName[0] = '\0';
    tstrncpy(((SExprNode*)pClone)->aliasName, outAlias, TSDB_COL_NAME_LEN);
    tstrncpy(((SExprNode*)pClone)->userAlias, outAlias, TSDB_COL_NAME_LEN);
    PLAN_ERR_JRET(nodesListStrictAppend(pProject->pProjections, pClone));
  }

  // Aligned outputs.
  for (int32_t i = 0; i < (int32_t)taosArrayGetSize((SArray*)pAlignCols); ++i) {
    const SAlignOutCol* pOut = taosArrayGet((SArray*)pAlignCols, i);
    SNode*              pSrc = findAlignInputTarget(pInput->pTargets, pOut->srcName);
    if (pSrc == NULL) {
      return TSDB_CODE_PAR_INVALID_COLUMN;
    }

    SNode* pParamNode = NULL;
    PLAN_ERR_JRET(nodesCloneNode(pSrc, &pParamNode));
    SColumnNode* pParam = (SColumnNode*)pParamNode;

    SFunctionNode* pFunc = NULL;
    PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&pFunc));
    const char* pFuncName = "fill_forward";
    if (pOut->method == ALIGN_METHOD_NEXT) {
      pFuncName = "fill_next";
    } else if (pOut->method == ALIGN_METHOD_LINEAR) {
      pFuncName = "fill_linear";
    }
    tstrncpy(pFunc->functionName, pFuncName, TSDB_FUNC_NAME_LEN);
    PLAN_ERR_JRET(nodesListMakeStrictAppend(&pFunc->pParameterList, (SNode*)pParam));
    PLAN_ERR_JRET(appendAlignSpanParams(pFunc, pTimeAxis, viewInput ? NULL : pOut, pCxt->pPlanCxt->timezoneName,
                                        false));
    pFunc->node.resType = ((SColumnNode*)pSrc)->node.resType;
    tstrncpy(pFunc->node.aliasName, pOut->outName, TSDB_COL_NAME_LEN);
    tstrncpy(pFunc->node.userAlias, pOut->outName, TSDB_COL_NAME_LEN);
    PLAN_ERR_JRET(fmGetFuncInfo(pFunc, NULL, 0));
    PLAN_ERR_JRET(nodesListStrictAppend(pProject->pProjections, (SNode*)pFunc));
  }

  PLAN_ERR_JRET(createColumnByProjections(pCxt, stmtName, pProject->pProjections, &pProject->node.pTargets));

  *ppProject = (SLogicNode*)pProject;
  return TSDB_CODE_SUCCESS;

_return:
  nodesDestroyNode((SNode*)pProject);
  return code;
}

static int32_t addVtbPrimaryTsCol(SLogicPlanContext* pCxt, SVirtualTableNode* pTable, SNodeList** pCols) {
  if (NULL == pTable->pMeta) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_TABLE_TYPE,
                                   "virtual table %s.%s has no metadata", pTable->table.dbName,
                                   pTable->table.tableName);
  }
  if (pTable->pMeta->tableInfo.numOfColumns < 1) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_COLUMNS_NUM,
                                   "virtual table %s.%s has no primary timestamp column", pTable->table.dbName,
                                   pTable->table.tableName);
  }
  bool     found = false;
  SNode*   pCol = NULL;
  SSchema* pSchema = &pTable->pMeta->schema[0];
  FOREACH(pCol, *pCols) {
    if (pSchema->colId == ((SColumnNode*)pCol)->colId) {
      found = true;
      break;
    }
  }

  if (!found) {
    return nodesListMakeStrictAppend(pCols, createVtbFirstCol(pTable, pSchema));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t addInsColumnScanCol(SLogicPlanContext* pCxt, SRealTableNode* pTable, SNodeList** pCols) {
  if (NULL == pTable->pMeta) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_TABLE_TYPE,
                                   "ins_columns table %s.%s has no metadata", pTable->table.dbName,
                                   pTable->table.tableName);
  }
  if (pTable->pMeta->tableInfo.numOfColumns < 10) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_COLUMNS_NUM,
                                   "ins_columns table %s.%s requires at least 10 metadata columns, got %d",
                                   pTable->table.dbName, pTable->table.tableName, pTable->pMeta->tableInfo.numOfColumns);
  }
  // Older metadata ends at col_type. Include source_type when available.
  for (int32_t i = 1; i < pTable->pMeta->tableInfo.numOfColumns; i++) {
    PLAN_ERR_RET(nodesListMakeStrictAppend(pCols, createInsColsScanCol(pTable, &pTable->pMeta->schema[i])));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t addPrimaryTsCol(SRealTableNode* pTable, SNodeList** pCols) {
  bool   found = false;
  SNode* pCol = NULL;
  FOREACH(pCol, *pCols) {
    if (PRIMARYKEY_TIMESTAMP_COL_ID == ((SColumnNode*)pCol)->colId) {
      found = true;
      break;
    }
  }

  if (!found) {
    return nodesListMakeStrictAppend(pCols, createFirstCol(pTable, pTable->pMeta->schema));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t addSystableFirstCol(SLogicPlanContext* pCxt, SRealTableNode* pTable, SNodeList** pCols) {
  if (pTable == NULL) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_TABLE_TYPE,
                                   "system table is missing");
  }
  if (pTable->pMeta == NULL || pTable->pMeta->tableInfo.numOfColumns == 0 || pTable->pMeta->schema == NULL) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_TABLE_TYPE,
                                   "system table %s.%s has no column metadata", pTable->table.dbName,
                                   pTable->table.tableName);
  }
  if (pTable->pMeta->tableType != TSDB_SYSTEM_TABLE) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_TABLE_TYPE,
                                   "table %s.%s is not a system table", pTable->table.dbName,
                                   pTable->table.tableName);
  }
  if (LIST_LENGTH(*pCols) > 0) {
    return TSDB_CODE_SUCCESS;
  }
  return nodesListMakeStrictAppend(pCols, createFirstCol(pTable, pTable->pMeta->schema));
}

static int32_t addPrimaryKeyCol(SLogicPlanContext* pCxt, SRealTableNode* pTable, SNodeList** pCols) {
  if (NULL == pTable->pMeta) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_TABLE_TYPE,
                                   "table %s.%s has no metadata", pTable->table.dbName, pTable->table.tableName);
  }
  if (pTable->pMeta->tableInfo.numOfColumns <= PRIMARY_COLUMN_SLOT) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_COLUMNS_NUM,
                                   "table %s.%s has no primary key schema at slot %d", pTable->table.dbName,
                                   pTable->table.tableName, PRIMARY_COLUMN_SLOT);
  }
  bool     found = false;
  SNode*   pCol = NULL;
  SSchema* pSchema = &pTable->pMeta->schema[PRIMARY_COLUMN_SLOT];
  FOREACH(pCol, *pCols) {
    if (pSchema->colId == ((SColumnNode*)pCol)->colId) {
      found = true;
      break;
    }
  }

  if (!found) {
    return nodesListMakeStrictAppend(pCols, createFirstCol(pTable, pSchema));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t addDefaultScanCol(SLogicPlanContext* pCxt, SRealTableNode* pTable, SNodeList** pCols) {
  if (pTable == NULL) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_TABLE_TYPE,
                                   "scan requires a real table node");
  }
  if (pTable->pMeta == NULL) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_TABLE_TYPE,
                                   "table %s.%s has no metadata", pTable->table.dbName, pTable->table.tableName);
  }
  if (TSDB_SYSTEM_TABLE == pTable->pMeta->tableType) {
    return addSystableFirstCol(pCxt, pTable, pCols);
  }
  if (pTable->pMeta->schema == NULL || pTable->pMeta->tableInfo.numOfColumns <= 0) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_TABLE_TYPE,
                                   "table %s.%s has no column metadata", pTable->table.dbName,
                                   pTable->table.tableName);
  }
  int32_t code = addPrimaryTsCol(pTable, pCols);
  if (code == TSDB_CODE_SUCCESS && hasPkInTable(pTable->pMeta)) {
    code = addPrimaryKeyCol(pCxt, pTable, pCols);
  }
  return code;
}

static int32_t makeScanLogicNode(SLogicPlanContext* pCxt, SRealTableNode* pRealTable, bool hasRepeatScanFuncs,
                                 SLogicNode** pLogicNode) {
  if (NULL == pRealTable || nodeType(pRealTable) != QUERY_NODE_REAL_TABLE) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_TABLE_TYPE,
                                   "scan requires a real table node");
  }
  if (NULL == pRealTable->pMeta) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_TABLE_TYPE,
                                   "table %s.%s has no metadata", pRealTable->table.dbName,
                                   pRealTable->table.tableName);
  }
  if (pRealTable->pMeta->tableInfo.numOfColumns < 1) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_COLUMNS_NUM,
                                   "table %s.%s has no scan columns", pRealTable->table.dbName,
                                   pRealTable->table.tableName);
  }
  SScanLogicNode* pScan = NULL;
  int32_t         code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SCAN, (SNode**)&pScan);
  if (NULL == pScan) {
    return code;
  }

  TSWAP(pScan->pVgroupList, pRealTable->pVgroupList);
  TSWAP(pScan->pTsmas, pRealTable->pTsmas);
  TSWAP(pScan->pTsmaTargetTbVgInfo, pRealTable->tsmaTargetTbVgInfo);
  TSWAP(pScan->pTsmaTargetTbInfo, pRealTable->tsmaTargetTbInfo);
  pScan->tableId = pRealTable->pMeta->uid;
  pScan->stableId = pRealTable->pMeta->suid;
  pScan->tableType = pRealTable->pMeta->tableType;
  pScan->tableHasPk = hasPkInTable(pRealTable->pMeta);
  pScan->scanSeq[0] = hasRepeatScanFuncs ? 2 : 1;
  pScan->scanSeq[1] = 0;
  TAOS_SET_OBJ_ALIGNED(&pScan->scanRange, TSWINDOW_INITIALIZER);
  pScan->tableName.type = TSDB_TABLE_NAME_T;
  pScan->tableName.acctId = pCxt->pPlanCxt->acctId;
  tstrncpy(pScan->tableName.dbname, pRealTable->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pScan->tableName.tname, pRealTable->table.tableName, TSDB_TABLE_NAME_LEN);
  pScan->showRewrite = pCxt->pPlanCxt->showRewrite;
  pScan->xnodeDsnOutputMode = pCxt->pPlanCxt->xnodeDsnOutputMode;
  pScan->ratio = pRealTable->ratio;
  pScan->dataRequired = FUNC_DATA_REQUIRED_DATA_LOAD;
  pScan->cacheLastMode = pRealTable->cacheLastMode;
  if (pRealTable->pMeta) {
    pScan->node.precision = pRealTable->pMeta->tableInfo.precision;
  }
  pScan->outputTsPrecision = UINT8_MAX;  // default: no cross-precision conversion at scan output

  *pLogicNode = (SLogicNode*)pScan;

  return TSDB_CODE_SUCCESS;
}

static bool needScanDefaultCol(EScanType scanType) {
  return scanType != SCAN_TYPE_TABLE_COUNT && scanType != SCAN_TYPE_SYSTEM_TABLE && scanType != SCAN_TYPE_TAG;
}

static bool streamSelectHasWindowFunc(SSelectStmt* pSelect);

static int32_t updateScanNoPseudoRefAfterGrp(SSelectStmt* pSelect, SScanLogicNode* pScan, SRealTableNode* pRealTable) {
  if (NULL == pScan->pScanPseudoCols || pScan->pScanPseudoCols->length <= 0) {
    return TSDB_CODE_SUCCESS;
  }

  SNodeList* pList = NULL;
  int32_t code = 0;
  if (NULL == pSelect->pPartitionByList || pSelect->pPartitionByList->length <= 0) {
    if (NULL == pSelect->pGroupByList || pSelect->pGroupByList->length <= 0) {
      return TSDB_CODE_SUCCESS;
    }

    code = nodesCollectColumns(pSelect, SQL_CLAUSE_GROUP_BY, pRealTable->table.tableAlias, COLLECT_COL_TYPE_TAG,
                               &pList);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesCollectFuncs(pSelect, SQL_CLAUSE_GROUP_BY, pRealTable->table.tableAlias, fmIsScanPseudoColumnFunc,
                               &pList);
    }
    if (TSDB_CODE_SUCCESS == code && (NULL == pList || pList->length <= 0)) {
      pScan->noPseudoRefAfterGrp = true;
    }    
    goto _return;    
  }

  // OVER also consumes outer partition tags after grouping; keep them in Scan.
  ESqlClause clause = streamSelectHasWindowFunc(pSelect) ? SQL_CLAUSE_WHERE : SQL_CLAUSE_PARTITION_BY;
  code = nodesCollectColumns(pSelect, clause, pRealTable->table.tableAlias, COLLECT_COL_TYPE_TAG, &pList);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCollectFuncs(pSelect, clause, pRealTable->table.tableAlias, fmIsScanPseudoColumnFunc, &pList);
  }
  
  if (TSDB_CODE_SUCCESS == code && (NULL == pList || pList->length <= 0)) {
    pScan->noPseudoRefAfterGrp = true;
  }    

_return:

  nodesDestroyList(pList);
  return code;
}

bool hasExternalWindowDerivedFromSubquery(SSelectStmt* pSelect);

static int32_t makeExtScanLogicNode(SLogicPlanContext* pCxt, SNode* pExtTableNode,
                                    const char* dbName, const char* tableName,
                                    SScanLogicNode** ppScan);
// PostgreSQL external tables must keep schemaName and srcSchema aligned so
// downstream planner/executor stages never render an unqualified remote table.
static int32_t fqEnsurePgExtSchemaNode(SExtTableNode* pExtNode) {
  if (NULL == pExtNode || EXT_SOURCE_POSTGRESQL != pExtNode->sourceType) {
    return TSDB_CODE_SUCCESS;
  }

  if ('\0' == pExtNode->schemaName[0] && '\0' != pExtNode->srcSchema[0]) {
    tstrncpy(pExtNode->schemaName, pExtNode->srcSchema, sizeof(pExtNode->schemaName));
  } else if ('\0' == pExtNode->srcSchema[0] && '\0' != pExtNode->schemaName[0]) {
    tstrncpy(pExtNode->srcSchema, pExtNode->schemaName, sizeof(pExtNode->srcSchema));
  }

  if ('\0' == pExtNode->schemaName[0] || '\0' == pExtNode->srcSchema[0]) {
    planError("FQ-createExtScan: PostgreSQL schema missing source=%s table=%s schemaName=%s srcSchema=%s",
              pExtNode->sourceName,
              pExtNode->table.tableName,
              '\0' != pExtNode->schemaName[0] ? pExtNode->schemaName : "(empty)",
              '\0' != pExtNode->srcSchema[0] ? pExtNode->srcSchema : "(empty)");
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t planCheckRequiredExtColumns(const SExtTableNode* pExtNode, const SNodeList* pScanCols) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t requiredCols = 0;
  int32_t requiredTags = 0;
  bool*   pSeenCols = NULL;

  if (NULL == pExtNode || NULL == pExtNode->pExtMeta || NULL == pExtNode->pExtMeta->pCols) {
    planError("FQ-createExtScan: missing raw metadata for required-column validation, extNode:%p", pExtNode);
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  if (pExtNode->pExtMeta->numOfCols < 0) {
    planError("FQ-createExtScan: invalid raw metadata column count, source=%s table=%s numOfCols=%d",
              pExtNode->sourceName, pExtNode->table.tableName, pExtNode->pExtMeta->numOfCols);
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  if (0 == pExtNode->pExtMeta->numOfCols || NULL == pScanCols) {
    return TSDB_CODE_SUCCESS;
  }

  pSeenCols = taosMemoryCalloc(pExtNode->pExtMeta->numOfCols, sizeof(bool));
  if (NULL == pSeenCols) {
    return terrno;
  }

  SNode* pNode = NULL;
  FOREACH(pNode, pScanCols) {
    if (QUERY_NODE_COLUMN != nodeType(pNode)) {
      continue;
    }

    const SColumnNode* pCol = (const SColumnNode*)pNode;
    if (COLUMN_TYPE_TBNAME == pCol->colType) {
      continue;
    }

    int32_t foundIdx = -1;
    for (int32_t i = 0; i < pExtNode->pExtMeta->numOfCols; ++i) {
      const SExtColumnDef* pDef = &pExtNode->pExtMeta->pCols[i];
      bool namesEqual = EXT_SOURCE_MYSQL == pExtNode->sourceType
                            ? 0 == strcasecmp(pCol->colName, pDef->colName)
                            : 0 == strcmp(pCol->colName, pDef->colName);
      if (namesEqual) {
        foundIdx = i;
        break;
      }
    }

    if (foundIdx < 0) {
      planError("FQ-createExtScan: scan column absent from raw metadata, source=%s table=%s column=%s",
                pExtNode->sourceName, pExtNode->table.tableName, pCol->colName);
      code = TSDB_CODE_PLAN_INTERNAL_ERROR;
      goto _return;
    }

    if (pSeenCols[foundIdx]) {
      continue;
    }
    pSeenCols[foundIdx] = true;

    if (pExtNode->pExtMeta->pCols[foundIdx].isTag) {
      ++requiredTags;
    } else {
      ++requiredCols;
    }
  }

  if (requiredCols > TSDB_MAX_COLUMNS_NON_VIRTUAL) {
    planError("FQ-createExtScan: required external data columns exceed limit, source=%s table=%s required=%d max=%d",
              pExtNode->sourceName, pExtNode->table.tableName, requiredCols, TSDB_MAX_COLUMNS_NON_VIRTUAL);
    code = TSDB_CODE_EXT_REQUIRED_COLUMNS_TOO_MANY;
    goto _return;
  }

  if (requiredTags > TSDB_MAX_TAGS) {
    planError("FQ-createExtScan: required external tags exceed limit, source=%s table=%s required=%d max=%d",
              pExtNode->sourceName, pExtNode->table.tableName, requiredTags, TSDB_MAX_TAGS);
    code = TSDB_CODE_EXT_REQUIRED_TAGS_TOO_MANY;
    goto _return;
  }

_return:
  taosMemoryFree(pSeenCols);
  return code;
}

static bool extScanRawColumnIsTag(const SExtTableNode* pExtNode, const SColumnNode* pCol) {
  if (NULL == pExtNode || NULL == pExtNode->pExtMeta || NULL == pExtNode->pExtMeta->pCols || NULL == pCol) {
    return false;
  }

  for (int32_t i = 0; i < pExtNode->pExtMeta->numOfCols; ++i) {
    const SExtColumnDef* pDef = &pExtNode->pExtMeta->pCols[i];
    bool namesEqual = EXT_SOURCE_MYSQL == pExtNode->sourceType
                          ? 0 == strcasecmp(pCol->colName, pDef->colName)
                          : 0 == strcmp(pCol->colName, pDef->colName);
    if (namesEqual) {
      return pDef->isTag;
    }
  }

  return false;
}

static int32_t classifyExtScanTagColumns(const SExtTableNode* pExtNode, SNodeList* pScanCols,
                                         SNodeList** ppScanPseudoCols) {
  if (NULL == pScanCols || NULL == ppScanPseudoCols) {
    return TSDB_CODE_SUCCESS;
  }

  SNode* pNode = NULL;
  WHERE_EACH(pNode, pScanCols) {
    if (QUERY_NODE_COLUMN != nodeType(pNode) || !extScanRawColumnIsTag(pExtNode, (SColumnNode*)pNode)) {
      WHERE_NEXT;
      continue;
    }

    SNode* pTag = NULL;
    int32_t code = nodesCloneNode(pNode, &pTag);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    ((SColumnNode*)pTag)->colType = COLUMN_TYPE_TAG;
    code = nodesListMakeStrictAppend(ppScanPseudoCols, pTag);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode(pTag);
      return code;
    }

    // External connectors return tags as regular result columns. Keep the
    // original scan column so a tag used only by a local window/filter still
    // reaches the federated scan; the pseudo clone preserves tag semantics
    // for _TAGS and projection analysis.
    WHERE_NEXT;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t createExtScanPseudoTargets(SNodeList* pScanPseudoCols, SNodeList** ppTargets) {
  SNode* pNode = NULL;
  FOREACH(pNode, pScanPseudoCols) {
    // Raw external tags remain in pScanCols because connectors return them as
    // regular result columns. Do not add their pseudo clone to pTargets again.
    if (QUERY_NODE_COLUMN == nodeType(pNode) &&
        ((SColumnNode*)pNode)->colType == COLUMN_TYPE_TAG) {
      continue;
    }

    int32_t code = createColumnByRewriteExpr(pNode, ppTargets);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  return TSDB_CODE_SUCCESS;
}
static int32_t addExtPrimaryTsCol(SScanLogicNode* pExtScan, SNodeList** pCols);
static int32_t retainTemporalScanCandidates(SSelectStmt* pSelect,
                                            SRealTableNode* pTable,
                                            bool tags,
                                            SNodeList** ppCols);

typedef struct SRangeOwner {
  const char* alias;
  bool        matches;
} SRangeOwner;

static EDealRes checkRangeOwner(SNode* node, void* context) {
  SRangeOwner* owner = context;
  if (nodeType(node) == QUERY_NODE_COLUMN &&
      strcmp(((SColumnNode*)node)->tableAlias, owner->alias) != 0) {
    owner->matches = false;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

// True when every column referenced by a stream-calc SELECT time range belongs
// to the table alias pAlias.  A range without column references (only window
// placeholders such as _twstart/_twend) also qualifies: it carries no table
// ownership and can be evaluated for any scan.
//
// For a temporal join such as
//   FROM local a LEFT WINDOW JOIN ext.src b ...
//   WHERE a.ts >= _twstart AND a.ts < _twend
// the range is owned by a; pushing it onto b's scan would clip b rows that
// still match within WINDOW_OFFSET, so b must stay unconstrained.
static bool timeRangeOwnedByAlias(SNode* pTimeRange, const char* pAlias) {
  if (NULL == pTimeRange || NULL == pAlias || '\0' == pAlias[0] ||
      QUERY_NODE_TIME_RANGE != nodeType(pTimeRange)) {
    return false;
  }

  // nodesWalkExpr does not descend into STimeRangeNode.
  STimeRangeNode* pRange = (STimeRangeNode*)pTimeRange;
  SRangeOwner owner = {.alias = pAlias, .matches = true};
  if (pRange->pStart) nodesWalkExpr(pRange->pStart, checkRangeOwner, &owner);
  if (owner.matches && pRange->pEnd) {
    nodesWalkExpr(pRange->pEnd, checkRangeOwner, &owner);
  }
  return owner.matches;
}


static bool extTbnameKeyBelongsToTable(const SNode* pKey,
                                      const SSelectStmt* pSelect,
                                      const SRealTableNode* pTable) {
  const char* pAlias = NULL;
  if (QUERY_NODE_FUNCTION == nodeType(pKey) &&
      FUNCTION_TYPE_TBNAME == ((const SFunctionNode*)pKey)->funcType) {
    const SFunctionNode* pFunc = (const SFunctionNode*)pKey;
    if (NULL != pFunc->pParameterList) {
      if (1 != LIST_LENGTH(pFunc->pParameterList)) return false;
      SNode* pParam = nodesListGetNode(pFunc->pParameterList, 0);
      if (NULL == pParam || QUERY_NODE_VALUE != nodeType(pParam)) return false;
      pAlias = ((const SValueNode*)pParam)->literal;
      if (NULL == pAlias) return false;
    } else if (!pFunc->node.asAlias) {
      // Column-derived TBNAME nodes can retain their qualifier only in
      // userAlias. Explicit AS names cannot supply a table qualifier.
      const char* pSuffix = strrchr(pFunc->node.userAlias, '.');
      if (NULL != pSuffix && 0 == strcmp(pSuffix, ".tbname")) {
        size_t aliasLen = (size_t)(pSuffix - pFunc->node.userAlias);
        return strlen(pTable->table.tableAlias) == aliasLen &&
               0 == strncmp(pFunc->node.userAlias,
                            pTable->table.tableAlias, aliasLen);
      }
    }
  } else if (QUERY_NODE_COLUMN == nodeType(pKey) &&
             COLUMN_TYPE_TBNAME == ((const SColumnNode*)pKey)->colType) {
    const SColumnNode* pCol = (const SColumnNode*)pKey;
    if (0 != pCol->tableId && pCol->tableId != pTable->pMeta->uid) {
      return false;
    }
    pAlias = pCol->tableAlias;
  } else {
    return false;
  }
  if (NULL != pAlias && '\0' != pAlias[0]) {
    return 0 == strcmp(pAlias, pTable->table.tableAlias);
  }
  return pSelect->pFromTable == (const SNode*)pTable;
}

static int32_t makeInflux18TagGroupingKeys(SRealTableNode* pTable,
                                          const SGroupingSetNode* pGrouping,
                                          SNodeList** ppKeys) {
  const SExtTableMeta* pMeta =
      ((const SExtTableNode*)pTable->pExtTableNode)->pExtMeta;
  if (NULL == pMeta || NULL == pMeta->pCols) {
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }
  int32_t schemaCount = pTable->pMeta->tableInfo.numOfColumns +
                        pTable->pMeta->tableInfo.numOfTags;
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < pMeta->numOfCols; ++i) {
    if (!pMeta->pCols[i].isTag) continue;
    const SSchema* pSchema = NULL;
    for (int32_t j = 0; j < schemaCount; ++j) {
      if (0 == strcmp(pTable->pMeta->schema[j].name,
                      pMeta->pCols[i].colName)) {
        pSchema = &pTable->pMeta->schema[j];
        break;
      }
    }
    if (NULL == pSchema) {
      code = TSDB_CODE_PLAN_INTERNAL_ERROR;
      break;
    }
    SColumnNode* pCol = (SColumnNode*)createFirstCol(pTable, pSchema);
    if (NULL == pCol) {
      code = TSDB_CODE_OUT_OF_MEMORY;
      break;
    }
    pCol->tableType = pTable->pMeta->tableType;
    tstrncpy(pCol->dbName, pTable->table.dbName, sizeof(pCol->dbName));
    tstrncpy(pCol->node.aliasName, pCol->colName,
             sizeof(pCol->node.aliasName));
    tstrncpy(pCol->node.userAlias, pCol->colName,
             sizeof(pCol->node.userAlias));
    SNode* pNew = (SNode*)pCol;
    if (NULL != pGrouping) {
      SGroupingSetNode* pNewGrouping = NULL;
      code = nodesMakeNode(QUERY_NODE_GROUPING_SET, (SNode**)&pNewGrouping);
      if (TSDB_CODE_SUCCESS != code) {
        nodesDestroyNode(pNew);
        break;
      }
      pNewGrouping->groupingSetType = pGrouping->groupingSetType;
      code = nodesListMakeStrictAppend(&pNewGrouping->pParameterList, pNew);
      if (TSDB_CODE_SUCCESS != code) {
        nodesDestroyNode((SNode*)pNewGrouping);
        break;
      }
      pNew = (SNode*)pNewGrouping;
    }
    code = nodesListMakeStrictAppend(ppKeys, pNew);
    if (TSDB_CODE_SUCCESS != code) break;
  }
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyList(*ppKeys);
    *ppKeys = NULL;
  }
  return code;
}

static int32_t rewriteInflux18TbnameKeyList(SNodeList* pKeys,
                                           SSelectStmt* pSelect,
                                           SRealTableNode* pTable) {
  SNode* pKey = NULL;
  FOREACH(pKey, pKeys) {
    SGroupingSetNode* pGrouping = NULL;
    SNode* pActual = pKey;
    if (QUERY_NODE_GROUPING_SET == nodeType(pKey)) {
      pGrouping = (SGroupingSetNode*)pKey;
      if (1 != LIST_LENGTH(pGrouping->pParameterList)) continue;
      pActual = nodesListGetNode(pGrouping->pParameterList, 0);
    }
    if (NULL == pActual ||
        !extTbnameKeyBelongsToTable(pActual, pSelect, pTable)) continue;
    SNodeList* pTags = NULL;
    int32_t code = makeInflux18TagGroupingKeys(pTable, pGrouping, &pTags);
    if (TSDB_CODE_SUCCESS != code) return code;
    // Tagless measurements retain their existing local single-group key.
    if (NULL == pTags) continue;
    // Each GROUP BY wrapper must keep one expression: physical planning reads
    // its first parameter. PARTITION BY receives the same plain Tag tuple.
    nodesListInsertList(pKeys, cell, pTags);
    (void)nodesListErase(pKeys, cell);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t rewriteInflux18TbnameGrouping(SSelectStmt* pSelect,
                                            SRealTableNode* pTable) {
  const SExtTableNode* pExt = (const SExtTableNode*)pTable->pExtTableNode;
  if (NULL == pSelect->pFromTable ||
      QUERY_NODE_VIRTUAL_TABLE == nodeType(pSelect->pFromTable) ||
      EXT_SOURCE_INFLUXDB != pExt->sourceType ||
      EXT_SQL_DIALECT_INFLUXDB_1_8 != pExt->capability.dialect) {
    return TSDB_CODE_SUCCESS;
  }
  // Ordinary 3.x TBNAME grouping uses all Tag values. Expand those same keys
  // before collection so native scans fetch hidden raw Tags for local grouping.
  int32_t code = rewriteInflux18TbnameKeyList(pSelect->pPartitionByList,
                                             pSelect, pTable);
  if (TSDB_CODE_SUCCESS == code) {
    // TBNAME already contains every Tag. An explicitly repeated Tag must not
    // create duplicate grouping outputs with ambiguous aggregate-slot aliases.
    code = nodesListDeduplicate(&pSelect->pPartitionByList);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = rewriteInflux18TbnameKeyList(pSelect->pGroupByList,
                                       pSelect, pTable);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListDeduplicate(&pSelect->pGroupByList);
  }
  return code;
}

// ---------------------------------------------------------------------------
// createExternalScanLogicNode: builds an SScanLogicNode for an external table
// (scanType == SCAN_TYPE_EXTERNAL).  Called when pRealTable->pExtTableNode != NULL.
// ---------------------------------------------------------------------------
static int32_t createExternalScanLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect,
                                           SRealTableNode* pRealTable, SLogicNode** pLogicNode) {
  if (NULL == pRealTable->pMeta) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_TABLE_TYPE,
                                   "external table %s.%s has no metadata", pRealTable->table.dbName,
                                   pRealTable->table.tableName);
  }
  if (pRealTable->pMeta->tableInfo.numOfColumns < 1) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_COLUMNS_NUM,
                                   "external table %s.%s has no columns", pRealTable->table.dbName,
                                   pRealTable->table.tableName);
  }
  SExtTableNode*  pExtNode = (SExtTableNode*)pRealTable->pExtTableNode;
  SScanLogicNode* pScan = NULL;
  int32_t code = fqEnsurePgExtSchemaNode(pExtNode);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  code = rewriteInflux18TbnameGrouping(pSelect, pRealTable);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  code = makeExtScanLogicNode(pCxt, pRealTable->pExtTableNode, pRealTable->table.dbName,
                              pRealTable->table.tableName, &pScan);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  // Stream calc over an external source: keep the SELECT time range on the scan
  // so the ETR can evaluate time-returning expressions (e.g. _twstart/_twend or
  // casted localtime placeholders) per fetch, mirroring vnode processCalaTimeRange.
  //
  // In a temporal join the range may belong to the other side (e.g.
  // "FROM local a LEFT WINDOW JOIN ext b ... WHERE a.ts >= _twstart AND
  // a.ts < _twend"): carrying it onto b's scan would silently drop b rows that
  // still match within WINDOW_OFFSET. Only scans owning the referenced columns
  // carry the range; the other side stays unconstrained (full scan).
  if (TSDB_CODE_SUCCESS == code && inStreamCalcClause(pCxt->pPlanCxt) &&
      (NULL == pSelect->pTimeRange ||
       timeRangeOwnedByAlias(pSelect->pTimeRange,
                             pRealTable->table.tableAlias))) {
    code = nodesCloneNode(pSelect->pTimeRange, (SNode**)&pScan->pTimeRange);
  }

  pScan->scanSeq[0]  = pSelect->hasRepeatScanFuncs ? 2 : 1;
  pScan->tableId     = pRealTable->pMeta->uid;
  pScan->stableId    = pRealTable->pMeta->suid;
  pScan->tableType   = pRealTable->pMeta->tableType;
  pScan->tableHasPk  = hasPkInTable(pRealTable->pMeta);
  pScan->showRewrite = pCxt->pPlanCxt->showRewrite;
  pScan->xnodeDsnOutputMode = pCxt->pPlanCxt->xnodeDsnOutputMode;
  pScan->placeholderType = pRealTable->placeholderType;

  // Collect external columns first. The synthetic external STableMeta flattens
  // tags into ordinary columns, so raw metadata classifies them below.
  if (TSDB_CODE_SUCCESS == code) {
    // _TAGS expands to Tag column nodes. Native scans must fetch these raw
    // columns as well so local projections have their input slots.
    ECollectColType collectType = pExtNode->capability.dialect == EXT_SQL_DIALECT_INFLUXDB_1_8
                                      ? COLLECT_COL_TYPE_ALL : COLLECT_COL_TYPE_COL;
    code = nodesCollectColumns(pSelect, SQL_CLAUSE_FROM, pRealTable->table.tableAlias, collectType,
                               &pScan->pScanCols);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = retainTemporalScanCandidates(pSelect, pRealTable, false,
                                        &pScan->pScanCols);
  }

  // TIME_ALIGN outputs are computed by the align Projection above this scan;
  // they are not remote columns and must not reach the external column
  // validation or the remote SELECT list.
  if (TSDB_CODE_SUCCESS == code) {
    filterTimeAlignNodes(pScan->pScanCols);
  }

  // Keep external tags in pseudo columns just like local super-table scans.
  // Project elimination uses this distinction to retain _TAGS projections.
  if (TSDB_CODE_SUCCESS == code) {
    code = classifyExtScanTagColumns(pExtNode, pScan->pScanCols, &pScan->pScanPseudoCols);
  }

  // Collect pseudo-column functions (for example TBNAME) after the raw tag
  // classification so both kinds of pseudo columns share one output path.
  if (TSDB_CODE_SUCCESS == code && pRealTable->placeholderType == SP_PARTITION_ROWS) {
    code = nodesCollectColumns(pSelect, SQL_CLAUSE_FROM, pRealTable->table.tableAlias, COLLECT_COL_TYPE_ALL,
                               &pCxt->pPlanCxt->streamCxt.triggerScanList);
  }

  if (TSDB_CODE_SUCCESS == code && pRealTable->placeholderType == SP_PARTITION_ROWS) {
    code = addExtPrimaryTsCol(pScan, &pScan->pScanCols);
    planDebug("external partition rows scan prepared, table:%s.%s, scanCols:%d, triggerScanCols:%d, code:%d",
              pRealTable->table.dbName, pRealTable->table.tableName,
              NULL == pScan->pScanCols ? 0 : LIST_LENGTH(pScan->pScanCols),
              NULL == pCxt->pPlanCxt->streamCxt.triggerScanList
                  ? 0
                  : LIST_LENGTH(pCxt->pPlanCxt->streamCxt.triggerScanList),
              code);
  }

  // Collect pseudo-column functions (e.g. TBNAME)  -  needed for PARTITION BY TBNAME.
  // Without this, the federated scan's output descriptor has no TBNAME slot and the
  // partition operator cannot resolve the group key  ->  crash (buffer overflow) or
  // planner error (slot key not found).
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCollectFuncs(pSelect, SQL_CLAUSE_FROM, pRealTable->table.tableAlias, fmIsScanPseudoColumnFunc,
                             &pScan->pScanPseudoCols);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = rewriteExprsForSelect(pScan->pScanPseudoCols, pSelect, SQL_CLAUSE_FROM, NULL);
  }

  if (TSDB_CODE_SUCCESS == code) {
    int32_t collectedCols = (NULL != pScan->pScanCols) ? LIST_LENGTH(pScan->pScanCols) : 0;
    if (0 == collectedCols) {
      code = addDefaultScanCol(pCxt, pRealTable, &pScan->pScanCols);
    }

    if (TSDB_CODE_SUCCESS == code &&
        (NULL == pScan->pScanCols || LIST_LENGTH(pScan->pScanCols) == 0)) {
      planError("FQ-createExtScan: guaranteed non-empty scan cols failed, source=%s table=%s alias=%s",
                pExtNode ? pExtNode->sourceName : "(null)",
                pRealTable->table.tableName,
                pRealTable->table.tableAlias);
      code = TSDB_CODE_PLAN_INTERNAL_ERROR;
    } else if (TSDB_CODE_SUCCESS == code) {
      pScan->hasNormalCols = true;
    }
  }

  // Set output targets
  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByRewriteExprs(pScan->pScanCols, &pScan->node.pTargets);
    if (TSDB_CODE_SUCCESS == code &&
        (NULL == pScan->node.pTargets || LIST_LENGTH(pScan->node.pTargets) == 0)) {
      planError("FQ-createExtScan: build targets from guaranteed scan cols failed, source=%s table=%s alias=%s scanCols=%d",
                pExtNode ? pExtNode->sourceName : "(null)",
                pRealTable->table.tableName,
                pRealTable->table.tableAlias,
                pScan->pScanCols ? LIST_LENGTH(pScan->pScanCols) : 0);
      code = TSDB_CODE_PLAN_INTERNAL_ERROR;
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = createExtScanPseudoTargets(pScan->pScanPseudoCols, &pScan->node.pTargets);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = planCheckRequiredExtColumns(pExtNode, pScan->pScanCols);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = planCheckRequiredExtColumns(pExtNode, pScan->pScanPseudoCols);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = (SLogicNode*)pScan;
  } else {
    nodesDestroyNode((SNode*)pScan);
  }
  return code;
}

// A temporal join input may hide its join below a subquery, so look
// through temp tables the same way parCalcConst does.
static bool joinInputContainsJoin(SNode* pTable) {
  if (QUERY_NODE_JOIN_TABLE == nodeType(pTable)) return true;
  if (QUERY_NODE_TEMP_TABLE != nodeType(pTable)) return false;
  SNode* pSubquery = ((STempTableNode*)pTable)->pSubquery;
  if (QUERY_NODE_SELECT_STMT == nodeType(pSubquery)) {
    return ((SSelectStmt*)pSubquery)->joinContains;
  }
  if (QUERY_NODE_SET_OPERATOR == nodeType(pSubquery)) {
    return ((SSetOperator*)pSubquery)->joinContains;
  }
  return false;
}

static bool joinTreeHasTemporal(SNode* pTable) {
  if (QUERY_NODE_JOIN_TABLE != nodeType(pTable)) return false;
  SJoinTableNode* pJoin = (SJoinTableNode*)pTable;
  bool temporal = IS_ASOF_JOIN(pJoin->subType) ||
                  IS_WINDOW_JOIN(pJoin->subType);
  return (temporal && (joinInputContainsJoin(pJoin->pLeft) ||
                       joinInputContainsJoin(pJoin->pRight))) ||
         joinTreeHasTemporal(pJoin->pLeft) ||
         joinTreeHasTemporal(pJoin->pRight);
}

static bool logicTreeHasJoin(const SLogicNode* pNode) {
  if (NULL == pNode) return false;
  if (QUERY_NODE_LOGIC_PLAN_JOIN == nodeType(pNode)) return true;
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (logicTreeHasJoin((SLogicNode*)pChild)) return true;
  }
  return false;
}

static int32_t retainTemporalScanCandidates(SSelectStmt* pSelect,
                                            SRealTableNode* pTable,
                                            bool tags,
                                            SNodeList** ppCols) {
  if (!joinTreeHasTemporal(pSelect->pFromTable)) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t start = tags ? pTable->pMeta->tableInfo.numOfColumns : 0;
  int32_t count = tags ? pTable->pMeta->tableInfo.numOfTags :
                         pTable->pMeta->tableInfo.numOfColumns;
  for (int32_t i = start; i < start + count; ++i) {
    SSchema* pSchema = &pTable->pMeta->schema[i];
    if (TSDB_DATA_TYPE_TIMESTAMP != pSchema->type) continue;
    bool found = false;
    SNode* pCol = NULL;
    FOREACH(pCol, *ppCols) {
      if (((SColumnNode*)pCol)->colId == pSchema->colId) found = true;
    }
    if (found) continue;
    pCol = createFirstCol(pTable, pSchema);
    if (NULL == pCol) return terrno;
    ((SColumnNode*)pCol)->colType = tags ? COLUMN_TYPE_TAG :
                                        COLUMN_TYPE_COLUMN;
    ((SColumnNode*)pCol)->isPrimTs =
        PRIMARYKEY_TIMESTAMP_COL_ID == pSchema->colId;
    PLAN_ERR_RET(nodesListMakeStrictAppend(ppCols, pCol));
  }
  return TSDB_CODE_SUCCESS;
}

// The FROM clause of an ASOF/WINDOW join, or NULL if this is not one.
static SJoinTableNode* getTemporalJoinTable(SSelectStmt* pSelect) {
  if (QUERY_NODE_JOIN_TABLE != nodeType(pSelect->pFromTable)) {
    return NULL;
  }
  SJoinTableNode* pJoin = (SJoinTableNode*)pSelect->pFromTable;
  return IS_ASOF_JOIN(pJoin->subType) || IS_WINDOW_JOIN(pJoin->subType) ?
      pJoin : NULL;
}

// addPrimCond carries the implicit temporal join time key (e.g. b.ts for a
// WINDOW JOIN without an ON clause), which the AST walker never visits: it
// only descends pLeft/pRight/pOnCond of a JOIN_TABLE. Merge the key columns
// belonging to pAlias into a child scan's column list, skipping those
// already present. ppTargets, when not NULL, receives the same columns.
// pushFront puts ts at slot 0, which the merge-join executor requires of
// external scans because rightPrimSlotId defaults to 0.
static int32_t mergeTemporalJoinTimeCols(SNode* pAddPrimCond,
                                         const char* pAlias,
                                         ECollectColType colType,
                                         bool pushFront, SNodeList** ppCols,
                                         SNodeList** ppTargets) {
  SNodeList* pTimeCols = NULL;
  int32_t    code = nodesCollectColumnsFromNode(pAddPrimCond, pAlias, colType,
                                                &pTimeCols);
  SNode* pCol = NULL;
  FOREACH(pCol, pTimeCols) {
    if (TSDB_CODE_SUCCESS != code) break;
    bool   found = false;
    SNode* pExisting = NULL;
    FOREACH(pExisting, *ppCols) {
      if (((SColumnNode*)pCol)->colId == ((SColumnNode*)pExisting)->colId) {
        found = true;
        break;
      }
    }
    if (found) {
      continue;
    }
    SNodeList** ppDst[] = {ppCols, ppTargets};
    for (int32_t i = 0; i < 2 && TSDB_CODE_SUCCESS == code; ++i) {
      if (NULL == ppDst[i]) {
        continue;
      }
      SNode* pClone = NULL;
      code = nodesCloneNode(pCol, &pClone);
      if (TSDB_CODE_SUCCESS != code) {
        break;
      }
      if (pushFront) {
        code = nodesListMakePushFront(ppDst[i], pClone);
        if (TSDB_CODE_SUCCESS != code) nodesDestroyNode(pClone);
      } else {
        code = nodesListMakeStrictAppend(ppDst[i], pClone);
      }
    }
  }
  nodesDestroyList(pTimeCols);
  return code;
}

static int32_t collectTemporalJoinTimeColumns(SSelectStmt* pSelect,
                                              const char* pAlias,
                                              ECollectColType colType,
                                              SNodeList** ppCols) {
  SJoinTableNode* pJoin = getTemporalJoinTable(pSelect);
  if (NULL == pJoin) {
    return TSDB_CODE_SUCCESS;
  }
  return mergeTemporalJoinTimeCols(pJoin->addPrimCond, pAlias, colType, false,
                                   ppCols, NULL);
}

typedef struct SPlanTsFilterCtx {
  bool found;
} SPlanTsFilterCtx;

static EDealRes planFindPrimaryTsColumnInWhere(SNode* pNode, void* pContext) {
  if (QUERY_NODE_COLUMN == nodeType(pNode)) {
    const SColumnNode* pCol = (const SColumnNode*)pNode;
    if (COLUMN_TYPE_COLUMN == pCol->colType &&
        (pCol->isPrimTs || PRIMARYKEY_TIMESTAMP_COL_ID == pCol->colId ||
         TSDB_DATA_TYPE_TIMESTAMP == pCol->node.resType.type)) {
      ((SPlanTsFilterCtx*)pContext)->found = true;
      return DEAL_RES_END;
    }
  }
  return DEAL_RES_CONTINUE;
}

static bool planSelectWhereHasPrimaryTs(SSelectStmt* pSelect) {
  if (NULL == pSelect || NULL == pSelect->pWhere) {
    return false;
  }
  SPlanTsFilterCtx ctx = {.found = false};
  nodesWalkExpr(pSelect->pWhere, planFindPrimaryTsColumnInWhere, &ctx);
  return ctx.found;
}

typedef struct SPlanTbnameOrderCtx {
  bool found;
} SPlanTbnameOrderCtx;

static EDealRes planFindTbnameInOrderExpr(SNode* pNode, void* pContext) {
  if ((QUERY_NODE_FUNCTION == nodeType(pNode) &&
       FUNCTION_TYPE_TBNAME == ((const SFunctionNode*)pNode)->funcType) ||
      (QUERY_NODE_COLUMN == nodeType(pNode) &&
       COLUMN_TYPE_TBNAME == ((const SColumnNode*)pNode)->colType)) {
    ((SPlanTbnameOrderCtx*)pContext)->found = true;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

static bool planSelectOrdersByPrimaryTsOnly(SSelectStmt* pSelect) {
  if (NULL == pSelect || NULL == pSelect->pOrderByList || LIST_LENGTH(pSelect->pOrderByList) <= 0 ||
      pSelect->joinContains) {
    return false;
  }
  SNode* pKey = nodesListGetNode(pSelect->pOrderByList, 0);
  if (NULL == pKey || QUERY_NODE_ORDER_BY_EXPR != nodeType(pKey)) {
    return false;
  }
  SNode* pExpr = ((const SOrderByExprNode*)pKey)->pExpr;
  if (NULL == pExpr || QUERY_NODE_COLUMN != nodeType(pExpr) || !((const SColumnNode*)pExpr)->isPrimTs) {
    return false;
  }
  bool first = true;
  FOREACH(pKey, pSelect->pOrderByList) {
    if (first) {
      first = false;
      continue;
    }
    if (QUERY_NODE_ORDER_BY_EXPR != nodeType(pKey)) {
      return false;
    }
    SPlanTbnameOrderCtx ctx = {.found = false};
    nodesWalkExpr(((const SOrderByExprNode*)pKey)->pExpr, planFindTbnameInOrderExpr, &ctx);
    if (ctx.found) {
      return false;
    }
  }
  return true;
}

static int32_t createScanLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SRealTableNode* pRealTable,
                                   SLogicNode** pLogicNode) {
  if (NULL == pRealTable || nodeType(pRealTable) != QUERY_NODE_REAL_TABLE) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_TABLE_TYPE,
                                   "scan requires a real table node");
  }
  // External table: bypass the normal TDengine scan path entirely
  if (NULL != pRealTable->pExtTableNode) {
    SLogicNode* pExtScan = NULL;
    int32_t     extCode = createExternalScanLogicNode(pCxt, pSelect, pRealTable, &pExtScan);
    if (TSDB_CODE_SUCCESS != extCode) return extCode;
    if (pRealTable->pAlignCols == NULL) {
      *pLogicNode = pExtScan;
      return TSDB_CODE_SUCCESS;
    }

    extCode = appendExternalTimeAlignSourceCols(pRealTable, (SScanLogicNode*)pExtScan,
                                                pRealTable->timeAlignRowOrder);
    if (TSDB_CODE_SUCCESS != extCode) {
      nodesDestroyNode((SNode*)pExtScan);
      return extCode;
    }
    extCode = createTimeAlignProjectLogicNode(pCxt, pSelect, pExtScan, pRealTable->pAlignCols,
                                              pRealTable->table.tableAlias, pRealTable->timeAlignRowOrder,
                                              pLogicNode);
    if (TSDB_CODE_SUCCESS != extCode) {
      nodesDestroyNode((SNode*)pExtScan);
    }
    return extCode;
  }

  SScanLogicNode* pScan = NULL;
  int32_t         code = makeScanLogicNode(pCxt, pRealTable, pSelect->hasRepeatScanFuncs, (SLogicNode**)&pScan);
  if (TSDB_CODE_SUCCESS != code) return code;

  pScan->placeholderType = pRealTable->placeholderType;
  pScan->phTbnameScan = (pRealTable->pMeta->tableType == TSDB_SUPER_TABLE && pRealTable->placeholderType == SP_PARTITION_TBNAME);
  pScan->node.groupAction = GROUP_ACTION_NONE;
  pScan->node.resultDataOrder = (pRealTable->pMeta->tableType == TSDB_SUPER_TABLE) ? DATA_ORDER_LEVEL_IN_BLOCK : DATA_ORDER_LEVEL_GLOBAL;

  if (pSelect->pTimeRange &&
      (nodeType(pSelect->pFromTable) != QUERY_NODE_JOIN_TABLE ||
       timeRangeOwnedByAlias(pSelect->pTimeRange,
                             pRealTable->table.tableAlias))) {
    code = nodesCloneNode(pSelect->pTimeRange, (SNode**)&pScan->pTimeRange);
  }

  if (TSDB_CODE_SUCCESS == code && pRealTable->placeholderType == SP_PARTITION_ROWS) {
    code = nodesCollectColumns(pSelect, SQL_CLAUSE_FROM, pRealTable->table.tableAlias, COLLECT_COL_TYPE_ALL,
                               &pCxt->pPlanCxt->streamCxt.triggerScanList);
    if (TSDB_CODE_SUCCESS == code) {
      // Temporal JOIN keys may appear only in WINDOW_TIME, outside the generic column walk.
      code = collectTemporalJoinTimeColumns(pSelect, pRealTable->table.tableAlias, COLLECT_COL_TYPE_ALL,
                                            &pCxt->pPlanCxt->streamCxt.triggerScanList);
    }
  }
  // set columns to scan
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCollectColumns(pSelect, SQL_CLAUSE_FROM, pRealTable->table.tableAlias, COLLECT_COL_TYPE_COL,
                               &pScan->pScanCols);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = collectTemporalJoinTimeColumns(pSelect,
                                          pRealTable->table.tableAlias,
                                          COLLECT_COL_TYPE_COL,
                                          &pScan->pScanCols);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = retainTemporalScanCandidates(pSelect, pRealTable, false,
                                        &pScan->pScanCols);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCollectColumns(pSelect, SQL_CLAUSE_FROM, pRealTable->table.tableAlias, COLLECT_COL_TYPE_TAG,
                               &pScan->pScanPseudoCols);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = collectTemporalJoinTimeColumns(pSelect,
                                          pRealTable->table.tableAlias,
                                          COLLECT_COL_TYPE_TAG,
                                          &pScan->pScanPseudoCols);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = retainTemporalScanCandidates(pSelect, pRealTable, true,
                                        &pScan->pScanPseudoCols);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCollectFuncs(pSelect, SQL_CLAUSE_FROM, pRealTable->table.tableAlias, fmIsScanPseudoColumnFunc,
                             &pScan->pScanPseudoCols);
  }

  if (TSDB_CODE_SUCCESS == code) {
    bool prune = !inStreamTriggerClause(pCxt->pPlanCxt) && !inStreamCalcClause(pCxt->pPlanCxt) &&
                 !pCxt->pPlanCxt->topicQuery && (pScan->tableType == TSDB_NORMAL_TABLE ||
                 pScan->tableType == TSDB_CHILD_TABLE || pScan->tableType == TSDB_SUPER_TABLE);
    code = prepareRealTimeAlignScanCols(pRealTable, prune, &pScan->pScanCols, &pScan->pAlignCols);
  }

  // A virtual trigger merges timestamps from all participating source columns,
  // even when neither a window expression nor PRE_FILTER consumes their values.
  if (TSDB_CODE_SUCCESS == code && inStreamTriggerClause(pCxt->pPlanCxt) && pRealTable->pAlignCols != NULL &&
      pRealTable->outputRaw) {
    code = appendTimeAlignRawScanCols(pRealTable, pScan->pScanCols);
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = updateScanNoPseudoRefAfterGrp(pSelect, pScan, pRealTable);
  }

  if (TSDB_CODE_SUCCESS == code) {
    pScan->scanType = getScanType(pCxt, pScan->pScanPseudoCols, pScan->pScanCols, pScan->tableType, pSelect->tagScan);
    if (pScan->scanType == SCAN_TYPE_SYSTEM_TABLE) {
      SET_SYS_SCAN_FLAG(pCxt->pPlanCxt->sysScanFlag);

      if (strcmp(tNameGetTableName(&pScan->tableName), TSDB_INS_TABLE_DATABASES) == 0 ||
          strcmp(tNameGetTableName(&pScan->tableName), TSDB_INS_TABLE_LICENCES) == 0 ||
          strcmp(tNameGetTableName(&pScan->tableName), TSDB_PERFS_TABLE_QUERIES) == 0) {
        SET_HSYS_SCAN_FLAG(pCxt->pPlanCxt->sysScanFlag);
      }
    }

    pCxt->pPlanCxt->hasScan = true;
  }

  // rewrite the expression in subsequent clauses
  if (TSDB_CODE_SUCCESS == code) {
    code = rewriteExprsForSelect(pScan->pScanPseudoCols, pSelect, SQL_CLAUSE_FROM, NULL);
    /*
        if (TSDB_CODE_SUCCESS == code && NULL != pScan->pScanPseudoCols) {
          code = createColumnByRewriteExprs(pScan->pScanPseudoCols, &pNewScanPseudoCols);
          if (TSDB_CODE_SUCCESS == code) {
            nodesDestroyList(pScan->pScanPseudoCols);
            pScan->pScanPseudoCols = pNewScanPseudoCols;
          }
        }
    */
  }

  if (NULL != pScan->pScanCols) {
    pScan->hasNormalCols = true;
  }

  // Sort and partition both pass through a child target, even for constant expressions.
  bool needsPassThroughCol = (pScan->scanType == SCAN_TYPE_TAG || pScan->scanType == SCAN_TYPE_SYSTEM_TABLE) &&
                             (LIST_LENGTH(pSelect->pOrderByList) > 0 || hasEffectivePartition(pSelect)) &&
                             LIST_LENGTH(pScan->pScanCols) == 0 && LIST_LENGTH(pScan->pScanPseudoCols) == 0;
  if (TSDB_CODE_SUCCESS == code && (needScanDefaultCol(pScan->scanType) || needsPassThroughCol)) {
    code = addDefaultScanCol(pCxt, pRealTable, &pScan->pScanCols);
  }

  // set output
  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByRewriteExprs(pScan->pScanCols, &pScan->node.pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByRewriteExprs(pScan->pScanPseudoCols, &pScan->node.pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = appendRealTimeAlignTargets(pScan->pAlignCols, &pScan->node.pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = finalizeRealTimeAlignOutSlots(pScan->pAlignCols, pScan->pScanCols, pScan->node.pTargets);
  }

  if (pScan->scanType == SCAN_TYPE_TAG) {
    code = tagScanSetExecutionMode(pScan);
  }

  bool isCountByTag = false;
  if (pSelect->hasCountFunc && pSelect->pWindow == NULL) {
    bool hasDistinct = false;
    nodesWalkExprs(pSelect->pProjectionList, detectDistinctAggregate, &hasDistinct);
    nodesWalkExpr(pSelect->pHaving, detectDistinctAggregate, &hasDistinct);
    nodesWalkExprs(pSelect->pOrderByList, detectDistinctAggregate, &hasDistinct);
    if (pSelect->pGroupByList != NULL) {
      if (!hasDistinct) {
        /*
         * A child table is a single group identity even when the group keys include an ordinary
         * data column: its empty rows still answer with the tag-filled placeholder row, which is
         * the serial semantic PARTITION BY a constant key and HAVING rely on. A parallel
         * producer's empty shard is kept from fabricating a NULL-key group in the aggregate.
         */
        isCountByTag = pScan->tableType == TSDB_CHILD_TABLE || !keysHasCol(pSelect->pGroupByList);
      }
    } else if (pSelect->pPartitionByList != NULL) {
      if (!hasDistinct) {
        isCountByTag = pScan->tableType == TSDB_CHILD_TABLE || !keysHasCol(pSelect->pPartitionByList);
      }
    } else if (pScan->tableType == TSDB_CHILD_TABLE) {
      isCountByTag = true;
    }
  }
  pScan->isCountByTag = isCountByTag;

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = (SLogicNode*)pScan;
    pScan->paraTablesSort = getParaTablesSortOptHint(pSelect->pHint);
    pScan->smallDataTsSort = getSmallDataTsSortOptHint(pSelect->pHint);
    /*
     * A PARA_CONTROL hint wants the scan sharded even when an ordered consumer sits above it.
     * Turn a would-be table-merge scan into a plain scan plus a Sort: the Sort then orders the
     * merged shard stream and the scan can publish shards through an exchange.  Only a hint
     * that actually enables parallel execution may do that; a specified-but-disabled or
     * malformed hint must leave the serial plan untouched (it also suppresses auto mode, just
     * like planNeedParaExecutionAnalysis). In auto mode the same conversion is safe only for
     * plain ORDER BY / projection / aggregate shapes: a window clause, INTERP/FORECAST/analysis
     * and the indefinite-row functions rely on the ordered table-merge plan as their semantic
     * carrier, so those keep it.
     */
    const SParaControlHint* pParaHint = getParaControlHintFromHintList(pSelect->pHint);
    bool paraHintSpecified = planParaControlHintSpecified(pParaHint);
    bool paraHintEffective = planParaControlHintEffective(pParaHint);
    bool paraAuto = !paraHintSpecified && 0 != tsQueryParaAutoEnable && 0 == pCxt->setOpDepth &&
                    (IS_TSWINDOW_SPECIFIED(pSelect->timeRange) || planSelectWhereHasPrimaryTs(pSelect)) &&
                    !pCxt->pPlanCxt->topicQuery && !pCxt->pPlanCxt->rSmaQuery &&
                    !inStreamCalcClause(pCxt->pPlanCxt) && !inStreamTriggerClause(pCxt->pPlanCxt) &&
                    !pCxt->pPlanCxt->splitScan;
    pScan->smallDataScanSort = getSmallDataScanSortOptHint(pSelect->pHint) || paraHintEffective ||
                               (paraAuto && NULL == pSelect->pWindow &&
                                NULL == pSelect->pWindowList && !pSelect->hasInterpFunc &&
                                !pSelect->hasForecastFunc && !pSelect->hasGenericAnalysisFunc &&
                                !pSelect->hasIndefiniteRowsFunc &&
                                !(pSelect->joinContains && pScan->tableHasPk) &&
                                !(pScan->tableHasPk && planSelectOrdersByPrimaryTsOnly(pSelect)));
    // pCxt->hasScan = true;
    pScan->virtualStableScan = false;
  } else {
    nodesDestroyNode((SNode*)pScan);
  }
  return code;
}

static int32_t createRefScanLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SRealTableNode* pRealTable,
                                      SLogicNode** pLogicNode) {
  SScanLogicNode* pScan = NULL;
  int32_t         code = TSDB_CODE_SUCCESS;

  PLAN_ERR_RET(makeScanLogicNode(pCxt, pRealTable, pSelect->hasRepeatScanFuncs, (SLogicNode**)&pScan));
  pScan->node.groupAction = GROUP_ACTION_NONE;
  pScan->node.resultDataOrder = DATA_ORDER_LEVEL_GLOBAL;

  PLAN_ERR_RET(addDefaultScanCol(pCxt, pRealTable, &pScan->pScanCols));

  pScan->scanType = getScanType(pCxt, pScan->pScanPseudoCols, pScan->pScanCols, pScan->tableType, pSelect->tagScan);

  PLAN_ERR_RET(nodesCloneNode(pSelect->pTimeRange, (SNode**)&pScan->pTimeRange));

  SNode *pTsCol = nodesListGetNode(pScan->pScanCols, 0);
  ((SColumnNode*)pTsCol)->hasDep = true;
  tstrncpy(((SColumnNode*)pTsCol)->dbName, pRealTable->table.dbName, TSDB_DB_NAME_LEN);
  *pLogicNode = (SLogicNode*)pScan;
  // pCxt->hasScan = true;

  return code;
}



// A view keeps one block per group only when it declares a grouping
// (PARTITION BY or GROUP BY) and its own output is neither sorted nor
// deduplicated: ORDER BY/DISTINCT collapse the grouping, so those views are
// aligned as a single sequence.
static bool viewPreservesGrouping(SSelectStmt* pViewSelect) {
  if (pViewSelect == NULL || pViewSelect->pOrderByList != NULL || pViewSelect->isDistinct) {
    return false;
  }
  bool partitioned = pViewSelect->pPartitionByList != NULL && LIST_LENGTH(pViewSelect->pPartitionByList) > 0;
  bool grouped = pViewSelect->pGroupByList != NULL && LIST_LENGTH(pViewSelect->pGroupByList) > 0;
  return partitioned || grouped;
}

// Mark the view's grouped operator and every operator above it to keep the
// block groupId: windows stop merging result blocks and projects/merges stop
// clearing the id.  The fill Projection above the view then splits PREV/NEXT
// state by the incoming block groupId.
static void markViewPreserveGroupId(SLogicNode* pNode) {
  if (pNode == NULL) return;
  switch (nodeType(pNode)) {
    case QUERY_NODE_LOGIC_PLAN_PROJECT:
    case QUERY_NODE_LOGIC_PLAN_WINDOW:
    case QUERY_NODE_LOGIC_PLAN_AGG:
    case QUERY_NODE_LOGIC_PLAN_MERGE:
    case QUERY_NODE_LOGIC_PLAN_PARTITION:
    case QUERY_NODE_LOGIC_PLAN_SORT:
      pNode->preserveGroupId = true;
      break;
    default:
      break;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    markViewPreserveGroupId((SLogicNode*)pChild);
  }
}

// The ordinary column walker visits ON. Temporal JOINs store their time keys separately.
static int32_t collectInheritedJoinTimeCols(SNode* table, const char* alias, SNodeList** required) {
  if (nodeType(table) != QUERY_NODE_JOIN_TABLE) return TSDB_CODE_SUCCESS;
  SJoinTableNode* join = (SJoinTableNode*)table;
  if (join->addPrimCond) {
    PLAN_ERR_RET(nodesCollectColumnsFromNode(join->addPrimCond, alias, COLLECT_COL_TYPE_ALL, required));
  }
  PLAN_ERR_RET(collectInheritedJoinTimeCols(join->pLeft, alias, required));
  return collectInheritedJoinTimeCols(join->pRight, alias, required);
}

// A stream accepts TIME_ALIGN over a temp table only for the translator's
// parent VST expansion. Its generated SELECTs expose the same parent schema.
static int32_t createInheritedAlignInput(SLogicPlanContext* pCxt, SSelectStmt* pSelect, STempTableNode* pTable,
                                         SLogicNode** pRoot) {
  SSetOperator* set = nodeType(pTable->pSubquery) == QUERY_NODE_SET_OPERATOR ? (SSetOperator*)pTable->pSubquery : NULL;
  int32_t       leaves = set ? setOperatorChildCount(set) : 1;
  SNodeList*    required = NULL;
  int32_t       code =
      nodesCollectColumns(pSelect, SQL_CLAUSE_FROM, pTable->table.tableAlias, COLLECT_COL_TYPE_ALL, &required);
  if (code) return code;
  SSHashObj* pruned = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  if (!pruned) {
    nodesDestroyList(required);
    return terrno;
  }
  SSHashObj* rowset = tSimpleHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  if (!rowset) PLAN_ERR_JRET(terrno);
  PLAN_ERR_JRET(collectInheritedJoinTimeCols(pSelect->pFromTable, pTable->table.tableAlias, &required));
  // Generated leaves expose the parent schema in order, with the primary timestamp first.
  // A nested temporal JOIN inherits a different driving key only from an input that consumes it.
  SSelectStmt* firstLeaf = (SSelectStmt*)(set ? setOperatorChildAt(set, 0) : pTable->pSubquery);
  if (!firstLeaf->pFromTable || nodeType(firstLeaf->pFromTable) != QUERY_NODE_VIRTUAL_TABLE) {
    PLAN_ERR_JRET(TSDB_CODE_PAR_INVALID_TABLE_TYPE);
  }
  const STableMeta* leafMeta = ((SVirtualTableNode*)firstLeaf->pFromTable)->pMeta;
  bool              hasDataRule = false;
  bool              prunedData = false;
  for (int32_t j = taosArrayGetSize(pTable->pAlignCols); j-- > 0;) {
    const SAlignOutCol* rule = taosArrayGet(pTable->pAlignCols, j);
    bool                used = referencesAlignOutput(required, rule->outName);
    if (rowset) {
      hasDataRule = hasDataRule || getNormalColSchemaIndex(leafMeta, rule->srcName) > 0;
      PLAN_ERR_JRET(tSimpleHashPut(rowset, rule->srcName, strlen(rule->srcName), NULL, 0));
      // Output names do not add timestamps from hidden namesakes; only referenced sources define the rowset.
    }
    if (!used) taosArrayRemove(pTable->pAlignCols, j);
  }
  // Aligned references consume their rule's source, even if another raw column has the output name.
  filterTimeAlignNodes(required);
  for (int32_t i = 0; i < leaves; ++i) {
    SSelectStmt* leaf = (SSelectStmt*)(set ? setOperatorChildAt(set, i) : pTable->pSubquery);
    SNode*       proj = NULL;
    FOREACH(proj, leaf->pProjectionList) {
      const char* name = ((SExprNode*)proj)->aliasName;
      if (i > 0) {
        if (tSimpleHashGet(pruned, name, strlen(name))) ERASE_NODE(leaf->pProjectionList);
        continue;
      }
      if (nodeType(proj) != QUERY_NODE_COLUMN) continue;
      const SColumnNode* col = (SColumnNode*)proj;
      if ((col->colType != COLUMN_TYPE_COLUMN && col->colType != COLUMN_TYPE_TAG) ||
          col->colId == PRIMARYKEY_TIMESTAMP_COL_ID || findAlignInputTarget(required, name))
        continue;
      bool alignInput = false;
      for (int32_t j = 0; j < taosArrayGetSize(pTable->pAlignCols); ++j) {
        const SAlignOutCol* rule = taosArrayGet(pTable->pAlignCols, j);
        if (strcasecmp(rule->srcName, name) == 0) {
          alignInput = true;
          break;
        }
      }
      if (alignInput) continue;
      if (col->colType == COLUMN_TYPE_COLUMN) prunedData = true;
      PLAN_ERR_JRET(tSimpleHashPut(pruned, name, strlen(name), NULL, 0));
      ERASE_NODE(leaf->pProjectionList);
    }
  }
  if (set) {
    SNode* proj = NULL;
    FOREACH(proj, set->pProjectionList) {
      const char* name = ((SExprNode*)proj)->aliasName;
      if (tSimpleHashGet(pruned, name, strlen(name))) ERASE_NODE(set->pProjectionList);
    }
  }
  pCxt->pInheritedPrunedCols = pruned;
  // A tag or the primary timestamp has a value on every input row. With no data rule,
  // retain the timestamp sources of the original leaf projection.
  pCxt->pInheritedRowsetCols = hasDataRule ? rowset : NULL;
  pCxt->inheritedPrunedData = prunedData;
  pCxt->pInheritedAlignRules = pTable->pAlignCols;
  // The outer SELECT range belongs to the JOIN result when this table is one input.
  pCxt->pInheritedRange = pSelect->pFromTable == (SNode*)pTable ? pSelect->pTimeRange : NULL;
  code = createQueryLogicNode(pCxt, pTable->pSubquery, pRoot);
  pCxt->pInheritedPrunedCols = NULL;
  pCxt->pInheritedRowsetCols = NULL;
  pCxt->inheritedPrunedData = false;
  pCxt->pInheritedAlignRules = NULL;
  pCxt->pInheritedRange = NULL;
_return:
  tSimpleHashCleanup(rowset);
  tSimpleHashCleanup(pruned);
  nodesDestroyList(required);
  return code;
}

static int32_t createSubqueryLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, STempTableNode* pTable,
                                       SLogicNode** pLogicNode) {
  if (pTable->pAlignCols == NULL) {
    return createQueryLogicNode(pCxt, pTable->pSubquery, pLogicNode);
  }

  SLogicNode* pRoot = NULL;
  if (inStreamCalcClause(pCxt->pPlanCxt) || pTable->fromVstExpansion) {
    PLAN_ERR_RET(createInheritedAlignInput(pCxt, pSelect, pTable, &pRoot));
  } else {
    PLAN_ERR_RET(createQueryLogicNode(pCxt, pTable->pSubquery, &pRoot));
  }
  // Only a PARTITION BY view without ORDER BY/DISTINCT keeps partition
  // grouping; preserve the block groupId through the view's plan so the fill
  // Projection can align each partition independently.  Other views emit no
  // group id and are aligned as one sequence by the same fill logic.
  if (pTable->pSubquery != NULL && QUERY_NODE_SELECT_STMT == nodeType(pTable->pSubquery) &&
      viewPreservesGrouping((SSelectStmt*)pTable->pSubquery)) {
    markViewPreserveGroupId(pRoot);
  }
  int32_t code = createTimeAlignProjectLogicNode(pCxt, pSelect, pRoot, pTable->pAlignCols,
                                                 pTable->table.tableAlias, true, pLogicNode);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pRoot);
  }
  return code;
}

// addPrimEqCondColsToExtScan: ensure primary key columns referenced in
// addPrimEqCond are present in an ExternalScan's pScanCols.
//
// The JOIN_TABLE AST walker only visits pLeft/pRight/pOnCond, not addPrimCond,
// so nodesCollectColumns(SQL_CLAUSE_FROM) in createExternalScanLogicNode misses
// the implicit join primary key column when it is not in the SELECT list
// (e.g. "b.ts" in "SELECT a.ts, a.val, b.measure FROM ... LEFT WINDOW JOIN ...").
// Without this fix, createMergeJoinPhysiNode fails with PLAN_SLOT_NOT_FOUND
// when it tries to resolve addPrimEqCond's "b.ts" column against the right
// ExternalScan's physical output block descriptor.
static int32_t addPrimEqCondColsToExtScan(SScanLogicNode* pScan, const char* tblAlias, SNode* pCond) {
  if (NULL == pScan || NULL == pCond || NULL == tblAlias || '\0' == tblAlias[0]) {
    return TSDB_CODE_SUCCESS;
  }
  // Collect columns for this alias from the addPrimEqCond expression.
  SNodeList* pNewCols = NULL;
  int32_t    code = nodesCollectColumnsFromNode(pCond, tblAlias, COLLECT_COL_TYPE_ALL, &pNewCols);
  if (TSDB_CODE_SUCCESS != code || NULL == pNewCols) return code;

  SNode* pNewCol = NULL;
  FOREACH(pNewCol, pNewCols) {
    if (QUERY_NODE_COLUMN != nodeType(pNewCol)) continue;
    SColumnNode* pC = (SColumnNode*)pNewCol;
    // Skip if already present in pScanCols (avoid duplicate fetching).
    bool   found  = false;
    SNode* pExist = NULL;
    FOREACH(pExist, pScan->pScanCols) {
      if (QUERY_NODE_COLUMN == nodeType(pExist)) {
        SColumnNode* pE = (SColumnNode*)pExist;
        if (strcmp(pE->colName, pC->colName) == 0 && strcmp(pE->tableAlias, pC->tableAlias) == 0) {
          found = true;
          break;
        }
      }
    }
    if (!found) {
      SNode* pCloned = NULL;
      code = nodesCloneNode(pNewCol, &pCloned);
      if (TSDB_CODE_SUCCESS == code) {
        code = nodesListMakeStrictAppend(&pScan->pScanCols, pCloned);
        if (TSDB_CODE_SUCCESS != code) {
          nodesDestroyNode(pCloned);
        } else {
          // Also add to pTargets so makePhysiNode builds a slot for it in
          // pOutputDataBlockDesc. Without this, setNodeSlotId (doSetSlotId) fails
          // with TSDB_CODE_PLAN_SLOT_NOT_FOUND when resolving addPrimEqCond columns.
          SNode* pTgtCol = NULL;
          code = nodesCloneNode(pNewCol, &pTgtCol);
          if (TSDB_CODE_SUCCESS == code) {
            code = nodesListMakeStrictAppend(&pScan->node.pTargets, pTgtCol);
            if (TSDB_CODE_SUCCESS != code) nodesDestroyNode(pTgtCol);
          }
        }
      }
    }
    if (TSDB_CODE_SUCCESS != code) break;
  }
  nodesDestroyList(pNewCols);
  return code;
}

int32_t collectJoinResColumns(SSelectStmt* pSelect, SJoinLogicNode* pJoin, SNodeList** pCols) {
  SSHashObj* pTables = NULL;
  int32_t    code = collectTableAliasFromNodes(nodesListGetNode(pJoin->node.pChildren, 0), &pTables);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  code = collectTableAliasFromNodes(nodesListGetNode(pJoin->node.pChildren, 1), &pTables);
  if (TSDB_CODE_SUCCESS != code) {
    tSimpleHashCleanup(pTables);
    return code;
  } else {
    code = nodesCollectColumnsExt(pSelect, SQL_CLAUSE_WHERE, pTables, COLLECT_COL_TYPE_ALL, pCols);
  }

  tSimpleHashCleanup(pTables);

  return code;
}

// Query-scoped registry for derived JOIN input properties. pNodes provides
// lookup by logic-node address, while pProps owns every property object for
// cleanup. queryId is used in diagnostics, and nextRelationId allocates
// query-local relation IDs for output-column lineage through nested JOINs.
struct SJoinPropsStore {
  SSHashObj* pNodes;
  SArray*    pProps;
  uint64_t   queryId;
  uint64_t   nextRelationId;
};

static void destroyJoinInputProps(SJoinInputProps* pProps) {
  if (NULL == pProps) {
    return;
  }

  size_t numCols = taosArrayGetSize(pProps->pOutputCols);
  for (size_t i = 0; i < numCols; ++i) {
    SJoinOutputCol* pCol = taosArrayGet(pProps->pOutputCols, i);
    nodesDestroyNode(pCol->pExpr);
  }
  taosArrayDestroy(pProps->pOutputCols);
  taosArrayDestroy(pProps->pTimeCandidates);
  taosArrayDestroy(pProps->pOrderProps);
  tSimpleHashCleanup(pProps->pColIds);
  tSimpleHashCleanup(pProps->pNames);
  tSimpleHashCleanup(pProps->pInputNames);
  tSimpleHashCleanup(pProps->pMaterialized);
  taosMemoryFree(pProps);
}

void planDestroyJoinPropsStore(SPlanContext* pCxt) {
  if (NULL == pCxt || NULL == pCxt->pJoinPropsStore) {
    return;
  }

  SJoinPropsStore* pStore = pCxt->pJoinPropsStore;
  size_t numProps = taosArrayGetSize(pStore->pProps);
  for (size_t i = 0; i < numProps; ++i) {
    SJoinInputProps** ppProps = taosArrayGet(pStore->pProps, i);
    destroyJoinInputProps(*ppProps);
  }
  taosArrayDestroy(pStore->pProps);
  tSimpleHashCleanup(pStore->pNodes);
  taosMemoryFree(pStore);
  pCxt->pJoinPropsStore = NULL;
}

int32_t planCreateJoinPropsStore(SPlanContext* pCxt) {
  if (NULL == pCxt) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (NULL != pCxt->pJoinPropsStore) {
    return TSDB_CODE_SUCCESS;
  }

  SJoinPropsStore* pStore = taosMemoryCalloc(1, sizeof(*pStore));
  if (NULL == pStore) {
    return terrno;
  }

  pStore->pNodes =
      tSimpleHashInit(16,
                      taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  pStore->pProps = taosArrayInit(16, sizeof(SJoinInputProps*));
  pStore->queryId = pCxt->queryId;
  pStore->nextRelationId = 1;
  if (NULL == pStore->pNodes || NULL == pStore->pProps) {
    pCxt->pJoinPropsStore = pStore;
    planDestroyJoinPropsStore(pCxt);
    return terrno;
  }

  pCxt->pJoinPropsStore = pStore;
  return TSDB_CODE_SUCCESS;
}

static SJoinInputProps* getJoinInputProps(SJoinPropsStore* pStore,
                                          const SLogicNode* pNode) {
  SJoinInputProps** ppProps =
      tSimpleHashGet(pStore->pNodes, &pNode, POINTER_BYTES);
  return NULL == ppProps ? NULL : *ppProps;
}

const SJoinInputProps* planGetJoinInputProps(
    const SPlanContext* pCxt, const SLogicNode* pNode) {
  if (NULL == pCxt || NULL == pCxt->pJoinPropsStore || NULL == pNode) {
    return NULL;
  }
  return getJoinInputProps(pCxt->pJoinPropsStore, pNode);
}

static int32_t registerJoinInputProps(SJoinPropsStore* pStore,
                                      SJoinInputProps* pProps) {
  int32_t code = tSimpleHashPut(pStore->pNodes, &pProps->pNode,
                                POINTER_BYTES, &pProps, POINTER_BYTES);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (NULL == taosArrayPush(pStore->pProps, &pProps)) {
    code = terrno;
    TAOS_UNUSED(tSimpleHashRemove(pStore->pNodes, &pProps->pNode,
                                 POINTER_BYTES));
  }
  return code;
}

static SJoinInputProps* createJoinInputProps(const SLogicNode* pNode) {
  SJoinInputProps* pProps = taosMemoryCalloc(1, sizeof(*pProps));
  if (NULL == pProps) {
    return NULL;
  }

  pProps->pNode = pNode;
  pProps->pOutputCols = taosArrayInit(8, sizeof(SJoinOutputCol));
  pProps->pTimeCandidates = taosArrayInit(2, sizeof(SJoinColId));
  pProps->pOrderProps = taosArrayInit(2, sizeof(SJoinOrderProp));
  pProps->pColIds =
      tSimpleHashInit(8,
                      taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  pProps->pNames =
      tSimpleHashInit(8,
                      taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  pProps->pInputNames =
      tSimpleHashInit(8,
                      taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  pProps->pMaterialized =
      tSimpleHashInit(8,
                      taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY));
  if (NULL == pProps->pOutputCols || NULL == pProps->pTimeCandidates ||
      NULL == pProps->pOrderProps || NULL == pProps->pColIds ||
      NULL == pProps->pNames || NULL == pProps->pInputNames ||
      NULL == pProps->pMaterialized) {
    destroyJoinInputProps(pProps);
    return NULL;
  }
  return pProps;
}

static int32_t makeJoinColumnName(const SColumnNode* pCol, char* pName,
                                  size_t nameLen) {
  int32_t len = snprintf(pName, nameLen, "%s.%s", pCol->tableAlias,
                         pCol->colName);
  if (len < 0 || (size_t)len >= nameLen) {
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }
  return len;
}

static int32_t indexJoinColumnName(SSHashObj* pNames,
                                   const SJoinOutputCol* pOutput) {
  char name[TSDB_TABLE_NAME_LEN + TSDB_COL_NAME_LEN + 2] = {0};
  int32_t len = makeJoinColumnName((SColumnNode*)pOutput->pExpr, name,
                                   sizeof(name));
  if (len < 0) {
    return len;
  }
  return tSimpleHashPut(pNames, name, (size_t)len, &pOutput->id,
                        sizeof(pOutput->id));
}

static int32_t indexJoinOutputCol(SJoinInputProps* pProps,
                                  SJoinOutputCol* pOutput) {
  uint8_t present = 1;
  int32_t code = tSimpleHashPut(pProps->pColIds, &pOutput->id,
                                sizeof(pOutput->id), &present,
                                sizeof(present));
  if (TSDB_CODE_SUCCESS == code) {
    code = indexJoinColumnName(pProps->pNames, pOutput);
  }
  return code;
}

static bool joinHasValidTimeType(const SJoinOutputCol* pCol) {
  return TSDB_DATA_TYPE_TIMESTAMP == pCol->type.type &&
         pCol->type.precision >= TSDB_TIME_PRECISION_MILLI &&
         pCol->type.precision <= TSDB_TIME_PRECISION_NANO;
}

static int32_t appendJoinOutputCol(SJoinInputProps* pProps,
                                   const SJoinOutputCol* pSource,
                                   EJoinInputSide side, bool nullable) {
  SJoinOutputCol output = *pSource;
  output.pExpr = NULL;
  output.outputIndex = (int32_t)taosArrayGetSize(pProps->pOutputCols);
  output.sourceSide = side;
  output.nullable = output.nullable || nullable;

  int32_t code = nodesCloneNode(pSource->pExpr, &output.pExpr);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (NULL == taosArrayPush(pProps->pOutputCols, &output)) {
    nodesDestroyNode(output.pExpr);
    return terrno;
  }

  SJoinOutputCol* pStored =
      taosArrayGet(pProps->pOutputCols, output.outputIndex);
  code = indexJoinOutputCol(pProps, pStored);
  if (TSDB_CODE_SUCCESS == code &&
      joinHasValidTimeType(pStored) &&
      NULL == taosArrayPush(pProps->pTimeCandidates, &pStored->id)) {
    code = terrno;
  }
  return code;
}

static bool resolveJoinColumn(SSHashObj* pNames,
                              const SColumnNode* pCol, SJoinColId* pId);
static EOrder resolveTemporalJoinInputOrder(const SLogicNode* pNode,
                                            SNode* pTime);
static SNode* temporalJoinTimeColumn(SNode* pExpr);

static bool joinColumnIdsEqual(const SJoinColId* pLeft,
                               const SJoinColId* pRight) {
  return pLeft->relationId == pRight->relationId &&
         pLeft->columnId == pRight->columnId;
}

static SJoinOutputCol* findJoinOutputCol(const SJoinInputProps* pProps,
                                        const SJoinColId* pId) {
  for (size_t i = 0; i < taosArrayGetSize(pProps->pOutputCols); ++i) {
    SJoinOutputCol* pCol = taosArrayGet(pProps->pOutputCols, i);
    if (joinColumnIdsEqual(&pCol->id, pId)) return pCol;
  }
  return NULL;
}

static SJoinOutputCol* resolveJoinOutput(const SJoinInputProps* pProps,
                                        SNode* pExpr) {
  SJoinColId id = {0};
  if (NULL == pProps || NULL == pExpr ||
      QUERY_NODE_COLUMN != nodeType(pExpr) ||
      !resolveJoinColumn(pProps->pNames, (SColumnNode*)pExpr, &id)) {
    return NULL;
  }
  SColumnNode* pRequired = (SColumnNode*)pExpr;
  for (size_t i = 0; i < taosArrayGetSize(pProps->pOutputCols); ++i) {
    SJoinOutputCol* pOutput = taosArrayGet(pProps->pOutputCols, i);
    SColumnNode* pCol = (SColumnNode*)pOutput->pExpr;
    if (joinColumnIdsEqual(&pOutput->id, &id) &&
        planJoinColumnNamesEqual(pCol, pRequired)) return pOutput;
  }
  return NULL;
}

static EOrder joinColumnOrder(const SJoinInputProps* pProps,
                              const SJoinColId* pId) {
  for (size_t i = 0; i < taosArrayGetSize(pProps->pOrderProps); ++i) {
    SJoinOrderProp* pOrder = taosArrayGet(pProps->pOrderProps, i);
    if (pOrder->global && joinColumnIdsEqual(&pOrder->id, pId)) {
      return pOrder->order;
    }
  }
  return TSDB_ORDER_NONE;
}

static int32_t appendJoinOrder(SJoinInputProps* pProps,
                               const SJoinColId* pId, EOrder order) {
  if (TSDB_ORDER_NONE == order) return TSDB_CODE_SUCCESS;
  SJoinOrderProp prop = {.id = *pId, .order = order, .global = true};
  return NULL == taosArrayPush(pProps->pOrderProps, &prop) ? terrno : 0;
}

static SJoinOutputCol* selectJoinTimeCandidate(
    const SJoinInputProps* pProps) {
  SJoinOutputCol* pFirst = NULL;
  for (size_t i = 0; i < taosArrayGetSize(pProps->pTimeCandidates); ++i) {
    SJoinColId* pId = taosArrayGet(pProps->pTimeCandidates, i);
    SJoinOutputCol* pCol = findJoinOutputCol(pProps, pId);
    if (NULL == pCol || !joinHasValidTimeType(pCol)) continue;
    if (NULL == pFirst) pFirst = pCol;
    // Time identity is independent of ordering; sort the selected key later.
    if (pCol->primaryTimestamp) {
      return pCol;
    }
  }
  return pFirst;
}

static int32_t compareJoinScanColumns(const void* pLeft,
                                      const void* pRight) {
  const SJoinOutputCol* pL = pLeft;
  const SJoinOutputCol* pR = pRight;
  return pL->id.columnId < pR->id.columnId ? -1 :
         pL->id.columnId > pR->id.columnId;
}

static int32_t createRelationInputProps(SJoinPropsStore* pStore,
                                        const SLogicNode* pNode,
                                        SJoinInputProps** ppProps) {
  SJoinInputProps* pProps = createJoinInputProps(pNode);
  if (NULL == pProps) return terrno;
  const SLogicNode* pChild = 1 == LIST_LENGTH(pNode->pChildren) ?
      (SLogicNode*)nodesListGetNode(pNode->pChildren, 0) : NULL;
  SJoinInputProps* pInput = NULL == pChild ? NULL :
      getJoinInputProps(pStore, pChild);
  bool project = QUERY_NODE_LOGIC_PLAN_PROJECT == nodeType(pNode);
  bool sort = QUERY_NODE_LOGIC_PLAN_SORT == nodeType(pNode);
  bool partition = QUERY_NODE_LOGIC_PLAN_PARTITION == nodeType(pNode);
  bool passthrough = sort || partition || nodeType(pNode) == QUERY_NODE_LOGIC_PLAN_SCALAR_CHECK ||
      (project && !((SProjectLogicNode*)pNode)->isSetOpProj);
  uint64_t relationId = pStore->nextRelationId++;
  uint64_t outputIndex = 1;
  int32_t code = TSDB_CODE_SUCCESS;
  SNode* pTarget = NULL;
  FOREACH(pTarget, pNode->pTargets) {
    if (QUERY_NODE_COLUMN != nodeType(pTarget)) continue;
    SColumnNode* pCol = (SColumnNode*)pTarget;
    SNode* pSourceExpr = pTarget;
    if (project) {
      pSourceExpr = NULL;
      SNode* pProjection = NULL;
      FOREACH(pProjection, ((SProjectLogicNode*)pNode)->pProjections) {
        if (isColRefExpr(pCol, (SExprNode*)pProjection)) {
          pSourceExpr = pProjection;
          break;
        }
      }
    }
    SJoinOutputCol* pSource = passthrough ?
        resolveJoinOutput(pInput, pSourceExpr) : NULL;
    SJoinOutputCol output = {
        .id = {.relationId = relationId, .columnId = outputIndex},
        .pExpr = pTarget,
        .type = pCol->node.resType,
        .nullable = true,
        .primaryTimestamp = pCol->isPrimTs,
    };
    if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode) ||
        QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == nodeType(pNode)) {
      output.id.columnId = (uint64_t)(int64_t)pCol->colId;
      output.primaryTimestamp =
          PRIMARYKEY_TIMESTAMP_COL_ID == pCol->colId;
      output.nullable = !output.primaryTimestamp;
      if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode) &&
          SCAN_TYPE_EXTERNAL == ((SScanLogicNode*)pNode)->scanType) {
        output.primaryTimestamp = pCol->isPrimTs;
        output.nullable = true;
      }
    } else if (NULL != pSource) {
      output.id = pSource->id;
      output.nullable = pSource->nullable;
      output.primaryTimestamp = pSource->primaryTimestamp ||
          (project && pCol->isPrimTs);
    }
    size_t numCandidates = taosArrayGetSize(pProps->pTimeCandidates);
    code = appendJoinOutputCol(pProps, &output, JOIN_INPUT_SIDE_NONE,
                               false);
    if (TSDB_CODE_SUCCESS != code) break;
    if (!project && NULL != pSource &&
        logicTreeHasJoin(pChild) &&
        taosArrayGetSize(pProps->pTimeCandidates) > numCandidates) {
      bool candidate = false;
      for (size_t i = 0;
           i < taosArrayGetSize(pInput->pTimeCandidates); ++i) {
        SJoinColId* pId = taosArrayGet(pInput->pTimeCandidates, i);
        if (joinColumnIdsEqual(pId, &pSource->id)) candidate = true;
      }
      if (!candidate) taosArrayPop(pProps->pTimeCandidates);
    }
    EOrder order = TSDB_ORDER_NONE;
    // Partition preserves column identity, but not global order.
    if (NULL != pSource && passthrough && !partition) {
      order = joinColumnOrder(pInput, &pSource->id);
    } else if (project && NULL == pSource) {
      order = resolveTemporalJoinInputOrder(pNode, pTarget);
    }
    if (sort) {
      SSortLogicNode* pSort = (SSortLogicNode*)pNode;
      SOrderByExprNode* pKey =
          (SOrderByExprNode*)nodesListGetNode(pSort->pSortKeys, 0);
      SJoinOutputCol* pKeyCol = NULL == pKey ? NULL :
          resolveJoinOutput(pInput, pKey->pExpr);
      order = !pSort->groupSort && NULL != pKeyCol &&
              joinColumnIdsEqual(&pKeyCol->id, &output.id) ?
              pKey->order : TSDB_ORDER_NONE;
    } else if (!passthrough) {
      order = resolveTemporalJoinInputOrder(pNode, pTarget);
    }
    code = appendJoinOrder(pProps, &output.id, order);
    if (TSDB_CODE_SUCCESS != code) break;
    ++outputIndex;
  }
  if (TSDB_CODE_SUCCESS == code &&
      QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode)) {
    taosArraySort(pProps->pOutputCols, compareJoinScanColumns);
    taosArrayClear(pProps->pTimeCandidates);
    for (size_t i = 0; i < taosArrayGetSize(pProps->pOutputCols); ++i) {
      SJoinOutputCol* pCol = taosArrayGet(pProps->pOutputCols, i);
      pCol->outputIndex = (int32_t)i;
      if (joinHasValidTimeType(pCol) &&
          NULL == taosArrayPush(pProps->pTimeCandidates, &pCol->id)) {
        code = terrno;
        break;
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = registerJoinInputProps(pStore, pProps);
  }
  if (TSDB_CODE_SUCCESS != code) destroyJoinInputProps(pProps);
  if (TSDB_CODE_SUCCESS == code) *ppProps = pProps;
  return code;
}

static bool joinMakesSideNullable(const SJoinLogicNode* pJoin,
                                  EJoinInputSide side) {
  if (IS_SEMI_JOIN(pJoin->subType)) return false;
  return JOIN_TYPE_FULL == pJoin->joinType ||
         (JOIN_TYPE_LEFT == pJoin->joinType &&
          JOIN_INPUT_SIDE_RIGHT == side) ||
         (JOIN_TYPE_RIGHT == pJoin->joinType &&
          JOIN_INPUT_SIDE_LEFT == side);
}

static int32_t copyJoinInputSide(SJoinInputProps* pProps,
                                 const SJoinInputProps* pInput,
                                 EJoinInputSide side, bool nullable) {
  size_t numCols = taosArrayGetSize(pInput->pOutputCols);
  for (size_t i = 0; i < numCols; ++i) {
    SJoinOutputCol* pCol = taosArrayGet(pInput->pOutputCols, i);
    int32_t code = appendJoinOutputCol(pProps, pCol, side, nullable);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t indexJoinInputNames(SJoinInputProps* pProps,
                                   const SJoinInputProps* pInput) {
  size_t numCols = taosArrayGetSize(pInput->pOutputCols);
  for (size_t i = 0; i < numCols; ++i) {
    SJoinOutputCol* pCol = taosArrayGet(pInput->pOutputCols, i);
    int32_t code = indexJoinColumnName(pProps->pInputNames, pCol);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static bool resolveJoinColumn(SSHashObj* pNames, const SColumnNode* pCol,
                              SJoinColId* pId) {
  char name[TSDB_TABLE_NAME_LEN + TSDB_COL_NAME_LEN + 2] = {0};
  int32_t len = makeJoinColumnName(pCol, name, sizeof(name));
  if (len < 0) {
    return false;
  }
  SJoinColId* pFound = tSimpleHashGet(pNames, name, (size_t)len);
  if (NULL == pFound) {
    return false;
  }
  *pId = *pFound;
  return true;
}

static int32_t indexMaterializedJoinTargets(SJoinInputProps* pProps,
                                            const SJoinLogicNode* pJoin) {
  uint8_t present = 1;
  SNode* pTarget = NULL;
  FOREACH(pTarget, pJoin->node.pTargets) {
    if (QUERY_NODE_COLUMN != nodeType(pTarget)) {
      continue;
    }
    SJoinColId id = {0};
    if (!resolveJoinColumn(pProps->pNames, (SColumnNode*)pTarget, &id)) {
      continue;
    }
    int32_t code = tSimpleHashPut(pProps->pMaterialized, &id, sizeof(id),
                                  &present, sizeof(present));
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t buildJoinInputProps(SJoinPropsStore* pStore,
                                   SLogicNode* pNode) {
  if (NULL != getJoinInputProps(pStore, pNode)) {
    return TSDB_CODE_SUCCESS;
  }

  SNode* pChildNode = NULL;
  FOREACH(pChildNode, pNode->pChildren) {
    int32_t code = buildJoinInputProps(pStore, (SLogicNode*)pChildNode);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  if (QUERY_NODE_LOGIC_PLAN_JOIN != nodeType(pNode)) {
    SJoinInputProps* pProps = NULL;
    return createRelationInputProps(pStore, pNode, &pProps);
  }

  SNodeList* pJoinInputs = NULL;
  int32_t inputCode = planGetJoinInputs(pNode->pChildren, QUERY_NODE_LOGIC_PLAN_GROUP_CACHE, &pJoinInputs);
  if (TSDB_CODE_SUCCESS != inputCode) {
    // The stable-table rewrite is the only valid one-child JOIN shape; all
    // other arities are malformed logical plans.
    return inputCode;
  }

  // Stable-table join optimization wraps GroupCache in a single-input Join.
  // Its output is a relation here; the real inputs are used by physical plan
  // creation, while join properties describe the rewritten output relation.
  if (pJoinInputs != pNode->pChildren) {
    SJoinInputProps* pProps = NULL;
    return createRelationInputProps(pStore, pNode, &pProps);
  }

  SJoinLogicNode* pJoin = (SJoinLogicNode*)pNode;
  SLogicNode* pInputs[2] = {
      (SLogicNode*)nodesListGetNode(pJoinInputs, 0),
      (SLogicNode*)nodesListGetNode(pJoinInputs, 1),
  };
  SJoinInputProps* pInputProps[2] = {NULL, NULL};
  int32_t code = TSDB_CODE_SUCCESS;
  for (int32_t i = 0; i < 2; ++i) {
    pInputProps[i] = getJoinInputProps(pStore, pInputs[i]);
    if (NULL == pInputProps[i]) {
      code = createRelationInputProps(pStore, pInputs[i],
                                      &pInputProps[i]);
    }
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  SJoinInputProps* pProps = createJoinInputProps(pNode);
  if (NULL == pProps) {
    return terrno;
  }
  for (int32_t i = 0; i < 2 && TSDB_CODE_SUCCESS == code; ++i) {
    EJoinInputSide side = 0 == i ? JOIN_INPUT_SIDE_LEFT
                                 : JOIN_INPUT_SIDE_RIGHT;
    code = indexJoinInputNames(pProps, pInputProps[i]);
    if (TSDB_CODE_SUCCESS == code) {
      code = copyJoinInputSide(pProps, pInputProps[i], side,
                               joinMakesSideNullable(pJoin, side));
    }
  }
  taosArrayClear(pProps->pTimeCandidates);
  bool temporal = IS_ASOF_JOIN(pJoin->subType) ||
                  IS_WINDOW_JOIN(pJoin->subType);
  int32_t driveSide = JOIN_TYPE_RIGHT == pJoin->joinType ? 1 : 0;
  SOperatorNode* pTimeCond = (SOperatorNode*)(
      NULL != pJoin->pPrimKeyEqCond ? pJoin->pPrimKeyEqCond :
                                    pJoin->addPrimEqCond);
  SJoinOutputCol* pDrive = NULL;
  if (temporal && NULL != pTimeCond &&
      QUERY_NODE_OPERATOR == nodeType(pTimeCond)) {
    SNode* pKey = 0 == driveSide ? pTimeCond->pLeft : pTimeCond->pRight;
    pDrive = resolveJoinOutput(pInputProps[driveSide],
                               asofJoinInputTimeColumn(pKey));
  }
  for (size_t i = 0; TSDB_CODE_SUCCESS == code &&
       i < taosArrayGetSize(pProps->pOutputCols); ++i) {
    SJoinOutputCol* pCol = taosArrayGet(pProps->pOutputCols, i);
    if (!joinHasValidTimeType(pCol)) continue;
    bool preserved = JOIN_TYPE_INNER == pJoin->joinType ||
        (JOIN_TYPE_LEFT == pJoin->joinType &&
         JOIN_INPUT_SIDE_LEFT == pCol->sourceSide) ||
        (JOIN_TYPE_RIGHT == pJoin->joinType &&
         JOIN_INPUT_SIDE_RIGHT == pCol->sourceSide);
    pCol->primaryTimestamp = pCol->primaryTimestamp &&
        (IS_SEMI_JOIN(pJoin->subType) || preserved);
    bool candidate = temporal ? NULL != pDrive &&
        joinColumnIdsEqual(&pDrive->id, &pCol->id) :
        (preserved || JOIN_TYPE_FULL == pJoin->joinType);
    if (candidate &&
        NULL == taosArrayPush(pProps->pTimeCandidates, &pCol->id)) {
      code = terrno;
      break;
    }
    if (temporal && candidate) {
      code = appendJoinOrder(pProps, &pCol->id,
                              joinColumnOrder(pInputProps[driveSide],
                                               &pCol->id));
    } else if (!temporal && JOIN_ALGO_MERGE == pJoin->joinAlgo &&
               preserved && JOIN_TYPE_FULL != pJoin->joinType &&
               NULL != pTimeCond &&
               QUERY_NODE_OPERATOR == nodeType(pTimeCond)) {
      int32_t side = JOIN_INPUT_SIDE_LEFT == pCol->sourceSide ? 0 : 1;
      SNode* pKey = 0 == side ? pTimeCond->pLeft : pTimeCond->pRight;
      SJoinOutputCol* pKeyCol = resolveJoinOutput(pInputProps[side], pKey);
      if (NULL != pKeyCol &&
          joinColumnIdsEqual(&pKeyCol->id, &pCol->id)) {
        code = appendJoinOrder(pProps, &pCol->id,
                                joinColumnOrder(pInputProps[side],
                                                 &pCol->id));
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = indexMaterializedJoinTargets(pProps, pJoin);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = registerJoinInputProps(pStore, pProps);
  }
  if (TSDB_CODE_SUCCESS != code) {
    destroyJoinInputProps(pProps);
  }
  return code;
}

static bool joinInputContainsId(const SJoinInputProps* pProps,
                                const SJoinColId* pId) {
  return NULL != pProps &&
         NULL != tSimpleHashGet(pProps->pColIds, pId, sizeof(*pId));
}

static int32_t appendRequiredJoinTarget(SJoinInputProps* pProps,
                                        SJoinLogicNode* pJoin,
                                        const SColumnNode* pRequired,
                                        const SJoinColId* pId) {
  if (NULL != tSimpleHashGet(pProps->pMaterialized, pId, sizeof(*pId))) {
    SNode* pTarget = NULL;
    FOREACH(pTarget, pJoin->node.pTargets) {
      SColumnNode* pCol = (SColumnNode*)pTarget;
      if (0 == strcmp(pCol->tableAlias, pRequired->tableAlias) &&
          0 == strcmp(pCol->colName, pRequired->colName)) return 0;
    }
  }

  SNode* pNew = NULL;
  int32_t code = nodesCloneNode((const SNode*)pRequired, &pNew);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pJoin->node.pTargets, pNew);
    pNew = NULL;
  }
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(pNew);
    return code;
  }

  uint8_t present = 1;
  return tSimpleHashPut(pProps->pMaterialized, pId, sizeof(*pId),
                        &present, sizeof(present));
}

static int32_t collectJoinConditionColumns(SJoinLogicNode* pJoin,
                                           SNodeList** ppColumns) {
  SNode* pExprs[] = {
      pJoin->node.pConditions, pJoin->pWindowOffset, pJoin->pJLimit,
      pJoin->addPrimEqCond, pJoin->pPrimKeyEqCond, pJoin->pFullOnCond,
  };
  return nodesCollectColumnsFromMultiNodes(
      pExprs, (int32_t)(sizeof(pExprs) / sizeof(pExprs[0])), NULL,
      COLLECT_COL_TYPE_ALL, ppColumns);
}

static int32_t propagateRequiredJoinColumns(
    SJoinPropsStore* pStore, SJoinLogicNode* pJoin, SNodeList* pRequired,
    SSHashObj* pNames) {
  SNode* pRequiredNode = NULL;
  FOREACH(pRequiredNode, pRequired) {
    if (QUERY_NODE_COLUMN != nodeType(pRequiredNode)) {
      continue;
    }

    SColumnNode* pRequiredCol = (SColumnNode*)pRequiredNode;
    SJoinColId id = {0};
    if (!resolveJoinColumn(pNames, pRequiredCol, &id)) {
      planError("QID:0x%" PRIx64 ", JOIN input column %s.%s is not "
                "published by either direct input",
                pStore->queryId, pRequiredCol->tableAlias,
                pRequiredCol->colName);
      return TSDB_CODE_PLAN_SLOT_NOT_FOUND;
    }

    bool found = false;
    SNode* pChildNode = NULL;
    FOREACH(pChildNode, pJoin->node.pChildren) {
      SJoinInputProps* pChildProps =
          getJoinInputProps(pStore, (SLogicNode*)pChildNode);
      if (NULL == pChildProps) {
        planError("QID:0x%" PRIx64 ", JOIN direct input %p has no "
                  "input properties",
                  pStore->queryId, pChildNode);
        return TSDB_CODE_PLAN_INTERNAL_ERROR;
      }
      if (!joinInputContainsId(pChildProps, &id)) {
        continue;
      }

      found = true;
      if (QUERY_NODE_LOGIC_PLAN_JOIN == nodeType(pChildNode)) {
        int32_t code = appendRequiredJoinTarget(
            pChildProps, (SJoinLogicNode*)pChildNode, pRequiredCol, &id);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
      }
      break;
    }
    if (!found) {
      planError("QID:0x%" PRIx64 ", JOIN input column %s.%s with "
                "stable id (%" PRIu64 ", %" PRIu64 ") has no direct input",
                pStore->queryId, pRequiredCol->tableAlias,
                pRequiredCol->colName, id.relationId, id.columnId);
      return TSDB_CODE_PLAN_SLOT_NOT_FOUND;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t propagateCurrentJoinRequiredColumns(
    SJoinPropsStore* pStore, SJoinLogicNode* pJoin) {
  bool hasJoinInput = false;
  SNode* pInputNode = NULL;
  FOREACH(pInputNode, pJoin->node.pChildren) {
    if (QUERY_NODE_LOGIC_PLAN_JOIN == nodeType(pInputNode)) {
      hasJoinInput = true;
      break;
    }
  }
  if (!hasJoinInput) {
    return TSDB_CODE_SUCCESS;
  }

  SJoinInputProps* pProps = getJoinInputProps(pStore, &pJoin->node);
  if (NULL == pProps) {
    planError("QID:0x%" PRIx64 ", JOIN %p has no input properties",
              pStore->queryId, pJoin);
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  if (IS_ASOF_JOIN(pJoin->subType) || IS_WINDOW_JOIN(pJoin->subType)) {
    SNode* pChildNode = NULL;
    FOREACH(pChildNode, pJoin->node.pChildren) {
      if (QUERY_NODE_LOGIC_PLAN_JOIN != nodeType(pChildNode)) continue;
      SJoinInputProps* pInput =
          getJoinInputProps(pStore, (SLogicNode*)pChildNode);
      for (size_t i = 0; i < taosArrayGetSize(pInput->pOutputCols); ++i) {
        SJoinOutputCol* pCol = taosArrayGet(pInput->pOutputCols, i);
        if (TSDB_DATA_TYPE_TIMESTAMP != pCol->type.type) continue;
        PLAN_ERR_RET(appendRequiredJoinTarget(
            pInput, (SJoinLogicNode*)pChildNode,
            (SColumnNode*)pCol->pExpr, &pCol->id));
      }
    }
  }

  int32_t code = propagateRequiredJoinColumns(
      pStore, pJoin, pJoin->node.pTargets, pProps->pNames);
  SNodeList* pConditionCols = NULL;
  if (TSDB_CODE_SUCCESS == code) {
    code = collectJoinConditionColumns(pJoin, &pConditionCols);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = propagateRequiredJoinColumns(
        pStore, pJoin, pConditionCols, pProps->pInputNames);
  }
  nodesDestroyList(pConditionCols);
  return code;
}

static int32_t propagateJoinRequiredColumns(SJoinPropsStore* pStore,
                                            SLogicNode* pNode) {
  if (QUERY_NODE_LOGIC_PLAN_JOIN == nodeType(pNode)) {
    int32_t code = propagateCurrentJoinRequiredColumns(
        pStore, (SJoinLogicNode*)pNode);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }

  SNode* pChildNode = NULL;
  FOREACH(pChildNode, pNode->pChildren) {
    int32_t code = propagateJoinRequiredColumns(
        pStore, (SLogicNode*)pChildNode);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

typedef enum EStreamExtJoinKey {
  STREAM_EXT_JOIN_KEY_NONE = 0,
  STREAM_EXT_JOIN_KEY_TWSTART,
  STREAM_EXT_JOIN_KEY_TWEND,
} EStreamExtJoinKey;

typedef enum EStreamExtPredicateClass {
  STREAM_EXT_PREDICATE_TIME_RANGE,
  STREAM_EXT_PREDICATE_ROW,
  STREAM_EXT_PREDICATE_WINDOW_CONSTANT,
  STREAM_EXT_PREDICATE_UNSUPPORTED,
} EStreamExtPredicateClass;

typedef struct SStreamExtJoinCondInfo {
  EStreamExtJoinKey timeKey;
  uint8_t           keyPrecision;
  bool              hasTimeEquality;
  int32_t           ordinaryEqualityNum;
} SStreamExtJoinCondInfo;

static bool              streamExtJoinSourceIsSafe(const SPlanStreamContext* pStreamCxt, SNode* pTable);
static bool              streamExtJoinTableIsSafe(const SPlanStreamContext* pStreamCxt, SJoinTableNode* pJoinTable);
static EStreamExtJoinKey streamExtJoinTableKeyType(
    const SPlanStreamContext* pStreamCxt, SJoinTableNode* pJoinTable,
    uint8_t* pPrecision);
static int32_t           conditionHasPlaceHolder(SNode* pNode, bool* pHasPlaceHolder);
static bool    streamDirectBaseTableIsBroadcastSafe(const SPlanStreamContext* pStreamCxt, SSelectStmt* pSelect,
                                                    bool allowGroupStaticDimensionFilter);
static int32_t streamExtractWindowConditions(SNode* pWhere, SNode** pConditions);
static int32_t streamRemoveWindowConditions(SLogicNode* pRoot);

static bool streamExtJoinExprNameMatches(const SExprNode* pExpr, const char* pColName) {
  if (NULL == pExpr || NULL == pColName) {
    return false;
  }

  return ('\0' != pExpr->aliasName[0] && 0 == strcasecmp(pExpr->aliasName, pColName)) ||
         ('\0' != pExpr->userAlias[0] && 0 == strcasecmp(pExpr->userAlias, pColName));
}

static EStreamExtJoinKey streamExtJoinExprKeyType(SNode* pNode) {
  if (NULL == pNode) {
    return STREAM_EXT_JOIN_KEY_NONE;
  }

  if (QUERY_NODE_FUNCTION == nodeType(pNode)) {
    SFunctionNode* pFunc = (SFunctionNode*)pNode;
    if (!streamWindowPlaceholderIsCurrent(pFunc)) {
      return STREAM_EXT_JOIN_KEY_NONE;
    }
    if (FUNCTION_TYPE_TWSTART == pFunc->funcType) {
      return STREAM_EXT_JOIN_KEY_TWSTART;
    }
    if (FUNCTION_TYPE_TWEND == pFunc->funcType) {
      return STREAM_EXT_JOIN_KEY_TWEND;
    }
  } else if (QUERY_NODE_COLUMN == nodeType(pNode)) {
    SColumnNode* pCol = (SColumnNode*)pNode;
    if (COLUMN_TYPE_WINDOW_START == pCol->colType) {
      return STREAM_EXT_JOIN_KEY_TWSTART;
    }
    if (COLUMN_TYPE_WINDOW_END == pCol->colType) {
      return STREAM_EXT_JOIN_KEY_TWEND;
    }
  }

  return STREAM_EXT_JOIN_KEY_NONE;
}

static EStreamExtJoinKey streamExtJoinGetProjectedKey(SSelectStmt* pSelect, const char* pColName) {
  if (NULL == pSelect || NULL == pColName) {
    return STREAM_EXT_JOIN_KEY_NONE;
  }

  SNode* pProj = NULL;
  FOREACH(pProj, pSelect->pProjectionList) {
    if (streamExtJoinExprNameMatches((SExprNode*)pProj, pColName)) {
      return streamExtJoinExprKeyType(pProj);
    }
  }

  return STREAM_EXT_JOIN_KEY_NONE;
}

static bool streamExtJoinSubquerySourceIsSupported(const SPlanStreamContext* pStreamCxt, STempTableNode* pTable) {
  if (NULL == pTable || NULL == pTable->pSubquery || QUERY_NODE_SELECT_STMT != nodeType(pTable->pSubquery)) {
    return false;
  }

  SSelectStmt* pSelect = (SSelectStmt*)pTable->pSubquery;
  if (pSelect->hasAggFuncs && !pSelect->joinContains && NULL != pSelect->pFromTable) {
    return true;
  }

  return streamDirectBaseTableIsBroadcastSafe(pStreamCxt, pSelect, true);
}

static EStreamExtJoinKey streamExtJoinFindKeyInSource(const SPlanStreamContext* pStreamCxt, SNode* pTable,
                                                      const SColumnNode* pCol) {
  if (NULL == pTable || NULL == pCol) {
    return STREAM_EXT_JOIN_KEY_NONE;
  }

  switch (nodeType(pTable)) {
    case QUERY_NODE_TEMP_TABLE: {
      STempTableNode* pTemp = (STempTableNode*)pTable;
      if (!streamExtJoinSubquerySourceIsSupported(pStreamCxt, pTemp) ||
          0 != strcasecmp(pTemp->table.tableAlias, pCol->tableAlias)) {
        return STREAM_EXT_JOIN_KEY_NONE;
      }
      return streamExtJoinGetProjectedKey((SSelectStmt*)pTemp->pSubquery, pCol->colName);
    }
    case QUERY_NODE_JOIN_TABLE: {
      SJoinTableNode*   pJoin = (SJoinTableNode*)pTable;
      EStreamExtJoinKey key = streamExtJoinFindKeyInSource(pStreamCxt, pJoin->pLeft, pCol);
      if (STREAM_EXT_JOIN_KEY_NONE != key) {
        return key;
      }
      return streamExtJoinFindKeyInSource(pStreamCxt, pJoin->pRight, pCol);
    }
    default:
      return STREAM_EXT_JOIN_KEY_NONE;
  }
}

static EStreamExtJoinKey streamExtJoinEqCondKeyType(const SPlanStreamContext* pStreamCxt, SJoinTableNode* pJoinTable,
                                                    SOperatorNode* pOp) {
  if (NULL == pJoinTable || NULL == pOp || OP_TYPE_EQUAL != pOp->opType || QUERY_NODE_COLUMN != nodeType(pOp->pLeft) ||
      QUERY_NODE_COLUMN != nodeType(pOp->pRight)) {
    return STREAM_EXT_JOIN_KEY_NONE;
  }

  SColumnNode*      pLeftCol = (SColumnNode*)pOp->pLeft;
  SColumnNode*      pRightCol = (SColumnNode*)pOp->pRight;
  EStreamExtJoinKey leftKey = streamExtJoinFindKeyInSource(pStreamCxt, pJoinTable->pLeft, pLeftCol);
  EStreamExtJoinKey rightKey = streamExtJoinFindKeyInSource(pStreamCxt, pJoinTable->pRight, pRightCol);
  if (STREAM_EXT_JOIN_KEY_NONE != leftKey && leftKey == rightKey) {
    return leftKey;
  }

  leftKey = streamExtJoinFindKeyInSource(pStreamCxt, pJoinTable->pRight, pLeftCol);
  rightKey = streamExtJoinFindKeyInSource(pStreamCxt, pJoinTable->pLeft, pRightCol);
  return STREAM_EXT_JOIN_KEY_NONE != leftKey && leftKey == rightKey ? leftKey : STREAM_EXT_JOIN_KEY_NONE;
}

static bool streamExtJoinSourceContainsColumn(SNode* pTable, const SColumnNode* pCol) {
  if (NULL == pTable || NULL == pCol) {
    return false;
  }

  switch (nodeType(pTable)) {
    case QUERY_NODE_TEMP_TABLE:
      return 0 == strcasecmp(((STempTableNode*)pTable)->table.tableAlias, pCol->tableAlias);
    case QUERY_NODE_JOIN_TABLE: {
      SJoinTableNode* pJoin = (SJoinTableNode*)pTable;
      return streamExtJoinSourceContainsColumn(pJoin->pLeft, pCol) ||
             streamExtJoinSourceContainsColumn(pJoin->pRight, pCol);
    }
    default:
      return false;
  }
}

static bool streamExtJoinCollectCond(const SPlanStreamContext* pStreamCxt, SJoinTableNode* pJoinTable, SNode* pCond,
                                     SStreamExtJoinCondInfo* pInfo) {
  if (NULL == pCond || NULL == pInfo) {
    return false;
  }

  if (QUERY_NODE_LOGIC_CONDITION == nodeType(pCond)) {
    SLogicConditionNode* pLogic = (SLogicConditionNode*)pCond;
    if (LOGIC_COND_TYPE_AND != pLogic->condType || 0 == LIST_LENGTH(pLogic->pParameterList)) {
      return false;
    }
    SNode* pParam = NULL;
    FOREACH(pParam, pLogic->pParameterList) {
      if (!streamExtJoinCollectCond(pStreamCxt, pJoinTable, pParam, pInfo)) {
        return false;
      }
    }
    return true;
  }

  if (QUERY_NODE_OPERATOR != nodeType(pCond)) {
    return false;
  }
  SOperatorNode* pOp = (SOperatorNode*)pCond;
  if (OP_TYPE_EQUAL != pOp->opType || QUERY_NODE_COLUMN != nodeType(pOp->pLeft) ||
      QUERY_NODE_COLUMN != nodeType(pOp->pRight)) {
    return false;
  }

  EStreamExtJoinKey key = streamExtJoinEqCondKeyType(pStreamCxt, pJoinTable, pOp);
  if (STREAM_EXT_JOIN_KEY_NONE != key) {
    if (pInfo->hasTimeEquality && pInfo->timeKey != key) {
      return false;
    }
    pInfo->timeKey = key;
    pInfo->keyPrecision = ((SColumnNode*)pOp->pLeft)->node.resType.precision;
    pInfo->hasTimeEquality = true;
    return true;
  }

  SColumnNode* pLeftCol = (SColumnNode*)pOp->pLeft;
  SColumnNode* pRightCol = (SColumnNode*)pOp->pRight;
  if (STREAM_EXT_JOIN_KEY_NONE != streamExtJoinFindKeyInSource(pStreamCxt, pJoinTable->pLeft, pLeftCol) ||
      STREAM_EXT_JOIN_KEY_NONE != streamExtJoinFindKeyInSource(pStreamCxt, pJoinTable->pRight, pLeftCol) ||
      STREAM_EXT_JOIN_KEY_NONE != streamExtJoinFindKeyInSource(pStreamCxt, pJoinTable->pLeft, pRightCol) ||
      STREAM_EXT_JOIN_KEY_NONE != streamExtJoinFindKeyInSource(pStreamCxt, pJoinTable->pRight, pRightCol)) {
    return false;
  }
  bool crossSides = (streamExtJoinSourceContainsColumn(pJoinTable->pLeft, pLeftCol) &&
                     streamExtJoinSourceContainsColumn(pJoinTable->pRight, pRightCol)) ||
                    (streamExtJoinSourceContainsColumn(pJoinTable->pRight, pLeftCol) &&
                     streamExtJoinSourceContainsColumn(pJoinTable->pLeft, pRightCol));
  if (!crossSides) {
    return false;
  }

  ++pInfo->ordinaryEqualityNum;
  return true;
}

static bool streamExtJoinSourceIsSafe(const SPlanStreamContext* pStreamCxt, SNode* pTable) {
  if (NULL == pTable) {
    return false;
  }

  switch (nodeType(pTable)) {
    case QUERY_NODE_TEMP_TABLE:
      return streamExtJoinSubquerySourceIsSupported(pStreamCxt, (STempTableNode*)pTable);
    case QUERY_NODE_JOIN_TABLE:
      return streamExtJoinTableIsSafe(pStreamCxt, (SJoinTableNode*)pTable);
    default:
      return false;
  }
}

static bool streamExtJoinTableIsSafe(const SPlanStreamContext* pStreamCxt, SJoinTableNode* pJoinTable) {
  return STREAM_EXT_JOIN_KEY_NONE !=
         streamExtJoinTableKeyType(pStreamCxt, pJoinTable, NULL);
}

static EStreamExtJoinKey streamExtJoinTableKeyType(
    const SPlanStreamContext* pStreamCxt, SJoinTableNode* pJoinTable,
    uint8_t* pPrecision) {
  if (NULL == pJoinTable || JOIN_TYPE_INNER != pJoinTable->joinType || JOIN_STYPE_NONE != pJoinTable->subType ||
      !streamExtJoinSourceIsSafe(pStreamCxt, pJoinTable->pLeft) ||
      !streamExtJoinSourceIsSafe(pStreamCxt, pJoinTable->pRight)) {
    return STREAM_EXT_JOIN_KEY_NONE;
  }

  SStreamExtJoinCondInfo info = {0};
  if (!streamExtJoinCollectCond(pStreamCxt, pJoinTable, pJoinTable->pOnCond, &info) || !info.hasTimeEquality) {
    return STREAM_EXT_JOIN_KEY_NONE;
  }
  if (pPrecision) {
    *pPrecision = info.keyPrecision;
  }
  return info.timeKey;
}

static bool streamExternalWindowHasOrderedTwstartProjection(SNode* pTable) {
  if (NULL == pTable || QUERY_NODE_TEMP_TABLE != nodeType(pTable)) {
    return false;
  }

  SNode* pSubquery = ((STempTableNode*)pTable)->pSubquery;
  if (NULL == pSubquery || QUERY_NODE_SELECT_STMT != nodeType(pSubquery)) {
    return false;
  }

  SSelectStmt* pSelect = (SSelectStmt*)pSubquery;
  if (NULL == pSelect->pWindow || QUERY_NODE_EXTERNAL_WINDOW != nodeType(pSelect->pWindow) ||
      hasExternalWindowDerivedFromSubquery(pSelect) || NULL == pSelect->pOrderByList ||
      0 == LIST_LENGTH(pSelect->pOrderByList)) {
    return false;
  }

  SOrderByExprNode* pOrder = (SOrderByExprNode*)nodesListGetNode(pSelect->pOrderByList, 0);
  if (NULL == pOrder || QUERY_NODE_COLUMN != nodeType(pOrder->pExpr)) {
    return false;
  }

  SColumnNode* pOrderCol = (SColumnNode*)pOrder->pExpr;
  SNode*       pProjection = NULL;
  FOREACH(pProjection, pSelect->pProjectionList) {
    SExprNode* pExpr = (SExprNode*)pProjection;
    if (!streamExtJoinExprNameMatches(pExpr, pOrderCol->colName)) {
      continue;
    }
    if (QUERY_NODE_FUNCTION == nodeType(pProjection)) {
      return FUNCTION_TYPE_TWSTART == ((SFunctionNode*)pProjection)->funcType;
    }
    return QUERY_NODE_COLUMN == nodeType(pProjection) &&
           COLUMN_TYPE_WINDOW_START == ((SColumnNode*)pProjection)->colType;
  }
  return false;
}

static bool asofEqualityPreservesNullTime(const SJoinLogicNode* pJoin,
                                          const SOperatorNode* pCond,
                                          int32_t input) {
  return IS_ASOF_JOIN(pJoin->subType) && OP_TYPE_EQUAL == pCond->opType &&
         (JOIN_TYPE_LEFT == pJoin->joinType ? 0 == input : 1 == input);
}

static int32_t addTemporalJoinNullFilter(SLogicNode* pChild,
                                         SNode* pTimeExpr) {
  SNode* pFilterNode = NULL;
  int32_t code = planCreateIsNotNullCond(pTimeExpr, &pFilterNode);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesMergeNode(&pChild->pConditions, &pFilterNode);
  }
  nodesDestroyNode(pFilterNode);
  return code;
}

static SNode* temporalJoinTimeColumn(SNode* pExpr) {
  if (QUERY_NODE_FUNCTION == nodeType(pExpr) &&
      FUNCTION_TYPE_TIMESTAMP_SCALE == ((SFunctionNode*)pExpr)->funcType) {
    return nodesListGetNode(((SFunctionNode*)pExpr)->pParameterList, 0);
  }
  return pExpr;
}

SNode* asofJoinInputTimeColumn(SNode* pExpr) {
  while (QUERY_NODE_FUNCTION == nodeType(pExpr)) {
    SFunctionNode* pFunc = (SFunctionNode*)pExpr;
    if (FUNCTION_TYPE_TIMESTAMP_SCALE != pFunc->funcType &&
        FUNCTION_TYPE_TIMETRUNCATE != pFunc->funcType) {
      break;
    }
    pExpr = nodesListGetNode(pFunc->pParameterList, 0);
  }
  return pExpr;
}

static bool temporalJoinNeedsNullFilter(SNode* pTable, SNode* pTime) {
  if (QUERY_NODE_TEMP_TABLE == nodeType(pTable)) return true;
  if (QUERY_NODE_REAL_TABLE == nodeType(pTable) &&
      NULL == ((SRealTableNode*)pTable)->pExtTableNode) {
    pTime = temporalJoinTimeColumn(pTime);
  }
  return !isPrimaryKeyImpl(pTime);
}

static EOrder resolveTemporalJoinInputOrder(const SLogicNode* pNode,
                                            SNode* pTime) {
  pTime = temporalJoinTimeColumn(pTime);
  if (QUERY_NODE_LOGIC_PLAN_PROJECT == nodeType(pNode) &&
      !((SProjectLogicNode*)pNode)->isSetOpProj &&
      1 == LIST_LENGTH(pNode->pChildren) &&
      QUERY_NODE_COLUMN == nodeType(pTime)) {
    SNode* pExpr = NULL;
    FOREACH(pExpr, ((SProjectLogicNode*)pNode)->pProjections) {
      if (isColRefExpr((SColumnNode*)pTime, (SExprNode*)pExpr)) {
        return resolveTemporalJoinInputOrder(
            (SLogicNode*)nodesListGetNode(pNode->pChildren, 0), pExpr);
      }
    }
  } else if (QUERY_NODE_LOGIC_PLAN_SORT == nodeType(pNode)) {
    SSortLogicNode* pSort = (SSortLogicNode*)pNode;
    SOrderByExprNode* pKey =
        (SOrderByExprNode*)nodesListGetNode(pSort->pSortKeys, 0);
    if (!pSort->groupSort && NULL != pKey &&
        nodesEqualNode(temporalJoinTimeColumn(pKey->pExpr), pTime)) {
      return pKey->order;
    }
  } else if (QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == nodeType(pNode) &&
             QUERY_NODE_COLUMN == nodeType(pTime) &&
             PRIMARYKEY_TIMESTAMP_COL_ID == ((SColumnNode*)pTime)->colId) {
    int8_t tableType = ((SVirtualScanLogicNode*)pNode)->tableType;
    if (TSDB_VIRTUAL_NORMAL_TABLE == tableType ||
        TSDB_VIRTUAL_CHILD_TABLE == tableType) {
      // A single virtual table merges its source timestamps in ASC order.
      return ORDER_ASC;
    }
  } else if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode) &&
             QUERY_NODE_COLUMN == nodeType(pTime) &&
             PRIMARYKEY_TIMESTAMP_COL_ID == ((SColumnNode*)pTime)->colId &&
             DATA_ORDER_LEVEL_GLOBAL == pNode->resultDataOrder) {
    SScanLogicNode* pScan = (SScanLogicNode*)pNode;
    if (SCAN_TYPE_TABLE == pScan->scanType ||
        SCAN_TYPE_TABLE_MERGE == pScan->scanType) {
      return pScan->scanSeq[0] > 0 ? ORDER_ASC : ORDER_DESC;
    }
  }
  return TSDB_ORDER_NONE;
}

static bool temporalJoinCanOrderScan(SLogicNode* pNode, SNode* pTime) {
  pTime = temporalJoinTimeColumn(pTime);
  if (QUERY_NODE_LOGIC_PLAN_SCAN != nodeType(pNode) ||
      QUERY_NODE_COLUMN != nodeType(pTime) ||
      PRIMARYKEY_TIMESTAMP_COL_ID != ((SColumnNode*)pTime)->colId) {
    return false;
  }
  SScanLogicNode* pScan = (SScanLogicNode*)pNode;
  // Trigger-row cache readers always return ASC; scanSeq cannot reverse them.
  return SP_PARTITION_ROWS != pScan->placeholderType &&
         (SCAN_TYPE_TABLE == pScan->scanType ||
          SCAN_TYPE_TABLE_MERGE == pScan->scanType) &&
         NULL == pNode->pLimit && NULL == pNode->pSlimit &&
         NULL == pScan->pGroupTags && !scanIsSmallDataScanSortHinted(pScan) &&
         pScan->scanSeq[0] <= 1 && pScan->scanSeq[1] <= 1;
}

static bool temporalJoinHasPrimaryTime(SLogicNode* pNode, SNode* pTime) {
  if (QUERY_NODE_COLUMN != nodeType(pTime)) return false;

  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode) ||
      QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == nodeType(pNode)) {
    return PRIMARYKEY_TIMESTAMP_COL_ID == ((SColumnNode*)pTime)->colId &&
           isPrimaryKeyImpl(pTime);
  }
  if (1 != LIST_LENGTH(pNode->pChildren)) return false;

  SLogicNode* pChild = (SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
  if (QUERY_NODE_LOGIC_PLAN_PROJECT == nodeType(pNode)) {
    if (((SProjectLogicNode*)pNode)->isSetOpProj) return false;
    SNode* pExpr = NULL;
    FOREACH(pExpr, ((SProjectLogicNode*)pNode)->pProjections) {
      if (isColRefExpr((SColumnNode*)pTime, (SExprNode*)pExpr)) {
        return temporalJoinHasPrimaryTime(pChild, pExpr);
      }
    }
  } else if (QUERY_NODE_LOGIC_PLAN_SORT == nodeType(pNode)) {
    return temporalJoinHasPrimaryTime(pChild, pTime);
  }
  return false;
}

static void setTemporalJoinInputPrimaryOrder(SLogicNode* pNode, EOrder order) {
  // Effective-time order alone must not advertise physical-ts order.
  pNode->outputTsOrder = order;
  pNode->resultDataOrder = TSDB_ORDER_NONE == order ?
      DATA_ORDER_LEVEL_NONE : DATA_ORDER_LEVEL_GLOBAL;
  if (QUERY_NODE_LOGIC_PLAN_PROJECT == nodeType(pNode) &&
      !((SProjectLogicNode*)pNode)->isSetOpProj &&
      1 == LIST_LENGTH(pNode->pChildren)) {
    setTemporalJoinInputPrimaryOrder(
        (SLogicNode*)nodesListGetNode(pNode->pChildren, 0), order);
  }
}

static int32_t alignTemporalJoinInputs(SJoinLogicNode* pJoin,
                                       SJoinPropsStore* pStore) {
  if (!IS_ASOF_JOIN(pJoin->subType) && !IS_WINDOW_JOIN(pJoin->subType)) {
    return TSDB_CODE_SUCCESS;
  }
  SOperatorNode* pCond = (SOperatorNode*)planGetTemporalJoinTimeCond(pJoin);
  if (NULL == pCond) return TSDB_CODE_SUCCESS;
  if (QUERY_NODE_OPERATOR != nodeType(pCond) ||
      NULL == pCond->pLeft || NULL == pCond->pRight ||
      2 != LIST_LENGTH(pJoin->node.pChildren)) {
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }
  SNode* pKeys[2] = {pCond->pLeft, pCond->pRight};
  if (NULL != pJoin->pPrimKeyEqCond) {
    pKeys[0] = asofJoinInputTimeColumn(pKeys[0]);
    pKeys[1] = asofJoinInputTimeColumn(pKeys[1]);
  }
  EOrder orders[2];
  bool flexible[2];
  bool primaryTime[2];
  for (int32_t i = 0; i < 2; ++i) {
    SLogicNode* pChild =
        (SLogicNode*)nodesListGetNode(pJoin->node.pChildren, i);
    flexible[i] = temporalJoinCanOrderScan(pChild, pKeys[i]);
    orders[i] = flexible[i] ? TSDB_ORDER_NONE :
                resolveTemporalJoinInputOrder(pChild, pKeys[i]);
    if (NULL != pStore && !flexible[i]) {
      SJoinInputProps* pProps = getJoinInputProps(pStore, pChild);
      SJoinOutputCol* pCol = resolveJoinOutput(pProps,
                                               temporalJoinTimeColumn(
                                                   pKeys[i]));
      if (NULL != pCol) orders[i] = joinColumnOrder(pProps, &pCol->id);
    }
    primaryTime[i] = temporalJoinHasPrimaryTime(pChild, pKeys[i]);
  }
  EOrder order = ORDER_ASC;
  if (ORDER_ASC != orders[0] && ORDER_ASC != orders[1] &&
      (ORDER_DESC == orders[0] || ORDER_DESC == orders[1])) {
    order = ORDER_DESC;
  }
  for (int32_t i = 0; i < 2; ++i) {
    SListCell* pCell = nodesListGetCell(pJoin->node.pChildren, i);
    SLogicNode* pChild = (SLogicNode*)pCell->pNode;
    if (TSDB_ORDER_NONE != orders[i]) {
      setTemporalJoinInputPrimaryOrder(
          pChild, primaryTime[i] ? orders[i] : TSDB_ORDER_NONE);
    }
    if (flexible[i]) {
      // A scan we may re-read in either direction: no sort needed, and its
      // order was left unresolved above.
      SScanLogicNode* pScan = (SScanLogicNode*)pChild;
      pScan->scanSeq[0] = ORDER_ASC == order;
      pScan->scanSeq[1] = ORDER_DESC == order;
      pScan->sortPrimaryKey = true;
      pChild->outputTsOrder = order;
      if (TSDB_SUPER_TABLE == pScan->tableType) {
        planPromoteScanToTableMerge(pScan, DATA_ORDER_LEVEL_GLOBAL,
                                    DATA_ORDER_LEVEL_GLOBAL);
      }
      if (NULL != pStore) {
        SJoinInputProps* pProps = getJoinInputProps(pStore, pChild);
        SJoinOutputCol* pCol = resolveJoinOutput(pProps,
                                                 temporalJoinTimeColumn(
                                                     pKeys[i]));
        taosArrayClear(pProps->pOrderProps);
        if (NULL != pCol) {
          PLAN_ERR_RET(appendJoinOrder(pProps, &pCol->id, order));
        }
      }
    } else if (orders[i] != order) {
      SLogicNode* pSort = NULL;
      int32_t code = planCreateJoinInputSort(pChild, pKeys[i], order, &pSort);
      if (TSDB_CODE_SUCCESS != code) return code;
      pSort->precision = pChild->precision;
      pSort->inputTsOrder = pChild->outputTsOrder;
      pSort->requireDataOrder = DATA_ORDER_LEVEL_NONE;
      setTemporalJoinInputPrimaryOrder(
          pSort, primaryTime[i] ? order : TSDB_ORDER_NONE);
      bool groupSort = pJoin->grpJoin;
      pSort->groupAction = groupSort ? GROUP_ACTION_KEEP : GROUP_ACTION_CLEAR;
      if (groupSort && primaryTime[i]) {
        pSort->resultDataOrder = DATA_ORDER_LEVEL_IN_GROUP;
      }
      ((SSortLogicNode*)pSort)->groupSort = groupSort;
      // Keep the complete subquery below this corrective sort, including
      // its original ordering, row limits and order-sensitive calculations.
      ((SSortLogicNode*)pSort)->joinInputSort = true;
      pSort->pParent = (SLogicNode*)pJoin;
      pCell->pNode = (SNode*)pSort;
    }
  }
  pJoin->node.inputTsOrder = order;
  // Upper functions may use physical timestamps instead of the join keys.
  // Derived projections can carry isPrimTs without ordering physical ts.
  pJoin->node.outputTsOrder = primaryTime[0] && primaryTime[1] ?
      order : TSDB_ORDER_NONE;
  pJoin->node.requireDataOrder = DATA_ORDER_LEVEL_GLOBAL;
  return TSDB_CODE_SUCCESS;
}

int32_t planRebuildJoinInputProps(SPlanContext* pCxt, SLogicNode* pRoot) {
  planDestroyJoinPropsStore(pCxt);
  PLAN_ERR_RET(planCreateJoinPropsStore(pCxt));
  int32_t code = buildJoinInputProps(pCxt->pJoinPropsStore, pRoot);
  if (TSDB_CODE_SUCCESS != code) planDestroyJoinPropsStore(pCxt);
  return code;
}

int32_t planRefreshJoinRewriteInputs(SPlanContext* pCxt, SLogicNode* pRoot) {
  if (NULL == pCxt || NULL == pRoot) return TSDB_CODE_INVALID_PARA;

  // Resolve against lineage first; targets may omit columns needed by parents.
  int32_t code = planRebuildJoinInputProps(pCxt, pRoot);
  if (TSDB_CODE_SUCCESS == code) {
    code = propagateJoinRequiredColumns(pCxt->pJoinPropsStore, pRoot);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = planRebuildJoinInputProps(pCxt, pRoot);
  }
  if (TSDB_CODE_SUCCESS != code) planDestroyJoinPropsStore(pCxt);
  return code;
}

static int32_t resolveNestedWindowOffset(SPlanContext* pCxt,
                                         SJoinLogicNode* pJoin,
                                         const SOperatorNode* pCond) {
  if (!IS_WINDOW_JOIN(pJoin->subType)) return TSDB_CODE_SUCCESS;

  const SExprNode* pLeftKey = (const SExprNode*)pCond->pLeft;
  const SExprNode* pRightKey = (const SExprNode*)pCond->pRight;
  uint8_t precision = TMAX(pLeftKey->resType.precision,
                           pRightKey->resType.precision);
  SWindowOffsetNode* pOffset = (SWindowOffsetNode*)pJoin->pWindowOffset;
  if (NULL == pOffset) return TSDB_CODE_PLAN_INTERNAL_ERROR;
  const SValueNode* pStart = (const SValueNode*)pOffset->pStartOffset;
  if (!pStart->translate || pStart->node.resType.precision != precision) {
    SMsgBuf msgBuf = {.buf = pCxt->pMsg,
                      .len = pCxt->pMsg != NULL ? pCxt->msgLen : 0};
    PLAN_ERR_RET(translateWindowJoinOffset(pOffset, precision, &msgBuf));
  }
  pJoin->node.precision = precision;
  return TSDB_CODE_SUCCESS;
}

static int32_t missingJoinTime(SPlanContext* pCxt, int32_t side) {
  if (NULL != pCxt->pMsg && pCxt->msgLen > 0) {
    snprintf(pCxt->pMsg, pCxt->msgLen,
             "%s temporal JOIN input has no valid public "
             "timestamp candidate", 0 == side ? "Left" : "Right");
  }
  return TSDB_CODE_PAR_INVALID_TIMELINE_QUERY;
}

// Optional selected-key outputs borrow storage from the JOIN properties.
// Consume them before rebuilding or destroying the property store.
static int32_t createDefaultTemporalTimeCond(SPlanContext* pCxt,
                                             SJoinLogicNode* pJoin,
                                             SOperatorNode** ppCond,
                                             SJoinOutputCol* pSelectedKeys[2]) {
  SJoinOutputCol* pKeys[2] = {NULL, NULL};
  for (int32_t i = 0; i < 2; ++i) {
    SLogicNode* pChild =
        (SLogicNode*)nodesListGetNode(pJoin->node.pChildren, i);
    SJoinInputProps* pInput =
        getJoinInputProps(pCxt->pJoinPropsStore, pChild);
    if (NULL == pInput) return TSDB_CODE_PLAN_INTERNAL_ERROR;
    pKeys[i] = selectJoinTimeCandidate(pInput);
    if (NULL == pKeys[i]) return missingJoinTime(pCxt, i);
  }

  SOperatorNode* pCond = NULL;
  PLAN_ERR_RET(nodesMakeNode(QUERY_NODE_OPERATOR, (SNode**)&pCond));
  pCond->opType = IS_WINDOW_JOIN(pJoin->subType) ? OP_TYPE_EQUAL :
      JOIN_TYPE_LEFT == pJoin->joinType ? OP_TYPE_GREATER_EQUAL :
                                         OP_TYPE_LOWER_EQUAL;
  pCond->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pCond->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
  int32_t code = nodesCloneNode(pKeys[0]->pExpr, &pCond->pLeft);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCloneNode(pKeys[1]->pExpr, &pCond->pRight);
  }
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pCond);
    return code;
  }
  *ppCond = pCond;
  if (NULL != pSelectedKeys) {
    pSelectedKeys[0] = pKeys[0];
    pSelectedKeys[1] = pKeys[1];
  }
  return TSDB_CODE_SUCCESS;
}

// Bind default time keys for ASOF/WINDOW JOINs with nested JOIN inputs,
// preserving their selection across later JOIN rewrites.
int32_t planBindTemporalJoinTimeKeys(SPlanContext* pCxt,
                                     SJoinLogicNode* pJoin) {
  if (NULL == pCxt || NULL == pJoin) return TSDB_CODE_INVALID_PARA;
  if (!IS_ASOF_JOIN(pJoin->subType) && !IS_WINDOW_JOIN(pJoin->subType)) {
    return TSDB_CODE_SUCCESS;
  }
  if (NULL != planGetTemporalJoinTimeCond(pJoin)) {
    return TSDB_CODE_SUCCESS;
  }
  if (2 != LIST_LENGTH(pJoin->node.pChildren)) {
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }
  SLogicNode* pLeft =
      (SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 0);
  SLogicNode* pRight =
      (SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 1);
  if (!logicTreeHasJoin(pLeft) && !logicTreeHasJoin(pRight)) {
    return TSDB_CODE_SUCCESS;
  }

  // Earlier optimizer rules can invalidate the context's cached properties.
  PLAN_ERR_RET(planRebuildJoinInputProps(pCxt, &pJoin->node));
  SOperatorNode* pCond = NULL;
  SJoinOutputCol* pKeys[2] = {NULL, NULL};
  int32_t code = createDefaultTemporalTimeCond(pCxt, pJoin, &pCond, pKeys);
  // Creation could not filter these inputs before the default key was known.
  for (int32_t i = 0; TSDB_CODE_SUCCESS == code && i < 2; ++i) {
    SLogicNode* pChild = 0 == i ? pLeft : pRight;
    if (logicTreeHasJoin(pChild)) continue;
    if (pKeys[i]->nullable) {
      // A filtered Project stays, matching deferred key selection.
      code = addTemporalJoinNullFilter(pChild, pKeys[i]->pExpr);
    }
  }
  planDestroyJoinPropsStore(pCxt);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pCond);
    return code;
  }

  pJoin->addPrimEqCond = (SNode*)pCond;
  return TSDB_CODE_SUCCESS;
}

static int32_t finalizeTemporalJoinNode(SPlanContext* pCxt,
                                       SLogicNode* pNode) {
  SNode* pChildNode = NULL;
  FOREACH(pChildNode, pNode->pChildren) {
    PLAN_ERR_RET(finalizeTemporalJoinNode(pCxt, (SLogicNode*)pChildNode));
  }
  SJoinPropsStore* pStore = pCxt->pJoinPropsStore;
  if (QUERY_NODE_LOGIC_PLAN_JOIN != nodeType(pNode)) {
    return buildJoinInputProps(pStore, pNode);
  }
  SJoinLogicNode* pJoin = (SJoinLogicNode*)pNode;
  if (!IS_ASOF_JOIN(pJoin->subType) && !IS_WINDOW_JOIN(pJoin->subType)) {
    return buildJoinInputProps(pStore, pNode);
  }
  /*
   * A stable-join per-pair temporal clone has a single input (the group cache): the table pair
   * is already fixed and its time condition was bound before the rewrite, so default key
   * selection and the input null filters do not apply to it.
   */
  if (2 != LIST_LENGTH(pNode->pChildren)) {
    return buildJoinInputProps(pStore, pNode);
  }
  SLogicNode* pLeftInput =
      (SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
  SLogicNode* pRightInput =
      (SLogicNode*)nodesListGetNode(pNode->pChildren, 1);
  const SWindowOffsetNode* pOffset =
      (const SWindowOffsetNode*)pJoin->pWindowOffset;
  bool resolveOffset = IS_WINDOW_JOIN(pJoin->subType) && NULL != pOffset &&
                       !((const SValueNode*)pOffset->pStartOffset)->translate;
  if (!resolveOffset && !logicTreeHasJoin(pLeftInput) &&
      !logicTreeHasJoin(pRightInput)) {
    return buildJoinInputProps(pStore, pNode);
  }
  SOperatorNode* pCond = (SOperatorNode*)(
      NULL != pJoin->pPrimKeyEqCond ? pJoin->pPrimKeyEqCond :
                                    pJoin->addPrimEqCond);
  bool deferred = NULL == pCond;
  if (NULL == pCond) {
    PLAN_ERR_RET(createDefaultTemporalTimeCond(pCxt, pJoin, &pCond, NULL));
    pJoin->addPrimEqCond = (SNode*)pCond;
  }
  if (QUERY_NODE_OPERATOR != nodeType(pCond)) {
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }
  bool nullable[2] = {false, false};
  for (int32_t i = 0; i < 2; ++i) {
    SLogicNode* pChild =
        (SLogicNode*)nodesListGetNode(pNode->pChildren, i);
    SJoinInputProps* pInput = getJoinInputProps(pStore, pChild);
    SNode* pKey = asofJoinInputTimeColumn(
        0 == i ? pCond->pLeft : pCond->pRight);
    if (IS_WINDOW_JOIN(pJoin->subType) &&
        QUERY_NODE_COLUMN != nodeType(pKey)) {
      SNodeList* pCols = NULL;
      int32_t code = nodesCollectColumnsFromNode(pKey, NULL,
                                                 COLLECT_COL_TYPE_ALL, &pCols);
      if (TSDB_CODE_SUCCESS != code) return code;
      SNode* pRef = NULL;
      FOREACH(pRef, pCols) {
        SJoinOutputCol* pCol = resolveJoinOutput(pInput, pRef);
        if (NULL == pCol) {
          code = TSDB_CODE_PLAN_SLOT_NOT_FOUND;
          break;
        }
        if (QUERY_NODE_LOGIC_PLAN_JOIN == nodeType(pChild)) {
          code = appendRequiredJoinTarget(pInput, (SJoinLogicNode*)pChild,
                                          (SColumnNode*)pCol->pExpr,
                                          &pCol->id);
          if (TSDB_CODE_SUCCESS != code) break;
        }
      }
      nodesDestroyList(pCols);
      if (TSDB_CODE_SUCCESS != code) return code;
      if (QUERY_NODE_LOGIC_PLAN_JOIN == nodeType(pChild)) {
        PLAN_ERR_RET(propagateJoinRequiredColumns(pStore, pChild));
      }
      nullable[i] = true;
      continue;
    }
    SJoinOutputCol* pCol = resolveJoinOutput(pInput, pKey);
    if (NULL != pCol && QUERY_NODE_LOGIC_PLAN_JOIN == nodeType(pChild)) {
      PLAN_ERR_RET(appendRequiredJoinTarget(
          pInput, (SJoinLogicNode*)pChild, (SColumnNode*)pCol->pExpr,
          &pCol->id));
      PLAN_ERR_RET(propagateJoinRequiredColumns(pStore, pChild));
    }
    // Bound keys already filtered non-JOIN inputs during creation or binding.
    nullable[i] = NULL != pCol && pCol->nullable &&
                  (deferred || logicTreeHasJoin(pChild));
    if (logicTreeHasJoin(pChild)) {
      if (NULL == pCol) return TSDB_CODE_PLAN_SLOT_NOT_FOUND;
      if (!joinHasValidTimeType(pCol)) {
        return missingJoinTime(pCxt, i);
      }
    }
  }
  PLAN_ERR_RET(resolveNestedWindowOffset(pCxt, pJoin, pCond));
  PLAN_ERR_RET(alignTemporalJoinInputs(pJoin, pStore));
  for (int32_t i = 0; i < 2; ++i) {
    SLogicNode* pChild =
        (SLogicNode*)nodesListGetNode(pNode->pChildren, i);
    if (nullable[i] && !asofEqualityPreservesNullTime(pJoin, pCond, i)) {
      SNode* pKey = asofJoinInputTimeColumn(
          0 == i ? pCond->pLeft : pCond->pRight);
      PLAN_ERR_RET(addTemporalJoinNullFilter(pChild, pKey));
    }
    PLAN_ERR_RET(buildJoinInputProps(pStore, pChild));
  }
  return buildJoinInputProps(pStore, pNode);
}

int32_t planFinalizeTemporalJoins(SPlanContext* pCxt, SLogicNode* pRoot) {
  planDestroyJoinPropsStore(pCxt);
  PLAN_ERR_RET(planCreateJoinPropsStore(pCxt));
  int32_t code = finalizeTemporalJoinNode(pCxt, pRoot);
  if (TSDB_CODE_SUCCESS != code) planDestroyJoinPropsStore(pCxt);
  return code;
}

// Keep an ordered merge key at the coarser precision. Sub-tick rows may
// share this key, so the original equality must still be checked exactly.
static int32_t createCoarseJoinTimeCond(SJoinLogicNode* pJoin, SNode* pCond,
                                        SSHashObj* pTables[2], SNode** ppKey) {
  if (NULL == pCond) return TSDB_CODE_SUCCESS;
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(pCond)) {
    SLogicConditionNode* logic = (SLogicConditionNode*)pCond;
    if (logic->condType == LOGIC_COND_TYPE_AND) {
      SNode* child = NULL;
      FOREACH(child, logic->pParameterList) {
        PLAN_ERR_RET(createCoarseJoinTimeCond(pJoin, child, pTables, ppKey));
        if (*ppKey) break;
      }
    }
    return TSDB_CODE_SUCCESS;
  }
  if (QUERY_NODE_OPERATOR != nodeType(pCond)) return TSDB_CODE_SUCCESS;
  SOperatorNode* op = (SOperatorNode*)pCond;
  if (op->opType != OP_TYPE_EQUAL || QUERY_NODE_COLUMN != nodeType(op->pLeft) ||
      QUERY_NODE_COLUMN != nodeType(op->pRight) ||
      !isPrimaryKeyImpl(op->pLeft) || !isPrimaryKeyImpl(op->pRight)) {
    return TSDB_CODE_SUCCESS;
  }
  SDataType left = ((SExprNode*)op->pLeft)->resType;
  SDataType right = ((SExprNode*)op->pRight)->resType;
  if (left.type != TSDB_DATA_TYPE_TIMESTAMP ||
      right.type != TSDB_DATA_TYPE_TIMESTAMP ||
      left.precision == right.precision) return TSDB_CODE_SUCCESS;

  for (int32_t i = 0; i < 2; ++i) {
    if (NULL != pTables[i]) continue;
    SNode* pChild = nodesListGetNode(pJoin->node.pChildren, i);
    PLAN_ERR_RET(collectTableAliasFromNodes(pChild, &pTables[i]));
  }
  const char* leftAlias = ((SColumnNode*)op->pLeft)->tableAlias;
  const char* rightAlias = ((SColumnNode*)op->pRight)->tableAlias;
  size_t      leftLen = strlen(leftAlias);
  size_t      rightLen = strlen(rightAlias);
  bool forward = tSimpleHashGet(pTables[0], leftAlias, leftLen) &&
                 tSimpleHashGet(pTables[1], rightAlias, rightLen);
  bool reverse = tSimpleHashGet(pTables[1], leftAlias, leftLen) &&
                 tSimpleHashGet(pTables[0], rightAlias, rightLen);
  if (!forward && !reverse) return TSDB_CODE_SUCCESS;

  PLAN_ERR_RET(nodesCloneNode(pCond, ppKey));
  op = (SOperatorNode*)*ppKey;
  SNode** fine = left.precision > right.precision ? &op->pLeft : &op->pRight;
  return createTimestampScaleNode(*fine, TMIN(left.precision, right.precision),
                                  fine);
}

typedef struct SJoinTimestampNormalization {
  int32_t code;
  bool    explicitMerge;
  bool    nativeExternalCompare;
} SJoinTimestampNormalization;

static bool isMergeInputPrimaryTime(SNode* pExpr) {
  SNode* pColumn = asofJoinInputTimeColumn(pExpr);
  if (pColumn == NULL || nodeType(pColumn) != QUERY_NODE_COLUMN) {
    return false;
  }
  const SColumnNode* pTime = (const SColumnNode*)pColumn;
  return pTime->colId == PRIMARYKEY_TIMESTAMP_COL_ID &&
         pTime->tableType != TSDB_SYSTEM_TABLE &&
         pTime->node.resType.type == TSDB_DATA_TYPE_TIMESTAMP;
}

static EDealRes normalizeJoinTimestampComparison(SNode* pNode,
                                                 void* pContext) {
  if (QUERY_NODE_OPERATOR != nodeType(pNode)) return DEAL_RES_CONTINUE;
  SOperatorNode* pOp = (SOperatorNode*)pNode;
  if (pOp->opType < OP_TYPE_GREATER_THAN || pOp->opType > OP_TYPE_NOT_EQUAL) {
    return DEAL_RES_CONTINUE;
  }
  const SDataType* left = &((SExprNode*)pOp->pLeft)->resType;
  const SDataType* right = &((SExprNode*)pOp->pRight)->resType;
  if (left->type != TSDB_DATA_TYPE_TIMESTAMP ||
      right->type != TSDB_DATA_TYPE_TIMESTAMP ||
      left->precision == right->precision || !nodesExprHasColumn(pOp->pLeft) ||
      !nodesExprHasColumn(pOp->pRight)) {
    return DEAL_RES_CONTINUE;
  }
  SJoinTimestampNormalization* pNormalize = pContext;
  if (pNormalize->nativeExternalCompare) {
    pOp->flag |= OPERATOR_FLAG_TIMESTAMP_COMPARE;
    return DEAL_RES_CONTINUE;
  }
  if (pNormalize->explicitMerge && pOp->opType == OP_TYPE_EQUAL &&
      (nodeType(pOp->pLeft) == QUERY_NODE_FUNCTION ||
       nodeType(pOp->pRight) == QUERY_NODE_FUNCTION) &&
      isMergeInputPrimaryTime(pOp->pLeft) &&
      isMergeInputPrimaryTime(pOp->pRight)) {
    // Keep the explicit merge time key visible to the join optimizer.
    return DEAL_RES_CONTINUE;
  }
  pNormalize->code = createTimestampJoinKey(&pOp->pLeft);
  if (TSDB_CODE_SUCCESS == pNormalize->code) {
    pNormalize->code = createTimestampJoinKey(&pOp->pRight);
  }
  return TSDB_CODE_SUCCESS == pNormalize->code ? DEAL_RES_IGNORE_CHILD
                                              : DEAL_RES_ERROR;
}

static int32_t createJoinLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SJoinTableNode* pJoinTable,
                                   SLogicNode** pLogicNode) {
  if ((uint32_t)pJoinTable->joinType >= JOIN_TYPE_MAX_VALUE ||
      (uint32_t)pJoinTable->subType >= JOIN_STYPE_MAX_VALUE) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_NOT_SUPPORT_JOIN,
                                   "invalid join type %d or subtype %d", pJoinTable->joinType, pJoinTable->subType);
  }
  int32_t         code = TSDB_CODE_SUCCESS;
  SJoinLogicNode* pJoin = NULL;
  code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_JOIN, (SNode**)&pJoin);
  if (NULL == pJoin) {
    return code;
  }

  pJoin->joinType = pJoinTable->joinType;
  pJoin->subType = pJoinTable->subType;
  pJoin->joinAlgo = JOIN_ALGO_UNKNOWN;
  pJoin->isSingleTableJoin = pJoinTable->table.singleTable;
  pJoin->hasSubQuery = pJoinTable->hasSubQuery;
  pJoin->isCrossJoin = pJoinTable->isCrossJoin;
  pJoin->node.inputTsOrder = ORDER_ASC;
  pJoin->node.groupAction = GROUP_ACTION_CLEAR;
  pJoin->joinAlgoHint = getJoinAlgoHint(pSelect->pHint);
  // Keep the selected algorithm as a hint until join-condition normalization.
  // Correlated ON predicates must be evaluated for every candidate pair.
  if (JOIN_ALGO_HASH == pJoin->joinAlgoHint &&
      nodesExprHasCorrelation(pJoinTable->pOnCond)) {
    pJoin->joinAlgoHint = JOIN_ALGO_UNKNOWN;
  }
  pJoin->batchScanHint = getBatchScanOptionFromHint(pSelect->pHint);
  pJoin->node.requireDataOrder =
      (JOIN_ALGO_HASH == pJoin->joinAlgoHint || JOIN_ALGO_THETA == pJoin->joinAlgoHint ||
       pJoinTable->leftNoOrderedSubQuery || pJoinTable->rightNoOrderedSubQuery)
          ? DATA_ORDER_LEVEL_NONE
          : DATA_ORDER_LEVEL_GLOBAL;
  pJoin->node.resultDataOrder = DATA_ORDER_LEVEL_NONE;
  pJoin->isLowLevelJoin = pJoinTable->isLowLevelJoin;
  pJoin->leftNoOrderedSubQuery = pJoinTable->leftNoOrderedSubQuery;
  pJoin->rightNoOrderedSubQuery = pJoinTable->rightNoOrderedSubQuery;
  
  code = nodesCloneNode(pJoinTable->pWindowOffset, &pJoin->pWindowOffset);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCloneNode(pJoinTable->pJLimit, &pJoin->pJLimit);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesMakeList(&pJoin->node.pChildren);
  }
  pJoin->seqWinGroup =
      (JOIN_STYPE_WIN == pJoinTable->subType) && (pSelect->hasAggFuncs || pSelect->hasIndefiniteRowsFunc);

  SLogicNode* pLeft = NULL;
  if (TSDB_CODE_SUCCESS == code) {
    code = doCreateLogicNodeByTable(pCxt, pSelect, pJoinTable->pLeft, &pLeft);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListStrictAppend(pJoin->node.pChildren, (SNode*)pLeft);
    }
    if (TSDB_CODE_SUCCESS != code) {
      pLeft = NULL;
    }
  }

  SLogicNode* pRight = NULL;
  if (TSDB_CODE_SUCCESS == code) {
    code = doCreateLogicNodeByTable(pCxt, pSelect, pJoinTable->pRight, &pRight);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListStrictAppend(pJoin->node.pChildren, (SNode*)pRight);
    }
  }

  if (TSDB_CODE_SUCCESS == code && inStreamCalcClause(pCxt->pPlanCxt)) {
    if (pJoin->leftNoOrderedSubQuery &&
        streamExternalWindowHasOrderedTwstartProjection(pJoinTable->pLeft)) {
      pJoin->leftNoOrderedSubQuery = false;
    }
    if (pJoin->rightNoOrderedSubQuery &&
        streamExternalWindowHasOrderedTwstartProjection(pJoinTable->pRight)) {
      pJoin->rightNoOrderedSubQuery = false;
    }
    if (!pJoin->leftNoOrderedSubQuery && !pJoin->rightNoOrderedSubQuery &&
        JOIN_ALGO_HASH != pJoin->joinAlgoHint &&
        JOIN_ALGO_THETA != pJoin->joinAlgoHint) {
      pJoin->node.requireDataOrder = DATA_ORDER_LEVEL_GLOBAL;
    }
  }

  // Child construction can resolve virtual timestamp reference metadata.
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCloneNode(pJoinTable->addPrimCond, &pJoin->addPrimEqCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCloneNode(pJoinTable->pOnCond, &pJoin->pFullOnCond);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = planPrepareAsofJoinTimeCondition(pJoin);
  }
  bool ordinary = !IS_ASOF_JOIN(pJoin->subType) &&
                  !IS_WINDOW_JOIN(pJoin->subType);
  bool nativeExternalCompare = TSDB_CODE_SUCCESS == code && ordinary &&
      pJoin->joinAlgoHint == JOIN_ALGO_UNKNOWN &&
      (logicNodeHasExternalScan(pLeft) || logicNodeHasExternalScan(pRight));
  SNode* coarseKey = NULL;
  if (TSDB_CODE_SUCCESS == code && ordinary && !nativeExternalCompare &&
      pJoin->joinAlgoHint != JOIN_ALGO_HASH &&
      pJoin->joinAlgoHint != JOIN_ALGO_THETA) {
    SSHashObj* pTables[2] = {NULL, NULL};
    code = createCoarseJoinTimeCond(pJoin, pJoin->pFullOnCond, pTables,
                                   &coarseKey);
    tSimpleHashCleanup(pTables[0]);
    tSimpleHashCleanup(pTables[1]);
  }
  if (TSDB_CODE_SUCCESS == code) {
    SJoinTimestampNormalization normalize = {
        .code = TSDB_CODE_SUCCESS,
        .explicitMerge = pJoin->joinAlgoHint == JOIN_ALGO_MERGE,
        .nativeExternalCompare = nativeExternalCompare,
    };
    nodesWalkExpr(pJoin->pFullOnCond, normalizeJoinTimestampComparison,
                  &normalize);
    code = normalize.code;
  }
  if (TSDB_CODE_SUCCESS == code && coarseKey) {
    code = nodesMergeNode(&pJoin->pFullOnCond, &coarseKey);
  }
  nodesDestroyNode(coarseKey);
  SNode* pTimeCondNode = planGetTemporalJoinTimeCond(pJoin);
  if (TSDB_CODE_SUCCESS == code && NULL != pTimeCondNode &&
      QUERY_NODE_OPERATOR == nodeType(pTimeCondNode) &&
      (IS_ASOF_JOIN(pJoin->subType) || IS_WINDOW_JOIN(pJoin->subType))) {
    SOperatorNode* pTimeCond = (SOperatorNode*)pTimeCondNode;
    SNode* pLeftTime = pTimeCond->pLeft;
    SNode* pRightTime = pTimeCond->pRight;
    if (NULL != pJoin->pPrimKeyEqCond) {
      pLeftTime = asofJoinInputTimeColumn(pLeftTime);
      pRightTime = asofJoinInputTimeColumn(pRightTime);
    }
    if (!asofEqualityPreservesNullTime(pJoin, pTimeCond, 0) &&
        !logicTreeHasJoin(pLeft) &&
        temporalJoinNeedsNullFilter(pJoinTable->pLeft, pLeftTime)) {
      code = addTemporalJoinNullFilter(pLeft, pLeftTime);
    }
    if (TSDB_CODE_SUCCESS == code &&
        !asofEqualityPreservesNullTime(pJoin, pTimeCond, 1) &&
        !logicTreeHasJoin(pRight) &&
        temporalJoinNeedsNullFilter(pJoinTable->pRight, pRightTime)) {
      code = addTemporalJoinNullFilter(pRight, pRightTime);
    }
  }

  // For WINDOW/ASOF JOIN: addPrimCond (e.g. a.ts = b.ts) is NOT traversed by
  // nodesCollectColumns (only pOnCond is walked). For external scans,
  // addDefaultScanCol is not called either, so implicit join key columns
  // (e.g. b.ts for WINDOW JOIN without ON clause) may be absent from
  // pScanCols/pTargets. Ensure all addPrimCond columns are present in each
  // external child scan. Apply only for WINDOW/ASOF JOIN subtypes since
  // regular joins use pPrimKeyEqCond instead of addPrimEqCond.
  if (TSDB_CODE_SUCCESS == code && pJoinTable->addPrimCond != NULL &&
      (IS_WINDOW_JOIN(pJoinTable->subType) || IS_ASOF_JOIN(pJoinTable->subType))) {
    SLogicNode* childNodes[2]  = {pLeft, pRight};
    SNode*      childTables[2] = {pJoinTable->pLeft, pJoinTable->pRight};
    for (int i = 0; i < 2 && TSDB_CODE_SUCCESS == code; ++i) {
      if (!childNodes[i] || nodeType(childNodes[i]) != QUERY_NODE_LOGIC_PLAN_SCAN) {
        continue;
      }
      SScanLogicNode* pChildScan = (SScanLogicNode*)childNodes[i];
      if (pChildScan->scanType != SCAN_TYPE_EXTERNAL) {
        continue;
      }
      if (nodeType(childTables[i]) != QUERY_NODE_REAL_TABLE) {
        continue;
      }
      const char* alias = ((SRealTableNode*)childTables[i])->table.tableAlias;
      code = mergeTemporalJoinTimeCols(pJoinTable->addPrimCond, alias,
                                       COLLECT_COL_TYPE_ALL, true,
                                       &pChildScan->pScanCols,
                                       &pChildScan->node.pTargets);

      if (TSDB_CODE_SUCCESS == code) {
        SExtTableNode* pChildExt = (SExtTableNode*)((SRealTableNode*)childTables[i])->pExtTableNode;
        code = planCheckRequiredExtColumns(pChildExt, pChildScan->pScanCols);
      }
    }
  }

#if 0
  // set the output
  if (TSDB_CODE_SUCCESS == code) {
    SNodeList* pColList = NULL;
//    if (QUERY_NODE_REAL_TABLE == nodeType(pJoinTable->pLeft) && !pJoin->isLowLevelJoin) {
    if (QUERY_NODE_REAL_TABLE == nodeType(pJoinTable->pLeft)) {
      code = nodesCollectColumns(pSelect, SQL_CLAUSE_WHERE, ((SRealTableNode*)pJoinTable->pLeft)->table.tableAlias, COLLECT_COL_TYPE_ALL, &pColList);
    } else {
      pJoin->node.pTargets = nodesCloneList(pLeft->pTargets);
      if (NULL == pJoin->node.pTargets) {
        code = TSDB_CODE_OUT_OF_MEMORY;
      }
    }
    if (TSDB_CODE_SUCCESS == code && NULL != pColList) {
      code = createColumnByRewriteExprs(pColList, &pJoin->node.pTargets);
    }
    nodesDestroyList(pColList);
  }

  if (TSDB_CODE_SUCCESS == code) {
    SNodeList* pColList = NULL;
//    if (QUERY_NODE_REAL_TABLE == nodeType(pJoinTable->pRight) && !pJoin->isLowLevelJoin) {
    if (QUERY_NODE_REAL_TABLE == nodeType(pJoinTable->pRight)) {
      code = nodesCollectColumns(pSelect, SQL_CLAUSE_WHERE, ((SRealTableNode*)pJoinTable->pRight)->table.tableAlias, COLLECT_COL_TYPE_ALL, &pColList);
    } else {
      if (pJoin->node.pTargets) {
        nodesListStrictAppendList(pJoin->node.pTargets, nodesCloneList(pRight->pTargets));
      } else {
        pJoin->node.pTargets = nodesCloneList(pRight->pTargets);
        if (NULL == pJoin->node.pTargets) {
          code = TSDB_CODE_OUT_OF_MEMORY;
        }
      }
    }
    if (TSDB_CODE_SUCCESS == code && NULL != pColList) {
      code = createColumnByRewriteExprs(pColList, &pJoin->node.pTargets);
    }
    nodesDestroyList(pColList);
  }

  if (NULL == pJoin->node.pTargets && NULL != pLeft) {
    pJoin->node.pTargets = nodesCloneList(pLeft->pTargets);
    if (NULL == pJoin->node.pTargets) {
      code = TSDB_CODE_OUT_OF_MEMORY;
    }
  }

#else
  // set the output
  if (TSDB_CODE_SUCCESS == code) {
    SNodeList* pColList = NULL;
    code = collectJoinResColumns(pSelect, pJoin, &pColList);
    if (TSDB_CODE_SUCCESS == code && NULL != pColList) {
      code = createColumnByRewriteExprs(pColList, &pJoin->node.pTargets);
    }
    nodesDestroyList(pColList);
  }

  if (TSDB_CODE_SUCCESS == code) {
    rewriteTargetsWithResId(pJoin->node.pTargets);
  }

  if (NULL == pJoin->node.pTargets && NULL != pLeft) {
    code = nodesCloneList(pLeft->pTargets, &pJoin->node.pTargets);
  }

#endif

  if (TSDB_CODE_SUCCESS == code && IS_WINDOW_JOIN(pJoin->subType) &&
      NULL != pJoin->addPrimEqCond) {
    SOperatorNode* pCond = (SOperatorNode*)pJoin->addPrimEqCond;
    code = planRetainJoinTimeKeyTarget(pLeft, pCond->pLeft);
    if (TSDB_CODE_SUCCESS == code) {
      code = planRetainJoinTimeKeyTarget(pRight, pCond->pRight);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = alignTemporalJoinInputs(pJoin, NULL);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = (SLogicNode*)pJoin;
  } else {
    nodesDestroyNode((SNode*)pJoin);
  }

  return code;
}

static void buildRefTableKey(char* buf, size_t bufSize, const char* dbName, const char* tableName) {
  size_t dbLen = strnlen(dbName, TSDB_DB_NAME_LEN);
  size_t tbLen = strnlen(tableName, TSDB_TABLE_NAME_LEN);
  if (dbLen + 1 + tbLen >= bufSize) {
    buf[0] = '\0';
    return;
  }
  if (snprintf(buf, bufSize, "%.*s.%.*s", (int)dbLen, dbName, (int)tbLen, tableName) >= (int)bufSize) {
    buf[0] = '\0';
  }
}

// Namespace component of the external-table map key.
//
// MySQL / PostgreSQL / SQL Server name a database here; Oracle has a single
// namespace level - the schema - and keeps table.dbName empty on the external
// node (the service name must never become a path component), while the
// persisted column reference stores that same schema in refDbName.  Picking
// "database, else schema" on both sides makes the node built during
// translation and the reference read from the vtable metadata land on the same
// key.
static const char* extRefKeyNamespace(const char* dbName, const char* schemaName) {
  if (dbName != NULL && dbName[0] != '\0') {
    return dbName;
  }
  return (schemaName != NULL) ? schemaName : "";
}

static void buildExtRefTableKey(char* buf, size_t bufSize, EExtSourceType sourceType, const char* sourceName,
                                const char* dbName, const char* schemaName, const char* tableName) {
  const char* schema = EXT_SOURCE_POSTGRESQL == sourceType || EXT_SOURCE_SQLSERVER == sourceType
                           ? schemaName : "";
  size_t srcLen = strnlen(sourceName, TSDB_EXT_SOURCE_NAME_LEN);
  size_t dbLen = strnlen(dbName, TSDB_DB_NAME_LEN);
  size_t schemaLen = strnlen(schema, TSDB_EXT_SOURCE_SCHEMA_LEN);
  size_t tbLen = strnlen(tableName, TSDB_TABLE_NAME_LEN);
  if (srcLen + 1 + dbLen + 1 + schemaLen + 1 + tbLen >= bufSize) {
    buf[0] = '\0';
    return;
  }
  if (snprintf(buf, bufSize, "%.*s.%.*s.%.*s.%.*s", (int)srcLen, sourceName, (int)dbLen, dbName,
               (int)schemaLen, schema, (int)tbLen, tableName) >= (int)bufSize) {
    buf[0] = '\0';
  }
}

static int32_t buildExtScanGroupKey(const SColRef* pColRef, const STableMeta* pMeta, uint8_t** ppKey, int32_t* pKeyLen) {
  int32_t  code = TSDB_CODE_SUCCESS;
  int32_t  lino = 0;
  uint8_t* pKey = NULL;
  TSlice   key = {0};

  QUERY_CHECK_NULL(pColRef, code, lino, _return, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_NULL(ppKey, code, lino, _return, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_NULL(pKeyLen, code, lino, _return, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_CONDITION(pColRef->filterCondLen >= 0 &&
                            (0 == pColRef->filterCondLen || NULL != pColRef->filterCondJson) &&
                            pColRef->tagCondLen >= 0 && (0 == pColRef->tagCondLen || NULL != pColRef->tagCondJson),
                        code, lino, _return, TSDB_CODE_INVALID_MSG);

  *ppKey = NULL;
  *pKeyLen = 0;

  uint32_t sourceNameLen = (uint32_t)strnlen(pColRef->refSourceName, sizeof(pColRef->refSourceName));
  uint32_t dbNameLen = (uint32_t)strnlen(pColRef->refDbName, sizeof(pColRef->refDbName));
  uint32_t tableNameLen = (uint32_t)strnlen(pColRef->refTableName, sizeof(pColRef->refTableName));
  QUERY_CHECK_CONDITION(sourceNameLen > 0 && sourceNameLen < sizeof(pColRef->refSourceName) &&
                            dbNameLen > 0 && dbNameLen < sizeof(pColRef->refDbName) &&
                            tableNameLen > 0 && tableNameLen < sizeof(pColRef->refTableName),
                        code, lino, _return, TSDB_CODE_INVALID_PARA);

  const SReferenceEntry* pReference = tVtableReferenceForColumn(&pMeta->referenceExt, pColRef->id);
  const bool hasReference = VTABLE_BINDING_REFERENCE == pColRef->bindingKind || NULL != pReference;
  char timeColumn[TSDB_COL_NAME_LEN] = {0};
  if (VTABLE_BINDING_REFERENCE == pColRef->bindingKind) {
    tstrncpy(timeColumn, pColRef->timeColumn, sizeof(timeColumn));
  } else if (NULL != pReference) {
    tstrncpy(timeColumn, pReference->timeColumn, sizeof(timeColumn));
  }
  int64_t keySize = 0;
  if (hasReference) {
    keySize += sizeof(timeColumn) + sizeof(pMeta->uid) + sizeof(pMeta->rversion) +
               sizeof(pColRef->refSchemaName) + sizeof(pColRef->referenceUid) +
               sizeof(pColRef->expectedRversion) + sizeof(pColRef->bindingKind);
  }
  keySize += sizeof(sourceNameLen) + sourceNameLen;
  keySize += sizeof(dbNameLen) + dbNameLen;
  keySize += sizeof(tableNameLen) + tableNameLen;
  keySize += sizeof(pColRef->tagCondLen) + pColRef->tagCondLen;
  keySize += sizeof(pColRef->filterCondLen) + pColRef->filterCondLen;
  QUERY_CHECK_CONDITION(keySize < INT32_MAX, code, lino, _return, TSDB_CODE_INVALID_PARA);

  pKey = taosMemoryMalloc((size_t)keySize + 1);
  QUERY_CHECK_NULL(pKey, code, lino, _return, terrno);
  sliceInit(&key, (char*)pKey, (int32_t)keySize + 1);

  // Keep legacy grouping independent of the virtual table's generated UID.
  if (hasReference) {
    code = sliceAppend(&key, (const char*)&pColRef->bindingKind, sizeof(pColRef->bindingKind));
    QUERY_CHECK_CODE(code, lino, _return);
    code = sliceAppend(&key, (const char*)&pColRef->referenceUid, sizeof(pColRef->referenceUid));
    QUERY_CHECK_CODE(code, lino, _return);
    code = sliceAppend(&key, (const char*)&pColRef->expectedRversion, sizeof(pColRef->expectedRversion));
    QUERY_CHECK_CODE(code, lino, _return);
    code = sliceAppend(&key, timeColumn, sizeof(timeColumn));
    QUERY_CHECK_CODE(code, lino, _return);
    code = sliceAppend(&key, (const char*)&pMeta->uid, sizeof(pMeta->uid));
    QUERY_CHECK_CODE(code, lino, _return);
    code = sliceAppend(&key, (const char*)&pMeta->rversion, sizeof(pMeta->rversion));
    QUERY_CHECK_CODE(code, lino, _return);
    code = sliceAppend(&key, pColRef->refSchemaName, sizeof(pColRef->refSchemaName));
    QUERY_CHECK_CODE(code, lino, _return);
  }

  // Preserve quoted identifier case, matching buildExtRefTableKey.
  code = sliceAppend(&key, (const char*)&sourceNameLen, sizeof(sourceNameLen));
  QUERY_CHECK_CODE(code, lino, _return);
  code = sliceAppend(&key, pColRef->refSourceName, sourceNameLen);
  QUERY_CHECK_CODE(code, lino, _return);
  code = sliceAppend(&key, (const char*)&dbNameLen, sizeof(dbNameLen));
  QUERY_CHECK_CODE(code, lino, _return);
  code = sliceAppend(&key, pColRef->refDbName, dbNameLen);
  QUERY_CHECK_CODE(code, lino, _return);
  code = sliceAppend(&key, (const char*)&tableNameLen, sizeof(tableNameLen));
  QUERY_CHECK_CODE(code, lino, _return);
  code = sliceAppend(&key, pColRef->refTableName, tableNameLen);
  QUERY_CHECK_CODE(code, lino, _return);
  code = sliceAppend(&key, (const char*)&pColRef->tagCondLen, sizeof(pColRef->tagCondLen));
  QUERY_CHECK_CODE(code, lino, _return);
  if (pColRef->tagCondLen > 0) {
    code = sliceAppend(&key, pColRef->tagCondJson, pColRef->tagCondLen);
    QUERY_CHECK_CODE(code, lino, _return);
  }
  code = sliceAppend(&key, (const char*)&pColRef->filterCondLen, sizeof(pColRef->filterCondLen));
  QUERY_CHECK_CODE(code, lino, _return);
  if (pColRef->filterCondLen > 0) {
    code = sliceAppend(&key, pColRef->filterCondJson, pColRef->filterCondLen);
    QUERY_CHECK_CODE(code, lino, _return);
  }
  QUERY_CHECK_CONDITION(key.len == keySize, code, lino, _return, TSDB_CODE_APP_ERROR);

  *ppKey = pKey;
  *pKeyLen = key.len;
  pKey = NULL;

_return:
  taosMemoryFree(pKey);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t findRefTableNode(SHashObj* pRefTableMap, const char* dbName, const char* tableName,
                                SNode** pRefTable) {
  char tableNameKey[TSDB_TABLE_FNAME_LEN] = {0};
  buildRefTableKey(tableNameKey, sizeof(tableNameKey), dbName, tableName);
  if (tableNameKey[0] == '\0') {
    return TSDB_CODE_NOT_FOUND;
  }
  SNode** ppRefTable = (SNode**)taosHashGet(pRefTableMap, tableNameKey, strlen(tableNameKey));
  if (NULL == ppRefTable) {
    return TSDB_CODE_NOT_FOUND;
  }
  return nodesCloneNode(*ppRefTable, pRefTable);
}

static int32_t findRefColId(SNode *pRefTable, const char *colName, col_id_t *colId, int32_t *colIdx) {
  SRealTableNode *pRealTable = (SRealTableNode*)pRefTable;
  int32_t totalCols = pRealTable->pMeta->tableInfo.numOfColumns + pRealTable->pMeta->tableInfo.numOfTags;
  for (int32_t i = 0; i < totalCols; ++i) {
    if (0 == strcasecmp(pRealTable->pMeta->schema[i].name, colName)) {
      *colId = pRealTable->pMeta->schema[i].colId;
      *colIdx = i;
      return TSDB_CODE_SUCCESS;
    }
  }
  return TSDB_CODE_NOT_FOUND;
}

static int32_t scanAddCol(SLogicNode* pLogicNode, SColRef* colRef, STableNode* pVirtualTableNode, const SSchema* pSchema,
                          const SSchemaExt* pVtbSchemaExt, col_id_t colId, const SSchema* pRefSchema,
                          bool isTagInRefTable) {
  int32_t         code = TSDB_CODE_SUCCESS;
  SColumnNode    *pRefTableScanCol = NULL;
  SScanLogicNode *pLogicScan = (SScanLogicNode*)pLogicNode;
  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pRefTableScanCol));
  if (colRef) {
    tstrncpy(pRefTableScanCol->refSourceName, colRef->refSourceName, sizeof(pRefTableScanCol->refSourceName));
    tstrncpy(pRefTableScanCol->tableAlias, colRef->refTableName, sizeof(pRefTableScanCol->tableAlias));
    tstrncpy(pRefTableScanCol->dbName, colRef->refDbName, sizeof(pRefTableScanCol->dbName));
    tstrncpy(pRefTableScanCol->tableName, colRef->refTableName, sizeof(pRefTableScanCol->tableName));
    tstrncpy(pRefTableScanCol->colName, colRef->refColName, sizeof(pRefTableScanCol->colName));
  } else {
    tstrncpy(pRefTableScanCol->tableAlias, pVirtualTableNode->tableAlias, sizeof(pRefTableScanCol->tableAlias));
    tstrncpy(pRefTableScanCol->dbName, pVirtualTableNode->dbName, sizeof(pRefTableScanCol->dbName));
    tstrncpy(pRefTableScanCol->tableName, pVirtualTableNode->tableName, sizeof(pRefTableScanCol->tableName));
    tstrncpy(pRefTableScanCol->colName, pSchema->name, sizeof(pRefTableScanCol->colName));
  }
  if (SCAN_TYPE_EXTERNAL == pLogicScan->scanType) {
    SExtTableNode* pExtTable = (SExtTableNode*)pLogicScan->pExtTableNode;
    tstrncpy(pRefTableScanCol->tableAlias, pExtTable->table.tableAlias, sizeof(pRefTableScanCol->tableAlias));
    // The scan column already carries the exact remote spelling: the parser
    // resolved it against the catalog with extColumnNameEqual(), which is
    // byte-exact for Oracle as well as PostgreSQL / InfluxDB (DS 5.3.6 R1).
  }

  if (colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
    SNode* pTsCol = nodesListGetNode(pLogicScan->pScanCols, 0);
    tstrncpy(((SColumnNode*)pTsCol)->dbName, pRefTableScanCol->dbName, sizeof(((SColumnNode*)pTsCol)->dbName));
    ((SColumnNode*)pTsCol)->hasRef = false;
    ((SColumnNode*)pTsCol)->hasDep = true;
    goto _return;
  }

  SNodeList* pTargetList = isTagInRefTable ? pLogicScan->pScanPseudoCols : pLogicScan->pScanCols;

  // eliminate duplicate scan cols.
  SNode *pCol = NULL;
  FOREACH(pCol, pTargetList) {
    if (0 == strncmp(((SColumnNode*)pCol)->colName, pRefTableScanCol->colName, TSDB_COL_NAME_LEN) &&
        0 == strncmp(((SColumnNode*)pCol)->tableName, pRefTableScanCol->tableName, TSDB_TABLE_NAME_LEN) &&
        0 == strncmp(((SColumnNode*)pCol)->dbName, pRefTableScanCol->dbName, TSDB_DB_NAME_LEN)) {
      nodesDestroyNode((SNode*)pRefTableScanCol);
      return TSDB_CODE_SUCCESS;
    }
  }
  pRefTableScanCol->colId = colId;
  pRefTableScanCol->tableId = pLogicScan->tableId;
  pRefTableScanCol->tableType = pLogicScan->tableType;
  // No reference means this column belongs to the virtual stable itself.
  pRefTableScanCol->isVirtualTable =
      colRef == NULL || pLogicScan->tableType == TSDB_VIRTUAL_NORMAL_TABLE ||
      pLogicScan->tableType == TSDB_VIRTUAL_CHILD_TABLE;
  // DECIMAL columns carry precision/scale outside the plain (type, bytes) pair:
  // either packed into the schema bytes or in the column's typeMod.  Keep them
  // on the scan column, otherwise the output slot advertises DECIMAL(?,0) and
  // the connector rejects every fetched value ("cannot be represented").
  schemaToRefDataType(pSchema, NULL != pVtbSchemaExt ? pVtbSchemaExt->typeMod : 0,
                      &pRefTableScanCol->node.resType);
  if (pRefSchema && IS_VAR_DATA_TYPE(pSchema->type)) {
    pRefTableScanCol->node.resType.bytes = TMAX(pRefTableScanCol->node.resType.bytes, pRefSchema->bytes);
    planDebug("scanAddCol: col %s, vtb bytes=%d, ref bytes=%d, final bytes=%d",
              pRefTableScanCol->colName, pSchema->bytes, pRefSchema->bytes, pRefTableScanCol->node.resType.bytes);
  }
  pRefTableScanCol->isPk = false;
  pRefTableScanCol->tableHasPk = false;
  pRefTableScanCol->numOfPKs = 0;
  pRefTableScanCol->hasRef = false;
  pRefTableScanCol->hasDep = true;

  if (isTagInRefTable) {
    pRefTableScanCol->colType = COLUMN_TYPE_TAG;
    PLAN_ERR_JRET(nodesListMakeAppend(&pLogicScan->pScanPseudoCols, (SNode*)pRefTableScanCol));
  } else {
    pRefTableScanCol->colType = COLUMN_TYPE_COLUMN;
    PLAN_ERR_JRET(nodesListMakeAppend(&pLogicScan->pScanCols, (SNode*)pRefTableScanCol));
  }
  return code;
_return:
  nodesDestroyNode((SNode*)pRefTableScanCol);
  return code;
}

static int32_t checkColRefType(const SSchema* vtbSchema, const SSchemaExt* vtbSchemaExt, const SSchema* refSchema,
                               const SSchemaExt* refSchemaExt) {
  SDataType vtbType = {0};
  SDataType refType = {0};
  schemaToRefDataType(vtbSchema, NULL != vtbSchemaExt ? vtbSchemaExt->typeMod : 0, &vtbType);
  schemaToRefDataType(refSchema, NULL != refSchemaExt ? refSchemaExt->typeMod : 0, &refType);

  if (vtbType.type != refType.type) {
    qError("virtual table column:%s type mismatch, virtual table column type:%d, bytes:%d, "
        "ref table column:%s, type:%d, bytes:%d",
        vtbSchema->name, vtbType.type, vtbType.bytes, refSchema->name, refType.type, refType.bytes);
    return TSDB_CODE_PAR_INVALID_REF_COLUMN_TYPE;
  }
  if (!IS_VAR_DATA_TYPE(vtbType.type) && vtbType.bytes != refType.bytes) {
    qError("virtual table column:%s bytes mismatch, virtual table column type:%d, bytes:%d, "
        "ref table column:%s, type:%d, bytes:%d",
        vtbSchema->name, vtbType.type, vtbType.bytes, refSchema->name, refType.type, refType.bytes);
    return TSDB_CODE_PAR_INVALID_REF_COLUMN_TYPE;
  }
  if (IS_DECIMAL_TYPE(vtbType.type) &&
      (vtbType.precision != refType.precision || vtbType.scale != refType.scale)) {
    qError("virtual table column:%s decimal type mismatch, virtual table column type:%d, precision:%u, scale:%u, "
           "ref table column:%s, type:%d, precision:%u, scale:%u",
           vtbSchema->name, vtbType.type, vtbType.precision, vtbType.scale, refSchema->name, refType.type,
           refType.precision, refType.scale);
    return TSDB_CODE_PAR_INVALID_REF_COLUMN_TYPE;
  }
  return TSDB_CODE_SUCCESS;
}

// makeExtScanLogicNode: allocate + initialise an SScanLogicNode for an external
// table.  Mirrors makeScanLogicNode() for local tables.  Callers layer on
// caller-specific fields (column collection, dynamicOp, etc.).
static int32_t makeExtScanLogicNode(SLogicPlanContext* pCxt, SNode* pExtTableNode,
                                    const char* dbName, const char* tableName,
                                    SScanLogicNode** ppScan) {
  SScanLogicNode* pScan = NULL;
  SExtTableNode*  pExtNode = (SExtTableNode*)pExtTableNode;
  int32_t         code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SCAN, (SNode**)&pScan);
  if (NULL == pScan) return code;

  pScan->scanType = SCAN_TYPE_EXTERNAL;
  pScan->scanSeq[0] = 1;
  pScan->scanSeq[1] = 0;
  pScan->tableId = 0;
  pScan->stableId = 0;
  pScan->tableType = TSDB_NORMAL_TABLE;
  pScan->dataRequired = FUNC_DATA_REQUIRED_DATA_LOAD;
  pScan->fqPushdownFlags = 0;
  pScan->node.groupAction = GROUP_ACTION_NONE;
  pScan->node.resultDataOrder = DATA_ORDER_LEVEL_GLOBAL;
  if (NULL != pExtNode && NULL != pExtNode->pExtMeta) {
    pScan->node.precision = pExtNode->pExtMeta->tsPrecision;
  }
  TAOS_SET_OBJ_ALIGNED(&pScan->scanRange, TSWINDOW_INITIALIZER);

  pScan->tableName.type = TSDB_TABLE_NAME_T;
  pScan->tableName.acctId = pCxt->pPlanCxt->acctId;
  if (dbName) tstrncpy(pScan->tableName.dbname, dbName, TSDB_DB_NAME_LEN);
  if (tableName) tstrncpy(pScan->tableName.tname, tableName, TSDB_TABLE_NAME_LEN);

  code = nodesCloneNode(pExtTableNode, &pScan->pExtTableNode);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pScan);
    return code;
  }

  *ppScan = pScan;
  return TSDB_CODE_SUCCESS;
}

static void extScanFreeOwnedMeta(SExtTableMeta** ppExtMeta) {
  if (ppExtMeta == NULL || *ppExtMeta == NULL) {
    return;
  }

  taosMemoryFree((*ppExtMeta)->pCols);
  taosMemoryFree(*ppExtMeta);
  *ppExtMeta = NULL;
}

static void extScanTryRefreshInfluxMeta(SExtTableNode* pExtTableNode) {
  if (pExtTableNode == NULL || pExtTableNode->sourceType != EXT_SOURCE_INFLUXDB) {
    return;
  }

  SExtSourceCfg cfg = {0};
  tstrncpy(cfg.source_name, pExtTableNode->sourceName, sizeof(cfg.source_name));
  cfg.source_type = (EExtSourceType)pExtTableNode->sourceType;
  tstrncpy(cfg.host, pExtTableNode->srcHost, sizeof(cfg.host));
  cfg.port = pExtTableNode->srcPort;
  tstrncpy(cfg.user, pExtTableNode->srcUser, sizeof(cfg.user));
  tstrncpy(cfg.password, pExtTableNode->srcPassword, sizeof(cfg.password));
  tstrncpy(cfg.default_database, pExtTableNode->srcDatabase, sizeof(cfg.default_database));
  tstrncpy(cfg.default_schema, pExtTableNode->srcSchema, sizeof(cfg.default_schema));
  tstrncpy(cfg.options, pExtTableNode->srcOptions, sizeof(cfg.options));
  cfg.meta_version = pExtTableNode->metaVersion;

  SExtConnectorHandle* pConnHandle = NULL;
  int32_t connCode = extConnectorOpen(&cfg, &pConnHandle);
  if (connCode != TSDB_CODE_SUCCESS || pConnHandle == NULL) {
    return;
  }

  SExtTableMeta* pFreshMeta = NULL;
  connCode = extConnectorGetTableSchema(pConnHandle, pExtTableNode, &pFreshMeta);
  extConnectorClose(pConnHandle);
  if (connCode != TSDB_CODE_SUCCESS || pFreshMeta == NULL) {
    return;
  }

  extScanFreeOwnedMeta(&pExtTableNode->pExtMeta);
  pExtTableNode->pExtMeta = pFreshMeta;
  if (pFreshMeta->remoteTableName[0] != '\0') {
    tstrncpy(pExtTableNode->remoteTableName, pFreshMeta->remoteTableName, sizeof(pExtTableNode->remoteTableName));
  }
}

static bool extScanCondMentionsColumn(const SNode* pCond, const char* colName) {
  if (pCond == NULL || colName == NULL || colName[0] == '\0') {
    return false;
  }

  if (nodeType(pCond) == QUERY_NODE_OPERATOR) {
    const SOperatorNode* pOp = (const SOperatorNode*)pCond;
    return pOp->pLeft != NULL &&
           nodeType(pOp->pLeft) == QUERY_NODE_COLUMN &&
           0 == strcasecmp(((const SColumnNode*)pOp->pLeft)->colName, colName);
  }

  if (nodeType(pCond) == QUERY_NODE_LOGIC_CONDITION) {
    SNode* pChild = NULL;
    FOREACH(pChild, ((const SLogicConditionNode*)pCond)->pParameterList) {
      if (extScanCondMentionsColumn(pChild, colName)) {
        return true;
      }
    }
  }

  return false;
}

static int32_t extScanCreateMissingTagCond(const SExtColumnDef* pTagCol, SNode** ppCond) {
  int32_t code = TSDB_CODE_SUCCESS;
  SOperatorNode* pOp = NULL;
  SColumnNode* pCol = NULL;
  SValueNode* pVal = NULL;
  char emptyLiteral[] = "";

  if (pTagCol == NULL || ppCond == NULL) {
    return TSDB_CODE_INVALID_PARA;
  }

  code = nodesMakeNode(QUERY_NODE_OPERATOR, (SNode**)&pOp);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  pOp->opType = OP_TYPE_EQUAL;
  pOp->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pOp->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;

  code = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pOp);
    return code;
  }

  tstrncpy(pCol->colName, pTagCol->colName, sizeof(pCol->colName));
  pCol->node.resType.type = TSDB_DATA_TYPE_VARCHAR;
  pCol->node.resType.bytes = TSDB_MAX_BINARY_LEN;
  pOp->pLeft = (SNode*)pCol;

  code = nodesMakeValueNodeFromString(emptyLiteral, &pVal);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pOp);
    return code;
  }
  pOp->pRight = (SNode*)pVal;

  *ppCond = (SNode*)pOp;
  return TSDB_CODE_SUCCESS;
}

static int32_t extScanAugmentInfluxSeriesCond(SNode** ppCond, const SExtTableMeta* pExtMeta) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (ppCond == NULL || *ppCond == NULL || pExtMeta == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t i = 0; i < pExtMeta->numOfCols; ++i) {
    const SExtColumnDef* pCol = &pExtMeta->pCols[i];
    if (!pCol->isTag || extScanCondMentionsColumn(*ppCond, pCol->colName)) {
      continue;
    }

    SNode* pMissingCond = NULL;
    code = extScanCreateMissingTagCond(pCol, &pMissingCond);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }

    if (nodeType(*ppCond) == QUERY_NODE_LOGIC_CONDITION &&
        ((SLogicConditionNode*)*ppCond)->condType == LOGIC_COND_TYPE_AND) {
      code = nodesListMakeStrictAppend(&((SLogicConditionNode*)*ppCond)->pParameterList, pMissingCond);
      if (TSDB_CODE_SUCCESS != code) {
        nodesDestroyNode(pMissingCond);
        return code;
      }
      continue;
    }

    SLogicConditionNode* pAnd = NULL;
    code = nodesMakeNode(QUERY_NODE_LOGIC_CONDITION, (SNode**)&pAnd);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode(pMissingCond);
      return code;
    }
    pAnd->condType = LOGIC_COND_TYPE_AND;
    pAnd->node.resType.type = TSDB_DATA_TYPE_BOOL;
    pAnd->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
    code = nodesMakeList(&pAnd->pParameterList);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode((SNode*)pAnd);
      nodesDestroyNode(pMissingCond);
      return code;
    }
    code = nodesListStrictAppend(pAnd->pParameterList, *ppCond);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode((SNode*)pAnd);
      nodesDestroyNode(pMissingCond);
      return code;
    }
    code = nodesListStrictAppend(pAnd->pParameterList, pMissingCond);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode((SNode*)pAnd);
      return code;
    }
    *ppCond = (SNode*)pAnd;
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t addExtPrimaryTsCol(SScanLogicNode* pExtScan, SNodeList** pCols) {
  int32_t        code = TSDB_CODE_SUCCESS;
  SExtTableNode* pExtTblNode = (SExtTableNode*)pExtScan->pExtTableNode;

  if (NULL == pExtTblNode || NULL == pExtTblNode->pExtMeta ||
      pExtTblNode->tsPrimaryColIdx < 0 ||
      pExtTblNode->tsPrimaryColIdx >= pExtTblNode->pExtMeta->numOfCols) {
    return TSDB_CODE_SUCCESS;
  }

  SNode* pCol = NULL;
  FOREACH(pCol, *pCols) {
    if (PRIMARYKEY_TIMESTAMP_COL_ID == ((SColumnNode*)pCol)->colId) {
      return TSDB_CODE_SUCCESS;
    }
  }

  SExtColumnDef* pPkCol = &pExtTblNode->pExtMeta->pCols[pExtTblNode->tsPrimaryColIdx];

  SColumnNode* pTsCol = NULL;
  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pTsCol));

  tstrncpy(pTsCol->colName, pPkCol->colName, sizeof(pTsCol->colName));
  tstrncpy(pTsCol->tableAlias, pExtTblNode->table.tableAlias, sizeof(pTsCol->tableAlias));
  tstrncpy(pTsCol->dbName, pExtScan->tableName.dbname, sizeof(pTsCol->dbName));
  tstrncpy(pTsCol->tableName, pExtScan->tableName.tname, sizeof(pTsCol->tableName));
  pTsCol->colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  pTsCol->tableId = pExtScan->tableId;
  pTsCol->tableType = pExtScan->tableType;
  pTsCol->node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
  pTsCol->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_TIMESTAMP].bytes;
  pTsCol->node.resType.precision = pExtScan->node.precision;
  pTsCol->colType = COLUMN_TYPE_COLUMN;
  pTsCol->isPrimTs = true;
  pTsCol->isPk = true;
  pTsCol->hasRef = false;
  pTsCol->hasDep = true;

  PLAN_ERR_JRET(nodesListMakePushFront(pCols, (SNode*)pTsCol));

  return code;
_return:
  planError("failed to add primary timestamp column for external scan, code:%d", code);
  return code;
}

static int32_t mergeExtScanFilterCond(SScanLogicNode* pExtScan, const SColRef* pColRef) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SNode*  pFilterCond = NULL;

  QUERY_CHECK_NULL(pExtScan, code, lino, _return, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_NULL(pColRef, code, lino, _return, TSDB_CODE_INVALID_PARA);
  QUERY_CHECK_CONDITION(pColRef->filterCondLen >= 0 &&
                            (0 == pColRef->filterCondLen || NULL != pColRef->filterCondJson),
                        code, lino, _return, TSDB_CODE_INVALID_MSG);
  if (0 == pColRef->filterCondLen) {
    goto _return;
  }

  code = nodesStringToNode(pColRef->filterCondJson, &pFilterCond);
  QUERY_CHECK_CODE(code, lino, _return);
  QUERY_CHECK_NULL(pFilterCond, code, lino, _return, TSDB_CODE_INVALID_MSG);
  code = nodesRestoreExternalFilterLiterals(&pFilterCond, false);
  QUERY_CHECK_CODE(code, lino, _return);
  code = nodesMergeNode(&pExtScan->pPushedConditions, &pFilterCond);
  QUERY_CHECK_CODE(code, lino, _return);

_return:
  nodesDestroyNode(pFilterCond);
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t addExternalSubScanNodeByColRef(SLogicPlanContext* pCxt, SSelectStmt* pSelect,
                                              SVirtualTableNode* pVirtualTable, SColRef* pColRef,
                                              int32_t schemaIndex, SHashObj* refTablesMap,
                                              SHashObj* refTableNodeMap) {
  int32_t         code = TSDB_CODE_SUCCESS;
  int32_t         lino = 0;
  SScanLogicNode* pExtScan = NULL;
  SNode*          pTagCond = NULL;
  bool            created = false;
  bool            put = false;
  uint8_t*        pGroupKey = NULL;
  int32_t         groupKeyLen = 0;

  SExtTableNode* pSourceTable = NULL;
  SNode* pRefNode = NULL;
  FOREACH(pRefNode, pVirtualTable->refTables) {
    if (QUERY_NODE_EXTERNAL_TABLE == nodeType(pRefNode) &&
        0 == strcmp(((SExtTableNode*)pRefNode)->sourceName, pColRef->refSourceName)) {
      pSourceTable = (SExtTableNode*)pRefNode;
      break;
    }
  }
  QUERY_CHECK_NULL(pSourceTable, code, lino, _return, TSDB_CODE_NOT_FOUND);
  const char* schemaName = pColRef->refSchemaName[0] != '\0'
                               ? pColRef->refSchemaName : pSourceTable->srcSchema;
  char tableNameKey[TSDB_EXT_SOURCE_NAME_LEN + TSDB_DB_NAME_LEN + TSDB_EXT_SOURCE_SCHEMA_LEN + TSDB_TABLE_NAME_LEN + 4] = {0};
  buildExtRefTableKey(tableNameKey, sizeof(tableNameKey), pSourceTable->sourceType, pColRef->refSourceName,
                      extRefKeyNamespace(pColRef->refDbName, pColRef->refSchemaName),
                      schemaName, pColRef->refTableName);
  QUERY_CHECK_CONDITION(tableNameKey[0] != '\0', code, lino, _return, TSDB_CODE_INVALID_PARA);
  code = buildExtScanGroupKey(pColRef, pVirtualTable->pMeta, &pGroupKey, &groupKeyLen);
  QUERY_CHECK_CODE(code, lino, _return);

  const SSchemaExt* vtbSchemaExt =
      (pVirtualTable->pMeta->schemaExt && schemaIndex < pVirtualTable->pMeta->tableInfo.numOfColumns)
          ? pVirtualTable->pMeta->schemaExt + schemaIndex
          : NULL;
  SScanLogicNode** ppRefScan = (SScanLogicNode**)taosHashGet(refTablesMap, pGroupKey, groupKeyLen);
  if (NULL == ppRefScan) {
    SNode** ppExtNode = (SNode**)taosHashGet(refTableNodeMap, tableNameKey, strlen(tableNameKey));
    QUERY_CHECK_NULL(ppExtNode, code, lino, _return, TSDB_CODE_NOT_FOUND);
    QUERY_CHECK_NULL(*ppExtNode, code, lino, _return, TSDB_CODE_NOT_FOUND);
    SExtTableNode* pExtTableNode = (SExtTableNode*)*ppExtNode;
    if (pColRef->tagCondLen > 0 && pColRef->tagCondJson != NULL) {
      extScanTryRefreshInfluxMeta(pExtTableNode);
    }

    code = makeExtScanLogicNode(pCxt, (SNode*)pExtTableNode, pColRef->refDbName, pColRef->refTableName, &pExtScan);
    QUERY_CHECK_CODE(code, lino, _return);
    created = true;
    const SReferenceEntry* pReference =
        tVtableReferenceForColumn(&pVirtualTable->pMeta->referenceExt, pColRef->id);
    SReferenceEntry resolvedReference = {0};
    if (VTABLE_BINDING_REFERENCE == pColRef->bindingKind) {
      tstrncpy(resolvedReference.alias, pColRef->referenceAlias, sizeof(resolvedReference.alias));
      tstrncpy(resolvedReference.timeColumn, pColRef->timeColumn, sizeof(resolvedReference.timeColumn));
      pReference = &resolvedReference;
    }
    if (NULL != pReference) {
      pExtScan->bindingKind = VTABLE_BINDING_REFERENCE;
      pExtScan->referenceUid = pColRef->referenceUid != 0 ? pColRef->referenceUid : pVirtualTable->pMeta->uid;
      pExtScan->expectedRversion = pColRef->referenceUid != 0 ? pColRef->expectedRversion
                                                          : pVirtualTable->pMeta->rversion;
      pExtScan->referenceVgId = pColRef->referenceVgId;
      pExtScan->referenceEpSet = pColRef->referenceEpSet;
      tstrncpy(pExtScan->referenceDbFName, pColRef->referenceDbFName, sizeof(pExtScan->referenceDbFName));
      if (pExtScan->referenceVgId == 0) {
        pExtScan->referenceVgId = pVirtualTable->pMeta->vgId;
        if (NULL != pVirtualTable->pVgroupList) {
          for (int32_t i = 0; i < pVirtualTable->pVgroupList->numOfVgroups; ++i) {
            const SVgroupInfo* pVg = &pVirtualTable->pVgroupList->vgroups[i];
            if (pVg->vgId == pExtScan->referenceVgId) pExtScan->referenceEpSet = pVg->epSet;
          }
        }
        SName name = {0};
        code = tNameSetDbName(&name, pCxt->pPlanCxt->acctId, pVirtualTable->table.dbName,
                              strlen(pVirtualTable->table.dbName));
        QUERY_CHECK_CODE(code, lino, _return);
        code = tNameGetFullDbName(&name, pExtScan->referenceDbFName);
        QUERY_CHECK_CODE(code, lino, _return);
      }
      tstrncpy(pExtScan->referenceAlias, pReference->alias, sizeof(pExtScan->referenceAlias));
      tstrncpy(pExtScan->timeColumn, pReference->timeColumn, sizeof(pExtScan->timeColumn));
      SExtTableNode* pBoundTable = (SExtTableNode*)pExtScan->pExtTableNode;
      pBoundTable->tsPrimaryColIdx = extFindColumnIndex(pBoundTable->sourceType,
                                                      pBoundTable->pExtMeta, pReference->timeColumn);
      QUERY_CHECK_CONDITION(pBoundTable->tsPrimaryColIdx >= 0, code, lino, _return,
                            TSDB_CODE_EXT_SCHEMA_CHANGED);
      if (pColRef->filterCondLen > 0) {
        code = nodesStringToNode(pColRef->filterCondJson, &pExtScan->pReferenceFilter);
        QUERY_CHECK_CODE(code, lino, _return);
      }
    }
    pExtScan->scanSeq[0] = pSelect->hasRepeatScanFuncs ? 2 : 1;
    pExtScan->node.precision = pVirtualTable->pMeta->tableInfo.precision;
    if (EXT_SOURCE_MYSQL == pExtTableNode->sourceType || EXT_SOURCE_POSTGRESQL == pExtTableNode->sourceType ||
        EXT_SOURCE_SQLSERVER == pExtTableNode->sourceType || EXT_SOURCE_ORACLE == pExtTableNode->sourceType ||
        EXT_SQL_DIALECT_INFLUXDB_1_8 == pExtTableNode->capability.dialect) {
      SExtTableNode* pScanTable = (SExtTableNode*)pExtScan->pExtTableNode;
      // Keep each condition group's slot identity distinct without changing the remote table name.
      snprintf(pScanTable->table.tableAlias, sizeof(pScanTable->table.tableAlias), "_vtb_ext_%d",
               pCxt->nextExtScanAliasId++);
    }

    // Deserialize the SERIES tag condition and merge it into the scan WHERE.
    // InfluxDB materializes missing tags as empty strings in SQL results, so when a
    // SERIES predates tag growth we pin every newly-appeared tag to ''.
    if (pColRef->tagCondLen > 0 && pColRef->tagCondJson) {
      code = nodesStringToNode(pColRef->tagCondJson, &pTagCond);
      QUERY_CHECK_CODE(code, lino, _return);
      QUERY_CHECK_NULL(pTagCond, code, lino, _return, TSDB_CODE_INVALID_MSG);
      if (pExtTableNode->capability.dialect == EXT_SQL_DIALECT_INFLUXDB_1_8) {
        SExtTableNode* pScanTable = (SExtTableNode*)pExtScan->pExtTableNode;
        TSWAP(pScanTable->pSeriesCondition, pTagCond);
      } else if (pExtTableNode->sourceType == EXT_SOURCE_INFLUXDB) {
        code = extScanAugmentInfluxSeriesCond(&pTagCond, pExtTableNode->pExtMeta);
        QUERY_CHECK_CODE(code, lino, _return);
      }
      code = nodesMergeNode(&pExtScan->node.pConditions, &pTagCond);
      QUERY_CHECK_CODE(code, lino, _return);
    }
    code = mergeExtScanFilterCond(pExtScan, pColRef);
    QUERY_CHECK_CODE(code, lino, _return);

    code = scanAddCol((SLogicNode*)pExtScan, pColRef, &pVirtualTable->table,
                      &pVirtualTable->pMeta->schema[schemaIndex], vtbSchemaExt, 0, NULL, false);
    QUERY_CHECK_CODE(code, lino, _return);
    code = taosHashPut(refTablesMap, pGroupKey, groupKeyLen, &pExtScan, POINTER_BYTES);
    QUERY_CHECK_CODE(code, lino, _return);
    put = true;
  } else {
    pExtScan = *ppRefScan;
    code = scanAddCol((SLogicNode*)pExtScan, pColRef, &pVirtualTable->table,
                      &pVirtualTable->pMeta->schema[schemaIndex], vtbSchemaExt, 0, NULL, false);
    QUERY_CHECK_CODE(code, lino, _return);
  }

_return:
  taosMemoryFree(pGroupKey);
  nodesDestroyNode(pTagCond);
  if (TSDB_CODE_SUCCESS != code && created && !put) {
    nodesDestroyNode((SNode*)pExtScan);
  }
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  }
  return code;
}

static int32_t addExternalSubScanNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SVirtualTableNode* pVirtualTable,
                                      int32_t colRefIndex, int32_t schemaIndex, SHashObj* refTablesMap,
                                      SHashObj* refTableNodeMap) {
  return addExternalSubScanNodeByColRef(pCxt, pSelect, pVirtualTable, &pVirtualTable->pMeta->colRef[colRefIndex],
                                        schemaIndex, refTablesMap, refTableNodeMap);
}

static int32_t addSubScanNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SVirtualTableNode* pVirtualTable,
                              int32_t colRefIndex, int32_t schemaIndex, SHashObj* refTablesMap,
                              SHashObj* refTableNodeMap) {
  SColRef *pColRef = &pVirtualTable->pMeta->colRef[colRefIndex];
  if (pColRef->refSourceName[0] != '\0') {
    return addExternalSubScanNode(pCxt, pSelect, pVirtualTable, colRefIndex, schemaIndex, refTablesMap,
                                  refTableNodeMap);
  }

  int32_t     code = TSDB_CODE_SUCCESS;
  col_id_t    colId = 0;
  int32_t     colIdx = 0;
  SNode      *pRefTable = NULL;
  SLogicNode *pRefScan = NULL;
  bool        put = false;

  code = findRefTableNode(refTableNodeMap, pColRef->refDbName, pColRef->refTableName, &pRefTable);
  if (TSDB_CODE_SUCCESS != code) {
    if (TSDB_CODE_NOT_FOUND == code) {
      return generateUsageErrMsg(pCxt->pPlanCxt->pMsg, pCxt->pPlanCxt->msgLen, TSDB_CODE_VTABLE_SRC_TABLE_NOT_EXIST,
                                 pColRef->refDbName, pColRef->refTableName, pVirtualTable->table.dbName,
                                 pVirtualTable->table.tableName);
    }
    // internal errors from nodesCloneNode (e.g. OOM) must not masquerade as a missing source table
    return code;
  }
  code = findRefColId(pRefTable, pColRef->refColName, &colId, &colIdx);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pRefTable);
    return generateUsageErrMsg(pCxt->pPlanCxt->pMsg, pCxt->pPlanCxt->msgLen, TSDB_CODE_VTABLE_SRC_COL_NOT_FOUND,
                               pColRef->refDbName, pColRef->refTableName, pColRef->refColName,
                               pVirtualTable->table.dbName, pVirtualTable->table.tableName);
  }

  char tableNameKey[TSDB_TABLE_FNAME_LEN] = {0};
  TSlice tableNameBuf = {0};
  sliceInit(&tableNameBuf, tableNameKey, sizeof(tableNameKey));
  PLAN_ERR_JRET(sliceAppend(&tableNameBuf, pColRef->refDbName, strlen(pColRef->refDbName)));
  PLAN_ERR_JRET(sliceAppend(&tableNameBuf, ".", 1));
  PLAN_ERR_JRET(sliceAppend(&tableNameBuf, pColRef->refTableName, strlen(pColRef->refTableName)));

  const SSchema* pRefColSchema = &((SRealTableNode*)pRefTable)->pMeta->schema[colIdx];
  bool isTagInRefTable = (colIdx >= ((SRealTableNode*)pRefTable)->pMeta->tableInfo.numOfColumns);
  const SSchemaExt* pRefSchemaExt =
      (((SRealTableNode*)pRefTable)->pMeta->schemaExt && colIdx < ((SRealTableNode*)pRefTable)->pMeta->tableInfo.numOfColumns)
          ? ((SRealTableNode*)pRefTable)->pMeta->schemaExt + colIdx
          : NULL;
  const SSchemaExt* pVtbSchemaExt =
      (pVirtualTable->pMeta->schemaExt && schemaIndex < pVirtualTable->pMeta->tableInfo.numOfColumns)
          ? pVirtualTable->pMeta->schemaExt + schemaIndex
          : NULL;
  SLogicNode **ppRefScan = (SLogicNode **)taosHashGet(refTablesMap, &tableNameKey, strlen(tableNameKey));
  if (NULL == ppRefScan) {
    PLAN_ERR_JRET(createRefScanLogicNode(pCxt, pSelect, (SRealTableNode*)pRefTable, &pRefScan));
    PLAN_ERR_JRET(checkColRefType(&pVirtualTable->pMeta->schema[schemaIndex], pVtbSchemaExt, pRefColSchema,
                                  pRefSchemaExt));
    PLAN_ERR_JRET(scanAddCol(pRefScan, pColRef, &pVirtualTable->table, &pVirtualTable->pMeta->schema[schemaIndex], pVtbSchemaExt, colId, pRefColSchema, isTagInRefTable));
    PLAN_ERR_JRET(taosHashPut(refTablesMap, &tableNameKey, strlen(tableNameKey), &pRefScan, POINTER_BYTES));
    put = true;
  } else {
    pRefScan = *ppRefScan;
    PLAN_ERR_JRET(checkColRefType(&pVirtualTable->pMeta->schema[schemaIndex], pVtbSchemaExt, pRefColSchema, pRefSchemaExt));
    PLAN_ERR_JRET(scanAddCol(pRefScan, pColRef, &pVirtualTable->table, &pVirtualTable->pMeta->schema[schemaIndex], pVtbSchemaExt, colId, pRefColSchema, isTagInRefTable));
  }

  nodesDestroyNode((SNode*)pRefTable);
  return code;
_return:
  nodesDestroyNode((SNode*)pRefTable);
  if (!put) {
    nodesDestroyNode((SNode*)pRefScan);
  }
  return code;
}

static int32_t addSubScanNodeByRef(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SVirtualTableNode* pVirtualTable,
                                   SColRef* pColRef, int32_t schemaIndex, SHashObj* refTablesMap,
                                   SHashObj* refTableNodeMap) {
  if (pColRef->refSourceName[0] != '\0') {
    return addExternalSubScanNodeByColRef(pCxt, pSelect, pVirtualTable, pColRef, schemaIndex, refTablesMap,
                                          refTableNodeMap);
  }
  int32_t     code = TSDB_CODE_SUCCESS;
  col_id_t    colId = 0;
  int32_t     colIdx = 0;
  SNode*      pRefTable = NULL;
  SLogicNode* pRefScan = NULL;
  bool        put = false;

  code = findRefTableNode(refTableNodeMap, pColRef->refDbName, pColRef->refTableName, &pRefTable);
  if (TSDB_CODE_SUCCESS != code) {
    if (TSDB_CODE_NOT_FOUND == code) {
      return generateUsageErrMsg(pCxt->pPlanCxt->pMsg, pCxt->pPlanCxt->msgLen, TSDB_CODE_VTABLE_SRC_TABLE_NOT_EXIST,
                                 pColRef->refDbName, pColRef->refTableName, pVirtualTable->table.dbName,
                                 pVirtualTable->table.tableName);
    }
    // internal errors from nodesCloneNode (e.g. OOM) must not masquerade as a missing source table
    return code;
  }
  code = findRefColId(pRefTable, pColRef->refColName, &colId, &colIdx);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pRefTable);
    return generateUsageErrMsg(pCxt->pPlanCxt->pMsg, pCxt->pPlanCxt->msgLen, TSDB_CODE_VTABLE_SRC_COL_NOT_FOUND,
                               pColRef->refDbName, pColRef->refTableName, pColRef->refColName,
                               pVirtualTable->table.dbName, pVirtualTable->table.tableName);
  }

  char   tableNameKey[TSDB_TABLE_FNAME_LEN] = {0};
  TSlice tableNameBuf = {0};
  sliceInit(&tableNameBuf, tableNameKey, sizeof(tableNameKey));
  PLAN_ERR_JRET(sliceAppend(&tableNameBuf, pColRef->refDbName, strlen(pColRef->refDbName)));
  PLAN_ERR_JRET(sliceAppend(&tableNameBuf, ".", 1));
  PLAN_ERR_JRET(sliceAppend(&tableNameBuf, pColRef->refTableName, strlen(pColRef->refTableName)));

  SLogicNode** ppRefScan = (SLogicNode**)taosHashGet(refTablesMap, &tableNameKey, strlen(tableNameKey));
  const SSchema* pRefColSchema = &((SRealTableNode*)pRefTable)->pMeta->schema[colIdx];

  const SSchemaExt* pRefSchemaExt =
      (((SRealTableNode*)pRefTable)->pMeta->schemaExt && colIdx < ((SRealTableNode*)pRefTable)->pMeta->tableInfo.numOfColumns)
          ? ((SRealTableNode*)pRefTable)->pMeta->schemaExt + colIdx
          : NULL;
  const SSchemaExt* pVtbSchemaExt =
      (pVirtualTable->pMeta->schemaExt && schemaIndex < pVirtualTable->pMeta->tableInfo.numOfColumns)
          ? pVirtualTable->pMeta->schemaExt + schemaIndex
          : NULL;
  bool isTagInRefTable = (colIdx >= ((SRealTableNode*)pRefTable)->pMeta->tableInfo.numOfColumns);
  if (NULL == ppRefScan) {
    PLAN_ERR_JRET(createRefScanLogicNode(pCxt, pSelect, (SRealTableNode*)pRefTable, &pRefScan));
    PLAN_ERR_JRET(checkColRefType(&pVirtualTable->pMeta->schema[schemaIndex], pVtbSchemaExt, pRefColSchema, pRefSchemaExt));
    PLAN_ERR_JRET(scanAddCol(pRefScan, pColRef, &pVirtualTable->table, &pVirtualTable->pMeta->schema[schemaIndex], pVtbSchemaExt, colId,
                             pRefColSchema, isTagInRefTable));
    PLAN_ERR_JRET(taosHashPut(refTablesMap, &tableNameKey, strlen(tableNameKey), &pRefScan, POINTER_BYTES));
    put = true;
  } else {
    pRefScan = *ppRefScan;
    PLAN_ERR_JRET(checkColRefType(&pVirtualTable->pMeta->schema[schemaIndex], pVtbSchemaExt, pRefColSchema, pRefSchemaExt));
    PLAN_ERR_JRET(scanAddCol(pRefScan, pColRef, &pVirtualTable->table, &pVirtualTable->pMeta->schema[schemaIndex], pVtbSchemaExt, colId,
                             pRefColSchema, isTagInRefTable));
  }

  nodesDestroyNode((SNode*)pRefTable);
  return code;
_return:
  nodesDestroyNode((SNode*)pRefTable);
  if (!put) {
    nodesDestroyNode((SNode*)pRefScan);
  }
  return code;
}

static int32_t makeVirtualScanLogicNode(SLogicPlanContext* pCxt, SVirtualTableNode* pVirtualTable,
                                        SVirtualScanLogicNode* pScan) {
  TSWAP(pScan->pVgroupList, pVirtualTable->pVgroupList);
  pScan->tableId = pVirtualTable->pMeta->uid;
  pScan->stableId = pVirtualTable->pMeta->suid;
  pScan->tableType = pVirtualTable->pMeta->tableType;
  pScan->hasFilterCond = pVirtualTable->hasFilterCond;
  pScan->hasReferenceBinding = pVirtualTable->hasReferenceBinding;
  pScan->sameRefPrecision = pVirtualTable->sameRefPrecision;
  pScan->node.precision = pVirtualTable->pMeta->tableInfo.precision;
  pScan->tableName.type = TSDB_TABLE_NAME_T;
  pScan->tableName.acctId = pCxt->pPlanCxt->acctId;
  tstrncpy(pScan->tableName.dbname, pVirtualTable->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pScan->tableName.tname, pVirtualTable->table.tableName, TSDB_TABLE_NAME_LEN);
  return TSDB_CODE_SUCCESS;
}

static void destroyScanLogicNode(void* data) {
  if (data == NULL) {
    return;
  }
  SScanLogicNode* pNode = *(SScanLogicNode **)data;
  nodesDestroyNode((SNode*)pNode);
}

static int32_t findColRefIndex(SColRef* pColRef, SVirtualTableNode* pVirtualTable, col_id_t colId) {
  for (int32_t i = 0; i < pVirtualTable->pMeta->numOfColRefs; i++) {
    if (pColRef[i].id == colId) {
      return i;
    }
  }
  return -1;
}

static int32_t findTagRefIndex(SColRef* pTagRef, SVirtualTableNode* pVirtualTable, col_id_t colId) {
  for (int32_t i = 0; i < pVirtualTable->pMeta->numOfTagRefs; i++) {
    if (pTagRef[i].id == colId) {
      return i;
    }
  }
  return -1;
}

static int32_t findSchemaIndex(const SSchema* pSchema, int32_t numOfColumns, col_id_t colId);

static int32_t findTagRefIndexByName(SColRef* pTagRef, SVirtualTableNode* pVirtualTable, const char* colName) {
  if (colName == NULL || colName[0] == '\0') {
    return -1;
  }

  int32_t totalCols = pVirtualTable->pMeta->tableInfo.numOfColumns + pVirtualTable->pMeta->tableInfo.numOfTags;
  for (int32_t i = 0; i < pVirtualTable->pMeta->numOfTagRefs; ++i) {
    if (pTagRef[i].colName[0] != '\0' && 0 == strcasecmp(pTagRef[i].colName, colName)) {
      return i;
    }
    int32_t schemaIndex = findSchemaIndex(pVirtualTable->pMeta->schema, totalCols, pTagRef[i].id);
    if (schemaIndex < 0) {
      continue;
    }
    if (0 == strcasecmp(pVirtualTable->pMeta->schema[schemaIndex].name, colName)) {
      return i;
    }
  }
  return -1;
}

static int32_t findColRefIndexByName(SColRef* pColRef, SVirtualTableNode* pVirtualTable, const char* colName) {
  if (colName == NULL || colName[0] == '\0') {
    return -1;
  }

  for (int32_t i = 0; i < pVirtualTable->pMeta->numOfColRefs; ++i) {
    if (pColRef[i].colName[0] != '\0' && 0 == strcasecmp(pColRef[i].colName, colName)) {
      return i;
    }
  }

  return -1;
}

typedef struct {
  SVirtualTableNode* pVirtualTable;
  SHashObj*          pRefTablesMap;
  int32_t            code;
} SSyncVTableColRefCxt;

static bool isSameVirtualTableCol(SVirtualTableNode* pVirtualTable, SColumnNode* pCol) {
  if (NULL == pVirtualTable || NULL == pCol) {
    return false;
  }
  if ('\0' != pCol->tableAlias[0] && '\0' != pVirtualTable->table.tableAlias[0] &&
      0 != strcmp(pCol->tableAlias, pVirtualTable->table.tableAlias)) {
    return false;
  }

  if (pCol->tableId == pVirtualTable->pMeta->uid) {
    return true;
  }

  return 0 == strcmp(pCol->dbName, pVirtualTable->table.dbName) &&
         0 == strcmp(pCol->tableName, pVirtualTable->table.tableName);
}

// Locate the source column schema for a virtual table column reference.  Only real table
// references carry a locally cached schema; external sources negotiate widths at runtime.
static const SSchema* findVtbRefColSchema(SVirtualTableNode* pVirtualTable, const SColRef* pRef, bool tagOnly) {
  if (NULL == pVirtualTable || NULL == pRef || !pRef->hasRef || '\0' == pRef->refColName[0]) {
    return NULL;
  }
  SNode* pNode = NULL;
  FOREACH(pNode, pVirtualTable->refTables) {
    if (QUERY_NODE_REAL_TABLE != nodeType(pNode)) {
      continue;
    }
    SRealTableNode* pRefTable = (SRealTableNode*)pNode;
    if (0 != strcmp(pRefTable->table.dbName, pRef->refDbName)) {
      continue;
    }
    if (0 != strcmp(pRefTable->table.tableName, pRef->refTableName) &&
        0 != strcmp(pRefTable->table.tableAlias, pRef->refTableName)) {
      continue;
    }
    if (NULL == pRefTable->pMeta || NULL == pRefTable->pMeta->schema) {
      return NULL;
    }
    // Search only the column or the tag section: an ordinary column and a tag can share a
    // name, and widening one by the other's source width would be wrong.
    int32_t begin = tagOnly ? pRefTable->pMeta->tableInfo.numOfColumns : 0;
    int32_t end = tagOnly ? (pRefTable->pMeta->tableInfo.numOfColumns + pRefTable->pMeta->tableInfo.numOfTags)
                          : pRefTable->pMeta->tableInfo.numOfColumns;
    for (int32_t i = begin; i < end; ++i) {
      if (0 == strcasecmp(pRefTable->pMeta->schema[i].name, pRef->refColName)) {
        return &pRefTable->pMeta->schema[i];
      }
    }
    return NULL;
  }
  return NULL;
}

// A virtual varlen column returns the full source value even when the source column is
// wider than the declared virtual width (DDL gates only the type, by design).  Widen the
// plan column to the source width so every downstream fixed-size buffer (function
// interbuf, tuple-store row image, merge output column) stays a true upper bound.
static void widenVirtualColWidth(SVirtualTableNode* pVirtualTable, SColumnNode* pCol, const SColRef* pRef,
                                bool tagOnly) {
  if (NULL == pCol || PRIMARYKEY_TIMESTAMP_COL_ID == pCol->colId ||
      !IS_VAR_DATA_TYPE(pCol->node.resType.type)) {
    return;
  }
  const SSchema* pRefSchema = findVtbRefColSchema(pVirtualTable, pRef, tagOnly);
  if (NULL != pRefSchema && pRefSchema->bytes > pCol->node.resType.bytes) {
    planDebug("widenVirtualColWidth: col %s, vtb bytes=%d, ref bytes=%d", pCol->colName, pCol->node.resType.bytes,
              pRefSchema->bytes);
    pCol->node.resType.bytes = pRefSchema->bytes;
  }
}

// Same width adjustment for a column list on paths where syncVirtualTableColRefs never runs
// (e.g. virtual super table scan columns).
static void widenVirtualScanColsImpl(SVirtualTableNode* pVirtualTable, SNodeList* pCols, bool tagOnly) {
  if (NULL == pVirtualTable || NULL == pVirtualTable->pMeta) {
    return;
  }
  SNode* pNode = NULL;
  FOREACH(pNode, pCols) {
    if (QUERY_NODE_COLUMN != nodeType(pNode)) {
      continue;
    }
    SColumnNode* pCol = (SColumnNode*)pNode;
    SColRef*     pRef = NULL;
    // A tag list must resolve against tagRef only: a same-named ordinary column would
    // otherwise match colRef first and widen the tag by the wrong source column.
    int32_t colRefIndex = -1;
    if (!tagOnly && NULL != pVirtualTable->pMeta->colRef) {
      colRefIndex = findColRefIndex(pVirtualTable->pMeta->colRef, pVirtualTable, pCol->colId);
      if (colRefIndex < 0) {
        colRefIndex = findColRefIndexByName(pVirtualTable->pMeta->colRef, pVirtualTable, pCol->colName);
      }
    }
    if (colRefIndex >= 0) {
      pRef = &pVirtualTable->pMeta->colRef[colRefIndex];
    } else {
      int32_t tagRefIndex = (NULL != pVirtualTable->pMeta->tagRef)
                             ? findTagRefIndex(pVirtualTable->pMeta->tagRef, pVirtualTable, pCol->colId)
                             : -1;
      if (tagRefIndex < 0) {
        tagRefIndex = findTagRefIndexByName(pVirtualTable->pMeta->tagRef, pVirtualTable, pCol->colName);
      }
      if (tagRefIndex >= 0) {
        pRef = &pVirtualTable->pMeta->tagRef[tagRefIndex];
      }
    }
    if (NULL != pRef && pRef->hasRef) {
      // The ref may still have been resolved from tagRef above (the fallback branch);
      // search the section it actually came from.
      widenVirtualColWidth(pVirtualTable, pCol, pRef, tagOnly || colRefIndex < 0);
    }
  }
}

static void widenVirtualScanCols(SVirtualTableNode* pVirtualTable, SNodeList* pCols) {
  widenVirtualScanColsImpl(pVirtualTable, pCols, false);
}

static void widenVirtualTagCols(SVirtualTableNode* pVirtualTable, SNodeList* pCols) {
  widenVirtualScanColsImpl(pVirtualTable, pCols, true);
}

static bool isTimeAlignOutCol(const SVirtualTableNode* pTable, const SColumnNode* pCol) {
  return pTable->pAlignCols != NULL && pCol != NULL && pCol->isAlignOut;
}

static EDealRes syncVirtualTableColRefImpl(SNode* pNode, void* pContext) {
  switch (nodeType(pNode)) {
    case QUERY_NODE_COLUMN:
      break;
    default:
      return DEAL_RES_CONTINUE;
  }

  SSyncVTableColRefCxt* pCxt = (SSyncVTableColRefCxt*)pContext;
  SColumnNode*          pCol = (SColumnNode*)pNode;
  SColRef*              pRef = NULL;
  uint8_t*              pGroupKey = NULL;
  int32_t               groupKeyLen = 0;
  int32_t               code = pCxt->code;
  int32_t               lino = 0;

  QUERY_CHECK_CODE(code, lino, _return);

  if (!isSameVirtualTableCol(pCxt->pVirtualTable, pCol)) {
    return DEAL_RES_CONTINUE;
  }

  // TIME_ALIGN outputs are computed by the scan and are not references to the source table,
  // even though they carry the source column id.
  if (isTimeAlignOutCol(pCxt->pVirtualTable, pCol)) {
    pCol->hasRef = false;
    pCol->refSourceName[0] = '\0';
    pCol->refDbName[0] = '\0';
    pCol->refTableName[0] = '\0';
    pCol->refColName[0] = '\0';
    return DEAL_RES_CONTINUE;
  }

  int32_t colRefIndex = findColRefIndex(pCxt->pVirtualTable->pMeta->colRef, pCxt->pVirtualTable, pCol->colId);
  if (colRefIndex < 0) {
    colRefIndex = findColRefIndexByName(pCxt->pVirtualTable->pMeta->colRef, pCxt->pVirtualTable, pCol->colName);
  }
  if (colRefIndex >= 0) {
    pRef = &pCxt->pVirtualTable->pMeta->colRef[colRefIndex];
  } else {
    int32_t tagRefIndex = findTagRefIndex(pCxt->pVirtualTable->pMeta->tagRef, pCxt->pVirtualTable, pCol->colId);
    if (tagRefIndex < 0) {
      tagRefIndex = findTagRefIndexByName(pCxt->pVirtualTable->pMeta->tagRef, pCxt->pVirtualTable, pCol->colName);
    }
    if (tagRefIndex >= 0) {
      pRef = &pCxt->pVirtualTable->pMeta->tagRef[tagRefIndex];
    }
  }

  if (NULL != pRef && pRef->hasRef) {
    pCol->hasRef = true;
    tstrncpy(pCol->refSourceName, pRef->refSourceName, sizeof(pCol->refSourceName));
    tstrncpy(pCol->refDbName, pRef->refDbName, sizeof(pCol->refDbName));
    tstrncpy(pCol->refTableName, pRef->refTableName, sizeof(pCol->refTableName));
    tstrncpy(pCol->refColName, pRef->refColName, sizeof(pCol->refColName));
    widenVirtualColWidth(pCxt->pVirtualTable, pCol, pRef, colRefIndex < 0);
    if (NULL != pCxt->pRefTablesMap && '\0' != pRef->refSourceName[0] &&
        PRIMARYKEY_TIMESTAMP_COL_ID != pCol->colId && !pCol->isPrimTs) {
      code = buildExtScanGroupKey(pRef, pCxt->pVirtualTable->pMeta, &pGroupKey, &groupKeyLen);
      QUERY_CHECK_CODE(code, lino, _return);
      SScanLogicNode** ppScan = taosHashGet(pCxt->pRefTablesMap, pGroupKey, groupKeyLen);
      QUERY_CHECK_NULL(ppScan, code, lino, _return, TSDB_CODE_PLAN_INTERNAL_ERROR);
      QUERY_CHECK_NULL(*ppScan, code, lino, _return, TSDB_CODE_PLAN_INTERNAL_ERROR);
      SExtTableNode* pScanTable = (SExtTableNode*)(*ppScan)->pExtTableNode;
      QUERY_CHECK_NULL(pScanTable, code, lino, _return, TSDB_CODE_PLAN_INTERNAL_ERROR);
      tstrncpy(pCol->refSourceName, pScanTable->sourceName, sizeof(pCol->refSourceName));
      // The scan's namespace is what the scan-side slot key was built from, so
      // the project-side key must use the same one.  Oracle keeps the middle
      // path segment (the schema) in schemaName rather than table.dbName, so an
      // empty dbName means "use the schema" instead of "no namespace".
      tstrncpy(pCol->refDbName,
               pScanTable->table.dbName[0] != '\0' ? pScanTable->table.dbName : pScanTable->schemaName,
               sizeof(pCol->refDbName));
      tstrncpy(pCol->refTableName, pScanTable->table.tableAlias, sizeof(pCol->refTableName));
    }
  } else {
    pCol->hasRef = false;
    pCol->refSourceName[0] = '\0';
    pCol->refDbName[0] = '\0';
    pCol->refTableName[0] = '\0';
    pCol->refColName[0] = '\0';
  }

_return:
  taosMemoryFree(pGroupKey);
  pCxt->code = code;
  if (TSDB_CODE_SUCCESS != code) {
    qError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    return DEAL_RES_ERROR;
  }
  return DEAL_RES_CONTINUE;
}

static int32_t syncVirtualTableColRefs(SNodeList* pExprs, SVirtualTableNode* pVirtualTable, SHashObj* pRefTablesMap) {
  if (NULL == pExprs) {
    return TSDB_CODE_SUCCESS;
  }

  SSyncVTableColRefCxt cxt = {.pVirtualTable = pVirtualTable, .pRefTablesMap = pRefTablesMap};
  nodesWalkExprs(pExprs, syncVirtualTableColRefImpl, &cxt);
  return cxt.code;
}

static int32_t syncVirtualTableStmtColRefs(SSelectStmt* pSelect, SVirtualTableNode* pVirtualTable,
                                           SHashObj* pRefTablesMap) {
  SSyncVTableColRefCxt cxt = {.pVirtualTable = pVirtualTable, .pRefTablesMap = pRefTablesMap};
  nodesWalkSelectStmt(pSelect, SQL_CLAUSE_FROM, syncVirtualTableColRefImpl, &cxt);
  return cxt.code;
}

typedef struct {
  SVirtualTableNode* pTable;
  bool               needsScan;
  int32_t            code;
} SRewriteVtableColCxt;

static bool canRewriteUnreferencedVtableCol(const SRewriteVtableColCxt* pCxt, SColumnNode* pCol) {
  return COLUMN_TYPE_COLUMN == pCol->colType && !pCol->hasRef &&
         !pCol->hasDep && !pCol->isPrimTs &&
         PRIMARYKEY_TIMESTAMP_COL_ID != pCol->colId &&
         isSameVirtualTableCol(pCxt->pTable, pCol);
}

static EDealRes checkUnreferencedVtableSlot(SNode* pNode, void* pContext) {
  SRewriteVtableColCxt* pCxt = pContext;
  if (QUERY_NODE_COLUMN == nodeType(pNode) && canRewriteUnreferencedVtableCol(pCxt, (SColumnNode*)pNode)) {
    pCxt->needsScan = true;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

static EDealRes checkVtableSlotConsumer(SNode* pNode, void* pContext) {
  SRewriteVtableColCxt* pCxt = pContext;
  if (pCxt->needsScan) {
    return DEAL_RES_END;
  }
  switch (nodeType(pNode)) {
    case QUERY_NODE_FILL:
      // FILL assigns its values by projection position, including selection companions.
      pCxt->needsScan = true;
      break;
    case QUERY_NODE_EXTERNAL_WINDOW:
      // The external window walker visits its time column only.
      pCxt->needsScan = NULL != ((SExternalWindowNode*)pNode)->pFill;
      break;
    case QUERY_NODE_SQL_WINDOW_SPEC:
      // Both named and inline OVER clauses use input slots for their keys.
      nodesWalkExpr(pNode, checkUnreferencedVtableSlot, pCxt);
      break;
    case QUERY_NODE_JOIN_TABLE: {
      SJoinTableNode* pJoin = (SJoinTableNode*)pNode;
      // The generic JOIN walker only visits ON and the two inputs.
      nodesWalkExpr(pJoin->pOnCond, checkUnreferencedVtableSlot, pCxt);
      nodesWalkExpr(pJoin->addPrimCond, checkUnreferencedVtableSlot, pCxt);
      nodesWalkExprs(pJoin->pWindowTime, checkUnreferencedVtableSlot, pCxt);
      break;
    }
    case QUERY_NODE_CORRELATION_PARAM_BINDING:
      nodesWalkExpr(((SCorrelationParamBindingNode*)pNode)->pSource, checkUnreferencedVtableSlot, pCxt);
      break;
    case QUERY_NODE_FUNCTION: {
      SFunctionNode* pFunc = (SFunctionNode*)pNode;
      if (!fmIsScalarFunc(pFunc->funcId) && !fmIsSelectValueFunc(pFunc->funcId)) {
        nodesWalkExprs(pFunc->pParameterList, checkUnreferencedVtableSlot, pCxt);
      }
      break;
    }
    default:
      break;
  }
  return pCxt->needsScan ? DEAL_RES_END : DEAL_RES_CONTINUE;
}

static EDealRes rewriteUnreferencedVtableCol(SNode** ppNode, void* pContext) {
  SRewriteVtableColCxt* pCxt = pContext;
  if (TSDB_CODE_SUCCESS != pCxt->code) {
    return DEAL_RES_ERROR;
  }
  SNode* pColumn = *ppNode;
  if (QUERY_NODE_FUNCTION == nodeType(pColumn)) {
    SFunctionNode* pFunc = (SFunctionNode*)pColumn;
    if (!fmIsSelectValueFunc(pFunc->funcId)) {
      return DEAL_RES_CONTINUE;
    }
    // Selection companions require a column slot. Replace the wrapper too.
    pColumn = nodesListGetNode(pFunc->pParameterList, 0);
  }
  if (NULL == pColumn || QUERY_NODE_COLUMN != nodeType(pColumn)) {
    return DEAL_RES_CONTINUE;
  }

  if (!canRewriteUnreferencedVtableCol(pCxt, (SColumnNode*)pColumn)) {
    return DEAL_RES_CONTINUE;
  }

  SValueNode* pNull = NULL;
  pCxt->code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pNull);
  if (TSDB_CODE_SUCCESS != pCxt->code) {
    return DEAL_RES_ERROR;
  }
  pNull->node = *(SExprNode*)*ppNode;
  pNull->node.type = QUERY_NODE_VALUE;
  pNull->node.hasNull = true;
  pNull->translate = true;
  pNull->isNull = true;
  ((SExprNode*)*ppNode)->pAssociation = NULL;
  nodesDestroyNode(*ppNode);
  *ppNode = (SNode*)pNull;
  return DEAL_RES_IGNORE_CHILD;
}

static int32_t rewriteUnreferencedVtableCols(SSelectStmt* pSelect,
                                            SVirtualTableNode* pTable,
                                            SVirtualScanLogicNode* pScan) {
  // TIME_ALIGN adds raw input slots to the scan even when only its outputs are selected.
  if (NULL != pTable->pAlignCols) {
    return TSDB_CODE_SUCCESS;
  }
  // A consumer that needs an unbound column as a slot already requires the virtual scan.
  // Check before changing either the statement or the scan's output columns.
  SRewriteVtableColCxt cxt = {.pTable = pTable};
  nodesWalkExpr(pSelect->pWindow, checkUnreferencedVtableSlot, &cxt);
  nodesWalkSelectStmt(pSelect, SQL_CLAUSE_FROM, checkVtableSlotConsumer, &cxt);
  if (cxt.needsScan) {
    return TSDB_CODE_SUCCESS;
  }
  nodesRewriteSelectStmt(pSelect, SQL_CLAUSE_FROM,
                        rewriteUnreferencedVtableCol, &cxt);
  PLAN_ERR_RET(cxt.code);

  SNode* pNode = NULL;
  FOREACH(pNode, pScan->pScanCols) {
    if (canRewriteUnreferencedVtableCol(&cxt, (SColumnNode*)pNode)) {
      ERASE_NODE(pScan->pScanCols);
    }
  }
  return TSDB_CODE_SUCCESS;
}

// Second pass after syncVirtualTable*ColRefs: _select_value subsidiaries size their tuple
// row image from the function result width (prepareBuf), so a widened virtual column
// parameter must widen the wrapping function too, keeping write/read strides consistent.
static EDealRes widenSelectValueFuncWidthImpl(SNode* pNode, void* pContext) {
  if (QUERY_NODE_FUNCTION != nodeType(pNode)) {
    return DEAL_RES_CONTINUE;
  }
  SFunctionNode* pFunc = (SFunctionNode*)pNode;
  if (FUNCTION_TYPE_SELECT_VALUE != pFunc->funcType || !IS_VAR_DATA_TYPE(pFunc->node.resType.type) ||
      LIST_LENGTH(pFunc->pParameterList) <= 0) {
    return DEAL_RES_CONTINUE;
  }
  SNode* pParam = nodesListGetNode(pFunc->pParameterList, 0);
  if (QUERY_NODE_COLUMN == nodeType(pParam)) {
    SColumnNode* pCol = (SColumnNode*)pParam;
    // Compare widths rather than checking hasRef: the virtual super-table widening
    // (widenVirtualScanColsImpl) does not set hasRef, and _select_value is a pure
    // passthrough whose result must follow its (possibly widened) parameter either way.
    if (pCol->node.resType.bytes > pFunc->node.resType.bytes) {
      pFunc->node.resType.bytes = pCol->node.resType.bytes;
    }
  }
  return DEAL_RES_CONTINUE;
}

static void widenSelectValueFuncWidths(SSelectStmt* pSelect) {
  nodesWalkSelectStmt(pSelect, SQL_CLAUSE_FROM, widenSelectValueFuncWidthImpl, NULL);
}

static int32_t syncVirtualTablePrimaryTsRef(SVirtualTableNode* pVirtualTable) {
  if (NULL == pVirtualTable || NULL == pVirtualTable->pMeta || NULL == pVirtualTable->pMeta->schema ||
      NULL == pVirtualTable->pMeta->colRef || pVirtualTable->pMeta->numOfColRefs <= 0 ||
      LIST_LENGTH(pVirtualTable->refTables) != 1) {
    return TSDB_CODE_SUCCESS;
  }

  SNode* pRefNode = nodesListGetNode(pVirtualTable->refTables, 0);
  if (NULL == pRefNode || QUERY_NODE_REAL_TABLE != nodeType(pRefNode)) {
    // external source refs are not real tables; their primary ts is provided by the external scan
    return TSDB_CODE_SUCCESS;
  }
  SRealTableNode* pRefTable = (SRealTableNode*)pRefNode;
  if (NULL == pRefTable->pMeta || NULL == pRefTable->pMeta->schema) {
    return TSDB_CODE_SUCCESS;
  }

  SColRef* pTsRef = &pVirtualTable->pMeta->colRef[0];
  pTsRef->hasRef = true;
  pTsRef->id = pVirtualTable->pMeta->schema[0].colId;
  tstrncpy(pTsRef->refDbName, pRefTable->table.dbName, sizeof(pTsRef->refDbName));
  tstrncpy(pTsRef->refTableName, pRefTable->table.tableName, sizeof(pTsRef->refTableName));
  tstrncpy(pTsRef->refColName, pRefTable->pMeta->schema[0].name, sizeof(pTsRef->refColName));
  return TSDB_CODE_SUCCESS;
}

static int32_t rewriteFlatVirtualChildScanCols(SScanLogicNode* pRefScan, SVirtualTableNode* pVirtualTable) {
  if (NULL == pRefScan || NULL == pVirtualTable || NULL == pVirtualTable->pMeta) {
    return TSDB_CODE_INVALID_PARA;
  }

  SNode* pNode = NULL;
  FOREACH(pNode, pRefScan->pScanCols) {
    if (QUERY_NODE_COLUMN != nodeType(pNode)) {
      continue;
    }

    SColumnNode*   pCol = (SColumnNode*)pNode;
    const SSchema* pVtbSchema = NULL;
    int32_t        vtbSchemaIndex = -1;
    char           refDbName[TSDB_DB_NAME_LEN] = {0};
    char           refTableName[TSDB_TABLE_NAME_LEN] = {0};
    char           refColName[TSDB_COL_NAME_LEN] = {0};

    tstrncpy(refDbName, pCol->dbName, sizeof(refDbName));
    tstrncpy(refTableName, pCol->tableName, sizeof(refTableName));
    tstrncpy(refColName, pCol->colName, sizeof(refColName));

    if (pCol->colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
      pVtbSchema = &pVirtualTable->pMeta->schema[0];
      vtbSchemaIndex = 0;
    } else {
      for (int32_t i = 0; i < pVirtualTable->pMeta->numOfColRefs; ++i) {
        SColRef* pColRef = &pVirtualTable->pMeta->colRef[i];
        if (!pColRef->hasRef) {
          continue;
        }
        if (0 != strcmp(pColRef->refDbName, pCol->dbName) || 0 != strcmp(pColRef->refTableName, pCol->tableName) ||
            0 != strcmp(pColRef->refColName, pCol->colName)) {
          continue;
        }

        vtbSchemaIndex =
            findSchemaIndex(pVirtualTable->pMeta->schema, pVirtualTable->pMeta->tableInfo.numOfColumns, pColRef->id);
        if (vtbSchemaIndex < 0) {
          return TSDB_CODE_NOT_FOUND;
        }
        pVtbSchema = &pVirtualTable->pMeta->schema[vtbSchemaIndex];
        break;
      }
    }

    if (NULL == pVtbSchema) {
      return TSDB_CODE_NOT_FOUND;
    }

    STypeMod typeMod = 0;
    if (pVirtualTable->pMeta->schemaExt && vtbSchemaIndex >= 0 &&
        vtbSchemaIndex < pVirtualTable->pMeta->tableInfo.numOfColumns) {
      typeMod = pVirtualTable->pMeta->schemaExt[vtbSchemaIndex].typeMod;
    }

    tstrncpy(pCol->tableAlias, pVirtualTable->table.tableAlias, sizeof(pCol->tableAlias));
    tstrncpy(pCol->dbName, pVirtualTable->table.dbName, sizeof(pCol->dbName));
    tstrncpy(pCol->tableName, pVirtualTable->table.tableName, sizeof(pCol->tableName));
    tstrncpy(pCol->colName, pVtbSchema->name, sizeof(pCol->colName));
    pCol->tableId = pVirtualTable->pMeta->uid;
    pCol->tableType = pVirtualTable->pMeta->tableType;
    pCol->isVirtualTable = true;
    int32_t origBytes = pCol->node.resType.bytes;
    schemaToRefDataType(pVtbSchema, typeMod, &pCol->node.resType);
    if (IS_VAR_DATA_TYPE(pCol->node.resType.type) && origBytes > pCol->node.resType.bytes) {
      pCol->node.resType.bytes = origBytes;
    }
    pCol->isPrimTs = (pCol->colId == PRIMARYKEY_TIMESTAMP_COL_ID);
    if (pCol->isPrimTs) {
      // Match the ts hasRef state set by syncVirtualTablePrimaryTsRef:
      // single-source vtables have ts hasRef=true, multi-source have hasRef=false
      SColRef* pTsColRef = (pVirtualTable->pMeta->colRef && pVirtualTable->pMeta->numOfColRefs > 0)
                               ? &pVirtualTable->pMeta->colRef[0]
                               : NULL;
      if (pTsColRef && pTsColRef->hasRef) {
        pCol->hasRef = true;
        pCol->hasDep = false;
        tstrncpy(pCol->refDbName, pTsColRef->refDbName, sizeof(pCol->refDbName));
        tstrncpy(pCol->refTableName, pTsColRef->refTableName, sizeof(pCol->refTableName));
        tstrncpy(pCol->refColName, pTsColRef->refColName, sizeof(pCol->refColName));
      } else {
        pCol->hasRef = false;
        pCol->hasDep = false;
        pCol->refDbName[0] = '\0';
        pCol->refTableName[0] = '\0';
        pCol->refColName[0] = '\0';
      }
    } else {
      pCol->hasRef = true;
      pCol->hasDep = false;
      tstrncpy(pCol->refDbName, refDbName, sizeof(pCol->refDbName));
      tstrncpy(pCol->refTableName, refTableName, sizeof(pCol->refTableName));
      tstrncpy(pCol->refColName, refColName, sizeof(pCol->refColName));
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t findSchemaIndex(const SSchema* pSchema, int32_t numOfColumns, col_id_t colId) {
  for (int32_t i = 0; i < numOfColumns; i++) {
    if (pSchema[i].colId == colId) {
      return i;
    }
  }
  return -1;
}

static int32_t eliminateDupScanCols(SNodeList* pScanCols) {
  int32_t   code = TSDB_CODE_SUCCESS;
  SNode*    pCols = NULL;
  SHashObj* colsMap = taosHashInit(LIST_LENGTH(pScanCols), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
  if (NULL == colsMap) {
    return terrno;
  }

  FOREACH(pCols, pScanCols) {
    SColumnNode* pCol = (SColumnNode*)pCols;
    if (!pCol->hasRef) {
      continue;
    }
    char         key[TSDB_COL_FNAME_EX_LEN] = {0};
    TSlice       keyBuf = {0};

    sliceInit(&keyBuf, key, sizeof(key));
    // Include colId to distinguish different vtable columns that reference the same ext column
    // (e.g., mem from s1 and mem2 from s2 both reference cpu_metrics.mem but with different tags)
    char colIdStr[16] = {0};
    snprintf(colIdStr, sizeof(colIdStr), "%d:", pCol->colId);
    PLAN_ERR_JRET(sliceAppend(&keyBuf, colIdStr, strlen(colIdStr)));
    if (pCol->refDbName[0] != '\0') {
      PLAN_ERR_JRET(sliceAppend(&keyBuf, pCol->refDbName, strlen(pCol->refDbName)));
      PLAN_ERR_JRET(sliceAppend(&keyBuf, ".", 1));
    }
    PLAN_ERR_JRET(sliceAppend(&keyBuf, pCol->refTableName, strlen(pCol->refTableName)));
    PLAN_ERR_JRET(sliceAppend(&keyBuf, ".", 1));
    PLAN_ERR_JRET(sliceAppend(&keyBuf, pCol->refColName, strlen(pCol->refColName)));

    if (NULL != taosHashGet(colsMap, key, strlen(key))) {
      ERASE_NODE(pScanCols);
    } else {
      PLAN_ERR_JRET(taosHashPut(colsMap, key, strlen(key), NULL, 0));
    }
  }

_return:
  taosHashCleanup(colsMap);
  return code;
}

static int32_t eliminateDupVirtualTagCols(SNodeList* pCols) {
  if (pCols == NULL || LIST_LENGTH(pCols) <= 1) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t   code = TSDB_CODE_SUCCESS;
  SHashObj* colsMap =
      taosHashInit(LIST_LENGTH(pCols), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
  if (colsMap == NULL) {
    return terrno;
  }

  SNode* pNode = NULL;
  FOREACH(pNode, pCols) {
    if (nodeType(pNode) != QUERY_NODE_COLUMN) {
      continue;
    }

    SColumnNode* pCol = (SColumnNode*)pNode;
    char         key[TSDB_COL_FNAME_EX_LEN] = {0};

    if (pCol->colId > 0) {
      snprintf(key, sizeof(key), "id:%d", pCol->colId);
    } else if (pCol->hasRef) {
      snprintf(key, sizeof(key), "ref:%s.%s.%s", pCol->refDbName, pCol->refTableName, pCol->refColName);
    } else if ('\0' != pCol->tableAlias[0]) {
      snprintf(key, sizeof(key), "alias:%s.%s", pCol->tableAlias, pCol->colName);
    } else {
      snprintf(key, sizeof(key), "name:%s", pCol->colName);
    }

    if (NULL != taosHashGet(colsMap, key, strlen(key))) {
      ERASE_NODE(pCols);
    } else {
      PLAN_ERR_JRET(taosHashPut(colsMap, key, strlen(key), NULL, 0));
    }
  }

_return:
  taosHashCleanup(colsMap);
  return code;
}

static int32_t eliminateDupTagRefSources(SNodeList* pSources) {
  if (pSources == NULL || LIST_LENGTH(pSources) <= 1) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t   code = TSDB_CODE_SUCCESS;
  SHashObj* sourceMap =
      taosHashInit(LIST_LENGTH(pSources), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
  if (sourceMap == NULL) {
    return terrno;
  }

  SNode* pNode = NULL;
  FOREACH(pNode, pSources) {
    if (nodeType(pNode) != QUERY_NODE_LOGIC_PLAN_TAG_REF_SOURCE) {
      continue;
    }

    STagRefSourceLogicNode* pSource = (STagRefSourceLogicNode*)pNode;
    STagRefColumn*          pRefCol =
        (STagRefColumn*)(pSource->pRefCols ? nodesListGetNode(pSource->pRefCols, 0) : NULL);
    char key[TSDB_COL_FNAME_EX_LEN] = {0};
    snprintf(key, sizeof(key), "%s.%s.%s",
             pSource->sourceTableName.dbname, pSource->sourceTableName.tname,
             pRefCol != NULL ? pRefCol->sourceColName : "");

    STagRefSourceLogicNode** ppExisting =
        (STagRefSourceLogicNode**)taosHashGet(sourceMap, key, strlen(key));
    if (NULL != ppExisting && *ppExisting != NULL) {
      // Merge pRefCols and pTargets from duplicate into the surviving source
      STagRefSourceLogicNode* pSurvivor = *ppExisting;
      SNode* pRefNode = NULL;
      FOREACH(pRefNode, pSource->pRefCols) {
        SNode* pClone = NULL;
        PLAN_ERR_JRET(nodesCloneNode(pRefNode, &pClone));
        PLAN_ERR_JRET(nodesListStrictAppend(pSurvivor->pRefCols, pClone));
      }
      // Also merge pTargets so Exchange nodes (after split) have all output columns
      SNode* pTargetNode = NULL;
      FOREACH(pTargetNode, pSource->node.pTargets) {
        SNode* pClone = NULL;
        PLAN_ERR_JRET(nodesCloneNode(pTargetNode, &pClone));
        PLAN_ERR_JRET(nodesListStrictAppend(pSurvivor->node.pTargets, pClone));
      }
      ERASE_NODE(pSources);
    } else {
      STagRefSourceLogicNode* pPtr = pSource;
      PLAN_ERR_JRET(taosHashPut(sourceMap, key, strlen(key), &pPtr, POINTER_BYTES));
    }
  }

_return:
  taosHashCleanup(sourceMap);
  return code;
}

static void setVtbTsRefInfo(SColumnNode* pCol, const SColumnNode* pRefTsCol) {
  pCol->hasRef = true;
  pCol->hasDep = false;
  tstrncpy(pCol->refDbName, pRefTsCol->dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pCol->refTableName, '\0' != pRefTsCol->tableAlias[0] ? pRefTsCol->tableAlias : pRefTsCol->tableName,
           TSDB_TABLE_NAME_LEN);
  tstrncpy(pCol->refColName, pRefTsCol->colName, TSDB_COL_NAME_LEN);
}

typedef struct SVtbSingleRefTsCxt {
  SVirtualTableNode* pVirtualTable;
  SColumnNode*       pRefTsCol;
} SVtbSingleRefTsCxt;

static bool isVtbPrimaryTsCol(SColumnNode* pCol, SVirtualTableNode* pVirtualTable) {
  return NULL != pCol && (pCol->isPrimTs || PRIMARYKEY_TIMESTAMP_COL_ID == pCol->colId) &&
         isSameVirtualTableCol(pVirtualTable, pCol);
}

static EDealRes setSelectVtbTsRefInfo(SNode* pNode, void* pContext) {
  if (NULL != pNode && QUERY_NODE_JOIN_TABLE == nodeType(pNode)) {
    SJoinTableNode* pJoin = (SJoinTableNode*)pNode;
    nodesWalkExpr(pJoin->addPrimCond, setSelectVtbTsRefInfo, pContext);
    nodesWalkExprs(pJoin->pWindowTime, setSelectVtbTsRefInfo, pContext);
  }
  if (NULL == pNode || QUERY_NODE_COLUMN != nodeType(pNode)) {
    return DEAL_RES_CONTINUE;
  }

  SVtbSingleRefTsCxt* pCxt = (SVtbSingleRefTsCxt*)pContext;
  SColumnNode*        pCol = (SColumnNode*)pNode;
  if (isVtbPrimaryTsCol(pCol, pCxt->pVirtualTable)) {
    setVtbTsRefInfo(pCol, pCxt->pRefTsCol);
  }

  return DEAL_RES_CONTINUE;
}

static int32_t replaceVtbTsWithSingleRefTs(SSelectStmt* pSelect, SVirtualTableNode* pVirtualTable,
                                           SVirtualScanLogicNode* pVtableScan, SHashObj* pRefTablesMap) {
  if (NULL == pSelect || NULL == pVirtualTable || NULL == pVtableScan || NULL == pRefTablesMap) {
    planError("%s failed, invalid parameter, select:%p, virtualTable:%p, virtualScan:%p, refTablesMap:%p", __func__,
              pSelect, pVirtualTable, pVtableScan, pRefTablesMap);
    return TSDB_CODE_INVALID_PARA;
  }

  if (NULL == pVtableScan->pScanCols || taosHashGetSize(pRefTablesMap) != 1) {
    return TSDB_CODE_SUCCESS;
  }

  void* pIter = taosHashIterate(pRefTablesMap, NULL);
  if (NULL == pIter) {
    planError("%s failed, single ref table map is empty, vtable:%s.%s", __func__, pVirtualTable->table.dbName,
              pVirtualTable->table.tableName);
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  SScanLogicNode* pRefScanNode = *(SScanLogicNode**)pIter;
  taosHashCancelIterate(pRefTablesMap, pIter);
  if (NULL == pRefScanNode || NULL == pRefScanNode->pScanCols) {
    planError("%s failed, invalid ref scan node, vtable:%s.%s, refScan:%p", __func__, pVirtualTable->table.dbName,
              pVirtualTable->table.tableName, pRefScanNode);
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  SNode* pRefTsNode = nodesListGetNode(pRefScanNode->pScanCols, 0);
  if (NULL == pRefTsNode || QUERY_NODE_COLUMN != nodeType(pRefTsNode)) {
    int32_t refTsNodeType = NULL == pRefTsNode ? -1 : nodeType(pRefTsNode);
    planError("%s failed, invalid ref primary ts node, vtable:%s.%s, refTsNode:%p, nodeType:%d", __func__,
              pVirtualTable->table.dbName, pVirtualTable->table.tableName, pRefTsNode, refTsNodeType);
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  SColumnNode* pRefTsCol = (SColumnNode*)pRefTsNode;
  if (PRIMARYKEY_TIMESTAMP_COL_ID != pRefTsCol->colId) {
    planError("%s failed, ref first scan col is not primary ts, vtable:%s.%s, ref:%s.%s.%s, colId:%d", __func__,
              pVirtualTable->table.dbName, pVirtualTable->table.tableName, pRefTsCol->dbName,
              pRefTsCol->tableAlias, pRefTsCol->colName, pRefTsCol->colId);
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  SNode* pNode = NULL;
  FOREACH(pNode, pVtableScan->pScanCols) {
    if (QUERY_NODE_COLUMN != nodeType(pNode)) {
      continue;
    }
    SColumnNode* pCol = (SColumnNode*)pNode;
    if (!isVtbPrimaryTsCol(pCol, pVirtualTable)) {
      continue;
    }

    setVtbTsRefInfo(pCol, pRefTsCol);
  }

  SVtbSingleRefTsCxt cxt = {.pVirtualTable = pVirtualTable, .pRefTsCol = pRefTsCol};
  nodesWalkSelectStmt(pSelect, SQL_CLAUSE_FROM, setSelectVtbTsRefInfo, &cxt);

  return TSDB_CODE_SUCCESS;
}

static int32_t cloneVgroups(SVgroupsInfo **pDst, SVgroupsInfo* pSrc) {
  if (pSrc == NULL) {
    *pDst = NULL;
    return TSDB_CODE_SUCCESS;
  }
  int32_t len = VGROUPS_INFO_SIZE(pSrc);
  *pDst = taosMemoryMalloc(len);
  if (NULL == *pDst) {
    return terrno;
  }
  memcpy(*pDst, pSrc, len);
  return TSDB_CODE_SUCCESS;
}

static int32_t appendCondTagPseudoCols(SNode* pCond, SNodeList** ppPseudoCols) {
  if (pCond == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  SNodeList* pCondCols = NULL;
  int32_t    code = nodesCollectColumnsFromNode(pCond, NULL, COLLECT_COL_TYPE_ALL, &pCondCols);
  if (TSDB_CODE_SUCCESS != code || pCondCols == NULL) {
    nodesDestroyList(pCondCols);
    return code;
  }

  SNode* pNode = NULL;
  FOREACH(pNode, pCondCols) {
    if (nodeType(pNode) != QUERY_NODE_COLUMN || ((SColumnNode*)pNode)->colType != COLUMN_TYPE_TAG) {
      continue;
    }

    SNode* pClone = NULL;
    code = nodesCloneNode(pNode, &pClone);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListMakeStrictAppend(ppPseudoCols, pClone);
    }
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
  }

  nodesDestroyList(pCondCols);
  return code;
}

// ====================================================================
// Tag Reference Filter Condition Extraction
// ====================================================================

/**
 * Context structure for checking if a tag column is used in WHERE clause or projection.
 * pTargetNode may be SColumnNode (QUERY_NODE_COLUMN) or STagRefColumn (QUERY_NODE_TAG_REF_COLUMN).
 */
typedef struct SCheckTagInFilterCtx {
  SNode* pTargetNode;
  bool   found;
} SCheckTagInFilterCtx;

/**
 * Walker function implementation for checking if a tag column is in WHERE clause or projection
 */
static EDealRes checkTagInFilterImpl(SNode* pNode, void* pContext) {
  SCheckTagInFilterCtx* pCtx = (SCheckTagInFilterCtx*)pContext;
  if (pCtx->found) {
    // Nothing left to learn; stop walking instead of visiting every node.
    return DEAL_RES_END;
  }

  if (QUERY_NODE_COLUMN == nodeType(pNode)) {
    SColumnNode* pWhereCol = (SColumnNode*)pNode;
    if (QUERY_NODE_COLUMN == nodeType(pCtx->pTargetNode)) {
      SColumnNode* pTarget = (SColumnNode*)pCtx->pTargetNode;
      if (pWhereCol->colId == pTarget->colId &&
          strcmp(pWhereCol->tableName, pTarget->tableName) == 0 &&
          strcmp(pWhereCol->dbName, pTarget->dbName) == 0) {
        pCtx->found = true;
      }
    } else if (QUERY_NODE_TAG_REF_COLUMN == nodeType(pCtx->pTargetNode)) {
      STagRefColumn* pRefCol = (STagRefColumn*)pCtx->pTargetNode;
      if (pWhereCol->colId == pRefCol->colId &&
          strcmp(pWhereCol->colName, pRefCol->colName) == 0) {
        pCtx->found = true;
      }
    }
  }

  return DEAL_RES_CONTINUE;
}

/**
 * Check if a tag column is used in WHERE clause
 */
static bool isTagUsedInFilter(SNode* pWhere, SColumnNode* pCol) {
  if (pWhere == NULL || pCol == NULL) {
    return false;
  }

  SCheckTagInFilterCtx ctx = {.pTargetNode = (SNode*)pCol, .found = false};
  nodesWalkExpr(pWhere, checkTagInFilterImpl, &ctx);
  return ctx.found;
}

static EDealRes checkTagInClause(SNode* pNode, void* pContext) {
  if (QUERY_NODE_JOIN_TABLE == nodeType(pNode)) {
    SJoinTableNode* pJoin = (SJoinTableNode*)pNode;
    // The ordinary expression walker visits ON but omits temporal keys.
    nodesWalkExpr(pJoin->addPrimCond, checkTagInFilterImpl, pContext);
    nodesWalkExprs(pJoin->pWindowTime, checkTagInFilterImpl, pContext);
  }
  return checkTagInFilterImpl(pNode, pContext);
}

static bool isTagUsedInAnyClause(SSelectStmt* pSelect, SColumnNode* pCol,
                                bool* pUsedInFilter, bool* pUsedInNonFilter) {
  bool usedInFilter =
      isTagUsedInFilter(pSelect != NULL ? pSelect->pWhere : NULL, pCol);
  bool usedInNonFilter = false;

  if (pSelect != NULL && pCol != NULL) {
    SCheckTagInFilterCtx ctx = {.pTargetNode = (SNode*)pCol, .found = false};
    nodesWalkExpr(pSelect->pFromTable, checkTagInClause, &ctx);
    nodesWalkSelectStmt(pSelect, SQL_CLAUSE_WHERE, checkTagInClause, &ctx);
    usedInNonFilter = ctx.found;
  }

  if (pUsedInFilter != NULL) {
    *pUsedInFilter = usedInFilter;
  }
  if (pUsedInNonFilter != NULL) {
    *pUsedInNonFilter = usedInNonFilter;
  }

  return usedInFilter || usedInNonFilter;
}

// A tag-ref whose source table is a virtual normal table or a normal table resolves to a
// table-level constant (owned literal, or another hop of tag-ref) -- no source-table scan
// node applies. Source meta comes from the translator-collected refTables list.
// SINGLE EVALUATION POINT: classifyTagColumns. Its verdict is cached in
// SVirtualScanLogicNode.pConstRefTags; post-classification consumers must query
// isClassifiedConstRefTag membership instead of re-calling this -- one rule in one
// place, and no repeated refTables rescans on the planning path.
static bool isConstRefSource(const SVirtualTableNode* pVirtualTable, const SColRef* pTagRef) {
  if (pTagRef == NULL || !pTagRef->hasRef) {
    return false;
  }
  SNode* pRefNode = NULL;
  bool     matched = false;
  FOREACH(pRefNode, pVirtualTable->refTables) {
    // A physical source stays an SRealTableNode after translateTable; a virtual source
    // (vntb/vchild) is recursively translated into an SVirtualTableNode -- both shapes
    // start with STableNode and expose pMeta, so handle them uniformly.
    ENodeType type = nodeType(pRefNode);
    if (type != QUERY_NODE_REAL_TABLE && type != QUERY_NODE_VIRTUAL_TABLE) {
      continue;
    }
    STableNode* pRefTableNode = (STableNode*)pRefNode;
    STableMeta* pRefMeta =
        (type == QUERY_NODE_REAL_TABLE) ? ((SRealTableNode*)pRefNode)->pMeta : ((SVirtualTableNode*)pRefNode)->pMeta;
    if (pRefMeta == NULL) {
      continue;
    }
    if (strcmp(pRefTableNode->tableName, pTagRef->refTableName) != 0) {
      continue;
    }
    if (pTagRef->refDbName[0] != '\0') {
      if (strcmp(pRefTableNode->dbName, pTagRef->refDbName) != 0) continue;
    } else {
      // an unqualified reference (`FROM tb.tag`) means the CURRENT database: a same-named
      // table from another db in refTables must not match (first-hit would misclassify)
      if (strcmp(pRefTableNode->dbName, pVirtualTable->table.dbName) != 0) continue;
    }
    // scan ALL same-name matches instead of returning on the first: duplicate
    // same-db/same-table entries (or same-name entries of different node shapes) would
    // otherwise make the classification depend on list order
    if (pRefMeta->tableType != TSDB_VIRTUAL_NORMAL_TABLE && pRefMeta->tableType != TSDB_NORMAL_TABLE) {
      return false;  // one physical-source match disqualifies const-ref resolution
    }
    matched = true;
  }
  // no match at all (or every match's meta unavailable) -> false: keep the existing
  // source-scan path (safe default)
  return matched;
}

// Whether colId was classified CONST_REF by classifyTagColumns -- membership in the
// already-computed pVtableScan->pConstRefTags. classifyTagColumns is the single point
// that evaluates isConstRefSource; every post-classification consumer queries this
// membership instead of re-deriving the rule (a rule change then touches one place).
static bool isClassifiedConstRefTag(const SVirtualScanLogicNode* pVtableScan, col_id_t colId) {
  if (pVtableScan == NULL || pVtableScan->pConstRefTags == NULL) {
    return false;
  }
  SNode* pMember = NULL;
  FOREACH(pMember, pVtableScan->pConstRefTags) {
    if (nodeType(pMember) == QUERY_NODE_COLUMN && ((SColumnNode*)pMember)->colId == colId) {
      return true;
    }
  }
  return false;
}

static bool isVirtualTagRefCol(SVirtualTableNode* pVirtualTable, SNode* pNode) {
  if (pVirtualTable == NULL || pVirtualTable->pMeta == NULL || pVirtualTable->pMeta->tagRef == NULL ||
      nodeType(pNode) != QUERY_NODE_COLUMN) {
    return false;
  }

  SColumnNode* pCol = (SColumnNode*)pNode;
  int32_t      tagRefIndex = findTagRefIndex(pVirtualTable->pMeta->tagRef, pVirtualTable, pCol->colId);
  if (tagRefIndex == -1) {
    tagRefIndex = findTagRefIndexByName(pVirtualTable->pMeta->tagRef, pVirtualTable, pCol->colName);
  }

  return tagRefIndex != -1 && pVirtualTable->pMeta->tagRef[tagRefIndex].hasRef;
}

static bool hasVirtualTagRefPseudoCol(SVirtualTableNode* pVirtualTable, SVirtualScanLogicNode* pVtableScan) {
  if (pVtableScan == NULL || pVtableScan->pScanPseudoCols == NULL) {
    return false;
  }

  SNode* pNode = NULL;
  FOREACH(pNode, pVtableScan->pScanPseudoCols) {
    if (isVirtualTagRefCol(pVirtualTable, pNode)) {
      return true;
    }
  }

  return false;
}

static int32_t keepOnlyLocalTagPseudoCols(SVirtualScanLogicNode* pVtableScan) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (pVtableScan->pScanPseudoCols == NULL) {
    return code;
  }

  SNodeList* pRemainPseudoCols = NULL;
  PLAN_ERR_RET(nodesMakeList(&pRemainPseudoCols));

  SNode* pNode = NULL;
  FOREACH(pNode, pVtableScan->pScanPseudoCols) {
    // Only tags provided by a separate reference scan leave the pseudo-column list.
    if (nodeType(pNode) != QUERY_NODE_COLUMN ||
        !timeAlignScanColExists(pVtableScan->pRefTagCols, ((SColumnNode*)pNode)->colId)) {
      SNode* pClone = NULL;
      code = nodesCloneNode(pNode, &pClone);
      if (code != TSDB_CODE_SUCCESS) {
        nodesDestroyList(pRemainPseudoCols);
        return code;
      }
      code = nodesListMakeStrictAppend(&pRemainPseudoCols, pClone);
      if (code != TSDB_CODE_SUCCESS) {
        nodesDestroyList(pRemainPseudoCols);
        return code;
      }
    }
  }

  nodesDestroyList(pVtableScan->pScanPseudoCols);
  if (LIST_LENGTH(pRemainPseudoCols) == 0) {
    nodesDestroyList(pRemainPseudoCols);
    pVtableScan->pScanPseudoCols = NULL;
  } else {
    pVtableScan->pScanPseudoCols = pRemainPseudoCols;
  }

  return code;
}

/**
 * Forward declaration
 */
static bool isNodeContainRefColumn(SNode* pNode, SNodeList* pRefCols);

/**
 * Context for extracting filter conditions related to reference columns
 */
typedef struct SExtractFilterCondCtx {
  SNodeList*  pRefCols;        // List of reference columns (tagRef or colRef)
  SNodeList*  pMatchedConds;   // Conditions that match reference columns
  bool        hasNonRefCol;    // Whether condition has non-reference columns
  int32_t     errCode;         // Error code from walker
} SExtractFilterCondCtx;

static bool isNodeContainForeignRefColumn(SNode* pNode, SNodeList* pRefCols);

/**
 * Walker function to extract filter conditions for reference columns
 */
static EDealRes extractFilterCondImpl(SNode* pNode, void* pContext) {
  SExtractFilterCondCtx* pCtx = (SExtractFilterCondCtx*)pContext;

  ENodeType nType = nodeType(pNode);

  // Handle logic conditions (AND/OR)
  if (QUERY_NODE_LOGIC_CONDITION == nType) {
    SLogicConditionNode* pLogicCond = (SLogicConditionNode*)pNode;

    if (LOGIC_COND_TYPE_AND == pLogicCond->condType) {
      nodesWalkExprs(pLogicCond->pParameterList, extractFilterCondImpl, pContext);
    } else if (LOGIC_COND_TYPE_OR == pLogicCond->condType) {
      bool hasRefColInOr = false;
      bool hasForeignInOr = false;
      SNode* pChild = NULL;
      FOREACH(pChild, pLogicCond->pParameterList) {
        if (isNodeContainRefColumn(pChild, pCtx->pRefCols)) {
          hasRefColInOr = true;
        }
        if (isNodeContainForeignRefColumn(pChild, pCtx->pRefCols)) {
          hasForeignInOr = true;
        }
      }
      if (hasRefColInOr && !hasForeignInOr) {
        SNode* pClone = NULL;
        if (TSDB_CODE_SUCCESS != nodesCloneNode(pNode, &pClone)) {
          pCtx->errCode = terrno;
          return DEAL_RES_ERROR;
        }
        if (nodesListAppend(pCtx->pMatchedConds, pClone) != TSDB_CODE_SUCCESS) {
          nodesDestroyNode(pClone);
          pCtx->errCode = terrno;
          return DEAL_RES_ERROR;
        }
      }
    }
    return DEAL_RES_IGNORE_CHILD;
  }

  // Handle operator nodes
  if (QUERY_NODE_OPERATOR == nType) {
    if (isNodeContainRefColumn(pNode, pCtx->pRefCols) &&
        !isNodeContainForeignRefColumn(pNode, pCtx->pRefCols)) {
      SNode* pClone = NULL;
      if (TSDB_CODE_SUCCESS != nodesCloneNode(pNode, &pClone)) {
        pCtx->errCode = terrno;
        return DEAL_RES_ERROR;
      }
      if (nodesListAppend(pCtx->pMatchedConds, pClone) != TSDB_CODE_SUCCESS) {
        nodesDestroyNode(pClone);
        pCtx->errCode = terrno;
        return DEAL_RES_ERROR;
      }
    }
  }

  return DEAL_RES_CONTINUE;
}

/**
 * Check if a node contains any of the reference columns
 */
static bool isNodeContainRefColumn(SNode* pNode, SNodeList* pRefCols) {
  if (NULL == pRefCols || LIST_LENGTH(pRefCols) == 0) {
    return false;
  }

  SNode* pRefCol = NULL;
  FOREACH(pRefCol, pRefCols) {
    SCheckTagInFilterCtx ctx = {.pTargetNode = pRefCol, .found = false};
    nodesWalkExpr(pNode, checkTagInFilterImpl, &ctx);
    if (ctx.found) {
      return true;
    }
  }
  return false;
}

typedef struct SCheckForeignTagCtx {
  SNodeList* pRefCols;   // columns belonging to this TagRefSource
  bool       foundForeign;
} SCheckForeignTagCtx;

static EDealRes checkForeignTagImpl(SNode* pNode, void* pContext) {
  SCheckForeignTagCtx* pCtx = (SCheckForeignTagCtx*)pContext;
  if (pCtx->foundForeign) {
    return DEAL_RES_CONTINUE;
  }
  if (QUERY_NODE_COLUMN != nodeType(pNode)) {
    return DEAL_RES_CONTINUE;
  }
  SColumnNode* pCol = (SColumnNode*)pNode;
  if (pCol->colType != COLUMN_TYPE_TAG || !pCol->hasRef) {
    return DEAL_RES_CONTINUE;
  }
  // Check whether this tag-ref column matches any column in pRefCols
  bool matched = false;
  SNode* pRefNode = NULL;
  FOREACH(pRefNode, pCtx->pRefCols) {
    if (QUERY_NODE_COLUMN == nodeType(pRefNode)) {
      SColumnNode* pRef = (SColumnNode*)pRefNode;
      if (pCol->colId == pRef->colId &&
          strcmp(pCol->tableName, pRef->tableName) == 0 &&
          strcmp(pCol->dbName, pRef->dbName) == 0) {
        matched = true;
        break;
      }
    } else if (QUERY_NODE_TAG_REF_COLUMN == nodeType(pRefNode)) {
      STagRefColumn* pRef = (STagRefColumn*)pRefNode;
      if (pCol->colId == pRef->colId &&
          strcmp(pCol->colName, pRef->colName) == 0) {
        matched = true;
        break;
      }
    }
  }
  if (!matched) {
    pCtx->foundForeign = true;
  }
  return DEAL_RES_CONTINUE;
}

/**
 * Check if a node contains tag-ref columns that do NOT belong to pRefCols.
 * Used to prevent pushing cross-TagRefSource conditions (e.g. r1 != r2)
 * down to an individual TagRefSource node.
 */
static bool isNodeContainForeignRefColumn(SNode* pNode, SNodeList* pRefCols) {
  SCheckForeignTagCtx ctx = {.pRefCols = pRefCols, .foundForeign = false};
  nodesWalkExpr(pNode, checkForeignTagImpl, &ctx);
  return ctx.foundForeign;
}

/**
 * Build combined filter condition from a list of conditions
 */
static int32_t buildCombinedFilterCondition(SNodeList* pCondList, SNode** ppCombined) {
  if (NULL == pCondList || LIST_LENGTH(pCondList) == 0) {
    *ppCombined = NULL;
    return TSDB_CODE_SUCCESS;
  }

  if (LIST_LENGTH(pCondList) == 1) {
    return nodesCloneNode(nodesListGetNode(pCondList, 0), ppCombined);
  }

  SLogicConditionNode* pLogicCond = NULL;
  PLAN_ERR_RET(nodesMakeNode(QUERY_NODE_LOGIC_CONDITION, (SNode**)&pLogicCond));
  pLogicCond->condType = LOGIC_COND_TYPE_AND;
  PLAN_ERR_RET(nodesCloneList(pCondList, &pLogicCond->pParameterList));

  *ppCombined = (SNode*)pLogicCond;
  return TSDB_CODE_SUCCESS;
}

/**
 * Extract filter condition for a single tag reference
 * This function extracts filter conditions from WHERE clause that involve
 * a specific tag reference. The extracted conditions are set on the RefSource
 * node so that it can filter the source table before returning results.
 */
static int32_t extractFilterConditionForSingleRef(SNode* pWhere, SColumnNode* pCol, SNode** ppFilterCond) {
  if (NULL == pWhere || NULL == pCol) {
    *ppFilterCond = NULL;
    return TSDB_CODE_SUCCESS;
  }

  SNodeList* pMatchedConds = NULL;
  PLAN_ERR_RET(nodesMakeList(&pMatchedConds));

  SExtractFilterCondCtx ctx = {.pRefCols = NULL, .pMatchedConds = pMatchedConds, .hasNonRefCol = false, .errCode = 0};

  SNodeList* pSingleColList = NULL;
  PLAN_ERR_RET(nodesMakeList(&pSingleColList));
  PLAN_ERR_RET(nodesListStrictAppend(pSingleColList, (SNode*)pCol));
  ctx.pRefCols = pSingleColList;

  nodesWalkExpr(pWhere, extractFilterCondImpl, &ctx);
  if (ctx.errCode != TSDB_CODE_SUCCESS) {
    nodesDestroyList(ctx.pMatchedConds);
    nodesClearList(pSingleColList);
    return ctx.errCode;
  }

  int32_t code = buildCombinedFilterCondition(ctx.pMatchedConds, ppFilterCond);

  nodesDestroyList(ctx.pMatchedConds);
  nodesClearList(pSingleColList);
  PLAN_ERR_RET(code);

  if (*ppFilterCond != NULL) {
    planDebug("Extracted filter condition for tagRef %s.%s.%s",
              pCol->dbName, pCol->tableName, pCol->colName);
  }

  return TSDB_CODE_SUCCESS;
}

/**
 * Extract filter conditions for reference columns from WHERE clause
 */
static int32_t extractFilterConditionForRefs(SNode* pWhere, SNodeList* pRefCols, SNode** ppFilterCond) {
  if (NULL == pWhere || NULL == pRefCols || LIST_LENGTH(pRefCols) == 0) {
    *ppFilterCond = NULL;
    return TSDB_CODE_SUCCESS;
  }

  SExtractFilterCondCtx ctx = {0};
  PLAN_ERR_RET(nodesMakeList(&ctx.pMatchedConds));
  ctx.pRefCols = pRefCols;

  nodesWalkExpr(pWhere, extractFilterCondImpl, &ctx);
  if (ctx.errCode != TSDB_CODE_SUCCESS) {
    nodesDestroyList(ctx.pMatchedConds);
    return ctx.errCode;
  }

  int32_t code = buildCombinedFilterCondition(ctx.pMatchedConds, ppFilterCond);

  nodesDestroyList(ctx.pMatchedConds);
  PLAN_ERR_RET(code);

  planDebug("Extracted filter condition for %d reference columns", LIST_LENGTH(pRefCols));

  return TSDB_CODE_SUCCESS;
}

// ====================================================================
// Tag Classification System
// ====================================================================

/**
 * Tag classification result structure
 */
typedef struct STagClassifyResult {
  SNodeList* pLocalTags;     // Local tags (no reference) - use TagScan
  SNodeList* pRefTagCols;    // Referenced tag columns - need source table scan
  SNodeList* pConstRefTags;  // Tag columns referencing a vntb/ntb source tag - table-level
                             // constants resolved by the scan itself, no source scan node
  SHashObj*  pRefSourceMap;  // Reference source map (grouped by source table)
} STagClassifyResult;

/**
 * Initialize tag classification result
 */
static int32_t initTagClassifyResult(STagClassifyResult* pResult) {
  memset(pResult, 0, sizeof(STagClassifyResult));
  PLAN_ERR_RET(nodesMakeList(&pResult->pLocalTags));
  PLAN_ERR_RET(nodesMakeList(&pResult->pRefTagCols));
  PLAN_ERR_RET(nodesMakeList(&pResult->pConstRefTags));
  pResult->pRefSourceMap = taosHashInit(16, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                                         true, HASH_NO_LOCK);
  if (NULL == pResult->pRefSourceMap) {
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

/**
 * Free tag classification result
 */
static void freeTagClassifyResult(STagClassifyResult* pResult) {
  if (NULL == pResult) {
    return;
  }
  if (pResult->pRefSourceMap) {
    void* pIter = NULL;
    while ((pIter = taosHashIterate(pResult->pRefSourceMap, pIter)) != NULL) {
      SNodeList** ppRefCols = (SNodeList**)pIter;
      if (ppRefCols != NULL && *ppRefCols != NULL) {
        nodesDestroyList(*ppRefCols);
      }
    }
  }
  nodesClearList(pResult->pLocalTags);
  nodesDestroyList(pResult->pRefTagCols);
  nodesDestroyList(pResult->pConstRefTags);
  if (pResult->pRefSourceMap) {
    taosHashCleanup(pResult->pRefSourceMap);
  }
  memset(pResult, 0, sizeof(STagClassifyResult));
}

// A deferred tag is filled in the virtual table's slot. Consumers must use that same slot key.
static EDealRes useDeferredTagSlot(SNode* node, void* context) {
  if (nodeType(node) != QUERY_NODE_COLUMN) return DEAL_RES_CONTINUE;
  SColumnNode*       col = (SColumnNode*)node;
  const SColumnNode* tag = context;
  if (col->colType == COLUMN_TYPE_TAG && !col->isAlignOut && col->colId == tag->colId && col->tableId == tag->tableId &&
      strcmp(col->tableAlias, tag->tableAlias) == 0) {
    col->hasRef = false;
  }
  return DEAL_RES_CONTINUE;
}

/**
 * Classify tag columns into local tags and referenced tags
 */
static int32_t classifyTagColumns(SVirtualTableNode* pVirtualTable, SVirtualScanLogicNode* pVtableScan,
                                  STagClassifyResult* pResult, SSelectStmt* pSelect, SHashObj* alignRefTables) {
  if (!pVtableScan->pScanPseudoCols) {
    return TSDB_CODE_SUCCESS;
  }

  SNode* pNode = NULL;
  FOREACH(pNode, pVtableScan->pScanPseudoCols) {
    if (nodeType(pNode) != QUERY_NODE_COLUMN) {
      PLAN_ERR_RET(nodesListStrictAppend(pResult->pLocalTags, pNode));
      continue;
    }

    SColumnNode* pCol = (SColumnNode*)pNode;

    int32_t tagRefIndex = findTagRefIndex(pVirtualTable->pMeta->tagRef, pVirtualTable, pCol->colId);
    if (tagRefIndex == -1) {
      tagRefIndex = findTagRefIndexByName(pVirtualTable->pMeta->tagRef, pVirtualTable, pCol->colName);
    }

    if (tagRefIndex >= 0 && pVirtualTable->pMeta->tagRef[tagRefIndex].hasRef) {
      SColRef* pTagRef = &pVirtualTable->pMeta->tagRef[tagRefIndex];

      // vntb/ntb source: the tag is a table-level constant -- resolved by the scan operator
      // itself, stays in scan pseudo cols; no TagRefSource node, no ref-source map entry
      if (isConstRefSource(pVirtualTable, pTagRef)) {
        SNode* pConstClone = NULL;
        PLAN_ERR_RET(nodesCloneNode(pNode, &pConstClone));
        // strict append takes ownership on success and destroys the node itself on
        // failure (nodesUtilFuncs.c) -- no explicit destroy here, that would double free
        PLAN_ERR_RET(nodesListStrictAppend(pResult->pConstRefTags, pConstClone));
        planDebug("Classified tag %s as CONST_REF (from %s.%s.%s)", pCol->colName, pTagRef->refDbName,
                  pTagRef->refTableName, pTagRef->refColName);
        continue;
      }

      char refKey[TSDB_TABLE_FNAME_LEN] = {0};
      buildRefTableKey(refKey, sizeof(refKey), pTagRef->refDbName, pTagRef->refTableName);
      if (refKey[0] == '\0') {
        planError("Invalid ref table key for db=%s table=%s",
                  pTagRef->refDbName, pTagRef->refTableName);
        PLAN_ERR_RET(TSDB_CODE_INVALID_PARA);
      }

      if (alignRefTables && !taosHashGet(alignRefTables, refKey, strlen(refKey))) {
        // DynQueryCtrl reads the child's current binding on open. Keep a tag slot even when its
        // source cannot be planned, so the runtime lookup can report it or use a repaired binding.
        pCol->hasRef = false;
        nodesWalkSelectStmt(pSelect, SQL_CLAUSE_FROM, useDeferredTagSlot, pCol);
        PLAN_ERR_RET(nodesListStrictAppend(pResult->pLocalTags, pNode));
        continue;
      }

      SNodeList** ppRefCols = taosHashGet(pResult->pRefSourceMap, refKey, strlen(refKey));
      if (ppRefCols == NULL) {
        SNodeList* pNewList = NULL;
        PLAN_ERR_RET(nodesMakeList(&pNewList));
        // Store the list pointer itself, not its address
        if (taosHashPut(pResult->pRefSourceMap, refKey, strlen(refKey),
                        &pNewList, sizeof(pNewList)) != 0) {
          nodesDestroyList(pNewList);
          PLAN_ERR_RET(terrno);
        }
        // Get the pointer from hash table to ensure we have the correct address
        ppRefCols = taosHashGet(pResult->pRefSourceMap, refKey, strlen(refKey));
      }

      SNode* pClone = NULL;
      PLAN_ERR_RET(nodesCloneNode(pNode, &pClone));
      PLAN_ERR_RET(nodesListStrictAppend(pResult->pRefTagCols, pClone));

      // Clone again for the per-source list to avoid double free
      SNode* pClone2 = NULL;
      PLAN_ERR_RET(nodesCloneNode(pNode, &pClone2));
      PLAN_ERR_RET(nodesListStrictAppend(*ppRefCols, pClone2));

      planDebug("Classified tag %s as REF (from %s.%s.%s)",
                pCol->colName, pTagRef->refDbName, pTagRef->refTableName, pTagRef->refColName);
    } else {
      PLAN_ERR_RET(nodesListStrictAppend(pResult->pLocalTags, pNode));
      planDebug("Classified tag %s as LOCAL", pCol->colName);
    }
  }

  return TSDB_CODE_SUCCESS;
}

// ====================================================================
// RefSource Node Creation and Filter Condition Setting
// ====================================================================

/**
 * Build virtual scan tree with RefSource nodes as children of pVtableScan
 *
 * This function moves TagRefSource nodes from pTagRefSources list to pVtableScan->pChildren.
 * The caller should have already processed pTagRefSources for building pTagRefCols and
 * pTagFilterCond before calling this function.
 *
 * IMPORTANT: This function clears pTagRefSources list after moving nodes to avoid
 * double-free issues. The nodes are now owned by pVtableScan->pChildren.
 *
 * Structure after this function:
 *   pVtableScan->pChildren
 *     +--- TagRefSource nodes (moved from pTagRefSources)
 *     +--- pTagScan (if exists)
 *     --- pRealTableScan (to be added later)
 */
static int32_t buildVirtualScanTree(SLogicPlanContext* pCxt, SSelectStmt* pSelect,
                                    SVirtualScanLogicNode* pVtableScan, SLogicNode* pRealTableScan) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (pVtableScan->pTagRefSources == NULL || LIST_LENGTH(pVtableScan->pTagRefSources) == 0) {
    return TSDB_CODE_SUCCESS;
  }

  planDebug("Building virtual scan tree with %d TagRefSource as children of pVtableScan",
            LIST_LENGTH(pVtableScan->pTagRefSources));

  SNode* pNode = NULL;
  FOREACH(pNode, pVtableScan->pTagRefSources) {
    STagRefSourceLogicNode* pRefSource = (STagRefSourceLogicNode*)pNode;

    // Set TagRefSource as child of pVtableScan (not pRealTableScan)
    // This allows virtualTableSplit to process TagRefSource into independent subplans
    pRefSource->node.pParent = (SLogicNode*)pVtableScan;
    PLAN_ERR_JRET(nodesListAppend(pVtableScan->node.pChildren, (SNode*)pRefSource));

    planDebug("Added TagRefSource as child of pVtableScan: %s.%s (filter=%d, proj=%d)",
              pRefSource->sourceTableName.dbname, pRefSource->sourceTableName.tname,
              pRefSource->isUsedInFilter, pRefSource->isUsedInProjection);
  }

  nodesClearList(pVtableScan->pTagRefSources);
  pVtableScan->pTagRefSources = NULL;

  return TSDB_CODE_SUCCESS;
_return:
  // Some nodes may have been appended to pChildren already.
  // Clear source list to prevent double-free; un-transferred nodes leak on OOM.
  nodesClearList(pVtableScan->pTagRefSources);
  pVtableScan->pTagRefSources = NULL;
  return code;
}

static int32_t createTagScanLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SVirtualScanLogicNode* pVirtualScan,
                                      SLogicNode** pLogicNode) {
  SScanLogicNode* pScan = NULL;
  int32_t         code = TSDB_CODE_SUCCESS;

  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SCAN, (SNode**)&pScan));

  PLAN_ERR_JRET(cloneVgroups(&pScan->pVgroupList, pVirtualScan->pVgroupList));
  pScan->tableId = pVirtualScan->tableId;
  pScan->stableId = pVirtualScan->stableId;
  pScan->tableType = pVirtualScan->tableType;
  pScan->scanSeq[0] = 1;
  pScan->scanSeq[1] = 0;
  TAOS_SET_OBJ_ALIGNED(&pScan->scanRange, TSWINDOW_INITIALIZER);
  pScan->tableName.type = TSDB_TABLE_NAME_T;
  pScan->tableName.acctId = pCxt->pPlanCxt->acctId;
  tstrncpy(pScan->tableName.dbname, pVirtualScan->tableName.dbname, TSDB_DB_NAME_LEN);
  tstrncpy(pScan->tableName.tname, pVirtualScan->tableName.tname, TSDB_TABLE_NAME_LEN);
  pScan->showRewrite = pCxt->pPlanCxt->showRewrite;
  pScan->xnodeDsnOutputMode = pCxt->pPlanCxt->xnodeDsnOutputMode;
  pScan->dataRequired = FUNC_DATA_REQUIRED_DATA_LOAD;
  pScan->node.groupAction = GROUP_ACTION_NONE;
  pScan->node.resultDataOrder = DATA_ORDER_LEVEL_GLOBAL;

  PLAN_ERR_JRET(nodesCloneList(pVirtualScan->pScanPseudoCols, &pScan->pScanPseudoCols));

  pScan->scanType = SCAN_TYPE_TAG;

  PLAN_ERR_JRET(createColumnByRewriteExprs(pScan->pScanPseudoCols, &pScan->node.pTargets));

  pScan->onlyMetaCtbIdx = false;
  // pCxt->hasScan = true;
  pCxt->pPlanCxt->hasScan = true;
  *pLogicNode = (SLogicNode*)pScan;
  return code;
_return:
  planError("%s failed, code:%d", __func__, code);
  nodesDestroyNode((SNode*)pScan);
  return code;
}

// ====================================================================
// TagRef Source Node Creation
// ====================================================================

/**
 * Create TagRef source logic node for tag reference
 *
 * This function creates a STagRefSourceLogicNode for a specific tag reference.
 * The TagRefSource node will scan the source table to get referenced tag values.
 * Filter conditions from WHERE clause are extracted and set on the node.
 *
 * @param pCxt Logic plan context
 * @param pSelect Select statement (for accessing WHERE clause)
 * @param pVirtualTable Virtual table node
 * @param pTagRef Tag reference info
 * @param pRefTable Source table node
 * @param ppTagRefSource Output STagRefSourceLogicNode
 */
static int32_t createTagRefSourceLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect,
                                           SVirtualTableNode* pVirtualTable,
                                           SColRef* pTagRef, SRealTableNode* pRefTable,
                                           STagRefSourceLogicNode** ppTagRefSource) {
  int32_t code = TSDB_CODE_SUCCESS;
  const char* pTagName = pTagRef->colName;

  if (pVirtualTable != NULL && pVirtualTable->pMeta != NULL) {
    int32_t totalCols = pVirtualTable->pMeta->tableInfo.numOfColumns + pVirtualTable->pMeta->tableInfo.numOfTags;
    int32_t schemaIndex = findSchemaIndex(pVirtualTable->pMeta->schema, totalCols, pTagRef->id);
    if (schemaIndex >= 0) {
      pTagName = pVirtualTable->pMeta->schema[schemaIndex].name;
    }
  }
  if (pTagName == NULL || pTagName[0] == '\0') {
    pTagName = pTagRef->refColName;
  }

  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_TAG_REF_SOURCE, (SNode**)ppTagRefSource));
  STagRefSourceLogicNode* pTagRefSource = *ppTagRefSource;

  // Set source table name
  pTagRefSource->sourceTableName.type = TSDB_TABLE_NAME_T;
  pTagRefSource->sourceTableName.acctId = pCxt->pPlanCxt->acctId;
  tstrncpy(pTagRefSource->sourceTableName.dbname, pTagRef->refDbName, TSDB_DB_NAME_LEN);
  tstrncpy(pTagRefSource->sourceTableName.tname, pTagRef->refTableName, TSDB_TABLE_NAME_LEN);

  // Set source super table UID
  pTagRefSource->sourceSuid = pRefTable->pMeta->suid;
  pTagRefSource->sourceId = 0; // Will be set during scheduling

  // Clone vgroup list from the source table
  if (pRefTable->pVgroupList) {
    PLAN_ERR_JRET(cloneVgroups(&pTagRefSource->pVgroupList, pRefTable->pVgroupList));
  }

  // Create tag reference column entry
  STagRefColumn* pTagRefCol = NULL;
  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_TAG_REF_COLUMN, (SNode**)&pTagRefCol));

  // Find the schema info for this tag in the source table
  col_id_t sourceColId = 0;
  int32_t sourceColIdx = 0;
  PLAN_ERR_JRET(findRefColId((SNode*)pRefTable, pTagRef->refColName, &sourceColId, &sourceColIdx));

  const SSchema* pSourceSchema = &pRefTable->pMeta->schema[sourceColIdx];
  bool isTag = (sourceColIdx >= pRefTable->pMeta->tableInfo.numOfColumns);

  pTagRefCol->colId = pTagRef->id;
  pTagRefCol->sourceColId = sourceColId;
  tstrncpy(pTagRefCol->colName, pTagName, TSDB_COL_NAME_LEN);
  tstrncpy(pTagRefCol->sourceColName, pTagRef->refColName, TSDB_COL_NAME_LEN);
  pTagRefCol->bytes = pSourceSchema->bytes;
  pTagRefCol->dataType = pSourceSchema->type;

  PLAN_ERR_JRET(nodesMakeList(&pTagRefSource->pRefCols));
  PLAN_ERR_JRET(nodesListStrictAppend(pTagRefSource->pRefCols, (SNode*)pTagRefCol));
  pTagRefCol = NULL; // Ownership transferred

  // Set usage flags - will be determined by caller during classification
  pTagRefSource->isUsedInFilter = false;
  pTagRefSource->isUsedInProjection = false;

  // === Set pTargets for TagRefSource node ===
  // Create output target columns for this TagRefSource scan node
  // These are the columns that this node outputs (the referenced tag columns from source table)
  SNodeList* pTargetCols = NULL;
  PLAN_ERR_JRET(nodesMakeList(&pTargetCols));

  // Create a column node for the target (output column)
  // The target represents the tag value that will be fetched from the source table
  SColumnNode* pTargetCol = NULL;
  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pTargetCol));
  pTargetCol->node.resType.type = pSourceSchema->type;
  pTargetCol->node.resType.bytes = pSourceSchema->bytes;
  pTargetCol->colId = pTagRef->id;
  tstrncpy(pTargetCol->colName, pTagName, TSDB_COL_NAME_LEN);
  // Use virtual table info for the target column (as seen by the query)
  tstrncpy(pTargetCol->dbName, pVirtualTable != NULL ? pVirtualTable->table.dbName : "", TSDB_DB_NAME_LEN);
  if (pVirtualTable != NULL) {
    tstrncpy(pTargetCol->tableAlias,
             pVirtualTable->table.tableAlias[0] != '\0' ? pVirtualTable->table.tableAlias : pVirtualTable->table.tableName,
             TSDB_TABLE_NAME_LEN);
    tstrncpy(pTargetCol->tableName,
             pVirtualTable->table.tableAlias[0] != '\0' ? pVirtualTable->table.tableAlias : pVirtualTable->table.tableName,
             TSDB_TABLE_NAME_LEN);
  }
  pTargetCol->colType = COLUMN_TYPE_TAG;
  pTargetCol->hasRef = true;
  tstrncpy(pTargetCol->refDbName, pTagRef->refDbName, TSDB_DB_NAME_LEN);
  tstrncpy(pTargetCol->refTableName, pTagRef->refTableName, TSDB_TABLE_NAME_LEN);
  tstrncpy(pTargetCol->refColName, pTagRef->refColName, TSDB_COL_NAME_LEN);

  PLAN_ERR_JRET(nodesListStrictAppend(pTargetCols, (SNode*)pTargetCol));
  pTargetCol = NULL; // Ownership transferred

  // Set pTargets for the TagRefSource node - this is required for exchange node creation
  PLAN_ERR_JRET(createColumnByRewriteExprs(pTargetCols, &pTagRefSource->node.pTargets));
  nodesDestroyList(pTargetCols); // Safe to destroy now as targets are cloned

  planDebug("Set pTargets for TagRefSource: tag %s from %s.%s",
            pTagName, pTagRef->refDbName, pTagRef->refTableName);

  // === Set filter conditions for this TagRef Source node ===
  // Extract filter conditions from WHERE clause that involve this tag reference
  if (pSelect != NULL && pSelect->pWhere != NULL && pVirtualTable != NULL) {
    // Create a temporary column node for this tagRef to match conditions in WHERE clause
    SColumnNode* pTagColNode = NULL;
    PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pTagColNode));
    pTagColNode->node.resType.type = pSourceSchema->type;
    pTagColNode->colId = pTagRef->id;
    tstrncpy(pTagColNode->colName, pTagName, TSDB_COL_NAME_LEN);
    // Use virtual table info to match WHERE clause references
    tstrncpy(pTagColNode->dbName, pVirtualTable->table.dbName, TSDB_DB_NAME_LEN);
    tstrncpy(pTagColNode->tableName, pVirtualTable->table.tableAlias[0] != '\0' ?
             pVirtualTable->table.tableAlias : pVirtualTable->table.tableName, TSDB_TABLE_NAME_LEN);
    pTagColNode->colType = COLUMN_TYPE_TAG;
    pTagColNode->hasRef = true;
    tstrncpy(pTagColNode->refDbName, pTagRef->refDbName, TSDB_DB_NAME_LEN);
    tstrncpy(pTagColNode->refTableName, pTagRef->refTableName, TSDB_TABLE_NAME_LEN);
    tstrncpy(pTagColNode->refColName, pTagRef->refColName, TSDB_COL_NAME_LEN);

    // Extract filter conditions for this specific tag reference
    PLAN_ERR_JRET(extractFilterConditionForSingleRef(pSelect->pWhere, pTagColNode,
                                                     &pTagRefSource->node.pConditions));

    nodesDestroyNode((SNode*)pTagColNode);

    if (pTagRefSource->node.pConditions != NULL) {
      planDebug("Set filter condition on TagRefSource node for tag %s from %s.%s",
                pTagName, pTagRef->refDbName, pTagRef->refTableName);
    }
  }

  planDebug("Created TagRefSourceLogicNode for tag %s from %s.%s",
            pTagName, pTagRef->refDbName, pTagRef->refTableName);

_return:
  nodesDestroyNode((SNode*)pTagRefCol);
  nodesDestroyNode((SNode*)pTargetCol);
  if (code != TSDB_CODE_SUCCESS) {
    nodesDestroyNode((SNode*)*ppTagRefSource);
    *ppTagRefSource = NULL;
  }
  return code;
}

static int32_t compareScanColsByColId(SNode* pNode1, SNode* pNode2) {
  if (QUERY_NODE_COLUMN != nodeType(pNode1) || QUERY_NODE_COLUMN != nodeType(pNode2)) return 0;
  col_id_t a = ((SColumnNode*)pNode1)->colId;
  col_id_t b = ((SColumnNode*)pNode2)->colId;
  return (a > b) - (a < b);
}

static bool virtualTagSelector(const SFunctionNode* pFunc) {
  if (pFunc->funcType != FUNCTION_TYPE_FIRST && pFunc->funcType != FUNCTION_TYPE_LAST &&
      pFunc->funcType != FUNCTION_TYPE_LAST_ROW) {
    return false;
  }
  SNode* pArg = nodesListGetNode(pFunc->pParameterList, 0);
  return pArg != NULL && nodeType(pArg) == QUERY_NODE_COLUMN && ((SColumnNode*)pArg)->colType == COLUMN_TYPE_TAG;
}

static bool virtualMetadataTagScanSupported(const SVirtualTableNode* pTable) {
  const SSchema* pSchema = pTable->pMeta->schema + pTable->pMeta->tableInfo.numOfColumns;
  for (int32_t i = 0; i < pTable->pMeta->tableInfo.numOfTags; ++i) {
    if (pSchema[i].type != TSDB_DATA_TYPE_JSON) continue;
    // JSON refs retain the existing virtual scan path; the query resolver
    // rebuilds only CID-addressable tags.
    for (int32_t j = 0; j < pTable->pMeta->numOfTagRefs; ++j) {
      const SColRef* pRef = &pTable->pMeta->tagRef[j];
      if (pRef->hasRef && pRef->id == pSchema[i].colId) return false;
    }
  }
  SNode* pRef = NULL;
  FOREACH(pRef, pTable->refTables) {
    if (nodeType(pRef) == QUERY_NODE_REAL_TABLE) {
      int8_t type = ((SRealTableNode*)pRef)->pMeta->tableType;
      if (type == TSDB_NORMAL_TABLE || type == TSDB_VIRTUAL_NORMAL_TABLE) return false;
    }
  }
  return true;
}

static EDealRes virtualMetadataExprCheck(SNode* pNode, void* pContext) {
  if ((nodeType(pNode) == QUERY_NODE_FUNCTION && !fmIsCanonicalTbnameFunction(pNode)) ||
      nodeType(pNode) == QUERY_NODE_SELECT_STMT || nodeType(pNode) == QUERY_NODE_SET_OPERATOR) {
    *(bool*)pContext = false;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

static bool virtualMetadataQuerySafe(SSelectStmt* pSelect) {
  bool safe = true;
  // A volatile expression can produce different values for different data
  // rows of the same child, so DISTINCT alone does not permit a tag scan.
  nodesWalkExprs(pSelect->pProjectionList, virtualMetadataExprCheck, &safe);
  nodesWalkExpr(pSelect->pWhere, virtualMetadataExprCheck, &safe);
  nodesWalkExprs(pSelect->pOrderByList, virtualMetadataExprCheck, &safe);
  return safe;
}

typedef struct {
  bool    supported;
  int32_t code;
} SVirtualTagHavingCtx;

static EDealRes virtualTagHavingRewrite(SNode** ppNode, void* pContext) {
  SVirtualTagHavingCtx* pCtx = pContext;
  if (nodeType(*ppNode) == QUERY_NODE_FUNCTION) {
    SFunctionNode* pFunc = (SFunctionNode*)*ppNode;
    if (!virtualTagSelector(pFunc)) {
      pCtx->supported = false;
      return DEAL_RES_END;
    }
    SNode* pTag = NULL;
    pCtx->code = nodesCloneNode(nodesListGetNode(pFunc->pParameterList, 0), &pTag);
    if (pCtx->code != TSDB_CODE_SUCCESS) {
      return DEAL_RES_ERROR;
    }
    nodesDestroyNode(*ppNode);
    *ppNode = pTag;
  } else if (nodeType(*ppNode) == QUERY_NODE_COLUMN && ((SColumnNode*)*ppNode)->colType != COLUMN_TYPE_TAG) {
    pCtx->supported = false;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

static EDealRes virtualTagAggCheck(SNode* pNode, void* pContext) {
  if (nodeType(pNode) == QUERY_NODE_FUNCTION) {
    SFunctionNode* pFunc = (SFunctionNode*)pNode;
    if (fmIsAggFunc(pFunc->funcId) && !virtualTagSelector(pFunc)) {
      *(bool*)pContext = false;
      return DEAL_RES_END;
    }
  }
  return DEAL_RES_CONTINUE;
}

static bool virtualGroupByTbname(SNodeList* pGroups) {
  if (LIST_LENGTH(pGroups) != 1) return false;
  SGroupingSetNode* pSet = (SGroupingSetNode*)nodesListGetNode(pGroups, 0);
  if (LIST_LENGTH(pSet->pParameterList) != 1) return false;
  SNode* pKey = nodesListGetNode(pSet->pParameterList, 0);
  return fmIsCanonicalTbnameFunction(pKey) ||
         (nodeType(pKey) == QUERY_NODE_COLUMN && ((SColumnNode*)pKey)->colType == COLUMN_TYPE_TBNAME);
}

static bool virtualDistinctByTbname(const SSelectStmt* pSelect) {
  if (!pSelect->isDistinct) return false;
  SNode* pKey = NULL;
  FOREACH(pKey, pSelect->pProjectionList) {
    if (fmIsCanonicalTbnameFunction(pKey) ||
        (nodeType(pKey) == QUERY_NODE_COLUMN && ((SColumnNode*)pKey)->colType == COLUMN_TYPE_TBNAME)) {
      return true;
    }
  }
  return false;
}

static int32_t pushVirtualTagHaving(SSelectStmt* pSelect) {
  if (pSelect->pHaving == NULL || !virtualGroupByTbname(pSelect->pGroupByList)) return TSDB_CODE_SUCCESS;
  bool supported = true;
  nodesWalkExprs(pSelect->pProjectionList, virtualTagAggCheck, &supported);
  nodesWalkExprs(pSelect->pOrderByList, virtualTagAggCheck, &supported);
  if (!supported) return TSDB_CODE_SUCCESS;

  SNode* pCond = NULL;
  int32_t code = nodesCloneNode(pSelect->pHaving, &pCond);
  if (code != TSDB_CODE_SUCCESS) return code;
  SVirtualTagHavingCtx ctx = {.supported = true};
  nodesRewriteExpr(&pCond, virtualTagHavingRewrite, &ctx);
  code = ctx.code;
  if (code == TSDB_CODE_SUCCESS && ctx.supported) {
    // Keep the original aggregate and HAVING: scanning candidate timestamps
    // still excludes empty children, preserving last(tag)'s row semantics.
    code = nodesMergeNode(&pSelect->pWhere, &pCond);
  }
  nodesDestroyNode(pCond);
  return code;
}

// Whether a stream calc/trigger scan over a virtual table may be narrowed to
// the referenced data columns (plus ts). TIME_ALIGN rows are built in schema
// order, topics and external-source refs stay on the full-layout path, and the
// switch keeps the old behavior unless explicitly enabled.
//
// The switch is evaluated here, i.e. in the client library that builds and
// persists the CREATE STREAM plan. It is a startup configuration / environment
// switch (CFG_DYN_NONE), so ALTER does not change it at runtime; an existing
// stream's persisted plan is not rewritten and must be recreated.
bool planStreamVtableScanPruneEnabled(bool isCalc, bool isTrigger, bool topicQuery, bool hasAlignCols,
                                      bool hasExternalRef) {
  if (tsStreamVtableScanPrune == 0) return false;
  if (!isCalc && !isTrigger) return false;
  if (topicQuery || hasAlignCols || hasExternalRef) return false;
  return true;
}

static bool virtualTableHasExternalRef(const SVirtualTableNode* pVirtualTable) {
  SNode* pRef = NULL;
  FOREACH(pRef, pVirtualTable->refTables) {
    if (nodeType(pRef) == QUERY_NODE_EXTERNAL_TABLE) return true;
  }
  return false;
}

// Replace the full virtual-table column layout on the dynamic root scan with
// the columns the virtual scan actually references, keeping the primary
// timestamp (and therefore scan position 0) intact. Every source still scans
// its timestamp column, so the cross-source timestamp union is preserved.
static int32_t pruneStreamVtableRealScanCols(SLogicPlanContext* pCxt, SVirtualTableNode* pVirtualTable,
                                             SVirtualScanLogicNode* pVtableScan, SLogicNode* pRealTableScan) {
  PLAN_ERR_RET(addVtbPrimaryTsCol(pCxt, pVirtualTable, &pVtableScan->pScanCols));
  PLAN_ERR_RET(eliminateDupScanCols(pVtableScan->pScanCols));
  nodesSortList(&pVtableScan->pScanCols, compareScanColsByColId);

  SNode* pNode = NULL;
  // Every referenced column must exist in the virtual schema before touching
  // the real scan list, so a failure leaves the plan unchanged.
  FOREACH(pNode, pVtableScan->pScanCols) {
    col_id_t id = ((SColumnNode*)pNode)->colId;
    if (id == PRIMARYKEY_TIMESTAMP_COL_ID) continue;
    if (findRealAlignSrcSchema(pVirtualTable->pMeta, id) == NULL) {
      return TSDB_CODE_PAR_INVALID_COLUMN;
    }
  }

  FOREACH(pNode, ((SScanLogicNode*)pRealTableScan)->pScanCols) {
    if (((SColumnNode*)pNode)->colId != PRIMARYKEY_TIMESTAMP_COL_ID) {
      ERASE_NODE(((SScanLogicNode*)pRealTableScan)->pScanCols);
    }
  }

  FOREACH(pNode, pVtableScan->pScanCols) {
    col_id_t id = ((SColumnNode*)pNode)->colId;
    if (id == PRIMARYKEY_TIMESTAMP_COL_ID) continue;
    const SSchema*    schema = findRealAlignSrcSchema(pVirtualTable->pMeta, id);
    const SSchemaExt* pExt = pVirtualTable->pMeta->schemaExt != NULL
                                 ? pVirtualTable->pMeta->schemaExt + (schema - pVirtualTable->pMeta->schema)
                                 : NULL;
    PLAN_ERR_RET(scanAddCol(pRealTableScan, NULL, &pVirtualTable->table, schema, pExt, id, NULL, false));
  }

  // Timestamp first, then schema (colId) order: the static merge identifies
  // the timestamp by position 0 and maps the rest by column slotId.
  nodesSortList(&((SScanLogicNode*)pRealTableScan)->pScanCols, compareScanColsByColId);
  return TSDB_CODE_SUCCESS;
}

#ifdef BUILD_TEST_SEAM
int32_t planTestPruneStreamVtableRealScanCols(SPlanContext* plan, SVirtualTableNode* pVirtualTable,
                                              SVirtualScanLogicNode* pVtableScan, SLogicNode* pRealTableScan) {
  SLogicPlanContext ctx = {.pPlanCxt = plan};
  return pruneStreamVtableRealScanCols(&ctx, pVirtualTable, pVtableScan, pRealTableScan);
}
#endif

static int32_t createVirtualSuperTableLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect,
                                                SVirtualTableNode* pVirtualTable, SVirtualScanLogicNode* pVtableScan,
                                                SLogicNode** pLogicNode) {
  int32_t                 code = TSDB_CODE_SUCCESS;
  SLogicNode*             pRealTableScan = NULL;
  SLogicNode*             pInsColumnsScan = NULL;
  SDynQueryCtrlLogicNode* pDynCtrl = NULL;
  SNode*                  pNode = NULL;
  bool                    scanAllCols = true;
  SNode*                  pTagScan = NULL;
  SNodeList*              pTagRefCols = NULL;
  SNodeList*              pAlignDynReadCols = NULL;  // TIME_ALIGN: referenced source columns (rowset)
  SHashObj*               pRefTableNodeMap = NULL;  // For tagRef processing
  bool                    insScanAttached = false;
  bool                    realScanAttached = false;

  if (!inStreamCalcClause(pCxt->pPlanCxt) && !inStreamTriggerClause(pCxt->pPlanCxt) &&
      !pCxt->pPlanCxt->topicQuery &&
      pSelect->pFromTable == (SNode*)pVirtualTable) {
    PLAN_ERR_JRET(pushVirtualTagHaving(pSelect));
  }

  if (LIST_LENGTH(pVtableScan->pScanCols) == 0 && LIST_LENGTH(pVtableScan->pScanPseudoCols) == 0) {
    scanAllCols = false;
  }
  bool metadataOnly = (pSelect->tagScan && !hasVirtualTagRefPseudoCol(pVirtualTable, pVtableScan)) ||
                      ((virtualDistinctByTbname(pSelect) || virtualGroupByTbname(pSelect->pGroupByList)) &&
                       pVirtualTable->pAlignCols == NULL &&
                       !pSelect->hasAggFuncs && pSelect->pWindow == NULL &&
                       pSelect->pPartitionByList == NULL && pSelect->pFromTable == (SNode*)pVirtualTable &&
                       virtualMetadataQuerySafe(pSelect));
  if (metadataOnly && virtualMetadataTagScanSupported(pVirtualTable) &&
      !inStreamCalcClause(pCxt->pPlanCxt) && !inStreamTriggerClause(pCxt->pPlanCxt) &&
      !pCxt->pPlanCxt->topicQuery &&
      LIST_LENGTH(pVtableScan->pScanCols) == 0 && LIST_LENGTH(pVtableScan->pScanPseudoCols) > 0) {
    PLAN_ERR_JRET(createTagScanLogicNode(pCxt, pSelect, pVtableScan, (SLogicNode**)&pTagScan));
    nodesDestroyNode((SNode*)pVtableScan);
    *pLogicNode = (SLogicNode*)pTagScan;
    return code;
  }

  // Virtual table scan node -> Real table scan node
  PLAN_ERR_JRET(createScanLogicNode(pCxt, pSelect, (SRealTableNode*)nodesListGetNode(pVirtualTable->refTables, 0), &pRealTableScan));
  if (((SScanLogicNode*)pRealTableScan)->scanType == SCAN_TYPE_TAG) {
    ((SScanLogicNode*)pRealTableScan)->scanType = SCAN_TYPE_TABLE;
    PLAN_ERR_JRET(addDefaultScanCol(pCxt, (SRealTableNode*)nodesListGetNode(pVirtualTable->refTables, 0),
                                    &((SScanLogicNode*)pRealTableScan)->pScanCols));
    // Rebuild targets from both final column lists; the TAG scan may already have targets.
    SNodeList* pTargets = NULL;
    code = createColumnByRewriteExprs(((SScanLogicNode*)pRealTableScan)->pScanCols, &pTargets);
    if (code == TSDB_CODE_SUCCESS) {
      code = createColumnByRewriteExprs(((SScanLogicNode*)pRealTableScan)->pScanPseudoCols, &pTargets);
    }
    if (code != TSDB_CODE_SUCCESS) {
      nodesDestroyList(pTargets);
      goto _return;
    }
    nodesDestroyList(((SScanLogicNode*)pRealTableScan)->node.pTargets);
    ((SScanLogicNode*)pRealTableScan)->node.pTargets = pTargets;
  }

  PLAN_ERR_JRET(addVtbPrimaryTsCol(pCxt, pVirtualTable, &pVtableScan->pScanCols));

  FOREACH(pNode, pVtableScan->pScanCols) {
    SColumnNode *pCol = (SColumnNode*)pNode;
    if (pCol->isPrimTs || pCol->colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
      // do nothing
    } else {
      scanAllCols &= false;
    }
  }

  bool streamLayout = inStreamTriggerClause(pCxt->pPlanCxt) || pCxt->pPlanCxt->topicQuery;
  bool alignedCalc = pVirtualTable->pAlignCols && inStreamCalcClause(pCxt->pPlanCxt);
  bool alignAllCols = pVirtualTable->pAlignCols && streamLayout;
  bool pruneStreamDataScan =
      planStreamVtableScanPruneEnabled(inStreamCalcClause(pCxt->pPlanCxt), inStreamTriggerClause(pCxt->pPlanCxt),
                                       pCxt->pPlanCxt->topicQuery, pVirtualTable->pAlignCols != NULL,
                                       virtualTableHasExternalRef(pVirtualTable));
  planDebug("vtb stream scan decision: cfg=%d calc=%d trigger=%d topic=%d align=%d extRef=%d prune=%d",
            tsStreamVtableScanPrune, inStreamCalcClause(pCxt->pPlanCxt), inStreamTriggerClause(pCxt->pPlanCxt),
            pCxt->pPlanCxt->topicQuery, pVirtualTable->pAlignCols != NULL,
            virtualTableHasExternalRef(pVirtualTable), (int)pruneStreamDataScan);
  if ((pVirtualTable->pAlignCols && !streamLayout) || pCxt->pInheritedPrunedCols) {
    // Dynamic column maps address slots in this same compact, sorted prefix.
    SScanLogicNode* real = (SScanLogicNode*)pRealTableScan;
    PLAN_ERR_JRET(eliminateDupScanCols(pVtableScan->pScanCols));
    nodesSortList(&pVtableScan->pScanCols, compareScanColsByColId);
    FOREACH(pNode, real->pScanCols) {
      if (((SColumnNode*)pNode)->colId != PRIMARYKEY_TIMESTAMP_COL_ID) {
        ERASE_NODE(real->pScanCols);
      }
    }
    FOREACH(pNode, pVtableScan->pScanCols) {
      col_id_t id = ((SColumnNode*)pNode)->colId;
      if (id == PRIMARYKEY_TIMESTAMP_COL_ID) continue;
      const STableMeta* meta = pVirtualTable->pMeta;
      const SSchema* schema = findRealAlignSrcSchema(meta, id);
      if (!schema) PLAN_ERR_JRET(TSDB_CODE_PAR_INVALID_COLUMN);
      const SSchemaExt* ext = meta->schemaExt ? meta->schemaExt + (schema - meta->schema) : NULL;
      PLAN_ERR_JRET(scanAddCol(pRealTableScan, NULL, &pVirtualTable->table, schema, ext, id, NULL, false));
    }
    // A filtered leaf would require applying its predicate while seeking seeds.
    if (pCxt->pInheritedPrunedCols && (pCxt->pInheritedRange || IS_TSWINDOW_SPECIFIED(pSelect->timeRange)) &&
        !pSelect->pWhere && !real->pTimeRange &&
        (!taosArrayGetSize(pCxt->pInheritedAlignRules) || pVirtualTable->placeholderType == SP_PARTITION_TBNAME)) {
      PLAN_ERR_JRET(nodesCloneNode(pCxt->pInheritedRange, &real->pTimeRange));
      real->scanRange = pSelect->timeRange;
      STimeRangeNode* range = (STimeRangeNode*)real->pTimeRange;
      real->alignSourceRange = true;
      if ((range && range->pStart) || real->scanRange.skey != TSKEY_MIN) {
        for (int32_t i = 0; i < taosArrayGetSize(pCxt->pInheritedAlignRules); ++i) {
          const SAlignOutCol* rule = taosArrayGet(pCxt->pInheritedAlignRules, i);
          SColumnNode*        src = (SColumnNode*)findAlignInputTarget(pVtableScan->pScanCols, rule->srcName);
          if (!src || src->colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
            // A tag or timestamp rule consumes row order even without a data
            // value to seed. Preserve its full prefix.
            if (range) {
              nodesDestroyNode(range->pStart);
              range->pStart = NULL;
              range->needCalc = true;
            }
            real->scanRange.skey = TSKEY_MIN;
            taosArrayDestroy(real->pAlignSeedPrevCols);
            real->pAlignSeedPrevCols = NULL;
            real->alignSeedMode = ALIGN_SEED_NONE;
            break;
          }
          if (!real->pAlignSeedPrevCols) real->pAlignSeedPrevCols = taosArrayInit(1, sizeof(col_id_t));
          if (!real->pAlignSeedPrevCols || !taosArrayPush(real->pAlignSeedPrevCols, &src->colId)) PLAN_ERR_JRET(terrno);
          real->alignSeedMode = ALIGN_SEED_PREV;
        }
      }
    }
    nodesDestroyList(real->node.pTargets);
    real->node.pTargets = NULL;
    PLAN_ERR_JRET(createColumnByRewriteExprs(real->pScanCols, &real->node.pTargets));
  } else if (scanAllCols || alignAllCols) {
    if (alignAllCols) {
      // The WHERE clause may leave align-output references in the real scan column list.
      // Drop them and restore schema order (timestamp first) so that scanAddCol below and
      // the runtime block slot assignment see a normal table scan layout.
      filterTimeAlignOutputCols(pVirtualTable, &((SScanLogicNode*)pRealTableScan)->pScanCols);
      nodesSortList(&((SScanLogicNode*)pRealTableScan)->pScanCols, compareScanColsByColId);
    }
    nodesDestroyList(((SScanLogicNode*)pRealTableScan)->node.pTargets);
    ((SScanLogicNode*)pRealTableScan)->node.pTargets = NULL;
    // Keep scanAllCols unchanged for the align case: the merge must materialize the
    // source columns into the block (alignAllCols only widens the scan column lists).
    // For a pruned stream scan it stays as computed too: a column-less calc
    // (e.g. count(*)) carries only ts, and DynQueryCtrl relies on scanAllCols
    // to enumerate every vcol ref so each source still contributes its
    // timestamp rowset. The reader plan itself is already ts-only, so no data
    // columns are read. Clearing the flag here was measured to drop the source
    // rows (count(*) windows returned 0 instead of the virtual row count), so
    // it must stay set.
    pVtableScan->scanAllCols = scanAllCols;
    pVtableScan->prunedDataScan = pruneStreamDataScan;
    // Enumerate every referenced source to preserve the union of timestamps,
    // while ordinary tag-only queries read just the primary timestamp.
    // Time alignment, streams and topics retain their full column layout.
    // Streams still need it because the static vtable merge maps source block
    // positions to vtable slots positionally (doGetVtableMergedBlockData), and
    // TIME_ALIGN rows are built in schema order. When streamVtableScanPrune is
    // enabled the child scan keeps only the referenced columns plus ts and the
    // executor switches to slotId-based mapping; see the stream vtable scan
    // pruning design note.
    if (alignAllCols || pCxt->pPlanCxt->topicQuery ||
        ((inStreamCalcClause(pCxt->pPlanCxt) || inStreamTriggerClause(pCxt->pPlanCxt)) && !pruneStreamDataScan)) {
      for (int32_t i = 1; i < pVirtualTable->pMeta->tableInfo.numOfColumns; ++i) {
        const SSchemaExt* pExt = pVirtualTable->pMeta->schemaExt != NULL ? pVirtualTable->pMeta->schemaExt + i : NULL;
        PLAN_ERR_JRET(scanAddCol(pRealTableScan, NULL, &pVirtualTable->table, &pVirtualTable->pMeta->schema[i],
                                 pExt, pVirtualTable->pMeta->schema[i].colId, NULL, false));
      }
    } else if (pruneStreamDataScan) {
      PLAN_ERR_JRET(pruneStreamVtableRealScanCols(pCxt, pVirtualTable, pVtableScan, pRealTableScan));
    }
    if (alignAllCols) {
      // scanAddCol appends the missing data columns after the referenced ones; restore
      // schema order before the targets (and therefore the block slots) are built.
      nodesSortList(&((SScanLogicNode*)pRealTableScan)->pScanCols, compareScanColsByColId);
    }
    if (alignAllCols) {
      // The child block is laid out with every data column in schema order.  The scan
      // target slots must follow the same layout even when the query references only a
      // subset; otherwise the raw and aligned slots shift (e.g. selecting only the second
      // data column would read the first one).  Save the referenced columns first -- they
      // define the vstable rowset -- then widen the scan list to the full schema layout.
      PLAN_ERR_JRET(nodesCloneList(pVtableScan->pScanCols, &pAlignDynReadCols));
      for (int32_t i = 0; i < pVirtualTable->pMeta->tableInfo.numOfColumns; i++) {
        if (pVirtualTable->pMeta->schema[i].colId == PRIMARYKEY_TIMESTAMP_COL_ID) continue;
        if (timeAlignScanColExists(pVtableScan->pScanCols, pVirtualTable->pMeta->schema[i].colId)) continue;
        SNode* pCol = createVtbDataCol(pVirtualTable, &pVirtualTable->pMeta->schema[i]);
        if (pCol == NULL) PLAN_ERR_JRET(terrno);
        PLAN_ERR_JRET(nodesListStrictAppend(pVtableScan->pScanCols, pCol));
      }
      nodesSortList(&pVtableScan->pScanCols, compareScanColsByColId);
    }
    PLAN_ERR_JRET(createColumnByRewriteExprs(((SScanLogicNode*)pRealTableScan)->pScanCols, &((SScanLogicNode*)pRealTableScan)->node.pTargets));
  }

  // ====================================================================
  // TagRef Processing for Virtual Super Table
  // ====================================================================
  // Virtual super table can have tagRef in filter/order/group/projection clauses.
  // RefSource nodes are created to scan source tables for referenced tag values

  // Initialize reference table node map for tagRef processing
  pRefTableNodeMap =
      taosHashInit(LIST_LENGTH(pVirtualTable->refTables), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true,
                   HASH_ENTRY_LOCK);
  if (NULL == pRefTableNodeMap) {
    PLAN_ERR_JRET(terrno);
  }

  SNode* pRefNode = NULL;
  FOREACH(pRefNode, pVirtualTable->refTables) {
    char tableNameKey[TSDB_EXT_SOURCE_NAME_LEN + TSDB_DB_NAME_LEN + TSDB_EXT_SOURCE_SCHEMA_LEN + TSDB_TABLE_NAME_LEN + 4] = {0};
    if (nodeType(pRefNode) == QUERY_NODE_EXTERNAL_TABLE) {
      SExtTableNode* pExtTable = (SExtTableNode*)pRefNode;
      buildExtRefTableKey(tableNameKey, sizeof(tableNameKey), pExtTable->sourceType, pExtTable->sourceName,
                          extRefKeyNamespace(pExtTable->table.dbName, pExtTable->schemaName),
                          pExtTable->schemaName, pExtTable->table.tableName);
    } else {
      SRealTableNode* pRefTable = (SRealTableNode*)pRefNode;
      buildRefTableKey(tableNameKey, sizeof(tableNameKey), pRefTable->table.dbName, pRefTable->table.tableName);
    }
    if (tableNameKey[0] == '\0') {
      PLAN_ERR_JRET(TSDB_CODE_INVALID_PARA);
    }
    PLAN_ERR_JRET(taosHashPut(pRefTableNodeMap, tableNameKey, strlen(tableNameKey), &pRefNode, POINTER_BYTES));
  }

  // === Phase 0: Classify tags into local tags and referenced tags ===
  STagClassifyResult tagResult = {0};
  PLAN_ERR_JRET(initTagClassifyResult(&tagResult));
  bool alignStream = alignedCalc || pCxt->pInheritedPrunedCols;
  // The aligned scan already collected WHERE tags for its own table alias.
  if (!alignStream) PLAN_ERR_JRET(appendCondTagPseudoCols(pSelect->pWhere, &pVtableScan->pScanPseudoCols));
  PLAN_ERR_JRET(eliminateDupVirtualTagCols(pVtableScan->pScanPseudoCols));
  PLAN_ERR_JRET(
      classifyTagColumns(pVirtualTable, pVtableScan, &tagResult, pSelect, alignStream ? pRefTableNodeMap : NULL));

  // Set flags based on classification
  pVtableScan->hasTagRef = (tagResult.pRefTagCols && LIST_LENGTH(tagResult.pRefTagCols) > 0);
  pVtableScan->hasLocalTag = (tagResult.pLocalTags && LIST_LENGTH(tagResult.pLocalTags) > 0);
  pVtableScan->hasConstRefTag = (tagResult.pConstRefTags && LIST_LENGTH(tagResult.pConstRefTags) > 0);

  // Clone and set pLocalTags and pRefTagCols to pVtableScan for downstream processing
  if (tagResult.pLocalTags && LIST_LENGTH(tagResult.pLocalTags) > 0) {
    PLAN_ERR_JRET(nodesCloneList(tagResult.pLocalTags, &pVtableScan->pLocalTags));
  }
  if (tagResult.pRefTagCols && LIST_LENGTH(tagResult.pRefTagCols) > 0) {
    PLAN_ERR_JRET(nodesCloneList(tagResult.pRefTagCols, &pVtableScan->pRefTagCols));
    PLAN_ERR_JRET(eliminateDupVirtualTagCols(pVtableScan->pRefTagCols));
  }
  if (tagResult.pConstRefTags && LIST_LENGTH(tagResult.pConstRefTags) > 0) {
    PLAN_ERR_JRET(nodesCloneList(tagResult.pConstRefTags, &pVtableScan->pConstRefTags));
    PLAN_ERR_JRET(eliminateDupVirtualTagCols(pVtableScan->pConstRefTags));
  }

  PLAN_ERR_JRET(keepOnlyLocalTagPseudoCols(pVtableScan));

  planDebug("[SuperTable] TagRef classification: hasTagRef=%d, hasLocalTag=%d, refTags=%d, localTags=%d",
            pVtableScan->hasTagRef, pVtableScan->hasLocalTag,
            tagResult.pRefTagCols ? LIST_LENGTH(tagResult.pRefTagCols) : 0,
            tagResult.pLocalTags ? LIST_LENGTH(tagResult.pLocalTags) : 0);

  // === Phase 1: Handle tagRef that need source table scan ===
  if (pVtableScan->pRefTagCols) {
    PLAN_ERR_JRET(nodesMakeList(&pVtableScan->pTagRefSources));

    FOREACH(pNode, pVtableScan->pRefTagCols) {
      if (nodeType(pNode) != QUERY_NODE_COLUMN) {
        continue;
      }

      SColumnNode* pCol = (SColumnNode*)pNode;
      int32_t tagRefIndex = findTagRefIndex(pVirtualTable->pMeta->tagRef, pVirtualTable, pCol->colId);
      if (tagRefIndex == -1) {
        tagRefIndex = findTagRefIndexByName(pVirtualTable->pMeta->tagRef, pVirtualTable, pCol->colName);
      }

      // Check if this tag reference needs a RefSource node
      if (tagRefIndex != -1 && pVirtualTable->pMeta->tagRef[tagRefIndex].hasRef) {
        SColRef* pTagRef = &pVirtualTable->pMeta->tagRef[tagRefIndex];

        bool usedInFilter = false;
        bool usedInProjection = false;

        if (isTagUsedInAnyClause(pSelect, pCol, &usedInFilter, &usedInProjection)) {
          planDebug("[SuperTable] TagRef %s (ref: %s.%s.%s) used in filter[%d] nonFilter[%d], creating TagRefSource",
                    pCol->colName, pTagRef->refDbName, pTagRef->refTableName, pTagRef->refColName,
                    usedInFilter, usedInProjection);

          // Find the reference table node
          SNode* pRefTable = NULL;
          PLAN_ERR_JRET(findRefTableNode(pRefTableNodeMap, pTagRef->refDbName, pTagRef->refTableName, &pRefTable));

          // Create RefSourceLogicNode for this tag reference
          STagRefSourceLogicNode* pRefSource = NULL;
          code = createTagRefSourceLogicNode(pCxt, pSelect, pVirtualTable, pTagRef,
                                                         (SRealTableNode*)pRefTable, &pRefSource);
          nodesDestroyNode((SNode*)pRefTable);  // pRefTable was cloned by findRefTableNode, need to free
          pRefTable = NULL;
          PLAN_ERR_JRET(code);

          // Set usage flags
          pRefSource->isUsedInFilter = usedInFilter;
          pRefSource->isUsedInProjection = usedInProjection;

          // Add to the refSources list
          PLAN_ERR_JRET(nodesListStrictAppend(pVtableScan->pTagRefSources, (SNode*)pRefSource));
        }
      }
    }

    // If no tag references need source table scan, clear the refSources list
      if (LIST_LENGTH(pVtableScan->pTagRefSources) == 0) {
        nodesDestroyList(pVtableScan->pTagRefSources);
        pVtableScan->pTagRefSources = NULL;
      } else {
        PLAN_ERR_JRET(eliminateDupTagRefSources(pVtableScan->pTagRefSources));
        // Set hasTagRef flag
        pVtableScan->hasTagRef = true;

      // === Step 1: Build pTagRefCols from pTagRefSources (before moving nodes) ===
      PLAN_ERR_JRET(nodesMakeList(&pTagRefCols));

      FOREACH(pRefNode, pVtableScan->pTagRefSources) {
        STagRefSourceLogicNode* pRefSource = (STagRefSourceLogicNode*)pRefNode;
        // Add the referenced columns from this TagRefSource
        if (pRefSource->pRefCols) {
          SNode* pRefCol = NULL;
          FOREACH(pRefCol, pRefSource->pRefCols) {
            SNode* pClone = NULL;
            PLAN_ERR_JRET(nodesCloneNode(pRefCol, &pClone));
            PLAN_ERR_JRET(nodesListStrictAppend(pTagRefCols, pClone));
          }
        }
      }

      // === Step 2: Set filter conditions for tag references ===
      if (LIST_LENGTH(pTagRefCols) > 0 && pSelect->pWhere != NULL) {
        PLAN_ERR_JRET(extractFilterConditionForRefs(pSelect->pWhere, pTagRefCols, &pVtableScan->pTagFilterCond));
        planDebug("[SuperTable] Set pTagFilterCond for virtual table scan: %s",
                  pVtableScan->pTagFilterCond ? "has conditions" : "no conditions");
      }

      // === Step 3: Build virtual scan tree with RefSource nodes as children ===
      // TagRefSource nodes are moved from pTagRefSources to pVtableScan->pChildren
      // This allows virtualTableSplit to process them into independent subplans
      PLAN_ERR_JRET(buildVirtualScanTree(pCxt, pSelect, pVtableScan, pRealTableScan));

      // Clean up pTagRefCols
      nodesDestroyList(pTagRefCols);
    }
  }

  if (pVtableScan->pScanPseudoCols && LIST_LENGTH(pVtableScan->pScanPseudoCols) > 0) {
    PLAN_ERR_JRET(createTagScanLogicNode(pCxt, pSelect, pVtableScan, (SLogicNode**)&pTagScan));
  }

  // NOTE: All refs in this implementation are TAG refs only
  // Column references (colRef) are handled separately and are not related to tagRef

  ((SScanLogicNode *)pRealTableScan)->node.dynamicOp = true;
  ((SScanLogicNode *)pRealTableScan)->virtualStableScan = true;
  if (pTagScan) {
    ((SScanLogicNode*)pTagScan)->node.dynamicOp = true;
    ((SScanLogicNode*)pTagScan)->virtualStableScan = true;
    ((SLogicNode *)pTagScan)->pParent = (SLogicNode *)pVtableScan;
    PLAN_ERR_JRET(nodesListStrictAppend(pVtableScan->node.pChildren, pTagScan));
  }
  PLAN_ERR_JRET(nodesListAppend(pVtableScan->node.pChildren, (SNode*)pRealTableScan));
  realScanAttached = true;
  pRealTableScan->pParent = (SLogicNode *)pVtableScan;

  // Add external scan nodes (one per external source) as children of VirtualTableScan
  {
    int32_t refCount = LIST_LENGTH(pVirtualTable->refTables);
    SListCell* pRefTableCell = nodesListGetCell(pVirtualTable->refTables, 2);
    for (int32_t i = 2; i < refCount;
         i++, pRefTableCell = (NULL != pRefTableCell ? pRefTableCell->pNext : NULL)) {
      SNode* pRefNode = (NULL != pRefTableCell ? pRefTableCell->pNode : NULL);
      if (NULL == pRefNode || nodeType(pRefNode) != QUERY_NODE_EXTERNAL_TABLE) continue;

      SExtTableNode*  pExtTableNode = (SExtTableNode*)pRefNode;
      SScanLogicNode* pExtScan = NULL;
      PLAN_ERR_JRET(makeExtScanLogicNode(pCxt, (SNode*)pExtTableNode, NULL, NULL, &pExtScan));
      pExtScan->node.dynamicOp = true;
      pExtScan->node.precision = pVtableScan->node.precision;
      pExtScan->virtualStableScan = true;

      pExtScan->node.pParent = (SLogicNode*)pVtableScan;
      PLAN_ERR_JRET(nodesListStrictAppend(pVtableScan->node.pChildren, (SNode*)pExtScan));
    }
  }

  // Virtual super table columns are declared on the stable while each child may bind a
  // wider source column; widen plan columns by the stable-level default refs where present
  // (per-child overrides beyond that are rejected by executor-side capacity checks).
  // Tag-ref columns were split off into pRefTagCols before this point, so widen that list
  // too or its targets keep the declared narrow width while the tag values get wider.
  widenVirtualScanCols(pVirtualTable, pVtableScan->pScanCols);
  widenVirtualScanCols(pVirtualTable, pVtableScan->pScanPseudoCols);
  widenVirtualTagCols(pVirtualTable, pVtableScan->pRefTagCols);

  PLAN_ERR_JRET(createColumnByRewriteExprs(pVtableScan->pScanCols, &pVtableScan->node.pTargets));
  PLAN_ERR_JRET(createColumnByRewriteExprs(pVtableScan->pScanPseudoCols, &pVtableScan->node.pTargets));
  PLAN_ERR_JRET(createColumnByRewriteExprs(pVtableScan->pRefTagCols, &pVtableScan->node.pTargets));
  if (alignedCalc) {
    PLAN_ERR_JRET(appendRealTimeAlignTargets(pVtableScan->pAlignCols, &pVtableScan->node.pTargets));
  } else {
    PLAN_ERR_JRET(appendTimeAlignTargets(pVirtualTable, &pVtableScan->node.pTargets));
  }
  PLAN_ERR_JRET(finalizeTimeAlignOutSlots(pVirtualTable, pVtableScan->pAlignCols, pVtableScan->node.pTargets));

  // Virtual child table uid and ref col scan on ins_columns
  // TODO(smj) : create a fake logic node, no need to collect column
  PLAN_ERR_JRET(createScanLogicNode(pCxt, pSelect, (SRealTableNode*)nodesListGetNode(pVirtualTable->refTables, 1), &pInsColumnsScan));
  nodesDestroyList(((SScanLogicNode*)pInsColumnsScan)->node.pTargets);
  ((SScanLogicNode*)pInsColumnsScan)->node.pTargets = NULL;  // Set to NULL after destroy to avoid use-after-free
  PLAN_ERR_JRET(addSystableFirstCol(pCxt, (SRealTableNode*)nodesListGetNode(pVirtualTable->refTables, 1),
                                    &((SScanLogicNode*)pInsColumnsScan)->pScanCols));
  PLAN_ERR_JRET(addInsColumnScanCol(pCxt, (SRealTableNode*)nodesListGetNode(pVirtualTable->refTables, 1),
                                   &((SScanLogicNode*)pInsColumnsScan)->pScanCols));
  PLAN_ERR_JRET(createColumnByRewriteExprs(((SScanLogicNode*)pInsColumnsScan)->pScanCols, &((SScanLogicNode*)pInsColumnsScan)->node.pTargets));
  ((SScanLogicNode *)pInsColumnsScan)->node.dynamicOp = true;
  ((SScanLogicNode *)pInsColumnsScan)->virtualStableScan = true;
  ((SScanLogicNode *)pInsColumnsScan)->stableId = pVtableScan->stableId;

  // Dynamic query control node -> Virtual table scan node -> Real table scan node
  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL, (SNode**)&pDynCtrl));
  if (pAlignDynReadCols != NULL) {
    // TIME_ALIGN on a vstable: the dynamically fetched rowset is still defined by the
    // referenced source columns, not by the full scan layout used for slot alignment.
    pDynCtrl->vtbScan.pScanCols = pAlignDynReadCols;
    pAlignDynReadCols = NULL;
  } else {
    PLAN_ERR_JRET(nodesCloneList(pVtableScan->node.pTargets, &pDynCtrl->vtbScan.pScanCols));
    filterTimeAlignNodes(pDynCtrl->vtbScan.pScanCols);
  }
  if (alignedCalc || pCxt->pInheritedPrunedCols) {
    // A generated leaf whose original projection contained only ts/tags read
    // every referenced source, including columns declared by the leaf itself.
    SSHashObj* inheritedSources = pCxt->pInheritedRowsetCols ? pCxt->pInheritedRowsetCols : pCxt->pInheritedPrunedCols;
    bool       inheritedAllSources =
        pCxt->pInheritedPrunedCols && !pCxt->pInheritedRowsetCols && scanAllCols && !pCxt->inheritedPrunedData;
    // The prefix follows the compact value slots. Additional references only select timestamp sources.
    SNodeList* cols = pDynCtrl->vtbScan.pScanCols;
    pDynCtrl->vtbScan.numValueCols = LIST_LENGTH(cols);
    for (int32_t i = 1; i < pVirtualTable->pMeta->tableInfo.numOfColumns; ++i) {
      const SSchema* schema = &pVirtualTable->pMeta->schema[i];
      if (timeAlignScanColExists(cols, schema->colId)) continue;
      bool contributes = inheritedAllSources ||
                         (inheritedSources && tSimpleHashGet(inheritedSources, schema->name, strlen(schema->name)));
      for (int32_t j = 0; !contributes && j < taosArrayGetSize(pVirtualTable->pAlignCols); ++j) {
        const SAlignOutCol* out = taosArrayGet(pVirtualTable->pAlignCols, j);
        contributes = out->srcColId == schema->colId;
      }
      if (!contributes) continue;
      SNode* col = createVtbDataCol(pVirtualTable, schema);
      if (!col) PLAN_ERR_JRET(terrno);
      PLAN_ERR_JRET(nodesListStrictAppend(cols, col));
    }
  }
  pDynCtrl->qType = DYN_QTYPE_VTB_SCAN;
  pDynCtrl->node.precision = pVtableScan->node.precision;
  pDynCtrl->vtbScan.scanAllCols = pVtableScan->scanAllCols;
  pDynCtrl->vtbScan.useTagScan = (pTagScan != NULL);
  if (pVtableScan->tableType == TSDB_SUPER_TABLE) {
    pDynCtrl->vtbScan.isSuperTable = true;
    pDynCtrl->vtbScan.hasLocalTag = pVtableScan->hasLocalTag;
    pDynCtrl->vtbScan.suid = pVtableScan->stableId;
    pDynCtrl->vtbScan.rversion = 0;
  } else {
    pDynCtrl->vtbScan.isSuperTable = false;
    pDynCtrl->vtbScan.uid = pVtableScan->tableId;
    pDynCtrl->vtbScan.rversion = pVirtualTable->pMeta->rversion;
  }
  for (int32_t i = 0; i < ((SScanLogicNode*)pRealTableScan)->pVgroupList->numOfVgroups; i++) {
    int32_t    vgId = ((SScanLogicNode*)pRealTableScan)->pVgroupList->vgroups[i].vgId;
    SValueNode *pVal = NULL;
    PLAN_ERR_JRET(nodesMakeValueNodeFromInt32(vgId, (SNode**)&pVal));
    PLAN_ERR_JRET(nodesListMakeStrictAppend(&pDynCtrl->vtbScan.pOrgVgIds, (SNode*)pVal));
  }
  planDebug("vtb dyn ctrl build, db:%s tb:%s super:%d scanAllCols:%d rootScanVgNum:%d insColsVgNum:%d orgVgIds:%d",
            pVtableScan->tableName.dbname, pVtableScan->tableName.tname, pDynCtrl->vtbScan.isSuperTable,
            pDynCtrl->vtbScan.scanAllCols,
            ((SScanLogicNode*)pRealTableScan)->pVgroupList ? ((SScanLogicNode*)pRealTableScan)->pVgroupList->numOfVgroups : 0,
            ((SScanLogicNode*)pInsColumnsScan)->pVgroupList ? ((SScanLogicNode*)pInsColumnsScan)->pVgroupList->numOfVgroups : 0,
            LIST_LENGTH(pDynCtrl->vtbScan.pOrgVgIds));

  pDynCtrl->dynTbname = ((SScanLogicNode*)pRealTableScan)->phTbnameScan;
  ((SScanLogicNode*)pRealTableScan)->phTbnameScan = false;  // reset phTbnameQuery, it is only used for vtable scan

  tstrncpy(pDynCtrl->vtbScan.dbName, pVtableScan->tableName.dbname, TSDB_DB_NAME_LEN);
  tstrncpy(pDynCtrl->vtbScan.tbName, pVtableScan->tableName.tname, TSDB_TABLE_NAME_LEN);

  // Resolve tag-ref chain to terminal physical STB for filter optimization.
  // Chase the chain through pRefTableNodeMap (which now includes transitive sources
  // populated by the translator) until reaching a physical table.
  if (pVtableScan->hasTagRef) {
    SNode* pVScanChild = NULL;
    FOREACH(pVScanChild, pVtableScan->node.pChildren) {
      if (nodeType(pVScanChild) != QUERY_NODE_LOGIC_PLAN_TAG_REF_SOURCE) continue;
      STagRefSourceLogicNode* pSrc = (STagRefSourceLogicNode*)pVScanChild;
      if (pSrc->sourceSuid == 0 || !pSrc->pRefCols) continue;

      SNode* pRefCol = nodesListGetNode(pSrc->pRefCols, 0);
      if (!pRefCol) continue;
      STagRefColumn* pRC = (STagRefColumn*)pRefCol;

      // Start with direct source info
      uint64_t terminalSuid = pSrc->sourceSuid;
      col_id_t terminalColId = pRC->sourceColId;
      int8_t   terminalColType = pRC->dataType;
      char     terminalColName[TSDB_COL_NAME_LEN] = {0};
      tstrncpy(terminalColName, pRC->sourceColName, TSDB_COL_NAME_LEN);

      // Chase through source tables: if source is virtual with tag-ref, follow to next
      char curDbName[TSDB_DB_NAME_LEN] = {0};
      char curTbName[TSDB_TABLE_NAME_LEN] = {0};
      tstrncpy(curDbName, pSrc->sourceTableName.dbname, TSDB_DB_NAME_LEN);
      tstrncpy(curTbName, pSrc->sourceTableName.tname, TSDB_TABLE_NAME_LEN);

      for (int32_t depth = 0; depth < TSDB_MAX_VTABLE_REF_DEPTH; ++depth) {
        // Look up the current source table in the ref table map
        char refKey[TSDB_TABLE_FNAME_LEN] = {0};
        buildRefTableKey(refKey, sizeof(refKey), curDbName, curTbName);
        SNode** ppRefTable = (SNode**)taosHashGet(pRefTableNodeMap, refKey, strlen(refKey));
        if (!ppRefTable) break;

        SRealTableNode* pRefTbl = (SRealTableNode*)*ppRefTable;
        if (!pRefTbl->pMeta || !pRefTbl->pMeta->tagRef || pRefTbl->pMeta->numOfTagRefs <= 0) break;

        // Find the tag-ref entry matching the current terminal colId,
        // falling back to name match. Never index tagRef by tag position:
        // stale tagRef arrays are not aligned with schema tag positions.
        int32_t totalCols = pRefTbl->pMeta->tableInfo.numOfColumns + pRefTbl->pMeta->tableInfo.numOfTags;
        int32_t tagRefIdx = -1;
        for (int32_t ti = 0; ti < pRefTbl->pMeta->numOfTagRefs; ++ti) {
          if (pRefTbl->pMeta->tagRef[ti].id == terminalColId) {
            tagRefIdx = ti;
            break;
          }
        }
        // Also try matching by name if colId didn't match
        if (tagRefIdx < 0 && terminalColName[0] != '\0') {
          for (int32_t ti = 0; ti < pRefTbl->pMeta->numOfTagRefs; ++ti) {
            if (pRefTbl->pMeta->tagRef[ti].colName[0] != '\0' &&
                strcasecmp(pRefTbl->pMeta->tagRef[ti].colName, terminalColName) == 0) {
              tagRefIdx = ti;
              break;
            }
            int32_t schemaIndex = findSchemaIndex(pRefTbl->pMeta->schema, totalCols, pRefTbl->pMeta->tagRef[ti].id);
            if (schemaIndex >= 0 && strcasecmp(pRefTbl->pMeta->schema[schemaIndex].name, terminalColName) == 0) {
              tagRefIdx = ti;
              break;
            }
          }
        }
        if (tagRefIdx < 0) break;
        if (!pRefTbl->pMeta->tagRef[tagRefIdx].hasRef) break;

        // Follow the chain to the next level
        SColRef* pNextRef = &pRefTbl->pMeta->tagRef[tagRefIdx];
        tstrncpy(curDbName, pNextRef->refDbName, TSDB_DB_NAME_LEN);
        tstrncpy(curTbName, pNextRef->refTableName, TSDB_TABLE_NAME_LEN);

        // Find the next source table and update terminal info
        char nextKey[TSDB_TABLE_FNAME_LEN] = {0};
        buildRefTableKey(nextKey, sizeof(nextKey), curDbName, curTbName);
        SNode** ppNextTable = (SNode**)taosHashGet(pRefTableNodeMap, nextKey, strlen(nextKey));
        if (!ppNextTable) break;

        SRealTableNode* pNextTbl = (SRealTableNode*)*ppNextTable;
        terminalSuid = pNextTbl->pMeta->suid;

        // Find the colId and type in the next table's schema
        int32_t nextTotal = pNextTbl->pMeta->tableInfo.numOfColumns + pNextTbl->pMeta->tableInfo.numOfTags;
        for (int32_t si = pNextTbl->pMeta->tableInfo.numOfColumns; si < nextTotal; ++si) {
          if (strcasecmp(pNextTbl->pMeta->schema[si].name, pNextRef->refColName) == 0) {
            terminalColId = pNextTbl->pMeta->schema[si].colId;
            terminalColType = pNextTbl->pMeta->schema[si].type;
            tstrncpy(terminalColName, pNextTbl->pMeta->schema[si].name, TSDB_COL_NAME_LEN);
            break;
          }
        }
      }

      pDynCtrl->vtbScan.tagRefSourceSuid = terminalSuid;
      pDynCtrl->vtbScan.tagRefSourceColId = terminalColId;
      pDynCtrl->vtbScan.tagRefSourceColType = terminalColType;
      tstrncpy(pDynCtrl->vtbScan.tagRefTerminalColName, terminalColName, TSDB_COL_NAME_LEN);

      planDebug("tag-ref chain resolved: terminalSuid=%" PRIu64 " colId=%d type=%d colName=%s",
                terminalSuid, terminalColId, terminalColType, terminalColName);
      break;
    }
  }

  PLAN_ERR_JRET(nodesCloneList(pVtableScan->node.pTargets, &pDynCtrl->node.pTargets));
  PLAN_ERR_JRET(nodesListMakeAppend(&pDynCtrl->node.pChildren, (SNode*)pInsColumnsScan));
  insScanAttached = true;
  // Push the caller-owned scan to the front last; no fallible work follows its ownership transfer.
  PLAN_ERR_JRET(nodesListPushFront(pDynCtrl->node.pChildren, (SNode*)pVtableScan));

  TSWAP(pVtableScan->pVgroupList, pDynCtrl->vtbScan.pVgroupList);
  pVtableScan->node.pParent = (SLogicNode*)pDynCtrl;
  ((SScanLogicNode*)pInsColumnsScan)->node.pParent = (SLogicNode*)pDynCtrl;
  pVtableScan->node.dynamicOp = true;
  *pLogicNode = (SLogicNode*)pDynCtrl;

  if (pRefTableNodeMap != NULL) {
    taosHashCleanup(pRefTableNodeMap);
    pRefTableNodeMap = NULL;
  }
  freeTagClassifyResult(&tagResult);

  return code;
_return:
  planError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
  if (!realScanAttached) {
    nodesDestroyNode((SNode*)pRealTableScan);
  }
  if (!insScanAttached) {
    nodesDestroyNode((SNode*)pInsColumnsScan);
  }
  nodesDestroyNode((SNode*)pDynCtrl);
  nodesDestroyList(pAlignDynReadCols);
  nodesDestroyList(pTagRefCols);
  if (pRefTableNodeMap) {
    taosHashCleanup(pRefTableNodeMap);
  }
  freeTagClassifyResult(&tagResult);
  return code;
}

static int32_t createVirtualNormalChildTableLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect,
                                                      SVirtualTableNode* pVirtualTable, SVirtualScanLogicNode* pVtableScan,
                                                      SLogicNode** pLogicNode) {
  int32_t   code = TSDB_CODE_SUCCESS;
  SNode*    pNode = NULL;
  bool      scanAllCols = true;
  SHashObj* pRefTablesMap = NULL;
  SHashObj* pRefTableNodeMap = NULL;
  SNode*    pTagScan = NULL;
  bool      hasUnrefCol = false;
  SNodeList* pRemainPseudoCols = NULL;

  bool tagOnlyScan = pSelect->tagScan && LIST_LENGTH(pVtableScan->pScanCols) == 0 &&
                     LIST_LENGTH(pVtableScan->pScanPseudoCols) > 0;
  if (tagOnlyScan && !hasVirtualTagRefPseudoCol(pVirtualTable, pVtableScan)) {
    PLAN_ERR_JRET(createTagScanLogicNode(pCxt, pSelect, pVtableScan, (SLogicNode**)&pTagScan));
    nodesDestroyNode((SNode*)pVtableScan);
    *pLogicNode = (SLogicNode*)pTagScan;
    return code;
  }

  // A pure TAGS query with tag-ref columns still needs the ref-source path to
  // resolve current values, but it must not add data-column scans.
  scanAllCols = !tagOnlyScan;

  pRefTablesMap = taosHashInit(LIST_LENGTH(pVtableScan->pScanCols), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
  if (NULL == pRefTablesMap) {
    PLAN_ERR_JRET(terrno);
  }
  pRefTableNodeMap =
      taosHashInit(LIST_LENGTH(pVirtualTable->refTables), taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true,
                   HASH_ENTRY_LOCK);
  if (NULL == pRefTableNodeMap) {
    PLAN_ERR_JRET(terrno);
  }

  SNode* pRefNode = NULL;
  FOREACH(pRefNode, pVirtualTable->refTables) {
    char tableNameKey[TSDB_EXT_SOURCE_NAME_LEN + TSDB_DB_NAME_LEN + TSDB_EXT_SOURCE_SCHEMA_LEN + TSDB_TABLE_NAME_LEN + 4] = {0};
    if (nodeType(pRefNode) == QUERY_NODE_EXTERNAL_TABLE) {
      SExtTableNode* pExtTable = (SExtTableNode*)pRefNode;
      buildExtRefTableKey(tableNameKey, sizeof(tableNameKey), pExtTable->sourceType, pExtTable->sourceName,
                          extRefKeyNamespace(pExtTable->table.dbName, pExtTable->schemaName),
                          pExtTable->schemaName, pExtTable->table.tableName);
    } else {
      SRealTableNode* pRefTable = (SRealTableNode*)pRefNode;
      buildRefTableKey(tableNameKey, sizeof(tableNameKey), pRefTable->table.dbName, pRefTable->table.tableName);
    }
    if (tableNameKey[0] == '\0') {
      PLAN_ERR_JRET(TSDB_CODE_INVALID_PARA);
    }
    PLAN_ERR_JRET(taosHashPut(pRefTableNodeMap, tableNameKey, strlen(tableNameKey), &pRefNode, POINTER_BYTES));
  }

  PLAN_ERR_JRET(syncVirtualTablePrimaryTsRef(pVirtualTable));
  PLAN_ERR_JRET(syncVirtualTableStmtColRefs(pSelect, pVirtualTable, NULL));
  PLAN_ERR_JRET(syncVirtualTableColRefs(pVtableScan->pScanCols, pVirtualTable, NULL));
  PLAN_ERR_JRET(syncVirtualTableColRefs(pVtableScan->pScanPseudoCols, pVirtualTable, NULL));

  // ====================================================================
  // TagRef Processing for Virtual Child Table
  // ====================================================================

  // === Phase 0: Classify tags into local tags and referenced tags ===
  STagClassifyResult tagResult = {0};
  PLAN_ERR_JRET(initTagClassifyResult(&tagResult));
  PLAN_ERR_JRET(appendCondTagPseudoCols(pSelect->pWhere, &pVtableScan->pScanPseudoCols));
  PLAN_ERR_JRET(eliminateDupVirtualTagCols(pVtableScan->pScanPseudoCols));
  PLAN_ERR_JRET(classifyTagColumns(pVirtualTable, pVtableScan, &tagResult, pSelect, NULL));

  // Set flags based on classification
  pVtableScan->hasTagRef = (tagResult.pRefTagCols && LIST_LENGTH(tagResult.pRefTagCols) > 0);
  pVtableScan->hasLocalTag = (tagResult.pLocalTags && LIST_LENGTH(tagResult.pLocalTags) > 0);
  pVtableScan->hasConstRefTag = (tagResult.pConstRefTags && LIST_LENGTH(tagResult.pConstRefTags) > 0);

  // Clone and set pLocalTags and pRefTagCols to pVtableScan for downstream processing
  if (tagResult.pLocalTags && LIST_LENGTH(tagResult.pLocalTags) > 0) {
    PLAN_ERR_JRET(nodesCloneList(tagResult.pLocalTags, &pVtableScan->pLocalTags));
  }
  if (tagResult.pRefTagCols && LIST_LENGTH(tagResult.pRefTagCols) > 0) {
    PLAN_ERR_JRET(nodesCloneList(tagResult.pRefTagCols, &pVtableScan->pRefTagCols));
    PLAN_ERR_JRET(eliminateDupVirtualTagCols(pVtableScan->pRefTagCols));
  }
  if (tagResult.pConstRefTags && LIST_LENGTH(tagResult.pConstRefTags) > 0) {
    PLAN_ERR_JRET(nodesCloneList(tagResult.pConstRefTags, &pVtableScan->pConstRefTags));
    PLAN_ERR_JRET(eliminateDupVirtualTagCols(pVtableScan->pConstRefTags));
  }

  planDebug("[ChildTable] TagRef classification: hasTagRef=%d, hasLocalTag=%d, hasConstRefTag=%d, "
            "refTags=%d, localTags=%d, constRefTags=%d",
            pVtableScan->hasTagRef, pVtableScan->hasLocalTag, pVtableScan->hasConstRefTag,
            tagResult.pRefTagCols ? LIST_LENGTH(tagResult.pRefTagCols) : 0,
            tagResult.pLocalTags ? LIST_LENGTH(tagResult.pLocalTags) : 0,
            tagResult.pConstRefTags ? LIST_LENGTH(tagResult.pConstRefTags) : 0);

  // The existing merge path needs a data-row anchor when local and referenced
  // tags are projected together. Keep that combination on its original path.
  if (tagOnlyScan && pVtableScan->hasTagRef && pVtableScan->hasLocalTag) {
    scanAllCols = true;
  }

  // Referenced tags need source rows for every consuming clause.
  if (pVtableScan->pScanPseudoCols) {
    PLAN_ERR_JRET(nodesMakeList(&pVtableScan->pTagRefSources));

    FOREACH(pNode, pVtableScan->pScanPseudoCols) {
      if (nodeType(pNode) != QUERY_NODE_COLUMN) {
        continue;
      }

      SColumnNode* pCol = (SColumnNode*)pNode;
      int32_t tagRefIndex = findTagRefIndex(pVirtualTable->pMeta->tagRef, pVirtualTable, pCol->colId);
      if (tagRefIndex == -1) {
        tagRefIndex = findTagRefIndexByName(pVirtualTable->pMeta->tagRef, pVirtualTable, pCol->colName);
      }

      // Check if this tagRef needs a RefSource node
      if (tagRefIndex != -1 && pVirtualTable->pMeta->tagRef[tagRefIndex].hasRef) {
        SColRef* pTagRef = &pVirtualTable->pMeta->tagRef[tagRefIndex];

        // const-ref tags (vntb/ntb source) are table-level constants resolved by the scan
        // operator itself -- no source-table scan node applies. Membership in the Phase-0
        // classified pConstRefTags is the single source of truth -- do not re-derive.
        if (isClassifiedConstRefTag(pVtableScan, pCol->colId)) {
          continue;
        }

        bool usedInFilter = false;
        bool usedInProjection = false;
        if (isTagUsedInAnyClause(pSelect, pCol, &usedInFilter,
                                &usedInProjection)) {
          planDebug("[ChildTable] TagRef %s (ref: %s.%s.%s) "
                    "used in filter[%d] non-filter[%d], creating TagRefSource",
                    pCol->colName, pTagRef->refDbName, pTagRef->refTableName, pTagRef->refColName,
                    usedInFilter, usedInProjection);

          // Find the reference table node
          SNode* pRefTable = NULL;
          PLAN_ERR_JRET(findRefTableNode(pRefTableNodeMap, pTagRef->refDbName, pTagRef->refTableName, &pRefTable));

          // Create RefSourceLogicNode for this tag reference
          STagRefSourceLogicNode* pRefSource = NULL;
          code = createTagRefSourceLogicNode(pCxt, pSelect, pVirtualTable, pTagRef,
                                                         (SRealTableNode*)pRefTable, &pRefSource);
          nodesDestroyNode((SNode*)pRefTable);  // pRefTable was cloned by findRefTableNode, need to free
          pRefTable = NULL;
          PLAN_ERR_JRET(code);

          // Set usage flags for executor to know
          pRefSource->isUsedInFilter = usedInFilter;
          pRefSource->isUsedInProjection = usedInProjection;

          // Add to the refSources list
          PLAN_ERR_JRET(nodesListStrictAppend(pVtableScan->pTagRefSources, (SNode*)pRefSource));

          // The RefSource node will be used by the executor to:
          // 1. Scan the source table to get tag values
          // 2a. If usedInFilter: Apply WHERE conditions, return matching UIDs for filtering
          // 2b. If usedInProjection: Provide tag values for output
          // 3. Merge with main table scan results
        }
      }
    }

    // If no tag references need source table scan, clear the refSources list
    if (LIST_LENGTH(pVtableScan->pTagRefSources) == 0) {
      nodesDestroyList(pVtableScan->pTagRefSources);
      pVtableScan->pTagRefSources = NULL;
    } else {
      PLAN_ERR_JRET(eliminateDupTagRefSources(pVtableScan->pTagRefSources));
      // For child table, pass NULL to keep TagRefSource as children of pVtableScan
      // (since there's no single scanTable like in super table case)
      PLAN_ERR_JRET(buildVirtualScanTree(pCxt, pSelect, pVtableScan, NULL));
    }
  }

  // NOTE: Column references (colRef) are handled separately below
  // All tagRef processing is complete at this point

  if (inStreamCalcClause(pCxt->pPlanCxt) && pSelect->pTimeRange != NULL) {
    // ts column might be extract from where to time range. So, ts column won't be collected into pVtableScan->pScanCols.
    PLAN_ERR_JRET(addVtbPrimaryTsCol(pCxt, pVirtualTable, &pVtableScan->pScanCols));
  }

  PLAN_ERR_JRET(eliminateDupScanCols(pVtableScan->pScanCols));

  FOREACH(pNode, pVtableScan->pScanCols) {
    SColumnNode *pCol = (SColumnNode*)pNode;
    int32_t colRefIndex = findColRefIndex(pVirtualTable->pMeta->colRef, pVirtualTable, pCol->colId);
    int32_t schemaIndex = findSchemaIndex(pVirtualTable->pMeta->schema, pVirtualTable->pMeta->tableInfo.numOfColumns, pCol->colId);
    if (colRefIndex != -1 && pVirtualTable->pMeta->colRef[colRefIndex].hasRef) {
      if (pCol->isPrimTs || pCol->colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
        continue;
      }
      scanAllCols &= false;
      PLAN_ERR_JRET(addSubScanNode(pCxt, pSelect, pVirtualTable, colRefIndex, schemaIndex, pRefTablesMap,
                                   pRefTableNodeMap));
    } else if (pCol->isPrimTs || pCol->colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
      // do nothing
    } else {
      scanAllCols &= false;
      hasUnrefCol = true;
    }
  }

  // referenced virtual tags should be scanned from source tables, not from vtable tag-scan.
  if (pVtableScan->pScanPseudoCols) {
    PLAN_ERR_JRET(nodesMakeList(&pRemainPseudoCols));

    FOREACH(pNode, pVtableScan->pScanPseudoCols) {
      bool moved = false;
      if (nodeType(pNode) == QUERY_NODE_COLUMN) {
        SColumnNode* pCol = (SColumnNode*)pNode;
        int32_t tagRefIndex = findTagRefIndex(pVirtualTable->pMeta->tagRef, pVirtualTable, pCol->colId);
        if (tagRefIndex == -1) {
          tagRefIndex = findTagRefIndexByName(pVirtualTable->pMeta->tagRef, pVirtualTable, pCol->colName);
        }
        if (tagRefIndex == -1) {
          int32_t colRefIndex = findColRefIndex(pVirtualTable->pMeta->colRef, pVirtualTable, pCol->colId);
          if (colRefIndex != -1 && pVirtualTable->pMeta->colRef[colRefIndex].hasRef) {
            int32_t schemaIndex = findSchemaIndex(
                pVirtualTable->pMeta->schema,
                pVirtualTable->pMeta->tableInfo.numOfColumns + pVirtualTable->pMeta->tableInfo.numOfTags, pCol->colId);
            if (schemaIndex < 0) {
              PLAN_ERR_JRET(TSDB_CODE_NOT_FOUND);
            }
            PLAN_ERR_JRET(addSubScanNodeByRef(pCxt, pSelect, pVirtualTable, &pVirtualTable->pMeta->colRef[colRefIndex],
                                              schemaIndex, pRefTablesMap, pRefTableNodeMap));
            scanAllCols &= false;

            SNode* pCloneToScanCols = NULL;
            PLAN_ERR_JRET(nodesCloneNode(pNode, &pCloneToScanCols));
            PLAN_ERR_JRET(nodesListMakeStrictAppend(&pVtableScan->pScanCols, pCloneToScanCols));
            moved = true;
          }
        }
        // const-ref tags (vntb/ntb source) stay in scan pseudo cols -- the scan operator
        // resolves them as table-level constants; they must not be moved to a source scan.
        // Membership in the classified pConstRefTags is the single source of truth.
        bool constRefTag = isClassifiedConstRefTag(pVtableScan, pCol->colId);
        if (!constRefTag && !moved && tagRefIndex != -1 && pVirtualTable->pMeta->tagRef[tagRefIndex].hasRef) {
          // Referenced tags are produced by TagRefSource + VirtualTableScan merge and
          // should not remain in scan pseudo cols, otherwise the executor's pseudo-column
          // refill path overwrites the merged ref-tag value with the virtual table's own
          // single-row tag block value.
          moved = true;
        } else if (!constRefTag && pCol->hasRef) {
          int32_t schemaIndex = findSchemaIndex(
              pVirtualTable->pMeta->schema,
              pVirtualTable->pMeta->tableInfo.numOfColumns + pVirtualTable->pMeta->tableInfo.numOfTags, pCol->colId);
          if (schemaIndex < 0) {
            PLAN_ERR_JRET(TSDB_CODE_NOT_FOUND);
          }

          SColRef colRef = {0};
          colRef.hasRef = true;
          colRef.id = pCol->colId;
          tstrncpy(colRef.refDbName, pCol->refDbName, sizeof(colRef.refDbName));
          tstrncpy(colRef.refTableName, pCol->refTableName, sizeof(colRef.refTableName));
          tstrncpy(colRef.refColName, pCol->refColName, sizeof(colRef.refColName));
          PLAN_ERR_JRET(addSubScanNodeByRef(pCxt, pSelect, pVirtualTable, &colRef, schemaIndex, pRefTablesMap,
                                            pRefTableNodeMap));
          scanAllCols &= false;

          SNode* pCloneToScanCols = NULL;
          PLAN_ERR_JRET(nodesCloneNode(pNode, &pCloneToScanCols));
          PLAN_ERR_JRET(nodesListMakeStrictAppend(&pVtableScan->pScanCols, pCloneToScanCols));
          moved = true;
        }
      }

      if (!moved) {
        SNode* pCloneToPseudoCols = NULL;
        PLAN_ERR_JRET(nodesCloneNode(pNode, &pCloneToPseudoCols));
        PLAN_ERR_JRET(nodesListMakeStrictAppend(&pRemainPseudoCols, pCloneToPseudoCols));
      }
    }

    nodesDestroyList(pVtableScan->pScanPseudoCols);
    if (LIST_LENGTH(pRemainPseudoCols) == 0) {
      nodesDestroyList(pRemainPseudoCols);
      pVtableScan->pScanPseudoCols = NULL;
    } else {
      pVtableScan->pScanPseudoCols = pRemainPseudoCols;
    }
  }

  if (pVtableScan->pScanPseudoCols && LIST_LENGTH(pVtableScan->pScanPseudoCols) > 0) {
    PLAN_ERR_JRET(createTagScanLogicNode(pCxt, pSelect, pVtableScan, (SLogicNode**)&pTagScan));
  }

  if (scanAllCols) {
    pVtableScan->scanAllCols = true;
    taosHashClear(pRefTablesMap);
    for (int32_t i = 0; i < pVirtualTable->pMeta->tableInfo.numOfColumns; i++) {
      if (pVirtualTable->pMeta->schema[i].colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
        continue;
      } else {
        col_id_t colRefIndex = (col_id_t)findColRefIndex(pVirtualTable->pMeta->colRef, pVirtualTable, pVirtualTable->pMeta->schema[i].colId);
        if (colRefIndex != -1 && pVirtualTable->pMeta->colRef[colRefIndex].hasRef) {
          PLAN_ERR_JRET(addSubScanNode(pCxt, pSelect, pVirtualTable, colRefIndex, i, pRefTablesMap, pRefTableNodeMap));
        }
      }
    }
  }

  // Add ts (primary key) column to every external scan child.
  // The VTB sort/merge expects column 0 of every child block to be TIMESTAMP.
  // External scans don't automatically include ts; we need to add the ext table's
  // PK column so the remote SQL fetches it, the merge has a valid sort key, and
  // single-ref-ts rewrite can see the expected leading ts column.
  {
    void* pExtIter = NULL;
    while ((pExtIter = taosHashIterate(pRefTablesMap, pExtIter))) {
      SScanLogicNode** ppExtScan = (SScanLogicNode**)pExtIter;
      SScanLogicNode*  pExtScan  = *ppExtScan;
      if (pExtScan->scanType != SCAN_TYPE_EXTERNAL) {
        continue;
      }

      PLAN_ERR_JRET(addExtPrimaryTsCol(pExtScan, &pExtScan->pScanCols));
    }
  }

  PLAN_ERR_JRET(syncVirtualTableStmtColRefs(pSelect, pVirtualTable, pRefTablesMap));
  PLAN_ERR_JRET(syncVirtualTableColRefs(pVtableScan->pScanCols, pVirtualTable, pRefTablesMap));
  PLAN_ERR_JRET(syncVirtualTableColRefs(pVtableScan->pScanPseudoCols, pVirtualTable, pRefTablesMap));
  // An unbound data column keeps a tag-only source from supplying a data row.
  if (hasUnrefCol && taosHashGetSize(pRefTablesMap) > 0) {
    PLAN_ERR_JRET(rewriteUnreferencedVtableCols(pSelect, pVirtualTable,
                                               pVtableScan));
  }
  PLAN_ERR_JRET(replaceVtbTsWithSingleRefTs(pSelect, pVirtualTable, pVtableScan, pRefTablesMap));

  // Iterate the table map, build scan logic node for each origin table and add these node to vtable scan's child list.
  void* pIter = NULL;
  SScanLogicNode* pOnlyRefScan = NULL;
  while ((pIter = taosHashIterate(pRefTablesMap, pIter))) {
    SScanLogicNode **pRefScanNode = (SScanLogicNode**)pIter;
    if ((*pRefScanNode)->scanType != SCAN_TYPE_EXTERNAL &&
        (*pRefScanNode)->node.precision != pVtableScan->node.precision) {
      (*pRefScanNode)->outputTsPrecision = pVtableScan->node.precision;
    }
    PLAN_ERR_JRET(createColumnByRewriteExprs((*pRefScanNode)->pScanCols, &(*pRefScanNode)->node.pTargets));
    PLAN_ERR_JRET(createColumnByRewriteExprs((*pRefScanNode)->pScanPseudoCols, &(*pRefScanNode)->node.pTargets));
    if (taosHashGetSize(pRefTablesMap) == 1) {
      pOnlyRefScan = *pRefScanNode;
    }
    PLAN_ERR_JRET(nodesListStrictAppend(pVtableScan->node.pChildren, (SNode*)(*pRefScanNode)));
  }

  if (pTagScan) {
    PLAN_ERR_JRET(nodesListStrictAppend(pVtableScan->node.pChildren, pTagScan));
  }

  // set output
  PLAN_ERR_JRET(createColumnByRewriteExprs(pVtableScan->pScanCols, &pVtableScan->node.pTargets));
  PLAN_ERR_JRET(createColumnByRewriteExprs(pVtableScan->pScanPseudoCols, &pVtableScan->node.pTargets));
  PLAN_ERR_JRET(createColumnByRewriteExprs(pVtableScan->pRefTagCols, &pVtableScan->node.pTargets));
  PLAN_ERR_JRET(appendTimeAlignTargets(pVirtualTable, &pVtableScan->node.pTargets));
  PLAN_ERR_JRET(finalizeTimeAlignOutSlots(pVirtualTable, pVtableScan->pAlignCols, pVtableScan->node.pTargets));
  if (NULL != pOnlyRefScan && SCAN_TYPE_EXTERNAL != pOnlyRefScan->scanType &&
      (NULL == pVtableScan->pAlignCols || LIST_LENGTH(pVtableScan->pAlignCols) == 0) &&
      1 == LIST_LENGTH(pVtableScan->node.pChildren) &&
      LIST_LENGTH(pOnlyRefScan->pScanCols) == LIST_LENGTH(pVtableScan->pScanCols) &&
      !hasUnrefCol &&
      pVirtualTable->pMeta->tableInfo.numOfColumns == LIST_LENGTH(pVtableScan->pScanCols) &&
      (NULL == pVtableScan->pScanPseudoCols || LIST_LENGTH(pVtableScan->pScanPseudoCols) == 0) &&
      (NULL == pVtableScan->pRefTagCols || LIST_LENGTH(pVtableScan->pRefTagCols) == 0) &&
      pOnlyRefScan->node.precision == pVtableScan->node.precision) {
    nodesDestroyList(pOnlyRefScan->node.pTargets);
    pOnlyRefScan->node.pTargets = NULL;
    PLAN_ERR_JRET(rewriteFlatVirtualChildScanCols(pOnlyRefScan, pVirtualTable));
    PLAN_ERR_JRET(createColumnByRewriteExprs(pOnlyRefScan->pScanCols, &pOnlyRefScan->node.pTargets));
    nodesClearList(pVtableScan->node.pChildren);
    pVtableScan->node.pChildren = NULL;
    taosHashCleanup(pRefTablesMap);
    taosHashCleanup(pRefTableNodeMap);
    freeTagClassifyResult(&tagResult);
    nodesDestroyNode((SNode*)pVtableScan);
    *pLogicNode = (SLogicNode*)pOnlyRefScan;
    return code;
  }

  pVtableScan->canDeferSources = !pTagScan && !pVtableScan->hasTagRef && !pVtableScan->pAlignCols &&
      taosHashGetSize(pRefTablesMap) > 1 && !inStreamCalcClause(pCxt->pPlanCxt) &&
      !inStreamTriggerClause(pCxt->pPlanCxt) && !pCxt->pPlanCxt->topicQuery;
  *pLogicNode = (SLogicNode*)pVtableScan;
  taosHashCleanup(pRefTablesMap);
  taosHashCleanup(pRefTableNodeMap);

  // Clean up tagRef classification result
  freeTagClassifyResult(&tagResult);

  return code;
_return:
  planError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
  nodesDestroyList(pRemainPseudoCols);
  taosHashSetFreeFp(pRefTablesMap, destroyScanLogicNode);
  taosHashCleanup(pRefTablesMap);
  taosHashCleanup(pRefTableNodeMap);

  // Clean up tagRef classification result on error
  freeTagClassifyResult(&tagResult);

  return code;
}


static int32_t comparePseudoColsByColId(SNode* pNode1, SNode* pNode2) {
  if (QUERY_NODE_COLUMN != nodeType(pNode1) || QUERY_NODE_COLUMN != nodeType(pNode2)) {
    return 0;
  }
  col_id_t id1 = ((SColumnNode*)pNode1)->colId;
  col_id_t id2 = ((SColumnNode*)pNode2)->colId;
  return (id1 < id2) ? -1 : ((id1 > id2) ? 1 : 0);
}

static int32_t retainTemporalVirtualCandidates(
    SSelectStmt* pSelect, SVirtualTableNode* pTable, bool tags,
    SNodeList** ppCols) {
  if (!joinTreeHasTemporal(pSelect->pFromTable)) return TSDB_CODE_SUCCESS;
  int32_t start = tags ? pTable->pMeta->tableInfo.numOfColumns : 0;
  int32_t count = tags ? pTable->pMeta->tableInfo.numOfTags :
                         pTable->pMeta->tableInfo.numOfColumns;
  for (int32_t i = start; i < start + count; ++i) {
    SSchema* pSchema = &pTable->pMeta->schema[i];
    if (TSDB_DATA_TYPE_TIMESTAMP != pSchema->type) continue;
    bool found = false;
    SNode* pCol = NULL;
    FOREACH(pCol, *ppCols) {
      if (((SColumnNode*)pCol)->colId == pSchema->colId) found = true;
    }
    if (found) continue;
    pCol = createVtbFirstCol(pTable, pSchema);
    if (NULL == pCol) return terrno;
    ((SColumnNode*)pCol)->colType = tags ? COLUMN_TYPE_TAG :
                                        COLUMN_TYPE_COLUMN;
    ((SColumnNode*)pCol)->isPrimTs =
        PRIMARYKEY_TIMESTAMP_COL_ID == pSchema->colId;
    PLAN_ERR_RET(nodesListMakeStrictAppend(ppCols, pCol));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t addTemporalJoinPrimaryTsToVirtualScan(
    SLogicPlanContext* pCxt, SSelectStmt* pSelect, SVirtualTableNode* pVirtualTable,
    SVirtualScanLogicNode* pScan) {
  SJoinTableNode* pJoin = getTemporalJoinTable(pSelect);
  if (NULL == pJoin || NULL == pJoin->addPrimCond) {
    return TSDB_CODE_SUCCESS;
  }

  return addVtbPrimaryTsCol(pCxt, pVirtualTable, &pScan->pScanCols);
}

static int32_t addVirtualScanPrimaryTsCol(SVirtualTableNode* pVirtualTable, SNodeList** pCols) {
  const SSchema* pSchema = &pVirtualTable->pMeta->schema[0];
  SColumnNode*   pCol = NULL;
  int32_t        code = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  if (NULL == pCol) {
    return code;
  }
  pCol->node.resType.type = pSchema->type;
  pCol->node.resType.bytes = pSchema->bytes;
  if (TSDB_DATA_TYPE_TIMESTAMP == pSchema->type) {
    pCol->node.resType.precision = pVirtualTable->pMeta->tableInfo.precision;
  }
  pCol->tableId = pVirtualTable->pMeta->uid;
  pCol->colId = pSchema->colId;
  pCol->colType = COLUMN_TYPE_COLUMN;
  tstrncpy(pCol->tableAlias, pVirtualTable->table.tableAlias, TSDB_TABLE_NAME_LEN);
  tstrncpy(pCol->tableName, pVirtualTable->table.tableName, TSDB_TABLE_NAME_LEN);
  tstrncpy(pCol->colName, pSchema->name, TSDB_COL_NAME_LEN);
  code = nodesListMakeStrictAppend(pCols, (SNode*)pCol);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pCol);
  }
  return code;
}

static int32_t createVirtualTableLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect,
                                           SVirtualTableNode* pVirtualTable, SLogicNode** pLogicNode) {
  int32_t                 code = TSDB_CODE_SUCCESS;
  SVirtualScanLogicNode  *pVtableScan = NULL;

  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN, (SNode**)&pVtableScan));

  PLAN_ERR_JRET(nodesMakeList(&pVtableScan->node.pChildren));

  PLAN_ERR_JRET(makeVirtualScanLogicNode(pCxt, pVirtualTable, pVtableScan));
  pVtableScan->node.precision = pSelect->precision;

  PLAN_ERR_JRET(nodesCollectColumns(pSelect, SQL_CLAUSE_FROM, pVirtualTable->table.tableAlias, COLLECT_COL_TYPE_COL,
                                    &pVtableScan->pScanCols));
  bool pruneAlign = pVirtualTable->pAlignCols && inStreamCalcClause(pCxt->pPlanCxt);
  if (!pruneAlign) filterTimeAlignOutputCols(pVirtualTable, &pVtableScan->pScanCols);
  // Match the local scan's column order so its slot IDs address the virtual row.
  PLAN_ERR_JRET(collectTemporalJoinTimeColumns(
      pSelect, pVirtualTable->table.tableAlias, COLLECT_COL_TYPE_COL,
      &pVtableScan->pScanCols));
  PLAN_ERR_JRET(addTemporalJoinPrimaryTsToVirtualScan(
      pCxt, pSelect, pVirtualTable, pVtableScan));
  PLAN_ERR_JRET(retainTemporalVirtualCandidates(
      pSelect, pVirtualTable, false, &pVtableScan->pScanCols));

  PLAN_ERR_JRET(nodesCollectColumns(pSelect, SQL_CLAUSE_FROM,
                                    pVirtualTable->table.tableAlias,
                                    COLLECT_COL_TYPE_TAG,
                                    &pVtableScan->pScanPseudoCols));

  PLAN_ERR_JRET(nodesCollectColumns(pSelect, SQL_CLAUSE_PARTITION_BY, pVirtualTable->table.tableAlias,
                                    COLLECT_COL_TYPE_TAG, &pVtableScan->pScanPseudoCols));

  PLAN_ERR_JRET(nodesCollectColumns(pSelect, SQL_CLAUSE_GROUP_BY, pVirtualTable->table.tableAlias, COLLECT_COL_TYPE_TAG,
                                    &pVtableScan->pScanPseudoCols));

  PLAN_ERR_JRET(nodesCollectColumns(pSelect, SQL_CLAUSE_HAVING, pVirtualTable->table.tableAlias, COLLECT_COL_TYPE_TAG,
                                    &pVtableScan->pScanPseudoCols));

  PLAN_ERR_JRET(nodesCollectColumns(pSelect, SQL_CLAUSE_SELECT, pVirtualTable->table.tableAlias, COLLECT_COL_TYPE_TAG,
                                    &pVtableScan->pScanPseudoCols));

  PLAN_ERR_JRET(nodesCollectColumns(pSelect, SQL_CLAUSE_ORDER_BY, pVirtualTable->table.tableAlias, COLLECT_COL_TYPE_TAG,
                                    &pVtableScan->pScanPseudoCols));

  PLAN_ERR_JRET(collectTemporalJoinTimeColumns(
      pSelect, pVirtualTable->table.tableAlias, COLLECT_COL_TYPE_TAG,
      &pVtableScan->pScanPseudoCols));
  PLAN_ERR_JRET(retainTemporalVirtualCandidates(
      pSelect, pVirtualTable, true, &pVtableScan->pScanPseudoCols));

  PLAN_ERR_JRET(nodesCollectFuncs(pSelect, SQL_CLAUSE_FROM, pVirtualTable->table.tableAlias, fmIsScanPseudoColumnFunc,
                                  &pVtableScan->pScanPseudoCols));

  PLAN_ERR_JRET(prepareTimeAlignScanCols(pVirtualTable, &pVtableScan->pScanCols, &pVtableScan->pScanPseudoCols,
                                         &pVtableScan->pAlignCols, pruneAlign));

  if (pVtableScan->pScanPseudoCols) {
    nodesSortList(&pVtableScan->pScanPseudoCols, comparePseudoColsByColId);
  }

  // count(*)/count(1) reference no column and no tag, so both pScanCols and pScanPseudoCols are
  // empty. A vtable scan with no columns reads no rows. Add ts so the scan produces rows to count.
  // Tag-only queries (e.g. select abs(int_tag)) have empty pScanCols but non-empty pScanPseudoCols,
  // so they are NOT affected  -  their results stay unchanged.
  bool noScanCols = (NULL == pVtableScan->pScanCols || LIST_LENGTH(pVtableScan->pScanCols) == 0);
  bool noPseudoCols = (NULL == pVtableScan->pScanPseudoCols || LIST_LENGTH(pVtableScan->pScanPseudoCols) == 0);
  if (noScanCols && noPseudoCols) {
    PLAN_ERR_JRET(addVirtualScanPrimaryTsCol(pVirtualTable, &pVtableScan->pScanCols));
  }

  PLAN_ERR_JRET(rewriteExprsForSelect(pVtableScan->pScanPseudoCols, pSelect, SQL_CLAUSE_FROM, NULL));

  switch (pVtableScan->tableType) {
    case TSDB_SUPER_TABLE:
      PLAN_ERR_JRET(createVirtualSuperTableLogicNode(pCxt, pSelect, pVirtualTable, pVtableScan, pLogicNode));
      break;
    case TSDB_VIRTUAL_NORMAL_TABLE:
    case TSDB_VIRTUAL_CHILD_TABLE: {
      if (inStreamCalcClause(pCxt->pPlanCxt)) {
        PLAN_ERR_JRET(createVirtualSuperTableLogicNode(pCxt, pSelect, pVirtualTable, pVtableScan, pLogicNode));
      } else {
        PLAN_ERR_JRET(createVirtualNormalChildTableLogicNode(pCxt, pSelect, pVirtualTable, pVtableScan, pLogicNode));
      }
      break;
    }
    default:
      PLAN_ERR_JRET(TSDB_CODE_PLAN_INVALID_TABLE_TYPE);
  }
  pCxt->pPlanCxt->streamCxt.isVtableCalc = true;
  pCxt->pPlanCxt->hasScan = true;

  // selectivity subsidiary row images are sized by the _select_value result width; widen
  // those to follow the widened virtual columns (runs after the colRef syncs above).
  widenSelectValueFuncWidths(pSelect);

  return code;
_return:
  planError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
  nodesDestroyNode((SNode*)pVtableScan);
  return code;
}

static int32_t createRowsetSourceLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect,
                                           SRowsetSourceDesc* pDesc, SLogicNode** pLogicNode) {
  SRowsetSourceLogicNode* pRowset = NULL;
  int32_t                 code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_ROWSET_SOURCE, (SNode**)&pRowset);
  if (NULL == pRowset) return code;

  pRowset->node.precision    = pSelect->precision;
  pRowset->node.groupAction  = GROUP_ACTION_NONE;
  pRowset->node.requireDataOrder = DATA_ORDER_LEVEL_NONE;
  // If data is sorted by primary ts, declare global order so downstream operators can leverage it
  pRowset->node.resultDataOrder  =
      (pDesc->isSortedByTs) ? DATA_ORDER_LEVEL_GLOBAL : DATA_ORDER_LEVEL_NONE;

  pRowset->colCount       = LIST_LENGTH(pDesc->pColDefs);
  pRowset->numBlocks      = 1;
  pRowset->totalRows      = pDesc->rowCount;
  pRowset->hasPrimaryTs   = pDesc->hasPrimaryTs;
  pRowset->isSortedByTs   = pDesc->isSortedByTs;
  pRowset->primaryTsSlot  = pDesc->primaryTsSlot;
  pRowset->blockBufLen    = pDesc->blockBufLen;
  pRowset->pBlockBuf      = pDesc->pBlockBuf;
  pDesc->pBlockBuf        = NULL;  // ownership transferred

  // Build pTargets: one SColumnNode per column def
  int16_t slotIdx = 0;
  SNode*  pDefNode = NULL;
  FOREACH(pDefNode, pDesc->pColDefs) {
    SColumnDefNode* pDef = (SColumnDefNode*)pDefNode;
    SColumnNode*    pCol = NULL;
    code = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
    if (NULL == pCol) {
      nodesDestroyNode((SNode*)pRowset);
      return code;
    }
    pCol->node.resType.type      = pDef->dataType.type;
    pCol->node.resType.bytes     = pDef->dataType.bytes;
    pCol->node.resType.precision = pDef->dataType.precision;
    pCol->node.resType.scale     = pDef->dataType.scale;
    pCol->isPrimTs           = (slotIdx == pDesc->primaryTsSlot && pDesc->hasPrimaryTs);
    pCol->colId              = pCol->isPrimTs ? PRIMARYKEY_TIMESTAMP_COL_ID : (ROWSET_COL_ID_START + slotIdx);
    pCol->slotId             = slotIdx;
    pCol->colType            = COLUMN_TYPE_COLUMN;
    tstrncpy(pCol->tableAlias, pDesc->tableAlias, TSDB_TABLE_NAME_LEN);
    tstrncpy(pCol->colName, pDef->colName, TSDB_COL_NAME_LEN);
    code = nodesListMakeAppend(&pRowset->node.pTargets, (SNode*)pCol);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode((SNode*)pCol);
      nodesDestroyNode((SNode*)pRowset);
      return code;
    }
    ++slotIdx;
  }

  *pLogicNode = (SLogicNode*)pRowset;
  return TSDB_CODE_SUCCESS;
}

static int32_t doCreateLogicNodeByTable(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SNode* pTable,
                                        SLogicNode** pLogicNode) {
  int32_t code = TSDB_CODE_SUCCESS;
  switch (nodeType(pTable)) {
    case QUERY_NODE_REAL_TABLE:
      return createScanLogicNode(pCxt, pSelect, (SRealTableNode*)pTable, pLogicNode);
    case QUERY_NODE_TEMP_TABLE:
      return createSubqueryLogicNode(pCxt, pSelect, (STempTableNode*)pTable, pLogicNode);
    case QUERY_NODE_TEXT_TABLE: {
      STextTableNode*   pT = (STextTableNode*)pTable;
      SRowsetSourceDesc desc = {
          .pColDefs = pT->pColDefs, .colCount = pT->colCount, .rowCount = pT->rowCount,
          .hasPrimaryTs = pT->hasPrimaryTs, .isSortedByTs = pT->isSortedByTs,
          .primaryTsSlot = pT->primaryTsSlot, .blockBufLen = pT->blockBufLen, .pBlockBuf = pT->pBlockBuf,
      };
      tstrncpy(desc.tableAlias, pT->table.tableAlias, TSDB_TABLE_NAME_LEN);
      pT->pBlockBuf = NULL;
      return createRowsetSourceLogicNode(pCxt, pSelect, &desc, pLogicNode);
    }
    case QUERY_NODE_FILE_TABLE: {
      SFileTableNode*   pF = (SFileTableNode*)pTable;
      SRowsetSourceDesc desc = {
          .pColDefs = pF->pColDefs, .colCount = pF->colCount, .rowCount = pF->rowCount,
          .hasPrimaryTs = pF->hasPrimaryTs, .isSortedByTs = pF->isSortedByTs,
          .primaryTsSlot = pF->primaryTsSlot, .blockBufLen = pF->blockBufLen, .pBlockBuf = pF->pBlockBuf,
      };
      tstrncpy(desc.tableAlias, pF->table.tableAlias, TSDB_TABLE_NAME_LEN);
      pF->pBlockBuf = NULL;
      return createRowsetSourceLogicNode(pCxt, pSelect, &desc, pLogicNode);
    }
    case QUERY_NODE_JOIN_TABLE:
      return createJoinLogicNode(pCxt, pSelect, (SJoinTableNode*)pTable, pLogicNode);
    case QUERY_NODE_VIRTUAL_TABLE:
      return createVirtualTableLogicNode(pCxt, pSelect, (SVirtualTableNode*)pTable, pLogicNode);
    default:
      code = TSDB_CODE_PLAN_INVALID_TABLE_TYPE;
      break;
  }
  planError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
  return code;
}

static int32_t createLogicNodeByTable(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SNode* pTable,
                                      SLogicNode** pLogicNode) {
  SLogicNode* pNode = NULL;
  int32_t     code = TSDB_CODE_SUCCESS;
  PLAN_ERR_JRET(doCreateLogicNodeByTable(pCxt, pSelect, pTable, &pNode));
  pNode->pConditions = NULL;
  PLAN_ERR_JRET(nodesCloneNode(pSelect->pWhere, &pNode->pConditions));
  pNode->precision = pSelect->precision;
  *pLogicNode = pNode;
  pCxt->pCurrRoot = pNode;
  return code;

_return:
  planError("%s failed since %s", __func__, tstrerror(code));
  nodesDestroyNode((SNode*)pNode);
  return code;
}

static int32_t createGroupingSetNode(SNode* pExpr, SNode** ppNode) {
  SGroupingSetNode* pGroupingSet = NULL;
  int32_t           code = 0;
  *ppNode = NULL;
  code = nodesMakeNode(QUERY_NODE_GROUPING_SET, (SNode**)&pGroupingSet);
  if (NULL == pGroupingSet) {
    return code;
  }
  pGroupingSet->groupingSetType = GP_TYPE_NORMAL;
  SNode* pNew = NULL;
  code = nodesCloneNode(pExpr, &pNew);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pGroupingSet->pParameterList, pNew);
  }
  if (TSDB_CODE_SUCCESS == code) {
    *ppNode = (SNode*)pGroupingSet;
  }
  return code;
}

static bool isWindowJoinStmt(SSelectStmt* pSelect) {
  return (NULL != pSelect->pFromTable &&
          QUERY_NODE_JOIN_TABLE == nodeType(pSelect->pFromTable) &&
          IS_WINDOW_JOIN(((SJoinTableNode*)pSelect->pFromTable)->subType));
}

static EGroupAction getGroupAction(SLogicPlanContext* pCxt, SSelectStmt* pSelect) {
  return ((NULL != pSelect->pLimit || NULL != pSelect->pSlimit) && !pSelect->isDistinct)
             ? GROUP_ACTION_KEEP
             : GROUP_ACTION_NONE;
}

static EDataOrderLevel getRequireDataOrder(bool needTimeline, SSelectStmt* pSelect) {
  return needTimeline ? (hasEffectivePartition(pSelect)
                             ? DATA_ORDER_LEVEL_IN_GROUP
                             : DATA_ORDER_LEVEL_GLOBAL)
                      : DATA_ORDER_LEVEL_NONE;
}

static EDataOrderLevel getWindowMinInputDataOrder(EWindowType winType, SSelectStmt* pSelect) {
  switch (winType) {
    case WINDOW_TYPE_INTERVAL:
      // Time-series functions (csum, diff, derivative, mavg, statecount, stateduration) need rows
      // in timestamp order within each group. When partition crosses multiple tables (e.g.,
      // partition by groupid), IN_BLOCK is insufficient as rows from different tables interleave.
      // Use getRequireDataOrder which returns IN_GROUP with partition, GLOBAL without.
      return getRequireDataOrder(true, pSelect);
    default:
      return getRequireDataOrder(true, pSelect);
  }
}

static EDataOrderLevel getWindowInitialResultDataOrder(EWindowType winType, SSelectStmt* pSelect) {
  switch (winType) {
    case WINDOW_TYPE_INTERVAL:
      return DATA_ORDER_LEVEL_IN_GROUP;
    default:
      return getRequireDataOrder(true, pSelect);
  }
}

static int32_t addWinJoinPrimKeyToAggFuncs(SSelectStmt* pSelect, SNodeList** pList) {
  SNodeList* pTargets = *pList;
  int32_t    code = 0;
  if (pTargets) {
    code = nodesMakeList(&pTargets);
  }
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  SJoinTableNode* pJoinTable = (SJoinTableNode*)pSelect->pFromTable;
  SRealTableNode* pProbeTable = NULL;
  switch (pJoinTable->joinType) {
    case JOIN_TYPE_LEFT:
      pProbeTable = (SRealTableNode*)pJoinTable->pLeft;
      break;
    case JOIN_TYPE_RIGHT:
      pProbeTable = (SRealTableNode*)pJoinTable->pRight;
      break;
    default:
      if (!*pList) nodesDestroyList(pTargets);
      return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  SColumnNode* pCol = NULL;
  code = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  if (NULL == pCol) {
    if (!*pList) nodesDestroyList(pTargets);
    return code;
  }

  SSchema* pColSchema = &pProbeTable->pMeta->schema[0];
  tstrncpy(pCol->dbName, pProbeTable->table.dbName, TSDB_DB_NAME_LEN);
  tstrncpy(pCol->tableAlias, pProbeTable->table.tableAlias, TSDB_TABLE_NAME_LEN);
  tstrncpy(pCol->tableName, pProbeTable->table.tableName, TSDB_TABLE_NAME_LEN);
  tstrncpy(pCol->colName, pColSchema->name, TSDB_COL_NAME_LEN);
  tstrncpy(pCol->node.aliasName, pColSchema->name, TSDB_COL_NAME_LEN);
  tstrncpy(pCol->node.userAlias, pColSchema->name, TSDB_COL_NAME_LEN);
  pCol->tableId = pProbeTable->pMeta->uid;
  pCol->tableType = pProbeTable->pMeta->tableType;
  pCol->isVirtualTable = isVirtualTableMeta(pProbeTable->pMeta);
  pCol->colId = pColSchema->colId;
  pCol->colType = COLUMN_TYPE_COLUMN;
  pCol->hasIndex = (pColSchema != NULL && IS_IDX_ON(pColSchema));
  pCol->node.resType.type = pColSchema->type;
  pCol->node.resType.bytes = pColSchema->bytes;
  pCol->node.resType.precision = pProbeTable->pMeta->tableInfo.precision;

  SNode* pFunc = (SNode*)createGroupKeyAggFunc(&pCol->node);
  if (!pFunc) {
    nodesDestroyList(pTargets);
    return terrno;
  }

  code = nodesListStrictAppend(pTargets, pFunc);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyList(pTargets);
  }

  return code;
}

static bool isTailFuncById(int32_t funcId) { return fmGetFuncTypeFromId(funcId) == FUNCTION_TYPE_TAIL; }

typedef struct SCollectNonWindowAggFuncsCxt {
  int32_t    errCode;
  SNodeList* pFuncs;
} SCollectNonWindowAggFuncsCxt;

static EDealRes collectNonWindowAggFunc(SNode* pNode, void* pContext) {
  SCollectNonWindowAggFuncsCxt* pCxt = (SCollectNonWindowAggFuncsCxt*)pContext;
  if (QUERY_NODE_FUNCTION != nodeType(pNode) || NULL != ((SFunctionNode*)pNode)->pOver ||
      !fmIsAggFunc(((SFunctionNode*)pNode)->funcId)) {
    // Window aggregates must be traversed so their ORDER BY aggregates are collected.
    return DEAL_RES_CONTINUE;
  }
  SNode* pFunc = NULL;
  FOREACH(pFunc, pCxt->pFuncs) {
    if (nodesEqualNode(pFunc, pNode)) {
      return DEAL_RES_IGNORE_CHILD;
    }
  }
  SNode* pNew = NULL;
  pCxt->errCode = nodesCloneNode(pNode, &pNew);
  if (TSDB_CODE_SUCCESS == pCxt->errCode) {
    pCxt->errCode = nodesListMakeStrictAppend(&pCxt->pFuncs, pNew);
  }
  return TSDB_CODE_SUCCESS == pCxt->errCode ? DEAL_RES_IGNORE_CHILD : DEAL_RES_ERROR;
}

static int32_t prunePassthroughFuncs(SNodeList* pFuncs) {
  SNode* pNode = NULL;
  WHERE_EACH(pNode, pFuncs) {
    if (QUERY_NODE_FUNCTION == nodeType(pNode) &&
        (fmIsSelectValueFunc(((SFunctionNode*)pNode)->funcId) || fmIsGroupKeyFunc(((SFunctionNode*)pNode)->funcId) ||
         fmisSelectGroupConstValueFunc(((SFunctionNode*)pNode)->funcId))) {
      ERASE_NODE(pFuncs);
      continue;
    }
    WHERE_NEXT;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t collectNonWindowAggFuncs(SSelectStmt* pSelect, ESqlClause clause, SNodeList** pFuncs) {
  SCollectNonWindowAggFuncsCxt cxt = {.errCode = TSDB_CODE_SUCCESS, .pFuncs = *pFuncs};
  nodesWalkSelectStmt(pSelect, clause, collectNonWindowAggFunc, &cxt);
  *pFuncs = cxt.pFuncs;
  if (TSDB_CODE_SUCCESS != cxt.errCode) {
    NODES_DESTORY_LIST(*pFuncs);
    return cxt.errCode;
  }
  if (NULL != *pFuncs) {
    if (pSelect->hasIndefiniteRowsFunc || pSelect->hasInterpFunc || pSelect->hasForecastFunc ||
        pSelect->hasGenericAnalysisFunc) {
      PLAN_ERR_RET(prunePassthroughFuncs(*pFuncs));
    }
    if (0 == LIST_LENGTH(*pFuncs)) {
      nodesDestroyList(*pFuncs);
      *pFuncs = NULL;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t appendLiftedCorrelationAggregates(const SSelectStmt* pSelect, SNodeList** ppExprs);

static int32_t appendSqlWindowPartitionKeys(SSelectStmt* pSelect, SNodeList** pFuncs) {
  if (!streamSelectHasWindowFunc(pSelect)) {
    return TSDB_CODE_SUCCESS;
  }

  // Carry outer partition keys to OVER without producing extra aggregate rows.
  SNode* pKey = NULL;
  FOREACH(pKey, pSelect->pPartitionByList) {
    SFunctionNode* pFunc = createGroupKeyAggFunc((SExprNode*)pKey);
    if (NULL == pFunc) {
      return terrno;
    }
    pFunc->ignoreResultRowCount = true;
    PLAN_ERR_RET(nodesListMakeStrictAppend(pFuncs, (SNode*)pFunc));
    SColumnNode* pCol = createColumnByExpr(NULL, &pFunc->node);
    if (NULL == pCol) {
      return terrno;
    }
    pCol->colType = COLUMN_TYPE_GROUP_KEY;
    nodesDestroyNode(pKey);
    REPLACE_NODE(pCol);
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t createAggLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  SNodeList* pAggFuncs = NULL;
  int32_t    code = collectNonWindowAggFuncs(pSelect, SQL_CLAUSE_GROUP_BY, &pAggFuncs);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (NULL == pAggFuncs && NULL == pSelect->pGroupByList) {
    return TSDB_CODE_SUCCESS;
  }

  SAggLogicNode* pAgg = NULL;
  code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_AGG, (SNode**)&pAgg);
  if (NULL == pAgg) {
    nodesDestroyList(pAggFuncs);
    return code;
  }

  bool winJoin = isWindowJoinStmt(pSelect);
  pAgg->hasLastRow = pSelect->hasLastRowFunc;
  pAgg->hasLast = pSelect->hasLastFunc;
  // Capture the owning SELECT before root-project rewrites move its hints.
  pAgg->concurrentLastScan = !getOptHint(pSelect->pHint,
                                       HINT_NO_CONCURRENT_LAST_SCAN);
  pAgg->hasTimeLineFunc = pSelect->hasTimeLineFunc;
  pAgg->hasGroupKeyOptimized = false;
  pAgg->onlyHasKeepOrderFunc = pSelect->onlyHasKeepOrderFunc;
  pAgg->node.groupAction = winJoin ? GROUP_ACTION_NONE : getGroupAction(pCxt, pSelect);
  pAgg->node.requireDataOrder = getRequireDataOrder(pAgg->hasTimeLineFunc, pSelect);
  pAgg->node.resultDataOrder = pAgg->onlyHasKeepOrderFunc ? pAgg->node.requireDataOrder : DATA_ORDER_LEVEL_NONE;
  pAgg->node.forceCreateNonBlockingOptr = winJoin ? true : false;

  // set grouyp keys, agg funcs and having conditions
  if (TSDB_CODE_SUCCESS == code) {
    TSWAP(pAgg->pAggFuncs, pAggFuncs);
  }

  // When TAIL coexists with TOP/BOTTOM in the same SELECT, include TAIL in the Agg node.
  // The IndefRows node is skipped when hasAggFuncs=true (set by TOP/BOTTOM), so TAIL must
  // be executed as an Agg function to get its output rows into the result block.
  if (TSDB_CODE_SUCCESS == code && pSelect->hasTailFunc && pSelect->hasMultiRowsFunc) {
    code = nodesCollectFuncs(pSelect, SQL_CLAUSE_GROUP_BY, NULL, isTailFuncById, &pAgg->pAggFuncs);
  }

  if (TSDB_CODE_SUCCESS == code && NULL == pSelect->pWindow) {
    code = appendLiftedCorrelationAggregates(pSelect, &pAgg->pAggFuncs);
  }
  if (TSDB_CODE_SUCCESS == code && NULL == pSelect->pWindow) {
    code = appendSqlWindowPartitionKeys(pSelect, &pAgg->pAggFuncs);
  }

  // rewrite the expression in subsequent clauses
  if (TSDB_CODE_SUCCESS == code && NULL != pAgg->pAggFuncs) {
    code = rewriteExprsForSelect(pAgg->pAggFuncs, pSelect, SQL_CLAUSE_GROUP_BY, NULL);
  }

  if (NULL != pSelect->pGroupByList) {
    code = nodesListDeduplicate(&pSelect->pGroupByList);
    if (TSDB_CODE_SUCCESS == code) {
      pAgg->pGroupKeys = NULL;
      code = nodesCloneList(pSelect->pGroupByList, &pAgg->pGroupKeys);
    }
  }

  // rewrite the expression in subsequent clauses
  SNodeList* pOutputGroupKeys = NULL;
  if (TSDB_CODE_SUCCESS == code) {
    code = rewriteExprsForSelect(pAgg->pGroupKeys, pSelect, SQL_CLAUSE_GROUP_BY, &pOutputGroupKeys);
  }

  if (TSDB_CODE_SUCCESS == code && NULL != pSelect->pHaving) {
    pAgg->node.pConditions = NULL;
    code = nodesCloneNode(pSelect->pHaving, &pAgg->node.pConditions);
  }

  if (TSDB_CODE_SUCCESS == code && NULL != pAgg->pAggFuncs) {
    code = createColumnByRewriteExprs(pAgg->pAggFuncs, &pAgg->node.pTargets);
  }

  if (TSDB_CODE_SUCCESS == code) {
    if (NULL != pOutputGroupKeys) {
      code = createColumnByRewriteExprs(pOutputGroupKeys, &pAgg->node.pTargets);
    } else if (NULL == pAgg->node.pTargets && NULL != pAgg->pGroupKeys) {
      code = createColumnByRewriteExprs(pAgg->pGroupKeys, &pAgg->node.pTargets);
    }
  }
  nodesDestroyList(pOutputGroupKeys);

  if (TSDB_CODE_SUCCESS == code && pSelect->implicitPartitionHaving &&
      (pSelect->hasLastFunc || planAggFuncsHasFirst(pAgg->pAggFuncs))) {
    SNode* pKey = NULL;
    SNode* pGroupKey = NULL;
    code = nodesMakeValueNodeFromInt64(1, &pKey);
    if (TSDB_CODE_SUCCESS == code) {
      code = createGroupingSetNode(pKey, &pGroupKey);
    }
    nodesDestroyNode(pKey);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListMakeStrictAppend(&pAgg->pGroupKeys, pGroupKey);
    } else {
      nodesDestroyNode(pGroupKey);
    }
  }

  pAgg->isGroupTb = pAgg->pGroupKeys ? keysHasTbname(pAgg->pGroupKeys) : 0;
  pAgg->isPartTb = pSelect->pPartitionByList ? keysHasTbname(pSelect->pPartitionByList) : 0;
  pAgg->hasGroup = pAgg->pGroupKeys || hasEffectivePartition(pSelect);

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = (SLogicNode*)pAgg;
  } else {
    nodesDestroyNode((SNode*)pAgg);
  }

  nodesDestroyList(pAggFuncs);
  return code;
}

typedef struct SCollectSqlWindowFuncsCxt {
  int32_t    errCode;
  SNodeList* pFuncs;
} SCollectSqlWindowFuncsCxt;

static bool isSqlWindowFunctionNode(SFunctionNode* pFunc) {
  return NULL != pFunc->pOver &&
         (fmIsSqlWindowFunc(pFunc->functionName) || fmCanUseAsSqlWindowAgg(pFunc->functionName));
}

static EDealRes collectSqlWindowFunc(SNode* pNode, void* pContext) {
  SCollectSqlWindowFuncsCxt* pCxt = (SCollectSqlWindowFuncsCxt*)pContext;
  if (QUERY_NODE_FUNCTION != nodeType(pNode) || !isSqlWindowFunctionNode((SFunctionNode*)pNode)) {
    return DEAL_RES_CONTINUE;
  }

  SNode* pFunc = NULL;
  FOREACH(pFunc, pCxt->pFuncs) {
    if (nodesEqualNode(pFunc, pNode)) {
      return DEAL_RES_IGNORE_CHILD;
    }
  }

  SNode* pNew = NULL;
  pCxt->errCode = nodesCloneNode(pNode, &pNew);
  if (TSDB_CODE_SUCCESS == pCxt->errCode) {
    pCxt->errCode = nodesListStrictAppend(pCxt->pFuncs, pNew);
  }
  return TSDB_CODE_SUCCESS == pCxt->errCode ? DEAL_RES_IGNORE_CHILD : DEAL_RES_ERROR;
}

static int32_t collectSqlWindowFuncsFromExprs(SNodeList* pExprs, SNodeList* pFuncs) {
  SCollectSqlWindowFuncsCxt cxt = {.errCode = TSDB_CODE_SUCCESS, .pFuncs = pFuncs};
  nodesWalkExprs(pExprs, collectSqlWindowFunc, &cxt);
  return cxt.errCode;
}

static int32_t collectSqlWindowFuncs(SSelectStmt* pSelect, SNodeList** pFuncs) {
  SNodeList* pList = NULL;
  PLAN_ERR_RET(nodesMakeList(&pList));

  int32_t code = collectSqlWindowFuncsFromExprs(pSelect->pProjectionList, pList);
  if (TSDB_CODE_SUCCESS == code) {
    code = collectSqlWindowFuncsFromExprs(pSelect->pOrderByList, pList);
  }
  if (TSDB_CODE_SUCCESS == code && LIST_LENGTH(pList) > 0) {
    *pFuncs = pList;
  } else {
    nodesDestroyList(pList);
  }
  return code;
}

static int32_t appendWindowSortKeyExprs(SNodeList** pSortKeys, SNodeList* pExprs, int32_t numQueryKeys) {
  SNode* pExpr = NULL;
  FOREACH(pExpr, pExprs) {
    SOrderByExprNode* pKey = NULL;
    PLAN_ERR_RET(nodesMakeNode(QUERY_NODE_ORDER_BY_EXPR, (SNode**)&pKey));
    pKey->order = ORDER_ASC;
    pKey->nullOrder = NULL_ORDER_DEFAULT;
    pKey->isWindowKey = true;
    pKey->isQueryPartitionKey = numQueryKeys-- > 0;
    int32_t code = nodesCloneNode(pExpr, &pKey->pExpr);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListMakeStrictAppend(pSortKeys, (SNode*)pKey);
    }
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode((SNode*)pKey);
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t cloneWindowOrderKeys(SNodeList* pSrc, SNodeList** pDst) {
  SNode* pKey = NULL;
  FOREACH(pKey, pSrc) {
    SNode* pNew = NULL;
    PLAN_ERR_RET(nodesCloneNode(pKey, &pNew));
    ((SOrderByExprNode*)pNew)->isWindowKey = true;
    PLAN_ERR_RET(nodesListMakeStrictAppend(pDst, pNew));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t createSqlWindowSortLogicNode(SWindowFuncLogicNode* pWindow, SLogicNode* pInput,
                                            SLogicNode** pLogicNode) {
  SSortLogicNode* pSort = NULL;
  PLAN_ERR_RET(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SORT, (SNode**)&pSort));

  int32_t code = appendWindowSortKeyExprs(&pSort->pSortKeys, pWindow->pPartitionKeys,
                                          LIST_LENGTH(pWindow->pPartitionKeys) - pWindow->numValuePartitionKeys);
  if (TSDB_CODE_SUCCESS == code) {
    code = cloneWindowOrderKeys(pWindow->pOrderKeys, &pSort->pSortKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCloneList(pInput->pTargets, &pSort->node.pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByRewriteExprs(pSort->pSortKeys, &pSort->node.pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    pSort->node.groupAction = GROUP_ACTION_CLEAR;
    pSort->node.requireDataOrder = DATA_ORDER_LEVEL_NONE;
    pSort->node.resultDataOrder = DATA_ORDER_LEVEL_NONE;
    *pLogicNode = (SLogicNode*)pSort;
  } else {
    nodesDestroyNode((SNode*)pSort);
  }
  return code;
}

static bool windowNodeListEqual(SNodeList* pLeft, SNodeList* pRight) {
  if (pLeft == pRight) {
    return true;
  }
  if (LIST_LENGTH(pLeft) != LIST_LENGTH(pRight)) {
    return false;
  }
  SNode *pLeftNode = NULL, *pRightNode = NULL;
  FORBOTH(pLeftNode, pLeft, pRightNode, pRight) {
    if (!nodesEqualNode(pLeftNode, pRightNode)) {
      return false;
    }
  }
  return true;
}

static bool windowColumnEqual(const SColumnNode* pLeft, const SColumnNode* pRight) {
  return 0 == strcmp(pLeft->dbName, pRight->dbName) && 0 == strcmp(pLeft->tableName, pRight->tableName) &&
         0 == strcmp(pLeft->tableAlias, pRight->tableAlias) && 0 == strcmp(pLeft->colName, pRight->colName);
}

static bool windowOrderExprEqual(SNode* pLeft, SNode* pRight) {
  if (nodeType(pLeft) != nodeType(pRight)) {
    return false;
  }
  if (QUERY_NODE_COLUMN == nodeType(pLeft)) {
    return windowColumnEqual((SColumnNode*)pLeft, (SColumnNode*)pRight);
  }
  return nodesEqualNode(pLeft, pRight);
}

static bool windowOrderKeyEqual(const SOrderByExprNode* pLeft, const SOrderByExprNode* pRight) {
  return pLeft->order == pRight->order && pLeft->nullOrder == pRight->nullOrder &&
         windowOrderExprEqual(pLeft->pExpr, pRight->pExpr);
}

static bool windowOrderKeyListEqual(SNodeList* pLeft, SNodeList* pRight) {
  if (pLeft == pRight) {
    return true;
  }
  if (LIST_LENGTH(pLeft) != LIST_LENGTH(pRight)) {
    return false;
  }
  SNode *pLeftNode = NULL, *pRightNode = NULL;
  FORBOTH(pLeftNode, pLeft, pRightNode, pRight) {
    if (QUERY_NODE_ORDER_BY_EXPR != nodeType(pLeftNode) || QUERY_NODE_ORDER_BY_EXPR != nodeType(pRightNode) ||
        !windowOrderKeyEqual((SOrderByExprNode*)pLeftNode, (SOrderByExprNode*)pRightNode)) {
      return false;
    }
  }
  return true;
}

static bool windowSpecEqualToFunc(const SWindowFuncLogicNode* pWindow, const SFunctionNode* pFunc) {
  if (NULL == pFunc->pOver || QUERY_NODE_SQL_WINDOW_SPEC != nodeType(pFunc->pOver)) {
    return false;
  }
  const SWindowSpecNode* pSpec = (const SWindowSpecNode*)pFunc->pOver;
  return nodesEqualNode((SNode*)pWindow->pFrame, pSpec->pFrame) &&
         windowNodeListEqual(pWindow->pPartitionKeys, pSpec->pPartitionByList) &&
         windowOrderKeyListEqual(pWindow->pOrderKeys, pSpec->pOrderByList);
}

static int32_t appendFuncToWindow(SWindowFuncLogicNode* pWindow, SNode* pFunc) {
  SNode* pNew = NULL;
  PLAN_ERR_RET(nodesCloneNode(pFunc, &pNew));
  return nodesListMakeStrictAppend(&pWindow->pFuncs, pNew);
}

static void clearWindowFuncOverSpecs(SWindowFuncLogicNode* pWindow) {
  SNode* pNode = NULL;
  FOREACH(pNode, pWindow->pFuncs) {
    if (QUERY_NODE_FUNCTION == nodeType(pNode)) {
      SFunctionNode* pFunc = (SFunctionNode*)pNode;
      nodesDestroyNode(pFunc->pOver);
      pFunc->pOver = NULL;
    }
  }
}

typedef struct SRewriteSqlWindowFuncCxt {
  const char* pStmtName;
  int32_t     errCode;
} SRewriteSqlWindowFuncCxt;

static EDealRes rewriteSqlWindowFunc(SNode** pNode, void* pContext) {
  SRewriteSqlWindowFuncCxt* pCxt = (SRewriteSqlWindowFuncCxt*)pContext;
  if (QUERY_NODE_FUNCTION != nodeType(*pNode) || !isSqlWindowFunctionNode((SFunctionNode*)*pNode)) {
    return DEAL_RES_CONTINUE;
  }

  SColumnNode* pCol = createColumnByExpr(pCxt->pStmtName, (SExprNode*)*pNode);
  if (NULL == pCol) {
    pCxt->errCode = terrno;
    return DEAL_RES_ERROR;
  }
  tstrncpy(pCol->node.aliasName, ((SExprNode*)*pNode)->aliasName, TSDB_COL_NAME_LEN);
  nodesDestroyNode(*pNode);
  *pNode = (SNode*)pCol;
  return DEAL_RES_IGNORE_CHILD;
}

static int32_t rewriteSqlWindowFuncsForSelect(SSelectStmt* pSelect) {
  SRewriteSqlWindowFuncCxt cxt = {.pStmtName = pSelect->stmtName, .errCode = TSDB_CODE_SUCCESS};
  nodesRewriteExprs(pSelect->pProjectionList, rewriteSqlWindowFunc, &cxt);
  if (TSDB_CODE_SUCCESS == cxt.errCode) {
    nodesRewriteExprs(pSelect->pOrderByList, rewriteSqlWindowFunc, &cxt);
  }
  return cxt.errCode;
}

static int32_t makeSqlWindowFuncLogicNode(SFunctionNode* pFunc, SWindowFuncLogicNode** pWindow) {
  SWindowSpecNode*      pSpec = (SWindowSpecNode*)pFunc->pOver;
  SWindowFuncLogicNode* pNode = NULL;
  PLAN_ERR_RET(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_WINDOW_FUNC, (SNode**)&pNode));

  int32_t code = nodesCloneList(pSpec->pPartitionByList, &pNode->pPartitionKeys);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCloneList(pSpec->pOrderByList, &pNode->pOrderKeys);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCloneNode(pSpec->pFrame, &pNode->pFrame);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = appendFuncToWindow(pNode, (SNode*)pFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    pNode->node.groupAction = GROUP_ACTION_CLEAR;
    pNode->node.requireDataOrder = DATA_ORDER_LEVEL_NONE;
    pNode->node.resultDataOrder = DATA_ORDER_LEVEL_NONE;
    *pWindow = pNode;
  } else {
    nodesDestroyNode((SNode*)pNode);
  }
  return code;
}

static int32_t groupSqlWindowFuncs(SNodeList* pFuncs, SNodeList** pWindows) {
  SNode* pNode = NULL;
  FOREACH(pNode, pFuncs) {
    SFunctionNode* pFunc = (SFunctionNode*)pNode;
    bool           found = false;
    SNode*         pWinNode = NULL;
    FOREACH(pWinNode, *pWindows) {
      SWindowFuncLogicNode* pWindow = (SWindowFuncLogicNode*)pWinNode;
      if (windowSpecEqualToFunc(pWindow, pFunc)) {
        PLAN_ERR_RET(appendFuncToWindow(pWindow, pNode));
        found = true;
        break;
      }
    }
    if (!found) {
      SWindowFuncLogicNode* pWindow = NULL;
      PLAN_ERR_RET(makeSqlWindowFuncLogicNode(pFunc, &pWindow));
      PLAN_ERR_RET(nodesListMakeStrictAppend(pWindows, (SNode*)pWindow));
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t createSqlWindowFuncLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SLogicNode** pRoot) {
  SNodeList* pFuncs = NULL;
  SNodeList* pWindows = NULL;
  int32_t    code = collectSqlWindowFuncs(pSelect, &pFuncs);
  if (TSDB_CODE_SUCCESS == code && NULL != pFuncs) {
    code = groupSqlWindowFuncs(pFuncs, &pWindows);
  }
  if (TSDB_CODE_SUCCESS == code) {
    SNode* pWinNode = NULL;
    WHERE_EACH(pWinNode, pWindows) {
      SWindowFuncLogicNode* pWindow = (SWindowFuncLogicNode*)pWinNode;
      SLogicNode*           pSort = NULL;
      // Query partitions are the outer boundary of every OVER partition. Add
      // them after grouping functions so shared window specifications still match.
      SNodeList* pPartitionKeys = NULL;
      pWindow->numValuePartitionKeys = LIST_LENGTH(pWindow->pPartitionKeys);
      PLAN_ERR_JRET(nodesCloneList(pSelect->pPartitionByList, &pPartitionKeys));
      if (NULL != pPartitionKeys) {
        if (NULL != pWindow->pPartitionKeys) {
          code = nodesListAppendList(pPartitionKeys, pWindow->pPartitionKeys);
          if (TSDB_CODE_SUCCESS != code) {
            nodesDestroyList(pPartitionKeys);
            goto _return;
          }
        }
        pWindow->pPartitionKeys = pPartitionKeys;
      }
      PLAN_ERR_JRET(createSqlWindowSortLogicNode(pWindow, *pRoot, &pSort));
      pSort->precision = pSelect->precision;
      PLAN_ERR_JRET(pushLogicNode(pCxt, pRoot, pSort));

      // Compare the key values used by the sort, including non-deterministic expressions.
      if (NULL != pWindow->pPartitionKeys) {
        pPartitionKeys = NULL;
        PLAN_ERR_JRET(createColumnByRewriteExprs(pWindow->pPartitionKeys, &pPartitionKeys));
        nodesDestroyList(pWindow->pPartitionKeys);
        pWindow->pPartitionKeys = pPartitionKeys;
      }
      SNode* pOrderKey = NULL;
      FOREACH(pOrderKey, pWindow->pOrderKeys) {
        SOrderByExprNode* pKey = (SOrderByExprNode*)pOrderKey;
        pKey->isWindowKey = true;
        if (QUERY_NODE_COLUMN != nodeType(pKey->pExpr)) {
          SColumnNode* pCol = createColumnByExpr(NULL, (SExprNode*)pKey->pExpr);
          if (NULL == pCol) {
            PLAN_ERR_JRET(terrno);
          }
          nodesDestroyNode(pKey->pExpr);
          pKey->pExpr = (SNode*)pCol;
        }
      }
      pWindow->node.precision = pSelect->precision;
      PLAN_ERR_JRET(rewriteExprsForSelect(pWindow->pFuncs, pSelect, SQL_CLAUSE_SELECT, NULL));
      PLAN_ERR_JRET(rewriteSqlWindowFuncsForSelect(pSelect));
      clearWindowFuncOverSpecs(pWindow);
      PLAN_ERR_JRET(nodesCloneList((*pRoot)->pTargets, &pWindow->node.pTargets));
      PLAN_ERR_JRET(createColumnByRewriteExprs(pWindow->pFuncs, &pWindow->node.pTargets));
      PLAN_ERR_JRET(pushLogicNode(pCxt, pRoot, (SLogicNode*)pWindow));
      pCxt->pCurrRoot = (SLogicNode*)pWindow;
      WHERE_NEXT;
    }
    nodesClearList(pWindows);
    pWindows = NULL;
  }

_return:
  nodesDestroyList(pFuncs);
  nodesDestroyList(pWindows);
  return code;
}

static int32_t createIndefRowsFuncLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  if (!pSelect->hasIndefiniteRowsFunc || pSelect->hasAggFuncs || NULL != pSelect->pWindow) {
    return TSDB_CODE_SUCCESS;
  }

  SIndefRowsFuncLogicNode* pIdfRowsFunc = NULL;
  int32_t                  code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC, (SNode**)&pIdfRowsFunc);
  if (NULL == pIdfRowsFunc) {
    return code;
  }

  pIdfRowsFunc->isTailFunc = pSelect->hasTailFunc;
  pIdfRowsFunc->isUniqueFunc = pSelect->hasUniqueFunc;
  pIdfRowsFunc->isTimeLineFunc = pSelect->hasTimeLineFunc;
  pIdfRowsFunc->node.groupAction = getGroupAction(pCxt, pSelect);
  pIdfRowsFunc->node.requireDataOrder = getRequireDataOrder(pIdfRowsFunc->isTimeLineFunc, pSelect);
  pIdfRowsFunc->node.resultDataOrder = pIdfRowsFunc->node.requireDataOrder;

  // indefinite rows functions and _select_values functions
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCollectFuncs(pSelect, SQL_CLAUSE_SELECT, NULL, fmIsVectorFunc, &pIdfRowsFunc->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = rewriteExprsForSelect(pIdfRowsFunc->pFuncs, pSelect, SQL_CLAUSE_SELECT, NULL);
  }

  // set the output
  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByRewriteExprs(pIdfRowsFunc->pFuncs, &pIdfRowsFunc->node.pTargets);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = (SLogicNode*)pIdfRowsFunc;
  } else {
    nodesDestroyNode((SNode*)pIdfRowsFunc);
  }

  return code;
}

static bool isInterpFunc(int32_t funcId) {
  return fmIsInterpFunc(funcId) || fmIsInterpPseudoColumnFunc(funcId) || fmIsGroupKeyFunc(funcId) ||
         fmisSelectGroupConstValueFunc(funcId);
}

static int8_t getInterpTimelineSource(SNode* pTimeSeries) {
  if (NULL == pTimeSeries) {
    return TIME_LINE_SOURCE_UNSPECIFIED;
  }

  if (isPrimaryKeyImpl(pTimeSeries)) {
    return TIME_LINE_SOURCE_PRIMARY_TS;
  }

  if (QUERY_NODE_COLUMN == nodeType(pTimeSeries)) {
    SColumnNode* pCol = (SColumnNode*)pTimeSeries;
    if (pCol->isPrimTs || pCol->colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
      return TIME_LINE_SOURCE_PRIMARY_TS;
    }
  }

  return TIME_LINE_SOURCE_DEGRADED_TS;
}

static int32_t createInterpFuncLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  if (!pSelect->hasInterpFunc) {
    return TSDB_CODE_SUCCESS;
  }

  SInterpFuncLogicNode* pInterpFunc = NULL;
  int32_t               code = TSDB_CODE_SUCCESS;

  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_INTERP_FUNC, (SNode**)&pInterpFunc));

  pInterpFunc->node.groupAction = getGroupAction(pCxt, pSelect);
  pInterpFunc->node.requireDataOrder = getRequireDataOrder(true, pSelect);
  pInterpFunc->node.resultDataOrder = pInterpFunc->node.requireDataOrder;

  // interp functions and _group_key functions
  PLAN_ERR_JRET(nodesCollectFuncs(pSelect, SQL_CLAUSE_SELECT, NULL, isInterpFunc, &pInterpFunc->pFuncs));
  PLAN_ERR_JRET(appendSqlWindowPartitionKeys(pSelect, &pInterpFunc->pFuncs));

  PLAN_ERR_JRET(rewriteExprsForSelect(pInterpFunc->pFuncs, pSelect, SQL_CLAUSE_SELECT, NULL));

  if (NULL != pSelect->pFill) {
    SFillNode* pFill = (SFillNode*)pSelect->pFill;
    pInterpFunc->timeRange = pFill->timeRange;
    TSWAP(pInterpFunc->pTimeRange, pFill->pTimeRange);    
    pInterpFunc->fillMode = pFill->mode;
    pInterpFunc->pTimeSeries = NULL;
    PLAN_ERR_JRET(nodesCloneNode(pFill->pWStartTs, &pInterpFunc->pTimeSeries));
    pInterpFunc->timelineSource = getInterpTimelineSource(pFill->pWStartTs);
    PLAN_ERR_JRET(nodesCloneNode(pFill->pValues, &pInterpFunc->pFillValues));
    if (NULL != pFill->pSurroundingTime &&
        nodeType(pFill->pSurroundingTime) == QUERY_NODE_VALUE) {
      SValueNode* pSurroundingTime = (SValueNode*)pFill->pSurroundingTime;
      pInterpFunc->surroundingTime = pSurroundingTime->datum.i;
    }
  }

  if (NULL != pSelect->pEvery) {
    pInterpFunc->interval = ((SValueNode*)pSelect->pEvery)->datum.i;
    pInterpFunc->intervalUnit = ((SValueNode*)pSelect->pEvery)->unit;
    pInterpFunc->precision = pSelect->precision;
  }

  /*
   * Propagate the session timezone so EVERY calendar units (d/w) advance
   * by calendar days/weeks (DST-aware), matching INTERVAL; EVERY(24h) keeps
   * fixed-duration semantics.
   */
  pInterpFunc->timezone = pCxt->pPlanCxt->timezone;
  tstrncpy(pInterpFunc->timezoneName, pCxt->pPlanCxt->timezoneName,
           sizeof(pInterpFunc->timezoneName));

  if (pSelect->pRangeAround) {
    SNode* pRangeInterval = ((SRangeAroundNode*)pSelect->pRangeAround)->pInterval;
    if (!pRangeInterval || nodeType(pRangeInterval) != QUERY_NODE_VALUE) {
      planError("%s failed at line %d since range interval is invalid", __func__, __LINE__);
      PLAN_ERR_JRET(TSDB_CODE_PLAN_INTERNAL_ERROR);
    } else {
      pInterpFunc->surroundingTime = ((SValueNode*)pRangeInterval)->datum.i;
    }
  }


  // set the output
  PLAN_ERR_JRET(createColumnByRewriteExprs(pInterpFunc->pFuncs, &pInterpFunc->node.pTargets));

  *pLogicNode = (SLogicNode*)pInterpFunc;
  return code;

_return:
  planError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
  nodesDestroyNode((SNode*)pInterpFunc);
  return code;
}

static bool isForecastFunc(int32_t funcId) {
  return fmIsForecastFunc(funcId) || fmIsAnalysisPseudoColumnFunc(funcId) || fmIsGroupKeyFunc(funcId) ||
         fmisSelectGroupConstValueFunc(funcId);
}

static int32_t createForecastFuncLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  if (!pSelect->hasForecastFunc) {
    return TSDB_CODE_SUCCESS;
  }

  SForecastFuncLogicNode* pForecastFunc = NULL;
  int32_t                 code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_FORECAST_FUNC, (SNode**)&pForecastFunc);
  if (NULL == pForecastFunc) {
    return code;
  }

  pForecastFunc->node.groupAction = getGroupAction(pCxt, pSelect);
  pForecastFunc->node.requireDataOrder = getRequireDataOrder(true, pSelect);
  pForecastFunc->node.resultDataOrder = pForecastFunc->node.requireDataOrder;

  // interp functions and _group_key functions
  code = nodesCollectFuncs(pSelect, SQL_CLAUSE_SELECT, NULL, isForecastFunc, &pForecastFunc->pFuncs);
  if (TSDB_CODE_SUCCESS == code) {
    code = appendSqlWindowPartitionKeys(pSelect, &pForecastFunc->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = rewriteExprsForSelect(pForecastFunc->pFuncs, pSelect, SQL_CLAUSE_SELECT, NULL);
  }

  // set the output
  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByRewriteExprs(pForecastFunc->pFuncs, &pForecastFunc->node.pTargets);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = (SLogicNode*)pForecastFunc;
  } else {
    nodesDestroyNode((SNode*)pForecastFunc);
  }

  return code;
}

static bool isGenericAnalysisFunc(int32_t funcId) {
  return fmIsImputationCorrelationFunc(funcId) || fmIsGroupKeyFunc(funcId) || fmisSelectGroupConstValueFunc(funcId) ||
         fmIsAnalysisPseudoColumnFunc(funcId);
}

static int32_t createGenericAnalysisLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  if (!pSelect->hasGenericAnalysisFunc) {
    return TSDB_CODE_SUCCESS;
  }

  SGenericAnalysisLogicNode * pFunc = NULL;
  int32_t                 code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_ANALYSIS_FUNC, (SNode**)&pFunc);
  if (NULL == pFunc) {
    return code;
  }

  pFunc->node.groupAction = getGroupAction(pCxt, pSelect);
  pFunc->node.requireDataOrder = getRequireDataOrder(true, pSelect);
  pFunc->node.resultDataOrder = pFunc->node.requireDataOrder;

  // interp functions and _group_key functions
  code = nodesCollectFuncs(pSelect, SQL_CLAUSE_SELECT, NULL, isGenericAnalysisFunc, &pFunc->pFuncs);
  if (TSDB_CODE_SUCCESS == code) {
    code = appendSqlWindowPartitionKeys(pSelect, &pFunc->pFuncs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = rewriteExprsForSelect(pFunc->pFuncs, pSelect, SQL_CLAUSE_SELECT, NULL);
  }

  // set the output
  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByRewriteExprs(pFunc->pFuncs, &pFunc->node.pTargets);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = (SLogicNode*)pFunc;
  } else {
    nodesDestroyNode((SNode*)pFunc);
  }

  return code;
}

static int32_t createWindowLogicNodeHandleHaving(SSelectStmt* pSelect, SWindowLogicNode* pWindow) {
  int32_t    code = TSDB_CODE_SUCCESS;
  SNode*     pClone = NULL;
  SNodeList* pCondCols = NULL;

  PLAN_ERR_JRET(nodesCollectColumnsFromNode(pSelect->pHaving, NULL, COLLECT_COL_TYPE_ALL, &pCondCols));
  if (pCondCols != NULL) {
    SNode* pCondCol = NULL;
    FOREACH(pCondCol, pCondCols) {
      bool found = false;
      SNode* pProjNode = NULL;
      if (pWindow->pProjs != NULL) {
        FOREACH(pProjNode, pWindow->pProjs) {
          if (nodesEqualNode(pProjNode, pCondCol)) {
            found = true;
            break;
          }
        }
      }
      if (!found) {
        PLAN_ERR_JRET(nodesCloneNode(pCondCol, &pClone));
        PLAN_ERR_JRET(nodesListMakeStrictAppend(&pWindow->pProjs, pClone));
        pClone = NULL;
      }
    }
    NODES_DESTORY_LIST(pCondCols);
  }
  return code;

_return:
  planError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
  nodesDestroyNode(pClone);
  nodesDestroyList(pCondCols);
  return code;
}

static int32_t createWindowLogicNodeHandleSubquery(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SWindowLogicNode* pWindow) {
  int32_t code = TSDB_CODE_SUCCESS;
  bool    hasNamedExpr = false;
  SNode*  pClone = NULL;
  SNode*  pProj = NULL;
  FOREACH(pProj, pSelect->pProjectionList) {
    if (nodeType(pProj) == QUERY_NODE_COLUMN || ((SExprNode*)pProj)->aliasName[0] != '\0') {
      hasNamedExpr = true;
      break;
    }
  }

  if (hasNamedExpr || !pSelect->isSubquery) {
    PLAN_ERR_JRET(nodesCloneList(pSelect->pProjectionList, &pWindow->pProjs));
  } else {
    // pProjectionList is degenerate (pruned by outer query)  -  use child's first target
    // as minimal projection to ensure window produces output rows
    SNode* pFirstTarget = nodesListGetNode(pCxt->pCurrRoot->pTargets, 0);
    if (pFirstTarget != NULL) {
      PLAN_ERR_JRET(nodesCloneNode(pFirstTarget, &pClone));
      PLAN_ERR_JRET(nodesListMakeStrictAppend(&pWindow->pProjs, pClone));
      pClone = NULL;
    }
  }
  return code;

_return:
  planError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
  nodesDestroyNode(pClone);
  return code;
}

static int32_t appendLiftedCorrelationAggregates(const SSelectStmt* pSelect, SNodeList** ppExprs) {
  int32_t code = TSDB_CODE_SUCCESS;
  SNode*  pClone = NULL;
  SNode*  pBindingExpr = NULL;
  FOREACH(pBindingExpr, pSelect->pProjectionBindList) {
    const char* pAlias = ((SExprNode*)pBindingExpr)->aliasName;
    if (0 != strncmp(pAlias, "__corr_agg_", sizeof("__corr_agg_") - 1)) {
      continue;
    }
    bool found = false;
    SNode* pExpr = NULL;
    FOREACH(pExpr, *ppExprs) {
      if (0 == strcmp(((SExprNode*)pExpr)->aliasName, pAlias)) {
        found = true;
        break;
      }
    }
    if (found) {
      continue;
    }
    PLAN_ERR_JRET(nodesCloneNode(pBindingExpr, &pClone));
    PLAN_ERR_JRET(nodesListMakeStrictAppend(ppExprs, pClone));
    pClone = NULL;
  }
  return code;

_return:
  planError("%s failed since %s", __func__, tstrerror(code));
  nodesDestroyNode(pClone);
  return code;
}

static int32_t createWindowLogicNodeFinalize(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SWindowLogicNode* pWindow,
                                             SLogicNode** pLogicNode) {
  int32_t code = TSDB_CODE_SUCCESS;
  // When INTERVAL+FILL is used, HAVING must be applied AFTER fill rows are
  // inserted (i.e. on the fill logic node, not here).  The fill logic node
  // clones pSelect->pHaving into pFill->node.pConditions unconditionally.
  // Applying it here as well would double-filter and produce wrong results
  // (e.g. HAVING count(*) > 0 would discard fill-generated NULL rows before
  // the fill node can see them, defeating the purpose of FILL).
  bool havingHandledByFill =
      pSelect->pWindow != NULL && nodeType(pSelect->pWindow) == QUERY_NODE_INTERVAL_WINDOW &&
      ((SIntervalWindowNode*)pSelect->pWindow)->pFill != NULL;

  pWindow->node.precision = pSelect->precision;
  pWindow->node.inputTsOrder = ORDER_UNKNOWN;
  pWindow->node.outputTsOrder = ORDER_ASC;
  pWindow->indefRowsFunc = (int8_t)(pSelect->hasIndefiniteRowsFunc || pSelect->hasScalarExpr);

  bool projectionMode = true;
  if (pSelect->hasScalarExpr) {
    projectionMode = true;
  } else {
    projectionMode = false;
    PLAN_ERR_JRET(nodesCollectFuncs(pSelect, SQL_CLAUSE_WINDOW, NULL,
                                    pSelect->hasIndefiniteRowsFunc ? fmIsWindowIndefRowsFunc : fmIsWindowClauseFunc,
                                    &pWindow->pFuncs));
  }

  if (projectionMode) {
    // When used as subquery, the outer query may prune pProjectionList to contain only
    // unnamed VALUE placeholders (e.g., SELECT count(*) FROM (subquery)). In that case,
    // use the child node's first target (primary key) as a minimal projection to ensure
    // the window operator still produces output rows.
    PLAN_ERR_JRET(createWindowLogicNodeHandleSubquery(pCxt, pSelect, pWindow));
    PLAN_ERR_JRET(appendLiftedCorrelationAggregates(pSelect, &pWindow->pProjs));
    if (streamSelectHasWindowFunc(pSelect)) {
      // Scalar windows carry partition expressions as projections, not aggregates.
      SNode* pKey = NULL;
      FOREACH(pKey, pSelect->pPartitionByList) {
        SNode* pClone = NULL;
        PLAN_ERR_JRET(nodesCloneNode(pKey, &pClone));
        PLAN_ERR_JRET(nodesListMakeStrictAppend(&pWindow->pProjs, pClone));
      }
      PLAN_ERR_JRET(rewriteExprs(pWindow->pProjs, pSelect->pPartitionByList));
      FOREACH(pKey, pSelect->pPartitionByList) {
        // FILL must preserve the materialized key on generated rows.
        ((SColumnNode*)pKey)->colType = COLUMN_TYPE_GROUP_KEY;
      }
    }

    // Ensure columns referenced in HAVING are in pProjs BEFORE rewrite/targets
    // creation so they go through rewriteExprsForSelect and appear in pTargets.
    // Without this, tag columns only in HAVING (not in SELECT) cause
    // "slot key not found" during setConditionsSlotId.
    if (NULL != pSelect->pHaving && !havingHandledByFill) {
      PLAN_ERR_JRET(createWindowLogicNodeHandleHaving(pSelect, pWindow));
    }

    PLAN_ERR_JRET(rewriteExprsForSelect(pWindow->pProjs, pSelect, SQL_CLAUSE_WINDOW, NULL));
    PLAN_ERR_JRET(createColumnByRewriteExprs(pWindow->pProjs, &pWindow->node.pTargets));
  } else {
    // Existing function-collection path
    PLAN_ERR_JRET(appendLiftedCorrelationAggregates(pSelect, &pWindow->pFuncs));
    PLAN_ERR_JRET(appendSqlWindowPartitionKeys(pSelect, &pWindow->pFuncs));
    PLAN_ERR_JRET(rewriteExprsForSelect(pWindow->pFuncs, pSelect, SQL_CLAUSE_WINDOW, NULL));
    PLAN_ERR_JRET(createColumnByRewriteExprs(pWindow->pFuncs, &pWindow->node.pTargets));
  }

  if (NULL != pSelect->pHaving && !havingHandledByFill) {
    PLAN_ERR_JRET(nodesCloneNode(pSelect->pHaving, &pWindow->node.pConditions));
  }

  pSelect->hasAggFuncs = false;
  pSelect->hasIndefiniteRowsFunc = false;
  *pLogicNode = (SLogicNode*)pWindow;

  return code;
_return:
  planError("%s failed at line %d since %s", __func__, __LINE__, tstrerror(code));
  nodesDestroyNode((SNode*)pWindow);
  return code;
}

static EDealRes extWindowNeedFillImpl(SNode* pNode, void* pContext) {
  if (QUERY_NODE_FUNCTION == nodeType(pNode) &&
      (fmIsAggFunc(((SFunctionNode*)pNode)->funcId) || isInterpFunc(((SFunctionNode*)pNode)->funcId) ||
       fmIsIndefiniteRowsFunc(((SFunctionNode*)pNode)->funcId)) &&
      FUNCTION_TYPE_GROUP_KEY != ((SFunctionNode*)pNode)->funcType &&
      FUNCTION_TYPE_GROUP_CONST_VALUE != ((SFunctionNode*)pNode)->funcType) {
    *(bool*)pContext = true;
    return DEAL_RES_END;
  }

  return DEAL_RES_CONTINUE;
}

static bool extWindowProjectionNeedsFill(SNode* pNode) {
  SNode* pExpr = (QUERY_NODE_TARGET == nodeType(pNode)) ? ((STargetNode*)pNode)->pExpr : pNode;
  if (NULL == pExpr) {
    return false;
  }

  bool needFill = false;
  nodesWalkExpr(pExpr, extWindowNeedFillImpl, &needFill);
  return needFill;
}

static bool extWindowIsDirectFillProjection(SNode* pNode) {
  SNode* pExpr = (QUERY_NODE_TARGET == nodeType(pNode)) ? ((STargetNode*)pNode)->pExpr : pNode;
  if (NULL == pExpr || QUERY_NODE_FUNCTION != nodeType(pExpr)) {
    return false;
  }

  SFunctionNode* pFunc = (SFunctionNode*)pExpr;
  return (fmIsAggFunc(pFunc->funcId) || isInterpFunc(pFunc->funcId) || fmIsIndefiniteRowsFunc(pFunc->funcId)) &&
         FUNCTION_TYPE_GROUP_KEY != pFunc->funcType && FUNCTION_TYPE_GROUP_CONST_VALUE != pFunc->funcType;
}

static bool extWindowNeedProjOutputsForFill(SSelectStmt* pSelect, const SWindowLogicNode* pWindow) {
  if (NULL == pSelect || NULL == pSelect->pProjectionList || NULL == pWindow ||
      (FILL_MODE_VALUE != pWindow->extFill.mode && FILL_MODE_VALUE_F != pWindow->extFill.mode)) {
    return false;
  }

  SNode* pProj = NULL;
  FOREACH(pProj, pSelect->pProjectionList) {
    bool needFill = extWindowProjectionNeedsFill(pProj);
    bool directFill = extWindowIsDirectFillProjection(pProj);
    if (needFill && !directFill) {
      return true;
    }
  }

  return false;
}

typedef struct {
  bool hasFillCol;
} SExtWindowFillProjCtx;

static EDealRes extWindowNeedFinalFillExprImpl(SNode* pNode, void* pContext) {
  if (QUERY_NODE_COLUMN != nodeType(pNode)) {
    return DEAL_RES_CONTINUE;
  }

  SColumnNode* pCol = (SColumnNode*)pNode;
  if (COLUMN_TYPE_WINDOW_START == pCol->colType || COLUMN_TYPE_WINDOW_END == pCol->colType ||
      COLUMN_TYPE_WINDOW_DURATION == pCol->colType || COLUMN_TYPE_IS_WINDOW_FILLED == pCol->colType ||
      COLUMN_TYPE_GROUP_KEY == pCol->colType || COLUMN_TYPE_TBNAME == pCol->colType || COLUMN_TYPE_TAG == pCol->colType) {
    return DEAL_RES_CONTINUE;
  }

  ((SExtWindowFillProjCtx*)pContext)->hasFillCol = true;
  return DEAL_RES_END;
}

static bool extWindowProjectionNeedsFinalFill(SNode* pNode) {
  SNode* pExpr = (QUERY_NODE_TARGET == nodeType(pNode)) ? ((STargetNode*)pNode)->pExpr : pNode;
  if (NULL == pExpr) {
    return false;
  }

  SExtWindowFillProjCtx cxt = {.hasFillCol = false};
  nodesWalkExpr(pExpr, extWindowNeedFinalFillExprImpl, &cxt);
  return cxt.hasFillCol;
}

static int32_t extWindowBuildFinalFillExprs(SNodeList* pProjectionList, SNodeList** pFillExprs) {
  if (NULL == pProjectionList) {
    return TSDB_CODE_SUCCESS;
  }

  SNode* pProj = NULL;
  FOREACH(pProj, pProjectionList) {
    if (!extWindowProjectionNeedsFinalFill(pProj)) {
      continue;
    }

    SNode* pClone = NULL;
    int32_t code = nodesCloneNode(pProj, &pClone);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }

    code = nodesListMakeStrictAppend(pFillExprs, pClone);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode(pClone);
      return code;
    }
  }

  return TSDB_CODE_SUCCESS;
}

static int32_t extWindowAddOutputPartitionKeys(SSelectStmt* pSelect, SWindowLogicNode* pWindow) {
  if (pSelect->pPartitionByList == NULL) {
    return TSDB_CODE_SUCCESS;
  }

  SNodeList* pPartKeys = NULL;
  SNodeList* pOutputKeys = NULL;
  int32_t code = nodesCloneList(pSelect->pPartitionByList, &pPartKeys);
  if (code == TSDB_CODE_SUCCESS) {
    code = rewriteExprsForSelect(pPartKeys, pSelect, SQL_CLAUSE_EXT_WINDOW, &pOutputKeys);
  }
  nodesDestroyList(pPartKeys);
  if (code == TSDB_CODE_SUCCESS) {
    SNode* pKey = NULL;
    FOREACH(pKey, pOutputKeys) {
      if (nodeType(pKey) != QUERY_NODE_COLUMN) {
        planError("external window partition key must be column node, nodeType:%d", nodeType(pKey));
        code = TSDB_CODE_PLAN_INTERNAL_ERROR;
        break;
      }
      SFunctionNode* pGroupKey = createGroupKeyAggFunc((SExprNode*)pKey);
      if (pGroupKey == NULL) {
        code = terrno;
        break;
      }
      tstrncpy(pGroupKey->node.aliasName, ((SExprNode*)pKey)->aliasName, TSDB_COL_NAME_LEN);
      tstrncpy(pGroupKey->node.userAlias, ((SExprNode*)pKey)->userAlias, TSDB_COL_NAME_LEN);
      code = nodesListMakeStrictAppend(&pWindow->pFuncs, (SNode*)pGroupKey);
      if (code != TSDB_CODE_SUCCESS) {
        break;
      }
    }
  }
  nodesDestroyList(pOutputKeys);
  return code;
}

static int32_t createExternalWindowLogicNodeFinalize(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SWindowLogicNode* pWindow,
                                                     SLogicNode** pLogicNode) {
  pWindow->node.precision = pSelect->precision;
  pWindow->node.inputTsOrder = ORDER_ASC;
  pWindow->node.outputTsOrder = ORDER_ASC;

  int32_t code = TSDB_CODE_SUCCESS;
  // no agg func
  if (pSelect->pWindow && nodeType(pSelect->pWindow) != QUERY_NODE_EXTERNAL_WINDOW) {
    // just copy targets from child node, since the window node will process the functions
    PLAN_ERR_RET(nodesCloneList(pCxt->pCurrRoot->pTargets, &pWindow->node.pTargets));
    pWindow->node.requireDataOrder = pCxt->pCurrRoot->resultDataOrder;
    pWindow->node.resultDataOrder = pCxt->pCurrRoot->resultDataOrder;
  } else {
    bool extWinExplicitAgg = (pSelect->windowMode == WINDOW_MODE_AGG && !pSelect->hasScalarExpr);
    if (!pSelect->hasAggFuncs && !extWinExplicitAgg) {
      if (pSelect->hasIndefiniteRowsFunc) {
        pWindow->node.requireDataOrder = getRequireDataOrder(pSelect->hasTimeLineFunc, pSelect);
        pWindow->node.resultDataOrder = pWindow->node.requireDataOrder;
        nodesDestroyList(pWindow->pFuncs);
        pWindow->pFuncs = NULL;
        PLAN_ERR_RET(nodesCollectFuncs(pSelect, SQL_CLAUSE_EXT_WINDOW, NULL, fmIsStreamVectorFunc, &pWindow->pFuncs));
        bool needProjOutputsForFill = extWindowNeedProjOutputsForFill(pSelect, pWindow);
        PLAN_ERR_RET(rewriteExprsForSelect(pWindow->pFuncs, pSelect, SQL_CLAUSE_EXT_WINDOW, NULL));
        if (needProjOutputsForFill) {
          PLAN_ERR_RET(nodesCloneList(pSelect->pProjectionList, &pWindow->pProjs));
          PLAN_ERR_RET(rewriteExprsForSelect(pWindow->pProjs, pSelect, SQL_CLAUSE_EXT_WINDOW, NULL));
          nodesDestroyList(pWindow->extFill.pFillExprs);
          pWindow->extFill.pFillExprs = NULL;
          PLAN_ERR_RET(extWindowBuildFinalFillExprs(pWindow->pProjs, &pWindow->extFill.pFillExprs));
        }
        PLAN_ERR_RET(extWindowAddOutputPartitionKeys(pSelect, pWindow));
        PLAN_ERR_RET(createColumnByRewriteExprs(
            needProjOutputsForFill ? pWindow->pProjs : pWindow->pFuncs, &pWindow->node.pTargets));
        pWindow->indefRowsFunc = true;
        pSelect->hasIndefiniteRowsFunc = false;
      } else {
        pWindow->node.requireDataOrder = DATA_ORDER_LEVEL_NONE;
        pWindow->node.resultDataOrder = DATA_ORDER_LEVEL_NONE;
        PLAN_ERR_RET(nodesCloneList(pSelect->pProjectionList, &pWindow->pProjs));
        if (streamSelectHasWindowFunc(pSelect)) {
          // Scalar output must also expose hidden query keys to the later OVER sort.
          SNode* pKey = NULL;
          FOREACH(pKey, pSelect->pPartitionByList) {
            SNode* pClone = NULL;
            PLAN_ERR_RET(nodesCloneNode(pKey, &pClone));
            PLAN_ERR_RET(nodesListMakeStrictAppend(&pWindow->pProjs, pClone));
          }
          PLAN_ERR_RET(rewriteExprs(pWindow->pProjs, pSelect->pPartitionByList));
        }
        PLAN_ERR_RET(rewriteExprsForSelect(pWindow->pProjs, pSelect, SQL_CLAUSE_EXT_WINDOW, NULL));

        // Supplement the projection with ORDER BY keys the select-expression rewrite did not
        // resolve to an existing projection.  The Sort above external_window needs every key to
        // be a column of the window's output block:
        //   * a key rewritten to a projection reference (unqualified column named after a
        //     projection alias) already reads a window output slot and needs nothing else;
        //   * a plain input column is passed through by the window; its column reference binds
        //     against the child scan, never against the window's own output;
        //   * a window pseudo column or scalar expression that is not selected is materialized
        //     by the window, and the ORDER BY item is rewritten to reference that output.
        // Emitting a pass-through for a key the window already produces binds the reference to
        // one of the window's own output slots; the executor then resolves it against the input
        // rows and fails with "Out of range" or silently reads an unrelated input column when
        // the slot indexes happen to overlap.
        if (pSelect->pOrderByList && LIST_LENGTH(pSelect->pOrderByList) > 0) {
          bool    materialized = false;
          int32_t obIdx = 0;
          SNode*  pOB = NULL;
          FOREACH(pOB, pSelect->pOrderByList) {
            SNode* pExpr = (nodeType(pOB) == QUERY_NODE_ORDER_BY_EXPR) ? ((SOrderByExprNode*)pOB)->pExpr : pOB;
            if (pExpr == NULL) {
              continue;
            }

            if (QUERY_NODE_COLUMN == nodeType(pExpr)) {
              SColumnNode* pCol = (SColumnNode*)pExpr;
              if (0 == strcmp(pCol->colName, "*")) {
                continue;
              }

              // A key rewritten from a selected expression carries no table qualifier and its
              // column name is the producing projection's alias.
              if ('\0' == pCol->tableAlias[0]) {
                bool   produced = false;
                SNode* pProj = NULL;
                FOREACH(pProj, pWindow->pProjs) {
                  if (nodesIsExprNode(pProj) && 0 == strcmp(((SExprNode*)pProj)->aliasName, pCol->colName)) {
                    produced = true;
                    break;
                  }
                }
                if (produced) {
                  continue;
                }
              }

              // Deduplicate: skip when pProjs already contains same column name or alias.
              bool exists = false;
              SNode* pProj = NULL;
              FOREACH(pProj, pWindow->pProjs) {
                if (!nodesIsExprNode(pProj)) {
                  continue;
                }

                const char* a1 = ((SExprNode*)pProj)->aliasName;
                const char* a2 = ((SExprNode*)pExpr)->aliasName;
                if (a1[0] != '\0' && a2[0] != '\0' && strcasecmp(a1, a2) == 0) {
                  exists = true;
                  break;
                }

                if (QUERY_NODE_COLUMN == nodeType(pProj)) {
                  const char* c1 = ((SColumnNode*)pProj)->colName;
                  if (strcasecmp(c1, pCol->colName) == 0) {
                    exists = true;
                    break;
                  }
                }
              }

              if (exists) {
                continue;
              }

              // A pass-through column: the physical plan resolves it against the child scan.
              SNode* pClone = NULL;
              PLAN_ERR_RET(nodesCloneNode(pExpr, &pClone));
              if (nodesIsExprNode(pClone)) {
                SExprNode* pE = (SExprNode*)pClone;
                if (pE->aliasName[0] == '\0') {
                  tstrncpy(pE->aliasName, ((SColumnNode*)pClone)->colName, TSDB_COL_NAME_LEN);
                }
                if (pE->userAlias[0] == '\0') {
                  tstrncpy(pE->userAlias, ((SColumnNode*)pClone)->colName, TSDB_COL_NAME_LEN);
                }
              }

              PLAN_ERR_RET(nodesListMakeStrictAppend(&pWindow->pProjs, pClone));
              continue;
            }

            if (QUERY_NODE_VALUE == nodeType(pExpr)) {
              // Constant keys are handled by the sort operator's precalculated expressions.
              continue;
            }

            // Function/operator key: materialize it unless an equivalent projection exists.
            bool exists = false;
            SNode* pProj = NULL;
            FOREACH(pProj, pWindow->pProjs) {
              if (nodesIsExprNode(pProj) && nodesEqualNode(pProj, pExpr)) {
                exists = true;
                break;
              }
            }
            if (exists) {
              continue;
            }

            SNode* pClone = NULL;
            PLAN_ERR_RET(nodesCloneNode(pExpr, &pClone));
            if (nodesIsExprNode(pClone)) {
              SExprNode* pE = (SExprNode*)pClone;
              bool unique = (pE->aliasName[0] != '\0');
              if (unique) {
                SNode* pOther = NULL;
                FOREACH(pOther, pWindow->pProjs) {
                  if (nodesIsExprNode(pOther) && 0 == strcmp(((SExprNode*)pOther)->aliasName, pE->aliasName)) {
                    unique = false;
                    break;
                  }
                }
              }
              if (!unique) {
                char name[TSDB_COL_NAME_LEN] = {0};
                snprintf(name, sizeof(name), "#extwin_ob_%d", obIdx++);
                tstrncpy(pE->aliasName, name, TSDB_COL_NAME_LEN);
              }
              if (pE->userAlias[0] == '\0') {
                tstrncpy(pE->userAlias, pE->aliasName, TSDB_COL_NAME_LEN);
              }
            }

            PLAN_ERR_RET(nodesListMakeStrictAppend(&pWindow->pProjs, pClone));
            materialized = true;
          }

          if (materialized) {
            // Turn the materialized ORDER BY items into references to the new window outputs.
            PLAN_ERR_RET(rewriteExprsForSelect(pWindow->pProjs, pSelect, SQL_CLAUSE_EXT_WINDOW, NULL));
          }
        }

        PLAN_ERR_RET(createColumnByRewriteExprs(pWindow->pProjs, &pWindow->node.pTargets));
      }
    } else {
      // has agg func, collect again with placeholder func
      // Unlike generic aggregate nodes, external window preserves timestamp
      // ordering by window start on its own output path. Keep the order
      // guarantees established during node creation instead of downgrading
      // them based on aggregate function properties.
      nodesDestroyList(pWindow->pFuncs);
      pWindow->pFuncs = NULL;
      PLAN_ERR_RET(nodesCollectFuncs(pSelect, SQL_CLAUSE_EXT_WINDOW, NULL, fmIsStreamWindowClauseFunc, &pWindow->pFuncs));

      bool needProjOutputsForFill = extWindowNeedProjOutputsForFill(pSelect, pWindow);

      // Rewrite pFuncs inside pSelect FIRST so that agg functions (e.g. sum(v)) in
      // pSelect->pProjectionList are replaced by column references before we clone
      // the projection list into pProjs.  This ensures pProjs contains col_ref nodes
      // (sum(v)_col_ref + 1) rather than raw function nodes (sum(v) + 1).  At
      // physical-plan time, setListSlotId for pProjs then resolves those col_refs
      // against the ExtWin output block where the agg results live.
      PLAN_ERR_RET(rewriteExprsForSelect(pWindow->pFuncs, pSelect, SQL_CLAUSE_EXT_WINDOW, NULL));

      if (needProjOutputsForFill) {
        PLAN_ERR_RET(nodesCloneList(pSelect->pProjectionList, &pWindow->pProjs));
        PLAN_ERR_RET(rewriteExprsForSelect(pWindow->pProjs, pSelect, SQL_CLAUSE_EXT_WINDOW, NULL));
        if (FILL_MODE_VALUE == pWindow->extFill.mode || FILL_MODE_VALUE_F == pWindow->extFill.mode) {
          nodesDestroyList(pWindow->extFill.pFillExprs);
          pWindow->extFill.pFillExprs = NULL;
          PLAN_ERR_RET(extWindowBuildFinalFillExprs(pWindow->pProjs, &pWindow->extFill.pFillExprs));
        }
      }

      PLAN_ERR_RET(extWindowAddOutputPartitionKeys(pSelect, pWindow));
      PLAN_ERR_RET(appendSqlWindowPartitionKeys(pSelect, &pWindow->pFuncs));

      if (needProjOutputsForFill) {
        // Wrapped fill exposes only projection targets. Keep the auxiliary
        // keys available to a later OVER sort without filling their values.
        if (streamSelectHasWindowFunc(pSelect)) {
          SNode* pKey = NULL;
          FOREACH(pKey, pSelect->pPartitionByList) {
            SNode* pClone = NULL;
            PLAN_ERR_RET(nodesCloneNode(pKey, &pClone));
            PLAN_ERR_RET(nodesListMakeStrictAppend(&pWindow->pProjs, pClone));
          }
        }
        PLAN_ERR_RET(createColumnByRewriteExprs(pWindow->pProjs, &pWindow->node.pTargets));
      } else {
        // Keep logic targets aligned with the physical external-window output order:
        // function outputs are materialized before projection outputs, and split Exchange
        // nodes clone targets from the logic child.
        PLAN_ERR_RET(createColumnByRewriteExprs(pWindow->pFuncs, &pWindow->node.pTargets));

        SNodeList* pProjTargets = NULL;
        PLAN_ERR_RET(nodesCloneList(pWindow->pProjs, &pProjTargets));
        PLAN_ERR_RET(createColumnByRewriteExprs(pProjTargets, &pWindow->node.pTargets));
        nodesDestroyList(pProjTargets);
      }

      pSelect->hasAggFuncs = false;
    }
  }

  // extFill.pFillExprs is built as a detached clone from the projection list so
  // fill(value, ...) keeps parser-side aggregate order even when HAVING/ORDER BY
  // introduces extra funcs into pFuncs.  Rewrite the expr references now so that
  // column names are resolved; physical mapping further resolves them against the
  // finalized external_window output block by output name.
  if (pWindow->extFill.pFillExprs != NULL) {
    PLAN_ERR_RET(rewriteExprsForSelect(pWindow->extFill.pFillExprs, pSelect, SQL_CLAUSE_EXT_WINDOW, NULL));
  }

  pWindow->inputHasOrder =
      (pWindow->isSingleTable ||
       (pCxt->pCurrRoot != NULL && pCxt->pCurrRoot->resultDataOrder >= DATA_ORDER_LEVEL_GLOBAL &&
        (pCxt->pCurrRoot->outputTsOrder == ORDER_ASC || pCxt->pCurrRoot->outputTsOrder == ORDER_DESC)));

  if (TSDB_CODE_SUCCESS == code && NULL != pSelect->pHaving) {
    pWindow->node.pConditions = NULL;
    code = nodesCloneNode(pSelect->pHaving, &pWindow->node.pConditions);
  }

  *pLogicNode = (SLogicNode*)pWindow;

  return code;
}

static int32_t createWindowLogicNodeByState(SLogicPlanContext* pCxt, SStateWindowNode* pState, SSelectStmt* pSelect,
                                            SLogicNode** pLogicNode) {
  SWindowLogicNode* pWindow = NULL;
  int32_t           code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_WINDOW, (SNode**)&pWindow);
  if (NULL == pWindow) {
    return code;
  }

  pWindow->winType = WINDOW_TYPE_STATE;
  pWindow->node.groupAction = getGroupAction(pCxt, pSelect);
  pWindow->node.requireDataOrder = getRequireDataOrder(true, pSelect);
  pWindow->node.resultDataOrder = pWindow->node.requireDataOrder;
  pWindow->pStateExprs = NULL;
  pWindow->partType |= (pSelect->pPartitionByList && pSelect->pPartitionByList->length > 0) ? WINDOW_PART_HAS : 0;
  pWindow->partType |= (pSelect->pPartitionByList && keysHasTbname(pSelect->pPartitionByList)) ? WINDOW_PART_TB : 0;
  code = nodesCloneList(pState->pExprList, &pWindow->pStateExprs);
  if (code == TSDB_CODE_SUCCESS) code = nodesCloneList(pState->pZerothList, &pWindow->pStateZeroths);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pWindow);
    return code;
  }
  code = nodesCloneNode(pState->pCol, &pWindow->pTspk);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pWindow);
    return code;
  }
  if (pState->pExtend) {
    pWindow->extendOption = ((SValueNode*)pState->pExtend)->datum.i;
  }
  if (pState->pTrueForLimit) {
    if (QUERY_NODE_VALUE == nodeType(pState->pTrueForLimit)) {
      pWindow->trueForType = TRUE_FOR_DURATION_ONLY;
      pWindow->trueForCount = 0;
      pWindow->trueForDuration = ((SValueNode*)pState->pTrueForLimit)->datum.i;
    } else {
      pWindow->trueForType = ((STrueForNode*)pState->pTrueForLimit)->trueForType;
      pWindow->trueForCount = ((STrueForNode*)pState->pTrueForLimit)->count;
      SNode* pDuration = ((STrueForNode*)pState->pTrueForLimit)->pDuration;
      pWindow->trueForDuration = pDuration ? ((SValueNode*)pDuration)->datum.i : 0;
    }
  }
  if (pState->pTrueForLimit != NULL && QUERY_NODE_TRUE_FOR == nodeType(pState->pTrueForLimit)) {
    STrueForNode* pTrueFor = (STrueForNode*)pState->pTrueForLimit;
    if (pTrueFor->pStartLimit != NULL) {
      STrueForNode* pStart = (STrueForNode*)pTrueFor->pStartLimit;
      pWindow->startTrueForType = pStart->trueForType;
      pWindow->startTrueForCount = pStart->count;
      pWindow->startTrueForDuration = pStart->pDuration ? ((SValueNode*)pStart->pDuration)->datum.i : 0;
    }
    if (pTrueFor->pEndLimit != NULL) {
      STrueForNode* pEnd = (STrueForNode*)pTrueFor->pEndLimit;
      pWindow->endTrueForType = pEnd->trueForType;
      pWindow->endTrueForCount = pEnd->count;
      pWindow->endTrueForDuration = pEnd->pDuration ? ((SValueNode*)pEnd->pDuration)->datum.i : 0;
    }
  }
  // rewrite the expression in subsequent clauses
  code = rewriteExprsForSelect(pWindow->pStateExprs, pSelect, SQL_CLAUSE_WINDOW, NULL);
  if (TSDB_CODE_SUCCESS == code) {
    code = createWindowLogicNodeFinalize(pCxt, pSelect, pWindow, pLogicNode);
  } else {
    nodesDestroyNode((SNode*)pWindow);
  }

  return code;
}

static int32_t createWindowLogicNodeBySession(SLogicPlanContext* pCxt, SSessionWindowNode* pSession,
                                              SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  if (NULL == pSession->pGap || nodeType(pSession->pGap) != QUERY_NODE_VALUE || NULL == pSession->pCol) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_WINDOW_TYPE,
                                   "session window requires a VALUE gap and timestamp column");
  }
  SWindowLogicNode* pWindow = NULL;
  int32_t           code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_WINDOW, (SNode**)&pWindow);
  if (NULL == pWindow) {
    return code;
  }

  pWindow->winType = WINDOW_TYPE_SESSION;
  pWindow->sessionGap = ((SValueNode*)pSession->pGap)->datum.i;

  pWindow->node.groupAction = getGroupAction(pCxt, pSelect);
  pWindow->node.requireDataOrder = getRequireDataOrder(true, pSelect);
  pWindow->node.resultDataOrder = pWindow->node.requireDataOrder;
  pWindow->partType |= (pSelect->pPartitionByList && pSelect->pPartitionByList->length > 0) ? WINDOW_PART_HAS : 0;
  pWindow->partType |= (pSelect->pPartitionByList && keysHasTbname(pSelect->pPartitionByList)) ? WINDOW_PART_TB : 0;

  pWindow->pTspk = NULL;
  code = nodesCloneNode((SNode*)pSession->pCol, &pWindow->pTspk);
  if (NULL == pWindow->pTspk) {
    nodesDestroyNode((SNode*)pWindow);
    return code;
  }
  pWindow->pTsEnd = NULL;
  code = nodesCloneNode((SNode*)pSession->pCol, &pWindow->pTsEnd);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pWindow);
    return code;
  }

  return createWindowLogicNodeFinalize(pCxt, pSelect, pWindow, pLogicNode);
}

static int32_t createWindowLogicNodeByInterval(SLogicPlanContext* pCxt, SIntervalWindowNode* pInterval,
                                               SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  if (NULL == pInterval->pInterval || nodeType(pInterval->pInterval) != QUERY_NODE_VALUE ||
      (NULL != pInterval->pOffset && nodeType(pInterval->pOffset) != QUERY_NODE_VALUE) ||
      (NULL != pInterval->pSliding && nodeType(pInterval->pSliding) != QUERY_NODE_VALUE)) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_WINDOW_TYPE,
                                   "interval window requires a VALUE interval and VALUE offset/sliding expressions when present");
  }
  SWindowLogicNode* pWindow = NULL;
  int32_t           code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_WINDOW, (SNode**)&pWindow);
  if (NULL == pWindow) {
    return code;
  }

  pWindow->winType = WINDOW_TYPE_INTERVAL;
  pWindow->intervalLimitHint = getOptHint(pSelect->pHint, HINT_INTERVAL_LIMIT);
  pWindow->interval = ((SValueNode*)pInterval->pInterval)->datum.i;
  pWindow->intervalUnit = ((SValueNode*)pInterval->pInterval)->unit;
  pWindow->offset = (NULL != pInterval->pOffset ? ((SValueNode*)pInterval->pOffset)->datum.i : 0);
  pWindow->sliding = (NULL != pInterval->pSliding ? ((SValueNode*)pInterval->pSliding)->datum.i : pWindow->interval);
  pWindow->slidingUnit =
      (NULL != pInterval->pSliding ? ((SValueNode*)pInterval->pSliding)->unit : pWindow->intervalUnit);
  pWindow->hasFill = (NULL != pInterval->pFill);
  pWindow->firstDayOfWeek = (int8_t)pCxt->pPlanCxt->firstDayOfWeek;
  /* Non-owning alias  -  must not outlive the plan context. */
  pWindow->timezone = pCxt->pPlanCxt->timezone;
  tstrncpy(pWindow->timezoneName, pCxt->pPlanCxt->timezoneName, sizeof(pWindow->timezoneName));
  pWindow->windowAlgo = INTERVAL_ALGO_HASH;
  pWindow->node.groupAction = (NULL != pInterval->pFill ? GROUP_ACTION_KEEP : getGroupAction(pCxt, pSelect));
  pWindow->node.requireDataOrder =
      (pSelect->hasTimeLineFunc ? getWindowMinInputDataOrder(WINDOW_TYPE_INTERVAL, pSelect) : DATA_ORDER_LEVEL_NONE);
  pWindow->node.resultDataOrder = getWindowInitialResultDataOrder(WINDOW_TYPE_INTERVAL, pSelect);
  pWindow->pTspk = NULL;
  code = nodesCloneNode(pInterval->pCol, &pWindow->pTspk);
  if (NULL == pWindow->pTspk) {
    nodesDestroyNode((SNode*)pWindow);
    return code;
  }
  pWindow->partType |= (pSelect->pPartitionByList && pSelect->pPartitionByList->length > 0) ? WINDOW_PART_HAS : 0;
  pWindow->partType |= (pSelect->pPartitionByList && keysHasTbname(pSelect->pPartitionByList)) ? WINDOW_PART_TB : 0;
  pWindow->timeRange = pInterval->timeRange;

  return createWindowLogicNodeFinalize(pCxt, pSelect, pWindow, pLogicNode);
}

static int32_t createWindowLogicNodeByEvent(SLogicPlanContext* pCxt, SEventWindowNode* pEvent, SSelectStmt* pSelect,
                                            SLogicNode** pLogicNode) {
  SWindowLogicNode* pWindow = NULL;
  int32_t           code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_WINDOW, (SNode**)&pWindow);
  if (NULL == pWindow) {
    return code;
  }

  pWindow->winType = WINDOW_TYPE_EVENT;
  pWindow->node.groupAction = getGroupAction(pCxt, pSelect);
  pWindow->node.requireDataOrder = getRequireDataOrder(true, pSelect);
  pWindow->node.resultDataOrder =  pWindow->node.requireDataOrder;
  pWindow->pStartCond = NULL;
  code = nodesCloneNode(pEvent->pStartCond, &pWindow->pStartCond);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pWindow);
    return code;
  }
  code = nodesCloneNode(pEvent->pEndCond, &pWindow->pEndCond);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pWindow);
    return code;
  }
  code = nodesCloneNode(pEvent->pCol, &pWindow->pTspk);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pWindow);
    return code;
  }
  if (NULL == pWindow->pStartCond || NULL == pWindow->pEndCond || NULL == pWindow->pTspk) {
    nodesDestroyNode((SNode*)pWindow);
    return TSDB_CODE_OUT_OF_MEMORY;
  }
  if (pEvent->pTrueForLimit) {
    if (QUERY_NODE_VALUE == nodeType(pEvent->pTrueForLimit)) {
      pWindow->trueForType = TRUE_FOR_DURATION_ONLY;
      pWindow->trueForCount = 0;
      pWindow->trueForDuration = ((SValueNode*)pEvent->pTrueForLimit)->datum.i;
    } else {
      pWindow->trueForType = ((STrueForNode*)pEvent->pTrueForLimit)->trueForType;
      pWindow->trueForCount = ((STrueForNode*)pEvent->pTrueForLimit)->count;
      SNode* pDuration = ((STrueForNode*)pEvent->pTrueForLimit)->pDuration;
      pWindow->trueForDuration = pDuration ? ((SValueNode*)pDuration)->datum.i : 0;
    }
  }
  // Extract start/end limits if present (new feature: delayed-open / deferred-close).
  if (pEvent->pTrueForLimit != NULL && QUERY_NODE_TRUE_FOR == nodeType(pEvent->pTrueForLimit)) {
    STrueForNode* pTF = (STrueForNode*)pEvent->pTrueForLimit;
    if (pTF->pStartLimit != NULL) {
      STrueForNode* pSL = (STrueForNode*)pTF->pStartLimit;
      pWindow->startTrueForType     = pSL->trueForType;
      pWindow->startTrueForCount    = pSL->count;
      pWindow->startTrueForDuration = pSL->pDuration ? ((SValueNode*)pSL->pDuration)->datum.i : 0;
    }
    if (pTF->pEndLimit != NULL) {
      STrueForNode* pEL = (STrueForNode*)pTF->pEndLimit;
      pWindow->endTrueForType     = pEL->trueForType;
      pWindow->endTrueForCount    = pEL->count;
      pWindow->endTrueForDuration = pEL->pDuration ? ((SValueNode*)pEL->pDuration)->datum.i : 0;
    }
  }
  pWindow->partType |= (pSelect->pPartitionByList && pSelect->pPartitionByList->length > 0) ? WINDOW_PART_HAS : 0;
  pWindow->partType |= (pSelect->pPartitionByList && keysHasTbname(pSelect->pPartitionByList)) ? WINDOW_PART_TB : 0;

  return createWindowLogicNodeFinalize(pCxt, pSelect, pWindow, pLogicNode);
}

static int32_t createWindowLogicNodeByCount(SLogicPlanContext* pCxt, SCountWindowNode* pCount, SSelectStmt* pSelect,
                                            SLogicNode** pLogicNode) {
  SWindowLogicNode* pWindow = NULL;
  int32_t           code = TSDB_CODE_SUCCESS;

  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_WINDOW, (SNode**)&pWindow));

  pWindow->winType = WINDOW_TYPE_COUNT;
  pWindow->node.groupAction = getGroupAction(pCxt, pSelect);
  pWindow->node.requireDataOrder = getRequireDataOrder(true, pSelect);
  pWindow->node.resultDataOrder = pWindow->node.requireDataOrder;
  pWindow->windowCount = pCount->windowCount;
  pWindow->windowSliding = pCount->windowSliding;
  pWindow->pTspk = NULL;
  pWindow->partType |= (pSelect->pPartitionByList && pSelect->pPartitionByList->length > 0) ? WINDOW_PART_HAS : 0;
  pWindow->partType |= (pSelect->pPartitionByList && keysHasTbname(pSelect->pPartitionByList)) ? WINDOW_PART_TB : 0;

  PLAN_ERR_JRET(nodesCloneNode(pCount->pCol, &pWindow->pTspk));
  if (pCount->pColList != NULL) {
    PLAN_ERR_JRET(nodesCloneList(pCount->pColList, &pWindow->pColList));
  }

  PLAN_ERR_JRET(createWindowLogicNodeFinalize(pCxt, pSelect, pWindow, pLogicNode));
  return code;

_return:
  planError("%s failed, code:%d", __func__, code);
  nodesDestroyNode((SNode*)pWindow);
  return code;
}

static int32_t createWindowLogicNodeByAnomaly(SLogicPlanContext* pCxt, SAnomalyWindowNode* pAnomaly,
                                              SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  if (WINDOW_MODE_SCALAR == pSelect->windowMode || pSelect->hasScalarExpr || pSelect->windowScalarMode) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_WINDOW_TYPE,
                                   "ANOMALY_WINDOW does not support window projection mode");
  }

  SWindowLogicNode* pWindow = NULL;
  int32_t           code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_WINDOW, (SNode**)&pWindow);
  if (NULL == pWindow) {
    return code;
  }

  pWindow->winType = WINDOW_TYPE_ANOMALY;
  pWindow->node.groupAction = getGroupAction(pCxt, pSelect);
  pWindow->node.requireDataOrder = getRequireDataOrder(true, pSelect);
  pWindow->node.resultDataOrder = pWindow->node.requireDataOrder;

  pWindow->pAnomalyExpr = NULL;
  code = nodesCloneList(pAnomaly->pExpr, &pWindow->pAnomalyExpr);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pWindow);
    return code;
  }

  tstrncpy(pWindow->anomalyOpt, pAnomaly->anomalyOpt, sizeof(pWindow->anomalyOpt));

  pWindow->pTspk = NULL;
  code = nodesCloneNode(pAnomaly->pCol, &pWindow->pTspk);
  if (NULL == pWindow->pTspk) {
    nodesDestroyNode((SNode*)pWindow);
    return code;
  }

  // rewrite the expression in subsequent clauses
  code = rewriteExprsForSelect(pWindow->pAnomalyExpr, pSelect, SQL_CLAUSE_WINDOW, NULL);
  if (TSDB_CODE_SUCCESS == code) {
    code = createWindowLogicNodeFinalize(pCxt, pSelect, pWindow, pLogicNode);
  } else {
    nodesDestroyNode((SNode*)pWindow);
  }

  return code;
}

static int32_t makeStreamExtWindowTsCol(uint8_t precision, SNode** ppCol) {
  SColumnNode* pCol = NULL;
  int32_t      code = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  if (TSDB_CODE_SUCCESS != code || NULL == pCol) {
    return code;
  }

  pCol->colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  pCol->isPrimTs = true;
  tstrncpy(pCol->colName, "_c0", TSDB_COL_NAME_LEN);
  pCol->node.resType = (SDataType){.type = TSDB_DATA_TYPE_TIMESTAMP, .bytes = TSDB_KEYSIZE, .precision = precision};
  *ppCol = (SNode*)pCol;
  return TSDB_CODE_SUCCESS;
}

static int32_t makeStreamExtWindowPseudoFunc(const char* pFuncName, int32_t funcType, int32_t funcId,
                                             uint8_t precision, SNode** ppFunc) {
  int32_t        code = TSDB_CODE_SUCCESS;
  SFunctionNode* pFunc = NULL;
  SNode*         pParam = NULL;
  bool           paramAppended = false;

  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&pFunc));
  tstrncpy(pFunc->functionName, pFuncName, TSDB_FUNC_NAME_LEN);
  tstrncpy(pFunc->node.userAlias, pFuncName, TSDB_FUNC_NAME_LEN);
  tstrncpy(pFunc->node.aliasName, pFuncName, TSDB_FUNC_NAME_LEN);
  pFunc->funcType = funcType;
  pFunc->funcId = funcId;
  pFunc->node.resType = (SDataType){.type = TSDB_DATA_TYPE_TIMESTAMP, .bytes = TSDB_KEYSIZE, .precision = precision};

  PLAN_ERR_JRET(nodesMakeValueNodeFromTimestamp(0, &pParam));
  ((SValueNode*)pParam)->node.resType.precision = precision;
  ((SValueNode*)pParam)->notReserved = true;
  PLAN_ERR_JRET(nodesListMakePushFront(&pFunc->pParameterList, pParam));
  paramAppended = true;

  *ppFunc = (SNode*)pFunc;
  return code;

_return:
  nodesDestroyNode((SNode*)pFunc);
  if (!paramAppended) {
    nodesDestroyNode(pParam);
  }
  return code;
}

static int32_t makeStreamExtWindowTimeRangeOp(EOperatorType opType,
                                              const char* pFuncName,
                                              int32_t funcType, int32_t funcId,
                                              uint8_t keyPrec, uint8_t winPrec,
                                              SNode** ppOp) {
  int32_t        code = TSDB_CODE_SUCCESS;
  SOperatorNode* pOp = NULL;
  SNode*         pTsCol = NULL;
  SNode*         pFunc = NULL;

  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_OPERATOR, (SNode**)&pOp));
  pOp->opType = opType;
  pOp->node.resType = (SDataType){.type = TSDB_DATA_TYPE_BOOL,
                                 .bytes = sizeof(bool), .precision = keyPrec};
  if (keyPrec != winPrec) {
    pOp->flag |= OPERATOR_FLAG_TIMESTAMP_COMPARE;
  }

  PLAN_ERR_JRET(makeStreamExtWindowTsCol(keyPrec, &pTsCol));
  PLAN_ERR_JRET(makeStreamExtWindowPseudoFunc(pFuncName, funcType, funcId,
                                              winPrec, &pFunc));
  pOp->pLeft = pTsCol;
  pOp->pRight = pFunc;
  pTsCol = NULL;
  pFunc = NULL;

  *ppOp = (SNode*)pOp;
  return code;

_return:
  nodesDestroyNode((SNode*)pOp);
  nodesDestroyNode(pTsCol);
  nodesDestroyNode(pFunc);
  return code;
}

static int32_t buildStreamExtJoinTwendTimeRange(const SPlanStreamContext* pStreamCxt, SSelectStmt* pSelect) {
  uint8_t keyPrec = 0;
  if (NULL == pSelect || NULL == pSelect->pFromTable || QUERY_NODE_JOIN_TABLE != nodeType(pSelect->pFromTable) ||
      NULL != pSelect->pTimeRange ||
      STREAM_EXT_JOIN_KEY_TWEND !=
          streamExtJoinTableKeyType(pStreamCxt,
                                    (SJoinTableNode*)pSelect->pFromTable,
                                    &keyPrec)) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t         code = TSDB_CODE_SUCCESS;
  STimeRangeNode* pTimeRange = NULL;
  SNode*          pStartOp = NULL;
  SNode*          pEndOp = NULL;

  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_TIME_RANGE, (SNode**)&pTimeRange));
  pTimeRange->needCalc = true;

  // The derived key can be a projected _twend from another database.
  uint8_t winPrec = pStreamCxt->triggerWinType == QUERY_NODE_PERIOD_WINDOW
                        ? pSelect->precision
                        : pStreamCxt->triggerPrecision;
  PLAN_ERR_JRET(makeStreamExtWindowTimeRangeOp(
      OP_TYPE_GREATER_THAN, "_twstart", FUNCTION_TYPE_TWSTART,
      fmGetTwstartFuncId(), keyPrec, winPrec, &pStartOp));
  ((SOperatorNode*)pStartOp)->flag |= OPERATOR_FLAG_STREAM_EXT_JOIN_AUTO_RANGE;
  PLAN_ERR_JRET(makeStreamExtWindowTimeRangeOp(
      OP_TYPE_LOWER_EQUAL, "_twend", FUNCTION_TYPE_TWEND, fmGetTwendFuncId(),
      keyPrec, winPrec, &pEndOp));

  pTimeRange->pStart = pStartOp;
  pTimeRange->pEnd = pEndOp;
  pStartOp = NULL;
  pEndOp = NULL;
  pSelect->pTimeRange = (SNode*)pTimeRange;
  return code;

_return:
  nodesDestroyNode((SNode*)pTimeRange);
  nodesDestroyNode(pStartOp);
  nodesDestroyNode(pEndOp);
  return code;
}

static int32_t createWindowLogicNodeByExternal(SLogicPlanContext* pCxt, SExternalWindowNode* pExternal,
                                               SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  pCxt->pPlanCxt->streamCxt.hasExtWindow = true;

  SWindowLogicNode* pWindow = NULL;
  int32_t           code = TSDB_CODE_SUCCESS;

  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_WINDOW, (SNode**)&pWindow));

  pWindow->winType = WINDOW_TYPE_EXTERNAL;
  pWindow->extFill.mode = FILL_MODE_NONE;
  pWindow->node.groupAction = GROUP_ACTION_NONE;
  // The external-window operator assigns rows to the subquery's windows with its
  // unordered-block fallback (extWinGetNumOfRows), so it only needs timestamp order
  // inside each input block; the outer PARTITION BY regroups for calcWithPartition
  // and needs in-group order. Requiring GLOBAL here promoted every multi-table scan
  // to a table merge scan, whose per-reader table state dominates the scan cost.
  pWindow->node.requireDataOrder = getRequireDataOrder(true, pSelect);
  if (DATA_ORDER_LEVEL_GLOBAL == pWindow->node.requireDataOrder) {
    pWindow->node.requireDataOrder = DATA_ORDER_LEVEL_IN_BLOCK;
  }
  pWindow->node.resultDataOrder = (NULL != pSelect->pPartitionByList ? DATA_ORDER_LEVEL_IN_GROUP : DATA_ORDER_LEVEL_GLOBAL);
  pWindow->calcWithPartition = (NULL != pSelect->pPartitionByList);
  pWindow->needGroupSort = false;
  pWindow->partType = 0;
  pWindow->pTspk = NULL;
  bool isPartTb = pSelect->pPartitionByList ? keysHasTbname(pSelect->pPartitionByList) : 0;
  if (nodeType(pSelect->pFromTable) == QUERY_NODE_REAL_TABLE) {
    SRealTableNode* pTable = (SRealTableNode*)pSelect->pFromTable;
    if (pTable->pMeta->tableType == TSDB_NORMAL_TABLE || pTable->pMeta->tableType == TSDB_CHILD_TABLE || isPartTb || pTable->asSingleTable) {
      pWindow->isSingleTable = true;
    } else {
      pWindow->isSingleTable = false;
    }
  } else if (nodeType(pSelect->pFromTable) == QUERY_NODE_VIRTUAL_TABLE) {
    SVirtualTableNode* pTable = (SVirtualTableNode*)pSelect->pFromTable;
    if (pTable->pMeta->tableType == TSDB_VIRTUAL_NORMAL_TABLE || pTable->pMeta->tableType == TSDB_VIRTUAL_CHILD_TABLE || isPartTb) {
      pWindow->isSingleTable = true;
    } else {
      pWindow->isSingleTable = false;
    }
  } else {
    pWindow->isSingleTable = false;
  }
  PLAN_ERR_JRET(nodesCloneNode(pSelect->pTimeRange, &pWindow->pTimeRange));

  if (NULL == pExternal->pCol) {
    planError("%s failed, external window cannot find the primary key column", __func__);
    nodesDestroyNode((SNode*)pWindow);
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  PLAN_ERR_JRET(nodesCloneNode(pExternal->pCol, &pWindow->pTspk));

  if (pExternal->pFill != NULL) {
    SFillNode* pFill = (SFillNode*)pExternal->pFill;
    pWindow->extFill.mode = pFill->mode;

    if (pFill->mode == FILL_MODE_VALUE || pFill->mode == FILL_MODE_VALUE_F) {
      SNode* pProj = NULL;
      FOREACH(pProj, pSelect->pProjectionList) {
        if (!extWindowProjectionNeedsFill(pProj)) continue;
        SNode* pExpr = (nodeType(pProj) == QUERY_NODE_TARGET) ? ((STargetNode*)pProj)->pExpr : pProj;
        if (pExpr == NULL) continue;
        SNode* pClone = NULL;
        PLAN_ERR_JRET(nodesCloneNode(pExpr, &pClone));
        PLAN_ERR_JRET(nodesListMakeStrictAppend(&pWindow->extFill.pFillExprs, pClone));
      }
    }

    PLAN_ERR_JRET(nodesCloneNode(pFill->pValues, &pWindow->extFill.pFillValues));
  }

  PLAN_ERR_JRET(nodesCloneNode(pExternal->pSubquery, &pWindow->pSubquery));
  return createExternalWindowLogicNodeFinalize(pCxt, pSelect, pWindow, pLogicNode);

_return:
  planError("%s failed, code:%d", __func__, code);
  nodesDestroyNode((SNode*)pWindow);
  return code;
}

static bool streamRollupAggregateEligible(const SPlanStreamContext* pStream, const SSelectStmt* pSelect);

static int32_t createWindowLogicNodeByStreamExternal(SLogicPlanContext* pCxt, SExternalWindowNode* pExternal,
                                                     SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  SWindowLogicNode* pWindow = NULL;
  int32_t           code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_WINDOW, (SNode**)&pWindow);
  if (NULL == pWindow) {
    return code;
  }

  pCxt->pPlanCxt->streamCxt.hasExtWindow = true;

  pWindow->winType = WINDOW_TYPE_EXTERNAL;
  pWindow->node.groupAction = GROUP_ACTION_NONE;
  pWindow->node.requireDataOrder = DATA_ORDER_LEVEL_GLOBAL;
  pWindow->node.resultDataOrder = DATA_ORDER_LEVEL_GLOBAL;
  pWindow->partType = 0;
  pWindow->pTspk = NULL;
  pWindow->extWinInputMode = streamDirectBaseTableIsBroadcastSafe(&pCxt->pPlanCxt->streamCxt, pSelect, true)
                                 ? EXT_WIN_INPUT_BROADCAST
                                 : EXT_WIN_INPUT_WINDOW_BOUND;
  if (streamRollupAggregateEligible(&pCxt->pPlanCxt->streamCxt, pSelect)) {
    pWindow->extWinInputMode = EXT_WIN_INPUT_ROLLUP_AGG;
    pCxt->pPlanCxt->streamCxt.enableMultiGroupCalc = true;
    planDebug("%s", "stream rollup uses shared descendant window states");
  }
  PLAN_ERR_JRET(streamExtractWindowConditions(pSelect->pWhere, &pWindow->pWindowConditions));
  PLAN_ERR_JRET(streamRemoveWindowConditions(pCxt->pCurrRoot));
  if (nodeType(pSelect->pFromTable) == QUERY_NODE_REAL_TABLE) {
    SRealTableNode* pTable = (SRealTableNode*)pSelect->pFromTable;
    if (pTable->pMeta->tableType == TSDB_NORMAL_TABLE || pTable->pMeta->tableType == TSDB_CHILD_TABLE ||
        pTable->asSingleTable) {
      pWindow->isSingleTable = true;
    } else {
      pWindow->isSingleTable = false;
    }
  } else if (nodeType(pSelect->pFromTable) == QUERY_NODE_VIRTUAL_TABLE) {
    SVirtualTableNode* pTable = (SVirtualTableNode*)pSelect->pFromTable;
    if (pTable->pMeta->tableType == TSDB_VIRTUAL_NORMAL_TABLE || pTable->pMeta->tableType == TSDB_VIRTUAL_CHILD_TABLE) {
      pWindow->isSingleTable = true;
    } else {
      pWindow->isSingleTable = false;
    }
  } else {
    pWindow->isSingleTable = false;
  }
  PLAN_ERR_JRET(nodesCloneNode(pSelect->pTimeRange, &pWindow->pTimeRange));

  SNode* pNode = NULL;
  FOREACH(pNode, pCxt->pCurrRoot->pTargets) {
    if (QUERY_NODE_COLUMN == nodeType(pNode)) {
      SColumnNode* pCol = (SColumnNode*)pNode;

      if (pCol->colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
        PLAN_ERR_JRET(nodesCloneNode(pNode, &pWindow->pTspk));
        break;
      }
    }
  }

  if (pWindow->pTspk == NULL) {
    planError("external window cannot find the primary key column, listSize:%d", pCxt->pCurrRoot->pTargets->length);
    code = TSDB_CODE_PLAN_INTERNAL_ERROR;
    goto _return;
  }

  PLAN_ERR_JRET(nodesCloneNode(pExternal->pSubquery, &pWindow->pSubquery));
  return createExternalWindowLogicNodeFinalize(pCxt, pSelect, pWindow, pLogicNode);

_return:
  nodesDestroyNode((SNode*)pWindow);
  return code;
}

static int32_t createWindowLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  planError("FQ-CREATEWIN: pSelect=%p pWindow=%p windowType=%d hasAggFuncs=%d",
            pSelect, pSelect->pWindow,
            pSelect->pWindow ? (int)nodeType(pSelect->pWindow) : -1,
            (int)pSelect->hasAggFuncs);
  if (NULL == pSelect->pWindow) {
    return TSDB_CODE_SUCCESS;
  }
  switch (nodeType(pSelect->pWindow)) {
    case QUERY_NODE_STATE_WINDOW:
      return createWindowLogicNodeByState(pCxt, (SStateWindowNode*)pSelect->pWindow, pSelect, pLogicNode);
    case QUERY_NODE_SESSION_WINDOW:
      return createWindowLogicNodeBySession(pCxt, (SSessionWindowNode*)pSelect->pWindow, pSelect, pLogicNode);
    case QUERY_NODE_INTERVAL_WINDOW:
      planError("FQ-CREATEWIN: INTERVAL path -> createWindowLogicNodeByInterval");
      return createWindowLogicNodeByInterval(pCxt, (SIntervalWindowNode*)pSelect->pWindow, pSelect, pLogicNode);
    case QUERY_NODE_EVENT_WINDOW:
      return createWindowLogicNodeByEvent(pCxt, (SEventWindowNode*)pSelect->pWindow, pSelect, pLogicNode);
    case QUERY_NODE_COUNT_WINDOW:
      return createWindowLogicNodeByCount(pCxt, (SCountWindowNode*)pSelect->pWindow, pSelect, pLogicNode);
    case QUERY_NODE_ANOMALY_WINDOW:
      return createWindowLogicNodeByAnomaly(pCxt, (SAnomalyWindowNode*)pSelect->pWindow, pSelect, pLogicNode);
    case QUERY_NODE_EXTERNAL_WINDOW:
      return TSDB_CODE_SUCCESS;
    default:
      break;
  }

  planError("%s failed, unsupported window node type:%d", __func__, nodeType(pSelect->pWindow));
  return TSDB_CODE_PLAN_INVALID_WINDOW_TYPE;
}

typedef struct SConditionCheckContext {
  bool    hasNotBasicOp;
  bool    hasNegativeConst;
  bool    hasOtherFunc;
  bool    placeholderAtRight;
  bool    hasPlaceHolder;
  int32_t placeholderType;
} SConditionCheckContext;

static EDealRes conditionOnlyPhAndConstImpl(SNode* pNode, void* pContext) {
  SConditionCheckContext* pCxt = (SConditionCheckContext*)pContext;
  if (nodeType(pNode) == QUERY_NODE_VALUE) {
    SValueNode* pVal = (SValueNode*)pNode;
    if (pVal->datum.i < 0) {
      pCxt->hasNegativeConst = true;
    }
  } else if (nodeType(pNode) == QUERY_NODE_FUNCTION) {
    SFunctionNode* pFunc = (SFunctionNode*)pNode;
    if(fmIsPlaceHolderFunc(pFunc->funcId)) {
      pCxt->hasPlaceHolder = true;
    }
    if (pFunc->funcType == FUNCTION_TYPE_TWSTART ||
      pFunc->funcType == FUNCTION_TYPE_TWEND ||
      pFunc->funcType == FUNCTION_TYPE_TPREV_TS ||
      pFunc->funcType == FUNCTION_TYPE_TNEXT_TS ||
      pFunc->funcType == FUNCTION_TYPE_TCURRENT_TS ||
      pFunc->funcType == FUNCTION_TYPE_TPREV_LOCALTIME ||
      pFunc->funcType == FUNCTION_TYPE_TNEXT_LOCALTIME ||
      pFunc->funcType == FUNCTION_TYPE_TLOCALTIME ||
      pFunc->funcType == FUNCTION_TYPE_TIDLESTART ||
      pFunc->funcType == FUNCTION_TYPE_TIDLEEND) {
      pCxt->placeholderType = pFunc->funcType;
    } else if (pFunc->funcType != FUNCTION_TYPE_NOW &&
      pFunc->funcType != FUNCTION_TYPE_TODAY &&
      pFunc->funcType != FUNCTION_TYPE_CAST) {
      pCxt->hasOtherFunc = true;
    }
  } else if (nodeType(pNode) == QUERY_NODE_OPERATOR) {
    SOperatorNode *pOp = (SOperatorNode*)pNode;
    if (!nodesIsBasicArithmeticOp(pOp)) {
      pCxt->hasNotBasicOp = true;
    }
    if (pOp->opType == OP_TYPE_SUB || pOp->opType == OP_TYPE_DIV) {
      if (pOp->pRight) {
        SConditionCheckContext cxt = {.placeholderType = 0};
        nodesWalkExpr(pOp->pRight, conditionOnlyPhAndConstImpl, &cxt);
        pCxt->placeholderAtRight = (cxt.placeholderType != 0);
      }
    }
  }
  return DEAL_RES_CONTINUE;
}

static bool placeHolderCanMakeExternalWindow(int32_t startType, int32_t endType) {
  switch (startType) {
    case FUNCTION_TYPE_TPREV_TS: {
      return endType == FUNCTION_TYPE_TCURRENT_TS || endType == FUNCTION_TYPE_TNEXT_TS;
    }
    case FUNCTION_TYPE_TCURRENT_TS: {
      return endType == FUNCTION_TYPE_TNEXT_TS;
    }
    case FUNCTION_TYPE_TWSTART: {
      return endType == FUNCTION_TYPE_TWEND;
    }
    case FUNCTION_TYPE_TPREV_LOCALTIME: {
      return endType == FUNCTION_TYPE_TNEXT_LOCALTIME || endType == FUNCTION_TYPE_TLOCALTIME;
    }
    case FUNCTION_TYPE_TLOCALTIME: {
      return endType == FUNCTION_TYPE_TNEXT_LOCALTIME;
    }
    case FUNCTION_TYPE_TIDLESTART: {
      return endType == FUNCTION_TYPE_TIDLEEND;
    }
    default: {
      return false;
    }
  }
}

typedef enum {
  STREAM_EXT_BOUND_INVALID = 0,
  STREAM_EXT_BOUND_LOWER,
  STREAM_EXT_BOUND_UPPER,
} EStreamExternalBoundKind;

typedef struct {
  bool hasLower;
  bool hasUpper;
} SStreamExternalBoundKinds;

static bool streamExternalWindowValueIsNonnegative(const SValueNode* pValue, bool allowTimestamp) {
  if (pValue == NULL) return false;
  const int8_t type = pValue->node.resType.type;
  if (IS_UNSIGNED_NUMERIC_TYPE(type)) return pValue->datum.u <= INT64_MAX;
  return (IS_SIGNED_NUMERIC_TYPE(type) || (allowTimestamp && IS_TIMESTAMP_TYPE(type))) && pValue->datum.i >= 0;
}

static bool streamExternalWindowValueIsPositive(const SValueNode* pValue) {
  if (pValue == NULL) return false;
  const int8_t type = pValue->node.resType.type;
  if (IS_UNSIGNED_NUMERIC_TYPE(type)) return pValue->datum.u > 0 && pValue->datum.u <= INT64_MAX;
  return IS_SIGNED_NUMERIC_TYPE(type) && pValue->datum.i > 0;
}

static bool streamExternalWindowPlaceholderSatisfiesShape(const SNode* pNode) {
  if (pNode == NULL || nodeType(pNode) != QUERY_NODE_FUNCTION) {
    return false;
  }

  const SFunctionNode* pFunc = (const SFunctionNode*)pNode;
  switch (pFunc->funcType) {
    case FUNCTION_TYPE_TWSTART:
    case FUNCTION_TYPE_TWEND:
    case FUNCTION_TYPE_TPREV_TS:
    case FUNCTION_TYPE_TNEXT_TS:
    case FUNCTION_TYPE_TCURRENT_TS:
    case FUNCTION_TYPE_TPREV_LOCALTIME:
    case FUNCTION_TYPE_TNEXT_LOCALTIME:
    case FUNCTION_TYPE_TLOCALTIME:
    case FUNCTION_TYPE_TIDLESTART:
    case FUNCTION_TYPE_TIDLEEND:
      break;
    default:
      return false;
  }

  int32_t numParams = LIST_LENGTH(pFunc->pParameterList);
  if ((numParams != 1 && numParams != 2) || nodeType(nodesListGetNode(pFunc->pParameterList, 0)) != QUERY_NODE_VALUE) {
    return false;
  }

  if (numParams == 2) {
    const SNode* pLayer = nodesListGetNode(pFunc->pParameterList, 1);
    if (nodeType(pLayer) != QUERY_NODE_VALUE ||
        !streamExternalWindowValueIsNonnegative((const SValueNode*)pLayer, false)) {
      return false;
    }
  }
  return true;
}

static bool streamExternalWindowOffsetSatisfiesShape(const SNode* pNode) {
  if (streamExternalWindowPlaceholderSatisfiesShape(pNode)) {
    return true;
  }
  if (pNode == NULL || nodeType(pNode) != QUERY_NODE_OPERATOR) {
    return false;
  }

  const SOperatorNode* pOffset = (const SOperatorNode*)pNode;
  if ((pOffset->opType != OP_TYPE_ADD && pOffset->opType != OP_TYPE_SUB) ||
      !streamExternalWindowPlaceholderSatisfiesShape(pOffset->pLeft) || pOffset->pRight == NULL ||
      nodeType(pOffset->pRight) != QUERY_NODE_VALUE) {
    return false;
  }

  const SValueNode* pValue = (const SValueNode*)pOffset->pRight;
  return streamExternalWindowValueIsNonnegative(pValue, true);
}

static bool streamExternalWindowLocaltimePlaceholderSatisfiesShape(const SNode* pNode) {
  if (!streamExternalWindowPlaceholderSatisfiesShape(pNode)) {
    return false;
  }

  const EFunctionType type = ((const SFunctionNode*)pNode)->funcType;
  return type == FUNCTION_TYPE_TPREV_LOCALTIME || type == FUNCTION_TYPE_TLOCALTIME ||
         type == FUNCTION_TYPE_TNEXT_LOCALTIME;
}

static bool streamExternalWindowCastSatisfiesShape(const SNode* pNode) {
  if (pNode == NULL || nodeType(pNode) != QUERY_NODE_FUNCTION) {
    return false;
  }

  const SFunctionNode* pCast = (const SFunctionNode*)pNode;
  if (pCast->funcType != FUNCTION_TYPE_CAST || pCast->node.resType.type != TSDB_DATA_TYPE_TIMESTAMP ||
      LIST_LENGTH(pCast->pParameterList) != 2) {
    return false;
  }

  const SNode* pExpr = nodesListGetNode(pCast->pParameterList, 0);
  if (pExpr == NULL || nodeType(pExpr) != QUERY_NODE_OPERATOR) {
    return false;
  }

  const SOperatorNode* pDivide = (const SOperatorNode*)pExpr;
  if (pDivide->opType != OP_TYPE_DIV || !streamExternalWindowLocaltimePlaceholderSatisfiesShape(pDivide->pLeft) ||
      pDivide->pRight == NULL || nodeType(pDivide->pRight) != QUERY_NODE_VALUE) {
    return false;
  }

  const SValueNode* pDivisor = (const SValueNode*)pDivide->pRight;
  if (!streamExternalWindowValueIsPositive(pDivisor)) {
    return false;
  }

  planDebug("stream external window accepts casted placeholder range, placeholderType:%d",
            ((const SFunctionNode*)pDivide->pLeft)->funcType);
  return true;
}

static EStreamExternalBoundKind streamClassifyExternalWindowBound(const SOperatorNode* pOperator) {
  if (pOperator == NULL || pOperator->pLeft == NULL || pOperator->pRight == NULL ||
      nodeType(pOperator->pLeft) != QUERY_NODE_COLUMN) {
    return STREAM_EXT_BOUND_INVALID;
  }

  const SColumnNode* pTsCol = (const SColumnNode*)pOperator->pLeft;
  if (pTsCol->colType != COLUMN_TYPE_COLUMN || pTsCol->colId != PRIMARYKEY_TIMESTAMP_COL_ID ||
      (!streamExternalWindowOffsetSatisfiesShape(pOperator->pRight) &&
       !streamExternalWindowCastSatisfiesShape(pOperator->pRight))) {
    return STREAM_EXT_BOUND_INVALID;
  }

  switch (pOperator->opType) {
    case OP_TYPE_GREATER_THAN:
    case OP_TYPE_GREATER_EQUAL:
      return STREAM_EXT_BOUND_LOWER;
    case OP_TYPE_LOWER_THAN:
    case OP_TYPE_LOWER_EQUAL:
      return STREAM_EXT_BOUND_UPPER;
    default:
      return STREAM_EXT_BOUND_INVALID;
  }
}

static bool filterHasPlaceHolderRange(const SOperatorNode* pOperator) {
  return streamClassifyExternalWindowBound(pOperator) != STREAM_EXT_BOUND_INVALID;
}

static bool conditionSatisfyExternalWindow(SNode* pCondition, SStreamExternalBoundKinds* pKinds);

static bool logicConditionSatisfyExternalWindow(SLogicConditionNode* pLogicCond, SStreamExternalBoundKinds* pKinds) {
  if (pLogicCond->condType != LOGIC_COND_TYPE_AND || LIST_LENGTH(pLogicCond->pParameterList) == 0) {
    return false;
  }
  SNode* pCondition = NULL;
  FOREACH(pCondition, pLogicCond->pParameterList) {
    if (!conditionSatisfyExternalWindow(pCondition, pKinds)) {
      return false;
    }
  }
  return true;
}

static bool conditionSatisfyExternalWindow(SNode* pCondition, SStreamExternalBoundKinds* pKinds) {
  if (pCondition == NULL) {
    return false;
  }
  if (nodeType(pCondition) == QUERY_NODE_LOGIC_CONDITION) {
    return logicConditionSatisfyExternalWindow((SLogicConditionNode*)pCondition, pKinds);
  }
  if (nodeType(pCondition) != QUERY_NODE_OPERATOR || !filterHasPlaceHolderRange((const SOperatorNode*)pCondition)) {
    return false;
  }

  EStreamExternalBoundKind kind = streamClassifyExternalWindowBound((const SOperatorNode*)pCondition);
  pKinds->hasLower |= kind == STREAM_EXT_BOUND_LOWER;
  pKinds->hasUpper |= kind == STREAM_EXT_BOUND_UPPER;
  return true;
}

static bool timeRangeSatisfyExternalWindow(STimeRangeNode* pTimeRange) {
  if (!pTimeRange || !pTimeRange->pStart || !pTimeRange->pEnd) {
    return false;
  }

  SStreamExternalBoundKinds kinds = {0};
  if (!conditionSatisfyExternalWindow(pTimeRange->pStart, &kinds) ||
      !conditionSatisfyExternalWindow(pTimeRange->pEnd, &kinds)) {
    return false;
  }
  return kinds.hasLower && kinds.hasUpper;
}

static int32_t conditionHasPlaceHolder(SNode* pNode, bool* pHasPlaceHolder) {
  int32_t code = TSDB_CODE_SUCCESS;
  SNode*  pCond = NULL;
  SNode*  pOtherCond = NULL;

  if (!pNode) {
    *pHasPlaceHolder = false;
    return code;
  }

  PAR_ERR_JRET(nodesCloneNode(pNode, &pCond));

  PAR_ERR_JRET(filterPartitionCond(&pCond, NULL, NULL, NULL, &pOtherCond));

  SConditionCheckContext cxt = {.hasPlaceHolder = false};
  nodesWalkExpr(pOtherCond, conditionOnlyPhAndConstImpl, &cxt);
  *pHasPlaceHolder = cxt.hasPlaceHolder;
_return:
  nodesDestroyNode(pOtherCond);
  nodesDestroyNode(pCond);
  return code;
}

static bool streamWindowConstantExprIsSafe(SNode* pNode) {
  if (NULL == pNode) {
    return false;
  }

  if (QUERY_NODE_VALUE == nodeType(pNode)) {
    return true;
  }
  if (QUERY_NODE_FUNCTION == nodeType(pNode)) {
    SFunctionNode* pFunc = (SFunctionNode*)pNode;
    switch (pFunc->funcType) {
      case FUNCTION_TYPE_TWSTART:
      case FUNCTION_TYPE_TWEND:
      case FUNCTION_TYPE_TWDURATION:
      case FUNCTION_TYPE_TWROWNUM:
        if (1 != LIST_LENGTH(pFunc->pParameterList)) {
          return false;
        }
        SNode* pLayer = nodesListGetNode(pFunc->pParameterList, 0);
        return QUERY_NODE_VALUE == nodeType(pLayer) && ((SValueNode*)pLayer)->notReserved;
      default:
        return false;
    }
  }
  if (QUERY_NODE_OPERATOR == nodeType(pNode)) {
    SOperatorNode* pOp = (SOperatorNode*)pNode;
    bool           isComparison = pOp->opType == OP_TYPE_EQUAL || pOp->opType == OP_TYPE_NOT_EQUAL ||
                        pOp->opType == OP_TYPE_GREATER_THAN || pOp->opType == OP_TYPE_GREATER_EQUAL ||
                        pOp->opType == OP_TYPE_LOWER_THAN || pOp->opType == OP_TYPE_LOWER_EQUAL;
    return (isComparison || nodesIsBasicArithmeticOp(pOp)) && streamWindowConstantExprIsSafe(pOp->pLeft) &&
           streamWindowConstantExprIsSafe(pOp->pRight);
  }
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(pNode)) {
    SLogicConditionNode* pLogic = (SLogicConditionNode*)pNode;
    if (LOGIC_COND_TYPE_AND != pLogic->condType || 0 == LIST_LENGTH(pLogic->pParameterList)) {
      return false;
    }
    SNode* pParam = NULL;
    FOREACH(pParam, pLogic->pParameterList) {
      if (!streamWindowConstantExprIsSafe(pParam)) {
        return false;
      }
    }
    return true;
  }
  return false;
}

static EStreamExtPredicateClass streamClassifyExternalWindowPredicate(SNode* pNode) {
  if (NULL == pNode) {
    return STREAM_EXT_PREDICATE_UNSUPPORTED;
  }
  if (QUERY_NODE_OPERATOR == nodeType(pNode) &&
      STREAM_EXT_BOUND_INVALID != streamClassifyExternalWindowBound((SOperatorNode*)pNode)) {
    return STREAM_EXT_PREDICATE_TIME_RANGE;
  }
  if (streamWindowConstantExprIsSafe(pNode)) {
    return STREAM_EXT_PREDICATE_WINDOW_CONSTANT;
  }

  bool hasPlaceHolder = false;
  if (TSDB_CODE_SUCCESS != conditionHasPlaceHolder(pNode, &hasPlaceHolder) || hasPlaceHolder) {
    return STREAM_EXT_PREDICATE_UNSUPPORTED;
  }
  return STREAM_EXT_PREDICATE_ROW;
}

static int32_t streamCollectWindowConditions(SNode* pNode, SNodeList** pConditions) {
  if (NULL == pNode) {
    return TSDB_CODE_SUCCESS;
  }
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(pNode) && LOGIC_COND_TYPE_AND == ((SLogicConditionNode*)pNode)->condType) {
    SNode* pParam = NULL;
    FOREACH(pParam, ((SLogicConditionNode*)pNode)->pParameterList) {
      PLAN_ERR_RET(streamCollectWindowConditions(pParam, pConditions));
    }
    return TSDB_CODE_SUCCESS;
  }
  if (STREAM_EXT_PREDICATE_WINDOW_CONSTANT != streamClassifyExternalWindowPredicate(pNode)) {
    return TSDB_CODE_SUCCESS;
  }

  SNode* pClone = NULL;
  PLAN_ERR_RET(nodesCloneNode(pNode, &pClone));
  int32_t code = nodesListMakeStrictAppend(pConditions, pClone);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(pClone);
  }
  return code;
}

static int32_t streamExtractWindowConditions(SNode* pWhere, SNode** pConditions) {
  if (NULL == pConditions) {
    return TSDB_CODE_INVALID_PARA;
  }
  *pConditions = NULL;

  int32_t    code = TSDB_CODE_SUCCESS;
  SNodeList* pConds = NULL;
  PLAN_ERR_JRET(streamCollectWindowConditions(pWhere, &pConds));
  if (NULL == pConds) {
    return TSDB_CODE_SUCCESS;
  }

  SLogicConditionNode* pLogic = NULL;
  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_LOGIC_CONDITION, (SNode**)&pLogic));
  pLogic->condType = LOGIC_COND_TYPE_AND;
  pLogic->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pLogic->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
  pLogic->pParameterList = pConds;
  pConds = NULL;
  *pConditions = (SNode*)pLogic;
  return TSDB_CODE_SUCCESS;

_return:
  nodesDestroyList(pConds);
  return code;
}

static int32_t streamCollectRowConditions(SNode* pNode, SNodeList** pConditions) {
  if (NULL == pNode) {
    return TSDB_CODE_SUCCESS;
  }
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(pNode) && LOGIC_COND_TYPE_AND == ((SLogicConditionNode*)pNode)->condType) {
    SNode* pParam = NULL;
    FOREACH(pParam, ((SLogicConditionNode*)pNode)->pParameterList) {
      PLAN_ERR_RET(streamCollectRowConditions(pParam, pConditions));
    }
    return TSDB_CODE_SUCCESS;
  }

  EStreamExtPredicateClass cls = streamClassifyExternalWindowPredicate(pNode);
  if (STREAM_EXT_PREDICATE_TIME_RANGE == cls || STREAM_EXT_PREDICATE_WINDOW_CONSTANT == cls) {
    return TSDB_CODE_SUCCESS;
  }

  SNode* pClone = NULL;
  PLAN_ERR_RET(nodesCloneNode(pNode, &pClone));
  int32_t code = nodesListMakeStrictAppend(pConditions, pClone);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(pClone);
  }
  return code;
}

static int32_t streamRemoveWindowConditions(SLogicNode* pRoot) {
  if (NULL == pRoot || NULL == pRoot->pConditions) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t    code = TSDB_CODE_SUCCESS;
  SNodeList* pRows = NULL;
  PLAN_ERR_JRET(streamCollectRowConditions(pRoot->pConditions, &pRows));

  SNode* pNewConditions = NULL;
  PLAN_ERR_JRET(nodesMergeConds(&pNewConditions, &pRows));

  nodesDestroyNode(pRoot->pConditions);
  pRoot->pConditions = pNewConditions;
  return TSDB_CODE_SUCCESS;

_return:
  nodesDestroyList(pRows);
  return code;
}

static bool streamDirectBaseTableProjectionIsSafe(SNodeList* pProjectionList, bool* pUsesStreamPlaceholder) {
  *pUsesStreamPlaceholder = false;
  SNode* pProj = NULL;
  FOREACH(pProj, pProjectionList) {
    SNode* pExpr = QUERY_NODE_TARGET == nodeType(pProj) ? ((STargetNode*)pProj)->pExpr : pProj;
    if (QUERY_NODE_COLUMN == nodeType(pExpr)) {
      continue;
    }
    if (QUERY_NODE_FUNCTION != nodeType(pExpr) || !fmIsPlaceHolderFunc(((SFunctionNode*)pExpr)->funcId)) {
      return false;
    }
    *pUsesStreamPlaceholder = true;
  }
  return true;
}

static bool streamDirectBaseTableMatchesTrigger(const SPlanStreamContext* pStreamCxt, SSelectStmt* pSelect) {
  if (NULL == pStreamCxt || NULL == pStreamCxt->pTriggerTable || NULL == pSelect ||
      QUERY_NODE_REAL_TABLE != nodeType(pStreamCxt->pTriggerTable) ||
      QUERY_NODE_REAL_TABLE != nodeType(pSelect->pFromTable)) {
    return false;
  }

  SRealTableNode* pTrigger = (SRealTableNode*)pStreamCxt->pTriggerTable;
  SRealTableNode* pSource = (SRealTableNode*)pSelect->pFromTable;
  return 0 == strcasecmp(pTrigger->table.dbName, pSource->table.dbName) &&
         0 == strcasecmp(pTrigger->table.tableName, pSource->table.tableName);
}

static bool streamPartitionPlaceholderIsValid(const SPlanStreamContext* pStreamCxt, const SNode* pPlaceholder) {
  if (NULL == pStreamCxt || NULL == pStreamCxt->pTriggerPartitionList ||
      QUERY_NODE_FUNCTION != nodeType(pPlaceholder)) {
    return false;
  }

  SFunctionNode* pFunc = (SFunctionNode*)pPlaceholder;
  if (FUNCTION_TYPE_PLACEHOLDER_COLUMN != pFunc->funcType || LIST_LENGTH(pFunc->pParameterList) < 2) {
    return false;
  }

  SNode* pIndexNode = nodesListGetNode(pFunc->pParameterList, 1);
  if (QUERY_NODE_VALUE != nodeType(pIndexNode)) {
    return false;
  }

  int64_t index = *(int64_t*)nodesGetValueFromNode((SValueNode*)pIndexNode);
  return index > 0 && index <= LIST_LENGTH(pStreamCxt->pTriggerPartitionList);
}

static bool streamPartitionPlaceholderEqualityIsSafe(const SPlanStreamContext* pStreamCxt, const SOperatorNode* pOp,
                                                     bool requirePartitionExprMatch) {
  if (NULL == pOp || OP_TYPE_EQUAL != pOp->opType) {
    return false;
  }

  bool leftIsPlaceholder = QUERY_NODE_FUNCTION == nodeType(pOp->pLeft) &&
                           FUNCTION_TYPE_PLACEHOLDER_COLUMN == ((SFunctionNode*)pOp->pLeft)->funcType;
  bool rightIsPlaceholder = QUERY_NODE_FUNCTION == nodeType(pOp->pRight) &&
                            FUNCTION_TYPE_PLACEHOLDER_COLUMN == ((SFunctionNode*)pOp->pRight)->funcType;
  if (leftIsPlaceholder == rightIsPlaceholder) {
    return false;
  }

  const SNode* pPlaceholder = leftIsPlaceholder ? pOp->pLeft : pOp->pRight;
  const SNode* pColumn = leftIsPlaceholder ? pOp->pRight : pOp->pLeft;
  if (QUERY_NODE_COLUMN != nodeType(pColumn) || !streamPartitionPlaceholderIsValid(pStreamCxt, pPlaceholder)) {
    return false;
  }
  if (!requirePartitionExprMatch) {
    return true;
  }

  SNode*  pIndexNode = nodesListGetNode(((SFunctionNode*)pPlaceholder)->pParameterList, 1);
  int64_t index = *(int64_t*)nodesGetValueFromNode((SValueNode*)pIndexNode);
  return nodesEqualNode(pColumn, nodesListGetNode(pStreamCxt->pTriggerPartitionList, (int32_t)index - 1));
}

static bool streamDirectBaseTableWhereIsSafe(SNode* pNode, const SPlanStreamContext* pStreamCxt,
                                             bool requirePartitionExprMatch) {
  if (NULL == pNode) {
    return true;
  }

  if (QUERY_NODE_LOGIC_CONDITION == nodeType(pNode)) {
    SLogicConditionNode* pLogic = (SLogicConditionNode*)pNode;
    if (LOGIC_COND_TYPE_AND != pLogic->condType || 0 == LIST_LENGTH(pLogic->pParameterList)) {
      return false;
    }
    SNode* pParam = NULL;
    FOREACH(pParam, pLogic->pParameterList) {
      if (!streamDirectBaseTableWhereIsSafe(pParam, pStreamCxt, requirePartitionExprMatch)) {
        return false;
      }
    }
    return true;
  }

  if (QUERY_NODE_OPERATOR != nodeType(pNode) || !nodesIsComparisonOp((SOperatorNode*)pNode)) {
    return false;
  }

  SOperatorNode* pOp = (SOperatorNode*)pNode;
  if (nodesIsUnaryOp(pOp)) {
    if (NULL == pOp->pLeft || NULL != pOp->pRight) {
      return false;
    }
    return QUERY_NODE_COLUMN == nodeType(pOp->pLeft) || QUERY_NODE_VALUE == nodeType(pOp->pLeft);
  }
  if (OP_TYPE_EXISTS == pOp->opType || OP_TYPE_NOT_EXISTS == pOp->opType) {
    return false;
  }
  if (NULL == pOp->pLeft || NULL == pOp->pRight) {
    return false;
  }
  if (QUERY_NODE_FUNCTION == nodeType(pOp->pLeft)) {
    return streamPartitionPlaceholderEqualityIsSafe(pStreamCxt, pOp, requirePartitionExprMatch);
  }
  if (QUERY_NODE_FUNCTION == nodeType(pOp->pRight)) {
    return streamPartitionPlaceholderEqualityIsSafe(pStreamCxt, pOp, requirePartitionExprMatch);
  }
  return (QUERY_NODE_COLUMN == nodeType(pOp->pLeft) || QUERY_NODE_VALUE == nodeType(pOp->pLeft)) &&
         (QUERY_NODE_COLUMN == nodeType(pOp->pRight) || QUERY_NODE_VALUE == nodeType(pOp->pRight));
}

static bool streamDirectBaseTableContainsPartitionPlaceholder(SNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_FUNCTION == nodeType(pNode)) {
    EFunctionType type = ((SFunctionNode*)pNode)->funcType;
    return FUNCTION_TYPE_PLACEHOLDER_COLUMN == type || FUNCTION_TYPE_PLACEHOLDER_TBNAME == type;
  }
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(pNode)) {
    SNode* pParam = NULL;
    FOREACH(pParam, ((SLogicConditionNode*)pNode)->pParameterList) {
      if (streamDirectBaseTableContainsPartitionPlaceholder(pParam)) {
        return true;
      }
    }
  } else if (QUERY_NODE_OPERATOR == nodeType(pNode)) {
    SOperatorNode* pOp = (SOperatorNode*)pNode;
    return streamDirectBaseTableContainsPartitionPlaceholder(pOp->pLeft) ||
           streamDirectBaseTableContainsPartitionPlaceholder(pOp->pRight);
  }
  return false;
}

static bool streamRollupPathPlaceholder(const SNode* pNode) {
  if (pNode == NULL || nodeType(pNode) != QUERY_NODE_FUNCTION) return false;
  const SFunctionNode* pFunc = (const SFunctionNode*)pNode;
  const SNode* pIndex = nodesListGetNode(pFunc->pParameterList, 1);
  return pFunc->funcType == FUNCTION_TYPE_PLACEHOLDER_COLUMN && pIndex != NULL &&
         nodeType(pIndex) == QUERY_NODE_VALUE && ((const SValueNode*)pIndex)->datum.i == 1;
}

static bool streamRollupPathBound(const SNode* pNode, const SColumnNode* pTag, EOperatorType op, char suffix) {
  if (pNode == NULL || nodeType(pNode) != QUERY_NODE_OPERATOR) return false;
  const SOperatorNode* pCompare = (const SOperatorNode*)pNode;
  if (pCompare->opType != op || pCompare->pLeft == NULL || nodeType(pCompare->pLeft) != QUERY_NODE_COLUMN ||
      ((const SColumnNode*)pCompare->pLeft)->colId != pTag->colId ||
      ((const SColumnNode*)pCompare->pLeft)->colType != COLUMN_TYPE_TAG || pCompare->pRight == NULL) {
    return false;
  }
  if (suffix == 0) return streamRollupPathPlaceholder(pCompare->pRight);
  if (nodeType(pCompare->pRight) != QUERY_NODE_FUNCTION) return false;
  const SFunctionNode* pConcat = (const SFunctionNode*)pCompare->pRight;
  if (pConcat->funcType != FUNCTION_TYPE_CONCAT || LIST_LENGTH(pConcat->pParameterList) != 2 ||
      !streamRollupPathPlaceholder(nodesListGetNode(pConcat->pParameterList, 0))) {
    return false;
  }
  const SValueNode* pSuffix = (const SValueNode*)nodesListGetNode(pConcat->pParameterList, 1);
  return pSuffix != NULL && nodeType(pSuffix) == QUERY_NODE_VALUE && !pSuffix->isNull &&
         pSuffix->node.resType.type == TSDB_DATA_TYPE_VARCHAR && pSuffix->datum.p != NULL &&
         varDataLen(pSuffix->datum.p) == 1 && varDataVal(pSuffix->datum.p)[0] == suffix;
}

static bool streamRollupPathCondition(const SNode* pNode, const SColumnNode* pTag) {
  if (pNode == NULL || nodeType(pNode) != QUERY_NODE_LOGIC_CONDITION) return false;
  const SLogicConditionNode* pOr = (const SLogicConditionNode*)pNode;
  if (pOr->condType != LOGIC_COND_TYPE_OR || LIST_LENGTH(pOr->pParameterList) != 2 ||
      !streamRollupPathBound(nodesListGetNode(pOr->pParameterList, 0), pTag, OP_TYPE_EQUAL, 0)) {
    return false;
  }
  const SNode* pRange = nodesListGetNode(pOr->pParameterList, 1);
  if (pRange == NULL || nodeType(pRange) != QUERY_NODE_LOGIC_CONDITION) return false;
  const SLogicConditionNode* pAnd = (const SLogicConditionNode*)pRange;
  return pAnd->condType == LOGIC_COND_TYPE_AND && LIST_LENGTH(pAnd->pParameterList) == 2 &&
         streamRollupPathBound(nodesListGetNode(pAnd->pParameterList, 0), pTag, OP_TYPE_GREATER_EQUAL, '.') &&
         streamRollupPathBound(nodesListGetNode(pAnd->pParameterList, 1), pTag, OP_TYPE_LOWER_THAN, '/');
}

static bool streamRollupWindowBound(const SNode* pNode) {
  if (pNode == NULL || nodeType(pNode) != QUERY_NODE_OPERATOR) return false;
  const SOperatorNode* pOp = (const SOperatorNode*)pNode;
  EStreamExternalBoundKind bound = streamClassifyExternalWindowBound(pOp);
  if (bound == STREAM_EXT_BOUND_INVALID || nodeType(pOp->pRight) != QUERY_NODE_FUNCTION) return false;
  const SFunctionNode* pTime = (const SFunctionNode*)pOp->pRight;
  return LIST_LENGTH(pTime->pParameterList) == 1 &&
         pTime->funcType == (bound == STREAM_EXT_BOUND_LOWER ? FUNCTION_TYPE_TWSTART : FUNCTION_TYPE_TWEND);
}

static bool streamRollupAggregateCanMerge(const SFunctionNode* pFunc) {
  const SNode* pArgument = nodesListGetNode(pFunc->pParameterList, 0);
  if (pFunc->isDistinct || LIST_LENGTH(pFunc->pParameterList) != 1 || pArgument == NULL ||
      nodeType(pArgument) != QUERY_NODE_COLUMN) {
    return false;
  }
  int32_t type = ((const SColumnNode*)pArgument)->node.resType.type;
  switch (pFunc->funcType) {
    case FUNCTION_TYPE_COUNT:
      return true;
    case FUNCTION_TYPE_SUM:
    case FUNCTION_TYPE_AVG:
    case FUNCTION_TYPE_SPREAD:
      return IS_NUMERIC_TYPE(type) && !IS_DECIMAL_TYPE(type);
    case FUNCTION_TYPE_MIN:
    case FUNCTION_TYPE_MAX:
      return IS_SIGNED_NUMERIC_TYPE(type) || IS_FLOAT_TYPE(type);
    default:
      return false;
  }
}

static bool streamRollupAggregateEligible(const SPlanStreamContext* pStream, const SSelectStmt* pSelect) {
  if (LIST_LENGTH(pStream->pTriggerRollupTagList) != 1 || pStream->isNestedWindow ||
      pStream->triggerWinType != QUERY_NODE_INTERVAL_WINDOW || pStream->pTriggerTable == NULL ||
      (nodeType(pStream->pTriggerTable) != QUERY_NODE_REAL_TABLE &&
       nodeType(pStream->pTriggerTable) != QUERY_NODE_VIRTUAL_TABLE) ||
      nodeType(pSelect->pFromTable) != QUERY_NODE_VIRTUAL_TABLE || pSelect->pWhere == NULL ||
      pSelect->pPartitionByList != NULL || pSelect->pGroupByList != NULL || pSelect->pHaving != NULL ||
      pSelect->pLimit != NULL || pSelect->pSlimit != NULL || pSelect->pOrderByList != NULL ||
      pSelect->hasIndefiniteRowsFunc || pSelect->hasMultiRowsFunc) {
    return false;
  }
  const SVirtualTableNode* pSource = (const SVirtualTableNode*)pSelect->pFromTable;
  const STableNode* pTrigger = (const STableNode*)pStream->pTriggerTable;
  if (pSource->pMeta == NULL || !pSource->pMeta->virtualStb || pSource->pMeta->tableType != TSDB_SUPER_TABLE ||
      pSource->pAlignCols != NULL || pSource->hasReferenceBinding || taosArrayGetSize(pSource->pExtSourceNames) != 0 ||
      strcmp(pSource->table.dbName, pTrigger->dbName) != 0 ||
      strcmp(pSource->table.tableName, pTrigger->tableName) != 0) {
    return false;
  }
  const SNode* pTagNode = nodesListGetNode(pStream->pTriggerRollupTagList, 0);
  if (pTagNode == NULL || nodeType(pTagNode) != QUERY_NODE_COLUMN) return false;
  const SColumnNode* pTag = (const SColumnNode*)pTagNode;
  if (pTag->node.resType.type != TSDB_DATA_TYPE_VARCHAR) return false;

  bool hasPath = streamRollupPathCondition(pSelect->pWhere, pTag);
  if (!hasPath && nodeType(pSelect->pWhere) == QUERY_NODE_LOGIC_CONDITION) {
    const SLogicConditionNode* pWhere = (const SLogicConditionNode*)pSelect->pWhere;
    if (pWhere->condType != LOGIC_COND_TYPE_AND) return false;
    SNode* pTerm = NULL;
    FOREACH(pTerm, pWhere->pParameterList) {
      if (streamRollupPathCondition(pTerm, pTag)) {
        if (hasPath) return false;
        hasPath = true;
      } else if (!streamRollupWindowBound(pTerm)) {
        return false;
      }
    }
  }
  if (!hasPath) {
    planDebug("rollup aggregate path check failed for tag:%d", pTag->colId);
    return false;
  }

  const SNode* pFirst = nodesListGetNode(pSelect->pProjectionList, 0);
  if (pFirst == NULL || nodeType(pFirst) != QUERY_NODE_FUNCTION ||
      ((const SFunctionNode*)pFirst)->funcType != FUNCTION_TYPE_TWEND) {
    return false;
  }
  bool hasAggregate = false;
  SNode* pProjection = NULL;
  FOREACH(pProjection, pSelect->pProjectionList) {
    if (nodeType(pProjection) != QUERY_NODE_FUNCTION) return false;
    const SFunctionNode* pFunc = (const SFunctionNode*)pProjection;
    if (pFunc->funcType == FUNCTION_TYPE_TWEND || pFunc->funcType == FUNCTION_TYPE_PLACEHOLDER_ROLLUP_TBCOUNT) continue;
    if (!streamRollupAggregateCanMerge(pFunc)) return false;
    hasAggregate = true;
  }
  return hasAggregate;
}

static bool streamDirectBaseTablePartitionPlaceholdersMatch(SNode* pNode, const SPlanStreamContext* pStreamCxt) {
  if (NULL == pNode || !streamDirectBaseTableContainsPartitionPlaceholder(pNode)) {
    return true;
  }
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(pNode)) {
    SLogicConditionNode* pLogic = (SLogicConditionNode*)pNode;
    if (LOGIC_COND_TYPE_AND != pLogic->condType) {
      return false;
    }
    SNode* pParam = NULL;
    FOREACH(pParam, pLogic->pParameterList) {
      if (!streamDirectBaseTablePartitionPlaceholdersMatch(pParam, pStreamCxt)) {
        return false;
      }
    }
    return true;
  }
  if (QUERY_NODE_OPERATOR != nodeType(pNode)) {
    return false;
  }

  SOperatorNode* pOp = (SOperatorNode*)pNode;
  if (QUERY_NODE_FUNCTION == nodeType(pOp->pLeft) || QUERY_NODE_FUNCTION == nodeType(pOp->pRight)) {
    return streamPartitionPlaceholderEqualityIsSafe(pStreamCxt, pOp, true);
  }
  return streamDirectBaseTablePartitionPlaceholdersMatch(pOp->pLeft, pStreamCxt) &&
         streamDirectBaseTablePartitionPlaceholdersMatch(pOp->pRight, pStreamCxt);
}

static bool streamDirectBaseTableIsBroadcastSafe(const SPlanStreamContext* pStreamCxt, SSelectStmt* pSelect,
                                                 bool allowGroupStaticDimensionFilter) {
  if (NULL == pSelect || NULL == pSelect->pFromTable || QUERY_NODE_REAL_TABLE != nodeType(pSelect->pFromTable) ||
      NULL != pSelect->pTimeRange ||
      (NULL != pSelect->pWindow && QUERY_NODE_EXTERNAL_WINDOW != nodeType(pSelect->pWindow)) || pSelect->joinContains ||
      pSelect->hasAggFuncs || pSelect->hasIndefiniteRowsFunc || pSelect->hasMultiRowsFunc ||
      NULL != pSelect->pPartitionByList || NULL != pSelect->pGroupByList || NULL != pSelect->pOrderByList ||
      NULL != pSelect->pLimit || NULL != pSelect->pSlimit || pSelect->hasInterpFunc || pSelect->hasUniqueFunc ||
      pSelect->hasTailFunc || pSelect->hasForecastFunc) {
    return false;
  }
  if (SP_PARTITION_ROWS == ((SRealTableNode*)pSelect->pFromTable)->placeholderType) {
    return false;
  }
  if (!streamDirectBaseTableWhereIsSafe(pSelect->pWhere, pStreamCxt, !allowGroupStaticDimensionFilter)) {
    return false;
  }
  if (streamDirectBaseTableContainsPartitionPlaceholder(pSelect->pWhere) &&
      (!allowGroupStaticDimensionFilter && !streamDirectBaseTableMatchesTrigger(pStreamCxt, pSelect))) {
    return false;
  }
  bool usesStreamPlaceholder = false;
  if (!streamDirectBaseTableProjectionIsSafe(pSelect->pProjectionList, &usesStreamPlaceholder)) {
    return false;
  }
  return usesStreamPlaceholder;
}

static int32_t streamConditionHasUnsupportedPlaceHolder(SNode* pNode, bool* pHasPlaceHolder) {
  if (NULL == pNode) {
    *pHasPlaceHolder = false;
    return TSDB_CODE_SUCCESS;
  }
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(pNode) && LOGIC_COND_TYPE_AND == ((SLogicConditionNode*)pNode)->condType) {
    SNode* pParam = NULL;
    FOREACH(pParam, ((SLogicConditionNode*)pNode)->pParameterList) {
      PLAN_ERR_RET(streamConditionHasUnsupportedPlaceHolder(pParam, pHasPlaceHolder));
      if (*pHasPlaceHolder) {
        return TSDB_CODE_SUCCESS;
      }
    }
    return TSDB_CODE_SUCCESS;
  }
  if (STREAM_EXT_PREDICATE_WINDOW_CONSTANT == streamClassifyExternalWindowPredicate(pNode)) {
    *pHasPlaceHolder = false;
    return TSDB_CODE_SUCCESS;
  }
  return conditionHasPlaceHolder(pNode, pHasPlaceHolder);
}

static bool streamSelectIsDerivedWrapper(SSelectStmt* pSelect) {
  return NULL != pSelect && NULL != pSelect->pFromTable && QUERY_NODE_TEMP_TABLE == nodeType(pSelect->pFromTable);
}

static EDealRes streamSelectHasWindowFuncWalker(SNode* pNode, void* pContext) {
  if (QUERY_NODE_FUNCTION == nodeType(pNode) && NULL != ((SFunctionNode*)pNode)->pOver) {
    *(bool*)pContext = true;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

static bool streamSelectHasWindowFunc(SSelectStmt* pSelect) {
  if (pSelect == NULL) {
    return false;
  }
  bool hasWindowFunc = false;
  nodesWalkExprs(pSelect->pProjectionList, streamSelectHasWindowFuncWalker, &hasWindowFunc);
  if (!hasWindowFunc) {
    nodesWalkExprs(pSelect->pOrderByList, streamSelectHasWindowFuncWalker, &hasWindowFunc);
  }
  if (!hasWindowFunc) {
    nodesWalkExpr(pSelect->pHaving, streamSelectHasWindowFuncWalker, &hasWindowFunc);
  }
  return hasWindowFunc;
}

static bool streamExprOnlyUsesWindowConstants(SNode* pNode) {
  if (NULL == pNode) {
    return false;
  }

  switch (nodeType(pNode)) {
    case QUERY_NODE_VALUE:
      return true;
    case QUERY_NODE_COLUMN: {
      SColumnNode* pCol = (SColumnNode*)pNode;
      if (pCol->colType == COLUMN_TYPE_WINDOW_START || pCol->colType == COLUMN_TYPE_WINDOW_END) {
        return pCol->colId == PRIMARYKEY_TIMESTAMP_COL_ID;
      }
      return pCol->colType == COLUMN_TYPE_WINDOW_DURATION;
    }
    case QUERY_NODE_FUNCTION: {
      SFunctionNode* pFunc = (SFunctionNode*)pNode;
      if (NULL != pFunc->pOver || fmIsAggFunc(pFunc->funcId)) {
        return false;
      }
      if (pFunc->funcType == FUNCTION_TYPE_TWSTART || pFunc->funcType == FUNCTION_TYPE_TWEND ||
          pFunc->funcType == FUNCTION_TYPE_TWDURATION) {
        return streamWindowPlaceholderIsCurrent(pFunc);
      }
      if (pFunc->funcType != FUNCTION_TYPE_CAST || NULL == pFunc->pParameterList) {
        return false;
      }
      SNode* pParam = NULL;
      FOREACH(pParam, pFunc->pParameterList) {
        if (!streamExprOnlyUsesWindowConstants(pParam)) {
          return false;
        }
      }
      return true;
    }
    case QUERY_NODE_OPERATOR: {
      SOperatorNode* pOp = (SOperatorNode*)pNode;
      switch (pOp->opType) {
        case OP_TYPE_ADD:
        case OP_TYPE_SUB:
        case OP_TYPE_MULTI:
        case OP_TYPE_DIV:
        case OP_TYPE_REM:
        case OP_TYPE_MINUS:
          break;
        default:
          return false;
      }
      return streamExprOnlyUsesWindowConstants(pOp->pLeft) &&
             (NULL == pOp->pRight || streamExprOnlyUsesWindowConstants(pOp->pRight));
    }
    default:
      return false;
  }
}

static bool streamLastPartialStateFits(const SFunctionNode* pFunc, const SColumnNode* pValueCol) {
  SDataType stateType = pValueCol->node.resType;
  getLastCacheDataType(&stateType, pFunc->hasPk ? pFunc->pkBytes : 0);
  // firstLastPartialFinalize() stores the serialized state payload length in
  // VarDataLenT (uint16_t). getLastCacheDataType() adds the result cell's own
  // VARCHAR header, so only the payload bytes count toward UINT16_MAX.
  const int64_t maxStateCellBytes = (int64_t)UINT16_MAX + (int64_t)VARSTR_HEADER_SIZE;
  return stateType.bytes >= (int32_t)VARSTR_HEADER_SIZE && (int64_t)stateType.bytes <= maxStateCellBytes;
}

static bool streamProjectionIsPureLast(SNode* pNode, int32_t* pLastCount) {
  if (NULL == pNode) {
    return false;
  }
  if (nodeType(pNode) == QUERY_NODE_FUNCTION) {
    SFunctionNode* pFunc = (SFunctionNode*)pNode;
    if (pFunc->funcType == FUNCTION_TYPE_LAST) {
      if (NULL != pFunc->pOver || pFunc->isDistinct || LIST_LENGTH(pFunc->pParameterList) != 2) {
        return false;
      }
      SNode* pValue = nodesListGetNode(pFunc->pParameterList, 0);
      SNode* pTs = nodesListGetNode(pFunc->pParameterList, 1);
      if (NULL == pValue || nodeType(pValue) != QUERY_NODE_COLUMN || NULL == pTs ||
          nodeType(pTs) != QUERY_NODE_COLUMN) {
        return false;
      }

      SColumnNode* pValueCol = (SColumnNode*)pValue;
      SColumnNode* pTsCol = (SColumnNode*)pTs;
      if (pValueCol->colType != COLUMN_TYPE_COLUMN || pValueCol->isPrimTs ||
          pValueCol->colId == PRIMARYKEY_TIMESTAMP_COL_ID || pValueCol->tableHasPk || pValueCol->isPk ||
          pTsCol->colType != COLUMN_TYPE_COLUMN || !pTsCol->isPrimTs || pTsCol->tableHasPk || pTsCol->isPk) {
        return false;
      }
      // A virtual child can override the stable-level reference with a wider
      // source column. The declared virtual width therefore does not bound a
      // per-source partial LAST state; keep varlen projections on the
      // ExternalWindow path where sorting precedes the final value selection.
      if (IS_VAR_DATA_TYPE(pValueCol->node.resType.type) ||
          !streamLastPartialStateFits(pFunc, pValueCol)) {
        return false;
      }
      (*pLastCount)++;
      return true;
    }
  }
  return streamExprOnlyUsesWindowConstants(pNode);
}

// A direct pure-LAST aggregate over a virtual supertable can use the existing
// VTB_AGG pushdown, which aggregates LAST on each source vnode before merging.
// Keeping the external-window shape instead materializes every source row,
// merges it into wide virtual rows, sorts, and only then evaluates LAST.
static bool streamSelectCanUseVtbAggLast(const SSelectStmt* pSelect, const SPlanStreamContext* pStreamCxt) {
  if (NULL == pSelect || NULL == pStreamCxt || !pSelect->hasAggFuncs || NULL == pSelect->pFromTable ||
      nodeType(pSelect->pFromTable) != QUERY_NODE_VIRTUAL_TABLE) {
    return false;
  }
  // Fixed interval/period snapshots can execute independently per window.
  // Nested, event and state triggers still rely on the external-window lineage.
  if (pStreamCxt->isNestedWindow ||
      (pStreamCxt->triggerWinType != QUERY_NODE_INTERVAL_WINDOW &&
       pStreamCxt->triggerWinType != QUERY_NODE_PERIOD_WINDOW)) {
    return false;
  }
  // Low-latency notify calls that also write a table can clear the shared
  // output block before notification serialization. Keep the external-window
  // path, which prepares notification content before writing.
  if (pStreamCxt->hasNotify && pStreamCxt->hasOutputTable) {
    return false;
  }

  const SVirtualTableNode* pTable = (const SVirtualTableNode*)pSelect->pFromTable;
  if (NULL == pTable->pMeta || !pTable->pMeta->virtualStb || pTable->pMeta->tableType != TSDB_SUPER_TABLE ||
      pTable->pMeta->tableInfo.precision != TSDB_TIME_PRECISION_MILLI ||
      NULL != pTable->pAlignCols || pTable->hasFilterCond || pTable->hasReferenceBinding) {
    return false;
  }
  if (pTable->pExtSourceNames != NULL && taosArrayGetSize(pTable->pExtSourceNames) > 0) {
    return false;
  }
  if (NULL != pSelect->pWhere || NULL != pSelect->pHaving || NULL != pSelect->pGroupByList ||
      NULL != pSelect->pOrderByList || NULL != pSelect->pWindow || pSelect->isDistinct ||
      NULL != pSelect->pLimit || NULL != pSelect->pSlimit || NULL != pSelect->pFill ||
      hasEffectivePartition(pSelect) || !timeRangeSatisfyExternalWindow((STimeRangeNode*)pSelect->pTimeRange)) {
    return false;
  }

  int32_t lastCount = 0;
  SNode*  pProjection = NULL;
  FOREACH(pProjection, pSelect->pProjectionList) {
    if (!streamProjectionIsPureLast(pProjection, &lastCount)) {
      return false;
    }
  }
  return lastCount > 0;
}

static EDealRes streamCheckCumulativeWindowExpr(SNode* pNode, void* pContext) {
  if (nodeType(pNode) == QUERY_NODE_FUNCTION) {
    const SFunctionNode* func = (const SFunctionNode*)pNode;
    const SNode* input = nodesListGetNode(func->pParameterList, 0);
    if ((fmIsIndefiniteRowsFunc(func->funcId) && !fmIsCumulativeFunc(func->funcId)) ||
        (func->funcType == FUNCTION_TYPE_DIFF &&
         (LIST_LENGTH(func->pParameterList) != 2 || input == NULL || nodeType(input) != QUERY_NODE_COLUMN)) ||
        func->funcType == FUNCTION_TYPE_LEAD || func->funcType == FUNCTION_TYPE_FILL_NEXT ||
        (fmIsPlaceHolderFunc(func->funcId) && func->funcType != FUNCTION_TYPE_TWSTART &&
         func->funcType != FUNCTION_TYPE_TWEND)) {
      *(bool*)pContext = false;
      return DEAL_RES_END;
    }
  }
  return DEAL_RES_CONTINUE;
}

static bool streamCanBatchCumulativeWindows(const SPlanContext* plan, const SSelectStmt* select) {
  const SPlanStreamContext* stream = &plan->streamCxt;
  if (select->hasAggFuncs || select->hasGenericAnalysisFunc || select->pOrderByList != NULL ||
      select->pFill != NULL || select->pHaving != NULL || stream->isNestedWindow || stream->hasForceOutput ||
      stream->hasNotify || stream->triggerWinType != QUERY_NODE_INTERVAL_WINDOW ||
      plan->pAstRoot != (const SNode*)select) {
    return false;
  }
  if (nodeType(select->pFromTable) == QUERY_NODE_REAL_TABLE) {
    const SRealTableNode* table = (const SRealTableNode*)select->pFromTable;
    if (table->pMeta == NULL || table->placeholderType != SP_NONE ||
        (table->pMeta->tableType != TSDB_NORMAL_TABLE && table->pMeta->tableType != TSDB_CHILD_TABLE)) {
      return false;
    }
  } else if (nodeType(select->pFromTable) == QUERY_NODE_VIRTUAL_TABLE) {
    const SVirtualTableNode* table = (const SVirtualTableNode*)select->pFromTable;
    if (table->pMeta == NULL || table->pAlignCols != NULL || table->hasFilterCond || table->hasReferenceBinding ||
        taosArrayGetSize(table->pExtSourceNames) != 0 ||
        (table->placeholderType != SP_PARTITION_TBNAME &&
         (table->placeholderType != SP_NONE ||
          (table->pMeta->tableType != TSDB_VIRTUAL_NORMAL_TABLE && table->pMeta->tableType != TSDB_VIRTUAL_CHILD_TABLE)))) {
      return false;
    }
  } else {
    return false;
  }
  const STimeRangeNode* range = (const STimeRangeNode*)select->pTimeRange;
  if (range == NULL || range->pStart == NULL || range->pEnd == NULL || nodeType(range->pStart) != QUERY_NODE_OPERATOR ||
      nodeType(range->pEnd) != QUERY_NODE_OPERATOR) {
    return false;
  }
  const SOperatorNode* start = (const SOperatorNode*)range->pStart;
  const SOperatorNode* end = (const SOperatorNode*)range->pEnd;
  if (streamClassifyExternalWindowBound(start) != STREAM_EXT_BOUND_LOWER ||
      streamClassifyExternalWindowBound(end) != STREAM_EXT_BOUND_UPPER ||
      nodeType(start->pRight) != QUERY_NODE_FUNCTION || nodeType(end->pRight) != QUERY_NODE_FUNCTION ||
      ((const SFunctionNode*)start->pRight)->funcType != FUNCTION_TYPE_TWSTART ||
      ((const SFunctionNode*)end->pRight)->funcType != FUNCTION_TYPE_TWEND ||
      LIST_LENGTH(((const SFunctionNode*)start->pRight)->pParameterList) != 1 ||
      LIST_LENGTH(((const SFunctionNode*)end->pRight)->pParameterList) != 1) {
    return false;
  }
  bool supported = true;
  nodesWalkExprs(select->pProjectionList, streamCheckCumulativeWindowExpr, &supported);
  return supported;
}

static bool streamSelectCanBatchVirtualDiff(const SPlanContext* pPlanCxt, SSelectStmt* pSelect) {
  const SPlanStreamContext* pStreamCxt = &pPlanCxt->streamCxt;
  if (pPlanCxt->pAstRoot != (SNode*)pSelect || pStreamCxt->isNestedWindow ||
      pStreamCxt->triggerWinType != QUERY_NODE_INTERVAL_WINDOW || pStreamCxt->hasNotify ||
      pStreamCxt->hasForceOutput || pSelect->hasAggFuncs || pSelect->pOrderByList != NULL ||
      nodeType(pSelect->pFromTable) != QUERY_NODE_VIRTUAL_TABLE) {
    return false;
  }

  const SVirtualTableNode* pTable = (const SVirtualTableNode*)pSelect->pFromTable;
  if (pTable->placeholderType != SP_PARTITION_TBNAME || pTable->pAlignCols != NULL ||
      pTable->hasFilterCond || pTable->hasReferenceBinding || taosArrayGetSize(pTable->pExtSourceNames) != 0) {
    return false;
  }

  bool hasDiff = false;
  SNode* pExpr = NULL;
  FOREACH(pExpr, pSelect->pProjectionList) {
    if (nodeType(pExpr) == QUERY_NODE_FUNCTION && ((SFunctionNode*)pExpr)->funcType == FUNCTION_TYPE_DIFF) {
      const SFunctionNode* pDiff = (const SFunctionNode*)pExpr;
      const SNode* pInput = nodesListGetNode(pDiff->pParameterList, 0);
      const SNode* pTs = nodesListGetNode(pDiff->pParameterList, 1);
      if (hasDiff || pDiff->pOver != NULL || pDiff->isDistinct || LIST_LENGTH(pDiff->pParameterList) != 2 ||
          pInput == NULL || nodeType(pInput) != QUERY_NODE_COLUMN ||
          ((const SColumnNode*)pInput)->colType != COLUMN_TYPE_COLUMN ||
          pTs == NULL || nodeType(pTs) != QUERY_NODE_COLUMN || !((const SColumnNode*)pTs)->isPrimTs) {
        return false;
      }
      hasDiff = true;
    } else if (!streamExprOnlyUsesWindowConstants(pExpr)) {
      return false;
    }
  }
  return hasDiff;
}

static int32_t streamCurrentSelectSatisfyExternalWindow(SLogicPlanContext* pCxt, SSelectStmt* pSelect,
                                                        bool allowGroupStaticDimensionFilter, bool* pSatisfy) {
  *pSatisfy = false;
  if (NULL == pSelect || NULL == pSelect->pFromTable) {
    return TSDB_CODE_SUCCESS;
  }

  bool hasPlaceHolderCond = false;
  PAR_ERR_RET(streamConditionHasUnsupportedPlaceHolder(pSelect->pWhere, &hasPlaceHolderCond));

  ENodeType fromType = nodeType(pSelect->pFromTable);
  bool      safeExtJoin = QUERY_NODE_JOIN_TABLE == fromType &&
                     streamExtJoinTableIsSafe(&pCxt->pPlanCxt->streamCxt, (SJoinTableNode*)pSelect->pFromTable);
  bool safeBroadcast =
      streamDirectBaseTableIsBroadcastSafe(&pCxt->pPlanCxt->streamCxt, pSelect, allowGroupStaticDimensionFilter);
  planDebug("stream external window evaluate select: fromType=%d hasPlaceHolder=%d treeChecked=%d treeEnabled=%d",
            fromType, hasPlaceHolderCond, pCxt->streamExtWindowTreeChecked, pCxt->streamExtWindowTreeEnabled);

  if (!allowGroupStaticDimensionFilter && QUERY_NODE_REAL_TABLE == fromType &&
      streamDirectBaseTableContainsPartitionPlaceholder(pSelect->pWhere) &&
      (!streamDirectBaseTableMatchesTrigger(&pCxt->pPlanCxt->streamCxt, pSelect) ||
       !streamDirectBaseTablePartitionPlaceholdersMatch(pSelect->pWhere, &pCxt->pPlanCxt->streamCxt))) {
    planDebug("%s", "stream external window disabled: direct table partition placeholder is not trigger-identical");
    return TSDB_CODE_SUCCESS;
  }

  // SELECT DISTINCT is materialized as a plain hash aggregate stacked above the external window
  // node. That operator switches aggregation context on groupId only and never splits rows by the
  // external-window lineage, so rows belonging to different trigger windows carried by one
  // calculation request would be merged into a single distinct set. Disable external window here so
  // every select level of the tree, not only derived wrappers, keeps trigger windows isolated.
  if (pSelect->isDistinct) {
    planDebug("%s", "stream external window disabled: select distinct cannot isolate trigger windows");
    return TSDB_CODE_SUCCESS;
  }

  // Derived-wrapper parents carry no time range of their own; the parser only
  // extracts a TIME_RANGE for direct table sources. Their boundary validity is
  // checked recursively against the inner select tree instead.
  if (QUERY_NODE_TEMP_TABLE != fromType && !safeExtJoin && !safeBroadcast &&
      !timeRangeSatisfyExternalWindow((STimeRangeNode*)pSelect->pTimeRange)) {
    planDebug("%s", "stream external window disabled: select time range does not match trigger window placeholders");
    return TSDB_CODE_SUCCESS;
  }

  // FORECAST consumes a complete series. Reset its executor for each trigger
  // window instead of passing multiple windows through one forecast.
  if (pSelect->hasForecastFunc) {
    planDebug("%s", "stream external window disabled: forecast requires per-window execution");
    return TSDB_CODE_SUCCESS;
  }

  if (pSelect->hasIndefiniteRowsFunc && !streamSelectCanBatchVirtualDiff(pCxt->pPlanCxt, pSelect) &&
      !streamCanBatchCumulativeWindows(pCxt->pPlanCxt, pSelect)) {
    planDebug("%s", "stream external window disabled: indefinite-row functions use per-window scans");
    return TSDB_CODE_SUCCESS;
  }

  if (NULL != pSelect->pWindow || hasEffectivePartition(pSelect) || NULL != pSelect->pGroupByList ||
      !inStreamCalcClause(pCxt->pPlanCxt) || (hasPlaceHolderCond && !safeBroadcast) ||
      (QUERY_NODE_JOIN_TABLE == fromType && !safeExtJoin) || NULL != pSelect->pSlimit || NULL != pSelect->pLimit ||
      pCxt->pPlanCxt->streamCxt.disableExtWindow || pSelect->hasInterpFunc || pSelect->hasUniqueFunc ||
      pSelect->hasMultiRowsFunc || pSelect->hasTailFunc ||
      (pSelect->pOrderByList != NULL && pCxt->pPlanCxt->streamCxt.hasForceOutput)) {
    return TSDB_CODE_SUCCESS;
  }

  if (pCxt->pPlanCxt->streamCxt.hasNotify || pCxt->pPlanCxt->streamCxt.hasForceOutput) {
    // stream has notify or force output, external window node must be the root node, if not, do not use external window
    if (pSelect->pFill || pSelect->hasInterpFunc || pSelect->hasForecastFunc || pSelect->hasGenericAnalysisFunc ||
        pSelect->pOrderByList) {
      return TSDB_CODE_SUCCESS;
    }
  }

  if (pCxt->pPlanCxt->pAstRoot == (SNode*)pSelect &&
      streamSelectCanUseVtbAggLast(pSelect, &pCxt->pPlanCxt->streamCxt)) {
    planDebug("%s", "stream external window disabled: pure LAST virtual supertable aggregate uses VTB_AGG pushdown");
    return TSDB_CODE_SUCCESS;
  }

  *pSatisfy = true;
  planDebug("stream external window select accepted: indefiniteRows=%d", pSelect->hasIndefiniteRowsFunc);
  return TSDB_CODE_SUCCESS;
}

static int32_t streamSelectTreeSatisfyExternalWindow(SLogicPlanContext* pCxt, SNode* pStmt,
                                                     bool allowGroupStaticDimensionFilter, bool* pSatisfy);

static int32_t streamTableTreeSatisfyExternalWindow(SLogicPlanContext* pCxt, SNode* pTable,
                                                    SSelectStmt* pParentSelect, bool allowGroupStaticDimensionFilter,
                                                    bool* pSatisfy) {
  if (NULL == pTable || !*pSatisfy) {
    return TSDB_CODE_SUCCESS;
  }

  switch (nodeType(pTable)) {
    case QUERY_NODE_TEMP_TABLE:
      // The wrapper gate only applies when the parent select consumes this derived table as its sole
      // source: in that shape the parent operators are materialized directly above the external window
      // node. When the derived table is one input of a join, the parent operators sit above the whole
      // join and must not disable the external window of the join inputs.
      if (streamSelectIsDerivedWrapper(pParentSelect) && pParentSelect->pFromTable == pTable &&
          (pParentSelect->hasAggFuncs || pParentSelect->hasGenericAnalysisFunc ||
           streamSelectHasWindowFunc(pParentSelect))) {
        planDebug("%s", "stream external window disabled: unsafe derived wrapper parent operator");
        *pSatisfy = false;
        return TSDB_CODE_SUCCESS;
      }
      return streamSelectTreeSatisfyExternalWindow(pCxt, ((STempTableNode*)pTable)->pSubquery,
                                                   allowGroupStaticDimensionFilter, pSatisfy);
    case QUERY_NODE_JOIN_TABLE: {
      SJoinTableNode* pJoin = (SJoinTableNode*)pTable;
      PLAN_ERR_RET(streamTableTreeSatisfyExternalWindow(pCxt, pJoin->pLeft, pParentSelect, true, pSatisfy));
      if (!*pSatisfy) {
        return TSDB_CODE_SUCCESS;
      }
      return streamTableTreeSatisfyExternalWindow(pCxt, pJoin->pRight, pParentSelect, true, pSatisfy);
    }
    default:
      return TSDB_CODE_SUCCESS;
  }
}

static int32_t streamSelectTreeSatisfyExternalWindow(SLogicPlanContext* pCxt, SNode* pStmt,
                                                     bool allowGroupStaticDimensionFilter, bool* pSatisfy) {
  if (NULL == pStmt || !*pSatisfy) {
    return TSDB_CODE_SUCCESS;
  }
  if (QUERY_NODE_SELECT_STMT != nodeType(pStmt)) {
    *pSatisfy = false;
    return TSDB_CODE_SUCCESS;
  }

  SSelectStmt* pSelect = (SSelectStmt*)pStmt;
  PLAN_ERR_RET(streamCurrentSelectSatisfyExternalWindow(pCxt, pSelect, allowGroupStaticDimensionFilter, pSatisfy));
  if (!*pSatisfy) {
    return TSDB_CODE_SUCCESS;
  }

  return streamTableTreeSatisfyExternalWindow(pCxt, pSelect->pFromTable, pSelect, allowGroupStaticDimensionFilter,
                                              pSatisfy);
}

/**
 * Determines whether the given external window is produced by a subquery
 * rather than by stream processing.
 *
 * In the query planning stage, an external window may originate from two
 * different sources:
 * 1. Generated by a subquery (e.g., derived from a relational subquery result).
 * 2. Generated by streaming computation (e.g., time window over a stream).
 *
 * This function checks if the external window belongs to the first case,
 * meaning it is derived from a subquery instead of being created by
 * stream-based window computation.
 *
 * @param pSelect The select statement containing the external window to check.
 * @return true if the window is produced by a subquery; false if it comes
 *         from stream computation.
 */
bool hasExternalWindowDerivedFromSubquery(SSelectStmt* pSelect) {
  if (pSelect->pWindow && QUERY_NODE_EXTERNAL_WINDOW == nodeType(pSelect->pWindow) &&
      ((SExternalWindowNode*)pSelect->pWindow)->pSubquery != NULL) {
    return true;
  }
  return false;
}

static int32_t checkExternalWindow(SLogicPlanContext* pCxt, SSelectStmt* pSelect) {
  if (hasExternalWindowDerivedFromSubquery(pSelect)) {
    // Function compatibility is validated by the same parser rules as other windows.
    return TSDB_CODE_SUCCESS;
  }

  if (!pCxt->streamExtWindowTreeChecked) {
    bool satisfy = true;
    PLAN_ERR_RET(streamSelectTreeSatisfyExternalWindow(pCxt, (SNode*)pSelect, false, &satisfy));
    pCxt->streamExtWindowTreeChecked = true;
    pCxt->streamExtWindowTreeEnabled = satisfy;
    planDebug("stream external window tree evaluated: satisfy=%d", satisfy);
  }

  if (pCxt->streamExtWindowTreeEnabled) {
    PLAN_ERR_RET(buildStreamExtJoinTwendTimeRange(&pCxt->pPlanCxt->streamCxt, pSelect));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t createExternalWindowLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  if (hasExternalWindowDerivedFromSubquery(pSelect)) {
    return createWindowLogicNodeByExternal(pCxt, (SExternalWindowNode*)pSelect->pWindow, pSelect, pLogicNode);
  }
  if (streamSelectIsDerivedWrapper(pSelect)) {
    planDebug("%s", "stream external window skip derived table wrapper");
    return TSDB_CODE_SUCCESS;
  }
  if (!pCxt->streamExtWindowTreeEnabled) {
    return TSDB_CODE_SUCCESS;
  }

  if (pSelect->hasIndefiniteRowsFunc) {
    pCxt->streamWindowBatchSingleGroup = true;
    planDebug("%s", "stream batches cumulative windows for a single calculation source");
  }
  PLAN_ERR_RET(nodesMakeNode(QUERY_NODE_EXTERNAL_WINDOW, &pSelect->pWindow));
  PLAN_RET(createWindowLogicNodeByStreamExternal(pCxt, (SExternalWindowNode*)pSelect->pWindow, pSelect, pLogicNode));

  return TSDB_CODE_SUCCESS;
}

typedef struct SCollectFillExprsCtx {
  SHashObj*  pPseudoCols;
  SNodeList* pFillExprs;
  SNodeList* pNotFillExprs;
  bool       collectAggFuncs;
  SNodeList* pAggFuncCols;
} SCollectFillExprsCtx;

typedef struct SWalkFillSubExprCtx {
  bool                  hasFillCol;
  bool                  hasPseudoWinCol;
  bool                  hasGroupKeyCol;
  SCollectFillExprsCtx* pCollectFillCtx;
  int32_t               code;
} SWalkFillSubExprCtx;

static bool nodeAlreadyContained(SNodeList* pList, SNode* pNode) {
  SNode* pExpr = NULL;
  FOREACH(pExpr, pList) {
    if (nodesEqualNode(pExpr, pNode)) {
      return true;
    }
  }
  return false;
}

static EDealRes needFillValueImpl(SNode* pNode, void* pContext) {
  SWalkFillSubExprCtx* pCtx = pContext;
  EDealRes             res = DEAL_RES_CONTINUE;
  if (QUERY_NODE_COLUMN == nodeType(pNode)) {
    SColumnNode* pCol = (SColumnNode*)pNode;
    if (COLUMN_TYPE_WINDOW_START == pCol->colType || COLUMN_TYPE_WINDOW_END == pCol->colType ||
        COLUMN_TYPE_WINDOW_DURATION == pCol->colType || COLUMN_TYPE_IS_WINDOW_FILLED == pCol->colType) {
      pCtx->hasPseudoWinCol = true;
      pCtx->code =
          taosHashPut(pCtx->pCollectFillCtx->pPseudoCols, pCol->colName, TSDB_COL_NAME_LEN, &pNode, POINTER_BYTES);
    } else if (COLUMN_TYPE_GROUP_KEY == pCol->colType || COLUMN_TYPE_TBNAME == pCol->colType ||
               COLUMN_TYPE_TAG == pCol->colType) {
      pCtx->hasGroupKeyCol = true;
      pCtx->code =
          taosHashPut(pCtx->pCollectFillCtx->pPseudoCols, pCol->colName, TSDB_COL_NAME_LEN, &pNode, POINTER_BYTES);
    } else {
      pCtx->hasFillCol = true;
      if (pCtx->pCollectFillCtx->collectAggFuncs) {
        // Agg funcs has already been rewriten to columns by Interval
        // Here, we return DEAL_RES_CONTINUE cause we need to collect all agg funcs
        if (!nodeAlreadyContained(pCtx->pCollectFillCtx->pFillExprs, pNode) &&
            !nodeAlreadyContained(pCtx->pCollectFillCtx->pAggFuncCols, pNode))
          pCtx->code = nodesListMakeStrictAppend(&pCtx->pCollectFillCtx->pAggFuncCols, pNode);
      } else {
        res = DEAL_RES_END;
      }
    }
  }
  if (pCtx->code != TSDB_CODE_SUCCESS) res = DEAL_RES_ERROR;
  return res;
}

static void needFillValue(SNode* pNode, SWalkFillSubExprCtx* pCtx) { nodesWalkExpr(pNode, needFillValueImpl, pCtx); }

static int32_t collectFillExpr(SNode* pNode, SCollectFillExprsCtx* pCollectFillCtx) {
  SNode*              pNew = NULL;
  SWalkFillSubExprCtx collectFillSubExprCtx = {
      .hasFillCol = false, .hasPseudoWinCol = false, .hasGroupKeyCol = false, .pCollectFillCtx = pCollectFillCtx};
  needFillValue(pNode, &collectFillSubExprCtx);
  if (collectFillSubExprCtx.code != TSDB_CODE_SUCCESS) {
    return collectFillSubExprCtx.code;
  }

  if (collectFillSubExprCtx.hasFillCol && !pCollectFillCtx->collectAggFuncs) {
    if (nodeType(pNode) == QUERY_NODE_ORDER_BY_EXPR) {
      collectFillSubExprCtx.code = nodesCloneNode(((SOrderByExprNode*)pNode)->pExpr, &pNew);
    } else {
      collectFillSubExprCtx.code = nodesCloneNode(pNode, &pNew);
    }
    if (collectFillSubExprCtx.code == TSDB_CODE_SUCCESS) {
      collectFillSubExprCtx.code = nodesListMakeStrictAppend(&pCollectFillCtx->pFillExprs, pNew);
    }
  }
  return collectFillSubExprCtx.code;
}

static int32_t collectFillExprs(SSelectStmt* pSelect, SNodeList** pFillExprs, SNodeList** pNotFillExprs,
                                SNodeList** pPossibleFillNullCols) {
  int32_t              code = TSDB_CODE_SUCCESS;
  SCollectFillExprsCtx collectFillCtx = {0};
  SNode*               pNode = NULL;
  collectFillCtx.pPseudoCols = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_NO_LOCK);
  if (!collectFillCtx.pPseudoCols) return terrno;

  FOREACH(pNode, pSelect->pProjectionList) {
    code = collectFillExpr(pNode, &collectFillCtx);
    if (code != TSDB_CODE_SUCCESS) break;
  }
  collectFillCtx.collectAggFuncs = true;
  if (code == TSDB_CODE_SUCCESS) {
    code = collectFillExpr(pSelect->pHaving, &collectFillCtx);
  }
  if (code == TSDB_CODE_SUCCESS) {
    FOREACH(pNode, pSelect->pOrderByList) {
      code = collectFillExpr(pNode, &collectFillCtx);
      if (code != TSDB_CODE_SUCCESS) break;
    }
  }
  if (code == TSDB_CODE_SUCCESS && streamSelectHasWindowFunc(pSelect)) {
    // Hidden OVER partition keys must pass through FILL without being filled.
    FOREACH(pNode, pSelect->pPartitionByList) {
      code = collectFillExpr(pNode, &collectFillCtx);
      if (code != TSDB_CODE_SUCCESS) break;
    }
  }
  if (code == TSDB_CODE_SUCCESS) {
    void* pIter = taosHashIterate(collectFillCtx.pPseudoCols, 0);
    while (pIter) {
      SNode *pNode = *(SNode**)pIter, *pNew = NULL;
      code = nodesCloneNode(pNode, &pNew);
      if (code == TSDB_CODE_SUCCESS) {
        code = nodesListMakeStrictAppend(&collectFillCtx.pNotFillExprs, pNew);
      }
      if (code == TSDB_CODE_SUCCESS) {
        pIter = taosHashIterate(collectFillCtx.pPseudoCols, pIter);
      } else {
        taosHashCancelIterate(collectFillCtx.pPseudoCols, pIter);
        break;
      }
    }
    if (code == TSDB_CODE_SUCCESS) {
      TSWAP(*pFillExprs, collectFillCtx.pFillExprs);
      TSWAP(*pNotFillExprs, collectFillCtx.pNotFillExprs);
      TSWAP(*pPossibleFillNullCols, collectFillCtx.pAggFuncCols);
    }
  }
  if (code != TSDB_CODE_SUCCESS) {
    if (collectFillCtx.pFillExprs) nodesDestroyList(collectFillCtx.pFillExprs);
    if (collectFillCtx.pNotFillExprs) nodesDestroyList(collectFillCtx.pNotFillExprs);
    if (collectFillCtx.pAggFuncCols) nodesDestroyList(collectFillCtx.pAggFuncCols);
  }
  taosHashCleanup(collectFillCtx.pPseudoCols);
  return code;
}

static int32_t createFillLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  if (NULL == pSelect->pWindow || QUERY_NODE_INTERVAL_WINDOW != nodeType(pSelect->pWindow) ||
      NULL == ((SIntervalWindowNode*)pSelect->pWindow)->pFill) {
    return TSDB_CODE_SUCCESS;
  }

  SIntervalWindowNode* pInterval = (SIntervalWindowNode*)pSelect->pWindow;
  if (NULL == pInterval->pInterval || nodeType(pInterval->pInterval) != QUERY_NODE_VALUE ||
      (NULL != pInterval->pOffset && nodeType(pInterval->pOffset) != QUERY_NODE_VALUE) ||
      (NULL != pInterval->pSliding && nodeType(pInterval->pSliding) != QUERY_NODE_VALUE)) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PLAN_INVALID_WINDOW_TYPE,
                                   "FILL requires a VALUE interval and VALUE offset/sliding expressions when present");
  }
  SFillNode* pFillNode = (SFillNode*)(((SIntervalWindowNode*)pSelect->pWindow)->pFill);
  if (FILL_MODE_NONE == pFillNode->mode) {
    return TSDB_CODE_SUCCESS;
  }

  bool isIndefRows = (NULL != pCxt->pCurrRoot &&
                      QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType(pCxt->pCurrRoot) &&
                      ((SWindowLogicNode*)pCxt->pCurrRoot)->indefRowsFunc);

  SFillLogicNode* pFill = NULL;
  int32_t         code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_FILL, (SNode**)&pFill);
  if (NULL == pFill) {
    return code;
  }

  pFill->node.groupAction = getGroupAction(pCxt, pSelect);
  pFill->node.requireDataOrder = getRequireDataOrder(true, pSelect);
  pFill->node.resultDataOrder = pFill->node.requireDataOrder;
  pFill->node.inputTsOrder = TSDB_ORDER_ASC;

  code = collectFillExprs(pSelect, &pFill->pFillExprs, &pFill->pNotFillExprs, &pFill->pFillNullExprs);
  if (TSDB_CODE_SUCCESS == code) {
    code = rewriteExprsForSelect(pFill->pFillExprs, pSelect, SQL_CLAUSE_FILL, NULL);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = rewriteExprsForSelect(pFill->pNotFillExprs, pSelect, SQL_CLAUSE_FILL, NULL);
  }
  if (TSDB_CODE_SUCCESS == code && LIST_LENGTH(pFill->pFillNullExprs) > 0) {
    code = createColumnByRewriteExprs(pFill->pFillNullExprs, &pFill->node.pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByRewriteExprs(pFill->pFillExprs, &pFill->node.pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByRewriteExprs(pFill->pNotFillExprs, &pFill->node.pTargets);
  }

  pFill->mode = pFillNode->mode;
  pFill->indefRowsMode = isIndefRows;
  pFill->interval = ((SValueNode*)pInterval->pInterval)->datum.i;
  pFill->offset = (NULL != pInterval->pOffset ? ((SValueNode*)pInterval->pOffset)->datum.i : 0);
  pFill->sliding = (NULL != pInterval->pSliding ? ((SValueNode*)pInterval->pSliding)->datum.i : pFill->interval);
  pFill->intervalUnit = ((SValueNode*)pInterval->pInterval)->unit;
  pFill->slidingUnit = (NULL != pInterval->pSliding ? ((SValueNode*)pInterval->pSliding)->unit : pFill->intervalUnit);
  pFill->firstDayOfWeek = (int8_t)pCxt->pPlanCxt->firstDayOfWeek;
  pFill->timezone = pCxt->pPlanCxt->timezone;
  tstrncpy(pFill->timezoneName, pCxt->pPlanCxt->timezoneName, sizeof(pFill->timezoneName));
  pFill->timeRange = pFillNode->timeRange;
  TSWAP(pFill->pTimeRange, pFillNode->pTimeRange);
  pFill->pValues = NULL;
  code = nodesCloneNode(pFillNode->pValues, &pFill->pValues);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCloneNode(pFillNode->pWStartTs, &pFill->pWStartTs);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCloneNode(pFillNode->pSurroundingTime,
                          &pFill->pSurroundingTime);
  }

  if (TSDB_CODE_SUCCESS == code && 0 == LIST_LENGTH(pFill->node.pTargets)) {
    code = createColumnByRewriteExpr(pFill->pWStartTs, &pFill->node.pTargets);
  }

  if (TSDB_CODE_SUCCESS == code && NULL != pSelect->pHaving) {
    code = nodesCloneNode(pSelect->pHaving, &pFill->node.pConditions);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = (SLogicNode*)pFill;
  } else {
    nodesDestroyNode((SNode*)pFill);
  }

  return code;
}

static bool isPrimaryKeySort(SNodeList* pOrderByList) {
  SNode* pExpr = ((SOrderByExprNode*)nodesListGetNode(pOrderByList, 0))->pExpr;
  if (QUERY_NODE_COLUMN != nodeType(pExpr)) {
    return false;
  }
  return isPrimaryKeyImpl(pExpr);
}

static int32_t createSortLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  if (NULL == pSelect->pOrderByList || pSelect->pOrderByList->length == 0) {
    return TSDB_CODE_SUCCESS;
  }
  SNode* pOrderBy = NULL;
  FOREACH(pOrderBy, pSelect->pOrderByList) {
    if (nodeType(pOrderBy) != QUERY_NODE_ORDER_BY_EXPR || NULL == ((SOrderByExprNode*)pOrderBy)->pExpr) {
      return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_INVALID_SELECTED_EXPR,
                                     "ORDER BY item must be an ORDER_BY_EXPR node with an expression");
    }
  }

  SSortLogicNode* pSort = NULL;
  int32_t         code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SORT, (SNode**)&pSort);
  if (NULL == pSort) {
    return code;
  }

  pSort->groupSort = pSelect->groupSort;
  pSort->node.groupAction = pSort->groupSort ? GROUP_ACTION_KEEP : GROUP_ACTION_CLEAR;
  pSort->node.requireDataOrder = DATA_ORDER_LEVEL_NONE;

  // A primary-key sort produces a globally monotonic output even when group ids are kept.
  pSort->node.resultDataOrder =
      isPrimaryKeySort(pSelect->pOrderByList) ? DATA_ORDER_LEVEL_GLOBAL : DATA_ORDER_LEVEL_NONE;
  if (inStreamCalcClause(pCxt->pPlanCxt) && nodeType(pSelect->pFromTable) == QUERY_NODE_REAL_TABLE &&
      ((SRealTableNode*)pSelect->pFromTable)->placeholderType == SP_PARTITION_ROWS) {
    pSort->skipPKSortOpt = true;
  }

  code = nodesCollectColumns(pSelect, SQL_CLAUSE_ORDER_BY, NULL, COLLECT_COL_TYPE_ALL, &pSort->node.pTargets);
  if (TSDB_CODE_SUCCESS == code) {
    rewriteTargetsWithResId(pSort->node.pTargets);
  }
  if (TSDB_CODE_SUCCESS == code && NULL == pSort->node.pTargets) {
    SNode* pNew = NULL;
    code = nodesCloneNode(nodesListGetNode(pCxt->pCurrRoot->pTargets, 0), &pNew);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListMakeStrictAppend(&pSort->node.pTargets, pNew);
    }
  }

  // For external-window + fill queries the child (external-window node) produces
  // post-projection output columns (e.g. "s1", "s2") that are NOT referenced in the
  // ORDER BY clause, so nodesCollectColumns() does not include them.  Sort only passes
  // columns present in its pTargets; without these columns fill values would be
  // silently dropped.  This is handled at the physical plan level in createSortPhysiNode.

  if (TSDB_CODE_SUCCESS == code) {
    pSort->pSortKeys = NULL;
    code = nodesCloneList(pSelect->pOrderByList, &pSort->pSortKeys);
    if (TSDB_CODE_SUCCESS == code) {
      SNode*            pNode = NULL;
      SOrderByExprNode* firstSortKey = (SOrderByExprNode*)nodesListGetNode(pSort->pSortKeys, 0);

      if (isPrimaryKeyImpl(firstSortKey->pExpr)) pSort->node.outputTsOrder = firstSortKey->order;
      if (firstSortKey->pExpr->type == QUERY_NODE_COLUMN) {
        SColumnNode* pCol = (SColumnNode*)firstSortKey->pExpr;
        int16_t      projIdx = 1;
        FOREACH(pNode, pSelect->pProjectionList) {
          SExprNode* pExpr = (SExprNode*)pNode;
          if (0 == strcmp(pCol->node.aliasName, pExpr->aliasName)) {
            pCol->projIdx = projIdx; break;
          }
          projIdx++;
        }
      }
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = (SLogicNode*)pSort;
  } else {
    nodesDestroyNode((SNode*)pSort);
  }

  return code;
}

static int32_t createColumnByProjections(SLogicPlanContext* pCxt, const char* pStmtName, SNodeList* pExprs,
                                         SNodeList** pCols) {
  SNodeList* pList = NULL;
  int32_t    code = nodesMakeList(&pList);
  if (NULL == pList) {
    return code;
  }

  SNode*  pNode;
  int32_t projIdx = 1;
  FOREACH(pNode, pExprs) {
    SColumnNode* pCol = createColumnByExpr(pStmtName, (SExprNode*)pNode);
    if (TSDB_CODE_SUCCESS != (code = nodesListStrictAppend(pList, (SNode*)pCol))) {
      nodesDestroyList(pList);
      return code;
    }
    // Use the same time semantics for expressions and their projected aliases.
    pCol->isPrimTs = isPrimaryKeyImpl(pNode);
    pCol->resIdx = ((SExprNode*)pNode)->projIdx;
  }

  *pCols = pList;
  return TSDB_CODE_SUCCESS;
}

static int32_t createProjectLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  SProjectLogicNode* pProject = NULL;
  int32_t            code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_PROJECT, (SNode**)&pProject);
  if (NULL == pProject) {
    return code;
  }

  TSWAP(pProject->node.pLimit, pSelect->pLimit);
  TSWAP(pProject->node.pSlimit, pSelect->pSlimit);
  pProject->ignoreGroupId =
      pSelect->isSubquery ? true : !hasEffectivePartition(pSelect);
  pProject->node.groupAction = (hasExternalWindowDerivedFromSubquery(pSelect) ||
                                (inStreamCalcClause(pCxt->pPlanCxt) && pCxt->streamExtWindowTreeEnabled))
                                   ? GROUP_ACTION_KEEP
                                   : GROUP_ACTION_CLEAR;
  pProject->node.requireDataOrder = DATA_ORDER_LEVEL_NONE;
  pProject->node.resultDataOrder = DATA_ORDER_LEVEL_NONE;
  pProject->pProjections = NULL;

  code = nodesCloneList(pSelect->pProjectionList, &pProject->pProjections);
  tstrncpy(pProject->stmtName, pSelect->stmtName, TSDB_TABLE_NAME_LEN);

  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByProjections(pCxt, pSelect->stmtName, pSelect->pProjectionList, &pProject->node.pTargets);
  }

  if (TSDB_CODE_SUCCESS == code && NULL != pCxt->pCurrRoot &&
      QUERY_NODE_LOGIC_PLAN_AGG == nodeType((SNode*)pCxt->pCurrRoot) && logicNodeHasExternalScan(pCxt->pCurrRoot)) {
    SAggLogicNode* pAgg = (SAggLogicNode*)pCxt->pCurrRoot;
    int32_t        aggFuncNum = (NULL != pAgg->pAggFuncs) ? LIST_LENGTH(pAgg->pAggFuncs) : 0;
    int32_t        targetNum = (NULL != pAgg->node.pTargets) ? LIST_LENGTH(pAgg->node.pTargets) : 0;
    int32_t        groupTargetNum = targetNum - aggFuncNum;

    if (NULL != pAgg->pGroupKeys && groupTargetNum > 0) {
      SNodeList* pNewTargets = NULL;
      int32_t    index = 0;
      SNode*     pNode = NULL;

      FOREACH(pNode, pAgg->node.pTargets) {
        bool keep = true;
        if (index >= aggFuncNum) {
          keep = false;
          int32_t groupTargetIndex = index - aggFuncNum;
          SNode* pGroupExpr = unwrapComparableExpr(nodesListGetNode(pAgg->pGroupKeys, groupTargetIndex));
          SNode* pExpr = NULL;
          FOREACH(pExpr, pProject->pProjections) {
            SNode* pProjExpr = unwrapComparableExpr(pExpr);
            if (NULL != pProjExpr && QUERY_NODE_COLUMN == nodeType(pProjExpr) &&
                aggProjectRefersToTarget((const SColumnNode*)pProjExpr, (const SExprNode*)pNode)) {
              keep = true;
              break;
            }

            if (NULL != pProjExpr && NULL != pGroupExpr && nodesEqualNode(pProjExpr, pGroupExpr)) {
              keep = true;
              break;
            }
          }

          if (!keep && NULL != pAgg->node.pConditions) {
            SNodeList* pCondCols = NULL;
            code = nodesCollectColumnsFromNode(pAgg->node.pConditions, NULL, COLLECT_COL_TYPE_ALL, &pCondCols);
            if (TSDB_CODE_SUCCESS != code) {
              nodesDestroyList(pCondCols);
              nodesDestroyList(pNewTargets);
              return code;
            }
            SNode* pCondCol = NULL;
            FOREACH(pCondCol, pCondCols) {
              if (aggProjectRefersToTarget((const SColumnNode*)pCondCol, (const SExprNode*)pNode)) {
                keep = true;
                break;
              }
            }
            nodesDestroyList(pCondCols);
          }

          if (!keep && NULL != pSelect->pOrderByList) {
            SNodeList* pOrderCols = NULL;
            code = nodesCollectColumns(pSelect, SQL_CLAUSE_ORDER_BY, NULL, COLLECT_COL_TYPE_ALL, &pOrderCols);
            if (TSDB_CODE_SUCCESS != code) {
              nodesDestroyList(pOrderCols);
              nodesDestroyList(pNewTargets);
              return code;
            }
            SNode* pOrderCol = NULL;
            FOREACH(pOrderCol, pOrderCols) {
              if (aggProjectRefersToTarget((const SColumnNode*)pOrderCol, (const SExprNode*)pNode)) {
                keep = true;
                break;
              }
            }
            nodesDestroyList(pOrderCols);
          }
        }

        if (keep) {
          SNode* pClone = NULL;
          code = nodesCloneNode(pNode, &pClone);
          if (TSDB_CODE_SUCCESS != code) {
            nodesDestroyList(pNewTargets);
            return code;
          }
          code = nodesListMakeStrictAppend(&pNewTargets, pClone);
          if (TSDB_CODE_SUCCESS != code) {
            nodesDestroyList(pNewTargets);
            return code;
          }
        }
        ++index;
      }

      if (NULL != pNewTargets && LIST_LENGTH(pNewTargets) < targetNum) {
        nodesDestroyList(pAgg->node.pTargets);
        pAgg->node.pTargets = pNewTargets;
      } else {
        nodesDestroyList(pNewTargets);
      }
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = (SLogicNode*)pProject;
  } else {
    nodesDestroyNode((SNode*)pProject);
  }

  return code;
}

static int32_t createPartitionLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  if (!hasEffectivePartition(pSelect)) {
    return TSDB_CODE_SUCCESS;
  }

  SPartitionLogicNode* pPartition = NULL;
  int32_t              code = TSDB_CODE_SUCCESS;

  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_PARTITION, (SNode**)&pPartition));

  // Projection rewrites can move another SELECT's hints above this partition.
  pPartition->partitionFirstAgg = getOptHint(pSelect->pHint,
                                             HINT_PARTITION_FIRST);
  pPartition->node.groupAction = GROUP_ACTION_SET;
  pPartition->node.requireDataOrder = DATA_ORDER_LEVEL_NONE;
  pPartition->node.resultDataOrder = DATA_ORDER_LEVEL_NONE;
  // Syntax only selects a candidate. Post-split optimization checks the
  // Window -> Partition -> TableMergeScan topology and scan ordering. The
  // positive hint explicitly selects the default policy and does not override
  // eligibility; only NO disables this candidate.
  // External Window's FILL belongs to pWindow, not pSelect->pFill, and is
  // evaluated per partition after this input grouping.
  pPartition->extWinGroupBatch =
      pSelect->pWindow != NULL &&
      nodeType(pSelect->pWindow) == QUERY_NODE_EXTERNAL_WINDOW &&
      !pSelect->isDistinct &&
      pSelect->pOrderByList == NULL && pSelect->pHaving == NULL &&
      pSelect->pLimit == NULL && pSelect->pSlimit == NULL &&
      !getOptHint(pSelect->pHint, HINT_NO_EXTWIN_PARTITION_BATCH);

  // OVER also consumes query partition keys that are absent from the SELECT list.
  ESqlClause targetClause = streamSelectHasWindowFunc(pSelect) ? SQL_CLAUSE_WHERE : SQL_CLAUSE_PARTITION_BY;
  PLAN_ERR_JRET(nodesCollectColumns(pSelect, targetClause, NULL, COLLECT_COL_TYPE_ALL, &pPartition->node.pTargets));

  if (NULL == pPartition->node.pTargets) {
    SNode* pNew = NULL;
    PLAN_ERR_JRET(nodesCloneNode(nodesListGetNode(pCxt->pCurrRoot->pTargets, 0), &pNew));
    PLAN_ERR_JRET(nodesListMakeStrictAppend(&pPartition->node.pTargets, pNew));
  }

  rewriteTargetsWithResId(pPartition->node.pTargets);

  PLAN_ERR_JRET(nodesCollectFuncs(pSelect, SQL_CLAUSE_PARTITION_BY, NULL, fmIsAggFunc, &pPartition->pAggFuncs));

  pPartition->pPartitionKeys = NULL;
  if (pSelect->implicitPartitionHaving) {
    SNode* pKey = NULL;
    PLAN_ERR_JRET(nodesMakeValueNodeFromInt64(1, &pKey));
    tstrncpy(((SExprNode*)pKey)->aliasName,
             IMPLICIT_PARTITION_KEY_ALIAS, TSDB_COL_NAME_LEN);
    tstrncpy(((SExprNode*)pKey)->userAlias,
             IMPLICIT_PARTITION_KEY_ALIAS, TSDB_COL_NAME_LEN);
    PLAN_ERR_JRET(nodesListMakeStrictAppend(&pPartition->pPartitionKeys, pKey));
  } else {
    PLAN_ERR_JRET(nodesCloneList(pSelect->pPartitionByList,
                                 &pPartition->pPartitionKeys));
  }

  if (keysHasCol(pPartition->pPartitionKeys) && pSelect->pWindow &&
      nodeType(pSelect->pWindow) == QUERY_NODE_INTERVAL_WINDOW) {
    pPartition->needBlockOutputTsOrder = true;
    SIntervalWindowNode* pInterval = (SIntervalWindowNode*)pSelect->pWindow;
    SColumnNode*         pTsCol = (SColumnNode*)pInterval->pCol;
    pPartition->pkTsColId = pTsCol->colId;
    pPartition->pkTsColTbId = pTsCol->tableId;
  }

  if (NULL != pSelect->pHaving && !pSelect->hasAggFuncs && NULL == pSelect->pGroupByList &&
      NULL == pSelect->pWindow) {
    pPartition->node.pConditions = NULL;
    PLAN_ERR_JRET(nodesCloneNode(pSelect->pHaving, &pPartition->node.pConditions));
  }

  *pLogicNode = (SLogicNode*)pPartition;
  return code;

_return:
  planError("%s failed ,code %d since %s", __func__, code, tstrerror(code));
  nodesDestroyNode((SNode*)pPartition);
  return code;
}

static int32_t createDistinctLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  if (!pSelect->isDistinct) {
    return TSDB_CODE_SUCCESS;
  }

  SAggLogicNode* pAgg = NULL;
  int32_t        code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_AGG, (SNode**)&pAgg);
  if (NULL == pAgg) {
    return code;
  }

  // Direct DISTINCT still has to deliver whole partitions to the limit.
  pAgg->node.groupAction = GROUP_ACTION_CLEAR;
  if ((pSelect->pLimit || pSelect->pSlimit) && pCxt->pCurrRoot &&
      nodeType(pCxt->pCurrRoot) == QUERY_NODE_LOGIC_PLAN_PARTITION) {
    pAgg->node.groupAction = GROUP_ACTION_KEEP;
  }
  pAgg->node.requireDataOrder = DATA_ORDER_LEVEL_NONE;
  pAgg->node.resultDataOrder = DATA_ORDER_LEVEL_NONE;

  // set grouyp keys, agg funcs and having conditions
  SNodeList* pGroupKeys = NULL;
  SNode*     pProjection = NULL;
  FOREACH(pProjection, pSelect->pProjectionList) {
    SNode* pNew = NULL;
    code = createGroupingSetNode(pProjection, &pNew);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListMakeStrictAppend(&pGroupKeys, pNew);
    }
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyList(pGroupKeys);
      break;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    pAgg->pGroupKeys = pGroupKeys;
  }

  // rewrite the expression in subsequent clauses
  if (TSDB_CODE_SUCCESS == code) {
    code = rewriteExprsForSelect(pAgg->pGroupKeys, pSelect, SQL_CLAUSE_DISTINCT, NULL);
  }

  // set the output
  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByRewriteExprs(pAgg->pGroupKeys, &pAgg->node.pTargets);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = (SLogicNode*)pAgg;
  } else {
    nodesDestroyNode((SNode*)pAgg);
  }

  return code;
}

static int32_t createSelectWithoutFromLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect,
                                                SLogicNode** pLogicNode) {
  if (NULL == pSelect->pWhere && NULL == pSelect->pHaving) {
    return createProjectLogicNode(pCxt, pSelect, pLogicNode);
  }

  SProjectLogicNode* pInput = NULL;
  SLogicNode*        pRoot = NULL;
  int32_t code =
      nodesMakeNode(QUERY_NODE_LOGIC_PLAN_PROJECT, (SNode**)&pInput);
  if (NULL == pInput) {
    return code;
  }
  pRoot = (SLogicNode*)pInput;

  SNode* pValue = NULL;
  PLAN_ERR_JRET(nodesMakeValueNodeFromInt64(1, &pValue));
  tstrncpy(((SExprNode*)pValue)->aliasName, "#implicit_input",
           TSDB_COL_NAME_LEN);
  tstrncpy(((SExprNode*)pValue)->userAlias, "#implicit_input",
           TSDB_COL_NAME_LEN);
  PLAN_ERR_JRET(nodesListMakeStrictAppend(&pInput->pProjections, pValue));
  PLAN_ERR_JRET(createColumnByProjections(pCxt, pSelect->stmtName,
                                          pInput->pProjections,
                                          &pInput->node.pTargets));
  PLAN_ERR_JRET(nodesCloneNode(pSelect->pWhere, &pInput->node.pConditions));

  pInput->ignoreGroupId = true;
  pInput->node.groupAction = GROUP_ACTION_CLEAR;
  pInput->node.requireDataOrder = DATA_ORDER_LEVEL_NONE;
  pInput->node.resultDataOrder = DATA_ORDER_LEVEL_NONE;
  pInput->node.precision = pSelect->precision;
  tstrncpy(pInput->stmtName, pSelect->stmtName, TSDB_TABLE_NAME_LEN);
  pCxt->pCurrRoot = pRoot;

  PLAN_ERR_JRET(createSelectRootLogicNode(pCxt, pSelect,
                                          createPartitionLogicNode, &pRoot));
  PLAN_ERR_JRET(createSelectRootLogicNode(pCxt, pSelect,
                                          createAggLogicNode, &pRoot));
  PLAN_ERR_JRET(createSelectRootLogicNode(pCxt, pSelect,
                                          createDistinctLogicNode, &pRoot));
  PLAN_ERR_JRET(createSelectRootLogicNode(pCxt, pSelect,
                                          createProjectLogicNode, &pRoot));

  *pLogicNode = pRoot;
  return code;

_return:
  nodesDestroyNode((SNode*)pRoot);
  return code;
}

static SNode* partitionAggKey(SNode* pNode) {
  if (nodeType(pNode) == QUERY_NODE_GROUPING_SET) {
    SGroupingSetNode* pSet = (SGroupingSetNode*)pNode;
    if (pSet->groupingSetType != GP_TYPE_NORMAL ||
        LIST_LENGTH(pSet->pParameterList) != 1) {
      return NULL;
    }
    pNode = nodesListGetNode(pSet->pParameterList, 0);
  }
  if (nodeType(pNode) == QUERY_NODE_COLUMN) {
    EColumnType type = ((SColumnNode*)pNode)->colType;
    if (type == COLUMN_TYPE_COLUMN || type == COLUMN_TYPE_TAG ||
        type == COLUMN_TYPE_TBNAME) {
      return pNode;
    }
  }
  if (nodeType(pNode) == QUERY_NODE_FUNCTION &&
      ((SFunctionNode*)pNode)->funcType == FUNCTION_TYPE_TBNAME) {
    return pNode;
  }
  return NULL;
}

static SNode* partitionAggOutputKey(SNodeList* pKeys, SNode* pExpr) {
  // The translator may wrap a projected tag when tbname is a grouping key.
  if (nodeType(pExpr) == QUERY_NODE_FUNCTION) {
    SFunctionNode* pFunc = (SFunctionNode*)pExpr;
    if (pFunc->funcType == FUNCTION_TYPE_GROUP_KEY ||
        pFunc->funcType == FUNCTION_TYPE_GROUP_CONST_VALUE) {
      pExpr = nodesListGetNode(pFunc->pParameterList, 0);
    }
  }
  SNode* pNode = NULL;
  FOREACH(pNode, pKeys) {
    if (nodesEqualNode(partitionAggKey(pNode), pExpr)) {
      return pExpr;
    }
  }
  return NULL;
}

// The grouped aggregate rewrite is scoped to the SELECT that owns the hint.
static bool usePartitionFirstAgg(SLogicPlanContext* pCxt, SSelectStmt* pSelect,
                                 SNodeList* pKeys) {
  if (!getOptHint(pSelect->pHint, HINT_PARTITION_FIRST) || !pKeys ||
      !pSelect->hasAggFuncs || !pSelect->pFromTable ||
      (pSelect->pGroupByList && pSelect->pPartitionByList) ||
      nodeType(pSelect->pFromTable) != QUERY_NODE_REAL_TABLE ||
      pSelect->pWindow || pSelect->pWindowList || pSelect->pHaving ||
      pSelect->pOrderByList || pSelect->isDistinct || pSelect->pLimit ||
      pSelect->pSlimit || pSelect->pSubQueries ||
      pSelect->pProjectionBindList ||
      pCxt->pPlanCxt->topicQuery || pCxt->pPlanCxt->rSmaQuery ||
      pCxt->pPlanCxt->streamCxt.isVtableCalc ||
      inStreamCalcClause(pCxt->pPlanCxt) ||
      inStreamTriggerClause(pCxt->pPlanCxt)) {
    return false;
  }

  SRealTableNode* pTable = (SRealTableNode*)pSelect->pFromTable;
  if (!pTable->pMeta || pTable->pAlignCols ||
      (pTable->pMeta->tableType != TSDB_NORMAL_TABLE &&
       pTable->pMeta->tableType != TSDB_CHILD_TABLE &&
       pTable->pMeta->tableType != TSDB_SUPER_TABLE)) {
    return false;
  }

  // Tag and tbname groups can be formed directly by the scan.
  if (!keysHasCol(pKeys)) return false;
  SNode* pNode = NULL;
  FOREACH(pNode, pKeys) {
    if (!partitionAggKey(pNode)) return false;
  }
  FOREACH(pNode, pSelect->pProjectionList) {
    if (partitionAggOutputKey(pKeys, pNode)) continue;
    if (nodeType(pNode) != QUERY_NODE_FUNCTION) return false;
    SFunctionNode* pFunc = (SFunctionNode*)pNode;
    if (pFunc->pOver || pFunc->isDistinct ||
        !fmSupportsPartitionFirstAgg(pFunc->funcId)) {
      return false;
    }
  }
  return true;
}

static int32_t preparePartitionFirstAgg(SSelectStmt* pSelect,
                                        SNodeList* pKeys) {
  SNode* pExpr = NULL;
  FOREACH(pExpr, pSelect->pProjectionList) {
    SNode* pKey = partitionAggOutputKey(pKeys, pExpr);
    if (!pKey) continue;
    if (nodeType(pExpr) == QUERY_NODE_FUNCTION &&
        ((SFunctionNode*)pExpr)->funcType == FUNCTION_TYPE_GROUP_KEY) {
      continue;
    }
    SFunctionNode* pFunc = createGroupKeyAggFunc((SExprNode*)pKey);
    if (!pFunc) return terrno;
    // Outer queries can refer to this projection by position or by name.
    SExprNode* pProjection = (SExprNode*)pExpr;
    pFunc->node.projIdx = pProjection->projIdx;
    tstrncpy(pFunc->node.aliasName, pProjection->aliasName, TSDB_COL_NAME_LEN);
    tstrncpy(pFunc->node.userAlias, pProjection->userAlias, TSDB_COL_NAME_LEN);
    nodesDestroyNode(pExpr);
    REPLACE_NODE(pFunc);
  }
  SNode* pSet = NULL;
  FOREACH(pSet, pSelect->pGroupByList) {
    SNode* pKey = NULL;
    int32_t code = nodesCloneNode(partitionAggKey(pSet), &pKey);
    PLAN_ERR_RET(code);
    PLAN_ERR_RET(nodesListMakeStrictAppend(&pSelect->pPartitionByList, pKey));
  }
  NODES_DESTORY_LIST(pSelect->pGroupByList);
  return TSDB_CODE_SUCCESS;
}

static int32_t preservePartitionAggGroups(SAggLogicNode* pAgg) {
  pAgg->hasGroupKeyOptimized = true;
  bool hasCountLike = false;
  SNode* pNode = NULL;
  FOREACH(pNode, pAgg->pAggFuncs) {
    SFunctionNode* pFunc = (SFunctionNode*)pNode;
    if (fmIsGroupKeyFunc(pFunc->funcId)) return TSDB_CODE_SUCCESS;
    if (fmIsCountLikeFunc(pFunc->funcId)) {
      SNode* pArg = nodesListGetNode(pFunc->pParameterList, 0);
      // COUNT(*) reads the non-null primary timestamp.
      if (nodeType(pArg) == QUERY_NODE_COLUMN &&
          ((SColumnNode*)pArg)->colId == PRIMARYKEY_TIMESTAMP_COL_ID) {
        return TSDB_CODE_SUCCESS;
      }
      hasCountLike = true;
    }
  }
  if (!hasCountLike) return TSDB_CODE_SUCCESS;

  // A hidden constant key keeps an existing all-NULL group when COUNT or
  // HYPERLOGLOG emits no row, without carrying the user's key through exchange.
  SNode* pValue = NULL;
  PLAN_ERR_RET(nodesMakeValueNodeFromInt32(1, &pValue));
  SFunctionNode* pKey = createGroupKeyAggFunc((SExprNode*)pValue);
  nodesDestroyNode(pValue);
  if (!pKey) return terrno;
  return nodesListStrictAppend(pAgg->pAggFuncs, (SNode*)pKey);
}

static int32_t createSelectFromLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  SLogicNode* pRoot = NULL;
  int32_t     code = TSDB_CODE_SUCCESS;

  planError("FQ-SELFROM: pSelect=%p pWindow=%p(%d) hasAggFuncs=%d fromTable=%p(%d)",
            pSelect, pSelect->pWindow,
            pSelect->pWindow ? (int)nodeType(pSelect->pWindow) : -1,
            (int)pSelect->hasAggFuncs,
            pSelect->pFromTable,
            pSelect->pFromTable ? (int)nodeType(pSelect->pFromTable) : -1);

  PLAN_ERR_JRET(checkExternalWindow(pCxt, pSelect));

  SNodeList* pKeys = pSelect->pGroupByList ? pSelect->pGroupByList
                                           : pSelect->pPartitionByList;
  bool partitionFirst = usePartitionFirstAgg(pCxt, pSelect, pKeys);
  if (partitionFirst) {
    PLAN_ERR_JRET(preparePartitionFirstAgg(pSelect, pKeys));
  }

  PLAN_ERR_JRET(createLogicNodeByTable(pCxt, pSelect, pSelect->pFromTable, &pRoot));

  PLAN_ERR_JRET(createSelectRootLogicNode(pCxt, pSelect, createPartitionLogicNode, &pRoot));

  PLAN_ERR_JRET(createSelectRootLogicNode(pCxt, pSelect, createExternalWindowLogicNode, &pRoot));
  planError("FQ-SELFROM: after extWin pSelect=%p pWindow=%p(%d) streamExtEnabled=%d",
            pSelect, pSelect->pWindow,
            pSelect->pWindow ? (int)nodeType(pSelect->pWindow) : -1,
            (int)pCxt->streamExtWindowTreeEnabled);

  PLAN_ERR_JRET(createSelectRootLogicNode(pCxt, pSelect, createWindowLogicNode, &pRoot));

  PLAN_ERR_JRET(createSelectRootLogicNode(pCxt, pSelect, createFillLogicNode, &pRoot));

  PLAN_ERR_JRET(createSelectRootLogicNode(pCxt, pSelect, createAggLogicNode, &pRoot));
  if (partitionFirst) {
    PLAN_ERR_JRET(preservePartitionAggGroups((SAggLogicNode*)pRoot));
  }

  PLAN_ERR_JRET(createSelectRootLogicNode(pCxt, pSelect, createIndefRowsFuncLogicNode, &pRoot));

  PLAN_ERR_JRET(createSelectRootLogicNode(pCxt, pSelect, createInterpFuncLogicNode, &pRoot));

  PLAN_ERR_JRET(createSelectRootLogicNode(pCxt, pSelect, createForecastFuncLogicNode, &pRoot));

  PLAN_ERR_JRET(createSelectRootLogicNode(pCxt, pSelect, createGenericAnalysisLogicNode, &pRoot));

  PLAN_ERR_JRET(createSqlWindowFuncLogicNode(pCxt, pSelect, &pRoot));

  PLAN_ERR_JRET(createSelectRootLogicNode(pCxt, pSelect, createDistinctLogicNode, &pRoot));

  PLAN_ERR_JRET(createSelectRootLogicNode(pCxt, pSelect, createSortLogicNode, &pRoot));

  PLAN_ERR_JRET(createSelectRootLogicNode(pCxt, pSelect, createProjectLogicNode, &pRoot));

  *pLogicNode = pRoot;

  return code;
_return:
  planError("%s failed ,code %d since %s", __func__, code, tstrerror(code));
  nodesDestroyNode((SNode*)pRoot);
  return code;
}

static int32_t createSelectLogicNode(SLogicPlanContext* pCxt, SSelectStmt* pSelect, SLogicNode** pLogicNode) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (NULL == pSelect->pFromTable) {
    code = createSelectWithoutFromLogicNode(pCxt, pSelect, pLogicNode);
  } else {
    code = createSelectFromLogicNode(pCxt, pSelect, pLogicNode);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != *pLogicNode) {
    (*pLogicNode)->stmtRoot = true;
    TSWAP((*pLogicNode)->pHint, pSelect->pHint);
  }

  return code;
}

static int32_t createSetOpRootLogicNode(SLogicPlanContext* pCxt, SSetOperator* pSetOperator, FCreateSetOpLogicNode func,
                                        SLogicNode** pRoot) {
  return createRootLogicNode(pCxt, pSetOperator, pSetOperator->precision, (FCreateLogicNode)func, pRoot);
}

static int32_t createSetOpSortLogicNode(SLogicPlanContext* pCxt, SSetOperator* pSetOperator, SLogicNode** pLogicNode) {
  if (NULL == pSetOperator->pOrderByList) {
    return TSDB_CODE_SUCCESS;
  }

  SSortLogicNode* pSort = NULL;
  int32_t         code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SORT, (SNode**)&pSort);
  if (NULL == pSort) {
    return code;
  }

  TSWAP(pSort->node.pLimit, pSetOperator->pLimit);

  pSort->node.pTargets = NULL;
  code = nodesCloneList(pSetOperator->pProjectionList, &pSort->node.pTargets);

  if (TSDB_CODE_SUCCESS == code) {
    pSort->pSortKeys = NULL;
    code = nodesCloneList(pSetOperator->pOrderByList, &pSort->pSortKeys);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = (SLogicNode*)pSort;
  } else {
    nodesDestroyNode((SNode*)pSort);
  }

  return code;
}

static int32_t createSetOpProjectLogicNode(SLogicPlanContext* pCxt, SSetOperator* pSetOperator,
                                           SLogicNode** pLogicNode) {
  SProjectLogicNode* pProject = NULL;
  int32_t            code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_PROJECT, (SNode**)&pProject);
  if (NULL == pProject) {
    return code;
  }

  if (NULL == pSetOperator->pOrderByList) {
    TSWAP(pProject->node.pLimit, pSetOperator->pLimit);
  }
  pProject->ignoreGroupId = true;
  pProject->isSetOpProj = true;

  pProject->pProjections = NULL;
  code = nodesCloneList(pSetOperator->pProjectionList, &pProject->pProjections);

  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByProjections(pCxt, pSetOperator->stmtName, pSetOperator->pProjectionList,
                                     &pProject->node.pTargets);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = (SLogicNode*)pProject;
  } else {
    nodesDestroyNode((SNode*)pProject);
  }

  return code;
}

static int32_t createSetOpAggLogicNode(SLogicPlanContext* pCxt, SSetOperator* pSetOperator, SLogicNode** pLogicNode) {
  SAggLogicNode* pAgg = NULL;
  int32_t        code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_AGG, (SNode**)&pAgg);
  if (NULL == pAgg) {
    return code;
  }

  if (NULL == pSetOperator->pOrderByList) {
    TSWAP(pAgg->node.pSlimit, pSetOperator->pLimit);
  }

  pAgg->pGroupKeys = NULL;
  code = nodesCloneList(pSetOperator->pProjectionList, &pAgg->pGroupKeys);

  // rewrite the expression in subsequent clauses
  if (TSDB_CODE_SUCCESS == code) {
    code = rewriteExprs(pAgg->pGroupKeys, pSetOperator->pOrderByList);
  }

  // set the output
  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByRewriteExprs(pAgg->pGroupKeys, &pAgg->node.pTargets);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = (SLogicNode*)pAgg;
  } else {
    nodesDestroyNode((SNode*)pAgg);
  }

  return code;
}

// A set operator's projections keep the declared widths, while an operand's plan may
// have widened its varlen columns to the source widths (see widenVirtualScanCols).  The
// dispatcher requires every incoming block's rowSize to equal the schema totalRowSize
// exactly, so one widened operand fails the whole query with QRY_INVALID_INPUT.  Varlen
// output columns must therefore carry a single width across the whole set-op subtree.
// Every node involved (set-op targets/projections, sort keys, agg group keys) is cloned
// from pSetOperator->pProjectionList, so widening that ONE list before any clone is
// taken makes the entire subtree consistent; the operands' own top projections must be
// widened too because they size the blocks each operand emits.
static void widenSetOpProjectionsByChildren(SSetOperator* pSetOperator, SNodeList* pChildren) {
  if (NULL == pSetOperator->pProjectionList || NULL == pChildren) {
    return;
  }
  int32_t colIdx = 0;
  SNode*  pProj = NULL;
  FOREACH(pProj, pSetOperator->pProjectionList) {
    if (QUERY_NODE_COLUMN == nodeType(pProj) && IS_VAR_DATA_TYPE(((SColumnNode*)pProj)->node.resType.type)) {
      int32_t maxBytes = ((SColumnNode*)pProj)->node.resType.bytes;
      SNode*  pChild = NULL;
      FOREACH(pChild, pChildren) {
        SNode* pChildTarget = nodesListGetNode(((SLogicNode*)pChild)->pTargets, colIdx);
        if (NULL != pChildTarget && QUERY_NODE_COLUMN == nodeType(pChildTarget) &&
            IS_VAR_DATA_TYPE(((SColumnNode*)pChildTarget)->node.resType.type) &&
            ((SColumnNode*)pChildTarget)->node.resType.bytes > maxBytes) {
          maxBytes = ((SColumnNode*)pChildTarget)->node.resType.bytes;
        }
      }
      ((SColumnNode*)pProj)->node.resType.bytes = maxBytes;
      // An operand narrower than the maximum must still emit blocks as wide as the
      // set-op now declares, so widen its own top projections and targets as well.
      FOREACH(pChild, pChildren) {
        SLogicNode* pChildLogic = (SLogicNode*)pChild;
        SNode*      pChildTarget = nodesListGetNode(pChildLogic->pTargets, colIdx);
        if (NULL != pChildTarget && QUERY_NODE_COLUMN == nodeType(pChildTarget) &&
            IS_VAR_DATA_TYPE(((SColumnNode*)pChildTarget)->node.resType.type)) {
          ((SColumnNode*)pChildTarget)->node.resType.bytes = maxBytes;
        }
        if (QUERY_NODE_LOGIC_PLAN_PROJECT == nodeType(pChild)) {
          SNode* pChildProj = nodesListGetNode(((SProjectLogicNode*)pChild)->pProjections, colIdx);
          if (NULL != pChildProj && QUERY_NODE_COLUMN == nodeType(pChildProj) &&
              IS_VAR_DATA_TYPE(((SColumnNode*)pChildProj)->node.resType.type)) {
            ((SColumnNode*)pChildProj)->node.resType.bytes = maxBytes;
          }
        }
      }
    }
    ++colIdx;
  }
}

static int32_t createSetOpLogicNode(SLogicPlanContext* pCxt, SSetOperator* pSetOperator, SLogicNode** pLogicNode) {
  // Build the operands first: their plans know the real (widened) varlen widths.  Then
  // widen the projection list before the set-op node clones it, so the set-op targets,
  // the operand blocks and every later clone (sort keys, agg group keys) agree on one
  // width per output column (see widenSetOpProjectionsByChildren).
  SNodeList* pChildren = NULL;
  int32_t    code = nodesMakeList(&pChildren);
  ++pCxt->setOpDepth;
  for (int32_t i = 0; TSDB_CODE_SUCCESS == code && i < setOperatorChildCount(pSetOperator); ++i) {
    SLogicNode* pChild = NULL;
    code = createQueryLogicNode(pCxt, setOperatorChildAt(pSetOperator, i), &pChild);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListStrictAppend(pChildren, (SNode*)pChild);
    }
  }
  --pCxt->setOpDepth;

  if (TSDB_CODE_SUCCESS == code) {
    widenSetOpProjectionsByChildren(pSetOperator, pChildren);
  }

  SLogicNode* pSetOp = NULL;
  if (TSDB_CODE_SUCCESS == code) {
    switch (pSetOperator->opType) {
      case SET_OP_TYPE_UNION_ALL:
        code = createSetOpProjectLogicNode(pCxt, pSetOperator, &pSetOp);
        break;
      case SET_OP_TYPE_UNION:
        code = createSetOpAggLogicNode(pCxt, pSetOperator, &pSetOp);
        break;
      default:
        code = TSDB_CODE_FAILED;
        break;
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    // Ownership of the operand list moves to the set-op node; pChildren is cleared so
    // the destroy below never frees nodes the set-op node now owns.
    pSetOp->pChildren = pChildren;
    pChildren = NULL;
    pSetOp->precision = pSetOperator->precision;
    *pLogicNode = (SLogicNode*)pSetOp;
  } else {
    nodesDestroyNode((SNode*)pSetOp);
  }
  // Non-NULL only on the error path: releases the operands built before the failure.
  nodesDestroyList(pChildren);

  return code;
}

static int32_t createSetOperatorLogicNode(SLogicPlanContext* pCxt, SSetOperator* pSetOperator,
                                          SLogicNode** pLogicNode) {
  SLogicNode* pRoot = NULL;
  int32_t     code = createSetOpLogicNode(pCxt, pSetOperator, &pRoot);
  if (TSDB_CODE_SUCCESS == code) {
    code = createSetOpRootLogicNode(pCxt, pSetOperator, createSetOpSortLogicNode, &pRoot);
  }
  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = pRoot;
  } else {
    nodesDestroyNode((SNode*)pRoot);
  }

  return code;
}

static int32_t getMsgType(ENodeType sqlType) {
  switch (sqlType) {
    case QUERY_NODE_CREATE_TABLE_STMT:
    case QUERY_NODE_CREATE_MULTI_TABLES_STMT:
    case QUERY_NODE_CREATE_SUBTABLE_FROM_FILE_CLAUSE:
    case QUERY_NODE_CREATE_VIRTUAL_TABLE_STMT:
    case QUERY_NODE_CREATE_VIRTUAL_SUBTABLE_STMT:
      return TDMT_VND_CREATE_TABLE;
    case QUERY_NODE_DROP_TABLE_STMT:
    case QUERY_NODE_DROP_VIRTUAL_TABLE_STMT:
      return TDMT_VND_DROP_TABLE;
    case QUERY_NODE_ALTER_TABLE_STMT:
    case QUERY_NODE_ALTER_VIRTUAL_TABLE_STMT:
      return TDMT_VND_ALTER_TABLE;
    case QUERY_NODE_FLUSH_DATABASE_STMT:
      return TDMT_VND_COMMIT;
    default:
      break;
  }
  return TDMT_VND_SUBMIT;
}

static int32_t createVnodeModifLogicNode(SLogicPlanContext* pCxt, SVnodeModifyOpStmt* pStmt, SLogicNode** pLogicNode) {
  SVnodeModifyLogicNode* pModif = NULL;
  int32_t                code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_VNODE_MODIFY, (SNode**)&pModif);
  if (NULL == pModif) {
    return code;
  }
  pModif->modifyType = MODIFY_TABLE_TYPE_INSERT;
  TSWAP(pModif->pDataBlocks, pStmt->pDataBlocks);
  pModif->msgType = getMsgType(pStmt->sqlNodeType);
  *pLogicNode = (SLogicNode*)pModif;
  return TSDB_CODE_SUCCESS;
}

static int32_t createDeleteRootLogicNode(SLogicPlanContext* pCxt, SDeleteStmt* pDelete, FCreateDeleteLogicNode func,
                                         SLogicNode** pRoot) {
  return createRootLogicNode(pCxt, pDelete, pDelete->precision, (FCreateLogicNode)func, pRoot);
}

typedef struct SDeleteFilterColsCxt {
  SNodeList** pCols;
  int32_t     code;
} SDeleteFilterColsCxt;

static EDealRes collectDeleteFilterCol(SNode* pNode, void* pContext) {
  SDeleteFilterColsCxt* pCxt = (SDeleteFilterColsCxt*)pContext;
  if (QUERY_NODE_COLUMN != nodeType(pNode)) {
    return DEAL_RES_CONTINUE;
  }

  SColumnNode* pTarget = (SColumnNode*)pNode;
  SNode*       pCol = NULL;
  FOREACH(pCol, *pCxt->pCols) {
    if (pTarget->colId == ((SColumnNode*)pCol)->colId) {
      return DEAL_RES_CONTINUE;
    }
  }

  SNode* pNew = NULL;
  pCxt->code = nodesCloneNode(pNode, &pNew);
  if (TSDB_CODE_SUCCESS == pCxt->code) {
    pCxt->code = nodesListMakeStrictAppend(pCxt->pCols, pNew);
  }
  return (TSDB_CODE_SUCCESS == pCxt->code) ? DEAL_RES_CONTINUE : DEAL_RES_ERROR;
}

// The scan must read every column the filter references, on top of the ts column count() already
// pulls in.
static int32_t addDeleteFilterRefCols(SNode* pFilter, SNodeList** pCols) {
  SDeleteFilterColsCxt cxt = {.pCols = pCols, .code = TSDB_CODE_SUCCESS};
  nodesWalkExpr(pFilter, collectDeleteFilterCol, &cxt);
  return cxt.code;
}

static int32_t createDeleteScanLogicNode(SLogicPlanContext* pCxt, SDeleteStmt* pDelete, SLogicNode** pLogicNode) {
  SScanLogicNode* pScan = NULL;
  int32_t         code = makeScanLogicNode(pCxt, (SRealTableNode*)pDelete->pFromTable, false, (SLogicNode**)&pScan);

  // set columns to scan
  if (TSDB_CODE_SUCCESS == code) {
    pScan->scanType = SCAN_TYPE_TABLE;
    pScan->scanRange = pDelete->timeRange;
    pScan->pScanCols = NULL;
    code = nodesCloneList(((SFunctionNode*)pDelete->pCountFunc)->pParameterList, &pScan->pScanCols);
  }

  STableMeta* pMeta = ((SRealTableNode*)pDelete->pFromTable)->pMeta;
  if (TSDB_CODE_SUCCESS == code && hasPkInTable(pMeta)) {
    code = addPrimaryKeyCol(pCxt, (SRealTableNode*)pDelete->pFromTable, &pScan->pScanCols);
  }

  if (TSDB_CODE_SUCCESS == code && NULL != pDelete->pTagCond) {
    code = nodesCloneNode(pDelete->pTagCond, &pScan->pTagCond);
  }

  // Carried to the subplan by createScanPhysiNodeFinalize and consumed by getTableListImpl, which
  // uses it to narrow the child table candidates through the tag index before applying pTagCond.
  // Without it that path walks every child table of the super table in the vgroup.
  if (TSDB_CODE_SUCCESS == code && NULL != pDelete->pTagIndexCond) {
    code = nodesCloneNode(pDelete->pTagIndexCond, &pScan->pTagIndexCond);
  }

  // The ordinary column filter rides on the generic scan condition, the very field a SELECT uses, so
  // the scan operator applies it through the existing doFilter() path with no executor change.
  if (TSDB_CODE_SUCCESS == code && NULL != pDelete->pColumnFilter) {
    code = nodesCloneNode(pDelete->pColumnFilter, &pScan->node.pConditions);
    if (TSDB_CODE_SUCCESS == code) {
      code = addDeleteFilterRefCols(pDelete->pColumnFilter, &pScan->pScanCols);
    }
  }

  // set output
  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByRewriteExprs(pScan->pScanCols, &pScan->node.pTargets);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = (SLogicNode*)pScan;
  } else {
    nodesDestroyNode((SNode*)pScan);
  }

  return code;
}

static int32_t createDeleteAggLogicNode(SLogicPlanContext* pCxt, SDeleteStmt* pDelete, SLogicNode** pLogicNode) {
  SAggLogicNode* pAgg = NULL;
  int32_t        code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_AGG, (SNode**)&pAgg);
  if (NULL == pAgg) {
    return code;
  }

  SNode* pNew = NULL;
  code = nodesCloneNode(pDelete->pCountFunc, &pNew);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pAgg->pAggFuncs, pNew);
  }
  if (TSDB_CODE_SUCCESS == code) {
    SNode* pNew = NULL;
    code = nodesCloneNode(pDelete->pFirstFunc, &pNew);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListStrictAppend(pAgg->pAggFuncs, pNew);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    SNode* pNew = NULL;
    code = nodesCloneNode(pDelete->pLastFunc, &pNew);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListStrictAppend(pAgg->pAggFuncs, pNew);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = rewriteExpr(pAgg->pAggFuncs, &pDelete->pCountFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = rewriteExpr(pAgg->pAggFuncs, &pDelete->pFirstFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = rewriteExpr(pAgg->pAggFuncs, &pDelete->pLastFunc);
  }
  // set the output
  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByRewriteExprs(pAgg->pAggFuncs, &pAgg->node.pTargets);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = (SLogicNode*)pAgg;
  } else {
    nodesDestroyNode((SNode*)pAgg);
  }

  return code;
}

static int32_t createVnodeModifLogicNodeByDelete(SLogicPlanContext* pCxt, SDeleteStmt* pDelete,
                                                 SLogicNode** pLogicNode) {
  SVnodeModifyLogicNode* pModify = NULL;
  int32_t                code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_VNODE_MODIFY, (SNode**)&pModify);
  if (NULL == pModify) {
    return code;
  }

  SRealTableNode* pRealTable = (SRealTableNode*)pDelete->pFromTable;

  pModify->modifyType = MODIFY_TABLE_TYPE_DELETE;
  pModify->tableId = pRealTable->pMeta->uid;
  pModify->tableType = pRealTable->pMeta->tableType;
  snprintf(pModify->tableName, sizeof(pModify->tableName), "%s", pRealTable->table.tableName);
  tstrncpy(pModify->tsColName, pRealTable->pMeta->schema->name, TSDB_COL_NAME_LEN);
  pModify->deleteTimeRange = pDelete->timeRange;
  // merge: statement-level SECURE_DELETE keyword OR super table/db secureDelete metadata
  pModify->secureDelete = pDelete->secureDelete | pRealTable->pMeta->secureDelete;
  pModify->pAffectedRows = NULL;
  pModify->deleteRangeMode = (NULL != pDelete->pColumnFilter);

  if (pModify->deleteRangeMode) {
    // No aggregation runs in this mode, so the deleter needs the ts column itself: it turns the
    // scanned timestamps into precise ranges and counts the affected rows while doing so.
    SNode* pTsCol = nodesListGetNode(((SFunctionNode*)pDelete->pCountFunc)->pParameterList, 0);
    if (NULL == pTsCol) {
      nodesDestroyNode((SNode*)pModify);
      return TSDB_CODE_PLAN_INTERNAL_ERROR;
    }
    code = nodesCloneNode(pTsCol, &pModify->pStartTs);
    if (TSDB_CODE_SUCCESS != code) {
      nodesDestroyNode((SNode*)pModify);
      return code;
    }
    *pLogicNode = (SLogicNode*)pModify;
    return TSDB_CODE_SUCCESS;
  }

  code = nodesCloneNode(pDelete->pCountFunc, &pModify->pAffectedRows);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pModify);
    return code;
  }
  code = nodesCloneNode(pDelete->pFirstFunc, &pModify->pStartTs);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pModify);
    return code;
  }
  code = nodesCloneNode(pDelete->pLastFunc, &pModify->pEndTs);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pModify);
    return code;
  }

  *pLogicNode = (SLogicNode*)pModify;
  return TSDB_CODE_SUCCESS;
}

static int32_t createDeleteLogicNode(SLogicPlanContext* pCxt, SDeleteStmt* pDelete, SLogicNode** pLogicNode) {
  if (NULL == pDelete->pFromTable || nodeType(pDelete->pFromTable) != QUERY_NODE_REAL_TABLE ||
      NULL == pDelete->pCountFunc || nodeType(pDelete->pCountFunc) != QUERY_NODE_FUNCTION) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                   "DELETE plan requires a real source table and COUNT function");
  }
  SLogicNode* pRoot = NULL;
  int32_t     code = createDeleteScanLogicNode(pCxt, pDelete, &pRoot);
  // With a column filter the deleter consumes the scanned rows directly; aggregating them into a
  // single [first(ts), last(ts)] range would delete everything in between, matched or not.
  if (TSDB_CODE_SUCCESS == code && NULL == pDelete->pColumnFilter) {
    code = createDeleteRootLogicNode(pCxt, pDelete, createDeleteAggLogicNode, &pRoot);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = createDeleteRootLogicNode(pCxt, pDelete, createVnodeModifLogicNodeByDelete, &pRoot);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = pRoot;
  } else {
    nodesDestroyNode((SNode*)pRoot);
  }

  return code;
}

static int32_t creatInsertRootLogicNode(SLogicPlanContext* pCxt, SInsertStmt* pInsert, FCreateInsertLogicNode func,
                                        SLogicNode** pRoot) {
  return createRootLogicNode(pCxt, pInsert, pInsert->precision, (FCreateLogicNode)func, pRoot);
}

static int32_t createVnodeModifLogicNodeByInsert(SLogicPlanContext* pCxt, SInsertStmt* pInsert,
                                                 SLogicNode** pLogicNode) {
  SVnodeModifyLogicNode* pModify = NULL;
  int32_t                code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_VNODE_MODIFY, (SNode**)&pModify);
  if (NULL == pModify) {
    return code;
  }

  SRealTableNode* pRealTable = (SRealTableNode*)pInsert->pTable;

  pModify->modifyType = MODIFY_TABLE_TYPE_INSERT;
  pModify->tableId = pRealTable->pMeta->uid;
  pModify->stableId = pRealTable->pMeta->suid;
  pModify->tableType = pRealTable->pMeta->tableType;
  pModify->archive = pInsert->archive;
  snprintf(pModify->tableName, sizeof(pModify->tableName), "%s", pRealTable->table.tableName);
  TSWAP(pModify->pVgroupList, pRealTable->pVgroupList);
  pModify->pInsertCols = NULL;
  code = nodesCloneList(pInsert->pCols, &pModify->pInsertCols);
  if (NULL == pModify->pInsertCols) {
    nodesDestroyNode((SNode*)pModify);
    return code;
  }

  *pLogicNode = (SLogicNode*)pModify;
  return TSDB_CODE_SUCCESS;
}

static int32_t createInsertLogicNode(SLogicPlanContext* pCxt, SInsertStmt* pInsert, SLogicNode** pLogicNode) {
  SLogicNode* pRoot = NULL;
  int32_t     code = createQueryLogicNode(pCxt, pInsert->pQuery, &pRoot);
  if (TSDB_CODE_SUCCESS == code) {
    code = creatInsertRootLogicNode(pCxt, pInsert, createVnodeModifLogicNodeByInsert, &pRoot);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicNode = pRoot;
  } else {
    nodesDestroyNode((SNode*)pRoot);
  }

  return code;
}

static int32_t createQueryLogicNode(SLogicPlanContext* pCxt, SNode* pStmt, SLogicNode** pLogicNode) {
  if (NULL == pStmt) {
    return generateSyntaxErrMsgExt(&pCxt->msgBuf, TSDB_CODE_PAR_SYNTAX_ERROR,
                                   "query plan root node is missing");
  }
  switch (nodeType(pStmt)) {
    case QUERY_NODE_SELECT_STMT:
      return createSelectLogicNode(pCxt, (SSelectStmt*)pStmt, pLogicNode);
    case QUERY_NODE_VNODE_MODIFY_STMT:
      return createVnodeModifLogicNode(pCxt, (SVnodeModifyOpStmt*)pStmt, pLogicNode);
    case QUERY_NODE_EXPLAIN_STMT:
      return createQueryLogicNode(pCxt, ((SExplainStmt*)pStmt)->pQuery, pLogicNode);
    case QUERY_NODE_SET_OPERATOR:
      return createSetOperatorLogicNode(pCxt, (SSetOperator*)pStmt, pLogicNode);
    case QUERY_NODE_DELETE_STMT:
      return createDeleteLogicNode(pCxt, (SDeleteStmt*)pStmt, pLogicNode);
    case QUERY_NODE_INSERT_STMT:
      return createInsertLogicNode(pCxt, (SInsertStmt*)pStmt, pLogicNode);
    default:
      break;
  }
  return TSDB_CODE_FAILED;
}

static void doSetLogicNodeParent(SLogicNode* pNode, SLogicNode* pParent) {
  pNode->pParent = pParent;
  SNode* pChild;
  FOREACH(pChild, pNode->pChildren) { doSetLogicNodeParent((SLogicNode*)pChild, pNode); }
  if (QUERY_NODE_LOGIC_PLAN_JOIN == nodeType(pNode) &&
      (IS_ASOF_JOIN(((SJoinLogicNode*)pNode)->subType) ||
       IS_WINDOW_JOIN(((SJoinLogicNode*)pNode)->subType))) {
    planSetParentOrder(pParent, pNode->outputTsOrder, NULL);
  }
}

static void setLogicNodeParent(SLogicNode* pNode) { doSetLogicNodeParent(pNode, NULL); }

static void setLogicSubplanType(SPlanContext* pCxt, SLogicSubplan* pSubplan) {
  if (QUERY_NODE_LOGIC_PLAN_VNODE_MODIFY != nodeType(pSubplan->pNode)) {
    if (pCxt->hasScan) {
      pSubplan->subplanType = (IS_HSYS_SCAN(pCxt->sysScanFlag))? SUBPLAN_TYPE_HSYSSCAN:SUBPLAN_TYPE_SCAN;
    } else {
      pSubplan->subplanType = SUBPLAN_TYPE_MERGE; // todo: sys-merge????
    }
  } else {
    SVnodeModifyLogicNode* pModify = (SVnodeModifyLogicNode*)pSubplan->pNode;
    pSubplan->subplanType = (MODIFY_TABLE_TYPE_INSERT == pModify->modifyType && NULL != pModify->node.pChildren)
                                ? SUBPLAN_TYPE_SCAN
                                : SUBPLAN_TYPE_MODIFY;
  }
}

typedef enum EStreamMultiGroupRejectReason {
  STREAM_MULTI_GROUP_REJECT_NONE = 0,
  STREAM_MULTI_GROUP_REJECT_UNSAFE_JOIN,
  STREAM_MULTI_GROUP_REJECT_MISSING_BASE_GID,
  STREAM_MULTI_GROUP_REJECT_NON_TRANSPARENT,
  STREAM_MULTI_GROUP_REJECT_CALC_GROUPING,
  STREAM_MULTI_GROUP_REJECT_PARTITION_ROWS,
  STREAM_MULTI_GROUP_REJECT_HASH_UNAVAILABLE,
} EStreamMultiGroupRejectReason;

typedef struct SStreamMultiGroupCheckContext {
  SArray*                       pJoins;
  const SNode*                  pTriggerTable;
  EStreamMultiGroupRejectReason reason;
  ENodeType                     rejectNodeType;
} SStreamMultiGroupCheckContext;

static const char* streamMultiGroupRejectReasonName(EStreamMultiGroupRejectReason reason) {
  switch (reason) {
    case STREAM_MULTI_GROUP_REJECT_UNSAFE_JOIN:
      return "unsafe JOIN";
    case STREAM_MULTI_GROUP_REJECT_MISSING_BASE_GID:
      return "missing baseGId source";
    case STREAM_MULTI_GROUP_REJECT_NON_TRANSPARENT:
      return "non-transparent operator";
    case STREAM_MULTI_GROUP_REJECT_CALC_GROUPING:
      return "calc grouping";
    case STREAM_MULTI_GROUP_REJECT_PARTITION_ROWS:
      return "%%trows";
    case STREAM_MULTI_GROUP_REJECT_HASH_UNAVAILABLE:
      return "hash algorithm unavailable";
    default:
      return "none";
  }
}

static void streamMultiGroupReject(SStreamMultiGroupCheckContext* pCxt, EStreamMultiGroupRejectReason reason,
                                   const SNode* pNode) {
  if (STREAM_MULTI_GROUP_REJECT_NONE == pCxt->reason) {
    pCxt->reason = reason;
    pCxt->rejectNodeType = NULL == pNode ? QUERY_NODE_NODE_LIST : nodeType(pNode);
  }
}

static void streamMultiGroupInspectAst(SNode* pNode, const SPlanStreamContext* pStreamCxt, bool* pHasGrouping,
                                       bool* pUsesPartitionRows, bool* pHasUnsafeJoin);

static void streamMultiGroupInspectTable(SNode* pTable, const SPlanStreamContext* pStreamCxt, bool* pHasGrouping,
                                         bool* pUsesPartitionRows, bool* pHasUnsafeJoin) {
  if (NULL == pTable || *pHasGrouping || *pUsesPartitionRows || *pHasUnsafeJoin) {
    return;
  }

  switch (nodeType(pTable)) {
    case QUERY_NODE_REAL_TABLE:
      *pUsesPartitionRows = SP_PARTITION_ROWS == ((SRealTableNode*)pTable)->placeholderType;
      break;
    case QUERY_NODE_TEMP_TABLE:
      streamMultiGroupInspectAst(((STempTableNode*)pTable)->pSubquery, pStreamCxt, pHasGrouping, pUsesPartitionRows,
                                 pHasUnsafeJoin);
      break;
    case QUERY_NODE_JOIN_TABLE: {
      SJoinTableNode* pJoin = (SJoinTableNode*)pTable;
      if (!streamExtJoinTableIsSafe(pStreamCxt, pJoin)) {
        *pHasUnsafeJoin = true;
        break;
      }
      streamMultiGroupInspectTable(pJoin->pLeft, pStreamCxt, pHasGrouping, pUsesPartitionRows, pHasUnsafeJoin);
      streamMultiGroupInspectTable(pJoin->pRight, pStreamCxt, pHasGrouping, pUsesPartitionRows, pHasUnsafeJoin);
      break;
    }
    default:
      break;
  }
}

static void streamMultiGroupInspectAst(SNode* pNode, const SPlanStreamContext* pStreamCxt, bool* pHasGrouping,
                                       bool* pUsesPartitionRows, bool* pHasUnsafeJoin) {
  if (NULL == pNode || *pHasGrouping || *pUsesPartitionRows || *pHasUnsafeJoin ||
      QUERY_NODE_SELECT_STMT != nodeType(pNode)) {
    return;
  }

  SSelectStmt* pSelect = (SSelectStmt*)pNode;
  *pHasGrouping = NULL != pSelect->pPartitionByList || NULL != pSelect->pGroupByList;
  streamMultiGroupInspectTable(pSelect->pFromTable, pStreamCxt, pHasGrouping, pUsesPartitionRows, pHasUnsafeJoin);
  SNode* pSubquery = NULL;
  FOREACH(pSubquery, pSelect->pSubQueries) {
    streamMultiGroupInspectAst(pSubquery, pStreamCxt, pHasGrouping, pUsesPartitionRows, pHasUnsafeJoin);
  }
}

static bool streamMultiGroupTreeHasJoin(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_JOIN == nodeType(pNode)) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (streamMultiGroupTreeHasJoin((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static const STableNode* streamMultiGroupTableNode(const SNode* pTable) {
  if (NULL == pTable || (QUERY_NODE_REAL_TABLE != nodeType(pTable) && QUERY_NODE_VIRTUAL_TABLE != nodeType(pTable))) {
    return NULL;
  }
  return (const STableNode*)pTable;
}

static bool streamMultiGroupSubtreeScansMatchTrigger(const SLogicNode* pNode, const SNode* pTriggerTable,
                                                     bool* pHasScan) {
  if (NULL == pNode) {
    return false;
  }

  const SName* pScanName = NULL;
  switch (nodeType(pNode)) {
    case QUERY_NODE_LOGIC_PLAN_SCAN:
      pScanName = &((const SScanLogicNode*)pNode)->tableName;
      break;
    case QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN:
      pScanName = &((const SVirtualScanLogicNode*)pNode)->tableName;
      break;
    default:
      break;
  }

  if (NULL != pScanName) {
    const STableNode* pTrigger = streamMultiGroupTableNode(pTriggerTable);
    *pHasScan = true;
    return NULL != pTrigger && 0 == strcasecmp(pTrigger->dbName, pScanName->dbname) &&
           0 == strcasecmp(pTrigger->tableName, pScanName->tname);
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (!streamMultiGroupSubtreeScansMatchTrigger((const SLogicNode*)pChild, pTriggerTable, pHasScan)) {
      return false;
    }
  }
  return true;
}

static int32_t streamMultiGroupCollect(SLogicNode* pNode, SStreamMultiGroupCheckContext* pCxt, bool inJoinTree,
                                       bool* pHasBaseGId) {
  *pHasBaseGId = false;
  if (NULL == pNode) {
    streamMultiGroupReject(pCxt, STREAM_MULTI_GROUP_REJECT_MISSING_BASE_GID, NULL);
    return TSDB_CODE_SUCCESS;
  }

  switch (nodeType(pNode)) {
    case QUERY_NODE_LOGIC_PLAN_PROJECT:
      if (1 != LIST_LENGTH(pNode->pChildren) || NULL != pNode->pLimit || NULL != pNode->pSlimit) {
        streamMultiGroupReject(pCxt, STREAM_MULTI_GROUP_REJECT_NON_TRANSPARENT, (SNode*)pNode);
        return TSDB_CODE_SUCCESS;
      }
      return streamMultiGroupCollect((SLogicNode*)nodesListGetNode(pNode->pChildren, 0), pCxt, inJoinTree, pHasBaseGId);
    case QUERY_NODE_LOGIC_PLAN_WINDOW: {
      SWindowLogicNode* pWindow = (SWindowLogicNode*)pNode;
      if (WINDOW_TYPE_EXTERNAL != pWindow->winType) {
        streamMultiGroupReject(pCxt, STREAM_MULTI_GROUP_REJECT_NON_TRANSPARENT, (SNode*)pNode);
        return TSDB_CODE_SUCCESS;
      }

      SNode* pChild = NULL;
      FOREACH(pChild, pNode->pChildren) {
        if (!streamMultiGroupTreeHasJoin((SLogicNode*)pChild)) {
          if (!inJoinTree && EXT_WIN_INPUT_WINDOW_BOUND == pWindow->extWinInputMode) {
            bool hasScan = false;
            if (!streamMultiGroupSubtreeScansMatchTrigger((SLogicNode*)pChild, pCxt->pTriggerTable, &hasScan) ||
                !hasScan) {
              streamMultiGroupReject(pCxt, STREAM_MULTI_GROUP_REJECT_MISSING_BASE_GID, pChild);
              return TSDB_CODE_SUCCESS;
            }
          }
          continue;
        }
        bool childHasBaseGId = false;
        PLAN_ERR_RET(streamMultiGroupCollect((SLogicNode*)pChild, pCxt, true, &childHasBaseGId));
        if (!childHasBaseGId) {
          return TSDB_CODE_SUCCESS;
        }
      }
      *pHasBaseGId = true;
      return TSDB_CODE_SUCCESS;
    }
    case QUERY_NODE_LOGIC_PLAN_JOIN: {
      SJoinLogicNode* pJoin = (SJoinLogicNode*)pNode;
      if (JOIN_TYPE_INNER != pJoin->joinType || JOIN_STYPE_NONE != pJoin->subType ||
          2 != LIST_LENGTH(pNode->pChildren)) {
        streamMultiGroupReject(pCxt, STREAM_MULTI_GROUP_REJECT_UNSAFE_JOIN, (SNode*)pNode);
        return TSDB_CODE_SUCCESS;
      }
      if (JOIN_ALGO_UNKNOWN != pJoin->joinAlgo && JOIN_ALGO_HASH != pJoin->joinAlgo) {
        streamMultiGroupReject(pCxt, STREAM_MULTI_GROUP_REJECT_HASH_UNAVAILABLE, (SNode*)pNode);
        return TSDB_CODE_SUCCESS;
      }

      bool leftHasBaseGId = false;
      bool rightHasBaseGId = false;
      PLAN_ERR_RET(
          streamMultiGroupCollect((SLogicNode*)nodesListGetNode(pNode->pChildren, 0), pCxt, true, &leftHasBaseGId));
      if (!leftHasBaseGId) {
        return TSDB_CODE_SUCCESS;
      }
      PLAN_ERR_RET(
          streamMultiGroupCollect((SLogicNode*)nodesListGetNode(pNode->pChildren, 1), pCxt, true, &rightHasBaseGId));
      if (!rightHasBaseGId) {
        return TSDB_CODE_SUCCESS;
      }
      if (NULL == taosArrayPush(pCxt->pJoins, &pJoin)) {
        return terrno;
      }
      *pHasBaseGId = true;
      return TSDB_CODE_SUCCESS;
    }
    case QUERY_NODE_LOGIC_PLAN_SCAN:
      streamMultiGroupReject(pCxt, STREAM_MULTI_GROUP_REJECT_MISSING_BASE_GID, (SNode*)pNode);
      return TSDB_CODE_SUCCESS;
    default:
      streamMultiGroupReject(pCxt, STREAM_MULTI_GROUP_REJECT_NON_TRANSPARENT, (SNode*)pNode);
      return TSDB_CODE_SUCCESS;
  }
}

static int32_t streamEnableMultiGroupCalc(SPlanContext* pPlanCxt, SLogicNode* pRoot, bool hasGrouping,
                                          bool usesPartitionRows, bool hasUnsafeJoin) {
  if (!pPlanCxt->streamCxt.isCalc) {
    return TSDB_CODE_SUCCESS;
  }
  pPlanCxt->streamCxt.enableMultiGroupCalc = false;

  SStreamMultiGroupCheckContext cxt = {
      .pJoins = taosArrayInit(4, POINTER_BYTES),
      .pTriggerTable = pPlanCxt->streamCxt.pTriggerTable,
      .reason = STREAM_MULTI_GROUP_REJECT_NONE,
      .rejectNodeType = QUERY_NODE_NODE_LIST,
  };
  if (NULL == cxt.pJoins) {
    return terrno;
  }

  if (hasGrouping) {
    streamMultiGroupReject(&cxt, STREAM_MULTI_GROUP_REJECT_CALC_GROUPING, pPlanCxt->pAstRoot);
  } else if (usesPartitionRows) {
    streamMultiGroupReject(&cxt, STREAM_MULTI_GROUP_REJECT_PARTITION_ROWS, pPlanCxt->pAstRoot);
  } else if (hasUnsafeJoin) {
    streamMultiGroupReject(&cxt, STREAM_MULTI_GROUP_REJECT_UNSAFE_JOIN, pPlanCxt->pAstRoot);
  } else if (0 == LIST_LENGTH(pPlanCxt->streamCxt.pTriggerPartitionList)) {
    streamMultiGroupReject(&cxt, STREAM_MULTI_GROUP_REJECT_MISSING_BASE_GID, pPlanCxt->streamCxt.pTriggerTable);
  }

  int32_t code = TSDB_CODE_SUCCESS;
  bool    hasBaseGId = false;
  if (STREAM_MULTI_GROUP_REJECT_NONE == cxt.reason) {
    code = streamMultiGroupCollect(pRoot, &cxt, false, &hasBaseGId);
  }
  if (TSDB_CODE_SUCCESS == code && STREAM_MULTI_GROUP_REJECT_NONE == cxt.reason && hasBaseGId) {
    for (int32_t i = 0; i < taosArrayGetSize(cxt.pJoins); ++i) {
      SJoinLogicNode* pJoin = *(SJoinLogicNode**)taosArrayGet(cxt.pJoins, i);
      pJoin->multiGroupJoin = true;
    }
    pPlanCxt->streamCxt.enableMultiGroupCalc = true;
  } else if (TSDB_CODE_SUCCESS == code) {
    planDebug("stream multi-group disabled: nodeType=%d reason=%s", cxt.rejectNodeType,
              streamMultiGroupRejectReasonName(cxt.reason));
  }

  taosArrayDestroy(cxt.pJoins);
  return code;
}

int32_t planFinalizeScalarRewrite(SPlanContext* ctx, SLogicNode* root) {
  setLogicNodeParent(root);
  PLAN_ERR_RET(planRebuildJoinInputProps(ctx, root));
  PLAN_ERR_RET(propagateJoinRequiredColumns(ctx->pJoinPropsStore, root));
  return adjustLogicNodeDataRequirement(root, DATA_ORDER_LEVEL_NONE);
}

int32_t createLogicPlan(SPlanContext* pCxt, SLogicSubplan** pLogicSubplan) {
  SLogicPlanContext cxt = {
      .pPlanCxt = pCxt,
      .msgBuf = {.buf = pCxt->pMsg, .len = pCxt->pMsg != NULL && pCxt->msgLen > 0 ? pCxt->msgLen : 0},
      .pCurrRoot = NULL};
  int32_t code = planCreateJoinPropsStore(pCxt);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  bool hasGrouping = false;
  bool usesPartitionRows = false;
  bool hasUnsafeJoin = false;
  if (pCxt->streamCxt.isCalc) {
    streamMultiGroupInspectAst(pCxt->pAstRoot, &pCxt->streamCxt, &hasGrouping, &usesPartitionRows, &hasUnsafeJoin);
  }

  SLogicSubplan* pSubplan = NULL;
  code = nodesMakeNode(QUERY_NODE_LOGIC_SUBPLAN, (SNode**)&pSubplan);
  if (NULL == pSubplan) {
    return code;
  }
  pSubplan->id.queryId = pCxt->queryId;
  pSubplan->id.groupId = ++pCxt->groupId;
  pSubplan->id.subplanId = 1;

  code = createQueryLogicNode(&cxt, pCxt->pAstRoot, &pSubplan->pNode);
  if (TSDB_CODE_SUCCESS == code) {
    setLogicNodeParent(pSubplan->pNode);
    if (logicTreeHasJoin(pSubplan->pNode)) {
      code = buildJoinInputProps(pCxt->pJoinPropsStore, pSubplan->pNode);
      if (code == TSDB_CODE_SUCCESS) code = propagateJoinRequiredColumns(pCxt->pJoinPropsStore, pSubplan->pNode);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    setLogicSubplanType(pCxt, pSubplan);
    code = adjustLogicNodeDataRequirement(pSubplan->pNode, DATA_ORDER_LEVEL_NONE);
  }
  if (TSDB_CODE_SUCCESS == code && !cxt.streamWindowBatchSingleGroup && !pCxt->streamCxt.enableMultiGroupCalc) {
    code = streamEnableMultiGroupCalc(pCxt, pSubplan->pNode, hasGrouping, usesPartitionRows, hasUnsafeJoin);
  }

  if (TSDB_CODE_SUCCESS == code) {
    *pLogicSubplan = pSubplan;
  } else {
    nodesDestroyNode((SNode*)pSubplan);
  }

  return code;
}

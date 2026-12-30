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

#include "planner.h"
#include "functionMgt.h"
#include "planInt.h"
#include "planCost.h"
#include "planStagePlan.h"
#include "tcompare.h"
#include "ttime.h"
#include "tglobal.h"
#include "tutil.h"

static int32_t debugPrintNode(SNode* pNode) {
  char*   pStr = NULL;
  int32_t code = nodesNodeToString(pNode, false, &pStr, NULL);
  if (TSDB_CODE_SUCCESS == code) {
    (void)printf("%s\n", pStr);
    taosMemoryFree(pStr);
  }
  return code;
}

static bool hasSplitScanHint(SNode* pNode) {
  if (NULL == pNode) {
    return false;
  }

  if (QUERY_NODE_EXPLAIN_STMT == nodeType(pNode)) {
    pNode = ((SExplainStmt*)pNode)->pQuery;
  }

  return QUERY_NODE_SELECT_STMT == nodeType(pNode) &&
         getOptHint(((SSelectStmt*)pNode)->pHint, HINT_SPLIT_SCAN);
}

static int32_t dumpQueryPlan(SQueryPlan* pPlan) {
  int32_t code = 0;
  if (!(qDebugFlag & DEBUG_DEBUG)) {
    return code;
  }

  char* pStr = NULL;
  code = nodesNodeToString((SNode*)pPlan, false, &pStr, NULL);
  if (TSDB_CODE_SUCCESS == code) {
    planDebugL("QID:0x%" PRIx64 ", Query Plan, JsonPlan: %s", pPlan->queryId, pStr);
    taosMemoryFree(pStr);
  }
  return code;
}

static void printPlanNode(SLogicNode *pNode, int32_t level) {
  // print pnode and it's child for each level
  const char *nodename = nodesNodeName(nodeType((pNode)));
  for (int32_t i = 0; i < level; i++) {
    printf("    ");
  }
  printf("%s\n", nodename);
  SNode *tmp = NULL;
  FOREACH(tmp, pNode->pChildren) {
    printPlanNode((SLogicNode *)tmp, level + 1);
  }
  return;
}

static void dumpLogicPlan(SLogicSubplan* pLogicSubplan, int32_t level) {
  for (int32_t i = 0; i < level; i++) {
    printf("    ");
  }
  printf("Sub Plan:\n");
  if (pLogicSubplan->pNode) {
     printPlanNode(pLogicSubplan->pNode, level);
  }
  SNode *pNode = NULL;
  FOREACH(pNode, pLogicSubplan->pChildren) {
    dumpLogicPlan((SLogicSubplan *)pNode, level + 2);
  }
  return;
}

typedef struct SPlanQueryUnit {
  SPlanContext* pCtx;
  SPlanContext  localCtx;
  bool          ownsCtx;
  bool          isRoot;
  SNode*        pAstRoot;
  SLogicSubplan* pLogicSubplan;
  SQueryLogicPlan* pLogicPlan;
  SQueryPlan*     pPhysiPlan;
  int32_t         origSubQIdx;
  int32_t         finalSubQIdx;
  bool            shared;
  SArray*         pDependencies;
  bool            canDecorrelate;
  bool            streamSubqueryNeedsSerialFetch;
  const SCorrelatedSubqueryNode* pCorrelationCall;  // Borrowed from the state-owned snapshot.
} SPlanQueryUnit;

typedef struct SPlanSubqueryState {
  SNode*          pTopAstRoot;
  SNodeList*      pAllSubQueries;
  int32_t         numSubQueries;
  SPlanQueryUnit  rootUnit;
  SPlanQueryUnit** pSubqueryUnits;  // indexed by original global subQIdx
  SCorrelatedSubqueryNode** pCorrelationCalls;  // Owned snapshots, same indexing.
  int32_t*        pCanonicalSubqueries;  // Original index to first equivalent query; AST ownership is unchanged.
  bool            concurrentSubqueries;
} SPlanSubqueryState;

typedef struct SPlanCollectCorrelationContext {
  SPlanSubqueryState* pState;
  int32_t             code;
} SPlanCollectCorrelationContext;

static void planWalkQueryCorrelationExprs(SNode* pQuery, FNodeWalker walker, void* pContext);
static void planWalkQueryExprs(SNode* pQuery, FNodeWalker walker, void* pContext, bool includeBounds);

static void planWalkTableQueryExprs(SNode* pTable, FNodeWalker walker, void* pContext, bool includeBounds) {
  if (NULL == pTable) {
    return;
  }
  if (QUERY_NODE_JOIN_TABLE == nodeType(pTable)) {
    SJoinTableNode* pJoin = (SJoinTableNode*)pTable;
    nodesWalkExpr(pJoin->pWindowOffset, walker, pContext);
    nodesWalkExpr(pJoin->pJLimit, walker, pContext);
    if (includeBounds) {
      nodesWalkExprs(pJoin->pWindowTime, walker, pContext);
      nodesWalkExpr(pJoin->addPrimCond, walker, pContext);
    }
    planWalkTableQueryExprs(pJoin->pLeft, walker, pContext, includeBounds);
    planWalkTableQueryExprs(pJoin->pRight, walker, pContext, includeBounds);
  } else if (QUERY_NODE_TEMP_TABLE == nodeType(pTable)) {
    planWalkQueryExprs(((STempTableNode*)pTable)->pSubquery, walker, pContext, includeBounds);
  }
}

static void planWalkQueryExprs(SNode* pQuery, FNodeWalker walker, void* pContext, bool includeBounds) {
  if (NULL == pQuery) {
    return;
  }
  if (QUERY_NODE_SET_OPERATOR == nodeType(pQuery)) {
    SSetOperator* pSet = (SSetOperator*)pQuery;
    nodesWalkExprs(pSet->pProjectionList, walker, pContext);
    nodesWalkExprs(pSet->pOrderByList, walker, pContext);
    if (includeBounds) {
      nodesWalkExpr(pSet->pLimit, walker, pContext);
    }
    for (int32_t i = 0; i < setOperatorChildCount(pSet); ++i) {
      planWalkQueryExprs(setOperatorChildAt(pSet, i), walker, pContext, includeBounds);
    }
    return;
  }
  if (QUERY_NODE_SELECT_STMT != nodeType(pQuery)) {
    return;
  }
  SSelectStmt* pSelect = (SSelectStmt*)pQuery;
  nodesWalkSelectStmt(pSelect, SQL_CLAUSE_FROM, walker, pContext);
  nodesWalkExpr(pSelect->pRange, walker, pContext);
  nodesWalkExpr(pSelect->pRangeAround, walker, pContext);
  nodesWalkExpr(pSelect->pEvery, walker, pContext);
  if (includeBounds) {
    nodesWalkExpr((SNode*)pSelect->pLimit, walker, pContext);
    nodesWalkExpr((SNode*)pSelect->pSlimit, walker, pContext);
    nodesWalkExpr(pSelect->pTimeRange, walker, pContext);
  }
  planWalkTableQueryExprs(pSelect->pFromTable, walker, pContext, includeBounds);
}

static void planWalkQueryCorrelationExprs(SNode* pQuery, FNodeWalker walker, void* pContext) {
  planWalkQueryExprs(pQuery, walker, pContext, false);
}

static EDealRes planCollectCorrelationCall(SNode* pNode, void* pContext) {
  if (QUERY_NODE_CORRELATED_SUBQUERY != nodeType(pNode)) {
    return DEAL_RES_CONTINUE;
  }
  SPlanCollectCorrelationContext* pCxt = (SPlanCollectCorrelationContext*)pContext;
  const SCorrelatedSubqueryNode* pCall = (const SCorrelatedSubqueryNode*)pNode;
  if (pCall->templateId < 0 || pCall->templateId >= pCxt->pState->numSubQueries) {
    pCxt->code = TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
    return DEAL_RES_ERROR;
  }
  SCorrelatedSubqueryNode* pPrevious = pCxt->pState->pCorrelationCalls[pCall->templateId];
  if (NULL != pPrevious && (pPrevious->exprId != pCall->exprId || pPrevious->scopeId != pCall->scopeId)) {
    pCxt->code = TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
    return DEAL_RES_ERROR;
  }
  if (NULL == pPrevious) {
    SNode* pSnapshot = NULL;
    pCxt->code = nodesCloneNode((const SNode*)pCall, &pSnapshot);
    if (TSDB_CODE_SUCCESS != pCxt->code) {
      return DEAL_RES_ERROR;
    }
    pCxt->pState->pCorrelationCalls[pCall->templateId] = (SCorrelatedSubqueryNode*)pSnapshot;
  }
  SNode* pBindingNode = NULL;
  FOREACH(pBindingNode, ((SCorrelatedSubqueryNode*)pNode)->pParamBindings) {
    SCorrelationParamBindingNode* pBinding = (SCorrelationParamBindingNode*)pBindingNode;
    if (pBinding->scopeId != pCall->parentScopeId || NULL == pBinding->pSource ||
        QUERY_NODE_OUTER_REF != nodeType(pBinding->pSource)) {
      continue;
    }
    SOuterRefNode* pRef = (SOuterRefNode*)pBinding->pSource;
    if (0 != pRef->tableRefId) {
      continue;
    }
    SColumnNode* pCol = NULL;
    pCxt->code = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
    if (TSDB_CODE_SUCCESS != pCxt->code) {
      return DEAL_RES_ERROR;
    }
    pCol->node.resType = pRef->node.resType;
    tstrncpy(pCol->colName, pRef->colName, sizeof(pCol->colName));
    tstrncpy(pCol->node.aliasName, pRef->colName, sizeof(pCol->node.aliasName));
    nodesDestroyNode(pBinding->pSource);
    pBinding->pSource = (SNode*)pCol;
  }
  return DEAL_RES_IGNORE_CHILD;
}

static int32_t planCollectCorrelationCalls(SPlanSubqueryState* pState) {
  int32_t                        code = TSDB_CODE_SUCCESS;
  SPlanCollectCorrelationContext cxt = {.pState = pState, .code = TSDB_CODE_SUCCESS};
  planWalkQueryCorrelationExprs(pState->pTopAstRoot, planCollectCorrelationCall, &cxt);
  PLAN_ERR_JRET(cxt.code);
  SNode* pQuery = NULL;
  FOREACH(pQuery, pState->pAllSubQueries) {
    planWalkQueryCorrelationExprs(pQuery, planCollectCorrelationCall, &cxt);
    PLAN_ERR_JRET(cxt.code);
  }
  return code;

_return:
  planError("%s failed since %s", __func__, tstrerror(code));
  return code;
}

typedef struct SPlanParamizeContext {
  const SCorrelatedSubqueryNode* pCall;
  int32_t                        code;
} SPlanParamizeContext;

static const SCorrelationParamBindingNode* planFindCorrelationParam(
    const SCorrelatedSubqueryNode* pCall, int32_t scopeId, int64_t bindingId) {
  SNode* pNode = NULL;
  FOREACH(pNode, pCall->pParamBindings) {
    const SCorrelationParamBindingNode* pBinding = (const SCorrelationParamBindingNode*)pNode;
    if (pBinding->scopeId == scopeId && pBinding->bindingId == bindingId) {
      return pBinding;
    }
  }
  return NULL;
}

static EDealRes planReplaceOuterRefWithParam(SNode** ppNode, void* pContext) {
  if (QUERY_NODE_CORRELATED_SUBQUERY == nodeType(*ppNode)) {
    return DEAL_RES_IGNORE_CHILD;
  }
  if (QUERY_NODE_OUTER_REF != nodeType(*ppNode)) {
    return DEAL_RES_CONTINUE;
  }

  SPlanParamizeContext* pCxt = (SPlanParamizeContext*)pContext;
  SOuterRefNode* pRef = (SOuterRefNode*)*ppNode;
  const SCorrelationParamBindingNode* pBinding =
      planFindCorrelationParam(pCxt->pCall, pRef->scopeId, pRef->bindingId);

  int32_t code = TSDB_CODE_SUCCESS;
  SCorrelationParamNode* pParam = NULL;
  if (NULL == pBinding) {
    PLAN_ERR_JRET(TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  }
  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_CORRELATION_PARAM, (SNode**)&pParam));
  pParam->paramId = pBinding->paramId;
  pParam->node.resType = pRef->node.resType;
  tstrncpy(pParam->node.aliasName, pRef->node.aliasName, sizeof(pParam->node.aliasName));
  tstrncpy(pParam->node.userAlias, pRef->node.userAlias, sizeof(pParam->node.userAlias));
  tstrncpy(pParam->node.srcTable, pRef->node.srcTable, sizeof(pParam->node.srcTable));
  pParam->node.projIdx = pRef->node.projIdx;
  pParam->node.relatedTo = pRef->node.relatedTo;
  nodesDestroyNode(*ppNode);
  *ppNode = (SNode*)pParam;
  return DEAL_RES_IGNORE_CHILD;

_return:
  pCxt->code = code;
  planError("%s failed since %s", __func__, tstrerror(code));
  nodesDestroyNode((SNode*)pParam);
  return DEAL_RES_ERROR;
}

static void planParamizeQueryOuterRefs(SNode* pQuery, SPlanParamizeContext* pCxt);

static void planParamizeTableOuterRefs(SNode* pTable, SPlanParamizeContext* pCxt) {
  if (NULL == pTable || TSDB_CODE_SUCCESS != pCxt->code) {
    return;
  }
  if (QUERY_NODE_JOIN_TABLE == nodeType(pTable)) {
    SJoinTableNode* pJoin = (SJoinTableNode*)pTable;
    nodesRewriteExpr(&pJoin->pWindowOffset, planReplaceOuterRefWithParam, pCxt);
    nodesRewriteExpr(&pJoin->pJLimit, planReplaceOuterRefWithParam, pCxt);
    planParamizeTableOuterRefs(pJoin->pLeft, pCxt);
    planParamizeTableOuterRefs(pJoin->pRight, pCxt);
  } else if (QUERY_NODE_TEMP_TABLE == nodeType(pTable)) {
    planParamizeQueryOuterRefs(((STempTableNode*)pTable)->pSubquery, pCxt);
  }
}

static void planParamizeQueryOuterRefs(SNode* pQuery, SPlanParamizeContext* pCxt) {
  if (NULL == pQuery || TSDB_CODE_SUCCESS != pCxt->code) {
    return;
  }
  if (QUERY_NODE_SET_OPERATOR == nodeType(pQuery)) {
    SSetOperator* pSet = (SSetOperator*)pQuery;
    nodesRewriteExprs(pSet->pProjectionList, planReplaceOuterRefWithParam, pCxt);
    nodesRewriteExprs(pSet->pOrderByList, planReplaceOuterRefWithParam, pCxt);
    for (int32_t i = 0; i < setOperatorChildCount(pSet); ++i) {
      planParamizeQueryOuterRefs(setOperatorChildAt(pSet, i), pCxt);
    }
    return;
  }
  if (QUERY_NODE_SELECT_STMT != nodeType(pQuery)) {
    return;
  }
  SSelectStmt* pSelect = (SSelectStmt*)pQuery;
  nodesRewriteSelectStmt(pSelect, SQL_CLAUSE_FROM, planReplaceOuterRefWithParam, pCxt);
  planParamizeTableOuterRefs(pSelect->pFromTable, pCxt);
}

static EDealRes planBindInheritedCorrelationSource(SNode* pNode, void* pContext) {
  if (QUERY_NODE_CORRELATED_SUBQUERY != nodeType(pNode)) {
    return DEAL_RES_CONTINUE;
  }
  SPlanParamizeContext* pCxt = (SPlanParamizeContext*)pContext;
  SCorrelatedSubqueryNode* pNested = (SCorrelatedSubqueryNode*)pNode;
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SNode* pBindingNode = NULL;
  FOREACH(pBindingNode, pNested->pParamBindings) {
    SCorrelationParamBindingNode* pBinding = (SCorrelationParamBindingNode*)pBindingNode;
    if (NULL == pBinding->pSource || QUERY_NODE_OUTER_REF != nodeType(pBinding->pSource)) {
      continue;
    }
    SOuterRefNode* pRef = (SOuterRefNode*)pBinding->pSource;
    const SCorrelationParamBindingNode* pInherited =
        planFindCorrelationParam(pCxt->pCall, pRef->scopeId, pRef->bindingId);
    QUERY_CHECK_NULL(pInherited, code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
    pBinding->sourceKind = CORRELATION_SOURCE_INHERITED;
    pBinding->inheritedParamId = pInherited->paramId;
    nodesDestroyNode(pBinding->pSource);
    pBinding->pSource = NULL;
  }
  return DEAL_RES_IGNORE_CHILD;

_return:
  pCxt->code = code;
  planError("%s failed since %s", __func__, tstrerror(code));
  return DEAL_RES_ERROR;
}

static int32_t planParamizeCorrelationUnit(SPlanQueryUnit* pUnit) {
  int32_t              code = TSDB_CODE_SUCCESS;
  SPlanParamizeContext cxt = {.pCall = pUnit->pCorrelationCall, .code = TSDB_CODE_SUCCESS};
  planParamizeQueryOuterRefs(pUnit->pAstRoot, &cxt);
  PLAN_ERR_JRET(cxt.code);
  planWalkQueryCorrelationExprs(pUnit->pAstRoot, planBindInheritedCorrelationSource, &cxt);
  PLAN_ERR_JRET(cxt.code);
  return code;

_return:
  planError("%s failed since %s", __func__, tstrerror(code));
  return code;
}

typedef struct SPlanRemoteRewriteCtx {
  SPlanSubqueryState* pState;
  const int32_t*      pOldToNew;
  bool                insideRemotePlan;
  int32_t             code;
  uint64_t            queryId;
  int32_t             currentSubQIdx;
  SPlanQueryUnit*      pUnit;
  int32_t             dependencyLimit;
} SPlanRemoteRewriteCtx;

typedef struct SPlanRemoteMarkCtx {
  SPlanContext* pCxt;
  int32_t       code;
  int32_t       ownerSubQIdx;
} SPlanRemoteMarkCtx;

static SNode* planExtractQueryRoot(SNode* pAstRoot) {
  switch (nodeType(pAstRoot)) {
    case QUERY_NODE_EXPLAIN_STMT:
      return ((SExplainStmt*)pAstRoot)->pQuery;
    case QUERY_NODE_INSERT_STMT:
      return ((SInsertStmt*)pAstRoot)->pQuery;
    default:
      return pAstRoot;
  }
}

static SNodeList* planExtractSubQueries(SNode* pAstRoot) {
  SNode* pRoot = planExtractQueryRoot(pAstRoot);
  if (NULL == pRoot) {
    return NULL;
  }

  switch (nodeType(pRoot)) {
    case QUERY_NODE_SELECT_STMT:
      return ((SSelectStmt*)pRoot)->pSubQueries;
    case QUERY_NODE_SET_OPERATOR:
      return ((SSetOperator*)pRoot)->pSubQueries;
    default:
      return NULL;
  }
}

static bool isExternalWindowSubquery(SNode* pRoot, int32_t subQIdx);

static SPlanSubqueryState* planGetSubqueryStateImpl(const SPlanContext* pCxt) {
  return (NULL != pCxt) ? (SPlanSubqueryState*)pCxt->pSubqueryState : NULL;
}

static SPlanQueryUnit* planGetQueryUnitImpl(const SPlanContext* pCxt, int32_t subQIdx) {
  SPlanSubqueryState* pState = planGetSubqueryStateImpl(pCxt);
  if (NULL == pState || subQIdx < 0 || subQIdx >= pState->numSubQueries) {
    return NULL;
  }
  return pState->pSubqueryUnits[pState->pCanonicalSubqueries[subQIdx]];
}

static SLogicNode* planUnwrapQuantifyRenderLogic(SLogicNode* pRoot) {
  if (NULL == pRoot) {
    return NULL;
  }

  SLogicNode* pCurr = pRoot;
  if (QUERY_NODE_LOGIC_PLAN_PROJECT == nodeType(pCurr) && pCurr->pChildren != NULL &&
      1 == LIST_LENGTH(pCurr->pChildren)) {
    pCurr = (SLogicNode*)nodesListGetNode(pCurr->pChildren, 0);
  }

  if (NULL == pCurr || QUERY_NODE_LOGIC_PLAN_AGG != nodeType(pCurr)) {
    return pRoot;
  }

  SAggLogicNode* pAgg = (SAggLogicNode*)pCurr;
  if (pAgg->pGroupKeys != NULL && LIST_LENGTH(pAgg->pGroupKeys) > 0) {
    return pRoot;
  }
  if (NULL == pAgg->pAggFuncs || LIST_LENGTH(pAgg->pAggFuncs) != 2 || NULL == pAgg->node.pChildren ||
      LIST_LENGTH(pAgg->node.pChildren) != 1) {
    return pRoot;
  }

  bool hasHasNull = false;
  bool hasMinOrMax = false;
  SNode* pFuncNode = NULL;
  FOREACH(pFuncNode, pAgg->pAggFuncs) {
    if (QUERY_NODE_FUNCTION != nodeType(pFuncNode)) {
      return pRoot;
    }
    const SFunctionNode* pFunc = (const SFunctionNode*)pFuncNode;
    if (0 == strcmp(pFunc->functionName, "_has_null")) {
      hasHasNull = true;
    } else if (0 == strcasecmp(pFunc->functionName, "min") || 0 == strcasecmp(pFunc->functionName, "max")) {
      hasMinOrMax = true;
    }
  }

  if (!hasHasNull || !hasMinOrMax) {
    return pRoot;
  }

  return (SLogicNode*)nodesListGetNode(pAgg->node.pChildren, 0);
}

SLogicNode* planGetSubqueryRenderLogic(const SPlanContext* pCxt, int32_t subQIdx, ENodeType remoteNodeType) {
  SPlanQueryUnit* pUnit = planGetQueryUnitImpl(pCxt, subQIdx);
  if (NULL == pUnit || NULL == pUnit->pLogicSubplan) {
    return NULL;
  }
  return (QUERY_NODE_REMOTE_ROW == remoteNodeType) ? planUnwrapQuantifyRenderLogic(pUnit->pLogicSubplan->pNode)
                                                   : pUnit->pLogicSubplan->pNode;
}

bool planIsSubqueryPushedDown(const SPlanContext* pCxt, int32_t subQIdx) {
  SPlanQueryUnit* pUnit = planGetQueryUnitImpl(pCxt, subQIdx);
  return (NULL != pUnit && NULL != pUnit->pLogicSubplan) ? pUnit->pLogicSubplan->pushedDown : false;
}

bool planIsSharedSubquery(const SPlanContext* pCxt, int32_t subQIdx) {
  SPlanQueryUnit* pUnit = planGetQueryUnitImpl(pCxt, subQIdx);
  return NULL != pUnit && pUnit->shared;
}

bool planIsExternalWindowSubquery(const SPlanContext* pCxt, int32_t subQIdx) {
  SPlanSubqueryState* pState = planGetSubqueryStateImpl(pCxt);
  return (NULL != pState) ? isExternalWindowSubquery(pState->pTopAstRoot, subQIdx) : false;
}

static bool planGetRemoteExprInfo(SNode* pNode, int32_t** ppSubQIdx, EFqSubqRenderMode** ppRenderMode,
                                  SNode*** pppRemotePlan) {
  switch (nodeType(pNode)) {
    case QUERY_NODE_REMOTE_VALUE: {
      SRemoteValueNode* pRemote = (SRemoteValueNode*)pNode;
      *ppSubQIdx = &pRemote->subQIdx;
      *ppRenderMode = &pRemote->renderMode;
      *pppRemotePlan = &pRemote->pRemotePlan;
      return true;
    }
    case QUERY_NODE_REMOTE_VALUE_LIST: {
      SRemoteValueListNode* pRemote = (SRemoteValueListNode*)pNode;
      *ppSubQIdx = &pRemote->subQIdx;
      *ppRenderMode = &pRemote->renderMode;
      *pppRemotePlan = &pRemote->pRemotePlan;
      return true;
    }
    case QUERY_NODE_REMOTE_ROW: {
      SRemoteRowNode* pRemote = (SRemoteRowNode*)pNode;
      *ppSubQIdx = &pRemote->subQIdx;
      *ppRenderMode = &pRemote->renderMode;
      *pppRemotePlan = &pRemote->pRemotePlan;
      return true;
    }
    case QUERY_NODE_REMOTE_ZERO_ROWS: {
      SRemoteZeroRowsNode* pRemote = (SRemoteZeroRowsNode*)pNode;
      *ppSubQIdx = &pRemote->subQIdx;
      *ppRenderMode = &pRemote->renderMode;
      *pppRemotePlan = &pRemote->pRemotePlan;
      return true;
    }
    case QUERY_NODE_REMOTE_TABLE:
      *ppSubQIdx = &((SRemoteTableNode*)pNode)->subQIdx;
      *ppRenderMode = NULL;
      *pppRemotePlan = NULL;
      return true;
    default:
      return false;
  }
}

static void planWalkLogicFieldsImpl(SLogicNode* pNode, FNodeWalker walker, void* pContext) {
  if (NULL == pNode) {
    return;
  }

  nodesWalkExprs(pNode->pTargets, walker, pContext);
  nodesWalkExpr(pNode->pConditions, walker, pContext);
  nodesWalkExpr(pNode->pLimit, walker, pContext);
  nodesWalkExpr(pNode->pSlimit, walker, pContext);

  switch (nodeType(pNode)) {
    case QUERY_NODE_LOGIC_PLAN_SCAN: {
      SScanLogicNode* pScan = (SScanLogicNode*)pNode;
      nodesWalkExprs(pScan->pScanCols, walker, pContext);
      nodesWalkExprs(pScan->pScanPseudoCols, walker, pContext);
      nodesWalkExpr(pScan->pTimeRange, walker, pContext);
      nodesWalkExpr(pScan->pExtTimeRange, walker, pContext);
      nodesWalkExpr(pScan->pPrimaryCond, walker, pContext);
      nodesWalkExpr(pScan->pTagCond, walker, pContext);
      nodesWalkExpr(pScan->pTagIndexCond, walker, pContext);
      nodesWalkExprs(pScan->pDynamicScanFuncs, walker, pContext);
      nodesWalkExprs(pScan->pGroupTags, walker, pContext);
      nodesWalkExprs(pScan->pEmptyGroupTags, walker, pContext);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_JOIN: {
      SJoinLogicNode* pJoin = (SJoinLogicNode*)pNode;
      nodesWalkExpr(pJoin->pWindowOffset, walker, pContext);
      nodesWalkExpr(pJoin->pJLimit, walker, pContext);
      nodesWalkExpr(pJoin->addPrimEqCond, walker, pContext);
      nodesWalkExpr(pJoin->pPrimKeyEqCond, walker, pContext);
      nodesWalkExpr(pJoin->pColEqCond, walker, pContext);
      nodesWalkExpr(pJoin->pColOnCond, walker, pContext);
      nodesWalkExpr(pJoin->pTagEqCond, walker, pContext);
      nodesWalkExpr(pJoin->pTagOnCond, walker, pContext);
      nodesWalkExpr(pJoin->pFullOnCond, walker, pContext);
      nodesWalkExprs(pJoin->pLeftEqNodes, walker, pContext);
      nodesWalkExprs(pJoin->pRightEqNodes, walker, pContext);
      nodesWalkExpr(pJoin->pLeftOnCond, walker, pContext);
      nodesWalkExpr(pJoin->pRightOnCond, walker, pContext);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_AGG: {
      SAggLogicNode* pAgg = (SAggLogicNode*)pNode;
      nodesWalkExprs(pAgg->pGroupKeys, walker, pContext);
      nodesWalkExprs(pAgg->pAggFuncs, walker, pContext);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_SCALAR_CHECK:
    case QUERY_NODE_LOGIC_PLAN_PROJECT:
      nodesWalkExprs(((SProjectLogicNode*)pNode)->pProjections, walker, pContext);
      break;
    case QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC:
      nodesWalkExprs(((SIndefRowsFuncLogicNode*)pNode)->pFuncs, walker, pContext);
      break;
    case QUERY_NODE_LOGIC_PLAN_INTERP_FUNC: {
      SInterpFuncLogicNode* pInterp = (SInterpFuncLogicNode*)pNode;
      nodesWalkExprs(pInterp->pFuncs, walker, pContext);
      nodesWalkExpr(pInterp->pTimeRange, walker, pContext);
      nodesWalkExpr(pInterp->pFillValues, walker, pContext);
      nodesWalkExpr(pInterp->pTimeSeries, walker, pContext);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_FORECAST_FUNC:
    case QUERY_NODE_LOGIC_PLAN_ANALYSIS_FUNC:
      nodesWalkExprs(((SForecastFuncLogicNode*)pNode)->pFuncs, walker, pContext);
      break;
    case QUERY_NODE_LOGIC_PLAN_GROUP_CACHE:
      nodesWalkExprs(((SGroupCacheLogicNode*)pNode)->pGroupCols, walker, pContext);
      break;
    case QUERY_NODE_LOGIC_PLAN_WINDOW: {
      SWindowLogicNode* pWin = (SWindowLogicNode*)pNode;
      nodesWalkExprs(pWin->pFuncs, walker, pContext);
      nodesWalkExpr(pWin->pTimeRange, walker, pContext);
      nodesWalkExpr(pWin->pTspk, walker, pContext);
      nodesWalkExpr(pWin->pTsEnd, walker, pContext);
      nodesWalkExprs(pWin->pStateExprs, walker, pContext);
      nodesWalkExpr(pWin->pStartCond, walker, pContext);
      nodesWalkExpr(pWin->pEndCond, walker, pContext);
      nodesWalkExprs(pWin->pColList, walker, pContext);
      nodesWalkExprs(pWin->pProjs, walker, pContext);
      nodesWalkExprs(pWin->extFill.pFillExprs, walker, pContext);
      nodesWalkExpr(pWin->extFill.pFillValues, walker, pContext);
      nodesWalkExprs(pWin->pAnomalyExpr, walker, pContext);
      nodesWalkExpr(pWin->pSubquery, walker, pContext);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_FILL: {
      SFillLogicNode* pFill = (SFillLogicNode*)pNode;
      nodesWalkExprs(pFill->pFillExprs, walker, pContext);
      nodesWalkExprs(pFill->pNotFillExprs, walker, pContext);
      nodesWalkExpr(pFill->pWStartTs, walker, pContext);
      nodesWalkExpr(pFill->pValues, walker, pContext);
      nodesWalkExpr(pFill->pTimeRange, walker, pContext);
      nodesWalkExprs(pFill->pFillNullExprs, walker, pContext);
      nodesWalkExpr(pFill->pSurroundingTime, walker, pContext);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_SORT:
      nodesWalkExprs(((SSortLogicNode*)pNode)->pSortKeys, walker, pContext);
      break;
    case QUERY_NODE_LOGIC_PLAN_PARTITION: {
      SPartitionLogicNode* pPart = (SPartitionLogicNode*)pNode;
      nodesWalkExprs(pPart->pPartitionKeys, walker, pContext);
      nodesWalkExprs(pPart->pTags, walker, pContext);
      nodesWalkExpr(pPart->pSubtable, walker, pContext);
      nodesWalkExprs(pPart->pAggFuncs, walker, pContext);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_WINDOW_FUNC: {
      SWindowFuncLogicNode* pWindow = (SWindowFuncLogicNode*)pNode;
      nodesWalkExprs(pWindow->pFuncs, walker, pContext);
      nodesWalkExprs(pWindow->pPartitionKeys, walker, pContext);
      nodesWalkExprs(pWindow->pOrderKeys, walker, pContext);
      nodesWalkExpr(pWindow->pFrame, walker, pContext);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN: {
      SVirtualScanLogicNode* pVScan = (SVirtualScanLogicNode*)pNode;
      nodesWalkExprs(pVScan->pScanCols, walker, pContext);
      nodesWalkExprs(pVScan->pScanPseudoCols, walker, pContext);
      nodesWalkExprs(pVScan->pAlignCols, walker, pContext);
      nodesWalkExprs(pVScan->pLocalTags, walker, pContext);
      nodesWalkExprs(pVScan->pRefTagCols, walker, pContext);
      nodesWalkExpr(pVScan->pTagFilterCond, walker, pContext);
      break;
    }
    case QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL:
      nodesWalkExprs(((SDynQueryCtrlLogicNode*)pNode)->vtbScan.pScanCols, walker, pContext);
      break;
    default:
      break;
  }
}

typedef struct SLogicFieldWalk {
  FNodeWalker walker;
  void*       context;
  EDealRes    result;
} SLogicFieldWalk;

static EDealRes planVisitLogicField(SNode* node, void* param) {
  SLogicFieldWalk* walk = param;
  if (walk->result != DEAL_RES_END && walk->result != DEAL_RES_ERROR) {
    walk->result = walk->walker(node, walk->context);
  }
  return walk->result;
}

void planWalkLogicExprFields(SLogicNode* node, FNodeWalker walker, void* context) {
  // Each nodesWalkExpr starts a fresh traversal. Carry a visitor's stop request
  // across the separate expression fields of this operator.
  SLogicFieldWalk walk = {.walker = walker, .context = context, .result = DEAL_RES_CONTINUE};
  planWalkLogicFieldsImpl(node, planVisitLogicField, &walk);
}

static void planWalkLogicTreeForRewrite(SLogicNode* pNode, FNodeWalker walker, SPlanRemoteRewriteCtx* pCtx) {
  if (NULL == pNode || TSDB_CODE_SUCCESS != pCtx->code) {
    return;
  }

  planWalkLogicExprFields(pNode, walker, pCtx);
  if (TSDB_CODE_SUCCESS != pCtx->code) {
    return;
  }

  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode)) {
    SScanLogicNode* pScan = (SScanLogicNode*)pNode;
    if (NULL != pScan->pRemoteLogicPlan) {
      bool prev = pCtx->insideRemotePlan;
      pCtx->insideRemotePlan = true;
      planWalkLogicTreeForRewrite((SLogicNode*)pScan->pRemoteLogicPlan, walker, pCtx);
      pCtx->insideRemotePlan = prev;
      if (TSDB_CODE_SUCCESS != pCtx->code) {
        return;
      }
    }
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    planWalkLogicTreeForRewrite((SLogicNode*)pChild, walker, pCtx);
    if (TSDB_CODE_SUCCESS != pCtx->code) {
      return;
    }
  }
}

static void planWalkLogicTreeForMark(SLogicNode* pNode, FNodeWalker walker, SPlanRemoteMarkCtx* pCtx) {
  if (NULL == pNode || TSDB_CODE_SUCCESS != pCtx->code) {
    return;
  }

  planWalkLogicExprFields(pNode, walker, pCtx);
  if (TSDB_CODE_SUCCESS != pCtx->code) {
    return;
  }

  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode)) {
    SScanLogicNode* pScan = (SScanLogicNode*)pNode;
    if (NULL != pScan->pRemoteLogicPlan) {
      planWalkLogicTreeForMark((SLogicNode*)pScan->pRemoteLogicPlan, walker, pCtx);
      if (TSDB_CODE_SUCCESS != pCtx->code) {
        return;
      }
    }
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    planWalkLogicTreeForMark((SLogicNode*)pChild, walker, pCtx);
    if (TSDB_CODE_SUCCESS != pCtx->code) {
      return;
    }
  }
}

static void initSubQueryPlanContext(SPlanContext* pDst, SPlanContext* pSrc, SNode* pRoot,
                                    SPlanSubqueryState* pState, int32_t subQIdx) {
  memcpy(pDst, pSrc, sizeof(*pSrc));

  pDst->pJoinPropsStore = NULL;
  pDst->groupId++;
  pDst->streamCxt.hasExtWindow = false;
  pDst->hasScan = false;
  pDst->pSubqueryState = pState;
  pDst->subqueryIndex = subQIdx;
  pDst->pAstRoot = pRoot;
}

static bool isPartitionedExternalWindowSubquery(SNode* pRoot, int32_t subQIdx) {
  if (pRoot == NULL || subQIdx < 0) {
    return false;
  }

  if (QUERY_NODE_SELECT_STMT != nodeType(pRoot)) {
    return false;
  }

  SSelectStmt* pSelect = (SSelectStmt*)pRoot;
  if (pSelect->pWindow == NULL || QUERY_NODE_EXTERNAL_WINDOW != nodeType(pSelect->pWindow)) {
    return false;
  }

  SExternalWindowNode* pExternal = (SExternalWindowNode*)pSelect->pWindow;
  if (pSelect->pPartitionByList == NULL || pExternal->pSubquery == NULL ||
      QUERY_NODE_REMOTE_TABLE != nodeType(pExternal->pSubquery)) {
    return false;
  }

  return ((SRemoteTableNode*)pExternal->pSubquery)->subQIdx == subQIdx;
}

static bool isExternalWindowSubquery(SNode* pRoot, int32_t subQIdx) {
  if (pRoot == NULL || subQIdx < 0) {
    return false;
  }

  if (QUERY_NODE_SELECT_STMT != nodeType(pRoot)) {
    return false;
  }

  SSelectStmt* pSelect = (SSelectStmt*)pRoot;
  if (pSelect->pWindow == NULL || QUERY_NODE_EXTERNAL_WINDOW != nodeType(pSelect->pWindow)) {
    return false;
  }

  SExternalWindowNode* pExternal = (SExternalWindowNode*)pSelect->pWindow;
  if (pExternal->pSubquery == NULL || QUERY_NODE_REMOTE_TABLE != nodeType(pExternal->pSubquery)) {
    return false;
  }

  return ((SRemoteTableNode*)pExternal->pSubquery)->subQIdx == subQIdx;
}

static void planDestroyQueryUnit(SPlanQueryUnit* pUnit, bool destroyPhysiPlan) {
  if (NULL == pUnit) {
    return;
  }
  planDestroyJoinPropsStore(pUnit->pCtx);
  taosArrayDestroy(pUnit->pDependencies);
  nodesDestroyNode((SNode*)pUnit->pLogicSubplan);
  pUnit->pLogicSubplan = NULL;
  nodesDestroyNode((SNode*)pUnit->pLogicPlan);
  pUnit->pLogicPlan = NULL;
  if (destroyPhysiPlan) {
    nodesDestroyNode((SNode*)pUnit->pPhysiPlan);
    pUnit->pPhysiPlan = NULL;
  }
}

static void planDestroySubqueryState(SPlanSubqueryState* pState, bool destroyPhysiPlans) {
  if (NULL == pState) {
    return;
  }

  planDestroyQueryUnit(&pState->rootUnit, destroyPhysiPlans);
  if (NULL != pState->pSubqueryUnits) {
    for (int32_t i = 0; i < pState->numSubQueries; ++i) {
      SPlanQueryUnit* pUnit = pState->pSubqueryUnits[i];
      if (NULL == pUnit) {
        continue;
      }
      planDestroyQueryUnit(pUnit, destroyPhysiPlans);
      taosMemoryFree(pUnit);
    }
    taosMemoryFree(pState->pSubqueryUnits);
  }
  if (NULL != pState->pCorrelationCalls) {
    for (int32_t i = 0; i < pState->numSubQueries; ++i) {
      nodesDestroyNode((SNode*)pState->pCorrelationCalls[i]);
    }
    taosMemoryFree(pState->pCorrelationCalls);
  }
  taosMemoryFree(pState->pCanonicalSubqueries);
  taosMemoryFree(pState);
}

static int32_t planCreateSubqueryState(SPlanContext* pRootCxt, SPlanSubqueryState** ppState) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  SPlanSubqueryState* pState = taosMemoryCalloc(1, sizeof(*pState));
  QUERY_CHECK_NULL(pState, code, lino, _return, terrno);

  pState->pTopAstRoot = planExtractQueryRoot(pRootCxt->pAstRoot);
  pState->pAllSubQueries = planExtractSubQueries(pRootCxt->pAstRoot);
  pState->numSubQueries = (NULL != pState->pAllSubQueries) ? LIST_LENGTH(pState->pAllSubQueries) : 0;
  if (pState->numSubQueries > 0) {
    pState->pSubqueryUnits = taosMemoryCalloc((size_t)pState->numSubQueries, sizeof(SPlanQueryUnit*));
    QUERY_CHECK_NULL(pState->pSubqueryUnits, code, lino, _return, terrno);
    pState->pCorrelationCalls = taosMemoryCalloc((size_t)pState->numSubQueries,
                                                 sizeof(SCorrelatedSubqueryNode*));
    QUERY_CHECK_NULL(pState->pCorrelationCalls, code, lino, _return, terrno);
    pState->pCanonicalSubqueries = taosMemoryMalloc((size_t)pState->numSubQueries * sizeof(int32_t));
    QUERY_CHECK_NULL(pState->pCanonicalSubqueries, code, lino, _return, terrno);
    for (int32_t i = 0; i < pState->numSubQueries; ++i) {
      pState->pCanonicalSubqueries[i] = i;
    }
  }

  pState->rootUnit.pCtx = pRootCxt;
  pState->rootUnit.ownsCtx = false;
  pState->rootUnit.isRoot = true;
  pState->rootUnit.pAstRoot = pRootCxt->pAstRoot;
  pState->rootUnit.origSubQIdx = -1;
  pState->rootUnit.finalSubQIdx = -1;

  pRootCxt->pJoinPropsStore = NULL;
  pRootCxt->pSubqueryState = pState;
  pRootCxt->subqueryIndex = -1;

  planDebug("QID:0x%" PRIx64 ", plan state created, topRootType:%d, totalSubQueries:%d", pRootCxt->queryId,
            pState->pTopAstRoot ? (int)nodeType(pState->pTopAstRoot) : -1, pState->numSubQueries);

  *ppState = pState;
  return code;

_return:
  planError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  planDestroySubqueryState(pState, false);
  return code;
}

static int32_t planCreateLogicForUnit(SPlanQueryUnit* pUnit) {
  planDebug("QID:0x%" PRIx64 ", create logic plan start, queryRole:%s, origSubQIdx:%d, astType:%d, groupId:%d",
            pUnit->pCtx->queryId, pUnit->isRoot ? "root" : "subquery", pUnit->origSubQIdx,
            pUnit->pAstRoot ? (int)nodeType(pUnit->pAstRoot) : -1, pUnit->pCtx->groupId);
  pUnit->canDecorrelate = planCanDecorrelateSelect(planExtractQueryRoot(pUnit->pAstRoot), !pUnit->isRoot);
  int32_t code = createLogicPlan(pUnit->pCtx, &pUnit->pLogicSubplan);
  if (TSDB_CODE_SUCCESS == code && NULL != pUnit->pLogicSubplan) {
    planDebug("QID:0x%" PRIx64 ", create logic plan done, queryRole:%s, origSubQIdx:%d, subplanGroupId:%d, rootType:%d",
              pUnit->pCtx->queryId, pUnit->isRoot ? "root" : "subquery", pUnit->origSubQIdx,
              pUnit->pLogicSubplan->id.groupId,
              pUnit->pLogicSubplan->pNode ? (int)nodeType(pUnit->pLogicSubplan->pNode) : -1);
  }
  return code;
}

typedef struct SPlanSubqueryConsumer {
  const SNode* pNode;
  SDataType    resultType;
  SDataType    targetType;
  bool         incompatible;
} SPlanSubqueryConsumer;

typedef struct SPlanCollectConsumerContext {
  SPlanSubqueryConsumer* pConsumers;
  int32_t               numSubQueries;
  int32_t               code;
  bool                  hasExternalWindow;
} SPlanCollectConsumerContext;

static bool planSubqueryConsumersCompatible(const SPlanSubqueryConsumer* a, const SPlanSubqueryConsumer* b) {
  if (NULL == a->pNode || NULL == b->pNode || a->incompatible || b->incompatible ||
      nodeType(a->pNode) != nodeType(b->pNode) || !planSubqueryTypeEqual(a->resultType, b->resultType)) {
    return false;
  }
  if (QUERY_NODE_REMOTE_VALUE_LIST == nodeType(a->pNode)) {
    return a->targetType.type != TSDB_DATA_TYPE_NULL && planSubqueryTypeEqual(a->targetType, b->targetType);
  }
  if (QUERY_NODE_REMOTE_ROW == nodeType(a->pNode)) {
    return ((const SRemoteRowNode*)a->pNode)->isMinVal == ((const SRemoteRowNode*)b->pNode)->isMinVal;
  }
  return true;
}

static void planRecordSubqueryConsumer(SPlanCollectConsumerContext* pCtx, SNode* pNode, SDataType targetType) {
  int32_t* pSubQIdx = NULL;
  EFqSubqRenderMode* pMode = NULL;
  SNode** ppRemotePlan = NULL;
  if (!planGetRemoteExprInfo(pNode, &pSubQIdx, &pMode, &ppRemotePlan)) {
    return;
  }
  if (*pSubQIdx < 0 || *pSubQIdx >= pCtx->numSubQueries) {
    pCtx->code = TSDB_CODE_PLAN_INTERNAL_ERROR;
    return;
  }
  SPlanSubqueryConsumer consumer = {.pNode = pNode,
                                     .resultType = ((SExprNode*)pNode)->resType,
                                     .targetType = targetType};
  SPlanSubqueryConsumer* pPrevious = &pCtx->pConsumers[*pSubQIdx];
  if (NULL == pPrevious->pNode) {
    *pPrevious = consumer;
  } else if (!planSubqueryConsumersCompatible(pPrevious, &consumer)) {
    pPrevious->incompatible = true;
  }
}

static EDealRes planCollectSubqueryConsumer(SNode* pNode, void* pContext) {
  SPlanCollectConsumerContext* pCtx = pContext;
  if (TSDB_CODE_SUCCESS != pCtx->code || pCtx->hasExternalWindow) {
    return DEAL_RES_END;
  }
  if (QUERY_NODE_EXTERNAL_WINDOW == nodeType(pNode)) {
    pCtx->hasExternalWindow = true;
    return DEAL_RES_END;
  }
  if (QUERY_NODE_LIMIT == nodeType(pNode)) {
    const SLimitNode* pLimit = (const SLimitNode*)pNode;
    nodesWalkExpr((SNode*)pLimit->limit, planCollectSubqueryConsumer, pCtx);
    nodesWalkExpr((SNode*)pLimit->offset, planCollectSubqueryConsumer, pCtx);
    return DEAL_RES_IGNORE_CHILD;
  }
  if (QUERY_NODE_TIME_RANGE == nodeType(pNode)) {
    const STimeRangeNode* pRange = (const STimeRangeNode*)pNode;
    nodesWalkExpr(pRange->pStart, planCollectSubqueryConsumer, pCtx);
    nodesWalkExpr(pRange->pEnd, planCollectSubqueryConsumer, pCtx);
    return DEAL_RES_IGNORE_CHILD;
  }
  SDataType targetType = {0};
  if (QUERY_NODE_OPERATOR == nodeType(pNode)) {
    SOperatorNode* pOp = (SOperatorNode*)pNode;
    if (NULL != pOp->pRight && QUERY_NODE_REMOTE_VALUE_LIST == nodeType(pOp->pRight)) {
      // IN hashes depend on the left operand type, which scalar assigns only
      // at execution time. Keep incompatible comparisons on separate endpoints.
      if (NULL != pOp->pLeft && nodesIsExprNode(pOp->pLeft)) {
        targetType = ((SExprNode*)pOp->pLeft)->resType;
      }
      planRecordSubqueryConsumer(pCtx, pOp->pRight, targetType);
      // Visit the left expression ourselves, so the recognised list is not
      // visited again without its comparison type. Every other list position
      // is recorded below with an unknown type and therefore cannot share.
      nodesWalkExpr(pOp->pLeft, planCollectSubqueryConsumer, pCtx);
      return TSDB_CODE_SUCCESS == pCtx->code ? DEAL_RES_IGNORE_CHILD : DEAL_RES_END;
    }
  }
  planRecordSubqueryConsumer(pCtx, pNode, targetType);
  return TSDB_CODE_SUCCESS == pCtx->code ? DEAL_RES_CONTINUE : DEAL_RES_END;
}

static int32_t planCollectSharedSubqueries(SPlanContext* pCxt, SPlanSubqueryState* pState) {
  // These queries reset subquery results between events or consume table results
  // with special partition semantics. Keep their existing execution path.
  if (pCxt->topicQuery || pCxt->rSmaQuery || pCxt->streamCxt.isCalc || pCxt->streamCxt.isTrigger ||
      pCxt->streamCxt.hasExtWindow || pState->numSubQueries < 2) {
    return TSDB_CODE_SUCCESS;
  }
  SPlanSubqueryConsumer* pConsumers = taosMemoryCalloc(pState->numSubQueries, sizeof(*pConsumers));
  if (NULL == pConsumers) {
    return terrno;
  }
  SPlanCollectConsumerContext ctx = {.pConsumers = pConsumers, .numSubQueries = pState->numSubQueries};
  planWalkQueryExprs(pState->pTopAstRoot, planCollectSubqueryConsumer, &ctx, true);
  SNode* pQuery = NULL;
  FOREACH(pQuery, pState->pAllSubQueries) {
    planWalkQueryExprs(pQuery, planCollectSubqueryConsumer, &ctx, true);
  }
  if (TSDB_CODE_SUCCESS != ctx.code || ctx.hasExternalWindow) {
    taosMemoryFree(pConsumers);
    return ctx.code;
  }

  int32_t subQIdx = 0;
  FOREACH(pQuery, pState->pAllSubQueries) {
    if (NULL == pState->pCorrelationCalls[subQIdx]) {
      int32_t previousIdx = 0;
      SNode* pPrevious = NULL;
      FOREACH(pPrevious, pState->pAllSubQueries) {
        if (previousIdx >= subQIdx) {
          break;
        }
        if (pState->pCanonicalSubqueries[previousIdx] == previousIdx &&
            NULL == pState->pCorrelationCalls[previousIdx] &&
            planSubqueryConsumersCompatible(&pConsumers[previousIdx], &pConsumers[subQIdx]) &&
            planSubqueryCanShare(pPrevious, pQuery)) {
          pState->pCanonicalSubqueries[subQIdx] = previousIdx;
          planDebug("QID:0x%" PRIx64 ", share subquery, origSubQIdx:%d, canonicalSubQIdx:%d",
                    pCxt->queryId, subQIdx, previousIdx);
          break;
        }
        ++previousIdx;
      }
    }
    ++subQIdx;
  }
  taosMemoryFree(pConsumers);
  return TSDB_CODE_SUCCESS;
}

static int32_t planCreateAllLogicPlans(SPlanContext* pRootCxt, SPlanSubqueryState* pState) {
  int32_t code = planCreateLogicForUnit(&pState->rootUnit);
  if (TSDB_CODE_SUCCESS != code || 0 == pState->numSubQueries) {
    return code;
  }

  SNode* pNode = NULL;
  int32_t subQIdx = 0;
  FOREACH(pNode, pState->pAllSubQueries) {
    if (pState->pCanonicalSubqueries[subQIdx] != subQIdx) {
      pState->pSubqueryUnits[pState->pCanonicalSubqueries[subQIdx]]->shared = true;
      ++subQIdx;
      continue;
    }
    SPlanQueryUnit* pUnit = taosMemoryCalloc(1, sizeof(*pUnit));
    if (NULL == pUnit) {
      return terrno;
    }
    pUnit->pCtx = &pUnit->localCtx;
    pUnit->ownsCtx = true;
    pUnit->isRoot = false;
    pUnit->pAstRoot = pNode;
    pUnit->origSubQIdx = subQIdx;
    pUnit->finalSubQIdx = -1;
    pUnit->pCorrelationCall = pState->pCorrelationCalls[subQIdx];

    initSubQueryPlanContext(pUnit->pCtx, pRootCxt, pNode, pState, subQIdx);
    pUnit->pCtx->forceNoMergeDataBlock =
        pUnit->pCtx->forceNoMergeDataBlock || isPartitionedExternalWindowSubquery(pState->pTopAstRoot, subQIdx);

    planDebug("QID:0x%" PRIx64 ", stage1 register subquery, origSubQIdx:%d, astType:%d, forceNoMerge:%d, inheritedGroupId:%d",
              pRootCxt->queryId, subQIdx, (int)nodeType(pNode), (int)pUnit->pCtx->forceNoMergeDataBlock,
              pUnit->pCtx->groupId);

    if (NULL != pUnit->pCorrelationCall) {
      code = planParamizeCorrelationUnit(pUnit);
    }
    if (TSDB_CODE_SUCCESS == code) {
      code = planCreateLogicForUnit(pUnit);
    }
    // Column collection can allocate or replace the inherited list.
    pRootCxt->streamCxt.triggerScanList =
        pUnit->pCtx->streamCxt.triggerScanList;
    pUnit->pCtx->streamCxt.triggerScanList = NULL;
    if (TSDB_CODE_SUCCESS != code) {
      planDestroyQueryUnit(pUnit, false);
      taosMemoryFree(pUnit);
      return code;
    }

    pState->pSubqueryUnits[subQIdx] = pUnit;
    pRootCxt->groupId = ++pUnit->pCtx->groupId;
    planDebug("QID:0x%" PRIx64 ", stage1 subquery logic registered, origSubQIdx:%d, nextSiblingGroupId:%d",
              pRootCxt->queryId, subQIdx, pRootCxt->groupId);
    ++subQIdx;
  }

  return TSDB_CODE_SUCCESS;
}

int32_t planMarkSubqueryPushedDown(SPlanContext* pCxt, int32_t subQIdx);

static EDealRes planMarkRemoteSubqueryWalker(SNode* pNode, void* pContext) {
  SPlanRemoteMarkCtx* pCtx = (SPlanRemoteMarkCtx*)pContext;
  int32_t*            pSubQIdx = NULL;
  EFqSubqRenderMode*  pMode = NULL;
  SNode**             ppRemotePlan = NULL;
  if (!planGetRemoteExprInfo(pNode, &pSubQIdx, &pMode, &ppRemotePlan)) {
    return DEAL_RES_CONTINUE;
  }
  (void)pMode;
  (void)ppRemotePlan;

  planDebug("QID:0x%" PRIx64 ", mark pushedDown descendant, ownerSubQIdx:%d -> childSubQIdx:%d, nodeType:%d",
            pCtx->pCxt->queryId, pCtx->ownerSubQIdx, *pSubQIdx, (int)nodeType(pNode));
  pCtx->code = planMarkSubqueryPushedDown(pCtx->pCxt, *pSubQIdx);
  return (TSDB_CODE_SUCCESS == pCtx->code) ? DEAL_RES_IGNORE_CHILD : DEAL_RES_END;
}

int32_t planMarkSubqueryPushedDown(SPlanContext* pCxt, int32_t subQIdx) {
  SPlanQueryUnit* pUnit = planGetQueryUnitImpl(pCxt, subQIdx);
  if (NULL == pUnit || NULL == pUnit->pLogicSubplan) {
    planError("QID:0x%" PRIx64 ", invalid pushedDown mark target, subQIdx:%d, unit:%p", pCxt ? pCxt->queryId : 0,
              subQIdx, pUnit);
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  if (pUnit->pLogicSubplan->pushedDown) {
    planDebug("QID:0x%" PRIx64 ", pushedDown mark skipped, subQIdx:%d already absorbed", pCxt->queryId, subQIdx);
    return TSDB_CODE_SUCCESS;
  }

  pUnit->pLogicSubplan->pushedDown = true;
  planDebug("QID:0x%" PRIx64 ", pushedDown mark set, subQIdx:%d, logicRootType:%d", pCxt->queryId, subQIdx,
            pUnit->pLogicSubplan->pNode ? (int)nodeType(pUnit->pLogicSubplan->pNode) : -1);

  SPlanRemoteMarkCtx    markCtx = {.pCxt = pCxt, .code = TSDB_CODE_SUCCESS, .ownerSubQIdx = subQIdx};
  planWalkLogicTreeForMark(pUnit->pLogicSubplan->pNode, planMarkRemoteSubqueryWalker, &markCtx);
  return markCtx.code;
}

static int32_t planOptimizeUnit(SPlanQueryUnit* pUnit) {
  if (NULL == pUnit) {
    return TSDB_CODE_SUCCESS;
  }
  if (NULL != pUnit->pLogicSubplan && pUnit->pLogicSubplan->pushedDown) {
    planDebug("QID:0x%" PRIx64 ", stage2 skip optimize, queryRole:%s, origSubQIdx:%d already absorbed",
              pUnit->pCtx->queryId, pUnit->isRoot ? "root" : "subquery", pUnit->origSubQIdx);
    return TSDB_CODE_SUCCESS;
  }

  planDebug("QID:0x%" PRIx64 ", stage2 optimize start, queryRole:%s, origSubQIdx:%d, logicRootType:%d",
            pUnit->pCtx->queryId, pUnit->isRoot ? "root" : "subquery", pUnit->origSubQIdx,
            (NULL != pUnit->pLogicSubplan && NULL != pUnit->pLogicSubplan->pNode) ? (int)nodeType(pUnit->pLogicSubplan->pNode) : -1);
  if (!pUnit->isRoot) {
    int32_t type = E_SUB_QUERY_NOT_SET;
    nodesGetSubQType(pUnit->pAstRoot, &type);
    int32_t code = planPreprocessSubqueryLogic(pUnit->pCtx, pUnit->pLogicSubplan, (ESubQueryType)type);
    if (code) return code;
  }
  int32_t code = optimizeLogicPlan(pUnit->pCtx, pUnit->pLogicSubplan);
  if (TSDB_CODE_SUCCESS == code) {
    planDebug("QID:0x%" PRIx64 ", stage2 optimize done, queryRole:%s, origSubQIdx:%d, pushedDown:%d",
              pUnit->pCtx->queryId, pUnit->isRoot ? "root" : "subquery", pUnit->origSubQIdx,
              (int)pUnit->pLogicSubplan->pushedDown);
  }
  return code;
}

static int32_t planOptimizeAllLogicPlans(SPlanSubqueryState* pState) {
  int32_t code = planOptimizeUnit(&pState->rootUnit);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  for (int32_t i = 0; i < pState->numSubQueries; ++i) {
    code = planOptimizeUnit(pState->pSubqueryUnits[i]);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static EDealRes planAttachRemoteSubqueryWalker(SNode* pNode, void* pContext) {
  SPlanRemoteRewriteCtx* pCtx = (SPlanRemoteRewriteCtx*)pContext;
  int32_t* pSubQIdx = NULL;
  EFqSubqRenderMode* pMode = NULL;
  SNode** ppRemotePlan = NULL;
  if (!planGetRemoteExprInfo(pNode, &pSubQIdx, &pMode, &ppRemotePlan) || NULL == ppRemotePlan) {
    return DEAL_RES_CONTINUE;
  }
  nodesDestroyNode(*ppRemotePlan);
  *ppRemotePlan = NULL;
  if (*pMode != FQ_SUBQ_RENDER_DIRECT_SQL) {
    SLogicNode* pRoot = planGetSubqueryRenderLogic(pCtx->pState->rootUnit.pCtx, *pSubQIdx, nodeType(pNode));
    if (NULL == pRoot) {
      pCtx->code = TSDB_CODE_PLAN_INTERNAL_ERROR;
      return DEAL_RES_END;
    }
    pCtx->code = nodesCloneNode((SNode*)pRoot, ppRemotePlan);
    if (TSDB_CODE_SUCCESS != pCtx->code) {
      return DEAL_RES_END;
    }
    planWalkLogicTreeForRewrite((SLogicNode*)*ppRemotePlan, planAttachRemoteSubqueryWalker, pCtx);
  }
  return TSDB_CODE_SUCCESS == pCtx->code ? DEAL_RES_IGNORE_CHILD : DEAL_RES_END;
}

static int32_t planAddSubqueryDependency(SArray* deps, int32_t index) {
  for (int32_t i = 0; i < taosArrayGetSize(deps); ++i) {
    if (*(int32_t*)taosArrayGet(deps, i) == index) return TSDB_CODE_SUCCESS;
  }
  return taosArrayPush(deps, &index) ? TSDB_CODE_SUCCESS : terrno;
}

typedef struct STaskDependencyContext {
  SSubplan* subplan;
  int32_t   code;
} STaskDependencyContext;

static EDealRes planCollectTaskDependency(SNode* node, void* param) {
  STaskDependencyContext* ctx = param;
  if (ctx->code || !ctx->subplan->subqueryDepsKnown) return DEAL_RES_END;
  int32_t* index = NULL;
  EFqSubqRenderMode* mode = NULL;
  SNode** renderPlan = NULL;
  if (nodeType(node) == QUERY_NODE_CORRELATED_SUBQUERY) {
    // The template may access additional endpoint slots inherited from its caller.
    ctx->subplan->subqueryDepsKnown = false;
    return DEAL_RES_END;
  }
  if (!planGetRemoteExprInfo(node, &index, &mode, &renderPlan)) return DEAL_RES_CONTINUE;
  if (renderPlan && *renderPlan) {
    ctx->subplan->subqueryDepsKnown = false;
    return DEAL_RES_END;
  }
  if (!ctx->subplan->pSubqueryDeps) {
    ctx->subplan->pSubqueryDeps = taosArrayInit(2, sizeof(int32_t));
    if (!ctx->subplan->pSubqueryDeps) {
      ctx->code = terrno;
      return DEAL_RES_END;
    }
  }
  ctx->code = planAddSubqueryDependency(ctx->subplan->pSubqueryDeps, *index);
  return ctx->code ? DEAL_RES_END : DEAL_RES_IGNORE_CHILD;
}

static void planCollectTaskTreeDeps(SLogicNode* node, STaskDependencyContext* ctx) {
  if (!node || ctx->code || !ctx->subplan->subqueryDepsKnown) return;
  switch (nodeType(node)) {
    case QUERY_NODE_LOGIC_PLAN_SCAN:
      if (((SScanLogicNode*)node)->pRemoteLogicPlan) {
        ctx->subplan->subqueryDepsKnown = false;
        return;
      }
      break;
    case QUERY_NODE_LOGIC_PLAN_MERGE:
      nodesWalkExprs(((SMergeLogicNode*)node)->pMergeKeys, planCollectTaskDependency, ctx);
      nodesWalkExprs(((SMergeLogicNode*)node)->pInputs, planCollectTaskDependency, ctx);
      break;
    case QUERY_NODE_LOGIC_PLAN_EXCHANGE:
    case QUERY_NODE_LOGIC_PLAN_PROJECT:
    case QUERY_NODE_LOGIC_PLAN_JOIN:
    case QUERY_NODE_LOGIC_PLAN_AGG:
    case QUERY_NODE_LOGIC_PLAN_SORT:
    case QUERY_NODE_LOGIC_PLAN_PARTITION:
    case QUERY_NODE_LOGIC_PLAN_WINDOW:
    case QUERY_NODE_LOGIC_PLAN_WINDOW_FUNC:
      break;
    default:
      // Unknown operators inherit the job's complete dependency set.
      ctx->subplan->subqueryDepsKnown = false;
      return;
  }
  planWalkLogicExprFields(node, planCollectTaskDependency, ctx);
  SNode* child = NULL;
  FOREACH(child, node->pChildren) {
    planCollectTaskTreeDeps((SLogicNode*)child, ctx);
  }
}

int32_t planCollectTaskSubqueryDeps(SPlanContext* pCxt, SLogicNode* pRoot, SSubplan* pSubplan) {
  SPlanSubqueryState* state = planGetSubqueryStateImpl(pCxt);
  if (!state || !state->concurrentSubqueries || !state->numSubQueries || pCxt->subqueryIndex >= 0) {
    return TSDB_CODE_SUCCESS;
  }
  // Use this fragment after splitting and scale-out; never cross an exchange into another subplan.
  pSubplan->subqueryDepsKnown = true;
  STaskDependencyContext ctx = {.subplan = pSubplan};
  planCollectTaskTreeDeps(pRoot, &ctx);
  if (!pSubplan->subqueryDepsKnown) {
    taosArrayDestroy(pSubplan->pSubqueryDeps);
    pSubplan->pSubqueryDeps = NULL;
  }
  return ctx.code;
}

static EDealRes planRewriteRemoteSubqueryWalker(SNode* pNode, void* pContext) {
  SPlanRemoteRewriteCtx* pCtx = (SPlanRemoteRewriteCtx*)pContext;
  int32_t*               pSubQIdx = NULL;
  EFqSubqRenderMode*     pMode = NULL;
  SNode**                ppRemotePlan = NULL;
  if (!planGetRemoteExprInfo(pNode, &pSubQIdx, &pMode, &ppRemotePlan)) {
    return DEAL_RES_CONTINUE;
  }

  int32_t oldIdx = *pSubQIdx;
  if (oldIdx < 0 || oldIdx >= pCtx->pState->numSubQueries) {
    planError("QID:0x%" PRIx64 ", stage3 remote ref invalid, ownerSubQIdx:%d, remoteNodeType:%d, subQIdx:%d, insideRemotePlan:%d",
              pCtx->queryId, pCtx->currentSubQIdx, (int)nodeType(pNode), oldIdx, (int)pCtx->insideRemotePlan);
    pCtx->code = TSDB_CODE_PLAN_INTERNAL_ERROR;
    return DEAL_RES_END;
  }

  int32_t newIdx = pCtx->pOldToNew[oldIdx];
  if (newIdx >= 0) {
    *pSubQIdx = newIdx;
    if (pCtx->pUnit->pCtx->streamCxt.isCalc && !pCtx->pUnit->isRoot) {
      // All partitions call the nested Runner with the same execId. Even a single-block
      // result can outlast the other partitions' busy retries on that execution slot.
      pCtx->pUnit->streamSubqueryNeedsSerialFetch = true;
    }
    if (pCtx->pState->concurrentSubqueries) {
      if (newIdx >= pCtx->dependencyLimit) {
        planError("QID:0x%" PRIx64 ", invalid subquery dependency %d -> %d",
                  pCtx->queryId, newIdx, pCtx->dependencyLimit);
        pCtx->code = TSDB_CODE_PLAN_INTERNAL_ERROR;
        return DEAL_RES_END;
      }
      pCtx->code = planAddSubqueryDependency(pCtx->pUnit->pDependencies, newIdx);
      if (TSDB_CODE_SUCCESS != pCtx->code) {
        return DEAL_RES_END;
      }
    }
    planDebug("QID:0x%" PRIx64 ", stage3 remote ref remap, ownerSubQIdx:%d, remoteNodeType:%d, oldSubQIdx:%d -> newSubQIdx:%d, insideRemotePlan:%d",
              pCtx->queryId, pCtx->currentSubQIdx, (int)nodeType(pNode), oldIdx, newIdx, (int)pCtx->insideRemotePlan);
  } else if (!pCtx->insideRemotePlan) {
    planError("QID:0x%" PRIx64 ", stage3 remote ref lost kept endpoint, ownerSubQIdx:%d, remoteNodeType:%d, removedSubQIdx:%d outside remote plan",
              pCtx->queryId, pCtx->currentSubQIdx, (int)nodeType(pNode), oldIdx);
    pCtx->code = TSDB_CODE_PLAN_INTERNAL_ERROR;
    return DEAL_RES_END;
  } else {
    planDebug("QID:0x%" PRIx64 ", stage3 remote ref absorbed in remote plan, ownerSubQIdx:%d, remoteNodeType:%d, absorbedSubQIdx:%d kept for trace only",
              pCtx->queryId, pCtx->currentSubQIdx, (int)nodeType(pNode), oldIdx);
  }

  if (NULL != ppRemotePlan && NULL != *ppRemotePlan) {
    bool previous = pCtx->insideRemotePlan;
    pCtx->insideRemotePlan = true;
    planWalkLogicTreeForRewrite((SLogicNode*)*ppRemotePlan, planRewriteRemoteSubqueryWalker, pCtx);
    pCtx->insideRemotePlan = previous;
  }

  return TSDB_CODE_SUCCESS == pCtx->code ? DEAL_RES_IGNORE_CHILD : DEAL_RES_END;
}

static int32_t planRewriteUnitRemoteRefs(SPlanSubqueryState* pState, SPlanQueryUnit* pUnit,
                                       const int32_t* pOldToNew, int32_t retainedNum) {
  SPlanRemoteRewriteCtx ctx = {
      .pState = pState,
      .pOldToNew = pOldToNew,
      .insideRemotePlan = false,
      .code = TSDB_CODE_SUCCESS,
      .queryId = pUnit->pCtx->queryId,
      .currentSubQIdx = pUnit->origSubQIdx,
      .pUnit = pUnit,
      .dependencyLimit = (pUnit->isRoot || pUnit->pCorrelationCall) ? retainedNum : pUnit->finalSubQIdx,
  };
  if (pState->concurrentSubqueries) {
    pUnit->pDependencies = taosArrayInit(4, sizeof(int32_t));
    if (NULL == pUnit->pDependencies) {
      return terrno;
    }
  }
  planWalkLogicTreeForRewrite(pUnit->pLogicSubplan->pNode, planRewriteRemoteSubqueryWalker, &ctx);
  return ctx.code;
}

static int32_t planReorderAllSubqueries(SPlanSubqueryState* pState, int32_t** ppOldToNew, int32_t* pRetainedNum) {
  int32_t* pOldToNew = taosMemoryMalloc((size_t)pState->numSubQueries * sizeof(int32_t));
  if (NULL == pOldToNew && pState->numSubQueries > 0) {
    return terrno;
  }

  for (int32_t i = 0; i < pState->numSubQueries; ++i) {
    pOldToNew[i] = -1;
  }

  int32_t kept = 0;
  for (int32_t i = 0; i < pState->numSubQueries; ++i) {
    SPlanQueryUnit* pUnit = pState->pSubqueryUnits[i];
    if (NULL == pUnit || NULL == pUnit->pLogicSubplan) {
      continue;
    }
    if (NULL != pUnit->pCorrelationCall) {
      pUnit->finalSubQIdx = -1;
      continue;
    }
    if (!pUnit->pLogicSubplan->pushedDown) {
      pOldToNew[i] = kept;
      pUnit->finalSubQIdx = kept++;
      planDebug("QID:0x%" PRIx64 ", stage3 retain subquery, origSubQIdx:%d -> newSubQIdx:%d",
                pState->rootUnit.pCtx->queryId, i, pUnit->finalSubQIdx);
    } else {
      pUnit->finalSubQIdx = -1;
      planDebug("QID:0x%" PRIx64 ", stage3 remove pushedDown subquery, origSubQIdx:%d",
                pState->rootUnit.pCtx->queryId, i);
    }
  }

  for (int32_t i = 0; i < pState->numSubQueries; ++i) {
    pOldToNew[i] = pOldToNew[pState->pCanonicalSubqueries[i]];
  }

  // Clone render trees while every source still uses original indices. Remap
  // each owned copy exactly once, including references used by SQL rendering.
  SPlanRemoteRewriteCtx attach = {.pState = pState};
  planWalkLogicTreeForRewrite(pState->rootUnit.pLogicSubplan->pNode, planAttachRemoteSubqueryWalker, &attach);
  for (int32_t i = 0; i < pState->numSubQueries && TSDB_CODE_SUCCESS == attach.code; ++i) {
    SPlanQueryUnit* pUnit = pState->pSubqueryUnits[i];
    if (NULL != pUnit && !pUnit->pLogicSubplan->pushedDown) {
      planWalkLogicTreeForRewrite(pUnit->pLogicSubplan->pNode, planAttachRemoteSubqueryWalker, &attach);
    }
  }
  int32_t code = attach.code;
  if (TSDB_CODE_SUCCESS == code) {
    code = planRewriteUnitRemoteRefs(pState, &pState->rootUnit, pOldToNew, kept);
  }
  if (TSDB_CODE_SUCCESS == code) {
    for (int32_t i = 0; i < pState->numSubQueries; ++i) {
      SPlanQueryUnit* pUnit = pState->pSubqueryUnits[i];
      if (NULL != pUnit && NULL != pUnit->pLogicSubplan && !pUnit->pLogicSubplan->pushedDown) {
        code = planRewriteUnitRemoteRefs(pState, pUnit, pOldToNew, kept);
        if (TSDB_CODE_SUCCESS != code) {
          break;
        }
      }
    }
  }

  if (TSDB_CODE_SUCCESS != code) {
    taosMemoryFree(pOldToNew);
    return code;
  }

  *ppOldToNew = pOldToNew;
  *pRetainedNum = kept;
  planDebug("QID:0x%" PRIx64 ", stage3 reorder done, retainedSubQueries:%d, removedSubQueries:%d",
            pState->rootUnit.pCtx->queryId, kept, pState->numSubQueries - kept);
  return TSDB_CODE_SUCCESS;
}

typedef enum {
  PARA_RULE_OPERATOR_SCAN = 0,
  PARA_RULE_OPERATOR_INTERVAL,
  PARA_RULE_OPERATOR_WINDOW,
  PARA_RULE_OPERATOR_AGGREGATE,
  PARA_RULE_OPERATOR_SORT,
  PARA_RULE_OPERATOR_DISTINCT,
  PARA_RULE_OPERATOR_JOIN,
  PARA_RULE_OPERATOR_EXCHANGE,
  PARA_RULE_OPERATOR_LOCAL_MERGE,
  PARA_RULE_OPERATOR_PARTITION,
} EParaRuleOperator;

typedef struct {
  bool             enabled;
  bool             force;
  int32_t          maxParaCount;
  EParaExecInput   inputType;
  EParaExecMethod  inputMethod;
  EOutputShardMode outputMode;
  EParaFetchMode   fetchMode;
  bool             allowAdjust;
  bool             forceDownstreamSameNode;
  bool             durationDimension;
  // FILE_SET hint: split by physical file ranges instead of duration windows.
  bool             fileSetDimension;
} SParaStaticControl;

typedef struct {
  EParaRuleOperator operatorType;
  bool              allOperators;
  SArray*           pOrdinals;
  SParaOperatorControl specified;
  SParaStaticControl control;
  // This operator asks to run as its own stage, cut from the input subtree below it.
  bool              split;
} SParaOperatorRule;

typedef struct {
  bool               specified;
  bool               disabled;
  bool               hasPositionRules;
  bool               hasAllRule;
  SParaStaticControl defaultControl;
  SArray*            pRules;
} SParaControlRules;

typedef struct {
  SParaAnalysisContext analysis;
  int32_t              code;
} SParaOrdinalContext;

typedef struct {
  EParaRuleOperator operatorType;
  int32_t           ordinal;
} SParaOrdinalKey;

#define PLAN_PARA_ANALYSIS_MAX_ROUNDS 16

static bool planMapParaInputDimension(EParaInputDimension dimension, EParaExecInput* pType) {
  switch (dimension) {
    case PARA_INPUT_AUTO:
    case PARA_INPUT_TABLE:
      *pType = PARA_EXEC_TABLE;
      return true;
    case PARA_INPUT_GROUP:
      *pType = PARA_EXEC_GROUP;
      return true;
    case PARA_INPUT_TIME:
      *pType = PARA_EXEC_TIME_RANGE;
      return true;
    case PARA_INPUT_KEY_HASH:
    case PARA_INPUT_COLUMN:
      /*
       * KEY_HASH/COLUMN are implemented for aggregates as a table-fed producer whose hash-group
       * output routes rows by the group-key slots. The executor path is the existing
       * OUTPUT_SHARD_HASH_GROUP/pGroupKeySlots mechanism, so the descriptor keeps TABLE as its
       * input range type; the rewrite overrides the consumer side to EXCHANGE/HASH. A direct
       * scan-time column slice is not implemented, so this is the conservative grouping path.
       */
      *pType = PARA_EXEC_TABLE;
      return true;
    case PARA_INPUT_PARTITION_OUTPUT:
      /*
       * The partition operator and a scan-level PARTITION BY already carry group ids in their
       * output blocks. Group ordinal slices are the partition routing unit, so use the existing
       * GROUP input range; the sharder preserves groupId in the output.
       */
      *pType = PARA_EXEC_GROUP;
      return true;
    case PARA_INPUT_FILESET:
    case PARA_INPUT_DURATION:
      /*
       * Both dimensions travel as a time range. DURATION splits at database file-window
       * boundaries; FILE_SET splits at the physical file ranges of one table. The planner
       * records which one was requested through durationDimension / fileSetDimension; preprocess
       * builds the corresponding shards and EXPLAIN reports the same dimension name.
       */
      *pType = PARA_EXEC_TIME_RANGE;
      return true;
    case PARA_INPUT_KEY_RANGE:
      /*
       * Key-range shards are group ranges: when the scan is ordered by the partition/group key
       * (PARTITION BY key), a contiguous group ordinal slice is a contiguous key range. Without
       * that shape the hint is not applicable and the regular planning path remains.
       */
      *pType = PARA_EXEC_GROUP;
      return true;
    case PARA_INPUT_TAG_VALUE:
    case PARA_INPUT_TAG_INDEX:
    case PARA_INPUT_TAG:
      /*
       * A table group is the set of tables sharing one tag value. When the query already works
       * in tag/groups (PARTITION BY tag or GROUP BY tag), group ordinal slices are the tag
       * value shards; the producer keeps the group id in its output block. The bare tag hint
       * uses the same tag-space slice as tag_value/tag_index.
       */
      *pType = PARA_EXEC_GROUP;
      return true;
    case PARA_INPUT_UID:
    case PARA_INPUT_TBNAME:
      /*
       * UID/TBNAME are table-object dimensions: the table list already carries both identifiers,
       * and the existing TABLE range slices that same list. No new executor dimension is needed.
       */
      *pType = PARA_EXEC_TABLE;
      return true;
    case PARA_INPUT_BLOCK_RANGE:
    case PARA_INPUT_STORAGE:
      /*
       * Block/storage shards partition the scan's data source units by a hash of the block
       * identifier, so any operator whose producer is one native scan can consume them. The
       * executor skips units outside each shard's hash interval; ordering-sensitive consumers
       * (sort, ordered window) re-order the merged stream themselves. DATA_SOURCE uses the same
       * block/source-unit axis in the current executor.
       */
      *pType = PARA_EXEC_BLOCK_RANGE;
      return true;
    default:
      return false;
  }
}

static void planDestroyParaOperatorRule(SParaOperatorRule* pRule) {
  if (NULL == pRule) {
    return;
  }
  taosArrayDestroy(pRule->pOrdinals);
  pRule->pOrdinals = NULL;
}

static void planDestroyParaControlRules(SParaControlRules* pRules) {
  if (NULL == pRules) {
    return;
  }
  if (NULL != pRules->pRules) {
    for (int32_t i = 0; i < taosArrayGetSize(pRules->pRules); ++i) {
      planDestroyParaOperatorRule(taosArrayGet(pRules->pRules, i));
    }
    taosArrayDestroy(pRules->pRules);
    pRules->pRules = NULL;
  }
}

static bool planBuildParaOperatorRuleFromHint(const SParaOperatorRuleHint* pHintRule,
                                              const SParaStaticControl* pDefault, SParaOperatorRule* pRule) {
  if (NULL == pHintRule || NULL == pDefault || NULL == pRule ||
      pHintRule->operatorType > PARA_HINT_OPERATOR_PARTITION) {
    return false;
  }

  switch (pHintRule->operatorType) {
    case PARA_HINT_OPERATOR_SCAN:
      pRule->operatorType = PARA_RULE_OPERATOR_SCAN;
      break;
    case PARA_HINT_OPERATOR_INTERVAL:
      pRule->operatorType = PARA_RULE_OPERATOR_INTERVAL;
      break;
    case PARA_HINT_OPERATOR_WINDOW:
      pRule->operatorType = PARA_RULE_OPERATOR_WINDOW;
      break;
    case PARA_HINT_OPERATOR_AGGREGATE:
      pRule->operatorType = PARA_RULE_OPERATOR_AGGREGATE;
      break;
    case PARA_HINT_OPERATOR_SORT:
      pRule->operatorType = PARA_RULE_OPERATOR_SORT;
      break;
    case PARA_HINT_OPERATOR_DISTINCT:
      pRule->operatorType = PARA_RULE_OPERATOR_DISTINCT;
      break;
    case PARA_HINT_OPERATOR_JOIN:
      pRule->operatorType = PARA_RULE_OPERATOR_JOIN;
      break;
    case PARA_HINT_OPERATOR_EXCHANGE:
      pRule->operatorType = PARA_RULE_OPERATOR_EXCHANGE;
      break;
    case PARA_HINT_OPERATOR_LOCAL_MERGE:
      pRule->operatorType = PARA_RULE_OPERATOR_LOCAL_MERGE;
      break;
    case PARA_HINT_OPERATOR_PARTITION:
      pRule->operatorType = PARA_RULE_OPERATOR_PARTITION;
      break;
    default:
      return false;
  }
  pRule->allOperators = pHintRule->allOperators;
  pRule->specified = pHintRule->control;
  pRule->control = *pDefault;
  if (!pRule->allOperators) {
    if (NULL == pHintRule->pOrdinals || taosArrayGetSize(pHintRule->pOrdinals) <= 0) {
      return false;
    }
    pRule->pOrdinals = taosArrayDup(pHintRule->pOrdinals, NULL);
    if (NULL == pRule->pOrdinals) {
      return false;
    }
  }
  if (pRule->specified.hasMaxParaCount) pRule->control.maxParaCount = pRule->specified.maxParaCount;
  if (pRule->specified.hasDimension && !planMapParaInputDimension(pRule->specified.dimension, &pRule->control.inputType)) {
    return false;
  }
  if (pRule->specified.hasDimension && pRule->specified.dimension == PARA_INPUT_FILESET) {
    pRule->control.fileSetDimension = true;
  } else if (pRule->specified.hasDimension && pRule->specified.dimension == PARA_INPUT_DURATION) {
    pRule->control.durationDimension = true;
  }
  if (pRule->specified.hasMethod) pRule->control.inputMethod = pRule->specified.method;
  if (pRule->specified.hasOutputMode) pRule->control.outputMode = pRule->specified.outputMode;
  if (pRule->specified.hasFetchMode) pRule->control.fetchMode = pRule->specified.fetchMode;
  if (pRule->specified.hasAllowAdjust) pRule->control.allowAdjust = pRule->specified.allowAdjust;
  pRule->split = pRule->specified.hasSplit && pRule->specified.split;
  return true;
}

static bool planParseParaControlHint(const SParaControlHint* pHint, SParaControlRules* pRules) {
  if (NULL == pHint || !pHint->specified ||
      (pHint->paramNum != PLAN_PARA_CONTROL_PARAM_NUM_LEGACY && pHint->paramNum != PLAN_PARA_CONTROL_PARAM_NUM)) {
    return false;
  }
  pRules->specified = true;
  pRules->disabled = !pHint->enabled;
  if (pRules->disabled) {
    return true;
  }

  SParaStaticControl* pControl = &pRules->defaultControl;
  pControl->enabled = true;
  if (!planMapParaInputDimension(pHint->dimension, &pControl->inputType)) {
    planDebug("%s ignore unsupported para input dimension:%d", __func__, pHint->dimension);
    return false;
  }
  pControl->maxParaCount = pHint->requestedParaCount;
  pControl->inputMethod = pHint->method;
  pControl->force = pHint->force;
  pControl->outputMode = pHint->outputMode;
  pControl->fetchMode = pHint->fetchMode;
  pControl->allowAdjust = pHint->allowAdjust;
  pControl->forceDownstreamSameNode = pHint->forceDownstreamSameNode;
  if (pHint->dimension == PARA_INPUT_FILESET) {
    pControl->fileSetDimension = true;
  } else if (pHint->dimension == PARA_INPUT_DURATION) {
    pControl->durationDimension = true;
  }

  if (NULL == pHint->pOperatorRules || taosArrayGetSize(pHint->pOperatorRules) == 0) {
    return true;
  }
  pRules->pRules = taosArrayInit(taosArrayGetSize(pHint->pOperatorRules), sizeof(SParaOperatorRule));
  if (NULL == pRules->pRules) {
    planError("%s failed to allocate operator rules, code:%s", __func__, tstrerror(terrno));
    return false;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pHint->pOperatorRules); ++i) {
    const SParaOperatorRuleHint* hintRule = taosArrayGet(pHint->pOperatorRules, i);
    SParaOperatorRule rule = {0};
    if (!planBuildParaOperatorRuleFromHint(hintRule, pControl, &rule)) {
      planDestroyParaOperatorRule(&rule);
      continue;
    }
    if (rule.allOperators) {
      pRules->hasAllRule = true;
    }
    if (NULL == taosArrayPush(pRules->pRules, &rule)) {
      planError("%s failed to append operator rule, code:%s", __func__, tstrerror(terrno));
      planDestroyParaOperatorRule(&rule);
      return false;
    }
  }
  pRules->hasPositionRules = taosArrayGetSize(pRules->pRules) > 0;
  return true;
}

static const SParaControlHint* planFindParaControlHintInNode(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return NULL;
  }
  SNode* pChildHint = NULL;
  FOREACH(pChildHint, pNode->pHint) {
    SHintNode* pHint = (SHintNode*)pChildHint;
    if (HINT_PARA_CONTROL == pHint->option) {
      return (const SParaControlHint*)pHint->value;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    const SParaControlHint* pHint = planFindParaControlHintInNode((const SLogicNode*)pChild);
    if (NULL != pHint) {
      return pHint;
    }
  }
  return NULL;
}

/*
 * The hint travels with the SELECT's top logic node, but optimizer rewrites can move it down
 * (e.g. a project hands its hint to the child it removes itself for). Searching the whole root
 * unit tree keeps a PARA_CONTROL hint effective regardless of where that rewrite left it.
 */
SNode* planGetTopLevelAstRoot(const SPlanContext* pCxt) {
  SPlanSubqueryState* pState = planGetSubqueryStateImpl(pCxt);
  if (NULL != pState && NULL != pState->pTopAstRoot) {
    return pState->pTopAstRoot;
  }
  return NULL == pCxt ? NULL : pCxt->pAstRoot;
}

static const SParaControlHint* planFindParaControlHintInAst(SNode* pRoot) {
  if (NULL == pRoot) {
    return NULL;
  }
  if (QUERY_NODE_EXPLAIN_STMT == nodeType(pRoot)) {
    pRoot = ((SExplainStmt*)pRoot)->pQuery;
  }
  if (QUERY_NODE_SELECT_STMT != nodeType(pRoot)) {
    return NULL;
  }
  SNode* pHintNode = NULL;
  FOREACH(pHintNode, ((SSelectStmt*)pRoot)->pHint) {
    SHintNode* pHint = (SHintNode*)pHintNode;
    if (HINT_PARA_CONTROL == pHint->option) {
      return (const SParaControlHint*)pHint->value;
    }
  }
  return NULL;
}

const SParaControlHint* planGetTopLevelParaControlHint(const SPlanContext* pCxt) {
  SPlanSubqueryState* pState = planGetSubqueryStateImpl(pCxt);
  if (NULL == pState) {
    return planFindParaControlHintInAst(NULL == pCxt ? NULL : pCxt->pAstRoot);
  }
  if (NULL != pState->rootUnit.pLogicSubplan) {
    const SParaControlHint* pHint = planFindParaControlHintInNode(pState->rootUnit.pLogicSubplan->pNode);
    if (NULL != pHint) {
      return pHint;
    }
  }
  const SParaControlHint* pHint = planFindParaControlHintInAst(pState->pTopAstRoot);
  if (NULL != pHint) {
    return pHint;
  }
  return planFindParaControlHintInAst(pState->rootUnit.pAstRoot);
}

static const SParaControlHint* planGetParaControlHint(const SPlanSubqueryState* pState) {
  if (NULL == pState) {
    return NULL;
  }
  if (NULL != pState->rootUnit.pLogicSubplan) {
    const SParaControlHint* pHint = planFindParaControlHintInNode(pState->rootUnit.pLogicSubplan->pNode);
    if (NULL != pHint) {
      return pHint;
    }
  }
  return planFindParaControlHintInAst(pState->pTopAstRoot);
}

static bool planIsExplainQuery(const SPlanContext* pCxt) {
  return NULL != pCxt && NULL != pCxt->pAstRoot && QUERY_NODE_EXPLAIN_STMT == nodeType(pCxt->pAstRoot);
}

/*
 * Whether an EXPLAIN should number the operators it prints. Numbering is opt-in per client through
 * queryExplainOrdinal: the numbers are the targets users write into PARA_CONTROL position rules,
 * so an EXPLAIN that shows them is how a user discovers what to write. It does not enable parallel
 * execution by itself.
 */
static bool planExplainNeedsOrdinals(const SPlanContext* pCxt) {
  return tsQueryExplainOrdinal && planIsExplainQuery(pCxt);
}

static bool planNeedParaExecutionAnalysis(const SPlanSubqueryState* pState) {
  if (NULL == pState || NULL == pState->rootUnit.pCtx) {
    return false;
  }
  if (planExplainNeedsOrdinals(pState->rootUnit.pCtx)) {
    return true;
  }
  const SParaControlHint* pHint = planGetParaControlHint(pState);
  if (!planParaControlHintSpecified(pHint)) {
    return 0 != tsQueryParaAutoEnable;
  }

  return planParaControlHintEffective(pHint);
}

static void planAssignParaOrdinalsImpl(SLogicNode* pNode, SParaOrdinalContext* pCtx) {
  if (NULL == pNode || TSDB_CODE_SUCCESS != pCtx->code) {
    return;
  }
  if (NULL != pCtx->analysis.pNumberedNodes &&
      NULL != taosHashGet(pCtx->analysis.pNumberedNodes, &pNode, sizeof(pNode))) {
    return;
  }
  if (!pNode->paraPlan.operatorIdentity.assigned) {
    int32_t type = (int32_t)nodeType((SNode*)pNode);
    int32_t* pNext = taosHashGet(pCtx->analysis.pNextOrdinalByType, &type, sizeof(type));
    int32_t next = (NULL == pNext) ? 1 : *pNext + 1;
    pCtx->code = taosHashPut(pCtx->analysis.pNextOrdinalByType, &type, sizeof(type), &next, sizeof(next));
    if (TSDB_CODE_SUCCESS != pCtx->code) {
      planError("%s failed to assign ordinal, nodeType:%d, code:%s", __func__, type, tstrerror(pCtx->code));
      return;
    }
    pNode->paraPlan.operatorIdentity.ordinal = next;
    pNode->paraPlan.operatorIdentity.assigned = true;
  }
  if (NULL != pCtx->analysis.pNumberedNodes) {
    int8_t numbered = 1;
    pCtx->code = taosHashPut(pCtx->analysis.pNumberedNodes, &pNode, sizeof(pNode), &numbered, sizeof(numbered));
    if (TSDB_CODE_SUCCESS != pCtx->code) {
      planError("%s failed to record numbered node:%p, code:%s", __func__, pNode, tstrerror(pCtx->code));
      return;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    planAssignParaOrdinalsImpl((SLogicNode*)pChild, pCtx);
    if (TSDB_CODE_SUCCESS != pCtx->code) {
      return;
    }
  }
}

static void planAssignParaOrdinalsForSubplan(SLogicSubplan* pSubplan, SParaOrdinalContext* pCtx) {
  if (NULL == pSubplan || TSDB_CODE_SUCCESS != pCtx->code) {
    return;
  }
  planAssignParaOrdinalsImpl(pSubplan->pNode, pCtx);
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    planAssignParaOrdinalsForSubplan((SLogicSubplan*)pChild, pCtx);
    if (TSDB_CODE_SUCCESS != pCtx->code) {
      return;
    }
  }
}

static bool planNodeMatchesParaRuleOperator(const SLogicNode* pNode, EParaRuleOperator operatorType) {
  if (NULL == pNode) {
    return false;
  }
  switch (operatorType) {
    case PARA_RULE_OPERATOR_SCAN:
      if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((SNode*)pNode)) {
        return true;
      }
      /* A virtual stable is a scan shard source: its DQC keeps the children
       * hashing to each task.  A single unrewritten virtual table is not. */
      return QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == nodeType((SNode*)pNode) &&
             TSDB_SUPER_TABLE == ((const SVirtualScanLogicNode*)pNode)->tableType;
    case PARA_RULE_OPERATOR_INTERVAL:
      return QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType((SNode*)pNode) &&
             WINDOW_TYPE_INTERVAL == ((const SWindowLogicNode*)pNode)->winType;
    case PARA_RULE_OPERATOR_WINDOW:
      return QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType((SNode*)pNode);
    case PARA_RULE_OPERATOR_AGGREGATE:
      return QUERY_NODE_LOGIC_PLAN_AGG == nodeType((SNode*)pNode);
    case PARA_RULE_OPERATOR_SORT:
      return QUERY_NODE_LOGIC_PLAN_SORT == nodeType((SNode*)pNode);
    case PARA_RULE_OPERATOR_DISTINCT:
      return false;
    case PARA_RULE_OPERATOR_JOIN:
      return QUERY_NODE_LOGIC_PLAN_JOIN == nodeType((SNode*)pNode);
    case PARA_RULE_OPERATOR_EXCHANGE:
      return QUERY_NODE_LOGIC_PLAN_EXCHANGE == nodeType((SNode*)pNode);
    case PARA_RULE_OPERATOR_LOCAL_MERGE:
      return QUERY_NODE_LOGIC_PLAN_MERGE == nodeType((SNode*)pNode);
    case PARA_RULE_OPERATOR_PARTITION:
      return QUERY_NODE_LOGIC_PLAN_PARTITION == nodeType((SNode*)pNode);
    default:
      return false;
  }
}

static bool planParaRuleContainsOrdinal(const SParaOperatorRule* pRule, int32_t ordinal) {
  if (NULL == pRule || pRule->allOperators || NULL == pRule->pOrdinals) {
    return pRule != NULL && pRule->allOperators;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pRule->pOrdinals); ++i) {
    if (*(int32_t*)taosArrayGet(pRule->pOrdinals, i) == ordinal) {
      return true;
    }
  }
  return false;
}

static bool planNodeMatchesParaRule(const SLogicNode* pNode, const SParaOperatorRule* pRule) {
  return NULL != pNode && pNode->paraPlan.operatorIdentity.assigned && planNodeMatchesParaRuleOperator(pNode, pRule->operatorType) &&
         planParaRuleContainsOrdinal(pRule, pNode->paraPlan.operatorIdentity.ordinal);
}

static bool planIsOptionSpace(char c) { return c == ' ' || c == '\t' || c == '\r' || c == '\n'; }

static bool planParseHintInt64(const char* p, int32_t len, int64_t* pValue) {
  if (NULL == p || NULL == pValue || len <= 0) {
    return false;
  }
  int32_t i = 0;
  bool    neg = false;
  if (p[0] == '-' || p[0] == '+') {
    neg = p[0] == '-';
    i = 1;
  }
  if (i >= len) {
    return false;
  }
  int64_t v = 0;
  for (; i < len; ++i) {
    if (p[i] < '0' || p[i] > '9') {
      return false;
    }
    int32_t d = p[i] - '0';
    if (v > (INT64_MAX - d) / 10) {
      return false;
    }
    v = v * 10 + d;
  }
  *pValue = neg ? -v : v;
  return true;
}

/* The tag-value bucket count is fixed at plan time: the tag scan filter only honours
 * plan-attached conditions, and both sides must hash into the same bucket space. A manual rule
 * overrides the default through its generic option text ("buckets=N"); the value must stay at
 * or below the vnode query-thread admission cap (workers / 2). */
#define PLAN_STB_JOIN_BUCKETS_DEFAULT 8
#define PLAN_STB_JOIN_BUCKETS_MAX     44

static void planResetRangeHintInfo(SParaOperatorPlanInfo* pInfo) {
  if (NULL == pInfo) {
    return;
  }
  pInfo->rangeHintValid = false;
  pInfo->rangeHintLo = 0;
  pInfo->rangeHintHi = 0;
  pInfo->rangeHintBoundsValid = false;
  pInfo->rangeHintBoundCount = 0;
  pInfo->stbJoinBuckets = 0;
}

/*
 * Parse the generic operator option string ("key=value;key=value"). Keys the planner does not
 * know are ignored, so one-off options can be carried without touching the rule grammar.
 * Recognized: lo/hi (value-range domain override), bounds (explicit interior boundary list).
 */
static void planParseRangeHintOptionText(const char* pText, SParaOperatorPlanInfo* pInfo) {
  planResetRangeHintInfo(pInfo);
  if (NULL == pText) {
    return;
  }
  bool    gotLo = false;
  bool    gotHi = false;
  int64_t lo = 0;
  int64_t hi = 0;
  const char* p = pText;
  while (*p != '\0') {
    const char* pSemi = strchr(p, ';');
    int32_t     len = pSemi != NULL ? (int32_t)(pSemi - p) : (int32_t)strlen(p);
    while (len > 0 && planIsOptionSpace(p[0])) {
      ++p;
      --len;
    }
    while (len > 0 && planIsOptionSpace(p[len - 1])) {
      --len;
    }
    const char* pEq = NULL;
    for (int32_t i = 0; i < len; ++i) {
      if (p[i] == '=') {
        pEq = p + i;
        break;
      }
    }
    if (pEq != NULL) {
      int32_t keyLen = (int32_t)(pEq - p);
      while (keyLen > 0 && planIsOptionSpace(p[keyLen - 1])) {
        --keyLen;
      }
      const char* pVal = pEq + 1;
      int32_t     valLen = len - keyLen - 1;
      while (valLen > 0 && planIsOptionSpace(pVal[0])) {
        ++pVal;
        --valLen;
      }
      while (valLen > 0 && planIsOptionSpace(pVal[valLen - 1])) {
        --valLen;
      }
      char key[16] = {0};
      if (keyLen > 0 && keyLen < (int32_t)sizeof(key)) {
        memcpy(key, p, (size_t)keyLen);
      }
      if (0 == taosStrcasecmp(key, "lo")) {
        gotLo = planParseHintInt64(pVal, valLen, &lo);
      } else if (0 == taosStrcasecmp(key, "hi")) {
        gotHi = planParseHintInt64(pVal, valLen, &hi);
      } else if (0 == taosStrcasecmp(key, "buckets")) {
        int64_t v = 0;
        if (planParseHintInt64(pVal, valLen, &v) && v >= 2 && v <= PLAN_STB_JOIN_BUCKETS_MAX) {
          pInfo->stbJoinBuckets = (int32_t)v;
        } else {
          planDebug("%s ignore invalid buckets option", __func__);
        }
      } else if (0 == taosStrcasecmp(key, "bounds")) {
        int32_t     count = 0;
        int64_t     prev = 0;
        bool        ok = true;
        const char* pCur = pVal;
        const char* pLim = pVal + valLen;
        while (pCur < pLim && ok) {
          const char* pComma = pCur;
          while (pComma < pLim && *pComma != ',') {
            ++pComma;
          }
          int32_t itemLen = (int32_t)(pComma - pCur);
          while (itemLen > 0 && planIsOptionSpace(pCur[0])) {
            ++pCur;
            --itemLen;
          }
          while (itemLen > 0 && planIsOptionSpace(pCur[itemLen - 1])) {
            --itemLen;
          }
          int64_t v = 0;
          if (!planParseHintInt64(pCur, itemLen, &v) || (count > 0 && v <= prev) ||
              count >= PARA_RANGE_HINT_MAX_BOUNDS) {
            ok = false;
            break;
          }
          pInfo->rangeHintBounds[count++] = v;
          prev = v;
          pCur = pComma + 1;
        }
        if (ok && count > 0) {
          pInfo->rangeHintBoundsValid = true;
          pInfo->rangeHintBoundCount = count;
        } else {
          planDebug("%s ignore invalid bounds option", __func__);
          pInfo->rangeHintBoundsValid = false;
          pInfo->rangeHintBoundCount = 0;
        }
      } else {
        planDebug("%s ignore unknown operator option key:%s", __func__, key);
      }
    }
    if (pSemi == NULL) {
      break;
    }
    p = pSemi + 1;
  }
  if (gotLo && gotHi && lo <= hi) {
    pInfo->rangeHintValid = true;
    pInfo->rangeHintLo = lo;
    pInfo->rangeHintHi = hi;
  }
}

static void planClearParaControl(SLogicNode* pNode) {
  pNode->paraPlan.para.enabled = false;
  pNode->paraPlan.para.force = false;
  pNode->paraPlan.para.inputType = PARA_EXEC_NONE;
  pNode->paraPlan.para.inputMethod = PARA_METHOD_RANGE;
  pNode->paraPlan.para.maxParaCount = 0;
  pNode->paraPlan.para.allowAdjust = false;
  pNode->paraPlan.para.forceDownstreamSameNode = false;
  pNode->paraPlan.para.serverSelectDimension = false;
  pNode->paraPlan.para.serverSelectOutputMode = false;
  pNode->paraPlan.para.outputMode = OUTPUT_SHARD_NONE;
  pNode->paraPlan.para.outputDimValid = false;
  memset(&pNode->paraPlan.para.outputDim, 0, sizeof(pNode->paraPlan.para.outputDim));
  pNode->paraPlan.para.parentParaSuggestValid = false;
  memset(&pNode->paraPlan.para.parentParaSuggest, 0, sizeof(pNode->paraPlan.para.parentParaSuggest));
  pNode->paraPlan.para.isRoot = false;
  pNode->paraPlan.para.selfOutputValid = false;
  pNode->paraPlan.para.selfOutputMode = OUTPUT_SHARD_NONE;
  pNode->paraPlan.para.selfOutputShardCount = 0;
  pNode->paraPlan.para.durationDimension = false;
  pNode->paraPlan.para.fileSetDimension = false;
  pNode->paraPlan.para.fileDurationMs = 0;
  pNode->paraPlan.para.fetchMode = PARA_FETCH_SINGLE;
  pNode->paraPlan.producerInputType = PARA_EXEC_NONE;
  pNode->paraPlan.producerDurationDimension = false;
  pNode->paraPlan.producerFileSetDimension = false;
  pNode->paraPlan.splitFromInput = false;
  pNode->paraPlan.shuffleFirst = false;
  pNode->paraPlan.rangeShuffleFirst = false;
  pNode->paraPlan.ruleSpecifiedAggregate = false;
  planResetRangeHintInfo(&pNode->paraPlan);
}

/*
 * TEMPORARY IMPLEMENTATION GUARD, not a design rule.
 *
 * TABLE parallelism is only the way a scan's own output is partitioned; what runs above the scan
 * is supposed to consume those shards through an exchange and re-shard or merge as it needs, so
 * "the operators above must stay table-local" is not a requirement of the design. The guard exists
 * because the executor still runs the *whole subplan* once per table slice and concatenates the
 * outputs: under that shortcut a global aggregate or window emits one partial result per slice,
 * and limits, sorts and joins see only their own slice.
 *
 * Once the scan-shard boundary exists (producer publishes shards, downstream consumes them and
 * re-shards or merges), delete this guard together with planParaOutputStaysTableLocal().
 */
static bool planParaOperatorKeepsTablesApart(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (NULL != pNode->pLimit || NULL != pNode->pSlimit) {
    return false;
  }
  switch (nodeType((SNode*)pNode)) {
    case QUERY_NODE_LOGIC_PLAN_SCAN:
    case QUERY_NODE_LOGIC_PLAN_PROJECT:
      return true;
    case QUERY_NODE_LOGIC_PLAN_AGG:
      return isPartTableAgg((SAggLogicNode*)pNode);
    case QUERY_NODE_LOGIC_PLAN_WINDOW:
      return isPartTableWinodw((SWindowLogicNode*)pNode);
    case QUERY_NODE_LOGIC_PLAN_PARTITION:
      return keysHasTbname(((const SPartitionLogicNode*)pNode)->pPartitionKeys);
    default:
      return false;
  }
}

// Walks from the parallel scan up to the root of its subplan, where a NULL parent ends the walk:
// operators in an enclosing subplan are fed through an exchange and merge their inputs themselves.
static bool planParaOutputStaysTableLocal(const SLogicNode* pScan) {
  for (const SLogicNode* pNode = pScan; NULL != pNode; pNode = pNode->pParent) {
    if (!planParaOperatorKeepsTablesApart(pNode)) {
      return false;
    }
  }
  return true;
}

static bool planParaSubtreeHasLimit(const SLogicNode* pNode);
static bool planParaSubtreeHasSetOp(const SLogicNode* pNode);
static bool planParaProducerNeedsSplit(const SLogicNode* pCut, const SLogicNode* pNode);
static bool planParaNodeIsNativeScanProducer(const SLogicNode* pNode);
static bool planParaScanSupportsExchangeCut(const SLogicNode* pNode);
static bool planScanConsumerIsShardSafe(const SLogicNode* pScan);
static bool planParaSubtreeHasEnabledStage(const SLogicNode* pNode);
static bool planParaSubtreeHasEnabledAgg(const SLogicNode* pNode);
static bool planParaNodeIsJoinConsumer(const SLogicNode* pNode);
static void planParaAdoptOwnerVgroups(SLogicSubplan* pOwner, SLogicSubplan* pProducer);
static SLogicNode* planStbJoinFindCuttableDqc(SLogicNode* pNode);
static void planStbJoinBuildConsumerDesc(int32_t shardCnt, SParaExecDesc* pDesc);
/*
 * A join over a derived table keeps the ON column references bound to the subquery projection,
 * whose column id is 0 after flattening. The tag scan's targets carry the base table's column
 * with its real id; match by the names the tag-scan rewrite uses (alias name and table alias).
 */
static const SColumnNode* planStbJoinResolveTagCol(const SScanLogicNode* pScan, const SNode* pKey) {
  if (NULL == pScan || NULL == pKey || QUERY_NODE_COLUMN != nodeType(pKey)) {
    return NULL;
  }
  const SColumnNode* pKeyCol = (const SColumnNode*)pKey;
  if (0 != pKeyCol->colId) {
    return pKeyCol;
  }
  SNode* pTarget = NULL;
  FOREACH(pTarget, pScan->node.pTargets) {
    if (QUERY_NODE_COLUMN != nodeType(pTarget)) {
      continue;
    }
    const SColumnNode* pCol = (const SColumnNode*)pTarget;
    if (0 != taosStrcasecmp(pCol->node.aliasName, pKeyCol->colName) ||
        0 != taosStrcasecmp(pCol->tableAlias, pKeyCol->tableAlias)) {
      continue;
    }
    if (0 != pCol->colId) {
      return pCol;
    }
  }
  return NULL;
}

static int32_t planStbJoinBuildTagProducers(SPlanContext* pCxt, SLogicSubplan* pOwner, SLogicNode* pDqc,
                                            int32_t branchParas, int32_t* pNextGroupId, bool* pLocalBlock);

/*
 * A finite top-N limit is distributable over a sort: every producer sorts its own shard and
 * applies the same top-N bound (limit + offset); the final sort merges the per-shard top-N rows
 * and applies the authoritative limit/offset once.  The planner optimizer has usually already
 * pushed the adjusted top-N bound (limit+offset, offset 0) onto the Sort node while the
 * Projection above keeps the original limit/offset, so the partial sort can inherit the clone
 * directly.  A bare OFFSET or an unlimited pLimit is not a finite top-N bound and keeps the sort
 * serial.
 */
static bool planSortLimitValuesOk(const SNode* pLimit) {
  if (NULL == pLimit) {
    return true;
  }
  if (!limitHasFiniteRows(pLimit)) {
    return false;
  }
  const SLimitNode* pL = (const SLimitNode*)pLimit;
  int64_t rows = pL->limit->datum.i;
  int64_t offset = NULL == pL->offset ? 0 : pL->offset->datum.i;
  return rows >= 0 && offset >= 0 && rows <= INT64_MAX - offset;
}

static bool planSortHasLimit(const SLogicNode* pSortNode) {
  if (NULL != pSortNode->pLimit || NULL != pSortNode->pSlimit) {
    return true;
  }
  for (const SLogicNode* pAncestor = pSortNode->pParent; NULL != pAncestor; pAncestor = pAncestor->pParent) {
    if (NULL != pAncestor->pLimit || NULL != pAncestor->pSlimit) {
      return true;
    }
  }
  return false;
}

static bool planCanSplitSort(const SLogicNode* pNode) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_SORT != nodeType((const SNode*)pNode)) {
    return false;
  }
  const SSortLogicNode* pSort = (const SSortLogicNode*)pNode;
  if (pSort->groupSort || pSort->calcGroupId) {
    planDebug("%s group sort stays serial, node:%p", __func__, pNode);
    return false;
  }
  if (1 != LIST_LENGTH(pNode->pChildren)) {
    planDebug("%s sort must have exactly one input, node:%p children:%d", __func__, pNode,
              (int)LIST_LENGTH(pNode->pChildren));
    return false;
  }
  if (NULL != pNode->pSlimit || !planSortLimitValuesOk(pNode->pLimit)) {
    planDebug("%s sort stays serial: invalid or unbounded limit/offset on sort, node:%p", __func__, pNode);
    return false;
  }
  for (const SLogicNode* pAncestor = pNode->pParent; NULL != pAncestor; pAncestor = pAncestor->pParent) {
    if (NULL != pAncestor->pSlimit) {
      planDebug("%s sort stays serial: an ancestor carries a group limit, node:%p", __func__, pNode);
      return false;
    }
    if (NULL != pAncestor->pLimit) {
      if (QUERY_NODE_LOGIC_PLAN_PROJECT != nodeType((const SNode*)pAncestor) ||
          !planSortLimitValuesOk(pAncestor->pLimit)) {
        planDebug("%s sort stays serial: an ancestor limit cannot be applied once after the sort, node:%p",
                  __func__, pNode);
        return false;
      }
    }
  }
  if (planParaSubtreeHasLimit((const SLogicNode*)nodesListGetNode(pNode->pChildren, 0))) {
    planDebug("%s sort stays serial: limit inside the input subtree, node:%p", __func__, pNode);
    return false;
  }
  if (planParaSubtreeHasSetOp((const SLogicNode*)nodesListGetNode(pNode->pChildren, 0))) {
    planDebug("%s sort stays serial: set operation in the input subtree, node:%p", __func__, pNode);
    return false;
  }
  return true;
}

static void planFindSingleScanBelow(const SLogicNode* pNode, SLogicNode** ppScan, int32_t* pCount,
                                    bool* pSortSeen);

/*
 * A join whose equality predicate includes both sides' primary timestamps can be partitioned by
 * time: a matching pair always carries the same ts, so both rows lie in the same time window and
 * each window can run the join on its own, whatever the join algorithm or join type is.
 *
 * The contract needs one shard set shared by both inputs. Each side must be a single native scan
 * of the same table (or the same super table) with the same scan range, so the server derives the
 * same time shards for both producers. A merge join additionally needs each shard's stream to be
 * ordered; a super-table scan spans vgroups and no single ordered stream per shard exists, so a
 * super-table merge join keeps the serial stable-split plan (per-vgroup table-merge scans plus a
 * Merge operator). Hash joins do not care about order and stay time-partitionable.
 */
typedef struct SJoinTimePartitionInfo {
  bool                  eligible;
  const SScanLogicNode* pLeftScan;
  const SScanLogicNode* pRightScan;
} SJoinTimePartitionInfo;

/*
 * True when the join's primary-timestamp equality compares the two inputs' plain primary
 * timestamp columns (no time-truncate function). Together with "both inputs are the same
 * sub-table" this proves that equal ts identifies the same physical row.
 */
/*
 * Every hash key must be a.x = b.x for the same column x. Equal ts proves the two inputs are the
 * same physical row, and only then does every other key hold automatically; an asymmetric key
 * such as a.c1 + 1 = b.c1 would stay false for that same row, so the reduction would be wrong.
 */
static bool planJoinEqKeyIsSameColumnPair(const SNode* pCond) {
  if (NULL == pCond) {
    return true;
  }
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(pCond)) {
    const SLogicConditionNode* pLogic = (const SLogicConditionNode*)pCond;
    if (LOGIC_COND_TYPE_AND != pLogic->condType) {
      return false;
    }
    const SNode* pChild = NULL;
    FOREACH(pChild, pLogic->pParameterList) {
      if (!planJoinEqKeyIsSameColumnPair(pChild)) {
        return false;
      }
    }
    return true;
  }
  if (QUERY_NODE_OPERATOR != nodeType(pCond)) {
    return false;
  }
  const SOperatorNode* pOp = (const SOperatorNode*)pCond;
  if (OP_TYPE_EQUAL != pOp->opType || NULL == pOp->pLeft || NULL == pOp->pRight ||
      QUERY_NODE_COLUMN != nodeType(pOp->pLeft) || QUERY_NODE_COLUMN != nodeType(pOp->pRight)) {
    return false;
  }
  const SColumnNode* pLeft = (const SColumnNode*)pOp->pLeft;
  const SColumnNode* pRight = (const SColumnNode*)pOp->pRight;
  return pLeft->colId == pRight->colId && pLeft->colType == pRight->colType;
}

static bool planJoinPrimKeyIsPlainPrimaryTs(const SNode* pCond) {
  if (NULL == pCond || QUERY_NODE_OPERATOR != nodeType(pCond)) {
    return false;
  }
  const SOperatorNode* pOp = (const SOperatorNode*)pCond;
  if (OP_TYPE_EQUAL != pOp->opType || NULL == pOp->pLeft || NULL == pOp->pRight) {
    return false;
  }
  if (QUERY_NODE_COLUMN != nodeType(pOp->pLeft) || QUERY_NODE_COLUMN != nodeType(pOp->pRight)) {
    return false;
  }
  const SColumnNode* pLeft = (const SColumnNode*)pOp->pLeft;
  const SColumnNode* pRight = (const SColumnNode*)pOp->pRight;
  return PRIMARYKEY_TIMESTAMP_COL_ID == pLeft->colId && PRIMARYKEY_TIMESTAMP_COL_ID == pRight->colId;
}

/*
 * The ASOF temporal key is the primary-timestamp inequality between the two inputs. Unlike the
 * equality shapes above it does not identify the same row, so only the carry-row plan below uses
 * it.
 */
static bool planJoinAsOfKeyIsPlainPrimaryTs(const SNode* pCond) {
  if (NULL == pCond || QUERY_NODE_OPERATOR != nodeType(pCond)) {
    return false;
  }
  const SOperatorNode* pOp = (const SOperatorNode*)pCond;
  if (OP_TYPE_GREATER_EQUAL != pOp->opType && OP_TYPE_GREATER_THAN != pOp->opType &&
      OP_TYPE_LOWER_EQUAL != pOp->opType && OP_TYPE_LOWER_THAN != pOp->opType) {
    return false;
  }
  if (NULL == pOp->pLeft || NULL == pOp->pRight || QUERY_NODE_COLUMN != nodeType(pOp->pLeft) ||
      QUERY_NODE_COLUMN != nodeType(pOp->pRight)) {
    return false;
  }
  const SColumnNode* pLeft = (const SColumnNode*)pOp->pLeft;
  const SColumnNode* pRight = (const SColumnNode*)pOp->pRight;
  return PRIMARYKEY_TIMESTAMP_COL_ID == pLeft->colId && PRIMARYKEY_TIMESTAMP_COL_ID == pRight->colId;
}

static bool planJoinCondExprInAliasSet(SNode* pExpr, SSHashObj* pAliases) {
  if (NULL == pExpr || QUERY_NODE_COLUMN != nodeType(pExpr) || NULL == pAliases) {
    return false;
  }
  const char* pAlias = ((const SColumnNode*)pExpr)->tableAlias;
  return pAlias[0] != '\0' && NULL != tSimpleHashGet(pAliases, (void*)pAlias, strlen(pAlias));
}

/*
 * True when the matched (right) row of an INNER ASOF is at or before the probe row. The null-
 * rejecting rewrite keeps the LEFT form's roles: probe = left input, matched = right input. A
 * forward ASOF would match after the probe and need the row after the window, not before it.
 */
static bool planJoinAsOfKeyIsBackward(const SJoinLogicNode* pJoin) {
  if (NULL == pJoin || NULL == pJoin->pPrimKeyEqCond ||
      QUERY_NODE_OPERATOR != nodeType(pJoin->pPrimKeyEqCond) || 2 != LIST_LENGTH(pJoin->node.pChildren)) {
    return false;
  }
  const SOperatorNode* pOp = (const SOperatorNode*)pJoin->pPrimKeyEqCond;
  SSHashObj*           pLeftAliases = NULL;
  SSHashObj*           pRightAliases = NULL;
  if (TSDB_CODE_SUCCESS !=
      collectTableAliasFromNodes(nodesListGetNode(pJoin->node.pChildren, 0), &pLeftAliases)) {
    return false;
  }
  if (TSDB_CODE_SUCCESS !=
      collectTableAliasFromNodes(nodesListGetNode(pJoin->node.pChildren, 1), &pRightAliases)) {
    tSimpleHashCleanup(pLeftAliases);
    return false;
  }
  bool leftOnLeft = planJoinCondExprInAliasSet(pOp->pLeft, pLeftAliases);
  bool leftOnRight = planJoinCondExprInAliasSet(pOp->pLeft, pRightAliases);
  bool rightOnLeft = planJoinCondExprInAliasSet(pOp->pRight, pLeftAliases);
  bool rightOnRight = planJoinCondExprInAliasSet(pOp->pRight, pRightAliases);
  tSimpleHashCleanup(pLeftAliases);
  tSimpleHashCleanup(pRightAliases);
  if (leftOnLeft && rightOnRight) {
    /* a.ts >= b.ts: the matched b row is at or before the probe a row. */
    return OP_TYPE_GREATER_EQUAL == pOp->opType || OP_TYPE_GREATER_THAN == pOp->opType;
  }
  if (leftOnRight && rightOnLeft) {
    /* b.ts <= a.ts: the same direction, written with the matched side first. */
    return OP_TYPE_LOWER_EQUAL == pOp->opType || OP_TYPE_LOWER_THAN == pOp->opType;
  }
  return false;
}

static const SScanLogicNode* planJoinSingleNativeScan(const SLogicNode* pInput) {
  SLogicNode* pScan = NULL;
  int32_t     count = 0;
  bool        sortSeen = false;
  planFindSingleScanBelow(pInput, &pScan, &count, &sortSeen);
  if (1 != count || NULL == pScan || QUERY_NODE_LOGIC_PLAN_SCAN != nodeType((SNode*)pScan)) {
    return NULL;
  }
  const SScanLogicNode* pS = (const SScanLogicNode*)pScan;
  if (pS->virtualStableScan || SCAN_TYPE_EXTERNAL == pS->scanType) {
    return NULL;
  }
  return pS;
}

/*
 * True when every vgroup of this scan lives on the same endpoint. The local block handoff keeps
 * a block as a pointer, which is only valid when the producer and the consumer run in the same
 * process; the planner reads that from the vgroup placement, not from a runtime guess.
 */
static bool planScanVgroupsOnOneEndpoint(const SScanLogicNode* pScan, char* pAddr, int32_t* pPort,
                                         bool* pHave) {
  if (NULL == pScan || NULL == pScan->pVgroupList || pScan->virtualStableScan ||
      SCAN_TYPE_EXTERNAL == pScan->scanType || pScan->pVgroupList->numOfVgroups <= 0) {
    return false;
  }
  for (int32_t i = 0; i < pScan->pVgroupList->numOfVgroups; ++i) {
    const SVgroupInfo* pVg = &pScan->pVgroupList->vgroups[i];
    if (pVg->epSet.numOfEps != 1) {
      return false;
    }
    const SEp* pEp = &pVg->epSet.eps[0];
    if (!*pHave) {
      tstrncpy(pAddr, pEp->fqdn, TSDB_FQDN_LEN);
      *pPort = pEp->port;
      *pHave = true;
    } else if (*pPort != pEp->port || strcmp(pAddr, pEp->fqdn) != 0) {
      return false;
    }
  }
  return true;
}

static bool planScanSubtreeOnOneEndpoint(const SLogicNode* pNode, char* pAddr, int32_t* pPort, bool* pHave,
                                        int32_t* pScanCount) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pNode)) {
    if (!planScanVgroupsOnOneEndpoint((const SScanLogicNode*)pNode, pAddr, pPort, pHave)) {
      return false;
    }
    (*pScanCount)++;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (!planScanSubtreeOnOneEndpoint((const SLogicNode*)pChild, pAddr, pPort, pHave, pScanCount)) {
      return false;
    }
  }
  return true;
}

static bool planScanSubtreeHasNotLoadScan(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pNode) &&
      FUNC_DATA_REQUIRED_NOT_LOAD == ((const SScanLogicNode*)pNode)->dataRequired) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planScanSubtreeHasNotLoadScan((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static bool planNodeSubtreeHasLocalBlockExchange(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  ENodeType type = nodeType((const SNode*)pNode);
  if (QUERY_NODE_LOGIC_PLAN_EXCHANGE == type && ((const SExchangeLogicNode*)pNode)->localBlockExchange) {
    return true;
  }
  if (QUERY_NODE_LOGIC_PLAN_MERGE == type && ((const SMergeLogicNode*)pNode)->localBlockExchange) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planNodeSubtreeHasLocalBlockExchange((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static bool planProducerInputLocalBlock(const SLogicNode* pProducerInput) {
  /*
   * A metadata-only scan (dataRequired == NOT_LOAD) publishes tiny rows/blocks whose grouping
   * does not amortize the per-put row copy done by a local block exchange; the normal exchange
   * staging path batches them and is measurably faster (T1/K1). Keep the handoff for scans that
   * actually load columns or SMA data.
   */
  if (planScanSubtreeHasNotLoadScan(pProducerInput)) {
    return false;
  }
  char    addr[TSDB_FQDN_LEN] = {0};
  int32_t port = 0;
  bool    have = false;
  int32_t scanCount = 0;
  return planScanSubtreeOnOneEndpoint(pProducerInput, addr, &port, &have, &scanCount) && scanCount > 0 && have;
}

/* Both join inputs are native scans whose vgroups all sit on the same endpoint: one node. */
static bool planJoinInputsShareOneNode(const SLogicNode* pLeft, const SLogicNode* pRight) {
  const SScanLogicNode* pL = planJoinSingleNativeScan(pLeft);
  const SScanLogicNode* pR = planJoinSingleNativeScan(pRight);
  if (NULL == pL || NULL == pR) {
    return false;
  }
  char    addr[TSDB_FQDN_LEN] = {0};
  int32_t port = 0;
  bool    have = false;
  if (!planScanVgroupsOnOneEndpoint(pL, addr, &port, &have) ||
      !planScanVgroupsOnOneEndpoint(pR, addr, &port, &have)) {
    return false;
  }
  return have;
}

/*
 * A merge join's input can carry a Sort above a split-owned scan exchange. The time contract
 * slices the scan below the Sort, so each shard sorts its own window; the Sort stays inside the
 * join clone and hands it one ordered stream. Only that top ordering boundary is allowed.
 */
static bool planJoinTimeInputIsSortBoundary(const SLogicNode* pInput) {
  const SLogicNode* p = pInput;
  while (NULL != p) {
    ENodeType type = nodeType((const SNode*)p);
    if (QUERY_NODE_LOGIC_PLAN_PROJECT != type && QUERY_NODE_LOGIC_PLAN_PARTITION != type) {
      break;
    }
    if (NULL != p->pLimit || NULL != p->pSlimit || 1 != LIST_LENGTH(p->pChildren)) {
      return false;
    }
    p = (const SLogicNode*)nodesListGetNode(p->pChildren, 0);
  }
  if (NULL == p || QUERY_NODE_LOGIC_PLAN_SORT != nodeType((const SNode*)p) ||
      NULL != p->pLimit || NULL != p->pSlimit || 1 != LIST_LENGTH(p->pChildren)) {
    return false;
  }
  const SLogicNode* pSortInput = (const SLogicNode*)nodesListGetNode(p->pChildren, 0);
  if (NULL == pSortInput || planParaProducerNeedsSplit(NULL, pSortInput)) {
    return false;
  }
  return NULL != planJoinSingleNativeScan(pInput);
}

static bool planJoinTimeBoundariesAreSorts(const SLogicNode* pJoinNode) {
  if (NULL == pJoinNode || 2 != LIST_LENGTH(pJoinNode->pChildren)) {
    return false;
  }
  const SLogicNode* pLeft = (const SLogicNode*)nodesListGetNode(pJoinNode->pChildren, 0);
  const SLogicNode* pRight = (const SLogicNode*)nodesListGetNode(pJoinNode->pChildren, 1);
  bool leftNeeds = planParaProducerNeedsSplit(pJoinNode, pLeft);
  bool rightNeeds = planParaProducerNeedsSplit(pJoinNode, pRight);
  return (!leftNeeds || planJoinTimeInputIsSortBoundary(pLeft)) &&
         (!rightNeeds || planJoinTimeInputIsSortBoundary(pRight));
}

static bool planJoinTimePartitionInfo(const SJoinLogicNode* pJoin, SJoinTimePartitionInfo* pInfo) {
  if (NULL != pInfo) {
    memset(pInfo, 0, sizeof(*pInfo));
  }
  bool win = NULL != pJoin && JOIN_STYPE_WIN == pJoin->subType;
  if (NULL == pJoin || pJoin->isCrossJoin || (!win && NULL == pJoin->pPrimKeyEqCond) ||
      (win && NULL == planGetTemporalJoinTimeCond(pJoin))) {
    return false;
  }
  /*
   * A WINDOW match crosses the slice boundary by its offsets, and THETA/CROSS has no equality
   * key at all. An ASOF match points at the newest row at or before the probe, which may sit in
   * an earlier slice too, but that single row is carried by the build scan (see below), so ASOF
   * joins whose probe is the left input are eligible as well. A WINDOW join keeps its temporal
   * equality in the implicit time condition instead of the resolved primary-key equality.
   */
  bool asof = JOIN_STYPE_ASOF == pJoin->subType;
  if (JOIN_ALGO_THETA == pJoin->joinAlgo) {
    return false;
  }
  /*
   * LEFT temporal joins are time-partitionable too: every probe row belongs to one time
   * slice and produces either its local match or a null-extended row in that slice; the build
   * side carries the boundary row / widens by the window offsets as for INNER. RIGHT/FULL
   * shapes still need a global pass over both sides and stay serial.
   */
  if ((asof || win) && JOIN_TYPE_INNER != pJoin->joinType && JOIN_TYPE_LEFT != pJoin->joinType) {
    return false;
  }
  if (2 != LIST_LENGTH(pJoin->node.pChildren)) {
    return false;
  }
  const SScanLogicNode* pLeft =
      planJoinSingleNativeScan((const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 0));
  const SScanLogicNode* pRight =
      planJoinSingleNativeScan((const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 1));
  if (NULL == pLeft || NULL == pRight) {
    return false;
  }
  bool sameTable = pLeft->tableType == pRight->tableType && pLeft->tableId != 0 &&
                   pLeft->tableId == pRight->tableId;
  bool sameSuper = TSDB_SUPER_TABLE == pLeft->tableType && TSDB_SUPER_TABLE == pRight->tableType &&
                   pLeft->stableId != 0 && pLeft->stableId == pRight->stableId;
  int64_t    winBegin = 0;
  int64_t    winEnd = 0;
  STimeWindow expectedRightRange = {0};
  if (win) {
    if (NULL == pJoin->pWindowOffset || QUERY_NODE_WINDOW_OFFSET != nodeType(pJoin->pWindowOffset)) {
      return false;
    }
    const SWindowOffsetNode* offsets = (const SWindowOffsetNode*)pJoin->pWindowOffset;
    if (NULL == offsets->pStartOffset || NULL == offsets->pEndOffset ||
        QUERY_NODE_VALUE != nodeType(offsets->pStartOffset) || QUERY_NODE_VALUE != nodeType(offsets->pEndOffset)) {
      return false;
    }
    const SValueNode* pLo = (const SValueNode*)offsets->pStartOffset;
    const SValueNode* pHi = (const SValueNode*)offsets->pEndOffset;
    winBegin = pLo->datum.i;
    winEnd = pHi->datum.i;
    if (winBegin > winEnd || !planJoinPrimKeyIsPlainPrimaryTs(planGetTemporalJoinTimeCond(pJoin)) ||
        ORDER_ASC != pLeft->node.outputTsOrder || ORDER_ASC != pRight->node.outputTsOrder) {
      return false;
    }
  }
  if (asof || win) {
    /*
     * The carried row is one row of one table, so the pair must be the same sub-table whose
     * timestamp is unique (no user primary keys), and it must not contain a TIME_ALIGN stage:
     * the stage interpolates over rows outside the slice. A WINDOW join expands each build scan
     * slice by the window offsets in the executor, so the same sub-table proof applies.
     */
    if (!sameTable || TSDB_SUPER_TABLE == pLeft->tableType || pLeft->tableHasPk || pRight->tableHasPk ||
        pLeft->pAlignCols != NULL || pRight->pAlignCols != NULL || pLeft->ratio < 1.0 || pRight->ratio < 1.0) {
      return false;
    }
  } else if (!sameTable && !sameSuper) {
    return false;
  }
  /*
   * A single sub-table scan never repeats its primary timestamp, so a count-only hash build that
   * keys on that timestamp can be represented as a set of ts values: equal ts means the same row,
   * every other join key is implied, and each build key has multiplicity one.
   */
  bool sameSubTable = sameTable && TSDB_SUPER_TABLE != pLeft->tableType &&
                      (TSDB_NORMAL_TABLE == pLeft->tableType || TSDB_CHILD_TABLE == pLeft->tableType);
  /*
   * Both producers must derive the same time shards. Identical table and scan range give the
   * server identical block/file statistics for the two sides; different ranges would need a
   * shared domain the plan does not carry yet.
   */
  if (win) {
    /*
     * joinNarrowScanRange widened the build side to the probe range + window offsets. Require
     * exactly that shape: the executor reads [slice start + begin, slice end + end] on the build
     * scan and the producer shards are derived from the probe range, so any narrower independent
     * build bound would need a separate clamp.
     */
    expectedRightRange = taosOffsetTimeWindow(pLeft->scanRange, winBegin, winEnd);
    if (pRight->scanRange.skey != expectedRightRange.skey || pRight->scanRange.ekey != expectedRightRange.ekey) {
      return false;
    }
  } else if (pLeft->scanRange.skey != pRight->scanRange.skey || pLeft->scanRange.ekey != pRight->scanRange.ekey) {
    return false;
  }
  if (INT64_MAX == pLeft->scanRange.ekey) {
    return false;
  }
  if (asof) {
    /*
     * The build scan carries the newest row before each slice together with the slice's own
     * ascending rows, reproducing the serial merge's candidate exactly. That needs the backward
     * ASOF key (matched at or before the probe) and ascending scans on both sides.
     */
    if (!planJoinAsOfKeyIsPlainPrimaryTs(pJoin->pPrimKeyEqCond) || !planJoinAsOfKeyIsBackward(pJoin) ||
        ORDER_ASC != pLeft->node.outputTsOrder || ORDER_ASC != pRight->node.outputTsOrder) {
      return false;
    }
  }
  if (NULL != pInfo) {
    pInfo->eligible = true;
    pInfo->pLeftScan = pLeft;
    pInfo->pRightScan = pRight;
    bool noUserPk = !pLeft->tableHasPk && !pRight->tableHasPk;
    if (noUserPk && pJoin->countOnly && planJoinPrimKeyIsPlainPrimaryTs(pJoin->pPrimKeyEqCond) &&
        planJoinEqKeyIsSameColumnPair(pJoin->pPrimKeyEqCond) &&
        planJoinEqKeyIsSameColumnPair(pJoin->pColEqCond) &&
        planJoinEqKeyIsSameColumnPair(pJoin->pTagEqCond)) {
      if (sameSubTable) {
        ((SJoinLogicNode*)pJoin)->countOnlyTsSet = true;
        planDebug("count-only join builds a primary-ts set, node:%p tableId:%" PRIu64, pJoin, pLeft->tableId);
      } else if (planJoinTsCountSuperShape(pJoin)) {
        /*
         * Same stable: ts equality no longer identifies the same row (several child tables may
         * hold the same ts), so the build keeps a row count per ts. The shape check also proves
         * the ts equality is the only match condition.
         */
        ((SJoinLogicNode*)pJoin)->countOnlyTsSet = true;
        ((SJoinLogicNode*)pJoin)->countOnlyTsCounted = true;
        planDebug("count-only join builds a primary-ts count map, node:%p stableId:%" PRIu64, pJoin,
                  pLeft->stableId);
      }
    }
  }
  return true;
}

bool planJoinTsCountSuperShape(const SJoinLogicNode* pJoin) {
  return NULL != pJoin && pJoin->countOnly && planJoinTsCountSuperCandidate(pJoin);
}

/*
 * The join-side shape of the same-stable ts-count plan, before the count-only rewrite has run.
 * The optimizer uses it to pick Hash while the aggregate above is still visible.
 */
bool planJoinTsCountSuperCandidate(const SJoinLogicNode* pJoin) {
  if (NULL == pJoin || JOIN_TYPE_INNER != pJoin->joinType || pJoin->isCrossJoin) {
    return false;
  }
  /*
   * Every match must be implied by ts equality alone: a secondary key or any extra ON condition
   * would have to be evaluated per row pair, which the per-ts count cannot do. The ts value may
   * repeat across child tables here, so pColEqCond/pTagEqCond must be absent rather than merely
   * column-paired, and the full ON must reduce to the primary-timestamp equality.
   */
  if (NULL == pJoin->pPrimKeyEqCond || !planJoinPrimKeyIsPlainPrimaryTs(pJoin->pPrimKeyEqCond)) {
    return false;
  }
  if (NULL != pJoin->pColEqCond || NULL != pJoin->pTagEqCond) {
    return false;
  }
  if (NULL != pJoin->pFullOnCond && !nodesEqualNode(pJoin->pFullOnCond, pJoin->pPrimKeyEqCond)) {
    return false;
  }
  if (2 != LIST_LENGTH(pJoin->node.pChildren)) {
    return false;
  }
  const SScanLogicNode* pLeft =
      planJoinSingleNativeScan((const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 0));
  const SScanLogicNode* pRight =
      planJoinSingleNativeScan((const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 1));
  if (NULL == pLeft || NULL == pRight) {
    return false;
  }
  if (TSDB_SUPER_TABLE != pLeft->tableType || TSDB_SUPER_TABLE != pRight->tableType) {
    return false;
  }
  if (0 == pLeft->stableId || pLeft->stableId != pRight->stableId) {
    return false;
  }
  /*
   * Both sides must see the same bounded data domain: the parallel hash build shards the scans
   * by identical file windows, and a match may then never cross a shard. An unbounded range has
   * no stable shard anchor.
   */
  if (pLeft->scanRange.skey != pRight->scanRange.skey || pLeft->scanRange.ekey != pRight->scanRange.ekey) {
    return false;
  }
  if (INT64_MAX == pLeft->scanRange.ekey) {
    return false;
  }
  if (pLeft->tableHasPk || pRight->tableHasPk) {
    return false;
  }
  return true;
}

/*
 * A theta join has no equality key, so its inputs cannot be co-partitioned by hash. It can still
 * split by the LEFT input: every output row is attributable to exactly one left row, so shards of
 * left rows produce disjoint output for INNER / LEFT / SEMI / ANTI; the right input is replayed
 * inside every join shard. RIGHT/FULL and the ordered ASOF/WIN sub-types keep their serial plan.
 */
static bool planCanSplitThetaJoin(const SJoinLogicNode* pJoin) {
  if (NULL == pJoin) {
    return false;
  }
  if (JOIN_ALGO_HASH == pJoin->joinAlgo || JOIN_ALGO_MERGE == pJoin->joinAlgo) {
    return false;
  }
  if (JOIN_TYPE_INNER != pJoin->joinType && JOIN_TYPE_LEFT != pJoin->joinType) {
    return false;
  }
  if (JOIN_STYPE_ASOF == pJoin->subType || JOIN_STYPE_WIN == pJoin->subType) {
    return false;
  }
  return true;
}

/*
 * The theta split replays the right input inside every join shard and shards the left input
 * only. The left input must be one native scan the producer contract can split: a single table
 * scan or a super-table scan splits into time windows or balanced row slices. Either way every
 * left row lands in exactly one join shard, and a right input without its own parallel stage is
 * replayed whole. Both the automatic selector and the rewrite use this predicate, so a plan is
 * never composed for a shape the rewrite would then refuse.
 */
static bool planCanSplitThetaJoinAsProducer(const SJoinLogicNode* pJoin) {
  if (!planCanSplitThetaJoin(pJoin)) {
    return false;
  }
  SLogicNode* pLeftScan = NULL;
  int32_t     leftCount = 0;
  bool        leftSort = false;
  SLogicNode* pRightScan = NULL;
  int32_t     rightCount = 0;
  bool        rightSort = false;
  planFindSingleScanBelow((const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 0), &pLeftScan, &leftCount,
                          &leftSort);
  planFindSingleScanBelow((const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 1), &pRightScan, &rightCount,
                          &rightSort);
  if (NULL == pLeftScan || 1 != leftCount || QUERY_NODE_LOGIC_PLAN_SCAN != nodeType((SNode*)pLeftScan)) {
    return false;
  }
  const SScanLogicNode* pScan = (const SScanLogicNode*)pLeftScan;
  bool nativeScan = SCAN_TYPE_TABLE == pScan->scanType ||
                    (SCAN_TYPE_TABLE_MERGE == pScan->scanType && TSDB_SUPER_TABLE == pScan->tableType);
  if (!nativeScan) {
    return false;
  }
  return !planParaSubtreeHasEnabledStage((const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 1));
}

static bool planCanSplitJoin(const SLogicNode* pNode) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_JOIN != nodeType((const SNode*)pNode)) {
    return false;
  }
  const SJoinLogicNode* pJoin = (const SJoinLogicNode*)pNode;
  if (2 != LIST_LENGTH(pNode->pChildren)) {
    planDebug("%s join must have two inputs, node:%p children:%d", __func__, pNode,
              (int)LIST_LENGTH(pNode->pChildren));
    return false;
  }
  SJoinTimePartitionInfo timeInfo = {0};
  bool                  timePairable = planJoinTimePartitionInfo(pJoin, &timeInfo);
  if (timePairable) {
    /*
     * Both inputs are the same table/stable with the same bounded scan range and the join carries
     * the primary-timestamp equality: a window split is closed and can run the original join per
     * shard, including merge joins and single-table self-joins.
     */
    planDebug("%s time-partitionable join, node:%p tableType:%d", __func__, pNode,
              (int)timeInfo.pLeftScan->tableType);
  } else {
    const bool thetaSplit = planCanSplitThetaJoinAsProducer(pJoin);
    /*
     * A theta join splits by the LEFT input and replays the right input inside every shard, so
     * the single-table and same-stable guards of the co-partitioned shapes do not apply to it:
     * slicing one side is exactly the model, and the other side is read whole.
     */
    if (pJoin->isSingleTableJoin && !thetaSplit) {
      planDebug("%s single-table join stays serial, node:%p", __func__, pNode);
      return false;
    }
    /*
     * A self-join of one super table cannot be split by table ranges. A shard slice names the
     * tables of one scan, and there are two scans of the same stable in the task; slicing only one
     * side leaves the other scanning every table, so the two sides cover different tables and the
     * join returns nothing. Keep this shape serial until the rewrite can slice both sides together.
     */
    if (!thetaSplit) {
      SLogicNode* leftScan = NULL;
      SLogicNode* rightScan = NULL;
      int32_t     leftCount = 0;
      int32_t     rightCount = 0;
      bool        leftSort = false;
      bool        rightSort = false;
      planFindSingleScanBelow((const SLogicNode*)nodesListGetNode(pNode->pChildren, 0), &leftScan, &leftCount,
                              &leftSort);
      planFindSingleScanBelow((const SLogicNode*)nodesListGetNode(pNode->pChildren, 1), &rightScan, &rightCount,
                              &rightSort);
      if (1 == leftCount && 1 == rightCount && NULL != leftScan && NULL != rightScan &&
          QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((SNode*)leftScan) &&
          QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((SNode*)rightScan)) {
        const SScanLogicNode* pLeftScan = (const SScanLogicNode*)leftScan;
        const SScanLogicNode* pRightScan = (const SScanLogicNode*)rightScan;
        if (0 != pLeftScan->stableId && pLeftScan->stableId == pRightScan->stableId && !thetaSplit) {
          planDebug("%s super-table self-join stays serial, node:%p stableId:%" PRIu64, __func__, pNode,
                    pLeftScan->stableId);
          return false;
        }
      }
    }
    if (JOIN_ALGO_HASH != pJoin->joinAlgo && !planCanSplitThetaJoin(pJoin)) {
      planDebug("%s only hash or theta joins parallelise their inputs, node:%p algo:%d", __func__, pNode,
                (int)pJoin->joinAlgo);
      return false;
    }
  }
  if (NULL != pNode->pLimit || NULL != pNode->pSlimit || planParaSubtreeHasLimit(pNode)) {
    planDebug("%s join stays serial: global limit present, node:%p", __func__, pNode);
    return false;
  }
  if (NULL != pJoin->pJLimit) {
    planDebug("%s join stays serial: per-join JLIMIT present, node:%p", __func__, pNode);
    return false;
  }
  if (planParaSubtreeHasSetOp((const SLogicNode*)nodesListGetNode(pNode->pChildren, 0)) ||
      planParaSubtreeHasSetOp((const SLogicNode*)nodesListGetNode(pNode->pChildren, 1))) {
    planDebug("%s join stays serial: set operation in an input subtree, node:%p", __func__, pNode);
    return false;
  }
  return true;
}

/*
 * A partition operator assigns every output block a value-stable group id (a hash of the group
 * key values), so it can run once per input shard and republish its complete groups by group id.
 * Partitioning is row-wise: no partial/merge stage is needed, only an exchange in front of it.
 */
static bool planCanSplitPartition(const SLogicNode* pNode) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_PARTITION != nodeType((const SNode*)pNode)) {
    return false;
  }
  const SPartitionLogicNode* pPart = (const SPartitionLogicNode*)pNode;
  if (NULL == pPart->pPartitionKeys || LIST_LENGTH(pPart->pPartitionKeys) <= 0) {
    planDebug("%s partition without keys stays serial, node:%p", __func__, pNode);
    return false;
  }
  if (1 != LIST_LENGTH(pNode->pChildren)) {
    planDebug("%s partition must have exactly one input, node:%p children:%d", __func__, pNode,
              (int)LIST_LENGTH(pNode->pChildren));
    return false;
  }
  if (NULL != pNode->pLimit || NULL != pNode->pSlimit ||
      planParaSubtreeHasLimit((const SLogicNode*)nodesListGetNode(pNode->pChildren, 0))) {
    planDebug("%s partition stays serial: global limit present, node:%p", __func__, pNode);
    return false;
  }
  /*
   * Partitioning is row-wise and assigns value-stable group ids from the key values, so it can
   * run under any placement and for any key type. Do not reject it by its position in the tree.
   */
  return true;
}

/*
 * An outer interval window over a time-partitioned join composes with the join's own parallel
 * rewrite: the partial window producer absorbs the time shards the join publishes. Follow the
 * row-wise wrappers between the window and the join to recognise the shape.
 */
static const SLogicNode* planFindTimeJoinThroughRowWise(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return NULL;
  }
  if (QUERY_NODE_LOGIC_PLAN_JOIN == nodeType((const SNode*)pNode)) {
    return planJoinTimePartitionInfo((const SJoinLogicNode*)pNode, NULL) ? pNode : NULL;
  }
  if ((QUERY_NODE_LOGIC_PLAN_PROJECT != nodeType((const SNode*)pNode) &&
       QUERY_NODE_LOGIC_PLAN_PARTITION != nodeType((const SNode*)pNode)) ||
      NULL != pNode->pLimit || NULL != pNode->pSlimit || 1 != LIST_LENGTH(pNode->pChildren)) {
    return NULL;
  }
  return planFindTimeJoinThroughRowWise((const SLogicNode*)nodesListGetNode(pNode->pChildren, 0));
}

static bool planWindowOverComposableTimeJoin(const SLogicNode* pInput) {
  const SLogicNode* pJoin = planFindTimeJoinThroughRowWise(pInput);
  return NULL != pJoin && planCanSplitJoin(pJoin);
}

/*
 * COUNT/SESSION/STATE/EVENT window stages are deferred. Their boundary stitching is not a
 * row-additive two-phase rewrite: a window may span several shards and the next shards may
 * already have produced candidate windows. Keep the window stage serial until the
 * ownership/boundary-merge work lands. The upstream scan may still run in parallel once the
 * client splits it into a separate subplan.
 *
 * ANOMALY is also non-parallel by design.
 */
static bool planSubtreeIsVirtualStableScan(const SLogicNode* pNode);

static bool planWindowTypeDeferred(EWindowType winType) {
  switch (winType) {
    case WINDOW_TYPE_SESSION:
    case WINDOW_TYPE_STATE:
    case WINDOW_TYPE_EVENT:
    case WINDOW_TYPE_COUNT:
    case WINDOW_TYPE_ANOMALY:
      return true;
    default:
      return false;
  }
}

static EDealRes planTbnameRefWalker(SNode* pNode, void* pCtx) {
  if ((QUERY_NODE_FUNCTION == nodeType(pNode) &&
       FUNCTION_TYPE_TBNAME == ((const SFunctionNode*)pNode)->funcType) ||
      (QUERY_NODE_COLUMN == nodeType(pNode) &&
       COLUMN_TYPE_TBNAME == ((const SColumnNode*)pNode)->colType)) {
    *(bool*)pCtx = true;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

/*
 * A partition key that derives from tbname is constant per table, but only the direct tbname
 * key sets WINDOW_PART_TB and takes the whole-table grouped path. A nested expression such as
 * LOWER(tbname) goes through the ordered stage, whose exchange consumer cannot resolve the
 * scan-local pseudo column; keep that shape serial until the pseudo column is carried through.
 */
static bool planWindowPartitionKeyIsSimple(const SNode* pKey) {
  if (NULL == pKey) {
    return true;
  }
  if (QUERY_NODE_TARGET == nodeType((SNode*)pKey)) {
    pKey = ((const STargetNode*)pKey)->pExpr;
  }
  if (NULL == pKey) {
    return true;
  }
  if (QUERY_NODE_GROUPING_SET == nodeType((SNode*)pKey)) {
    pKey = nodesListGetNode(((const SGroupingSetNode*)pKey)->pParameterList, 0);
  }
  if (NULL == pKey || QUERY_NODE_COLUMN == nodeType((SNode*)pKey)) {
    return true;
  }
  if (QUERY_NODE_FUNCTION == nodeType((SNode*)pKey)) {
    const SFunctionNode* pFunc = (const SFunctionNode*)pKey;
    return FUNCTION_TYPE_TBNAME == pFunc->funcType;
  }
  return false;
}

static bool planScanGroupTagsHaveComputedExpr(const SScanLogicNode* pScan) {
  if (NULL == pScan || NULL == pScan->pGroupTags) {
    return false;
  }
  SNode* pTag = NULL;
  FOREACH(pTag, pScan->pGroupTags) {
    if (!planWindowPartitionKeyIsSimple(pTag)) {
      return true;
    }
  }
  return false;
}

static bool planSubtreeHasComputedGroupTags(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pNode)) {
    return planScanGroupTagsHaveComputedExpr((const SScanLogicNode*)pNode);
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planSubtreeHasComputedGroupTags((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

/*
 * A partition key computed from tags (for example LOWER(CONCAT(t2, t3))) is not a scan tag
 * group: the scan's tag-group shards and the ordered window sort are keyed by the raw tag
 * columns, so an auto-parallel ordered window can split or merge the computed key incorrectly.
 * Keep those windows on the serial path; only plain column/tbname partition keys parallelise.
 */
static bool planWindowPartitionHasComputedExpr(const SWindowLogicNode* pWin) {
  if (NULL == pWin || NULL == pWin->pFuncs) {
    return false;
  }
  SNode* pFuncNode = NULL;
  FOREACH(pFuncNode, pWin->pFuncs) {
    if (QUERY_NODE_FUNCTION != nodeType(pFuncNode)) {
      continue;
    }
    const SFunctionNode* pFunc = (const SFunctionNode*)pFuncNode;
    if (FUNCTION_TYPE_GROUP_KEY != pFunc->funcType) {
      continue;
    }
    if (NULL == pFunc->pParameterList || 1 != LIST_LENGTH(pFunc->pParameterList)) {
      return true;
    }
    SNode* pKey = nodesListGetNode(pFunc->pParameterList, 0);
    if (!planWindowPartitionKeyIsSimple(pKey)) {
      return true;
    }
  }
  return false;
}

static bool planWindowPartitionHasTbnameExpr(const SWindowLogicNode* pWin) {
  if (NULL == pWin || NULL == pWin->pFuncs) {
    return false;
  }
  bool   found = false;
  SNode* pFuncNode = NULL;
  FOREACH(pFuncNode, pWin->pFuncs) {
    if (QUERY_NODE_FUNCTION != nodeType(pFuncNode)) {
      continue;
    }
    const SFunctionNode* pFunc = (const SFunctionNode*)pFuncNode;
    if (FUNCTION_TYPE_GROUP_KEY != pFunc->funcType) {
      continue;
    }
    nodesWalkExprs(pFunc->pParameterList, planTbnameRefWalker, &found);
    if (found) {
      return true;
    }
  }
  return false;
}

/*
 * What remains after the deferred-type gate is partitioned windows and the plain interval
 * two-phase rewrite. Partitioned windows carry their group keys inside the window functions, so
 * the final merge would have to re-align per group; the grouped path instead consumes whole
 * group ranges. Anything else stays on the generic split path.
 */
static bool planCanSplitWindow(const SLogicNode* pNode) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_WINDOW != nodeType((const SNode*)pNode)) {
    return false;
  }
  const SWindowLogicNode* pWin = (const SWindowLogicNode*)pNode;
  if (0 != pWin->partType && 0 == (pWin->partType & WINDOW_PART_TB) &&
      planWindowPartitionHasTbnameExpr(pWin)) {
    planDebug("%s partitioned window with tbname expression stays serial, node:%p", __func__, pNode);
    return false;
  }
  if (planWindowTypeDeferred(pWin->winType) &&
      !(1 == LIST_LENGTH(pNode->pChildren) &&
        planSubtreeIsVirtualStableScan((const SLogicNode*)nodesListGetNode(pNode->pChildren, 0)))) {
    planDebug("%s window type is deferred for parallel execution, winType:%d node:%p", __func__,
              (int)pWin->winType, pNode);
    return false;
  }
  /*
   * A partitioned window can run once per group-range shard: GROUP shards contain whole tag
   * groups, so every window partition stays inside one shard and its rows keep the scan's group
   * order. Unpartitioned windows only have the interval two-phase rewrite.
   */
  bool groupedWindow = 0 != pWin->partType;
  if (!groupedWindow && WINDOW_TYPE_INTERVAL != pWin->winType) {
    planDebug("%s window type has no parallel rewrite, winType:%d node:%p", __func__, (int)pWin->winType, pNode);
    return false;
  }
  if (NULL != pWin->pSubquery) {
    planDebug("%s window with a subquery stays serial, node:%p", __func__, pNode);
    return false;
  }
  if (NULL != pWin->pTsmaSubplans && LIST_LENGTH(pWin->pTsmaSubplans) > 0) {
    planDebug("%s window with TSMA subplans stays serial, node:%p", __func__, pNode);
    return false;
  }
  if (1 != LIST_LENGTH(pNode->pChildren)) {
    planDebug("%s window must have exactly one input, node:%p children:%d", __func__, pNode,
              (int)LIST_LENGTH(pNode->pChildren));
    return false;
  }
  if (NULL != pNode->pLimit || NULL != pNode->pSlimit ||
      planParaSubtreeHasLimit((const SLogicNode*)nodesListGetNode(pNode->pChildren, 0))) {
    planDebug("%s window stays serial: global limit present, node:%p", __func__, pNode);
    return false;
  }
  if (!groupedWindow && (NULL == pWin->pFuncs || LIST_LENGTH(pWin->pFuncs) <= 0)) {
    planDebug("%s window has no functions and stays serial, node:%p", __func__, pNode);
    return false;
  }
  if (NULL != pWin->pFuncs) {
    SNode* pFuncNode = NULL;
    FOREACH(pFuncNode, pWin->pFuncs) {
      if (QUERY_NODE_FUNCTION != nodeType(pFuncNode)) {
        planDebug("%s window function list holds a non-function node, type:%d", __func__,
                  (int)nodeType(pFuncNode));
        return false;
      }
      const SFunctionNode* pFunc = (const SFunctionNode*)pFuncNode;
      if (pFunc->isDistinct) {
        planDebug("%s window function is DISTINCT and cannot be split, funcId:%d", __func__, pFunc->funcId);
        return false;
      }
      if (!fmIsGroupKeyFunc(pFunc->funcId) && !fmisSelectGroupConstValueFunc(pFunc->funcId) &&
          !fmIsPseudoColumnFunc(pFunc->funcId) &&
          (fmIsTimelineFunc(pFunc->funcId) || fmIsCumulativeFunc(pFunc->funcId) ||
           fmIsIndefiniteRowsFunc(pFunc->funcId) || fmIsMultiRowsFunc(pFunc->funcId) ||
           fmIsRepeatScanFunc(pFunc->funcId) || fmIsKeepOrderFunc((SFunctionNode*)pFunc))) {
        planDebug("%s window function is order dependent and cannot be split, funcId:%d", __func__,
                  pFunc->funcId);
        return false;
      }
      if (!fmIsWindowPseudoColumnFunc(pFunc->funcId) && !fmIsDistExecFunc(pFunc->funcId)) {
        planDebug("%s window function is not distributed-executable, funcId:%d", __func__, pFunc->funcId);
        return false;
      }
    }
  }
  if (groupedWindow) {
    // The window runs whole over an ordered consumer; its functions need no mergeability.
    return NULL != pWin->pTspk;
  }
  return true;
}

static EDealRes planGroupKeyFindOrdinaryColumn(SNode* pNode, void* pContext) {
  if (QUERY_NODE_COLUMN == nodeType(pNode)) {
    int8_t colType = ((SColumnNode*)pNode)->colType;
    if (COLUMN_TYPE_TAG != colType && COLUMN_TYPE_TBNAME != colType) {
      *(bool*)pContext = true;
      return DEAL_RES_END;
    }
  }
  return DEAL_RES_CONTINUE;
}

/*
 * A28: an ordinary-column (or expression) group key has no cardinality
 * metadata, so every partial producer would keep a full copy of the group
 * state and N shards would multiply that memory (the A23 OOM).  Tag/tbname
 * keys are bounded by the table metadata and are not limited here.
 */
static bool planAggGroupKeysHaveOrdinaryColumn(const SAggLogicNode* pAgg) {
  if (NULL == pAgg || NULL == pAgg->pGroupKeys || LIST_LENGTH(pAgg->pGroupKeys) <= 0) {
    return false;
  }
  bool found = false;
  nodesWalkExprs(pAgg->pGroupKeys, planGroupKeyFindOrdinaryColumn, &found);
  return found;
}

/* Unwrap the planner wrappers around a group-key expression. */
static SNode* planUnwrapGroupKeyExpr(SNode* pKey) {
  SNode* pExpr = pKey;
  for (;;) {
    if (QUERY_NODE_TARGET == nodeType(pExpr)) {
      pExpr = ((STargetNode*)pExpr)->pExpr;
    } else if (QUERY_NODE_ORDER_BY_EXPR == nodeType(pExpr)) {
      pExpr = ((SOrderByExprNode*)pExpr)->pExpr;
    } else if (QUERY_NODE_GROUPING_SET == nodeType(pExpr)) {
      const SGroupingSetNode* pSet = (const SGroupingSetNode*)pExpr;
      if (NULL == pSet->pParameterList || 1 != LIST_LENGTH(pSet->pParameterList)) {
        return NULL;
      }
      pExpr = nodesListGetNode(pSet->pParameterList, 0);
    } else {
      return pExpr;
    }
    if (NULL == pExpr) {
      return NULL;
    }
  }
}

/*
 * The value-range shuffle routes raw rows by one plain fixed-width group key: every output shard
 * owns a disjoint range of that key's values, so the consuming aggregate sees each group in
 * exactly one shard and its result is final without a merge stage. That needs exactly one group
 * key, and the key must be a column of the producer's output block, whose layout is the scan's
 * target list -- the same name-matching rule the value-range sort uses.
 */
static bool planAggRangeShuffleKey(const SAggLogicNode* pAgg, const SLogicNode* pInput, int16_t* pSlot,
                                   int8_t* pType, const char** pKeyName) {
  if (NULL == pAgg || NULL == pAgg->pGroupKeys || 1 != LIST_LENGTH(pAgg->pGroupKeys) || NULL == pInput ||
      NULL == pSlot || NULL == pType) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN != nodeType((const SNode*)pInput) ||
      SCAN_TYPE_EXTERNAL == ((const SScanLogicNode*)pInput)->scanType) {
    return false;
  }
  SNode* pKey = nodesListGetNode(pAgg->pGroupKeys, 0);
  const SNode* pExpr = planUnwrapGroupKeyExpr(pKey);
  if (NULL == pExpr || QUERY_NODE_COLUMN != nodeType(pExpr)) {
    return false;
  }
  const SColumnNode* pCol = (const SColumnNode*)pExpr;
  switch (pCol->node.resType.type) {
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
      break;
    default:
      return false;
  }
  int32_t idx = 0;
  SNode*  pTarget = NULL;
  FOREACH(pTarget, pInput->pTargets) {
    const SNode* pTargetExpr = pTarget;
    if (QUERY_NODE_TARGET == nodeType(pTarget)) {
      pTargetExpr = ((const STargetNode*)pTarget)->pExpr;
    }
    if (QUERY_NODE_COLUMN == nodeType(pTargetExpr) &&
        0 == strcmp(((const SColumnNode*)pTargetExpr)->colName, pCol->colName) &&
        (pCol->tableName[0] == '\0' ||
         0 == strcmp(((const SColumnNode*)pTargetExpr)->tableName, pCol->tableName))) {
      *pSlot = (int16_t)idx;
      *pType = pCol->node.resType.type;
      if (NULL != pKeyName) {
        *pKeyName = pCol->colName;
      }
      return true;
    }
    ++idx;
  }
  return false;
}

/* True when every group-key expression is a plain column already present in the producer output. */
static bool planAggGroupKeysArePlainColumns(const SAggLogicNode* pAgg) {
  if (NULL == pAgg || NULL == pAgg->pGroupKeys || LIST_LENGTH(pAgg->pGroupKeys) <= 0) {
    return false;
  }
  SNode* pKey = NULL;
  FOREACH(pKey, pAgg->pGroupKeys) {
    SNode* pExpr = planUnwrapGroupKeyExpr(pKey);
    if (NULL == pExpr || QUERY_NODE_COLUMN != nodeType(pExpr)) {
      return false;
    }
  }
  return true;
}

/*
 * Shuffle-first routes raw producer rows to the consuming aggregate, so the aggregate keeps its
 * original function parameters (and any scalar precalcs they need). Those precalc columns are
 * pushed into the child tuple descriptor; over an exchange the producer would have to publish
 * them too, which this shape does not do. Only plain column/value parameters are safe.
 */
static bool planAggFuncsArePlainParams(const SAggLogicNode* pAgg) {
  if (NULL == pAgg || NULL == pAgg->pAggFuncs) {
    return false;
  }
  SNode* pFunc = NULL;
  FOREACH(pFunc, pAgg->pAggFuncs) {
    if (QUERY_NODE_FUNCTION != nodeType(pFunc)) {
      return false;
    }
    SNode* pParam = NULL;
    FOREACH(pParam, ((SFunctionNode*)pFunc)->pParameterList) {
      ENodeType type = nodeType(pParam);
      if (QUERY_NODE_COLUMN != type && QUERY_NODE_VALUE != type) {
        return false;
      }
    }
  }
  return true;
}

/* True when every aggregate function is a plain COUNT: cheap raw-row shuffle consumers. */
static bool planAggFuncsAllCount(const SAggLogicNode* pAgg) {
  if (NULL == pAgg || NULL == pAgg->pAggFuncs || 0 == LIST_LENGTH(pAgg->pAggFuncs)) {
    return false;
  }
  SNode* pFuncNode = NULL;
  FOREACH(pFuncNode, pAgg->pAggFuncs) {
    if (QUERY_NODE_FUNCTION != nodeType(pFuncNode)) {
      return false;
    }
    const SFunctionNode* pFunc = (const SFunctionNode*)pFuncNode;
    if (FUNCTION_TYPE_COUNT != pFunc->funcType || pFunc->isDistinct) {
      return false;
    }
  }
  return true;
}

/* Detach the only child of a logic node without destroying it; the caller re-parents it. */
static SLogicNode* planDetachOnlyChild(SLogicNode* pParent) {
  if (NULL == pParent || NULL == pParent->pChildren) {
    return NULL;
  }
  SNodeList* pList = pParent->pChildren;
  if (1 != pList->length || NULL == pList->pHead) {
    return NULL;
  }
  SNode* pChild = pList->pHead->pNode;
  nodesFree(pList->pHead);
  pList->pHead = NULL;
  pList->pTail = NULL;
  pList->length = 0;
  pParent->pChildren = NULL;
  nodesDestroyList(pList);
  if (NULL != pChild) {
    ((SLogicNode*)pChild)->pParent = NULL;
  }
  return (SLogicNode*)pChild;
}

static bool planSubtreeHasExternalScan(const SLogicNode* pNode);

static bool planSubtreeHasSuperTableScan(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  ENodeType type = nodeType((const SNode*)pNode);
  if (QUERY_NODE_LOGIC_PLAN_SCAN == type &&
      TSDB_SUPER_TABLE == ((const SScanLogicNode*)pNode)->tableType) {
    return true;
  }
  if (QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == type &&
      TSDB_SUPER_TABLE == ((const SVirtualScanLogicNode*)pNode)->tableType) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planSubtreeHasSuperTableScan((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static bool planGlobalDistinctRewritable(const SAggLogicNode* pAgg);

static bool planCanSplitAgg(const SLogicNode* pNode) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_AGG != nodeType((const SNode*)pNode)) {
    return false;
  }

  // A global aggregate is a mandatory cut too: the rewrite turns it into a partial aggregate per
  // input split plus one final aggregate, so the missing group keys are not a reason to stay serial.
  const SAggLogicNode* pAgg = (const SAggLogicNode*)pNode;
  if (NULL != pAgg->pTsmaSubplans && LIST_LENGTH(pAgg->pTsmaSubplans) > 0) {
    planDebug("%s aggregate with TSMA subplans stays serial, node:%p", __func__, pNode);
    return false;
  }
  if (1 != LIST_LENGTH(pNode->pChildren)) {
    planDebug("%s aggregate must have exactly one input, node:%p children:%d", __func__, pNode,
              (int)LIST_LENGTH(pNode->pChildren));
    return false;
  }
  if (planParaSubtreeHasSetOp((const SLogicNode*)nodesListGetNode(pNode->pChildren, 0))) {
    planDebug("%s aggregate stays serial: set operation in the input subtree, node:%p", __func__, pNode);
    return false;
  }
  if (NULL == pAgg->pAggFuncs || LIST_LENGTH(pAgg->pAggFuncs) <= 0) {
    // Group keys only is DISTINCT under another name: there is nothing to partially aggregate or
    // merge, and the parallel rewrite changes how its output order/limit are applied.
    planDebug("%s aggregate has no functions and stays serial, node:%p", __func__, pNode);
    return false;
  }

  bool globalDistinctRewritable = planGlobalDistinctRewritable(pAgg);
  SNode* pFuncNode = NULL;
  FOREACH(pFuncNode, pAgg->pAggFuncs) {
    if (QUERY_NODE_FUNCTION != nodeType(pFuncNode)) {
      planDebug("%s aggregate function list holds a non-function node, type:%d", __func__,
                (int)nodeType(pFuncNode));
      return false;
    }
    const SFunctionNode* pFunc = (const SFunctionNode*)pFuncNode;
    if (pFunc->isDistinct && !globalDistinctRewritable) {
      planDebug("%s aggregate function is DISTINCT and cannot be split, funcId:%d", __func__, pFunc->funcId);
      return false;
    }
    /*
     * INDEFINITE_ROWS functions produce one output row per input row (or a
     * state-dependent number of rows), and CUMULATIVE functions depend on the
     * complete input order.  Their partial results cannot be merged as a
     * normal aggregate: the merge would either drop rows or pair values from
     * different shards.  They must stay in one executor even when the user
     * asks for an aggregate cut.
     */
    if (fmIsIndefiniteRowsFunc(pFunc->funcId) || fmIsCumulativeFunc(pFunc->funcId)) {
      planDebug("%s aggregate function is row/order dependent and cannot be split, funcId:%d", __func__,
                pFunc->funcId);
      return false;
    }
    if (fmIsTimelineFunc(pFunc->funcId) && NULL != pAgg->pGroupKeys && LIST_LENGTH(pAgg->pGroupKeys) > 0) {
      planDebug("%s timeline aggregate with group keys cannot be split, funcId:%d", __func__, pFunc->funcId);
      return false;
    }
    if ((FUNCTION_TYPE_FIRST == pFunc->funcType || FUNCTION_TYPE_LAST == pFunc->funcType ||
         FUNCTION_TYPE_LAST_ROW == pFunc->funcType) &&
        planSubtreeHasSuperTableScan((const SLogicNode*)nodesListGetNode(pNode->pChildren, 0))) {
      planDebug("%s first/last over a supertable spans unordered vgroups and stays serial, funcId:%d", __func__,
                pFunc->funcId);
      return false;
    }
    if ((fmIsTimelineFunc(pFunc->funcId) || FUNCTION_TYPE_GROUP_CONCAT == pFunc->funcType) &&
        planSubtreeHasExternalScan((const SLogicNode*)nodesListGetNode(pNode->pChildren, 0))) {
      planDebug("%s order-sensitive function over an external scan stays serial, funcId:%d", __func__, pFunc->funcId);
      return false;
    }
    if (!fmIsWindowPseudoColumnFunc(pFunc->funcId) && !fmIsDistExecFunc(pFunc->funcId)) {
      planDebug("%s aggregate function is not distributed-executable, funcId:%d", __func__, pFunc->funcId);
      return false;
    }
  }
  return true;
}

/*
 * LIMIT above an aggregate is a global limit. Until the stage has a single-mouth final output for
 * it, parallelising the aggregate would apply the limit once per consumer and change the result.
 * Refuse the cut instead of relying on the fan-out being small. The caller carries this flag down
 * from the subplan root because logic parent links are not guaranteed to be complete here.
 */
static bool planScanIsVirtualTable(const SScanLogicNode* pScan) {
  return NULL != pScan && (pScan->virtualStableScan || TSDB_VIRTUAL_NORMAL_TABLE == pScan->tableType ||
                           TSDB_VIRTUAL_CHILD_TABLE == pScan->tableType);
}

static bool planSubtreeHasExternalScan(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pNode) &&
      SCAN_TYPE_EXTERNAL == ((const SScanLogicNode*)pNode)->scanType) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planSubtreeHasExternalScan((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

/*
 * An InfluxDB external table exposes tag columns (`isTag`), so a tag value
 * list can be enumerated from the remote source and used as a shard domain.
 * The enumeration itself happens in preprocess, where the connector is also
 * used to build the per-shard remote predicate.  Only InfluxDB marks columns
 * as tags; MySQL/PostgreSQL/SQL Server external tables keep the TIME-only
 * rule.
 */
static bool planExternalScanHasInfluxTag(const SScanLogicNode* pScan) {
  if (NULL == pScan || SCAN_TYPE_EXTERNAL != pScan->scanType || NULL == pScan->pExtTableNode) {
    return false;
  }
  const SExtTableNode* pExt = (const SExtTableNode*)pScan->pExtTableNode;
  if (EXT_SOURCE_INFLUXDB != pExt->sourceType || NULL == pExt->pExtMeta) {
    return false;
  }
  for (int32_t i = 0; i < pExt->pExtMeta->numOfCols; ++i) {
    if (pExt->pExtMeta->pCols[i].isTag) {
      return true;
    }
  }
  return false;
}

static const SScanLogicNode* planFindSingleScanNode(const SLogicNode* pNode, int32_t* pCount) {
  if (NULL == pNode || NULL == pCount) {
    return NULL;
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pNode)) {
    ++(*pCount);
    return (const SScanLogicNode*)pNode;
  }
  const SScanLogicNode* pFound = NULL;
  SNode*                pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    const SScanLogicNode* pScan = planFindSingleScanNode((const SLogicNode*)pChild, pCount);
    if (NULL != pScan) {
      pFound = pScan;
    }
  }
  return pFound;
}

/*
 * A tag-value split narrows exactly one remote scan.  If the subtree contains
 * any other scan (native or a second external table), the per-shard predicate
 * would only cover part of the inputs and the other scans would be read in
 * full by every executor.  Require a single InfluxDB external scan.
 */
static bool planSubtreeIsSingleInfluxTagScan(const SLogicNode* pNode) {
  int32_t               scanCount = 0;
  const SScanLogicNode* pScan = planFindSingleScanNode(pNode, &scanCount);
  return NULL != pScan && 1 == scanCount && SCAN_TYPE_EXTERNAL == pScan->scanType &&
         planExternalScanHasInfluxTag(pScan);
}

/*
 * A virtual stable is sliced like a normal supertable: preprocess chooses the
 * concurrency and each shard's DQC resolves the virtual child list and keeps
 * only the children that hash to its shard.  It therefore does not block a
 * parallel cut.  An unrewritten single virtual table (normal/child) still has
 * no shardable child list and stays a veto.
 */
static bool planVirtualScanIsStable(const SVirtualScanLogicNode* pScan) {
  return NULL != pScan && TSDB_SUPER_TABLE == pScan->tableType;
}

static bool planSubtreeHasVirtualScan(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == nodeType((const SNode*)pNode)) {
    return !planVirtualScanIsStable((const SVirtualScanLogicNode*)pNode);
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pNode)) {
    const SScanLogicNode* pScan = (const SScanLogicNode*)pNode;
    /*
     * virtualStableScan marks the real/system scans that the virtual-stable
     * DQC owns internally (vgroup scan, child-columns system scan).  They are
     * part of the same stage, not an independent virtual-scan veto.
     */
    if (pScan->virtualStableScan) {
      return false;
    }
    return planScanIsVirtualTable(pScan);
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planSubtreeHasVirtualScan((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

/* True when every virtual scan in the subtree is a virtual stable. */
static bool planSubtreeIsVirtualStableScan(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == nodeType((const SNode*)pNode)) {
    return planVirtualScanIsStable((const SVirtualScanLogicNode*)pNode);
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planSubtreeIsVirtualStableScan((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

/* The DQC node that owns a virtual stable's runtime child list, if any. */
static SDynQueryCtrlLogicNode* planFindVirtualStableDqc(SLogicNode* pNode) {
  if (NULL == pNode) {
    return NULL;
  }
  if (QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL == nodeType((SNode*)pNode)) {
    SDynQueryCtrlLogicNode* pDyn = (SDynQueryCtrlLogicNode*)pNode;
    if (pDyn->vtbScan.isSuperTable) {
      return pDyn;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    SDynQueryCtrlLogicNode* pFound = planFindVirtualStableDqc((SLogicNode*)pChild);
    if (NULL != pFound) {
      return pFound;
    }
  }
  return NULL;
}

/*
 * The window-run shape of a batch EXTERNAL_WINDOW: the untransformed window owns exactly one
 * scan and feeds row-wise projections only, so the qworker can cut the subquery's window rows
 * into contiguous runs, let each shard read only its run's time span, and concatenate the
 * shard results back into the serial row order. A supertable input takes the same contract:
 * the stable split later turns the window into per-vgroup partial windows plus one
 * merge-aligned coordinator, the partial windows inherit this contract, and each vgroup task
 * slices its own local scan by the same window runs.
 */
static bool planExtWindowTimeRangeShapeOk(const SLogicNode* pNode, bool ancestorHasLimit) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_WINDOW != nodeType((const SNode*)pNode)) {
    return false;
  }
  const SWindowLogicNode* pWin = (const SWindowLogicNode*)pNode;
  if (WINDOW_TYPE_EXTERNAL != pWin->winType || NULL == pWin->pSubquery || 0 != pWin->partType ||
      1 != LIST_LENGTH(pNode->pChildren)) {
    planDebug("%s extwin shape fails at window fields, node:%p", __func__, pNode);
    return false;
  }
  /*
   * The shards' result rows concatenate in shard order to the serial row order, which only
   * row-wise projections may preserve; any other ancestor would see the shards one by one.
   */
  for (const SLogicNode* pAnc = pNode->pParent; NULL != pAnc; pAnc = pAnc->pParent) {
    if (QUERY_NODE_LOGIC_PLAN_PROJECT != nodeType((const SNode*)pAnc) || NULL != pAnc->pLimit ||
        NULL != pAnc->pSlimit) {
      planDebug("%s extwin shape fails at ancestor %d, node:%p", __func__, (int)nodeType((const SNode*)pAnc),
                pNode);
      return false;
    }
  }
  if (ancestorHasLimit || NULL != pNode->pLimit || NULL != pNode->pSlimit ||
      planParaSubtreeHasLimit((const SLogicNode*)nodesListGetNode(pNode->pChildren, 0))) {
    planDebug("%s extwin shape fails at limit, node:%p", __func__, pNode);
    return false;
  }
  const SLogicNode* pInput = (const SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
  if (NULL == pInput) {
    return false;
  }
  /*
   * A stable input may carry the order Sort the optimizer inserts for a cross-vgroup window;
   * the window-run rewrite replaces that ordering with the split's own merge, so the shape
   * check looks through it to the single scan.
   */
  if (QUERY_NODE_LOGIC_PLAN_SORT == nodeType((const SNode*)pInput) && NULL == pInput->pLimit &&
      NULL == pInput->pSlimit && 1 == LIST_LENGTH(pInput->pChildren)) {
    pInput = (const SLogicNode*)nodesListGetNode(pInput->pChildren, 0);
    if (NULL == pInput) {
      return false;
    }
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN != nodeType((const SNode*)pInput)) {
    planDebug("%s extwin shape fails at input type %d, node:%p", __func__,
              NULL == pInput ? -1 : (int)nodeType((const SNode*)pInput), pNode);
    return false;
  }
  if (planParaProducerNeedsSplit(pNode, pInput)) {
    planDebug("%s extwin shape fails at producer split, node:%p", __func__, pNode);
    return false;
  }
  return true;
}

/*
 * The window-run split replaces the optimizer's cross-vgroup order Sort with the split's own
 * merge: each producer window sees its vgroup's ordered scan and the coordinator aligns the
 * partial windows. Keeping the Sort would make every producer sort a whole vgroup slice.
 */
static void planExtWindowDropOrderSort(SLogicNode* pNode) {
  if (NULL == pNode || 1 != LIST_LENGTH(pNode->pChildren)) {
    return;
  }
  SLogicNode* pSort = (SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
  if (NULL == pSort || QUERY_NODE_LOGIC_PLAN_SORT != nodeType((const SNode*)pSort) || NULL != pSort->pLimit ||
      NULL != pSort->pSlimit || 1 != LIST_LENGTH(pSort->pChildren)) {
    return;
  }
  SLogicNode* pScan = (SLogicNode*)nodesListGetNode(pSort->pChildren, 0);
  if (NULL == pScan || QUERY_NODE_LOGIC_PLAN_SCAN != nodeType((const SNode*)pScan)) {
    return;
  }
  pSort->pChildren->pHead->pNode = NULL;
  pNode->pChildren->pHead->pNode = (SNode*)pScan;
  pScan->pParent = pNode;
  nodesDestroyNode((SNode*)pSort);
  planDebug("%s removed the cross-vgroup order sort, window:%p scan:%p", __func__, pNode, pScan);
}

static bool planCanApplyParaControl(const SLogicNode* pNode, const SParaStaticControl* pControl,
                                    EParaRuleOperator operatorType, bool ancestorHasLimit) {
  if (NULL == pNode || NULL == pControl || !pControl->enabled || pControl->maxParaCount <= 0) {
    planDebug("%s needs an enabled control with a positive count, nodeType:%d enabled:%d count:%d",
              __func__, NULL == pNode ? -1 : (int)nodeType((const SNode*)pNode), NULL == pControl ? -1 : pControl->enabled,
              NULL == pControl ? -1 : pControl->maxParaCount);
    return false;
  }
  if (!planNodeMatchesParaRuleOperator(pNode, operatorType)) {
    planDebug("%s rule operator does not apply, nodeType:%d rule:%d", __func__, (int)nodeType((const SNode*)pNode),
              (int)operatorType);
    return false;
  }
  /*
   * An unrewritten single virtual table is only a logical mapping: its source
   * schema is resolved while the query runs and its reader condition is built
   * from the first resolved source schema.  It stays a veto.  A virtual stable
   * is sliced by its virtual child list: preprocess chooses the concurrency and
   * each shard's DQC keeps the children that hash to its shard, so only the
   * TABLE spelling is available to it.
   */
  if (planSubtreeHasVirtualScan(pNode)) {
    planDebug("%s parallel cut stays serial: the subtree still scans a virtual table, nodeType:%d", __func__,
              (int)nodeType((const SNode*)pNode));
    return false;
  }
  if (planSubtreeIsVirtualStableScan(pNode)) {
    bool tableCut = PARA_EXEC_TABLE == pControl->inputType &&
                    (PARA_RULE_OPERATOR_SCAN == operatorType || PARA_RULE_OPERATOR_AGGREGATE == operatorType ||
                     PARA_RULE_OPERATOR_SORT == operatorType || PARA_RULE_OPERATOR_JOIN == operatorType);
    if (!tableCut) {
      planDebug("%s virtual stable rejects inputType:%d rule:%d (TABLE hash for scan/agg/sort/join only)", __func__,
                (int)pControl->inputType, (int)operatorType);
      return false;
    }
  }
  /*
   * A federated scan has no local file set, block directory or source-unit
   * list.  TIME is available because the remote predicate supplies a frozen
   * timestamp window that can be rendered into each shard's SQL.  TAG is also
   * available when every external scan is an InfluxDB table with tag columns:
   * preprocess enumerates the tag value list and renders one value-set
   * predicate per shard.  GROUP is the internal range type for that mapping.
   * The split is only row-disjoint and key-mergeable for a scan or aggregate
   * producer; a sort/window consumer needs time-ordered contiguous shards, so
   * those operators keep the TIME-only rule.
   */
  if (planSubtreeHasExternalScan(pNode)) {
    if (PARA_RULE_OPERATOR_SCAN == operatorType && pControl->maxParaCount <= 1) {
      planDebug("%s external scan single-shard request stays serial, node:%p", __func__, pNode);
      return false;
    }
    bool tagShardable =
        PARA_EXEC_GROUP == pControl->inputType &&
        (PARA_RULE_OPERATOR_SCAN == operatorType || PARA_RULE_OPERATOR_AGGREGATE == operatorType) &&
        planSubtreeIsSingleInfluxTagScan(pNode);
    if (pControl->durationDimension || pControl->fileSetDimension ||
        (PARA_EXEC_TIME_RANGE != pControl->inputType && !tagShardable)) {
      planDebug("%s external scan rejects inputType:%d duration:%d fileSet:%d tagShardable:%d", __func__,
                (int)pControl->inputType, (int)pControl->durationDimension, (int)pControl->fileSetDimension,
                (int)tagShardable);
      return false;
    }
  }
  if (PARA_RULE_OPERATOR_SCAN != operatorType && PARA_RULE_OPERATOR_AGGREGATE != operatorType &&
      PARA_RULE_OPERATOR_SORT != operatorType && PARA_RULE_OPERATOR_JOIN != operatorType &&
      PARA_RULE_OPERATOR_WINDOW != operatorType && PARA_RULE_OPERATOR_INTERVAL != operatorType &&
      PARA_RULE_OPERATOR_PARTITION != operatorType) {
    planDebug("%s operator is not a parallel cut point, nodeType:%d rule:%d", __func__,
              (int)nodeType((const SNode*)pNode), (int)operatorType);
    return false;
  }
  /*
   * Block shards are hash-partitioned, not time-ordered.  A scan producer
   * concatenates them, a partial aggregate merges by key, and a partitioned
   * window/partition rewrite replaces them with group ranges.  Sort/interval/
   * join merges need time order, and an unpartitioned window cannot be
   * re-sharded by group, so those consumers reject the dimension.
   */
  if (PARA_EXEC_BLOCK_RANGE == pControl->inputType) {
    bool orderSensitive = PARA_RULE_OPERATOR_SORT == operatorType ||
                          PARA_RULE_OPERATOR_INTERVAL == operatorType ||
                          PARA_RULE_OPERATOR_JOIN == operatorType;
    if (PARA_RULE_OPERATOR_WINDOW == operatorType) {
      const SWindowLogicNode* pWin = (const SWindowLogicNode*)pNode;
      orderSensitive = (0 == pWin->partType);
    }
    if (orderSensitive) {
      planDebug("%s block-range input is not row-wise for rule:%d", __func__, (int)operatorType);
      return false;
    }
  }
  if (PARA_RULE_OPERATOR_AGGREGATE == operatorType && !planCanSplitAgg(pNode)) {
    planDebug("%s aggregate is not distributable, nodeType:%d", __func__, (int)nodeType((const SNode*)pNode));
    return false;
  }
  if (PARA_RULE_OPERATOR_SORT == operatorType && !planCanSplitSort(pNode)) {
    planDebug("%s sort is not distributable, nodeType:%d", __func__, (int)nodeType((const SNode*)pNode));
    return false;
  }
  if (PARA_RULE_OPERATOR_JOIN == operatorType && !planCanSplitJoin(pNode)) {
    planDebug("%s join is not distributable, nodeType:%d", __func__, (int)nodeType((const SNode*)pNode));
    return false;
  }
  if ((PARA_RULE_OPERATOR_WINDOW == operatorType || PARA_RULE_OPERATOR_INTERVAL == operatorType) &&
      !planCanSplitWindow(pNode)) {
    /*
     * A batch EXTERNAL_WINDOW does not take the interval two-phase rewrite: its contract is
     * the window-run cut, where the qworker fetches the subquery windows and sizes each
     * shard's read range itself. Accept that shape here so a manual `window` rule can select
     * it exactly like the automatic selection does.
     */
    bool extWinRuns = PARA_RULE_OPERATOR_WINDOW == operatorType && PARA_EXEC_TIME_RANGE == pControl->inputType &&
                      planExtWindowTimeRangeShapeOk(pNode, ancestorHasLimit);
    if (!extWinRuns) {
      planDebug("%s window is not distributable, nodeType:%d", __func__, (int)nodeType((const SNode*)pNode));
      return false;
    }
  }
  if (PARA_RULE_OPERATOR_PARTITION == operatorType && !planCanSplitPartition(pNode)) {
    planDebug("%s partition is not distributable, nodeType:%d", __func__, (int)nodeType((const SNode*)pNode));
    return false;
  }
  if (PARA_RULE_OPERATOR_PARTITION == operatorType && ancestorHasLimit) {
    planDebug("%s partition stays serial: a global limit is above it, nodeType:%d", __func__,
              (int)nodeType((const SNode*)pNode));
    return false;
  }
  if (PARA_RULE_OPERATOR_AGGREGATE == operatorType &&
      (ancestorHasLimit || NULL != pNode->pLimit || NULL != pNode->pSlimit)) {
    planDebug("%s aggregate stays serial: a global limit is present, nodeType:%d ancestorLimit:%d limit:%p slimit:%p",
              __func__, (int)nodeType((const SNode*)pNode), (int)ancestorHasLimit, pNode->pLimit, pNode->pSlimit);
    return false;
  }
  bool supported = false;
  switch (pControl->inputType) {
    case PARA_EXEC_TABLE:
      supported = PARA_METHOD_RANGE == pControl->inputMethod || PARA_METHOD_METADATA == pControl->inputMethod;
      break;
    case PARA_EXEC_GROUP:
      supported = PARA_METHOD_HASH == pControl->inputMethod || PARA_METHOD_RANGE == pControl->inputMethod;
      break;
    case PARA_EXEC_TIME_RANGE:
    case PARA_EXEC_BLOCK_RANGE:
      // Both split the producer scan along one axis that is discovered at preprocess time.
      supported = PARA_METHOD_RANGE == pControl->inputMethod;
      break;
    case PARA_EXEC_EXCHANGE:
      supported = PARA_METHOD_HASH == pControl->inputMethod;
      break;
    default:
      supported = false;
      break;
  }
  if (!supported) {
    planDebug("%s dimension and method do not combine, nodeType:%d dimension:%d method:%d", __func__,
              (int)nodeType((const SNode*)pNode), (int)pControl->inputType, (int)pControl->inputMethod);
  }
  return supported;
}

static EOutputDimType planOutputDimFromInput(EParaExecInput inputType) {
  switch (inputType) {
    case PARA_EXEC_TABLE:
      return OUTPUT_DIM_TABLE;
    case PARA_EXEC_GROUP:
      return OUTPUT_DIM_TAG;
    case PARA_EXEC_TIME_RANGE:
    case PARA_EXEC_BLOCK_RANGE:
    case PARA_EXEC_EXCHANGE:
      return OUTPUT_DIM_COLUMN;
    default:
      return OUTPUT_DIM_NONE;
  }
}

static void planSetProducerOutputDim(SParaExecDesc* pProducer) {
  if (NULL == pProducer) {
    return;
  }
  pProducer->outputDimValid = true;
  pProducer->outputDim.numColumns = 0;
  if (OUTPUT_SHARD_NONE == pProducer->outputMode) {
    pProducer->outputDim.type = OUTPUT_DIM_NONE;
  } else if (OUTPUT_SHARD_KEEP_INPUT == pProducer->outputMode) {
    pProducer->outputDim.type = planOutputDimFromInput(pProducer->inputType);
  } else {
    pProducer->outputDim.type = OUTPUT_DIM_COLUMN;
  }
}

static void planSetParentSuggest(SParaExecDesc* pProducer, const SParaExecDesc* pConsumer) {
  if (NULL == pProducer || NULL == pConsumer || !pConsumer->outputDimValid) {
    return;
  }
  pProducer->parentParaSuggest = pConsumer->outputDim;
  pProducer->parentParaSuggestValid = true;
}

static void planFillGroupKeyColumns(const SNodeList* pGroupKeys, SOutputDimSuggest* pDim) {
  pDim->numColumns = 0;
  if (NULL == pGroupKeys) {
    return;
  }
  SNode* pKey = NULL;
  FOREACH(pKey, pGroupKeys) {
    if (pDim->numColumns >= PARA_OUTPUT_DIM_MAX_COLUMNS) {
      break;
    }
    if (QUERY_NODE_COLUMN != nodeType(pKey)) {
      continue;
    }
    const SColumnNode* pCol = (const SColumnNode*)pKey;
    if (pCol->slotId < 0) {
      continue;
    }
    pDim->columns[pDim->numColumns++] = pCol->slotId;
  }
}

/*
 * Builds the planner-side parallel descriptor: input dimension/method, a structural output
 * dimension, and the producer/consumer topology. The final output shard mode is confirmed by
 * qworker preprocess (serverSelectOutputMode), using the output dimension and parent suggestion;
 * downstream modules must not independently reinterpret these fields.
 *
 * The descriptor starts from the node's cleared default (planClearParaControl ran) so planner
 * state that is owned elsewhere -- local-merge attributes in particular -- survives untouched.
 */
static void planDecideParaExecDesc(SLogicNode* pNode, const SParaStaticControl* pControl,
                                   EParaRuleOperator operatorType, SParaExecDesc* pDesc) {
  *pDesc = pNode->paraPlan.para;
  pDesc->enabled = true;
  pDesc->force = pControl->force;
  pDesc->inputType = pControl->inputType;
  pDesc->inputMethod = pControl->inputMethod;
  /*
   * The client writes the request verbatim. The executing node decides whether a hint exceeds its
   * query-worker limit and, if so, falls back to the no-hint request; the planner must not silently
   * rewrite the user's value with a client-side configuration.
   */
  pDesc->maxParaCount = TMAX(pControl->maxParaCount, 1);
  pDesc->allowAdjust = pControl->allowAdjust;
  pDesc->forceDownstreamSameNode = pControl->forceDownstreamSameNode;
  pDesc->outputMode = pControl->outputMode;
  pDesc->fetchMode = pControl->fetchMode;
  pDesc->durationDimension = pControl->durationDimension;
  pDesc->fileSetDimension = pControl->fileSetDimension;
  pDesc->fileDurationMs = 0;
  pDesc->outputDimValid = true;
  pDesc->outputDim.type = planOutputDimFromInput(pDesc->inputType);
  pDesc->outputDim.numColumns = 0;
  pDesc->parentParaSuggestValid = false;

  /*
   * Partition always consumes by hash and republishes by group key: the partition operator
   * reshapes rows, so k-way ranges of its input cannot be concatenated into its output. The
   * user's dimension and method are overridden rather than rejected.
   */
  if (QUERY_NODE_LOGIC_PLAN_PARTITION == nodeType((const SNode*)pNode)) {
    pDesc->inputType = PARA_EXEC_EXCHANGE;
    pDesc->inputMethod = PARA_METHOD_HASH;
    pDesc->outputMode = OUTPUT_SHARD_HASH_GROUP;
    pDesc->outputDim.type = OUTPUT_DIM_COLUMN;
    pDesc->outputDimValid = true;
    pDesc->fetchMode = PARA_FETCH_CONCURRENT;
    pDesc->pGroupKeySlots = NULL;
    // durationDimension describes the producer's input split, not this exchange consumer.
    pDesc->durationDimension = false;
    pDesc->fileSetDimension = false;
    return;
  }

  /*
   * A distributable aggregate is parallelised by making the aggregate itself an exchange
   * consumer fed by one aggregate producer. The producer's descriptor (TABLE/RANGE/HASH_GROUP)
   * is a mechanical projection of this one and is applied by the rewrite that builds the
   * producer subplan.
   *
   * A grouped aggregate keeps hash-grouped output: downstream consumers may fetch one shard per
   * group range. A global aggregate has exactly one group, so its final aggregate must be a
   * single-mouth merge of every producer shard; publishing output shards would split that one
   * result across consumers. NONE expresses the single-mouth boundary.
   */
  if (PARA_RULE_OPERATOR_AGGREGATE == operatorType &&
      QUERY_NODE_LOGIC_PLAN_AGG == nodeType((const SNode*)pNode)) {
    const SAggLogicNode* pAgg = (const SAggLogicNode*)pNode;
    bool                 hasGroupKeys = NULL != pAgg->pGroupKeys && LIST_LENGTH(pAgg->pGroupKeys) > 0;
    pDesc->inputType = PARA_EXEC_EXCHANGE;
    pDesc->inputMethod = PARA_METHOD_HASH;
    pDesc->outputMode = hasGroupKeys ? OUTPUT_SHARD_HASH_GROUP : OUTPUT_SHARD_NONE;
    pDesc->outputDim.type = hasGroupKeys ? OUTPUT_DIM_COLUMN : OUTPUT_DIM_NONE;
    pDesc->outputDimValid = true;
    if (hasGroupKeys) {
      planFillGroupKeyColumns(pAgg->pGroupKeys, &pDesc->outputDim);
    }
    pDesc->pGroupKeySlots = NULL;
    // durationDimension describes the producer's input split, not this exchange consumer.
    pDesc->durationDimension = false;
    pDesc->fileSetDimension = false;
    if (!hasGroupKeys && PARA_FETCH_ORDERED == pDesc->fetchMode) {
      pDesc->fetchMode = PARA_FETCH_CONCURRENT;
    }
  }

  /*
   * A global sort is a mandatory two-phase cut: each producer sorts its own input shard, and the
   * final sort consumes every published shard as one single-mouth input. The final stage must not
   * publish output shards: its result is one globally ordered stream.
   */
  if (PARA_RULE_OPERATOR_SORT == operatorType &&
      QUERY_NODE_LOGIC_PLAN_SORT == nodeType((const SNode*)pNode)) {
    pDesc->inputType = PARA_EXEC_EXCHANGE;
    pDesc->inputMethod = PARA_METHOD_HASH;
    pDesc->outputMode = OUTPUT_SHARD_NONE;
    pDesc->outputDim.type = OUTPUT_DIM_NONE;
    pDesc->outputDimValid = true;
    pDesc->fetchMode = PARA_FETCH_CONCURRENT;
    pDesc->pGroupKeySlots = NULL;
    // durationDimension describes the producer's input split, not this exchange consumer.
    pDesc->durationDimension = false;
    pDesc->fileSetDimension = false;
  }

  /*
   * An interval window is parallelised as a partial window per producer plus one final merge
   * window fed by an ordered merge of every published shard. The merge must see all shards in
   * one task, so the consumer publishes no shards.
   */
  if ((PARA_RULE_OPERATOR_WINDOW == operatorType || PARA_RULE_OPERATOR_INTERVAL == operatorType) &&
      QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType((const SNode*)pNode) &&
      WINDOW_TYPE_EXTERNAL != ((const SWindowLogicNode*)pNode)->winType) {
    pDesc->inputType = PARA_EXEC_EXCHANGE;
    pDesc->inputMethod = PARA_METHOD_HASH;
    pDesc->outputMode = OUTPUT_SHARD_NONE;
    pDesc->outputDim.type = OUTPUT_DIM_NONE;
    pDesc->outputDim.numColumns = 0;
    pDesc->fetchMode = PARA_FETCH_CONCURRENT;
    pDesc->pGroupKeySlots = NULL;
    // durationDimension describes the producer's input split, not this exchange consumer.
    pDesc->durationDimension = false;
    pDesc->fileSetDimension = false;
  }

  /*
   * A scan cut has no row-key partition expression for a static route.  Asking the
   * scan producer to publish STATIC_ROUTE shards would make the sharder broadcast
   * each row to every output shard (the output dimension carries no columns),
   * duplicating the result; HASH_GROUP would need a group-key slot the scan
   * descriptor does not carry.  Keep the producer's natural input shards
   * instead; the requested input dimension still takes effect.
   */
  if (PARA_RULE_OPERATOR_SCAN == operatorType &&
      (OUTPUT_SHARD_STATIC_ROUTE == pDesc->outputMode || OUTPUT_SHARD_HASH_GROUP == pDesc->outputMode)) {
    pDesc->outputMode = OUTPUT_SHARD_KEEP_INPUT;
  }

  /*
   * A hash join can be fanned out when both inputs publish the same co-partitioned shard set:
   * each join consumer takes shard i from both exchanges. KEEP_INPUT is the join stage's output:
   * one output shard per join consumer, and the dispatcher sink of an exchange contract merges
   * them into the single result stream. The rewrite falls back to OUTPUT_SHARD_NONE when the join
   * keys cannot be hashed by the sharder (expression keys or different types), in which case the
   * join stays a single final stage.
   */
  if (PARA_RULE_OPERATOR_JOIN == operatorType &&
      QUERY_NODE_LOGIC_PLAN_JOIN == nodeType((const SNode*)pNode)) {
    pDesc->inputType = PARA_EXEC_EXCHANGE;
    pDesc->inputMethod = PARA_METHOD_HASH;
    pDesc->outputMode = OUTPUT_SHARD_KEEP_INPUT;
    pDesc->outputDim.type = OUTPUT_DIM_COLUMN;
    pDesc->outputDim.numColumns = 0;
    pDesc->fetchMode = PARA_FETCH_CONCURRENT;
    pDesc->pGroupKeySlots = NULL;
    // durationDimension describes the producer inputs, not this exchange consumer.
    pDesc->durationDimension = false;
    pDesc->fileSetDimension = false;
  }
}

/*
 * The one derivation of an exchange's pull contract from the producer descriptor.
 *
 * Every field is a projection of what the stage already decided: whether shards are required,
 * whether the consumer may keep or static-route an input, whether it may adjust and how it fetches.
 * The split calls this when it builds an exchange for a parallel producer; the parallel stage
 * calls it when it builds the exchange for a parallel aggregate. Neither decides anything here.
 */
void planBuildExchangeParaContract(const SParaExecDesc* pProducer, SExchangeParaContract* pContract) {
  if (NULL == pProducer || NULL == pContract) {
    return;
  }
  pContract->para = *pProducer;
  /* Exchange contracts carry the shard geometry only; the owning node keeps its bounds. */
  pContract->para.pRangeBounds = NULL;
  pContract->para.pRangeBoundsOwned = false;
  /* The exchange contract describes the upstream shards; the server-select hint stays local. */
  pContract->para.serverSelectDimension = false;
  pContract->para.serverSelectOutputMode = false;
  pContract->outputShardRequired = OUTPUT_SHARD_NONE != pProducer->outputMode;
  pContract->outputShardCanKeepInput = OUTPUT_SHARD_KEEP_INPUT == pProducer->outputMode;
  pContract->outputShardCanStaticRoute = OUTPUT_SHARD_STATIC_ROUTE == pProducer->outputMode;
  pContract->dynamicAdjustAllowed = pProducer->allowAdjust;
  pContract->exchangeFetchConcurrent = PARA_FETCH_CONCURRENT == pProducer->fetchMode;
  pContract->exchangeFetchOrdered = PARA_FETCH_ORDERED == pProducer->fetchMode;
}

/*
 * Keep the input dimension the aggregate rewrite must use for its producer. The consumer
 * descriptor is EXCHANGE/HASH in all cases, so the chosen dimension would otherwise be lost.
 * Only TABLE and TIME_RANGE are producer-splittable today; other dimensions fall back to TABLE
 * when the rewrite builds the producer.
 */
static void planRecordParaProducerInput(SLogicNode* pNode, EParaRuleOperator operatorType,
                                       const SParaStaticControl* pControl) {
  if (NULL == pNode || NULL == pControl ||
      ((PARA_RULE_OPERATOR_AGGREGATE != operatorType || QUERY_NODE_LOGIC_PLAN_AGG != nodeType((const SNode*)pNode)) &&
       (PARA_RULE_OPERATOR_SORT != operatorType || QUERY_NODE_LOGIC_PLAN_SORT != nodeType((const SNode*)pNode)) &&
       (PARA_RULE_OPERATOR_JOIN != operatorType || QUERY_NODE_LOGIC_PLAN_JOIN != nodeType((const SNode*)pNode)) &&
       ((PARA_RULE_OPERATOR_WINDOW != operatorType && PARA_RULE_OPERATOR_INTERVAL != operatorType) ||
        QUERY_NODE_LOGIC_PLAN_WINDOW != nodeType((const SNode*)pNode)) &&
       (PARA_RULE_OPERATOR_PARTITION != operatorType ||
        QUERY_NODE_LOGIC_PLAN_PARTITION != nodeType((const SNode*)pNode)))) {
    return;
  }
  pNode->paraPlan.producerInputType = pControl->inputType;
  pNode->paraPlan.producerInputMethod = pControl->inputMethod;
  pNode->paraPlan.producerDurationDimension = pControl->durationDimension;
  pNode->paraPlan.producerFileSetDimension = pControl->fileSetDimension;
}

/*
 * A scan rule over a virtual stable is not the table-slice shortcut the table-local guard
 * describes: the virtual scan has no plan-time table list, and the DQC above it owns the runtime
 * child list. The contract is therefore recorded on the virtual scan and the scan rewrite moves
 * it onto that DQC, which becomes a dynamic producer fragment of its own.
 */
static bool planScanControlUsesVstableProducer(const SLogicNode* pNode, EParaRuleOperator operatorType) {
  if (PARA_RULE_OPERATOR_SCAN != operatorType || NULL == pNode ||
      QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN != nodeType((const SNode*)pNode) ||
      !planVirtualScanIsStable((const SVirtualScanLogicNode*)pNode)) {
    return false;
  }
  return NULL != pNode->pParent &&
         QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL == nodeType((const SNode*)pNode->pParent) &&
         planScanConsumerIsShardSafe(pNode);
}

static void planApplyParaControlToNode(SLogicNode* pNode, const SParaControlRules* pRules, bool ancestorHasLimit) {
  if (NULL == pNode || NULL == pRules) {
    return;
  }

  planClearParaControl(pNode);
  if (!pRules->disabled) {
    const SParaStaticControl* pControl = &pRules->defaultControl;
    const SParaOperatorRule*  pMatchedRule = NULL;
    EParaRuleOperator         operatorType = PARA_RULE_OPERATOR_SCAN;
    bool                      matched = !pRules->hasPositionRules;
    bool                      split = false;
    bool                      shuffleFirst = false;
    bool                      rangeShuffleFirst = false;
    if (pRules->hasPositionRules && NULL != pRules->pRules) {
      for (int32_t i = 0; i < taosArrayGetSize(pRules->pRules); ++i) {
        const SParaOperatorRule* pRule = taosArrayGet(pRules->pRules, i);
        if (planNodeMatchesParaRule(pNode, pRule)) {
          pControl = &pRule->control;
          pMatchedRule = pRule;
          operatorType = pRule->operatorType;
          split = pRule->split;
          /*
           * A grouped aggregate rule that spells its output as group_hash asks for the
           * shuffle-first shape: raw rows are routed to the aggregate consumers by group key
           * instead of every producer building mergeable partial states. It is the explicit
           * alternative to the default two-phase partial aggregate, which bounds the group
           * table per producer and flushes it in batches.
           */
          shuffleFirst = pRule->specified.hasOutputMode &&
                         OUTPUT_SHARD_HASH_GROUP == pRule->specified.outputMode;
          /*
           * key_range asks for the value-range routing of the same shuffle-first shape: each raw
           * row goes to the consumer whose key interval contains its group key, so the consumer
           * aggregates are final (no merge) and the producer never builds partial group states.
           */
          rangeShuffleFirst = pRule->specified.hasOutputMode &&
                              OUTPUT_SHARD_RANGE == pRule->specified.outputMode;
          matched = true;
          break;
        }
      }
    }
    // The matched operator rule owns the split request; the rewrite for that operator reads it.
    pNode->paraPlan.splitFromInput = matched && split;
    pNode->paraPlan.shuffleFirst = matched && PARA_RULE_OPERATOR_AGGREGATE == operatorType && shuffleFirst;
    pNode->paraPlan.rangeShuffleFirst =
        matched && PARA_RULE_OPERATOR_AGGREGATE == operatorType && rangeShuffleFirst;
    pNode->paraPlan.ruleSpecifiedAggregate =
        pRules->hasPositionRules && matched && PARA_RULE_OPERATOR_AGGREGATE == operatorType;
    /*
     * The rule's generic option string is planner input, not a grammar element: carry it onto
     * the node so the rewrite that consumes the rule (today the value-range aggregate) can read
     * ad-hoc geometry such as an explicit domain or boundary set.
     */
    if (matched && NULL != pMatchedRule && pMatchedRule->specified.hasOptionText) {
      planParseRangeHintOptionText(pMatchedRule->specified.optionText, &pNode->paraPlan);
    }
    /*
     * An INTERVAL window is always merged from time-ordered partial windows: the producer must
     * split the input into contiguous time ranges.  HASH/METADATA are not alternative interval
     * partitions (forcing them through would reject the stage rule and leave the scan cut alone
     * underneath a serial window); accept them as aliases for RANGE instead of building that
     * degenerate plan.
     */
    SParaStaticControl normalizedControl;
    const SParaStaticControl* pEffectiveControl = pControl;
    if (matched && NULL != pControl &&
        (PARA_RULE_OPERATOR_INTERVAL == operatorType ||
         (PARA_RULE_OPERATOR_WINDOW == operatorType && QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType((SNode*)pNode) &&
          WINDOW_TYPE_INTERVAL == ((const SWindowLogicNode*)pNode)->winType)) &&
        PARA_METHOD_RANGE != pControl->inputMethod) {
      normalizedControl = *pControl;
      normalizedControl.inputMethod = PARA_METHOD_RANGE;
      pEffectiveControl = &normalizedControl;
    }
    if (matched && planCanApplyParaControl(pNode, pEffectiveControl, operatorType, ancestorHasLimit)) {
      if (PARA_RULE_OPERATOR_WINDOW == operatorType && PARA_EXEC_TIME_RANGE == pEffectiveControl->inputType &&
          QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType((const SNode*)pNode) &&
          WINDOW_TYPE_EXTERNAL == ((const SWindowLogicNode*)pNode)->winType) {
        planExtWindowDropOrderSort(pNode);
      }
      /*
       * A scan rule needs a boundary it can hand its shards to. The row-wise case keeps the
       * whole-subplan clone; a non-row-wise consumer needs the scan cut with an exchange, which
       * the rewrite below only builds where no table-merge plan already owns the channels.
       */
      if (PARA_RULE_OPERATOR_SCAN == operatorType && !planParaOutputStaysTableLocal(pNode) &&
          !planScanControlUsesVstableProducer(pNode, operatorType) &&
          !planParaScanSupportsExchangeCut(pNode)) {
        planDebug("%s keep the single-task plan: the operator above the scan has no exchange boundary, node:%p",
                  __func__, pNode);
      } else {
        SParaExecDesc desc = {0};
        planDecideParaExecDesc(pNode, pEffectiveControl, operatorType, &desc);
        pNode->paraPlan.para = desc;
        planRecordParaProducerInput(pNode, operatorType, pEffectiveControl);
        planDebug("%s decided para: nodeType:%d rule:%d ordinal:%d input:%d method:%d count:%d output:%d fetch:%d",
                  __func__, (int)nodeType((SNode*)pNode), (int)operatorType,
                  pNode->paraPlan.operatorIdentity.ordinal, (int)desc.inputType, (int)desc.inputMethod,
                  desc.maxParaCount, (int)desc.outputMode, (int)desc.fetchMode);
      }
    } else if (matched) {
      planDebug("%s rule matched but is not applicable: nodeType:%d rule:%d ordinal:%d assigned:%d",
                __func__, (int)nodeType((SNode*)pNode), (int)operatorType,
                pNode->paraPlan.operatorIdentity.ordinal, (int)pNode->paraPlan.operatorIdentity.assigned);
    }
  }
}

/*
 * A stage rule whose stage cannot be split still leaves the scan below it parallelisable: the
 * primitive rows merge through an exchange and the stage consumes the merged stream in one
 * task. The fallback applies the same request to the single scan under the stage instead of
 * dropping it. Order-sensitive consumers only take it when a Sort already feeds them.
 */
static bool planParaStageRuleIsOrderSensitive(EParaRuleOperator operatorType) {
  return PARA_RULE_OPERATOR_WINDOW == operatorType || PARA_RULE_OPERATOR_INTERVAL == operatorType;
}

static void planFindSingleScanBelow(const SLogicNode* pNode, SLogicNode** ppScan, int32_t* pCount,
                                    bool* pSortSeen) {
  if (NULL == pNode || NULL == ppScan || NULL == pCount || NULL == pSortSeen) {
    return;
  }
  ENodeType type = nodeType((const SNode*)pNode);
  if (QUERY_NODE_LOGIC_PLAN_SORT == type) {
    *pSortSeen = true;
  } else if (QUERY_NODE_LOGIC_PLAN_SCAN == type) {
    if (!((const SScanLogicNode*)pNode)->virtualStableScan) {
      ++(*pCount);
      *ppScan = (SLogicNode*)pNode;
    }
    return;
  } else if (QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == type) {
    if (planVirtualScanIsStable((const SVirtualScanLogicNode*)pNode)) {
      ++(*pCount);
      *ppScan = (SLogicNode*)pNode;
    }
    return;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    planFindSingleScanBelow((const SLogicNode*)pChild, ppScan, pCount, pSortSeen);
  }
}

static bool planMatchParaControlForNode(const SLogicNode* pNode, const SParaControlRules* pRules,
                                        const SParaStaticControl** ppControl, EParaRuleOperator* pOperatorType) {
  if (NULL == pNode || NULL == pRules || pRules->disabled) {
    return false;
  }
  const SParaStaticControl* pControl = &pRules->defaultControl;
  EParaRuleOperator         operatorType = PARA_RULE_OPERATOR_SCAN;
  bool                      matched = !pRules->hasPositionRules;
  if (pRules->hasPositionRules && NULL != pRules->pRules) {
    matched = false;
    for (int32_t i = 0; i < taosArrayGetSize(pRules->pRules); ++i) {
      const SParaOperatorRule* pRule = taosArrayGet(pRules->pRules, i);
      if (planNodeMatchesParaRule(pNode, pRule)) {
        pControl = &pRule->control;
        operatorType = pRule->operatorType;
        matched = true;
        break;
      }
    }
  }
  if (!matched) {
    return false;
  }
  *ppControl = pControl;
  *pOperatorType = operatorType;
  return true;
}

static void planApplyScanFallbackToStage(SLogicNode* pNode, const SParaControlRules* pRules,
                                         bool ancestorHasLimit) {
  if (NULL == pNode || NULL == pRules) {
    return;
  }
  const SParaStaticControl* pControl = NULL;
  EParaRuleOperator         operatorType = PARA_RULE_OPERATOR_SCAN;
  if (!planMatchParaControlForNode(pNode, pRules, &pControl, &operatorType) || NULL == pControl ||
      !pControl->enabled || pControl->maxParaCount <= 0) {
    return;
  }
  if (PARA_RULE_OPERATOR_AGGREGATE != operatorType && PARA_RULE_OPERATOR_SORT != operatorType &&
      PARA_RULE_OPERATOR_WINDOW != operatorType && PARA_RULE_OPERATOR_INTERVAL != operatorType &&
      PARA_RULE_OPERATOR_PARTITION != operatorType) {
    return;
  }
  /* The stage rewrite handled this rule; do not touch its producer. */
  if (pNode->paraPlan.para.enabled) {
    return;
  }
  SLogicNode* pScan = NULL;
  int32_t     scanCount = 0;
  bool        sortSeen = false;
  SNode*      pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    planFindSingleScanBelow((const SLogicNode*)pChild, &pScan, &scanCount, &sortSeen);
  }
  if (1 != scanCount || NULL == pScan || pScan->paraPlan.para.enabled) {
    return;
  }
  /* The descriptor is only useful where the scan has a shard boundary it can publish to. */
  bool isVirtualStableScan = QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == nodeType((const SNode*)pScan);
  if (!planParaOutputStaysTableLocal(pScan) &&
      !(isVirtualStableScan && planScanControlUsesVstableProducer(pScan, PARA_RULE_OPERATOR_SCAN)) &&
      !planParaScanSupportsExchangeCut(pScan)) {
    planDebug("%s no scan fallback: the input scan has no exchange boundary, scan:%p", __func__, pScan);
    return;
  }
  if (planParaStageRuleIsOrderSensitive(operatorType) && !sortSeen &&
      pNode->requireDataOrder > DATA_ORDER_LEVEL_IN_BLOCK) {
    planDebug("%s no scan fallback: the window consumer has no Sort between it and the scan, node:%p",
              __func__, pNode);
    return;
  }
  bool isVirtualStable = QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == nodeType((const SNode*)pScan);
  bool nativeSingle = !isVirtualStable && QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pScan) &&
                      (TSDB_NORMAL_TABLE == ((const SScanLogicNode*)pScan)->tableType ||
                       TSDB_CHILD_TABLE == ((const SScanLogicNode*)pScan)->tableType);
  EParaExecInput inputType = pControl->inputType;
  bool           duration = false;
  bool           fileSet = false;
  bool           tableFallback = false;
  if (isVirtualStable) {
    /*
     * The virtual-stable DQC only has one producer shape (TABLE, METADATA): its children exist
     * at run time and it derives each shard's child subset itself. The table spellings and the
     * time/file spellings (which the rewrite would project onto TABLE anyway) are normalised to
     * that shape; dimensions the virtual stable does not offer (group/block) stay rejected.
     */
    if (PARA_EXEC_TABLE != inputType && PARA_EXEC_TIME_RANGE != inputType) {
      planDebug("%s no scan fallback: a virtual stable does not offer input:%d, scan:%p", __func__,
                (int)inputType, pScan);
      return;
    }
    inputType = PARA_EXEC_TABLE;
  } else if (PARA_EXEC_TABLE == inputType) {
    if (nativeSingle) {
      /* A single table has no table list to slice; its duration windows are the structural axis. */
      inputType = PARA_EXEC_TIME_RANGE;
      duration = true;
      tableFallback = true;
    }
  } else if (PARA_EXEC_TIME_RANGE == inputType) {
    duration = pControl->durationDimension;
    fileSet = pControl->fileSetDimension;
  } else {
    return;
  }
  SParaStaticControl scanControl = *pControl;
  scanControl.inputType = inputType;
  scanControl.inputMethod = PARA_METHOD_RANGE;
  scanControl.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  scanControl.allowAdjust = false;
  scanControl.durationDimension = duration;
  scanControl.fileSetDimension = fileSet;
  /*
   * A one-shard request asks for exactly the serial execution the stage keeps when its own
   * rewrite is unavailable; cutting the scan for it only adds a single-shard exchange (and a
   * federated scan under an aggregate rejects that plan).
   */
  if (scanControl.maxParaCount <= 1) {
    planDebug("%s no scan fallback: the stage rule requests a single shard, node:%p", __func__, pNode);
    return;
  }
  /*
   * The same applicability rules the direct scan rule would face: notably a federated scan only
   * owns the TIME domain (no table list, no remote file set), so a table spelling must not be
   * handed to it just because the stage rule carried it.
   */
  if (!planCanApplyParaControl(pScan, &scanControl, PARA_RULE_OPERATOR_SCAN, ancestorHasLimit)) {
    planDebug("%s no scan fallback: the derived scan control is not applicable, scan:%p input:%d duration:%d "
              "fileSet:%d", __func__, pScan, (int)inputType, (int)duration, (int)fileSet);
    return;
  }
  SParaExecDesc desc = {0};
  planDecideParaExecDesc(pScan, &scanControl, PARA_RULE_OPERATOR_SCAN, &desc);
  if (tableFallback) {
    /*
     * A TABLE spelling on one ordinary table falls back to the table's own file-window axis.
     * Mark it as a structural planner fallback so the executing node keeps this candidate even
     * when the block-count rule would reject an explicit DURATION request on the same table.
     */
    desc.serverSelectDimension = true;
    desc.serverSelectOutputMode = false;
  }
  pScan->paraPlan.para = desc;
  planDebug("%s stage rule:%d left a serial stage, shard its input scan instead, stage:%p scan:%p "
            "input:%d count:%d",
            __func__, (int)operatorType, pNode, pScan, (int)desc.inputType, desc.maxParaCount);
}

static void planApplyParaControlImpl(SLogicNode* pNode, const SParaControlRules* pRules, bool ancestorHasLimit) {
  if (NULL == pNode || NULL == pRules) {
    return;
  }
  planApplyParaControlToNode(pNode, pRules, ancestorHasLimit);
  bool childHasLimit = ancestorHasLimit || NULL != pNode->pLimit || NULL != pNode->pSlimit;
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    planApplyParaControlImpl((SLogicNode*)pChild, pRules, childHasLimit);
  }
  /*
   * Post-order: every child has already been visited (and cleared by its own rule match), so a
   * fallback contract written here survives the scan's own visit.
   */
  planApplyScanFallbackToStage(pNode, pRules, ancestorHasLimit);
}

static void planApplyParaControlForSubplan(SLogicSubplan* pSubplan, const SParaControlRules* pRules) {
  if (NULL == pSubplan) {
    return;
  }
  planApplyParaControlImpl(pSubplan->pNode, pRules, false);
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    planApplyParaControlForSubplan((SLogicSubplan*)pChild, pRules);
  }
}

static int32_t planCollectLogicNodes(SLogicNode* pNode, SHashObj* pNodes) {
  if (NULL == pNode) {
    return TSDB_CODE_SUCCESS;
  }
  int8_t  exists = 1;
  int32_t code = taosHashPut(pNodes, &pNode, sizeof(pNode), &exists, sizeof(exists));
  if (TSDB_CODE_SUCCESS != code) {
    planError("%s failed to snapshot logic node:%p, code:%s", __func__, pNode, tstrerror(code));
    return code;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    code = planCollectLogicNodes((SLogicNode*)pChild, pNodes);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t planCollectSubplanLogicNodes(SLogicSubplan* pSubplan, SHashObj* pNodes) {
  if (NULL == pSubplan) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t code = planCollectLogicNodes(pSubplan->pNode, pNodes);
  SNode*  pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    if (TSDB_CODE_SUCCESS == code) {
      code = planCollectSubplanLogicNodes((SLogicSubplan*)pChild, pNodes);
    }
  }
  return code;
}

static int32_t planCollectAddedLogicNodes(SLogicNode* pNode, SHashObj* pBefore, SHashObj* pVisited, SArray* pAdded) {
  if (NULL == pNode) {
    return TSDB_CODE_SUCCESS;
  }
  int8_t  exists = 1;
  int32_t code = TSDB_CODE_SUCCESS;
  if (NULL == taosHashGet(pVisited, &pNode, sizeof(pNode))) {
    code = taosHashPut(pVisited, &pNode, sizeof(pNode), &exists, sizeof(exists));
    if (TSDB_CODE_SUCCESS != code) {
      planError("%s failed to mark added-node snapshot:%p, code:%s", __func__, pNode, tstrerror(code));
      return code;
    }
    if (NULL == taosHashGet(pBefore, &pNode, sizeof(pNode)) && NULL == taosArrayPush(pAdded, &pNode)) {
      planError("%s failed to append added logic node:%p, code:%s", __func__, pNode, tstrerror(terrno));
      return terrno;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    code = planCollectAddedLogicNodes((SLogicNode*)pChild, pBefore, pVisited, pAdded);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t planCollectAddedSubplanLogicNodes(SLogicSubplan* pSubplan, SHashObj* pBefore, SHashObj* pVisited,
                                                 SArray* pAdded) {
  if (NULL == pSubplan) {
    return TSDB_CODE_SUCCESS;
  }
  int32_t code = planCollectAddedLogicNodes(pSubplan->pNode, pBefore, pVisited, pAdded);
  SNode*  pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    if (TSDB_CODE_SUCCESS == code) {
      code = planCollectAddedSubplanLogicNodes((SLogicSubplan*)pChild, pBefore, pVisited, pAdded);
    }
  }
  return code;
}

/*
 * The parallel topology rewrite (the stage's S4).
 *
 * A distributable group aggregate is parallelised as one scan producer and a group of exchange
 * consumers: the aggregate becomes the consumer, its input subtree becomes the producer subplan,
 * and the exchange in between carries the producer contract. The stage performs the rewrite
 * itself, before the generic split, so the split never has to know what a parallel plan looks
 * like; it only keeps splitting vgroups, readers and partial aggregates as it always did.
 *
 * The producer descriptor is a mechanical projection of the consumer's: the stage decided the
 * consumer side (EXCHANGE/HASH/HASH_GROUP) in planDecideParaExecDesc(), and the producer is the
 * one shape that can feed it (TABLE/RANGE/HASH_GROUP). The aggregate is marked splitDone so the
 * generic rules leave the new topology alone, and the producer subplan carries the stable-split
 * flag so it is not peeled a second time.
 */
typedef struct SPlanParaRewriteTarget {
  SLogicSubplan* pSubplan;
  SLogicNode*    pAgg;
} SPlanParaRewriteTarget;

static bool planParaNodeIsAggConsumer(const SLogicNode* pNode) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_AGG != nodeType((const SNode*)pNode) ||
      !pNode->paraPlan.para.enabled || pNode->splitDone) {
    return false;
  }
  const SAggLogicNode* pAgg = (const SAggLogicNode*)pNode;
  if (PARA_EXEC_EXCHANGE != pNode->paraPlan.para.inputType) {
    return false;
  }
  bool hasGroupKeys = NULL != pAgg->pGroupKeys && LIST_LENGTH(pAgg->pGroupKeys) > 0;
  if (hasGroupKeys) {
    return OUTPUT_SHARD_HASH_GROUP == pNode->paraPlan.para.outputMode;
  }
  // A global aggregate's final stage is a single-mouth merge: no output shards, every producer
  // shard feeds the same final aggregate.
  return OUTPUT_SHARD_NONE == pNode->paraPlan.para.outputMode;
}

static SLogicNode* planFindParaAggConsumerInNode(SLogicNode* pNode) {
  if (planParaNodeIsAggConsumer(pNode)) {
    return pNode;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    SLogicNode* pFound = planFindParaAggConsumerInNode((SLogicNode*)pChild);
    if (NULL != pFound) {
      return pFound;
    }
  }
  return NULL;
}

static bool planFindParaAggConsumer(SLogicSubplan* pSubplan, SPlanParaRewriteTarget* pTarget) {
  if (NULL == pSubplan) {
    return false;
  }
  SLogicNode* pAgg = planFindParaAggConsumerInNode(pSubplan->pNode);
  if (NULL != pAgg) {
    pTarget->pSubplan = pSubplan;
    pTarget->pAgg = pAgg;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    if (planFindParaAggConsumer((SLogicSubplan*)pChild, pTarget)) {
      return true;
    }
  }
  return false;
}

/*
 * A finite limit inside the producer fragment is applied once per producer, not once per query.
 * That is the wrong result for a row limit above an aggregate, and it also hides the fact that
 * the split stage would normally have kept the limit above the merge. Log the shape here so a
 * plan that carries a pushed-down limit can be diagnosed from the plan log alone.
 */
static bool planParaSubtreeHasLimit(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (NULL != pNode->pLimit || NULL != pNode->pSlimit) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planParaSubtreeHasLimit((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

/*
 * UNION ALL and UNION DISTINCT are logic nodes with several children (a multi-input projection and
 * a multi-input aggregate). The stage fragment is generated whole and the generic split skips it,
 * so a cut whose producer would contain such a node builds a fragment the splitter can never turn
 * into an exchange. Keep those cuts serial until the stage owns the set-op boundary itself.
 */
static bool planParaSubtreeHasSetOp(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  ENodeType type = nodeType((const SNode*)pNode);
  if ((QUERY_NODE_LOGIC_PLAN_PROJECT == type || QUERY_NODE_LOGIC_PLAN_AGG == type) &&
      LIST_LENGTH(pNode->pChildren) > 1) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planParaSubtreeHasSetOp((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static int32_t planParaTaskCap(void) {
  /*
   * The client only carries the user/config request. The final per-task concurrency is decided by
   * the executing node in qworker from its own query worker threads; a client-side thread count
   * must not constrain the plan.
   */
  return TMAX(tsQueryParaMaxTaskCount, 1);
}

/*
 * Automatic cut decisions when no PARA_CONTROL hint is present and
 * queryParaAutoEnable is on. Only aggregates are considered in this milestone: they are a
 * mandatory two-phase cut once parallelised, their cardinality estimate is already propagated,
 * and enabling them does not depend on a user-written ordinal. The decision is deliberately
 * conservative: below targetRowsPerPara * cutMargin the serial plan stays, because the exchange
 * and task startup would dominate.
 */
typedef struct SPlanAutoParaCtx {
  SPlanContext* pPlanCxt;
  uint64_t      queryId;
  int32_t       selected;
} SPlanAutoParaCtx;

/*
 * The client only decides whether to emit a parallel *plan*; the actual concurrency is chosen by
 * preprocess from the snapshot's tables/files and clamped by admission. So there is no row
 * threshold here: a legal split is planned even when the estimate is the coarse default. The one
 * exception is a calibrated operator (manual EXPLAIN ANALYZE): measured work below the minimum
 * stage cost vetoes parallelism, because that measurement is the only trustworthy signal we have.
 */
static bool planAutoWorkIsEnough(SPlanAutoParaCtx* pCtx, int32_t opType, double rows) {
  /*
   * The client no longer predicts work from a cost cache or EXPLAIN calibration. It emits a
   * structurally legal parallel plan and lets the server choose the dimension, output mode and
   * final concurrency from its own metadata.
   */
  (void)pCtx;
  (void)opType;
  (void)rows;
  return true;
}

static double planAutoInputRows(const SPlanAutoParaCtx* pCtx, const SLogicNode* pNode) {
  (void)pCtx;
  (void)pNode;
  return 1.0;
}

static double planAutoInputBlocks(const SPlanAutoParaCtx* pCtx, const SLogicNode* pNode) {
  (void)pCtx;
  (void)pNode;
  return 1.0;
}

/* Exactly one native scan under a stage input; any other shape has no single scan to shard. */
static const SScanLogicNode* planAutoFindSingleScan(const SLogicNode* pNode, int32_t* pCount) {
  if (NULL == pNode || NULL == pCount) {
    return NULL;
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pNode)) {
    ++(*pCount);
    return (const SScanLogicNode*)pNode;
  }
  const SScanLogicNode* pFound = NULL;
  SNode*                pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    const SScanLogicNode* pScan = planAutoFindSingleScan((const SLogicNode*)pChild, pCount);
    if (NULL != pScan) {
      pFound = pScan;
    }
  }
  return pFound;
}

/*
 * GROUP shards slice the scan's immutable tag groups, which the executor only materialises when
 * the scan is group-ordered. A two-phase producer owns a partial aggregate, so the optimizer may
 * not have set that flag; the stage sets it here, but only when the scan really groups its tables
 * by tags. Anything else keeps the table dimension so preprocess is never asked for group offsets
 * that do not exist.
 */
static SScanLogicNode* planParaFindSingleScanMutable(SLogicNode* pNode, int32_t* pCount) {
  if (NULL == pNode || NULL == pCount) {
    return NULL;
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pNode)) {
    ++(*pCount);
    return (SScanLogicNode*)pNode;
  }
  SScanLogicNode* pFound = NULL;
  SNode*          pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    SScanLogicNode* pScan = planParaFindSingleScanMutable((SLogicNode*)pChild, pCount);
    if (NULL != pScan) {
      pFound = pScan;
    }
  }
  return pFound;
}

static bool planParaPrepareGroupOrderedInput(SLogicNode* pInput) {
  int32_t         scanCount = 0;
  SScanLogicNode* pScan = planParaFindSingleScanMutable(pInput, &scanCount);
  if (NULL == pScan || 1 != scanCount || NULL == pScan->pGroupTags || LIST_LENGTH(pScan->pGroupTags) <= 0) {
    return false;
  }
  pScan->groupSort = true;
  return true;
}

/*
 * Number of database duration windows a bounded scan can be split into. This is the planner-side
 * DURATION capacity: the planner knows the database duration, so the window count follows from
 * the scan predicate without touching the vnode. An unbounded upper side has no estimate.
 */
static bool planAutoDurationWindowCount(const SPlanContext* pPlanCxt, const SScanLogicNode* pScan, int32_t* pWindows) {
  if (NULL == pPlanCxt || NULL == pScan || NULL == pWindows || pPlanCxt->daysPerFile <= 0 ||
      SCAN_TYPE_TABLE != pScan->scanType) {
    return false;
  }
  TSKEY begin = pScan->scanRange.skey;
  TSKEY end = pScan->scanRange.ekey;
  if (end == INT64_MAX || end < begin) {
    return false;
  }
  if (begin < 0) {
    begin = 0;
  }
  if (end < begin) {
    return false;
  }
  int64_t factor = 1;
  for (uint8_t i = 0; i < pScan->node.precision && i < 6; ++i) {
    if (factor > INT64_MAX / 1000) {
      return false;
    }
    factor *= 1000;
  }
  /* daysPerFile is a positive int32 and the first factors fit in int64; only the final
   * multiplication can overflow. This test is portable to compilers without the GCC overflow
   * builtins (MSVC). */
  int64_t baseUnits = (int64_t)pPlanCxt->daysPerFile * 60 * 1000;
  if (baseUnits <= 0 || factor <= 0 || baseUnits > INT64_MAX / factor) {
    return false;
  }
  int64_t units = baseUnits * factor;
  int64_t windows = end / units - begin / units + 1;
  if (windows < 2) {
    return false;
  }
  *pWindows = windows > INT32_MAX ? INT32_MAX : (int32_t)windows;
  return true;
}

typedef struct {
  uint32_t allowedDimensions;
  int32_t  caps[PLAN_STAGE_DIM__COUNT];
} SPlanAutoProducerChoice;

/*
 * Producer dimensions a single-input two-phase stage may use. TABLE stays the default; DURATION
 * is added when the input has exactly one normal/child-table scan whose bounded time range holds
 * at least two duration windows. TABLE capacity is pinned to 1 for that shape because the query's
 * table list has a single entry.
 */
static void planAutoProducerDimensions(const SPlanContext* pPlanCxt, const SLogicNode* pInput,
                                       SPlanAutoProducerChoice* pChoice) {
  *pChoice = (SPlanAutoProducerChoice){.allowedDimensions = 1U << PLAN_STAGE_DIM_TABLE};
  if (NULL == pPlanCxt || NULL == pInput || NULL == pChoice) {
    return;
  }
  int32_t               scanCount = 0;
  const SScanLogicNode* pScan = planAutoFindSingleScan(pInput, &scanCount);
  if (planSubtreeHasVirtualScan(pInput)) {
    /*
     * An unrewritten virtual scan is resolved from metadata at execution time. It has
     * no fixed table list for the preprocess step to slice, so auto mode offers it no
     * producer dimension and leaves the stage serial. A vtable that was rewritten to
     * its source tables has no virtual scan left and keeps the normal native rules.
     */
    pChoice->allowedDimensions = 0;
    return;
  }
  if (NULL != pScan && 1 == scanCount && SCAN_TYPE_EXTERNAL == pScan->scanType) {
    /*
     * A federated scan has one remote table and no local vnode file set.  Its only
     * native shard axis is the timestamp range pushed into the remote SQL; the
     * preprocess step derives the real capacity from the scan range.  The FQ
     * optimizer keeps the local aggregate/sort/window when parallel is requested,
     * so this dimension has a real stage to feed.
     */
    pChoice->allowedDimensions |= 1U << PLAN_STAGE_DIM_TIME_RANGE;
    pChoice->caps[PLAN_STAGE_DIM_TABLE] = 1;
    return;
  }
  /*
   * DURATION slices one physical table by database duration windows. A supertable is
   * parallelised by its table list first: its children already provide the
   * natural shard key, and a duration-window split would mix groups on one vnode.
   * Single normal/child tables have no table-list capacity, so DURATION is
   * their only structural option.
   */
  bool durationPossible = NULL != pScan && 1 == scanCount && pPlanCxt->daysPerFile > 0 &&
                          SCAN_TYPE_TABLE == pScan->scanType &&
                          (TSDB_NORMAL_TABLE == pScan->tableType || TSDB_CHILD_TABLE == pScan->tableType);
  durationPossible = durationPossible && !planScanIsVirtualTable(pScan);
  if (durationPossible) {
    pChoice->allowedDimensions |= 1U << PLAN_STAGE_DIM_DURATION;
    /*
     * A bounded predicate tells how many duration windows exist; use it as the capacity estimate.
     * Without one the capacity stays unknown (candidateShards): preprocess derives the real
     * window count from the vnode's file sets, which is exactly the split it owns.
     */
    int32_t durationWindows = 0;
    if (planAutoDurationWindowCount(pPlanCxt, pScan, &durationWindows)) {
      pChoice->caps[PLAN_STAGE_DIM_DURATION] = durationWindows;
    }
    /*
     * Only pin TABLE to one shard when DURATION replaces it. Without DURATION the runtime table
     * count is unknown here, and preprocess caps by the actual table list.
     */
    if (TSDB_NORMAL_TABLE == pScan->tableType || TSDB_CHILD_TABLE == pScan->tableType) {
      pChoice->caps[PLAN_STAGE_DIM_TABLE] = 1;
    }
  }
  /*
   * A tag-grouped scan can also be sliced by its immutable tag groups. The count is derived by
   * preprocess from the table list, so the capacity stays unknown; the rewrite makes the scan
   * group-ordered and falls back to TABLE when the grouping is not materialisable.
   */
  if (NULL != pScan && 1 == scanCount && NULL != pScan->pGroupTags && LIST_LENGTH(pScan->pGroupTags) > 0) {
    pChoice->allowedDimensions |= 1U << PLAN_STAGE_DIM_GROUP;
  }
  /*
   * BLOCK_RANGE is not offered to the automatic selector: partitioning whole data blocks is only
   * safe while every shard enumerates the same blocks, and executor-level block enumeration is
   * not stable across independent readers (see the block-range note in the design document).
   * A user hint still selects the dimension, and preprocess serves it with one shard per task.
   */
}

/* The dimension the selector picked becomes the producer's input range type. */
static EParaExecInput planAutoDimensionInputType(EPlanStageDimension dimension) {
  switch (dimension) {
    case PLAN_STAGE_DIM_DURATION:
    case PLAN_STAGE_DIM_TIME_RANGE:
      return PARA_EXEC_TIME_RANGE;
    case PLAN_STAGE_DIM_BLOCK_RANGE:
      return PARA_EXEC_BLOCK_RANGE;
    default:
      return PARA_EXEC_TABLE;
  }
}

/* Shard count for one stage. The stage selector enumerates (dimension, output mode, shard count)
 * and includes startup and handoff in the comparison, so a very small stage does not pay for the
 * maximum parallel count just because the row formula says so. Callers pass the dimensions their
 * rewrite can actually honour plus per-dimension capacities (a single-table scan can make only
 * one TABLE shard, while its time axis may hold many DURATION windows). */
static int32_t planAutoChooseParas(SPlanAutoParaCtx* pCtx, uint32_t position, int32_t opType, double rows,
                                   double blocks, uint32_t allowedDimensions, uint32_t allowedOutputModes,
                                   const int32_t dimensionCaps[PLAN_STAGE_DIM__COUNT],
                                   EPlanStageDimension* pDimension) {
  /*
   * The client only chooses a structurally legal plan. It does not rank dimensions or count
   * shards: the executing node enumerates the candidates with its own metadata and picks the
   * final (dimension, output mode, N). DURATION stays the default for a single native table
   * because it is the only structurally distinct producer shape the rewrite can build today.
   */
  (void)pCtx;
  (void)position;
  (void)opType;
  (void)rows;
  (void)blocks;
  (void)allowedOutputModes;
  (void)dimensionCaps;
  if (0 == allowedDimensions) {
    return 0;
  }
  if (NULL != pDimension) {
    /*
     * GROUP is the server's decision: keep the client candidate TABLE so the node can choose
     * TABLE or GROUP from its snapshot. Without a group candidate, DURATION is the structural
     * default for a single native table.
     */
    if ((allowedDimensions & (1U << PLAN_STAGE_DIM_GROUP)) != 0) {
      *pDimension = PLAN_STAGE_DIM_TABLE;
    } else if ((allowedDimensions & (1U << PLAN_STAGE_DIM_TIME_RANGE)) != 0) {
      *pDimension = PLAN_STAGE_DIM_TIME_RANGE;
    } else {
      *pDimension = (allowedDimensions & (1U << PLAN_STAGE_DIM_DURATION)) != 0 ? PLAN_STAGE_DIM_DURATION
                                                                             : PLAN_STAGE_DIM_TABLE;
    }
  }
  return TMAX(tsQueryParaMaxTaskCount, 1);
}

static bool planScanPseudoColHasScalarExpr(const SScanLogicNode* pScan) {
  if (NULL == pScan || NULL == pScan->pScanPseudoCols) {
    return false;
  }
  SNode* pNode = NULL;
  FOREACH(pNode, pScan->pScanPseudoCols) {
    SNode* pExpr = pNode;
    if (QUERY_NODE_TARGET == nodeType(pExpr)) {
      pExpr = ((const STargetNode*)pExpr)->pExpr;
    }
    if (NULL == pExpr) {
      continue;
    }
    ENodeType type = nodeType(pExpr);
    if (QUERY_NODE_COLUMN == type) {
      continue;
    }
    if (QUERY_NODE_FUNCTION == type) {
      const SFunctionNode* pFunc = (const SFunctionNode*)pExpr;
      if (fmIsScanPseudoColumnFunc(pFunc->funcId) || fmIsGroupKeyFunc(pFunc->funcId) ||
          fmisSelectGroupConstValueFunc(pFunc->funcId)) {
        continue;
      }
    }
    return true;
  }
  return false;
}

static bool planSubtreeHasScalarPseudoScan(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pNode) &&
      planScanPseudoColHasScalarExpr((const SScanLogicNode*)pNode)) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planSubtreeHasScalarPseudoScan((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static bool planSubtreeHasRowsetSource(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_ROWSET_SOURCE == nodeType((const SNode*)pNode)) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planSubtreeHasRowsetSource((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static bool planSubtreeHasPartition(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_PARTITION == nodeType((const SNode*)pNode)) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planSubtreeHasPartition((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static bool planSubtreeHasSystemTableScan(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pNode) &&
      TSDB_SYSTEM_TABLE == ((const SScanLogicNode*)pNode)->tableType &&
      !((const SScanLogicNode*)pNode)->virtualStableScan) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planSubtreeHasSystemTableScan((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

/*
 * Stacked aggregates are handled by the chained outer-stage rewrite. That rewrite re-shards the
 * inner stage and is only sound when its output rows are independent per shard; a global inner
 * aggregate (no group keys) merges all shards into one row and must stay serial under another
 * aggregate or a sort that consumes its result.
 */
static bool planAggHasAggOrSortAncestor(const SLogicNode* pNode) {
  for (const SLogicNode* p = NULL == pNode ? NULL : pNode->pParent; NULL != p; p = p->pParent) {
    ENodeType type = nodeType((const SNode*)p);
    if (QUERY_NODE_LOGIC_PLAN_AGG == type || QUERY_NODE_LOGIC_PLAN_SORT == type) {
      return true;
    }
  }
  return false;
}

static bool planAggHasJoinAncestor(const SLogicNode* pNode) {
  for (const SLogicNode* p = NULL == pNode ? NULL : pNode->pParent; NULL != p; p = p->pParent) {
    if (QUERY_NODE_LOGIC_PLAN_JOIN == nodeType((const SNode*)p)) {
      return true;
    }
  }
  return false;
}

/*
 * The query-level sort is the only sort auto mode cuts. Internal sorts inserted below a
 * partition/window/aggregate exist to feed an order-sensitive operator and must stay ordered in
 * that operator's task.
 */
static bool planSortAncestorsAreProjects(const SLogicNode* pNode) {
  if (NULL != pNode && NULL != pNode->pParent &&
      QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType((const SNode*)pNode->pParent) &&
      !pNode->pParent->paraPlan.para.enabled && planSubtreeIsVirtualStableScan(pNode)) {
    return true;
  }
  for (const SLogicNode* p = NULL == pNode ? NULL : pNode->pParent; NULL != p; p = p->pParent) {
    ENodeType type = nodeType((const SNode*)p);
    if (QUERY_NODE_LOGIC_PLAN_PROJECT == type) {
      continue;
    }
    if (QUERY_NODE_LOGIC_PLAN_AGG == type) {
      const SAggLogicNode* pAgg = (const SAggLogicNode*)p;
      if (NULL != pAgg->pGroupKeys && keysHasTbname(pAgg->pGroupKeys) && 1 == LIST_LENGTH(p->pChildren) &&
          planSubtreeHasSuperTableScan((const SLogicNode*)nodesListGetNode(p->pChildren, 0))) {
        continue;
      }
    }
    if (QUERY_NODE_LOGIC_PLAN_WINDOW == type && !p->paraPlan.para.enabled &&
        planSubtreeIsVirtualStableScan(pNode)) {
      continue;
    }
    return false;
  }
  return true;
}

typedef struct SPlanAutoOrderSensitiveCtx {
  bool unsafe;
} SPlanAutoOrderSensitiveCtx;

static EDealRes planAutoOrderSensitiveExprWalker(SNode* pNode, void* pContext) {
  if (QUERY_NODE_FUNCTION == nodeType(pNode)) {
    const SFunctionNode* pFunc = (const SFunctionNode*)pNode;
    if (!fmIsGroupKeyFunc(pFunc->funcId) && !fmisSelectGroupConstValueFunc(pFunc->funcId) &&
        !fmIsPseudoColumnFunc(pFunc->funcId) &&
        (fmIsTimelineFunc(pFunc->funcId) || fmIsCumulativeFunc(pFunc->funcId) ||
         fmIsIndefiniteRowsFunc(pFunc->funcId) || fmIsMultiRowsFunc(pFunc->funcId) ||
         fmIsRepeatScanFunc(pFunc->funcId) || fmIsKeepOrderFunc((SFunctionNode*)pFunc))) {
      ((SPlanAutoOrderSensitiveCtx*)pContext)->unsafe = true;
      return DEAL_RES_IGNORE_CHILD;
    }
  }
  return DEAL_RES_CONTINUE;
}

static bool planAncestorProjectsHaveOrderSensitiveFunc(const SLogicNode* pNode) {
  for (const SLogicNode* p = NULL == pNode ? NULL : pNode->pParent; NULL != p; p = p->pParent) {
    if (QUERY_NODE_LOGIC_PLAN_PROJECT != nodeType((const SNode*)p)) {
      continue;
    }
    SPlanAutoOrderSensitiveCtx ctx = {.unsafe = false};
    nodesWalkExprs(((const SProjectLogicNode*)p)->pProjections, planAutoOrderSensitiveExprWalker, &ctx);
    if (ctx.unsafe) {
      return true;
    }
  }
  return false;
}

static bool planNodeIsOrderSensitiveConsumer(ENodeType type) {
  switch (type) {
    case QUERY_NODE_LOGIC_PLAN_WINDOW:
    case QUERY_NODE_LOGIC_PLAN_WINDOW_FUNC:
    case QUERY_NODE_LOGIC_PLAN_INTERP_FUNC:
    case QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC:
    case QUERY_NODE_LOGIC_PLAN_ANALYSIS_FUNC:
    case QUERY_NODE_LOGIC_PLAN_FORECAST_FUNC:
    case QUERY_NODE_LOGIC_PLAN_FILL:
    case QUERY_NODE_LOGIC_PLAN_JOIN:
      return true;
    default:
      return false;
  }
}

static bool planPartitionHasOrderSensitiveAncestor(const SLogicNode* pNode) {
  for (const SLogicNode* p = NULL == pNode ? NULL : pNode->pParent; NULL != p; p = p->pParent) {
    if (planNodeIsOrderSensitiveConsumer(nodeType((const SNode*)p))) {
      return true;
    }
    if (QUERY_NODE_LOGIC_PLAN_AGG == nodeType((const SNode*)p) &&
        (p->paraPlan.para.enabled || NULL != p->pConditions)) {
      return true;
    }
  }
  return false;
}

static bool planAutoSelectAggregate(SLogicNode* pNode, bool pathHasLimit, SPlanAutoParaCtx* pCtx) {
  if (QUERY_NODE_LOGIC_PLAN_AGG != nodeType((SNode*)pNode) || pNode->paraPlan.para.enabled || pathHasLimit ||
      !planCanSplitAgg(pNode) || 1 != LIST_LENGTH(pNode->pChildren)) {
    return false;
  }

  if (planAggHasJoinAncestor(pNode)) {
    planDebug("auto para aggregate skipped: aggregate under join ancestor, node:%p", pNode);
    return false;
  }

  const SLogicNode* pInput = (const SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
  if (planSubtreeHasPartition(pInput) && !planSubtreeIsVirtualStableScan(pInput)) {
    /* A time-partitionable temporal join keeps its grouping partition inside each input; the
     * join's own time split composes the aggregate producer with those shards. */
    bool timeJoin = QUERY_NODE_LOGIC_PLAN_JOIN == nodeType((const SNode*)pInput) &&
                    planJoinTimePartitionInfo((const SJoinLogicNode*)pInput, NULL);
    if (!timeJoin) {
      planDebug("auto para aggregate skipped: partition below aggregate, node:%p", pNode);
      return false;
    }
  }
  if (planSubtreeHasScalarPseudoScan(pInput)) {
    planDebug("auto para aggregate skipped: input scan carries materialized scalar group expressions, node:%p",
              pNode);
    return false;
  }
  if (planParaProducerNeedsSplit(pNode, pInput)) {
    /*
     * The aggregate may own a hash-join input: selecting the aggregate first enables its
     * HASH_GROUP producer descriptor, and the later join pass turns the join inside that
     * producer into co-partitioned subplans.  Any other nested stage stays serial.
     */
    bool joinComposition = QUERY_NODE_LOGIC_PLAN_JOIN == nodeType((const SNode*)pInput) &&
                           planCanSplitJoin(pInput);
    /*
     * The stable-join DQC is the same kind of boundary: its own stage partitions the fragment
     * by tag value, so the aggregate splits into a partial producer over the DQC fragment and a
     * final merge above it, exactly like the hash-join composition.
     */
    const SAggLogicNode* pAutoAgg = (const SAggLogicNode*)pNode;
    bool stbJoinComposition = NULL != planStbJoinFindCuttableDqc((SLogicNode*)pInput) &&
                              (NULL == pAutoAgg->pGroupKeys || 0 == LIST_LENGTH(pAutoAgg->pGroupKeys));
    if (!joinComposition && !stbJoinComposition) {
      planDebug("auto para aggregate skipped: the producer hides a boundary the split owns, node:%p",
                pNode);
      return false;
    }
    planDebug("auto para aggregate over a %s, node:%p", joinComposition ? "splittable hash join" : "stable join",
              pNode);
  }
  if (planParaSubtreeHasEnabledAgg(pInput)) {
    planDebug("auto para aggregate skipped: input already has a parallel aggregate, node:%p", pNode);
    return false;
  }
  double rows = planAutoInputRows(pCtx, pInput);
  if (!planAutoWorkIsEnough(pCtx, QUERY_NODE_LOGIC_PLAN_AGG, rows)) {
    return false;
  }

  /*
   * Auto plans let the server pick between TABLE and GROUP. Materialise group order so a GROUP
   * choice from the node snapshot is executable; the client still carries TABLE as the default.
   */
  (void)planParaPrepareGroupOrderedInput((SLogicNode*)pInput);

  SPlanAutoProducerChoice producerChoice;
  planAutoProducerDimensions(pCtx->pPlanCxt, pInput, &producerChoice);

  EPlanStageDimension aggregateDimension = PLAN_STAGE_DIM_TABLE;
  int32_t pStar = planAutoChooseParas(pCtx, PLAN_STAGE_POS_AGG, QUERY_NODE_LOGIC_PLAN_AGG, rows,
                                      planAutoInputBlocks(pCtx, pInput), producerChoice.allowedDimensions,
                                      PLAN_STAGE_OUTPUT_HASH_GROUP, producerChoice.caps, &aggregateDimension);
  if (pStar <= 1) {
    return false;
  }

  bool duration = PLAN_STAGE_DIM_DURATION == aggregateDimension;
  SParaStaticControl control = {
      .enabled = true,
      .inputType = planAutoDimensionInputType(aggregateDimension),
      .inputMethod = PARA_METHOD_RANGE,
      .maxParaCount = pStar,
      .allowAdjust = false,
      .force = false,
      .outputMode = OUTPUT_SHARD_NONE,
      .fetchMode = PARA_FETCH_CONCURRENT,
      .forceDownstreamSameNode = false,
      .durationDimension = duration,
  };
  SParaExecDesc desc = {0};
  planClearParaControl(pNode);
  planDecideParaExecDesc(pNode, &control, PARA_RULE_OPERATOR_AGGREGATE, &desc);
  desc.serverSelectDimension = true;
  desc.serverSelectOutputMode = true;
  pNode->paraPlan.para = desc;
  planRecordParaProducerInput(pNode, PARA_RULE_OPERATOR_AGGREGATE, &control);
  ++pCtx->selected;
  planDebug("QID:0x%" PRIx64 ", auto para aggregate, node:%p estimatorRows:%.0f targetRows:%d "
            "selectedParas:%d",
            pCtx->queryId, pNode, rows, planParaTaskCap(), pStar);
  return true;
}

static bool planAutoSelectSort(SLogicNode* pNode, bool pathHasLimit, SPlanAutoParaCtx* pCtx) {
  (void)pathHasLimit;
  if (QUERY_NODE_LOGIC_PLAN_SORT != nodeType((SNode*)pNode) || pNode->paraPlan.para.enabled ||
      !planCanSplitSort(pNode) || 1 != LIST_LENGTH(pNode->pChildren)) {
    return false;
  }
  if (!planSortAncestorsAreProjects(pNode)) {
    planDebug("auto para sort skipped: internal sort below an order-sensitive stage, node:%p", pNode);
    return false;
  }
  if (planAncestorProjectsHaveOrderSensitiveFunc(pNode)) {
    planDebug("auto para sort skipped: order-sensitive function above the sort, node:%p", pNode);
    return false;
  }

  /*
   * A sort that feeds a join is part of the join's ordered-input contract, not the query's own
   * ordering. A merge join keeps both inputs in one subplan, so parallelising both sides'
   * sorts would leave two enabled execution-parallelism operators in that subplan, which the
   * physical planner rejects ("subplan contains more than one enabled execution-parallelism
   * operator"). The join rewrite itself only parallelises hash joins; its ordered inputs stay
   * serial with it. The sort usually sits under a Project below the join, so look through the
   * pass-through projects when looking for the join above.
   */
  const SLogicNode* pAncestor = pNode->pParent;
  while (NULL != pAncestor) {
    ENodeType ancestorType = nodeType((SNode*)pAncestor);
    if (QUERY_NODE_LOGIC_PLAN_PROJECT == ancestorType || QUERY_NODE_LOGIC_PLAN_PARTITION == ancestorType) {
      pAncestor = pAncestor->pParent;
      continue;
    }
    break;
  }
  if (NULL != pAncestor && QUERY_NODE_LOGIC_PLAN_JOIN == nodeType((SNode*)pAncestor)) {
    planDebug("auto para sort skipped: the sort feeds a join, node:%p", pNode);
    return false;
  }

  const SLogicNode* pInput = (const SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
  if (planParaProducerNeedsSplit(pNode, pInput)) {
    planDebug("auto para sort skipped: the producer hides a boundary the split owns, node:%p", pNode);
    return false;
  }
  double rows = planAutoInputRows(pCtx, pInput);
  if (!planAutoWorkIsEnough(pCtx, QUERY_NODE_LOGIC_PLAN_SORT, rows)) {
    return false;
  }

  SPlanAutoProducerChoice producerChoice;
  planAutoProducerDimensions(pCtx->pPlanCxt, pInput, &producerChoice);

  EPlanStageDimension sortDimension = PLAN_STAGE_DIM_TABLE;
  int32_t pStar = planAutoChooseParas(pCtx, PLAN_STAGE_POS_SORT, QUERY_NODE_LOGIC_PLAN_SORT, rows,
                                      planAutoInputBlocks(pCtx, pInput), producerChoice.allowedDimensions,
                                      PLAN_STAGE_OUTPUT_KEEP, producerChoice.caps, &sortDimension);
  if (pStar <= 1) {
    return false;
  }

  bool duration = PLAN_STAGE_DIM_DURATION == sortDimension;
  SParaStaticControl control = {
      .enabled = true,
      .inputType = planAutoDimensionInputType(sortDimension),
      .inputMethod = PARA_METHOD_RANGE,
      .maxParaCount = pStar,
      .allowAdjust = false,
      .force = false,
      .outputMode = OUTPUT_SHARD_NONE,
      .fetchMode = PARA_FETCH_CONCURRENT,
      .forceDownstreamSameNode = false,
      .durationDimension = duration,
  };
  SParaExecDesc desc = {0};
  planClearParaControl(pNode);
  planDecideParaExecDesc(pNode, &control, PARA_RULE_OPERATOR_SORT, &desc);
  desc.serverSelectDimension = true;
  desc.serverSelectOutputMode = true;
  pNode->paraPlan.para = desc;
  planRecordParaProducerInput(pNode, PARA_RULE_OPERATOR_SORT, &control);
  ++pCtx->selected;
  planDebug("QID:0x%" PRIx64 ", auto para sort, node:%p estimatorRows:%.0f targetRows:%d selectedParas:%d",
            pCtx->queryId, pNode, rows, planParaTaskCap(), pStar);
  return true;
}

static bool planAutoSelectJoin(SLogicNode* pNode, bool pathHasLimit, SPlanAutoParaCtx* pCtx) {
  /*
   * A join inside a stable-join DQC (the tag join) belongs to the DQC stage's own parallel
   * cut; cutting it again would shard its inputs underneath the already-sharded stage.
   */
  if (NULL != pNode->pParent && QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL == nodeType((SNode*)pNode->pParent)) {
    return false;
  }
  /*
   * A limit above the join is a consumer-side limit: the join rewrite keeps the join
   * single-mouth and lets the input producers publish shards when the consumer chain above
   * is a Project/Sort (planParaJoinSingleMouthConsumer).  A limit inside a join input is a
   * producer-side limit and still blocks the cut; planCanSplitJoin and the rewrite check it.
   */
  if (QUERY_NODE_LOGIC_PLAN_JOIN != nodeType((SNode*)pNode) || pNode->paraPlan.para.enabled ||
      !planCanSplitJoin(pNode) || 2 != LIST_LENGTH(pNode->pChildren)) {
    return false;
  }

  const SLogicNode* pLeft = (const SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
  const SLogicNode* pRight = (const SLogicNode*)nodesListGetNode(pNode->pChildren, 1);
  SJoinTimePartitionInfo timeInfo = {0};
  bool joinTimePartition = planJoinTimePartitionInfo((const SJoinLogicNode*)pNode, &timeInfo);
  bool leftNeedsSplit = planParaProducerNeedsSplit(pNode, pLeft);
  bool rightNeedsSplit = planParaProducerNeedsSplit(pNode, pRight);
  bool leftTimeBoundary = joinTimePartition && leftNeedsSplit && planJoinTimeInputIsSortBoundary(pLeft);
  bool rightTimeBoundary = joinTimePartition && rightNeedsSplit && planJoinTimeInputIsSortBoundary(pRight);
  if ((leftNeedsSplit && !leftTimeBoundary) || (rightNeedsSplit && !rightTimeBoundary)) {
    planDebug("auto para join skipped: an input hides a boundary the split owns, node:%p, time:%d", pNode,
              (int)joinTimePartition);
    return false;
  }
  if (planSubtreeHasVirtualScan(pLeft) || planSubtreeHasVirtualScan(pRight)) {
    planDebug("auto para join skipped: a side still scans a virtual table, node:%p", pNode);
    return false;
  }
  if (planSubtreeHasExternalScan(pLeft) || planSubtreeHasExternalScan(pRight)) {
    /* Federated join inputs keep their remote pushdown contract and stay serial under auto mode;
     * hash co-partitioning the two remote scans can route equal timestamp keys with different
     * source precisions to different shards. */
    planDebug("auto para join skipped: federated join input keeps the serial plan, node:%p", pNode);
    return false;
  }
  double leftRows = planAutoInputRows(pCtx, pLeft);
  double            rightRows = planAutoInputRows(pCtx, pRight);
  double            rows = leftRows + rightRows;
  if (!planAutoWorkIsEnough(pCtx, QUERY_NODE_LOGIC_PLAN_JOIN, rows)) {
    return false;
  }

  double blocks = planAutoInputBlocks(pCtx, pLeft) + planAutoInputBlocks(pCtx, pRight);
  EPlanStageDimension joinDimension = PLAN_STAGE_DIM_TABLE;
  int32_t pStar = planAutoChooseParas(pCtx, PLAN_STAGE_POS_JOIN, QUERY_NODE_LOGIC_PLAN_JOIN, rows, blocks,
                                      1U << PLAN_STAGE_DIM_TABLE, 0, NULL, &joinDimension);
  if (pStar <= 1) {
    return false;
  }

  SParaStaticControl control = {
      .enabled = true,
      .inputType = PARA_EXEC_TABLE,
      .inputMethod = PARA_METHOD_RANGE,
      .maxParaCount = pStar,
      .allowAdjust = false,
      .force = false,
      .outputMode = OUTPUT_SHARD_NONE,
      .fetchMode = PARA_FETCH_CONCURRENT,
      .forceDownstreamSameNode = false,
  };
  SParaExecDesc desc = {0};
  planClearParaControl(pNode);
  planDecideParaExecDesc(pNode, &control, PARA_RULE_OPERATOR_JOIN, &desc);
  desc.serverSelectDimension = true;
  desc.serverSelectOutputMode = true;
  /*
   * A theta join publishes one output shard per left-input shard. Describe it as an exchange
   * consumer of hash-sharded input so the aggregate above composes with it exactly like the
   * hash-join composition (partial per join shard, final merge on top).
   */
  if (planCanSplitThetaJoin((const SJoinLogicNode*)pNode) && !desc.forceDownstreamSameNode) {
    SJoinTimePartitionInfo timeInfo = {0};
    if (!planJoinTimePartitionInfo((const SJoinLogicNode*)pNode, &timeInfo)) {
      desc.inputType = PARA_EXEC_EXCHANGE;
      desc.inputMethod = PARA_METHOD_HASH;
      desc.outputMode = OUTPUT_SHARD_KEEP_INPUT;
      desc.serverSelectDimension = false;
      desc.serverSelectOutputMode = false;
    }
  }
  pNode->paraPlan.para = desc;
  ++pCtx->selected;
  planDebug("QID:0x%" PRIx64 ", auto para join, node:%p leftRows:%.0f rightRows:%.0f targetRows:%d "
            "selectedParas:%d",
            pCtx->queryId, pNode, leftRows, rightRows, planParaTaskCap(), pStar);
  return true;
}

/*
 * Automatic cut for a plain interval window: each producer computes partial windows over its own
 * rows, the consumer merge-aligns them into the final window rows. Partitioned and non-interval
 * windows stay on the generic split path.
 */
/*
 * Batch EXTERNAL_WINDOW: the windows come from the subquery, and the scan below is split by
 * contiguous runs of those windows. The window list is only known while the task is prepared
 * (the subquery result is fetched there), so the plan asks for the node's task budget and lets
 * the qworker cut it down to the window count. Each shard keeps the whole window operator over
 * its own window rows and reads only the time span they cover; the shards emit disjoint windows
 * in start order, so there is no merge stage.
 */
static bool planAutoSelectExtWindow(SLogicNode* pNode, bool pathHasLimit, SPlanAutoParaCtx* pCtx) {
  if (QUERY_NODE_LOGIC_PLAN_WINDOW != nodeType((const SNode*)pNode) || pNode->paraPlan.para.enabled ||
      pathHasLimit || 1 != LIST_LENGTH(pNode->pChildren)) {
    return false;
  }
  const SWindowLogicNode* pWin = (const SWindowLogicNode*)pNode;
  if (WINDOW_TYPE_EXTERNAL != pWin->winType || NULL == pWin->pSubquery || 0 != pWin->partType) {
    return false;
  }
  /*
   * The shards' result rows concatenate in shard order to the serial row order, which only
   * row-wise projections may preserve; any other ancestor would see the shards one by one.
   */
  for (const SLogicNode* pAnc = pNode->pParent; NULL != pAnc; pAnc = pAnc->pParent) {
    if (QUERY_NODE_LOGIC_PLAN_PROJECT != nodeType((const SNode*)pAnc) || NULL != pAnc->pLimit ||
        NULL != pAnc->pSlimit) {
      planDebug("%s external window stays serial: %d sits above it, node:%p", __func__,
                (int)nodeType((const SNode*)pAnc), pNode);
      return false;
    }
  }
  if (NULL != pNode->pLimit || NULL != pNode->pSlimit ||
      planParaSubtreeHasLimit((const SLogicNode*)nodesListGetNode(pNode->pChildren, 0))) {
    planDebug("%s external window stays serial: global limit present, node:%p", __func__, pNode);
    return false;
  }
  const SLogicNode* pInput = (const SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
  if (NULL == pInput || QUERY_NODE_LOGIC_PLAN_SCAN != nodeType((const SNode*)pInput)) {
    planDebug("%s external window stays serial: the input is not a single scan, node:%p", __func__, pNode);
    return false;
  }
  /*
   * A supertable input takes the same contract. The stable split runs after this selection:
   * it keeps the contract on the per-vgroup partial windows (each vgroup task then slices its
   * own scan by the window runs) and drops it from the merge-aligned coordinator, which stays
   * the single merge point for every vgroup's shards.
   */
  if (planParaProducerNeedsSplit(pNode, pInput)) {
    planDebug("%s external window stays serial: the producer hides a boundary, node:%p", __func__, pNode);
    return false;
  }
  double rows = planAutoInputRows(pCtx, pInput);
  if (!planAutoWorkIsEnough(pCtx, QUERY_NODE_LOGIC_PLAN_WINDOW, rows)) {
    return false;
  }
  int32_t pStar = planParaTaskCap();
  if (pStar <= 1) {
    return false;
  }

  /*
   * The scan slices are window spans, not even time cuts: the qworker fetches the window rows
   * and computes them, so the dimension is fixed (no server-side re-selection) and the input
   * range type stays TIME_RANGE.
   */
  SParaStaticControl control = {
      .enabled = true,
      .inputType = PARA_EXEC_TIME_RANGE,
      .inputMethod = PARA_METHOD_RANGE,
      .maxParaCount = pStar,
      .allowAdjust = false,
      .force = false,
      .outputMode = OUTPUT_SHARD_KEEP_INPUT,
      .fetchMode = PARA_FETCH_ORDERED,
      .forceDownstreamSameNode = false,
      .durationDimension = false,
  };
  SParaExecDesc desc = {0};
  planClearParaControl(pNode);
  planDecideParaExecDesc(pNode, &control, PARA_RULE_OPERATOR_WINDOW, &desc);
  desc.inputType = PARA_EXEC_TIME_RANGE;
  desc.inputMethod = PARA_METHOD_RANGE;
  desc.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  desc.outputDim.type = OUTPUT_DIM_NONE;
  desc.outputDim.numColumns = 0;
  desc.fetchMode = PARA_FETCH_ORDERED;
  desc.durationDimension = false;
  desc.fileSetDimension = false;
  desc.serverSelectDimension = false;
  desc.serverSelectOutputMode = false;
  pNode->paraPlan.para = desc;
  ++pCtx->selected;
  planDebug("QID:0x%" PRIx64 ", auto para external window, node:%p estimatorRows:%.0f selectedParas:%d",
            pCtx->queryId, pNode, rows, pStar);
  return true;
}

static bool planAutoSelectWindow(SLogicNode* pNode, bool pathHasLimit, SPlanAutoParaCtx* pCtx) {
  if (QUERY_NODE_LOGIC_PLAN_WINDOW != nodeType((const SNode*)pNode) || pNode->paraPlan.para.enabled ||
      pathHasLimit || !planCanSplitWindow(pNode) || 1 != LIST_LENGTH(pNode->pChildren)) {
    return false;
  }

  const SWindowLogicNode* pAutoWin = (const SWindowLogicNode*)pNode;
  if (WINDOW_TYPE_INTERVAL == pAutoWin->winType && pAutoWin->hasFill) {
    planDebug("auto para window skipped: interval window with fill, node:%p", pNode);
    return false;
  }
  if (WINDOW_TYPE_INTERVAL == pAutoWin->winType && 0 != pAutoWin->sliding &&
      (pAutoWin->sliding != pAutoWin->interval || pAutoWin->slidingUnit != pAutoWin->intervalUnit)) {
    planDebug("auto para window skipped: sliding interval window, node:%p", pNode);
    return false;
  }
  const SLogicNode* pInput = (const SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
  if (planPartitionHasOrderSensitiveAncestor(pNode)) {
    planDebug("auto para window skipped: order-sensitive consumer above window, node:%p", pNode);
    return false;
  }
  if ((0 != pAutoWin->partType && planWindowPartitionHasComputedExpr(pAutoWin)) ||
      planSubtreeHasComputedGroupTags(pInput)) {
    planDebug("auto para window skipped: computed partition key expression, node:%p", pNode);
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_PARTITION == nodeType((const SNode*)pInput)) {
    planDebug("auto para window skipped: partition input keeps its group order serial, node:%p", pNode);
    return false;
  }
  if (planParaProducerNeedsSplit(pNode, pInput) && !planWindowOverComposableTimeJoin(pInput)) {
    planDebug("auto para window skipped: the producer hides a boundary the split owns, node:%p", pNode);
    return false;
  }
  SLogicNode* pWinRoot = getLogicNodeRootNode(pNode);
  if (getOptHint(pNode->pHint, HINT_FAST_INTERVAL) || getOptHint(pNode->pHint, HINT_EX_INTERVAL) ||
      (NULL != pWinRoot &&
       (getOptHint(pWinRoot->pHint, HINT_FAST_INTERVAL) || getOptHint(pWinRoot->pHint, HINT_EX_INTERVAL)))) {
    planDebug("auto para window skipped: explicit interval implementation hint, node:%p", pNode);
    return false;
  }
  if (0 != ((const SWindowLogicNode*)pNode)->partType && planSubtreeIsVirtualStableScan(pInput)) {
    /*
     * A partitioned window is rewritten by making its input group-ordered, but a virtual stable
     * has no plan-time tag-group list to materialise.  Leave the window serial so the scan
     * selector can shard the DQC below it; the window then consumes the merged stream (its own
     * input contract decides whether that is legal, see planScanConsumerIsShardSafe).
     */
    planDebug("auto para window skipped: partitioned window over a virtual stable, node:%p", pNode);
    return false;
  }
  double rows = planAutoInputRows(pCtx, pInput);
  if (!planAutoWorkIsEnough(pCtx, QUERY_NODE_LOGIC_PLAN_WINDOW, rows)) {
    return false;
  }

  SPlanAutoProducerChoice producerChoice;
  planAutoProducerDimensions(pCtx->pPlanCxt, pInput, &producerChoice);
  // The window rewrite builds partial windows over table/time shards only.
  producerChoice.allowedDimensions &= ~(1U << PLAN_STAGE_DIM_GROUP);

  EPlanStageDimension windowDimension = PLAN_STAGE_DIM_TABLE;
  int32_t pStar = planAutoChooseParas(pCtx, PLAN_STAGE_POS_WINDOW, QUERY_NODE_LOGIC_PLAN_WINDOW, rows,
                                      planAutoInputBlocks(pCtx, pInput), producerChoice.allowedDimensions,
                                      PLAN_STAGE_OUTPUT_KEEP, producerChoice.caps, &windowDimension);
  if (pStar <= 1) {
    return false;
  }

  bool duration = PLAN_STAGE_DIM_DURATION == windowDimension;
  SParaStaticControl control = {
      .enabled = true,
      .inputType = planAutoDimensionInputType(windowDimension),
      .inputMethod = PARA_METHOD_RANGE,
      .maxParaCount = pStar,
      .allowAdjust = false,
      .force = false,
      .outputMode = OUTPUT_SHARD_NONE,
      .fetchMode = PARA_FETCH_CONCURRENT,
      .forceDownstreamSameNode = false,
      .durationDimension = duration,
  };
  SParaExecDesc desc = {0};
  planClearParaControl(pNode);
  planDecideParaExecDesc(pNode, &control, PARA_RULE_OPERATOR_WINDOW, &desc);
  desc.serverSelectDimension = true;
  desc.serverSelectOutputMode = true;
  pNode->paraPlan.para = desc;
  planRecordParaProducerInput(pNode, PARA_RULE_OPERATOR_WINDOW, &control);
  ++pCtx->selected;
  planDebug("QID:0x%" PRIx64 ", auto para window, node:%p estimatorRows:%.0f targetRows:%d selectedParas:%d",
            pCtx->queryId, pNode, rows, planParaTaskCap(), pStar);
  return true;
}

/*
 * Automatic partition stage: row-wise repartitioning can always run once per input shard, so a
 * partition node offers TABLE/DURATION input shards like a scan. The stage publishes whole groups
 * by group id; whether the client or a parent exchange consumes them is decided during rewrite.
 */
static bool planAutoSelectPartition(SLogicNode* pNode, bool pathHasLimit, SPlanAutoParaCtx* pCtx) {
  if (QUERY_NODE_LOGIC_PLAN_PARTITION != nodeType((const SNode*)pNode) || pNode->paraPlan.para.enabled ||
      pathHasLimit || !planCanSplitPartition(pNode) || 1 != LIST_LENGTH(pNode->pChildren)) {
    return false;
  }
  if (NULL != pNode->pParent && QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType((const SNode*)pNode->pParent)) {
    planDebug("auto para partition skipped: window over partition keeps serial group order, node:%p", pNode);
    return false;
  }
  if (NULL != pNode->pParent && QUERY_NODE_LOGIC_PLAN_JOIN == nodeType((const SNode*)pNode->pParent)) {
    planDebug("auto para partition skipped: join keeps its two partition inputs serial, node:%p", pNode);
    return false;
  }
  if (planPartitionHasOrderSensitiveAncestor(pNode) || planAncestorProjectsHaveOrderSensitiveFunc(pNode)) {
    planDebug("auto para partition skipped: order-sensitive consumer above partition, node:%p", pNode);
    return false;
  }
  const SLogicNode* pInput = (const SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
  if (planParaProducerNeedsSplit(pNode, pInput) || planParaSubtreeHasEnabledStage(pInput)) {
    planDebug("auto para partition skipped: the producer fragment already hosts a stage or a split boundary, "
              "node:%p",
              pNode);
    return false;
  }
  if (planSubtreeHasVirtualScan(pInput) || planSubtreeIsVirtualStableScan(pInput)) {
    /*
     * A virtual scan is sharded by the scan selector (its DQC owns the runtime child list);
     * taking the partition as producer would clone the whole DQC subtree with a generic
     * table descriptor and cut its child scans off from the dynamic vtable producer.
     */
    planDebug("auto para partition skipped: virtual input is sharded by the scan selector, node:%p", pNode);
    return false;
  }
  double rows = planAutoInputRows(pCtx, pInput);
  if (!planAutoWorkIsEnough(pCtx, QUERY_NODE_LOGIC_PLAN_PARTITION, rows)) {
    return false;
  }
  SPlanAutoProducerChoice producerChoice;
  planAutoProducerDimensions(pCtx->pPlanCxt, pInput, &producerChoice);
  // The partition rewrite builds table/time shards only.
  producerChoice.allowedDimensions &= ~(1U << PLAN_STAGE_DIM_GROUP);

  EPlanStageDimension partitionDimension = PLAN_STAGE_DIM_TABLE;
  int32_t pStar = planAutoChooseParas(pCtx, PLAN_STAGE_POS_PARTITION, QUERY_NODE_LOGIC_PLAN_PARTITION, rows,
                                      planAutoInputBlocks(pCtx, pInput), producerChoice.allowedDimensions,
                                      PLAN_STAGE_OUTPUT_HASH_GROUP, producerChoice.caps, &partitionDimension);
  if (pStar <= 1) {
    return false;
  }
  bool duration = PLAN_STAGE_DIM_DURATION == partitionDimension;
  SParaStaticControl control = {
      .enabled = true,
      .inputType = planAutoDimensionInputType(partitionDimension),
      .inputMethod = PARA_METHOD_RANGE,
      .maxParaCount = pStar,
      .allowAdjust = false,
      .force = false,
      .outputMode = OUTPUT_SHARD_NONE,
      .fetchMode = PARA_FETCH_CONCURRENT,
      .forceDownstreamSameNode = false,
      .durationDimension = duration,
  };
  SParaExecDesc desc = {0};
  planClearParaControl(pNode);
  planDecideParaExecDesc(pNode, &control, PARA_RULE_OPERATOR_PARTITION, &desc);
  desc.serverSelectDimension = true;
  desc.serverSelectOutputMode = true;
  pNode->paraPlan.para = desc;
  planRecordParaProducerInput(pNode, PARA_RULE_OPERATOR_PARTITION, &control);
  ++pCtx->selected;
  planDebug("QID:0x%" PRIx64 ", auto para partition, node:%p estimatorRows:%.0f selectedParas:%d",
            pCtx->queryId, pNode, rows, pStar);
  return true;
}

/*
 * Automatic scan cut for plain row-wise queries. It only offers DURATION on a single-table
 * scan whose bounded range holds at least two duration windows; without a known table count an
 * automatic TABLE cut would be a guess, and a scan above a mixing operator is not
 * shard-local. The table-local gate is the same one the hint path uses.
 */
static bool planScanUnderPrimaryTimestampSort(const SLogicNode* pScan) {
  for (const SLogicNode* p = NULL == pScan ? NULL : pScan->pParent; NULL != p; p = p->pParent) {
    ENodeType type = nodeType((const SNode*)p);
    if (QUERY_NODE_LOGIC_PLAN_PROJECT == type) {
      continue;
    }
    if (QUERY_NODE_LOGIC_PLAN_SORT != type) {
      return false;
    }
    const SSortLogicNode* pSort = (const SSortLogicNode*)p;
    if (NULL == pSort->pSortKeys || LIST_LENGTH(pSort->pSortKeys) <= 0) {
      return false;
    }
    SNode* pKey = nodesListGetNode(pSort->pSortKeys, 0);
    if (NULL == pKey || QUERY_NODE_ORDER_BY_EXPR != nodeType(pKey)) {
      return false;
    }
    const SNode* pExpr = ((const SOrderByExprNode*)pKey)->pExpr;
    if (NULL == pExpr || QUERY_NODE_COLUMN != nodeType((const SNode*)pExpr) ||
        !((const SColumnNode*)pExpr)->isPrimTs) {
      return false;
    }
    int32_t idx = 1;
    FOREACH(pKey, pSort->pSortKeys) {
      if (0 == idx++) {
        continue;
      }
      if (QUERY_NODE_ORDER_BY_EXPR != nodeType(pKey)) {
        return false;
      }
      bool hasTbname = false;
      nodesWalkExpr(((const SOrderByExprNode*)pKey)->pExpr, planTbnameRefWalker, &hasTbname);
      if (hasTbname) {
        return false;
      }
    }
    for (const SLogicNode* pAnc = p->pParent; NULL != pAnc; pAnc = pAnc->pParent) {
      if (QUERY_NODE_LOGIC_PLAN_PROJECT != nodeType((const SNode*)pAnc)) {
        return false;
      }
    }
    return true;
  }
  return false;
}

/*
 * Automatic scan cut, including the local form: the scan can shard even when a serial stage
 * (sort, limit, distinct, window, non-distributable aggregate) consumes the merged stream above
 * it. The cut is skipped when an ancestor stage already owns the producer fragment or when the
 * consumer needs one continuous ordered stream.
 */
static bool planAutoSelectScan(SLogicNode* pNode, bool pathHasLimit, SPlanAutoParaCtx* pCtx) {
  (void)pathHasLimit;
  if (NULL == pNode || pNode->paraPlan.para.enabled) {
    return false;
  }
  ENodeType type = nodeType((const SNode*)pNode);
  bool virtualStable = QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == type &&
                       planVirtualScanIsStable((const SVirtualScanLogicNode*)pNode);
  if (QUERY_NODE_LOGIC_PLAN_SCAN != type && !virtualStable) {
    return false;
  }
  for (const SLogicNode* p = pNode->pParent; NULL != p; p = p->pParent) {
    if (p->paraPlan.para.enabled) {
      return false;  /* a stage cut above owns the producer fragment */
    }
  }
  if (!planScanConsumerIsShardSafe(pNode)) {
    return false;
  }
  bool external = false;
  bool superTable = true;
  if (virtualStable) {
    if (!planScanControlUsesVstableProducer(pNode, PARA_RULE_OPERATOR_SCAN)) {
      return false;
    }
  } else {
    const SScanLogicNode* pScan = (const SScanLogicNode*)pNode;
    external = SCAN_TYPE_EXTERNAL == pScan->scanType;
    superTable = TSDB_SUPER_TABLE == pScan->tableType;
    if (planScanPseudoColHasScalarExpr(pScan)) {
      planDebug("auto para scan skipped: scan carries materialized scalar group expressions, node:%p", pNode);
      return false;
    }
    if (SCAN_TYPE_TABLE_MERGE == pScan->scanType) {
      planDebug("auto para scan skipped: table merge scan already owns its ordering and stays serial, node:%p",
                pNode);
      return false;
    }
    if (TSDB_SYSTEM_TABLE != pScan->tableType && pScan->scanType != SCAN_TYPE_EXTERNAL &&
        (pScan->tableHasPk || (pScan->scanRange.skey == TSKEY_MIN && pScan->scanRange.ekey == TSKEY_MAX)) &&
        planScanUnderPrimaryTimestampSort(pNode)) {
      planDebug("auto para scan skipped: scan feeds a primary-timestamp sort without table tie-break, node:%p",
                pNode);
      return false;
    }
    if (!planParaOutputStaysTableLocal(pNode) && !planParaScanSupportsExchangeCut(pNode)) {
      return false;
    }
    if (!superTable && !external) {
      SPlanAutoProducerChoice choice;
      planAutoProducerDimensions(pCtx->pPlanCxt, pNode, &choice);
      if ((choice.allowedDimensions & (1U << PLAN_STAGE_DIM_DURATION)) == 0 ||
          SCAN_TYPE_TABLE != pScan->scanType) {
        return false;
      }
    }
  }
  EPlanStageDimension requiredDim = (superTable || virtualStable)
                                        ? PLAN_STAGE_DIM_TABLE
                                        : (external ? PLAN_STAGE_DIM_TIME_RANGE : PLAN_STAGE_DIM_DURATION);
  double rows = planAutoInputRows(pCtx, pNode);
  if (!planAutoWorkIsEnough(pCtx, QUERY_NODE_LOGIC_PLAN_SCAN, rows)) {
    return false;
  }
  int32_t pStar = planAutoChooseParas(pCtx, PLAN_STAGE_POS_SCAN, QUERY_NODE_LOGIC_PLAN_SCAN, rows,
                                      planAutoInputBlocks(pCtx, pNode), 1U << requiredDim,
                                      PLAN_STAGE_OUTPUT_KEEP, NULL, NULL);
  if (pStar <= 1) {
    return false;
  }

  SParaStaticControl control = {
      .enabled = true,
      .inputType = planAutoDimensionInputType(requiredDim),
      .inputMethod = PARA_METHOD_RANGE,
      .maxParaCount = pStar,
      .allowAdjust = false,
      .force = false,
      .outputMode = OUTPUT_SHARD_KEEP_INPUT,
      .fetchMode = PARA_FETCH_CONCURRENT,
      .forceDownstreamSameNode = false,
      .durationDimension = PLAN_STAGE_DIM_DURATION == requiredDim,
  };
  SParaExecDesc desc = {0};
  planClearParaControl(pNode);
  planDecideParaExecDesc(pNode, &control, PARA_RULE_OPERATOR_SCAN, &desc);
  desc.serverSelectDimension = true;
  desc.serverSelectOutputMode = true;
  pNode->paraPlan.para = desc;
  ++pCtx->selected;
  planDebug("QID:0x%" PRIx64 ", auto para scan, node:%p estimatorRows:%.0f targetRows:%d selectedParas:%d",
            pCtx->queryId, pNode, rows, planParaTaskCap(), pStar);
  return true;
}

/*
 * True when the value-range rewrite will own this sort's whole producer subtree: one ASCENDING
 * plain column key of a numeric or timestamp type, not a group sort. Automatic cuts must then
 * leave the scan below uncut -- the rewrite expects to find the scan there, and a nested scan
 * exchange would silently degrade the plan to the two-phase merging sort.
 */
static bool planAutoSortOwnsProducer(const SLogicNode* pNode) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_SORT != nodeType((const SNode*)pNode)) {
    return false;
  }
  const SSortLogicNode* pSort = (const SSortLogicNode*)pNode;
  if (pSort->groupSort || pSort->pSortKeys == NULL || 1 != LIST_LENGTH(pSort->pSortKeys)) {
    return false;
  }
  const SNode* pEntry = nodesListGetNode(pSort->pSortKeys, 0);
  if (pEntry == NULL || QUERY_NODE_ORDER_BY_EXPR != nodeType(pEntry) ||
      ORDER_ASC != ((const SOrderByExprNode*)pEntry)->order) {
    return false;
  }
  const SNode* pKey = ((const SOrderByExprNode*)pEntry)->pExpr;
  if (pKey == NULL || QUERY_NODE_COLUMN != nodeType(pKey)) {
    return false;
  }
  switch (((const SColumnNode*)pKey)->node.resType.type) {
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
    case TSDB_DATA_TYPE_FLOAT:
    case TSDB_DATA_TYPE_DOUBLE:
    case TSDB_DATA_TYPE_TIMESTAMP:
      return true;
    default:
      return false;
  }
}

/*
 * Stable-join parallel cut.
 *
 * The stable-join rewrite already turned a tag-equality super-table join into a DYN_QUERY_CTRL
 * stage: a hash join over the two tag scans enumerates the table pairs, and the post join runs
 * per pair. Parallelism for this stage belongs to the parallel stage like any other join, not to
 * the stable-join rewrite: the two tag scans become GROUP-dimension producers (their table
 * lists are materialised in tag-group order, so every executor owns a contiguous range of tag
 * groups), and the DQC runs one executor per input shard. A pair's two tables carry the same tag
 * value, so they always fall in the same group shard and every table is read by exactly one
 * executor. Only the self-join shape is cut: the two scans then read the same stable, so their
 * group orderings align across vgroups.
 */
static bool planStbTagCondIsNullRejectOnly(const SNode* pCond) {
  if (NULL == pCond) {
    return true;
  }
  if (QUERY_NODE_OPERATOR == nodeType(pCond)) {
    return OP_TYPE_IS_NOT_NULL == ((const SOperatorNode*)pCond)->opType;
  }
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(pCond)) {
    const SLogicConditionNode* pLogic = (const SLogicConditionNode*)pCond;
    if (LOGIC_COND_TYPE_AND != pLogic->condType || 0 == LIST_LENGTH(pLogic->pParameterList)) {
      return false;
    }
    const SNode* pChild = NULL;
    FOREACH(pChild, pLogic->pParameterList) {
      if (!planStbTagCondIsNullRejectOnly(pChild)) {
        return false;
      }
    }
    return true;
  }
  return false;
}

static bool planCanCutStableJoin(SLogicNode* pNode, SScanLogicNode** ppScans) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL != nodeType(pNode) || pNode->paraPlan.para.enabled ||
      pNode->splitDone) {
    return false;
  }
  SDynQueryCtrlLogicNode* pDqc = (SDynQueryCtrlLogicNode*)pNode;
  if (DYN_QTYPE_STB_HASH != pDqc->qType || NULL == pNode->pChildren || LIST_LENGTH(pNode->pChildren) < 1) {
    return false;
  }
  SJoinLogicNode* pTagJoin = (SJoinLogicNode*)nodesListGetNode(pNode->pChildren, 0);
  if (NULL == pTagJoin || QUERY_NODE_LOGIC_PLAN_JOIN != nodeType((SNode*)pTagJoin) ||
      NULL == pTagJoin->pTagEqCond) {
    return false;
  }
  /* A non-inner tag join emits unmatched rows the bucket marker does not preserve. */
  if (JOIN_TYPE_INNER != pTagJoin->joinType || JOIN_STYPE_NONE != pTagJoin->subType) {
    return false;
  }
  SNode* pChild = NULL;
  int32_t n = 0;
  FOREACH(pChild, pTagJoin->node.pChildren) {
    if (QUERY_NODE_LOGIC_PLAN_SCAN != nodeType(pChild)) {
      continue;
    }
    if (n >= 2) {
      return false;
    }
    ppScans[n++] = (SScanLogicNode*)pChild;
  }
  if (n != 2) {
    return false;
  }
  for (int32_t i = 0; i < 2; ++i) {
    if (SCAN_TYPE_TAG != ppScans[i]->scanType || TSDB_SUPER_TABLE != ppScans[i]->tableType ||
        NULL == ppScans[i]->pVgroupList || ppScans[i]->pVgroupList->numOfVgroups <= 1) {
      return false;
    }
    /* The stage's own tag-value bucket condition is the only tag condition it can prune with:
     * a user tag filter on the same scan changes the table set the join stage reads, and the
     * parallel cut is not validated for that composition yet. A tag-key IS NOT NULL filter
     * (added for the ASOF build group key) does not remove matching tag values, so it composes. */
    if (NULL != ppScans[i]->pTagCond && !planStbTagCondIsNullRejectOnly(ppScans[i]->pTagCond)) {
      return false;
    }
  }
  if (0 != taosStrcasecmp(ppScans[0]->tableName.dbname, ppScans[1]->tableName.dbname) ||
      0 != taosStrcasecmp(ppScans[0]->tableName.tname, ppScans[1]->tableName.tname)) {
    return false;
  }
  return true;
}

/* Stable-join tag shard helpers: the bucket condition is attached at plan time (the tag scan
 * filter only honours plan-attached conditions); the bucket id placeholder is rewritten per
 * executor at task creation. BIGINT results keep the integral vector path. */
static int32_t planStbShardMakeBigintValue(int64_t v, SNode** ppNode) {
  SValueNode* pValue = NULL;
  int32_t     code = nodesMakeNode(QUERY_NODE_VALUE, (SNode**)&pValue);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  pValue->node.resType.type = TSDB_DATA_TYPE_BIGINT;
  pValue->node.resType.bytes = sizeof(int64_t);
  pValue->translate = true;
  /* datum alone is not enough: the scalar evaluates the constant from typeData, which only a
   * deserialised plan would have filled. Keep both in sync for in-process consumers too. */
  code = nodesSetValueNodeValue(pValue, &v);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pValue);
    return code;
  }
  *ppNode = (SNode*)pValue;
  return TSDB_CODE_SUCCESS;
}

static int32_t planStbShardMakeBigintOp(EOperatorType op, SNode* pLeft, SNode* pRight, SNode** ppNode) {
  SOperatorNode* pOp = NULL;
  int32_t        code = nodesMakeNode(QUERY_NODE_OPERATOR, (SNode**)&pOp);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  pOp->opType = op;
  pOp->pLeft = pLeft;
  pOp->pRight = pRight;
  if (OP_TYPE_EQUAL == op) {
    pOp->node.resType.type = TSDB_DATA_TYPE_BOOL;
    pOp->node.resType.bytes = 1;
  } else {
    pOp->node.resType.type = TSDB_DATA_TYPE_BIGINT;
    pOp->node.resType.bytes = sizeof(int64_t);
  }
  *ppNode = (SNode*)pOp;
  return TSDB_CODE_SUCCESS;
}

/* ((col % K) + K) % K = B with the bucket placeholder B = -1. The tag scan filter honours a
 * plain equality; the qworker replaces the placeholder before the task runs. A task that does
 * not split first neutralises the whole condition, so an unpatched marker never filters. */
static int32_t planStbShardBuildBucketCond(const SNode* pCol, int32_t shardCnt, SNode** ppCond) {
  SNode*  pColC = NULL;
  SNode*  pK1 = NULL;
  SNode*  pMod1 = NULL;
  SNode*  pK2 = NULL;
  SNode*  pAdd = NULL;
  SNode*  pK3 = NULL;
  SNode*  pMod2 = NULL;
  SNode*  pId = NULL;
  SNode*  pEq = NULL;
  int32_t code = nodesCloneNode((SNode*)pCol, &pColC);
  if (TSDB_CODE_SUCCESS == code) code = planStbShardMakeBigintValue(shardCnt, &pK1);
  if (TSDB_CODE_SUCCESS == code) code = planStbShardMakeBigintOp(OP_TYPE_REM, pColC, pK1, &pMod1);
  if (TSDB_CODE_SUCCESS == code) pColC = NULL, pK1 = NULL;
  if (TSDB_CODE_SUCCESS == code) code = planStbShardMakeBigintValue(shardCnt, &pK2);
  if (TSDB_CODE_SUCCESS == code) code = planStbShardMakeBigintOp(OP_TYPE_ADD, pMod1, pK2, &pAdd);
  if (TSDB_CODE_SUCCESS == code) pMod1 = NULL, pK2 = NULL;
  if (TSDB_CODE_SUCCESS == code) code = planStbShardMakeBigintValue(shardCnt, &pK3);
  if (TSDB_CODE_SUCCESS == code) code = planStbShardMakeBigintOp(OP_TYPE_REM, pAdd, pK3, &pMod2);
  if (TSDB_CODE_SUCCESS == code) pAdd = NULL, pK3 = NULL;
  if (TSDB_CODE_SUCCESS == code) code = planStbShardMakeBigintValue(-1, &pId);
  if (TSDB_CODE_SUCCESS == code) code = planStbShardMakeBigintOp(OP_TYPE_EQUAL, pMod2, pId, &pEq);
  if (TSDB_CODE_SUCCESS == code) pMod2 = NULL, pId = NULL;
  if (TSDB_CODE_SUCCESS == code) {
    *ppCond = pEq;
    return TSDB_CODE_SUCCESS;
  }
  nodesDestroyNode(pColC);
  nodesDestroyNode(pK1);
  nodesDestroyNode(pMod1);
  nodesDestroyNode(pK2);
  nodesDestroyNode(pAdd);
  nodesDestroyNode(pK3);
  nodesDestroyNode(pMod2);
  nodesDestroyNode(pId);
  nodesDestroyNode(pEq);
  return code;
}

/* The DQC's data scans are read with a per-fetch uid parameter, not as a slice of one stream.
 * A parallel DQC gives every consumer its own execution shard of those scans: each fetch names
 * the shard, so concurrent consumers never meet on one execution. The scan subplan becomes a
 * dynamic scan producer (the shard count is the consumer count). */
static void planMarkStbJoinTableScanShards(SLogicNode* pNode, int32_t shardCnt) {
  if (NULL == pNode) {
    return;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    SLogicNode* pCur = (SLogicNode*)pChild;
    if (NULL == pCur) {
      continue;
    }
    if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pCur)) {
      SScanLogicNode* pScan = (SScanLogicNode*)pCur;
      if (SCAN_TYPE_TABLE == pScan->scanType && pScan->node.dynamicOp && !pScan->node.paraPlan.para.enabled) {
        SParaExecDesc scanDesc = {0};
        scanDesc.enabled = true;
        scanDesc.inputType = PARA_EXEC_TABLE;
        scanDesc.inputMethod = PARA_METHOD_METADATA;
        scanDesc.maxParaCount = shardCnt;
        scanDesc.allowAdjust = false;
        scanDesc.force = false;
        scanDesc.outputMode = OUTPUT_SHARD_KEEP_INPUT;
        scanDesc.fetchMode = PARA_FETCH_CONCURRENT;
        scanDesc.dynamicShards = true;
        scanDesc.dynamicScanSource = true;
        scanDesc.outputDimValid = false;
        scanDesc.parentParaSuggestValid = false;
        scanDesc.selfOutputValid = false;
        scanDesc.isRoot = false;
        pScan->node.paraPlan.para = scanDesc;
      }
      continue;  /* a scan's children are target lists, not plan nodes */
    }
    planMarkStbJoinTableScanShards(pCur, shardCnt);
  }
}

/* A stable-join DQC the parallel stage can cut, found anywhere under the given subtree. */
static SLogicNode* planStbJoinFindCuttableDqc(SLogicNode* pNode) {
  if (NULL == pNode) {
    return NULL;
  }
  if (QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL == nodeType(pNode) && !pNode->paraPlan.para.enabled &&
      !pNode->splitDone) {
    SScanLogicNode* pScans[2] = {NULL, NULL};
    if (planCanCutStableJoin(pNode, pScans)) {
      return pNode;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    SLogicNode* pFound = planStbJoinFindCuttableDqc((SLogicNode*)pChild);
    if (NULL != pFound) {
      return pFound;
    }
  }
  return NULL;
}

/* A stage that publishes its rows as per-shard slices may do so only when every ancestor passes
 * rows through unchanged: an aggregate or sort above it would consume the slices one at a time
 * instead of over the whole result. */
static bool planStbJoinWindowedSlicesAllowed(const SAggLogicNode* pAgg) {
  for (const SLogicNode* p = pAgg->node.pParent; NULL != p; p = p->pParent) {
    if (QUERY_NODE_LOGIC_PLAN_PROJECT != nodeType((const SNode*)p)) {
      return false;
    }
  }
  return true;
}

/* A window join with seqWinGroup stamps every emitted window group with a block group id (the
 * aggregate above emits one row per id change). Each window group belongs to one tag shard, so
 * the aggregate's rows for one shard are final for that shard's groups. */
static bool planStbJoinPostHasSeqWinGroup(const SLogicNode* pDqc) {
  if (NULL == pDqc || QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL != nodeType((const SNode*)pDqc) ||
      NULL == pDqc->pChildren || LIST_LENGTH(pDqc->pChildren) < 2) {
    return false;
  }
  const SNode* pPost = nodesListGetNode(pDqc->pChildren, 1);
  return NULL != pPost && QUERY_NODE_LOGIC_PLAN_JOIN == nodeType(pPost) &&
         ((const SJoinLogicNode*)pPost)->seqWinGroup;
}

/* The local block handoff keeps a scan block as a pointer, which is only valid when the scan and
 * its consumer run in the same process. The stable-join consumers span every scan vgroup, so the
 * single-table shortcut of the time-partition join does not apply here; the case that makes the
 * pointer meaningful is the same one the join rewrite uses: every scan vgroup on one endpoint.
 * With the DQC fragment pinned to that endpoint the scan exchanges become in-process. */
static bool planStbJoinLocalBlockAllowed(SPlanContext* pCxt, SScanLogicNode* pScans[2]) {
  if (pCxt->topicQuery || inStreamCalcClause(pCxt) || inStreamTriggerClause(pCxt)) {
    return false;
  }
  char    addr[TSDB_FQDN_LEN] = {0};
  int32_t port = 0;
  bool    have = false;
  bool    ok0 = planScanVgroupsOnOneEndpoint(pScans[0], addr, &port, &have);
  bool    ok1 = ok0 ? planScanVgroupsOnOneEndpoint(pScans[1], addr, &port, &have) : false;
  planDebug("QID:0x%" PRIx64 ", stable join local block: ok0:%d ok1:%d have:%d addr:%s port:%d, "
            "vg0:%d eps0:%d vg1:%d eps1:%d", pCxt->queryId, (int)ok0, (int)ok1, (int)have, addr, port,
            pScans[0]->pVgroupList == NULL ? -1 : pScans[0]->pVgroupList->numOfVgroups,
            pScans[0]->pVgroupList == NULL || pScans[0]->pVgroupList->numOfVgroups <= 0 ? -1
                : (int)pScans[0]->pVgroupList->vgroups[0].epSet.numOfEps,
            pScans[1]->pVgroupList == NULL ? -1 : pScans[1]->pVgroupList->numOfVgroups,
            pScans[1]->pVgroupList == NULL || pScans[1]->pVgroupList->numOfVgroups <= 0 ? -1
                : (int)pScans[1]->pVgroupList->vgroups[0].epSet.numOfEps);
  return ok1 && have;
}

/* The DQC consumer descriptor: one executor per tag shard; each executor's tag join only sees
 * its own bucket's tags, so its pair list is restricted to those tables. */
static void planStbJoinBuildConsumerDesc(int32_t shardCnt, SParaExecDesc* pDesc) {
  *pDesc = (SParaExecDesc){0};
  pDesc->enabled = true;
  pDesc->inputType = PARA_EXEC_EXCHANGE;
  pDesc->inputMethod = PARA_METHOD_HASH;
  pDesc->maxParaCount = shardCnt;
  pDesc->allowAdjust = false;
  pDesc->force = false;
  pDesc->outputMode = OUTPUT_SHARD_KEEP_INPUT;
  pDesc->fetchMode = PARA_FETCH_CONCURRENT;
  pDesc->serverSelectDimension = false;
  pDesc->serverSelectOutputMode = false;
  pDesc->outputDimValid = true;
  pDesc->outputDim.type = OUTPUT_DIM_COLUMN;
  pDesc->outputDim.numColumns = 0;
}

/* Every parameter-driven data scan under the DQC fragment, in plan order. */
static int32_t planStbJoinCollectTableScans(SLogicNode* pNode, SArray* pScans) {
  if (NULL == pNode || NULL == pScans) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType(pNode)) {
    SScanLogicNode* pScan = (SScanLogicNode*)pNode;
    if (SCAN_TYPE_TABLE == pScan->scanType && pScan->node.dynamicOp && pScan->node.paraPlan.para.enabled) {
      if (NULL == taosArrayPush(pScans, &pNode)) {
        return terrno;
      }
    }
    return TSDB_CODE_SUCCESS;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    int32_t code = planStbJoinCollectTableScans((SLogicNode*)pChild, pScans);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

/* Build the tag-value producers of the stable join inside the parallel fragment that owns
 * pDqc. The DQC's tag scans are replaced by exchanges and moved into producer subplans owned
 * by pOwner; each tag scan carries the plan-time bucket condition whose placeholder every
 * executor patches with its own bucket. */
static int32_t planStbJoinBuildTagProducers(SPlanContext* pCxt, SLogicSubplan* pOwner, SLogicNode* pDqc,
                                            int32_t branchParas, int32_t* pNextGroupId, bool* pLocalBlock) {
  if (NULL == pCxt || NULL == pOwner || NULL == pDqc || NULL == pNextGroupId) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (pLocalBlock != NULL) {
    *pLocalBlock = false;
  }
  SScanLogicNode* pScans[2] = {NULL, NULL};
  if (!planCanCutStableJoin(pDqc, pScans)) {
    return TSDB_CODE_INVALID_PARA;
  }
  bool localBlock = planStbJoinLocalBlockAllowed(pCxt, pScans);
  if (pLocalBlock != NULL) {
    *pLocalBlock = localBlock;
  }
  SJoinLogicNode*      pTagJoin = (SJoinLogicNode*)nodesListGetNode(pDqc->pChildren, 0);
  const SOperatorNode* pEq = (const SOperatorNode*)pTagJoin->pTagEqCond;

  int32_t groupId = *pNextGroupId;
  for (int32_t side = 0; side < 2; ++side) {
    SScanLogicNode*     pScan = pScans[side];
    SExchangeLogicNode* pExchange = NULL;
    int32_t             code = splReplaceWithParaProducerExchange(pOwner, (SLogicNode*)pScan, groupId + side, &pExchange);
    if (TSDB_CODE_SUCCESS != code) {
      planDebug("QID:0x%" PRIx64 ", stable join producer exchange failed, code:%s", pCxt->queryId,
                tstrerror(code));
      return code;
    }
    if (localBlock) {
      /* The DQC consumer is pinned to this endpoint, so the tag blocks can cross as pointers. */
      pExchange->localBlockExchange = true;
    }

    const SNode* pKey = (0 == side) ? pEq->pLeft : pEq->pRight;
    /*
     * The join condition over a derived table references the subquery projection (colId 0),
     * while the scan filter resolves tags by column id against the base table. Use the scan's
     * own target column for the same tag when one matches, so the bucket condition built from
     * it prunes real tables.
     */
    const SColumnNode* pResolved = planStbJoinResolveTagCol(pScan, pKey);
    SNode*             pGroupTag = NULL;
    code = nodesCloneNode(NULL != pResolved ? (const SNode*)pResolved : pKey, &pGroupTag);
    if (TSDB_CODE_SUCCESS == code) {
      code = nodesListMakeStrictAppend(&pScan->pGroupTags, pGroupTag);
    }
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }

    SParaExecDesc scanProducer = {0};
    scanProducer.enabled = true;
    scanProducer.inputType = PARA_EXEC_GROUP;
    scanProducer.inputMethod = PARA_METHOD_RANGE;
    scanProducer.maxParaCount = branchParas;
    scanProducer.allowAdjust = false;
    scanProducer.force = false;
    scanProducer.outputMode = OUTPUT_SHARD_KEEP_INPUT;
    scanProducer.fetchMode = PARA_FETCH_CONCURRENT;
    scanProducer.serverSelectDimension = false;
    scanProducer.serverSelectOutputMode = false;
    scanProducer.durationDimension = false;
    scanProducer.fileSetDimension = false;
    scanProducer.dynamicShards = false;
    scanProducer.outputDimValid = true;
    scanProducer.outputDim.type = OUTPUT_DIM_COLUMN;
    scanProducer.outputDim.numColumns = 0;
    planBuildExchangeParaContract(&scanProducer, &pExchange->paraContract);
    pScan->node.paraPlan.para = scanProducer;

    /* Plan-attached bucket condition (see planStbShardBuildBucketCond); the scan filter only
     * honours plan-attached conditions, and the placeholder bucket is patched per executor. */
    if (NULL != pScan->pGroupTags && LIST_LENGTH(pScan->pGroupTags) > 0) {
      SNode* pGroupCol = nodesListGetNode(pScan->pGroupTags, 0);
      SNode* pBucketCond = NULL;
      int32_t condCode = planStbShardBuildBucketCond(pGroupCol, branchParas, &pBucketCond);
      if (TSDB_CODE_SUCCESS == condCode) {
        condCode = nodesMergeNode(&pScan->pTagCond, &pBucketCond);
        nodesDestroyNode(pBucketCond);
      }
      if (TSDB_CODE_SUCCESS != condCode) {
        return condCode;
      }
    }

    SLogicSubplan* pProducerSubplan = splCreateParaProducerSubplan(pCxt, (SLogicNode*)pScan, groupId + side);
    if (NULL == pProducerSubplan) {
      return terrno;
    }
    splMarkParaOwnedFragment(pProducerSubplan, "stable join tag producer");
    if (localBlock) {
      pProducerSubplan->splitFlag |= SUBPLAN_SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE;
    }
    if (TSDB_CODE_SUCCESS != nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pProducerSubplan)) {
      return terrno;
    }
  }

  /* The group-cache data scans must accept one concurrent fetch stream per consumer executor. */
  planMarkStbJoinTableScanShards(pDqc, branchParas);

  /*
   * These data scans need their own subplans as well: the parallel fragment is para-owned, so
   * the generic split never reaches inside it. Each keeps its dynamic-scan-source descriptor,
   * which the exchange contract turns into named-shard fetches at run time.
   */
  SArray* pTableScans = taosArrayInit(2, POINTER_BYTES);
  if (NULL == pTableScans) {
    return terrno;
  }
  int32_t splitCode = planStbJoinCollectTableScans(pDqc, pTableScans);
  int32_t nextId = groupId + 2;
  for (int32_t i = 0; TSDB_CODE_SUCCESS == splitCode && i < (int32_t)taosArrayGetSize(pTableScans); ++i) {
    SLogicNode*         pScan = *(SLogicNode**)taosArrayGet(pTableScans, i);
    SExchangeLogicNode* pScanExchange = NULL;
    splitCode = splReplaceWithParaProducerExchange(pOwner, pScan, nextId, &pScanExchange);
    if (TSDB_CODE_SUCCESS != splitCode) {
      break;
    }
    planBuildExchangeParaContract(&pScan->paraPlan.para, &pScanExchange->paraContract);
    if (localBlock) {
      /* The in-process fetch carries the scan's child parameter; the parameter lifecycle is
       * serialised per shard before the update, so the data shards hand blocks over by pointer. */
      pScanExchange->localBlockExchange = true;
    }
    SLogicSubplan* pScanSubplan = splCreateParaProducerSubplan(pCxt, pScan, nextId);
    if (NULL == pScanSubplan) {
      splitCode = terrno;
      break;
    }
    if (localBlock) {
      pScanSubplan->splitFlag |= SUBPLAN_SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE;
    }
    splitCode = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pScanSubplan);
    if (TSDB_CODE_SUCCESS == splitCode) {
      ++nextId;
    }
  }
  taosArrayDestroy(pTableScans);
  if (TSDB_CODE_SUCCESS != splitCode) {
    return splitCode;
  }
  *pNextGroupId = nextId;
  return TSDB_CODE_SUCCESS;
}

static void planApplyAutoParaToNodeImpl(SLogicSubplan* pOwner, SLogicNode* pNode, bool ancestorHasLimit,
                                        bool skipScanCut, SPlanAutoParaCtx* pCtx) {
  if (NULL == pNode || NULL == pCtx) {
    return;
  }

  bool pathHasLimit = ancestorHasLimit || NULL != pNode->pLimit || NULL != pNode->pSlimit;
  bool selectedHere = planAutoSelectAggregate(pNode, pathHasLimit, pCtx) ||
                      planAutoSelectSort(pNode, pathHasLimit, pCtx) ||
                      planAutoSelectJoin(pNode, pathHasLimit, pCtx) ||
                      planAutoSelectExtWindow(pNode, pathHasLimit, pCtx) ||
                      planAutoSelectWindow(pNode, pathHasLimit, pCtx) ||
                      planAutoSelectPartition(pNode, pathHasLimit, pCtx) ||
                      (!skipScanCut && planAutoSelectScan(pNode, pathHasLimit, pCtx));

  /*
   * Keep walking after a stage is selected: the query can contain several parallel sharder
   * points (aggregate, window, sort, join, partition). Each rewrite owns its boundary.
   * The exception is a value-range sort: its rewrite consumes the producer subtree down to the
   * scan, so a scan cut nested under it would leave an exchange where the rewrite expects the
   * scan and degrade the plan to the two-phase merging sort.
   */
  (void)selectedHere;
  if (QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType(pNode)) {
    SLogicNode* pWinRoot = getLogicNodeRootNode(pNode);
    if (getOptHint(pNode->pHint, HINT_FAST_INTERVAL) || getOptHint(pNode->pHint, HINT_EX_INTERVAL) ||
        (NULL != pWinRoot &&
         (getOptHint(pWinRoot->pHint, HINT_FAST_INTERVAL) ||
          getOptHint(pWinRoot->pHint, HINT_EX_INTERVAL)))) {
      planDebug("QID:0x%" PRIx64 ", auto para skips hinted interval window subtree, node:%p",
                pCtx->queryId, pNode);
      return;
    }
  }
  bool childSkipScanCut =
      skipScanCut ||
      (selectedHere && QUERY_NODE_LOGIC_PLAN_SORT == nodeType(pNode) && planAutoSortOwnsProducer(pNode));
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    planApplyAutoParaToNodeImpl(pOwner, (SLogicNode*)pChild, pathHasLimit, childSkipScanCut, pCtx);
  }
}

static void planApplyAutoParaToNode(SLogicSubplan* pOwner, SLogicNode* pNode, bool ancestorHasLimit,
                                    SPlanAutoParaCtx* pCtx) {
  planApplyAutoParaToNodeImpl(pOwner, pNode, ancestorHasLimit, false, pCtx);
}

typedef struct SPlanAutoTsFilterCtx {
  bool found;
} SPlanAutoTsFilterCtx;

static EDealRes planAutoFindPrimaryTsFilter(SNode* pNode, void* pContext) {
  if (QUERY_NODE_COLUMN == nodeType(pNode)) {
    const SColumnNode* pCol = (const SColumnNode*)pNode;
    if (COLUMN_TYPE_COLUMN == pCol->colType &&
        (pCol->isPrimTs || PRIMARYKEY_TIMESTAMP_COL_ID == pCol->colId ||
         TSDB_DATA_TYPE_TIMESTAMP == pCol->node.resType.type)) {
      ((SPlanAutoTsFilterCtx*)pContext)->found = true;
      return DEAL_RES_END;
    }
  }
  return DEAL_RES_CONTINUE;
}

static bool planAutoQueryAstHasTimeFilter(SNode* pQuery);

static bool planAutoTableHasTimeFilter(SNode* pTable) {
  if (NULL == pTable) {
    return false;
  }
  ENodeType type = nodeType(pTable);
  if (QUERY_NODE_JOIN_TABLE == type) {
    const SJoinTableNode* pJoin = (const SJoinTableNode*)pTable;
    return planAutoTableHasTimeFilter(pJoin->pLeft) || planAutoTableHasTimeFilter(pJoin->pRight);
  }
  if (QUERY_NODE_TEMP_TABLE == type) {
    return planAutoQueryAstHasTimeFilter(((const STempTableNode*)pTable)->pSubquery);
  }
  return false;
}

static bool planAutoSelectAstHasTimeFilter(SNode* pQuery) {
  if (NULL == pQuery || QUERY_NODE_SELECT_STMT != nodeType(pQuery)) {
    return false;
  }
  const SSelectStmt* pSelect = (const SSelectStmt*)pQuery;
  if (IS_TSWINDOW_SPECIFIED(pSelect->timeRange)) {
    return true;
  }
  if (NULL != pSelect->pWhere) {
    SPlanAutoTsFilterCtx ctx = {.found = false};
    nodesWalkExpr(pSelect->pWhere, planAutoFindPrimaryTsFilter, &ctx);
    if (ctx.found) {
      return true;
    }
  }
  if (NULL != pSelect->pWindow && QUERY_NODE_EXTERNAL_WINDOW == nodeType(pSelect->pWindow)) {
    const SExternalWindowNode* pExt = (const SExternalWindowNode*)pSelect->pWindow;
    if (IS_TSWINDOW_SPECIFIED(pExt->timeRange) || planAutoQueryAstHasTimeFilter(pExt->pSubquery)) {
      return true;
    }
  }
  if (planAutoTableHasTimeFilter(pSelect->pFromTable)) {
    return true;
  }
  SNode* pSubquery = NULL;
  FOREACH(pSubquery, pSelect->pSubQueries) {
    if (planAutoQueryAstHasTimeFilter(pSubquery)) {
      return true;
    }
  }
  return false;
}

static bool planAutoQueryAstHasTimeFilter(SNode* pQuery) {
  if (NULL == pQuery) {
    return false;
  }
  ENodeType type = nodeType(pQuery);
  if (QUERY_NODE_SELECT_STMT == type) {
    return planAutoSelectAstHasTimeFilter(pQuery);
  }
  if (QUERY_NODE_SET_OPERATOR == type) {
    const SSetOperator* pSet = (const SSetOperator*)pQuery;
    for (int32_t i = 0; i < setOperatorChildCount(pSet); ++i) {
      if (planAutoQueryAstHasTimeFilter((SNode*)setOperatorChildAt(pSet, i))) {
        return true;
      }
    }
    SNode* pSubquery = NULL;
    FOREACH(pSubquery, pSet->pSubQueries) {
      if (planAutoQueryAstHasTimeFilter(pSubquery)) {
        return true;
      }
    }
  }
  return false;
}

static bool planAutoQueryHasTimeFilter(const SPlanContext* pCxt) {
  if (NULL == pCxt || NULL == pCxt->pAstRoot) {
    return false;
  }
  return planAutoQueryAstHasTimeFilter(planExtractQueryRoot(pCxt->pAstRoot));
}

typedef struct SPlanAutoFloatAggCtx {
  bool found;
} SPlanAutoFloatAggCtx;

static EDealRes planAutoFindFloatSumAvg(SNode* pNode, void* pContext) {
  if (QUERY_NODE_FUNCTION == nodeType(pNode)) {
    const SFunctionNode* pFunc = (const SFunctionNode*)pNode;
    if ((FUNCTION_TYPE_SUM == pFunc->funcType || FUNCTION_TYPE_AVG == pFunc->funcType) &&
        (TSDB_DATA_TYPE_FLOAT == pFunc->node.resType.type || TSDB_DATA_TYPE_DOUBLE == pFunc->node.resType.type ||
         IS_DECIMAL_TYPE(pFunc->node.resType.type))) {
      ((SPlanAutoFloatAggCtx*)pContext)->found = true;
      return DEAL_RES_END;
    }
  }
  return DEAL_RES_CONTINUE;
}

static bool planAutoLogicHasFloatIntervalAgg(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType((const SNode*)pNode)) {
    const SWindowLogicNode* pWin = (const SWindowLogicNode*)pNode;
    if (WINDOW_TYPE_INTERVAL == pWin->winType && 0 == pWin->partType) {
      SNode* pFuncNode = NULL;
      FOREACH(pFuncNode, pWin->pFuncs) {
        if (QUERY_NODE_FUNCTION == nodeType(pFuncNode)) {
          const SFunctionNode* pFunc = (const SFunctionNode*)pFuncNode;
          if ((FUNCTION_TYPE_SUM == pFunc->funcType || FUNCTION_TYPE_AVG == pFunc->funcType) &&
              (TSDB_DATA_TYPE_FLOAT == pFunc->node.resType.type ||
               TSDB_DATA_TYPE_DOUBLE == pFunc->node.resType.type ||
               IS_DECIMAL_TYPE(pFunc->node.resType.type))) {
            return true;
          }
        }
      }
      SNode* pProj = NULL;
      FOREACH(pProj, pWin->pProjs) {
        SPlanAutoFloatAggCtx ctx = {.found = false};
        nodesWalkExpr(pProj, planAutoFindFloatSumAvg, &ctx);
        if (ctx.found) {
          return true;
        }
      }
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planAutoLogicHasFloatIntervalAgg((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static EDealRes planAutoFindDecimalSumAvg(SNode* pNode, void* pContext) {
  if (QUERY_NODE_FUNCTION == nodeType(pNode)) {
    const SFunctionNode* pFunc = (const SFunctionNode*)pNode;
    if ((FUNCTION_TYPE_SUM == pFunc->funcType || FUNCTION_TYPE_AVG == pFunc->funcType) &&
        IS_DECIMAL_TYPE(pFunc->node.resType.type)) {
      ((SPlanAutoFloatAggCtx*)pContext)->found = true;
      return DEAL_RES_END;
    }
  }
  return DEAL_RES_CONTINUE;
}

static bool planAutoLogicHasDecimalIntervalAgg(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType((const SNode*)pNode)) {
    const SWindowLogicNode* pWin = (const SWindowLogicNode*)pNode;
    if (WINDOW_TYPE_INTERVAL == pWin->winType) {
      SNode* pFuncNode = NULL;
      FOREACH(pFuncNode, pWin->pFuncs) {
        if (QUERY_NODE_FUNCTION == nodeType(pFuncNode)) {
          const SFunctionNode* pFunc = (const SFunctionNode*)pFuncNode;
          if ((FUNCTION_TYPE_SUM == pFunc->funcType || FUNCTION_TYPE_AVG == pFunc->funcType) &&
              IS_DECIMAL_TYPE(pFunc->node.resType.type)) {
            return true;
          }
        }
      }
      SNode* pProj = NULL;
      FOREACH(pProj, pWin->pProjs) {
        SPlanAutoFloatAggCtx ctx = {.found = false};
        nodesWalkExpr(pProj, planAutoFindDecimalSumAvg, &ctx);
        if (ctx.found) {
          return true;
        }
      }
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planAutoLogicHasDecimalIntervalAgg((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static bool planAutoLogicHasWideIntervalAgg(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType((const SNode*)pNode)) {
    const SWindowLogicNode* pWin = (const SWindowLogicNode*)pNode;
    if (WINDOW_TYPE_INTERVAL == pWin->winType) {
      int32_t aggCount = 0;
      SNode*  pFuncNode = NULL;
      FOREACH(pFuncNode, pWin->pFuncs) {
        if (QUERY_NODE_FUNCTION == nodeType(pFuncNode) && fmIsAggFunc(((const SFunctionNode*)pFuncNode)->funcId)) {
          ++aggCount;
        }
      }
      if (aggCount >= 4) {
        return true;
      }
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planAutoLogicHasWideIntervalAgg((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static bool planAutoLogicHasIntervalWindow(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType((const SNode*)pNode)) {
    const SWindowLogicNode* pWin = (const SWindowLogicNode*)pNode;
    if (WINDOW_TYPE_INTERVAL == pWin->winType) {
      return true;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planAutoLogicHasIntervalWindow((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static bool planAutoLogicHasPartitionFillInterval(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType((const SNode*)pNode)) {
    const SWindowLogicNode* pWin = (const SWindowLogicNode*)pNode;
    if (WINDOW_TYPE_INTERVAL == pWin->winType && 0 != pWin->partType && pWin->hasFill) {
      return true;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planAutoLogicHasPartitionFillInterval((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static bool planAutoLogicHasUnpartitionedFillInterval(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType((const SNode*)pNode)) {
    const SWindowLogicNode* pWin = (const SWindowLogicNode*)pNode;
    if (WINDOW_TYPE_INTERVAL == pWin->winType && 0 == pWin->partType && pWin->hasFill) {
      return true;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planAutoLogicHasUnpartitionedFillInterval((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static bool planAutoOrderListHasWstart(const SSelectStmt* pSelect) {
  if (NULL == pSelect || NULL == pSelect->pOrderByList) {
    return false;
  }
  SNode* pOrd = NULL;
  FOREACH(pOrd, pSelect->pOrderByList) {
    if (QUERY_NODE_ORDER_BY_EXPR != nodeType(pOrd)) {
      continue;
    }
    SNode* pExpr = ((const SOrderByExprNode*)pOrd)->pExpr;
    if (NULL != pExpr && QUERY_NODE_COLUMN == nodeType(pExpr)) {
      const SColumnNode* pCol = (const SColumnNode*)pExpr;
      if (NULL != strstr(pCol->colName, "_wstart") || NULL != strstr(pCol->node.aliasName, "_wstart")) {
        return true;
      }
    }
  }
  return false;
}

static bool planAutoIntervalFloatAggStaysSerial(const SPlanContext* pCxt, const SLogicSubplan* pSubplan) {
  if (NULL == pCxt || NULL == pCxt->pAstRoot || NULL == pSubplan) {
    return false;
  }
  SNode* pRoot = planExtractQueryRoot(pCxt->pAstRoot);
  if (NULL == pRoot || QUERY_NODE_SELECT_STMT != nodeType(pRoot)) {
    return false;
  }
  const SSelectStmt* pSelect = (const SSelectStmt*)pRoot;
  bool decD = planAutoLogicHasDecimalIntervalAgg(pSubplan->pNode);
  bool wideD = planAutoLogicHasWideIntervalAgg(pSubplan->pNode);
  if (decD || wideD) {
    return true;
  }
  /*
   * SLIMIT/SOFFSET thread per-partition counters through the window/fill plan. Keep that shape
   * on the serial stable split instead of letting an auto scan cut replace the partition-facing
   * exchange and shuffle its reported rows estimates.
   */
  if (NULL != pSelect->pSlimit && planAutoLogicHasIntervalWindow(pSubplan->pNode)) {
    return true;
  }
  if (planAutoLogicHasUnpartitionedFillInterval(pSubplan->pNode) &&
      !planAutoOrderListHasWstart(pSelect)) {
    return true;
  }
  if (NULL != pSelect->pOrderByList && LIST_LENGTH(pSelect->pOrderByList) > 0) {
    return false;
  }
  if (planAutoLogicHasPartitionFillInterval(pSubplan->pNode)) {
    return true;
  }
  return false;
}

static EDealRes planAutoFindPrimaryTsInFilter(SNode* pNode, void* pContext) {
  if (QUERY_NODE_OPERATOR == nodeType(pNode)) {
    const SOperatorNode* pOp = (const SOperatorNode*)pNode;
    if (OP_TYPE_IN == pOp->opType) {
      SPlanAutoTsFilterCtx tsCtx = {.found = false};
      nodesWalkExpr(pOp->pLeft, planAutoFindPrimaryTsFilter, &tsCtx);
      if (!tsCtx.found && NULL != pOp->pRight) {
        nodesWalkExpr(pOp->pRight, planAutoFindPrimaryTsFilter, &tsCtx);
      }
      if (tsCtx.found) {
        ((SPlanAutoTsFilterCtx*)pContext)->found = true;
        return DEAL_RES_END;
      }
    }
  }
  return DEAL_RES_CONTINUE;
}

static bool planAutoQueryHasPrimaryTsIn(const SPlanContext* pCxt) {
  if (NULL == pCxt || NULL == pCxt->pAstRoot) {
    return false;
  }
  SNode* pRoot = planExtractQueryRoot(pCxt->pAstRoot);
  if (NULL == pRoot || QUERY_NODE_SELECT_STMT != nodeType(pRoot)) {
    return false;
  }
  const SSelectStmt* pSelect = (const SSelectStmt*)pRoot;
  if (NULL == pSelect->pWhere) {
    return false;
  }
  SPlanAutoTsFilterCtx ctx = {.found = false};
  nodesWalkExpr(pSelect->pWhere, planAutoFindPrimaryTsInFilter, &ctx);
  return ctx.found;
}

static bool planAutoRootIsSimpleSubqueryProjection(const SPlanContext* pCxt) {
  if (NULL == pCxt || NULL == pCxt->pAstRoot) {
    return false;
  }
  SNode* pRoot = planExtractQueryRoot(pCxt->pAstRoot);
  if (NULL == pRoot || QUERY_NODE_SELECT_STMT != nodeType(pRoot)) {
    return false;
  }
  const SSelectStmt* pSelect = (const SSelectStmt*)pRoot;
  if (IS_TSWINDOW_SPECIFIED(pSelect->timeRange) || NULL != pSelect->pWhere ||
      NULL == pSelect->pFromTable || QUERY_NODE_TEMP_TABLE != nodeType(pSelect->pFromTable)) {
    return false;
  }
  if (NULL != pSelect->pOrderByList || NULL != pSelect->pLimit || NULL != pSelect->pSlimit ||
      NULL != pSelect->pGroupByList || NULL != pSelect->pPartitionByList || NULL != pSelect->pHaving ||
      NULL != pSelect->pWindow || NULL != pSelect->pWindowList || pSelect->hasAggFuncs || pSelect->isDistinct) {
    return false;
  }
  return true;
}

static bool planAutoSubtreeHasVirtualTagRefFilter(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == nodeType((const SNode*)pNode)) {
    const SVirtualScanLogicNode* pVirtualScan = (const SVirtualScanLogicNode*)pNode;
    if (NULL != pVirtualScan->pTagFilterCond) {
      return true;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planAutoSubtreeHasVirtualTagRefFilter((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static void planApplyAutoParaToUnit(SPlanQueryUnit* pUnit, bool isRootUnit, bool queryHasSubqueries) {
  if (NULL == pUnit || NULL == pUnit->pLogicSubplan) {
    return;
  }
  SPlanContext* pPlanCxt = pUnit->pCtx;
  if (NULL == pPlanCxt || pPlanCxt->topicQuery || pPlanCxt->rSmaQuery ||
      inStreamCalcClause(pPlanCxt) || inStreamTriggerClause(pPlanCxt) ||
      pPlanCxt->splitScan ||
      (isRootUnit && (planAutoQueryHasPrimaryTsIn(pPlanCxt) ||
                      (planAutoQueryHasTimeFilter(pPlanCxt) &&
                       planAutoRootIsSimpleSubqueryProjection(pPlanCxt)))) ||
      planAutoSubtreeHasVirtualTagRefFilter(pUnit->pLogicSubplan->pNode) ||
      planAutoIntervalFloatAggStaysSerial(pPlanCxt, pUnit->pLogicSubplan) ||
      (NULL != pUnit->pLogicSubplan->pNode &&
       QUERY_NODE_LOGIC_PLAN_VNODE_MODIFY == nodeType((const SNode*)pUnit->pLogicSubplan->pNode))) {
    return;
  }
  /*
   * A subquery unit's result is consumed by its enclosing unit or the client through the
   * subquery fetch protocols, which address whole streams (a scalar/EXISTS reader fetches one
   * block and never names a producer shard). A virtual-stable producer is a dynamic fragment
   * whose rows live in hash/keep output shards that protocol cannot address, so a virtual-stable
   * cut stays serial inside every subquery unit. The hint path already keeps these units serial
   * (a specified hint disables automatic cuts outright); this keeps auto mode consistent with it.
   *
   * A root query that references subqueries is cut like any other: its scan filters carry an
   * InitPlan, but the InitPlan is executed once and every execution shard reads the completed
   * result through the subquery fetch protocol (the fetch handler serves each shard from the
   * saved response). Only the subquery units themselves stay serial.
   */
  if (!isRootUnit && planSubtreeIsVirtualStableScan(pUnit->pLogicSubplan->pNode)) {
    planDebug("QID:0x%" PRIx64 ", auto para skips subquery unit %d over a virtual stable",
              pUnit->pCtx->queryId, pUnit->origSubQIdx);
    return;
  }
  if (planSubtreeHasRowsetSource(pUnit->pLogicSubplan->pNode)) {
    planDebug("QID:0x%" PRIx64 ", auto para skips unit over a rowset source", pUnit->pCtx->queryId);
    return;
  }
  if (planSubtreeHasSystemTableScan(pUnit->pLogicSubplan->pNode)) {
    planDebug("QID:0x%" PRIx64 ", auto para skips unit over a system table", pUnit->pCtx->queryId);
    return;
  }
  if (planIsExternalWindowSubquery(pPlanCxt, pPlanCxt->subqueryIndex) && NULL != pPlanCxt->pAstRoot &&
      QUERY_NODE_SELECT_STMT == nodeType(pPlanCxt->pAstRoot) &&
      NULL != ((const SSelectStmt*)pPlanCxt->pAstRoot)->pOrderByList) {
    planDebug("QID:0x%" PRIx64 ", auto para skips unit %d: ordered external-window subquery keeps one stream",
              pPlanCxt->queryId, pUnit->origSubQIdx);
    return;
  }
  (void)queryHasSubqueries;
  SPlanAutoParaCtx ctx = {.pPlanCxt = pUnit->pCtx, .queryId = pUnit->pCtx->queryId};
  planApplyAutoParaToNode(pUnit->pLogicSubplan, pUnit->pLogicSubplan->pNode, false, &ctx);
  if (ctx.selected > 0) {
    planDebug("QID:0x%" PRIx64 ", auto para selected %d aggregate cut(s)", pUnit->pCtx->queryId,
              ctx.selected);
  }
}

/*
 * True when every node on the path from the subplan root down to pTarget (excluding both ends)
 * is row-wise. Such a subplan may be cloned once per input shard. Partitioning is row-wise: it
 * assigns a value-stable group id per row from the key values and can run per input shard.
 * Any other operator (aggregate, sort, window, ...) consumes the whole input in one task, so
 * cloning it per shard would make that operator emit one partial result per shard.
 */
static bool planParaPathIsRowWise(const SLogicNode* pNode, const SLogicNode* pTarget, bool* pFound) {
  if (NULL == pNode || NULL == pTarget || NULL == pFound) {
    return false;
  }
  if (pNode == pTarget) {
    *pFound = true;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    bool found = false;
    bool rowWise = planParaPathIsRowWise((const SLogicNode*)pChild, pTarget, &found);
    if (!found) {
      continue;
    }
    *pFound = true;
    if (!rowWise) {
      return false;
    }
    ENodeType type = nodeType((const SNode*)pNode);
    if ((QUERY_NODE_LOGIC_PLAN_PROJECT != type && QUERY_NODE_LOGIC_PLAN_PARTITION != type) ||
        NULL != pNode->pLimit || NULL != pNode->pSlimit) {
      return false;
    }
    return true;
  }
  *pFound = false;
  return true;
}

/*
 * A grouped aggregate may publish its group shards when the operators above it are row-wise
 * projections/partitions or a final sort: row-wise stages clone per published shard, and
 * qworker keeps a blocking sort/merge operator single while it consumes every published shard.
 * Windows, joins and other stages keep the single-mouth rule.
 */
static bool planParaPathAllowsShardedAgg(const SLogicNode* pNode, const SLogicNode* pTarget, bool* pFound) {
  if (NULL == pNode || NULL == pTarget || NULL == pFound) {
    return false;
  }
  if (pNode == pTarget) {
    *pFound = true;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    bool found = false;
    bool sharded = planParaPathAllowsShardedAgg((const SLogicNode*)pChild, pTarget, &found);
    if (!found) {
      continue;
    }
    *pFound = true;
    if (!sharded) {
      return false;
    }
    ENodeType type = nodeType((const SNode*)pNode);
    if ((QUERY_NODE_LOGIC_PLAN_PROJECT != type && QUERY_NODE_LOGIC_PLAN_SORT != type &&
         QUERY_NODE_LOGIC_PLAN_PARTITION != type) || NULL != pNode->pLimit || NULL != pNode->pSlimit) {
      return false;
    }
    return true;
  }
  *pFound = false;
  return true;
}

/* True when the subtree contains a parallel-enabled aggregate stage. */
static bool planParaSubtreeHasEnabledAgg(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_AGG == nodeType((const SNode*)pNode) && pNode->paraPlan.para.enabled) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planParaSubtreeHasEnabledAgg((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

/* True when the subtree already carries an execution-parallelism stage of its own. */
static bool planParaSubtreeHasEnabledStage(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (pNode->paraPlan.para.enabled) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planParaSubtreeHasEnabledStage((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

/*
 * The stage generates its producer fragment whole and marks it split-owned, so the generic split
 * never builds a boundary inside it. A nested node that depends on such a boundary would run once
 * per producer shard and produce per-shard partial results: an interval window above two producers
 * emits one window row per producer and an outer COUNT then sees two windows; a join above two
 * producers only matches rows inside its own producer's tables; a nested aggregate emits one row
 * per (group, producer) and an outer COUNT/MIN/MAX treats those rows as global group rows.
 *
 * A nested node is safe only when the parallel stage rewrites it too: either an earlier pass of
 * this unit already built its exchange topology (splitDone), or it is the one composition the
 * join rewrite supports -- an enabled join consumer inside an aggregate producer stage, which the
 * later join pass turns into co-partitioned join subplans. Windows have no parallel rewrite yet,
 * so any window in the producer keeps the outer cut serial. Row-wise nodes (project, filter,
 * partition, sort) are always safe: they preserve row identity inside one producer shard.
 */
static bool planParaProducerNeedsSplit(const SLogicNode* pCut, const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  ENodeType type = nodeType((const SNode*)pNode);
  if (QUERY_NODE_LOGIC_PLAN_WINDOW == type || QUERY_NODE_LOGIC_PLAN_WINDOW_FUNC == type ||
      QUERY_NODE_LOGIC_PLAN_SORT == type || QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC == type ||
      QUERY_NODE_LOGIC_PLAN_INTERP_FUNC == type ||
      QUERY_NODE_LOGIC_PLAN_ANALYSIS_FUNC == type || QUERY_NODE_LOGIC_PLAN_FORECAST_FUNC == type ||
      QUERY_NODE_LOGIC_PLAN_FILL == type) {
    return true;
  }
  if (!pNode->splitDone) {
    if (QUERY_NODE_LOGIC_PLAN_AGG == type) {
      return !pNode->paraPlan.para.enabled;
    }
    if (QUERY_NODE_LOGIC_PLAN_JOIN == type && !(NULL != pCut && QUERY_NODE_LOGIC_PLAN_AGG == nodeType((const SNode*)pCut) &&
                                               planParaNodeIsJoinConsumer(pNode))) {
      return true;
    }
  }
  if (QUERY_NODE_LOGIC_PLAN_PROJECT == type && LIST_LENGTH(pNode->pChildren) > 1) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planParaProducerNeedsSplit(pCut, (const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static bool    planNodeHasEnabledPara(const SLogicNode* pNode);

static bool planNodeHintContains(const SLogicNode* pNode, EHintOption hint) {
  if (NULL == pNode) {
    return false;
  }
  SNode* pHintNode = NULL;
  FOREACH(pHintNode, pNode->pHint) {
    if (((SHintNode*)pHintNode)->option == hint) {
      return true;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planNodeHintContains((const SLogicNode*)pChild, hint)) {
      return true;
    }
  }
  return false;
}

/*
 * An operator that asks to be split from its input (the split argument of its PARA_CONTROL
 * rule) keeps its own stage; the input subtree below it runs as a separate fragment wherever
 * a split path for that operator exists. The request itself is recorded on the node when the
 * rule is applied (planApplyParaControlToNode), so the rewrite below only reads the flag.
 */
/*
 * Only a plain table scan directly below the partial aggregate can be cut away from it: an
 * external scan has no vnode table list, a virtual-stable scan owns its child set through the
 * DQC, and a scan that provides the query order must stay one stream. The cut also needs
 * in-process block handoff, so stream and topic queries -- whose tasks are torn down and
 * recreated independently -- keep the fused fragment.
 */
static bool planCanCutAggScan(const SPlanContext* pCxt, const SParaExecDesc* pProducer, SLogicNode* pPartAgg,
                              SLogicNode** ppScan) {
  if (pCxt->topicQuery || inStreamCalcClause((SPlanContext*)pCxt) ||
      inStreamTriggerClause((SPlanContext*)pCxt)) {
    return false;
  }
  if (PARA_EXEC_TABLE != pProducer->inputType && PARA_EXEC_TIME_RANGE != pProducer->inputType) {
    return false;
  }
  if (1 != LIST_LENGTH(pPartAgg->pChildren)) {
    return false;
  }

  SLogicNode* pScan = (SLogicNode*)nodesListGetNode(pPartAgg->pChildren, 0);
  if (QUERY_NODE_LOGIC_PLAN_SCAN != nodeType((SNode*)pScan)) {
    return false;
  }

  const SScanLogicNode* pScanNode = (const SScanLogicNode*)pScan;
  if (SCAN_TYPE_TABLE != pScanNode->scanType || TSDB_SYSTEM_TABLE == pScanNode->tableType ||
      pScanNode->virtualStableScan || pScanNode->sortPrimaryKey || pScanNode->groupSort ||
      pScanNode->groupOrderScan || NULL != pScan->pLimit || NULL != pScan->pSlimit) {
    return false;
  }

  *ppScan = pScan;
  return true;
}

/*
 * Cut the scan of a partial aggregate into its own producer fragment and let the aggregate
 * consume the scan's output shards through an in-process block exchange.
 *
 * Without the cut the scan and the partial aggregate share one execution shard, so the scan's
 * output wait is the aggregate's compute time and the aggregate's input wait is the scan's
 * compute time: the two strictly alternate on one thread. Two fragments let the scan run ahead
 * while the aggregate consumes handed-over blocks.
 *
 * The consumer side is a compute fragment without vgroups: the scale-out clones it once per
 * producer vgroup and pairs every clone with the scan fragment of the same vgroup, and
 * execOnChildNode keeps each pair in one process so the blocks travel as pointers. This is the
 * same topology the SPLIT_SCAN() split builds, with the partial aggregate in the consumer role.
 */
static int32_t planCutAggScanProducer(SPlanContext* pCxt, SLogicSubplan* pAggSubplan, SLogicNode* pScan,
                                      int32_t scanGroupId, SParaExecDesc* pAggPara) {
  SExchangeLogicNode* pScanExchange = NULL;
  int32_t             code = splReplaceWithParaProducerExchange(pAggSubplan, pScan, scanGroupId, &pScanExchange);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to build the scan exchange, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    return code;
  }

  /*
   * A scan rule may already describe this scan; when it does, it governs the scan fragment.
   * Otherwise the scan inherits the aggregate producer's split (same table list, same slices),
   * and only its publication differs: one shard per execution shard, consumed by the aggregate.
   */
  SParaExecDesc scanPara;
  if (pScan->paraPlan.para.enabled) {
    scanPara = pScan->paraPlan.para;
  } else {
    scanPara = *pAggPara;
  }
  scanPara.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  scanPara.fetchMode = PARA_FETCH_CONCURRENT;
  scanPara.dynamicShards = false;
  scanPara.pGroupKeySlots = NULL;
  scanPara.selfOutputValid = false;
  scanPara.selfOutputMode = OUTPUT_SHARD_NONE;
  scanPara.selfOutputShardCount = 0;
  planSetProducerOutputDim(&scanPara);
  planBuildExchangeParaContract(&scanPara, &pScanExchange->paraContract);
  pScanExchange->localBlockExchange = true;

  SLogicSubplan* pScanSubplan = splCreateParaProducerSubplan(pCxt, pScan, scanGroupId);
  if (NULL == pScanSubplan) {
    planError("QID:0x%" PRIx64 ", %s failed to build the scan subplan, code:%s", pCxt->queryId, __func__,
              tstrerror(terrno));
    return terrno;
  }
  pScan->paraPlan.para = scanPara;

  /*
   * The vgroups move to the scan fragment, which is scaled out one task per vgroup. The
   * aggregate keeps none: it is cloned once per producer vgroup and paired with that vgroup's
   * scan task by the scale-out, so a clone never has to choose a vnode of its own.
   */
  if (NULL != pScanSubplan->pVgroupList) {
    taosMemoryFree(pAggSubplan->pVgroupList);
    pAggSubplan->pVgroupList = NULL;
  } else if (NULL != pAggSubplan->pVgroupList) {
    TSWAP(pScanSubplan->pVgroupList, pAggSubplan->pVgroupList);
  }
  pAggSubplan->numOfComputeNodes =
      NULL != pScanSubplan->pVgroupList ? pScanSubplan->pVgroupList->numOfVgroups : 1;
  pAggSubplan->subplanType = SUBPLAN_TYPE_COMPUTE;
  pAggSubplan->execOnChildNode = true;
  pScanSubplan->splitFlag |= SUBPLAN_SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE;

  code = nodesListMakeStrictAppend(&pAggSubplan->pChildren, (SNode*)pScanSubplan);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to attach the scan subplan, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    return code;
  }

  /*
   * The partial aggregate now consumes the scan's published shards instead of slicing the table
   * list itself. Its own publication (keep-input or hash-group for the final aggregate) is
   * unchanged, so the outer exchange contract still holds.
   */
  pAggPara->inputType = PARA_EXEC_EXCHANGE;
  pAggPara->inputMethod = PARA_METHOD_HASH;
  pAggPara->fetchMode = PARA_FETCH_CONCURRENT;
  pAggPara->durationDimension = false;
  pAggPara->fileSetDimension = false;
  /*
   * The fragment's topology is now complete; a later analysis round must not take the partial
   * aggregate for another exchange consumer and cut it again.
   */
  pAggSubplan->pNode->splitDone = true;

  planDebug("QID:0x%" PRIx64 ", %s split scan from the partial aggregate, consumerGroupId:%d, "
            "producerGroupId:%d, shards:%d",
            pCxt->queryId, __func__, pAggSubplan->id.groupId, scanGroupId, pAggPara->maxParaCount);
  return TSDB_CODE_SUCCESS;
}

/*
 * The vgroup list of the first scan a subtree reads. A value-range contract is only sound when
 * the whole producer side is one scan task: every task samples the key domain against its own
 * vnode, so separate tasks would route the same key under different boundaries.
 */
static const SVgroupsInfo* planSubtreeScanVgroups(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return NULL;
  }
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pNode)) {
    return ((const SScanLogicNode*)pNode)->pVgroupList;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    const SVgroupsInfo* pVgroups = planSubtreeScanVgroups((const SLogicNode*)pChild);
    if (pVgroups != NULL) {
      return pVgroups;
    }
  }
  return NULL;
}

/* Decode/encode one routing key with the same bit-level contract the sharder uses. */
static long double planSampleDecodeKey(int8_t type, int64_t raw) {
  switch (type) {
    case TSDB_DATA_TYPE_FLOAT: {
      uint32_t bits = (uint32_t)(uint64_t)raw;
      float    f = 0;
      memcpy(&f, &bits, sizeof(f));
      return (long double)f;
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      uint64_t bits = (uint64_t)raw;
      double   d = 0;
      memcpy(&d, &bits, sizeof(d));
      return (long double)d;
    }
    case TSDB_DATA_TYPE_UTINYINT:  return (long double)(uint8_t)raw;
    case TSDB_DATA_TYPE_USMALLINT: return (long double)(uint16_t)raw;
    case TSDB_DATA_TYPE_UINT:      return (long double)(uint32_t)raw;
    case TSDB_DATA_TYPE_UBIGINT:   return (long double)(uint64_t)raw;
    default:                       return (long double)raw;
  }
}

/* Encode one value into the sharder's order-preserving routing-key space. */
static int64_t planSampleEncodeKey(int8_t type, long double value) {
  switch (type) {
    case TSDB_DATA_TYPE_FLOAT: {
      float    f = (float)value;
      uint32_t bits = 0;
      memcpy(&bits, &f, sizeof(bits));
      uint64_t mapped = (bits & 0x80000000U) ? (~(uint64_t)bits & 0xffffffffULL)
                                             : ((uint64_t)bits | 0x80000000ULL);
      return (int64_t)(mapped << 32);
    }
    case TSDB_DATA_TYPE_DOUBLE: {
      double   d = (double)value;
      uint64_t bits = 0;
      memcpy(&bits, &d, sizeof(bits));
      uint64_t mapped = (bits & 0x8000000000000000ULL) ? ~bits : (bits | 0x8000000000000000ULL);
      return (int64_t)mapped;
    }
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
      return (int64_t)(uint64_t)value;
    default:
      return (int64_t)value;
  }
}

/*
 * Turn the sampled [min, max] into the output shard boundaries, with the same integer rounding
 * and narrow-domain clamp the executing side uses when it samples at task creation. The bounds
 * are plan data, so every producer of a multi-vgroup scan routes by the same shard set.
 */
static SArray* planBuildSampleRangeBounds(const SSampleColumnRange* pSample, int8_t keyType, int32_t shards,
                                          int32_t* pShardCount) {
  if (NULL == pSample || shards < 2) {
    return NULL;
  }
  long double lo = planSampleDecodeKey(keyType, pSample->lo);
  long double hi = planSampleDecodeKey(keyType, pSample->hi);
  if (hi < lo) {
    return NULL;
  }

  int32_t n = shards;
  if (hi - lo < (long double)INT32_MAX) {
    long double width = hi - lo + 1;
    if (width >= 1 && width < (long double)n) {
      n = (int32_t)width;
      if (n <= 1) {
        return NULL;
      }
    }
  }
  *pShardCount = n;

  SArray* pBounds = taosArrayInit(n - 1, sizeof(int64_t));
  if (NULL == pBounds) {
    return NULL;
  }
  for (int32_t i = 1; i < n; ++i) {
    long double v = lo + floorl((hi - lo) * (long double)i / (long double)n + 0.5L);
    if (v <= lo) {
      v = lo + 1;
    }
    if (v > hi) {
      v = hi;
    }
    int64_t bound = planSampleEncodeKey(keyType, v);
    if (NULL == taosArrayPush(pBounds, &bound)) {
      taosArrayDestroy(pBounds);
      return NULL;
    }
  }
  return pBounds;
}

/*
 * Explicit interior boundaries from a manual rule: the values are already in the routing-key
 * space (the plan encodes sample-derived bounds the same way), so they are copied verbatim.
 * The client-side task cap still limits how many shards a plan may carry; extra trailing
 * boundaries are dropped and rows above the last kept one share the top shard.
 */
static SArray* planBuildHintRangeBounds(const int64_t* pBounds, int32_t count, int32_t* pShardCount) {
  if (NULL == pBounds || count <= 0 || NULL == pShardCount) {
    return NULL;
  }
  int32_t cap = planParaTaskCap();
  if (count + 1 > cap) {
    count = cap - 1;
  }
  if (count < 1) {
    return NULL;
  }
  SArray* pArray = taosArrayInit(count, sizeof(int64_t));
  if (NULL == pArray) {
    return NULL;
  }
  for (int32_t i = 0; i < count; ++i) {
    if (NULL == taosArrayPush(pArray, &pBounds[i])) {
      taosArrayDestroy(pArray);
      return NULL;
    }
  }
  *pShardCount = count + 1;
  return pArray;
}

/*
 * Deterministic interior boundaries for a manual value-range sort whose producer runs as several
 * tasks (a super-table or a multi-vgroup scan). Every task reads the same boundary set from the
 * plan, so task-local sampling cannot disagree and break the ordered shard concatenation.
 * Integral keys split their native value domain; floating-point keys split the unsigned
 * order-preserving bit encoding used by the sharder.
 */
static SArray* planBuildStaticRangeBounds(int8_t keyType, int32_t shards) {
  if (shards < 2) {
    return NULL;
  }
  SArray* pBounds = taosArrayInit(shards - 1, sizeof(int64_t));
  if (NULL == pBounds) {
    return NULL;
  }
  if (TSDB_DATA_TYPE_FLOAT == keyType || TSDB_DATA_TYPE_DOUBLE == keyType) {
    uint64_t step = UINT64_MAX / (uint64_t)shards;
    for (int32_t i = 1; i < shards; ++i) {
      int64_t bound = (int64_t)(step * (uint64_t)i);
      if (NULL == taosArrayPush(pBounds, &bound)) {
        taosArrayDestroy(pBounds);
        return NULL;
      }
    }
    return pBounds;
  }
  long double lo = 0;
  long double hi = 0;
  bool        isUnsigned = false;
  switch (keyType) {
    case TSDB_DATA_TYPE_TINYINT:   lo = -128; hi = 127; break;
    case TSDB_DATA_TYPE_SMALLINT:  lo = -32768; hi = 32767; break;
    case TSDB_DATA_TYPE_INT:       lo = -2147483648.0L; hi = 2147483647.0L; break;
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
      lo = -4611686018427387904.0L;
      hi = 4611686018427387904.0L;
      break;
    case TSDB_DATA_TYPE_UTINYINT:  isUnsigned = true; lo = 0; hi = 255; break;
    case TSDB_DATA_TYPE_USMALLINT: isUnsigned = true; lo = 0; hi = 65535; break;
    case TSDB_DATA_TYPE_UINT:      isUnsigned = true; lo = 0; hi = 4294967295.0L; break;
    case TSDB_DATA_TYPE_UBIGINT:
      isUnsigned = true;
      lo = 0;
      hi = 4611686018427387904.0L;
      break;
    default:
      taosArrayDestroy(pBounds);
      return NULL;
  }
  for (int32_t i = 1; i < shards; ++i) {
    long double v = lo + floorl((hi - lo) * (long double)i / (long double)shards + 0.5L);
    int64_t     bound = isUnsigned ? (int64_t)(uint64_t)v : (int64_t)v;
    if (NULL == taosArrayPush(pBounds, &bound)) {
      taosArrayDestroy(pBounds);
      return NULL;
    }
  }
  return pBounds;
}

/*
 * True when the scan itself produces the grouping: GROUP BY tbname is pushed into the scan as
 * its group tags, and every table is one group. Combined with a TABLE producer cut -- each table
 * belongs to exactly one shard -- a producer's aggregate rows are already final for its groups.
 */
static bool planScanGroupsByTbname(const SLogicNode* pNode) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_SCAN != nodeType((const SNode*)pNode)) {
    return false;
  }
  const SScanLogicNode* pScan = (const SScanLogicNode*)pNode;
  if (NULL == pScan->pGroupTags || 1 != LIST_LENGTH(pScan->pGroupTags)) {
    return false;
  }
  const SNode* pTag = nodesListGetNode(pScan->pGroupTags, 0);
  return NULL != pTag && QUERY_NODE_FUNCTION == nodeType(pTag) &&
         (0 == strcmp(((const SFunctionNode*)pTag)->functionName, "tbname"));
}

/*
 * A single tag-column grouping: the scan groups its tables by one tag value. Unlike tbname a
 * tag value may span tables, so a TABLE slice does not necessarily own whole groups; the
 * producer's partial rows must be routed by group id before a per-shard consumer may treat
 * them as final.
 */
static bool planScanGroupsBySingleTagColumn(const SLogicNode* pNode) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_SCAN != nodeType((const SNode*)pNode)) {
    return false;
  }
  const SScanLogicNode* pScan = (const SScanLogicNode*)pNode;
  if (NULL == pScan->pGroupTags || 1 != LIST_LENGTH(pScan->pGroupTags)) {
    return false;
  }
  const SNode* pTag = nodesListGetNode(pScan->pGroupTags, 0);
  return NULL != pTag && QUERY_NODE_COLUMN == nodeType(pTag);
}

/*
 * A global aggregate whose functions are all DISTINCT over the same single argument is
 * equivalent to the outer aggregate over one row per distinct argument value:
 *
 *   COUNT(DISTINCT x) ... FROM t  ==  outer COUNT(x) ... FROM (GROUP BY x)
 *
 * The inner grouped aggregate is a normal distributable aggregate (partial states per input
 * shard, merged by group key shards), so its aggregation work runs in parallel; the outer
 * aggregate then sees only the distinct rows.  Only the shapes whose non-distinct outer function
 * over one row per distinct value is exact (COUNT/SUM/AVG/MIN/MAX of the same one argument) are
 * rewritten; anything else keeps the existing plan.
 */
static bool planGlobalDistinctRewritable(const SAggLogicNode* pAgg) {
  if (NULL == pAgg || NULL == pAgg->pAggFuncs || LIST_LENGTH(pAgg->pAggFuncs) <= 0 ||
      (NULL != pAgg->pGroupKeys && LIST_LENGTH(pAgg->pGroupKeys) > 0) ||
      (NULL != pAgg->pTsmaSubplans && LIST_LENGTH(pAgg->pTsmaSubplans) > 0) ||
      NULL != pAgg->node.pLimit || NULL != pAgg->node.pSlimit || NULL != pAgg->node.pConditions) {
    return false;
  }
  const SNode* pArg = NULL;
  bool         hasDistinct = false;
  SNode*       pFuncNode = NULL;
  FOREACH(pFuncNode, pAgg->pAggFuncs) {
    if (QUERY_NODE_FUNCTION != nodeType(pFuncNode)) {
      return false;
    }
    const SFunctionNode* pFunc = (const SFunctionNode*)pFuncNode;
    if (!fmIsAggFunc(pFunc->funcId) || NULL == pFunc->pParameterList ||
        1 != LIST_LENGTH(pFunc->pParameterList)) {
      return false;
    }
    switch (pFunc->funcType) {
      case FUNCTION_TYPE_COUNT:
      case FUNCTION_TYPE_SUM:
      case FUNCTION_TYPE_AVG:
        if (!pFunc->isDistinct) {
          return false;
        }
        hasDistinct = true;
        break;
      case FUNCTION_TYPE_MIN:
      case FUNCTION_TYPE_MAX:
        /*
         * The parser clears DISTINCT on MIN/MAX (it is a no-op over the whole input), so a
         * non-distinct MIN/MAX over the same argument as the DISTINCT functions stays exact when
         * evaluated over one row per distinct argument value.
         */
        hasDistinct = hasDistinct || pFunc->isDistinct;
        break;
      default:
        return false;
    }
    if (fmIsIndefiniteRowsFunc(pFunc->funcId) || fmIsCumulativeFunc(pFunc->funcId)) {
      return false;
    }
    const SNode* pParam = nodesListGetNode(pFunc->pParameterList, 0);
    if (NULL == pParam) {
      return false;
    }
    if (NULL == pArg) {
      pArg = pParam;
    } else if (!nodesEqualNode(pArg, pParam)) {
      return false;
    }
  }
  return hasDistinct && NULL != pArg;
}

static bool planGlobalDistinctSameArg(const SAggLogicNode* pAgg, SNode** ppArg) {
  if (NULL == ppArg || !planGlobalDistinctRewritable(pAgg)) {
    return false;
  }
  const SFunctionNode* pFirst = (const SFunctionNode*)nodesListGetNode(pAgg->pAggFuncs, 0);
  SNode*               pArg = NULL;
  if (TSDB_CODE_SUCCESS != nodesCloneNode(nodesListGetNode(pFirst->pParameterList, 0), &pArg)) {
    return false;
  }
  *ppArg = pArg;
  return true;
}

static int32_t planRewriteGlobalDistinctAggregate(SLogicNode* pAggNode, bool* pRewritten) {
  *pRewritten = false;
  if (NULL == pAggNode || QUERY_NODE_LOGIC_PLAN_AGG != nodeType((SNode*)pAggNode) ||
      !pAggNode->paraPlan.para.enabled) {
    return TSDB_CODE_SUCCESS;
  }
  SAggLogicNode* pAgg = (SAggLogicNode*)pAggNode;
  SNode*         pArg = NULL;
  if (!planGlobalDistinctSameArg(pAgg, &pArg)) {
    return TSDB_CODE_SUCCESS;
  }

  int32_t           code = TSDB_CODE_SUCCESS;
  SAggLogicNode*    pInner = NULL;
  SNode*            pSet = NULL;
  SNode*            pSetParam = NULL;
  SFunctionNode*    pKeyFunc = NULL;

  code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_AGG, (SNode**)&pInner);
  if (TSDB_CODE_SUCCESS == code && NULL == pInner) {
    code = TSDB_CODE_PLAN_INTERNAL_ERROR;
  }
  if (TSDB_CODE_SUCCESS == code) {
    pInner->node.precision = pAggNode->precision;
    pInner->node.dynamicOp = pAggNode->dynamicOp;
    pInner->node.inputTsOrder = pAggNode->inputTsOrder;
    pInner->node.outputTsOrder = pAggNode->outputTsOrder;
    pInner->node.requireDataOrder = DATA_ORDER_LEVEL_NONE;
    pInner->node.resultDataOrder = DATA_ORDER_LEVEL_NONE;
    pInner->node.groupAction = GROUP_ACTION_NONE;
    pInner->node.stmtRoot = false;
    pInner->hasGroup = true;
    pInner->isGroupTb = false;
    pInner->isPartTb = false;
    pInner->hasGroupKeyOptimized = false;
  }

  if (TSDB_CODE_SUCCESS == code) {
    code = nodesMakeNode(QUERY_NODE_GROUPING_SET, (SNode**)&pSet);
    if (TSDB_CODE_SUCCESS == code && NULL != pSet) {
      ((SGroupingSetNode*)pSet)->groupingSetType = GP_TYPE_NORMAL;
      code = nodesCloneNode(pArg, &pSetParam);
      if (TSDB_CODE_SUCCESS == code && NULL != pSetParam) {
        code = nodesListMakeStrictAppend(&((SGroupingSetNode*)pSet)->pParameterList, pSetParam);
        pSetParam = NULL;  // consumed or destroyed by StrictAppend
      }
    }
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pSet) {
    code = nodesListMakeStrictAppend(&pInner->pGroupKeys, pSet);
    pSet = NULL;  // consumed or destroyed by StrictAppend
  }
  if (TSDB_CODE_SUCCESS == code) {
    pKeyFunc = createGroupKeyAggFunc((SExprNode*)pArg);
    if (NULL == pKeyFunc) {
      code = terrno;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pInner->pAggFuncs, (SNode*)pKeyFunc);
    pKeyFunc = NULL;  // consumed or destroyed by StrictAppend
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = createColumnByRewriteExprs(pInner->pAggFuncs, &pInner->node.pTargets);
  }
  SNode* pArgCol = TSDB_CODE_SUCCESS == code && NULL != pInner->node.pTargets
                       ? nodesListGetNode(pInner->node.pTargets, 0)
                       : NULL;
  if (TSDB_CODE_SUCCESS == code && NULL == pArgCol) {
    code = TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  /* Rewrite the outer functions to non-distinct functions over the inner distinct-key column. */
  SNode* pFuncNode = NULL;
  FOREACH(pFuncNode, pAgg->pAggFuncs) {
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
    SFunctionNode* pFunc = (SFunctionNode*)pFuncNode;
    SNode*         pColClone = NULL;
    code = nodesCloneNode(pArgCol, &pColClone);
    if (TSDB_CODE_SUCCESS == code && NULL != pColClone) {
      nodesDestroyList(pFunc->pParameterList);
      pFunc->pParameterList = NULL;
      code = nodesListMakeStrictAppend(&pFunc->pParameterList, pColClone);
    }
    if (TSDB_CODE_SUCCESS == code) {
      pFunc->isDistinct = false;
    }
  }

  SLogicNode* pInput = NULL;
  if (TSDB_CODE_SUCCESS == code) {
    pInput = planDetachOnlyChild(pAggNode);
    if (NULL == pInput) {
      code = TSDB_CODE_PLAN_INTERNAL_ERROR;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pInner->node.pChildren, (SNode*)pInput);
    if (TSDB_CODE_SUCCESS == code) {
      pInput->pParent = (SLogicNode*)pInner;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pAggNode->pChildren, (SNode*)pInner);
    if (TSDB_CODE_SUCCESS == code) {
      pInner->node.pParent = pAggNode;
    } else {
      pInner = NULL;  // destroyed by StrictAppend
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    pInner->node.paraPlan = pAggNode->paraPlan;
    pInner->node.paraPlan.para.pRangeBoundsOwned = false;  // borrowed from the outer aggregate
    /*
     * The inner grouped aggregate is the parallel stage; force the ordinary two-phase partial
     * aggregate shape instead of the automatic value-range/hash shuffle decision (the outer
     * aggregate is a non-row-wise consumer and keeps the merged single-mouth stream).
     */
    pInner->node.paraPlan.para.outputMode = OUTPUT_SHARD_HASH_GROUP;
    pInner->node.paraPlan.para.outputDimValid = true;
    pInner->node.paraPlan.para.outputDim.type = OUTPUT_DIM_COLUMN;
    pInner->node.paraPlan.para.outputDim.numColumns = 0;
    pInner->node.paraPlan.para.inputType = PARA_EXEC_EXCHANGE;
    pInner->node.paraPlan.para.inputMethod = PARA_METHOD_HASH;
    pInner->node.paraPlan.para.fetchMode = PARA_FETCH_CONCURRENT;
    pInner->node.paraPlan.para.selfOutputValid = false;
    pInner->node.paraPlan.para.selfOutputMode = OUTPUT_SHARD_NONE;
    pInner->node.paraPlan.para.selfOutputShardCount = 0;
    pInner->node.paraPlan.shuffleFirst = false;
    pInner->node.paraPlan.rangeShuffleFirst = false;
    pInner->node.paraPlan.ruleSpecifiedAggregate = true;
    planClearParaControl(pAggNode);
    *pRewritten = true;
  }

  nodesDestroyNode((SNode*)pKeyFunc);
  if (NULL != pSetParam) {
    nodesDestroyNode(pSetParam);
  }
  if (NULL != pSet) {
    nodesDestroyNode(pSet);
  }
  if (NULL != pArg) {
    nodesDestroyNode(pArg);
  }
  if (TSDB_CODE_SUCCESS != code && NULL != pInner) {
    nodesDestroyNode((SNode*)pInner);
  }
  return code;
}

static int32_t planRewriteParaAggTopology(SPlanContext* pCxt, SPlanParaRewriteTarget* pTarget, SArray* pAdded) {
  SLogicSubplan* pOwner = pTarget->pSubplan;
  SLogicNode*    pAggNode = pTarget->pAgg;
  SAggLogicNode* pAgg = (SAggLogicNode*)pAggNode;

  bool distinctRewritten = false;
  int32_t distinctCode = planRewriteGlobalDistinctAggregate(pAggNode, &distinctRewritten);
  if (TSDB_CODE_SUCCESS != distinctCode) {
    planError("QID:0x%" PRIx64 ", %s failed to rewrite global DISTINCT aggregate, code:%s", pCxt->queryId,
              __func__, tstrerror(distinctCode));
    return distinctCode;
  }
  if (distinctRewritten) {
    planDebug("QID:0x%" PRIx64 ", %s rewrote global DISTINCT aggregate into grouped inner producer, groupId:%d",
              pCxt->queryId, __func__, pOwner->id.groupId);
    return TSDB_CODE_SUCCESS;
  }

  /*
   * A finite limit in this subplan is a global row limit, and the stage has no single-mouth
   * final output that can apply it once. Refuse the cut here instead of relying on the control
   * pass to have seen it: the limit may sit on any ancestor, and the subplan is the execution
   * unit whose fan-out would multiply it.
   */
  if (planParaSubtreeHasLimit(pOwner->pNode)) {
    planDebug("QID:0x%" PRIx64 ", parallel aggregate stays serial: limit in the same subplan, groupId:%d, "
              "agg:%p",
              pCxt->queryId, pOwner->id.groupId, pAggNode);
    planClearParaControl(pAggNode);
    return TSDB_CODE_SUCCESS;
  }

  if (LIST_LENGTH(pAgg->node.pChildren) != 1) {
    planError("QID:0x%" PRIx64 ", %s parallel aggregate must have exactly one input, children:%d",
              pCxt->queryId, __func__, (int)LIST_LENGTH(pAgg->node.pChildren));
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  const SLogicNode* pAggInput = (const SLogicNode*)nodesListGetNode(pAgg->node.pChildren, 0);
  /* A window join with seqWinGroup stamps every emitted window group with a block group id.
   * When the join is time-partitioned, each window group belongs to exactly one time shard, so
   * the aggregate rows of a shard are final for that shard's window groups. */
  bool seqWinTimeJoin =
      NULL != pAggInput && QUERY_NODE_LOGIC_PLAN_JOIN == nodeType((SNode*)pAggInput) &&
      ((const SJoinLogicNode*)pAggInput)->seqWinGroup &&
      planJoinTimePartitionInfo((const SJoinLogicNode*)pAggInput, NULL);
  /* The stable-join fragment owns its own partition: the aggregate stage composes with it by
   * wrapping the DQC subtree in a partial producer and merging its shards above. */
  SLogicNode* pStbDqc = planStbJoinFindCuttableDqc((SLogicNode*)pAggInput);
  /* A global aggregate composes as a partial producer per tag shard plus one final merge above
   * it. A grouped aggregate still needs the group-shard fan-out of its own stage, so it keeps
   * the serial stable join until that composition is designed. */
  bool stbJoinWindowedAgg =
      NULL != pStbDqc && planStbJoinPostHasSeqWinGroup(pStbDqc) && planStbJoinWindowedSlicesAllowed(pAgg);
  bool stbJoinComposition = NULL != pStbDqc && (NULL == pAgg->pGroupKeys || 0 == LIST_LENGTH(pAgg->pGroupKeys));
  if (!stbJoinComposition && planParaProducerNeedsSplit(pAggNode, pAggInput)) {
    bool timeJoinBoundary = NULL != pAggInput && QUERY_NODE_LOGIC_PLAN_JOIN == nodeType((SNode*)pAggInput) &&
                            planParaNodeIsJoinConsumer(pAggInput) &&
                            planJoinTimePartitionInfo((const SJoinLogicNode*)pAggInput, NULL) &&
                            planJoinTimeBoundariesAreSorts(pAggInput);
    if (!timeJoinBoundary) {
      planDebug("QID:0x%" PRIx64 ", parallel aggregate stays serial: the producer hides a boundary the split owns, "
                "groupId:%d, agg:%p",
                pCxt->queryId, pOwner->id.groupId, pAggNode);
      planClearParaControl(pAggNode);
      return TSDB_CODE_SUCCESS;
    }
    planDebug("QID:0x%" PRIx64 ", parallel aggregate over a time-partitionable join, groupId:%d, agg:%p",
              pCxt->queryId, pOwner->id.groupId, pAggNode);
  }

  /*
   * An aggregate stacked directly on another parallel aggregate composes two fan-out/fan-in
   * stages on the same subplan. Shard completion and buffer draining of the inner stage can
   * overlap the outer stage's rescan, which produced both dropped groups and endless retries.
   * Keep the composition serial until the stage hand-off is proven safe: run one parallel
   * aggregate stage per subplan, bottom-up.
   */
  if (planParaSubtreeHasEnabledAgg((const SLogicNode*)nodesListGetNode(pAgg->node.pChildren, 0))) {
    planDebug("QID:0x%" PRIx64 ", parallel aggregate stays serial: input already has a parallel aggregate, "
              "groupId:%d, agg:%p",
              pCxt->queryId, pOwner->id.groupId, pAggNode);
    planClearParaControl(pAggNode);
    return TSDB_CODE_SUCCESS;
  }

  bool hasGroupKeys = NULL != pAgg->pGroupKeys && LIST_LENGTH(pAgg->pGroupKeys) > 0;
  /*
   * A grouped final aggregate normally republishes group-key shards. When a non-row-wise
   * operator (another aggregate, sort, window, ...) sits above it in the same subplan, that
   * operator must see every shard in one task: publishing shards would make qworker clone the
   * whole subplan per input shard and the ancestor would run once per shard.
   */
  bool pathFound = false;
  bool rowWisePath = planParaPathIsRowWise(pOwner->pNode, pAggNode, &pathFound);
  bool shardPathFound = false;
  bool shardablePath = pathFound && rowWisePath
                           ? true
                           : planParaPathAllowsShardedAgg(pOwner->pNode, pAggNode, &shardPathFound);
  if (hasGroupKeys && pathFound && !rowWisePath && !shardablePath) {
    pAggNode->paraPlan.para.outputMode = OUTPUT_SHARD_NONE;
    pAggNode->paraPlan.para.outputDim.type = OUTPUT_DIM_NONE;
    pAggNode->paraPlan.para.outputDim.numColumns = 0;
    planDebug("QID:0x%" PRIx64 ", grouped aggregate keeps a single mouth: non-row-wise operator above it, groupId:%d",
              pCxt->queryId, pOwner->id.groupId);
  }
  planDebug("QID:0x%" PRIx64 ", parallel aggregate limit shape, groupId:%d, aggLimit:%d aggSlimit:%d inputLimit:%d",
            pCxt->queryId, pOwner->id.groupId, NULL != pAggNode->pLimit, NULL != pAggNode->pSlimit,
            planParaSubtreeHasLimit((const SLogicNode*)nodesListGetNode(pAgg->node.pChildren, 0)));

  SParaExecDesc producer = pAggNode->paraPlan.para;
  planSetParentSuggest(&producer, &pAggNode->paraPlan.para);
  EParaExecInput producerInput = pAggNode->paraPlan.producerInputType;
  SLogicNode*   pProducerInput = (SLogicNode*)nodesListGetNode(pAgg->node.pChildren, 0);
  if (PARA_EXEC_GROUP == producerInput && !planParaPrepareGroupOrderedInput(pProducerInput) &&
      !planSubtreeIsSingleInfluxTagScan(pProducerInput)) {
    planDebug("QID:0x%" PRIx64 ", group-range producer falls back to TABLE: the scan has no tag groups, groupId:%d",
              pCxt->queryId, pOwner->id.groupId);
    producerInput = PARA_EXEC_TABLE;
  }
  if (PARA_EXEC_TABLE != producerInput && PARA_EXEC_TIME_RANGE != producerInput &&
      PARA_EXEC_GROUP != producerInput && PARA_EXEC_BLOCK_RANGE != producerInput) {
    producerInput = PARA_EXEC_TABLE;  // every other dimension is not a producer split yet
  }
  producer.inputType = producerInput;
  /*
   * A TABLE cut does not need a group-ordered scan. The auto selector materialises group order
   * as a candidate for the server's GROUP dimension, but when the cut stays TABLE the aggregate
   * hashes its group keys itself: keeping groupSort would send the scan down the
   * group-sequential reader path, which rebinds the reader once per group (per table for
   * GROUP BY tbname) instead of scanning the shard's table list in one pass. Measured on the
   * 100k-child table tbname case: ~3.2ms/table for the group-sequential path against ~42us/table for
   * the plain scan.
   */
  if (PARA_EXEC_TABLE == producerInput) {
    int32_t         scanCount = 0;
    SScanLogicNode* pGroupedScan = planParaFindSingleScanMutable(pProducerInput, &scanCount);
    if (NULL != pGroupedScan && 1 == scanCount && pGroupedScan->groupSort && NULL != pGroupedScan->pGroupTags &&
        1 == LIST_LENGTH(pGroupedScan->pGroupTags)) {
      const SNode* pTag = nodesListGetNode(pGroupedScan->pGroupTags, 0);
      bool isTbname = NULL != pTag && QUERY_NODE_FUNCTION == nodeType(pTag) &&
                      0 == strcmp(((const SFunctionNode*)pTag)->functionName, "tbname");
      bool isTagColumn = NULL != pTag && QUERY_NODE_COLUMN == nodeType(pTag);
      if (isTbname || isTagColumn) {
        pGroupedScan->groupSort = false;
        planDebug("QID:0x%" PRIx64 ", %s TABLE cut clears the group-ordered scan, groupId:%d, tbname:%d",
                  pCxt->queryId, __func__, pOwner->id.groupId, (int)isTbname);
      }
    }
  }
  /*
   * A virtual stable's child list only exists at run time, so the plan cannot fix its shard
   * slices. The subplan is prepared for parallelism instead: it runs as one shard and the
   * virtual-table scan splits grow further shards on demand, each named by the fetch that needs
   * it. The DQC below the cut derives every shard's child subset from the same descriptor.
   */
  bool dynamicVstable = planSubtreeIsVirtualStableScan(pProducerInput);
  producer.dynamicShards = dynamicVstable;
  /*
   * A dynamic virtual-stable producer fixes its execution-shard set at run time inside the DQC;
   * there is no preprocess-time parallel set for the client to adjust afterwards. Keeping the
   * allow-adjust contract would let the scheduler drive a para-set update against a fragment
   * that owns its own shard lifecycle, so the hint's adjustment request is dropped here.
   */
  if (dynamicVstable) {
    producer.allowAdjust = false;
  }
  producer.inputMethod = dynamicVstable ? PARA_METHOD_METADATA : PARA_METHOD_RANGE;
  if (stbJoinComposition) {
    /*
     * The stable-join fragment partitions itself by tag value: its DQC consumer reads one input
     * shard per executor and each executor publishes one partial result. Keep that exchange
     * contract as the producer descriptor instead of the default table/range projection. A
     * manual rule sets the bucket count through its generic option text (buckets=N).
     */
    int32_t stbBuckets = pAggNode->paraPlan.stbJoinBuckets;
    if (stbBuckets < 2) {
      stbBuckets = PLAN_STB_JOIN_BUCKETS_DEFAULT;
    } else if (stbBuckets > PLAN_STB_JOIN_BUCKETS_MAX) {
      stbBuckets = PLAN_STB_JOIN_BUCKETS_MAX;
    }
    planStbJoinBuildConsumerDesc(stbBuckets, &producer);
    if (stbJoinWindowedAgg) {
      /*
       * Each partial shard owns its window groups, so its rows are final for those groups: let
       * every producer clone publish its rows as its own KEEP shard. The final consumer then
       * runs one clone per shard instead of pulling every shard into a single mouth.
       */
      producer.selfOutputValid = true;
      producer.selfOutputMode = OUTPUT_SHARD_KEEP_INPUT;
      producer.selfOutputShardCount = TMAX(stbBuckets, 1);
    } else {
      producer.selfOutputValid = false;
      producer.selfOutputMode = OUTPUT_SHARD_NONE;
      producer.selfOutputShardCount = 0;
    }
    producer.outputDimValid = true;
    producer.outputDim.type = OUTPUT_DIM_COLUMN;
    producer.outputDim.numColumns = 0;
    if (stbJoinWindowedAgg) {
      /*
       * Every window group is computed inside exactly one tag shard, so one consumer clone per
       * published shard merges only its own groups and publishes them as its own ordered KEEP
       * shard; the sink concatenates the slices and no cross-shard merge runs.
       */
      SParaExecDesc shardConsumer = pAggNode->paraPlan.para;
      shardConsumer.inputType = PARA_EXEC_EXCHANGE;
      shardConsumer.inputMethod = PARA_METHOD_HASH;
      shardConsumer.outputMode = OUTPUT_SHARD_KEEP_INPUT;
      shardConsumer.selfOutputValid = true;
      shardConsumer.selfOutputMode = OUTPUT_SHARD_KEEP_INPUT;
      shardConsumer.selfOutputShardCount = TMAX(producer.maxParaCount, 1);
      shardConsumer.shardOrderedOutput = true;
      shardConsumer.fetchMode = PARA_FETCH_CONCURRENT;
      shardConsumer.outputDimValid = true;
      shardConsumer.outputDim.type = OUTPUT_DIM_COLUMN;
      shardConsumer.outputDim.numColumns = 0;
      shardConsumer.serverSelectDimension = false;
      shardConsumer.serverSelectOutputMode = false;
      pAggNode->paraPlan.para = shardConsumer;
    }
  }
  /*
   * An external tag producer honours the requested method: HASH is a remote
   * MD5-prefix split and needs no value domain, while RANGE is the enumerated
   * value-set split.  Every other producer split uses ordinal ranges.
   */
  if (PARA_EXEC_GROUP == producerInput && planSubtreeIsSingleInfluxTagScan(pProducerInput) &&
      PARA_METHOD_HASH == pAggNode->paraPlan.producerInputMethod) {
    producer.inputMethod = PARA_METHOD_HASH;
  }
  /*
   * A28: bound ordinary-column grouping unless the hint forces the count.
   * A tag-value/tag-hash producer partitions rows by the very keys being
   * grouped, so no shard duplicates another shard's group state and the cap
   * does not apply.
   *
   * Shuffle-first removes the duplication instead of capping the count: the
   * producer's data sharder routes raw rows by the group-key slots, so every
   * consumer aggregate owns a disjoint set of groups and the total group
   * state stays at one copy.  The physical planner materialises expression
   * keys into child slots, so every grouped aggregate may use it as long as
   * its own result may be published shard by shard.
   */
  bool tagPartitionedProducer =
      PARA_EXEC_GROUP == producerInput && planSubtreeIsSingleInfluxTagScan(pProducerInput);
  /*
   * A producer subtree that already owns a parallel stage (the enabled join
   * consumer allowed inside an aggregate cut) keeps its own descriptor: the
   * rewrite stores the aggregate's producer contract on that same node, so a
   * shuffle would overwrite the join's co-partition contract.  Expression
   * group keys likewise use the two-phase plan, whose partial aggregate
   * materialises the key and whose sharder routes by the stable group id.
   */
  bool producerHasOwnStage = planParaSubtreeHasEnabledStage(pProducerInput);
  bool plainColumnKeys = planAggGroupKeysArePlainColumns(pAgg);
  /*
   * The operator's own PARA_CONTROL rule asked to be split from its input: run a scan fragment
   * below the partial aggregate. A shuffle-first producer is the input subtree itself, with no
   * partial aggregate to cut, so the request keeps the two-phase shape instead.
   */
  bool splitAggScan = pAggNode->paraPlan.splitFromInput;
  /*
   * Shuffle-first is opt-in only (group_hash in the aggregate rule). The default for a grouped
   * aggregate is the two-phase partial aggregate: every producer aggregates its own rows into
   * per-group states and publishes them for the final merge. Shuffle-first instead moves raw
   * rows to the consumers, which caps the aggregation at one live consumer per distinct group
   * value; it only pays off when the group table itself is the memory problem, and the partial
   * side now bounds that table and flushes it in batches.
   */
  bool baseShapeOk = hasGroupKeys && (!pathFound || rowWisePath || shardablePath) && !tagPartitionedProducer &&
                     !producerHasOwnStage && plainColumnKeys && planAggGroupKeysHaveOrdinaryColumn(pAgg) &&
                     !splitAggScan;
  bool explicitShuffleHint = pAggNode->paraPlan.shuffleFirst && baseShapeOk;

  /*
   * Value-range shuffle: with a single plain fixed-width group key, the producer's sink routes
   * raw rows by that key's value instead of by a hash of the whole key tuple. Every output shard
   * then owns a disjoint range of group values, so the consuming aggregate sees all rows of its
   * groups and its output is final -- there is no merge stage above it.
   */
  int16_t     rangeKeySlot = -1;
  int8_t      rangeKeyType = 0;
  const char* rangeKeyName = NULL;

  /*
   * The value-range contract needs ONE boundary set for the whole query. The client samples the
   * key domain together with the table metadata, so the sample describes the whole table and its
   * boundaries can be injected into the plan; without such a sample a producer confined to a
   * single vgroup can still sample at task creation, while multi-vgroup scans cannot (each task
   * would pick different boundaries and duplicate groups).
   */
  const SVgroupsInfo* pProducerVgroups = planSubtreeScanVgroups(pProducerInput);
  int32_t producerVgroups = pProducerVgroups != NULL ? pProducerVgroups->numOfVgroups : 1;
  bool explicitAggregateRule = pAggNode->paraPlan.ruleSpecifiedAggregate;
  bool rangeKeyOk = baseShapeOk &&
                    planAggRangeShuffleKey(pAgg, pProducerInput, &rangeKeySlot, &rangeKeyType, &rangeKeyName);

  int32_t plannedShards = producer.maxParaCount > 0 ? producer.maxParaCount : planParaTaskCap();
  if (plannedShards > planParaTaskCap()) plannedShards = planParaTaskCap();
  if (plannedShards < 1) plannedShards = 1;

  const SSampleColumnRange* pSample = pCxt->pSampleRange;
  bool sampleRequested = pSample != NULL && pSample->requested;
  bool sampleMatches = sampleRequested && pSample->valid && rangeKeyOk && pSample->type == rangeKeyType &&
                       NULL != rangeKeyName && 0 == taosStrcasecmp(pSample->colName, rangeKeyName);
  bool sampleWide = sampleMatches && pSample->distinct >= plannedShards;
  bool sampleNarrow = sampleMatches && !sampleWide;
  bool sampleMissing = sampleRequested && !sampleMatches;

  /*
   * An aggregate rule that spells its output as key_range selects the value-range shape by
   * hand. The observed domain travels with the plan and the executing node generates the
   * boundaries for its own final shard count (it is the only side that knows that count), so
   * the shards stay evenly spaced and aligned whatever the client/server task-budget
   * difference. A rule may override the geometry: an explicit "bounds" list replaces the
   * boundary set outright (client-side, ad-hoc experiments); "lo"/"hi" states the domain
   * itself. Neither consults the catalog sample.
   */
  bool explicitRangeHint = pAggNode->paraPlan.rangeShuffleFirst && baseShapeOk && rangeKeyOk;
  SArray* sampleBounds = NULL;
  int32_t sampleShardCount = plannedShards;
  bool    sampleDomainValid = false;
  int64_t sampleDomainLo = 0;
  int64_t sampleDomainHi = 0;
  if (explicitRangeHint && pAggNode->paraPlan.rangeHintBoundsValid) {
    sampleBounds = planBuildHintRangeBounds(pAggNode->paraPlan.rangeHintBounds,
                                           pAggNode->paraPlan.rangeHintBoundCount, &sampleShardCount);
  } else if (explicitRangeHint && pAggNode->paraPlan.rangeHintValid) {
    sampleDomainValid = true;
    sampleDomainLo = pAggNode->paraPlan.rangeHintLo;
    sampleDomainHi = pAggNode->paraPlan.rangeHintHi;
  } else if (sampleMatches && (sampleWide || explicitRangeHint)) {
    if (pSample->lo <= pSample->hi) {
      sampleDomainValid = true;
      sampleDomainLo = pSample->lo;
      sampleDomainHi = pSample->hi;
    } else {
      /* A degenerate observed domain cannot route whole groups. */
      sampleWide = false;
      sampleNarrow = true;
    }
  }

  /*
   * Shape decision when the client asked for the sample:
   *   wide observed key   -> value-range routing; the domain travels with the plan and the
   *                          executing node generates the boundaries for its final shard count
   *   narrow observed key -> two-phase partial aggregate (small local group tables)
   *   no sample           -> hash routing with no merge
   * Without a client sample the previous rules apply: a single-vgroup scan may sample at task
   * creation, and a multi-vgroup one keeps the two-phase plan. An explicit key_range rule is
   * honored whenever a domain (or boundary set) exists for the whole query, or a single-vgroup
   * scan can sample at task creation.
   */
  bool explicitRangeReady =
      explicitRangeHint && (NULL != sampleBounds || sampleDomainValid || producerVgroups <= 1);
  bool legacyAutoRange = !sampleRequested && !explicitAggregateRule && rangeKeyOk && producerVgroups <= 1;
  bool autoHashShuffle = !explicitAggregateRule && sampleMissing && planAggFuncsArePlainParams(pAgg);
  bool rangeShuffle = rangeKeyOk && (explicitRangeReady ||
                                     (!explicitAggregateRule && (sampleWide || legacyAutoRange)));
  bool shuffleFirst = (explicitShuffleHint || autoHashShuffle || rangeShuffle) && baseShapeOk;
  planDebug("QID:0x%" PRIx64 ", shuffle decision groupId:%d keys:%d pathFound:%d rowWise:%d tagPart:%d ordinary:%d "
            "plainCols:%d shuffle:%d range:%d sampleReq:%d sampleWide:%d sampleNarrow:%d sampleMissing:%d "
            "distinct:%" PRId64 " shards:%d",
            pCxt->queryId, pOwner->id.groupId, (int)hasGroupKeys, (int)pathFound, (int)rowWisePath,
            (int)tagPartitionedProducer, (int)planAggGroupKeysHaveOrdinaryColumn(pAgg), (int)plainColumnKeys,
            (int)shuffleFirst, (int)rangeShuffle, (int)sampleRequested, (int)sampleWide, (int)sampleNarrow,
            (int)sampleMissing, (pSample != NULL) ? pSample->distinct : -1, (int)plannedShards);
  /*
   * Grouped producers hash their partial rows by group key, so every group lives in exactly one
   * output shard and the final aggregate instances own disjoint group sets.  A global aggregate
   * has exactly one group: every partial row belongs to it and the final aggregate is a
   * single-mouth merge, so hashing by an empty key list would only spread the same single
   * destination over one shard per requested slice.  Keep the producer's own shards instead;
   * the partial rows are then simply concatenated for the final merge.
   */
  /*
   * A tag-grouped producer publishes one partial row per (shard, group). Route those rows by
   * group id (the partial blocks carry it) so every output shard owns whole groups; a plain
   * concatenation would let two shards emit the same group. The tbname grouping needs no
   * routing because a group is one table and TABLE slices already own whole groups.
   */
  /*
   * A tag/tbname-grouped scan has no explicit group key list: the groups travel as block group
   * ids. Any row-wise producer shard (TABLE, BLOCK_RANGE) can emit partial rows for the same
   * group, so they must be hash-routed by that group id; concatenating the shards would publish
   * the same group more than once.
   */
  bool groupIdProducer = PARA_EXEC_TABLE == producerInput || PARA_EXEC_BLOCK_RANGE == producerInput;
  bool tagGroupedProducer = !hasGroupKeys && groupIdProducer &&
                            planScanGroupsBySingleTagColumn(pProducerInput);
  /* tbname groups are one table each; the partial blocks carry the table's group id, so the
   * same block-group routing gives the per-shard-final contract a full output-shard spread. */
  bool tbnameGroupedProducer = !hasGroupKeys && groupIdProducer &&
                               planScanGroupsByTbname(pProducerInput);
  producer.outputMode = hasGroupKeys || tagGroupedProducer || tbnameGroupedProducer
                            ? OUTPUT_SHARD_HASH_GROUP
                            : OUTPUT_SHARD_KEEP_INPUT;
  producer.durationDimension =
      PARA_EXEC_TIME_RANGE == producerInput && pAggNode->paraPlan.producerDurationDimension;
  producer.fileSetDimension =
      PARA_EXEC_TIME_RANGE == producerInput && pAggNode->paraPlan.producerFileSetDimension;
  producer.pGroupKeySlots = NULL;

  /*
   * The mandatory cut is two-phase for both grouped and global aggregates: the original
   * aggregate keeps its position as the final stage and is rewritten into merge functions; a
   * partial aggregate with the original functions takes over the input subtree and becomes the
   * producer. Grouped producers hash their partial rows by group key; the global producer keeps
   * its own shards, and the single final aggregate concatenates them.
   *
   * Shuffle-first skips the partial aggregate: the input subtree itself becomes the producer and
   * its sink hashes raw rows by the group-key slots.  The consumer keeps the original aggregate
   * functions and every consumer instance owns a disjoint group set, so N shards still hold one
   * copy of the group state in total.
   */
  SLogicNode* pProducerRoot = NULL;
  int32_t     code = TSDB_CODE_SUCCESS;
  if (shuffleFirst) {
    pProducerRoot = planDetachOnlyChild(pAggNode);
    if (NULL == pProducerRoot) {
      planError("QID:0x%" PRIx64 ", %s failed to detach the shuffle input, groupId:%d", pCxt->queryId,
                __func__, pOwner->id.groupId);
      return TSDB_CODE_PLAN_INTERNAL_ERROR;
    }
    if (rangeShuffle) {
      int32_t rangeShards = producer.maxParaCount > 0 ? producer.maxParaCount : planParaTaskCap();
      if (rangeShards > planParaTaskCap()) rangeShards = planParaTaskCap();
      if (rangeShards < 1) rangeShards = 1;
      producer.outputMode = OUTPUT_SHARD_RANGE;
      producer.rangeKeySlot = rangeKeySlot;
      producer.rangeKeyType = rangeKeyType;
      producer.rangeShardCount = rangeShards;
      producer.rangeDomainValid = false;
      if (sampleBounds != NULL) {
        producer.pRangeBounds = sampleBounds;
        producer.pRangeBoundsOwned = true;
        producer.rangeShardCount = sampleShardCount;
        /* An explicit boundary list defines its own shard count; the consumer stage must pair
         * with exactly those shards. The domain path keeps its requested count. */
        if (explicitRangeHint && pAggNode->paraPlan.rangeHintBoundsValid) {
          rangeShards = sampleShardCount;
        }
        producer.rangeBoundsSampled = false;
        sampleBounds = NULL;
      } else if (sampleDomainValid) {
        /* The executing side is the only one that knows the final shard count; it generates
         * the boundaries over this domain once it has clamped that count. */
        producer.pRangeBounds = NULL;
        producer.pRangeBoundsOwned = false;
        producer.rangeBoundsSampled = false;
        producer.rangeDomainValid = true;
        producer.rangeDomainLo = sampleDomainLo;
        producer.rangeDomainHi = sampleDomainHi;
      } else {
        producer.pRangeBounds = NULL;
        producer.pRangeBoundsOwned = false;
        producer.rangeBoundsSampled = true;
      }
      producer.shardOrderedOutput = false;
      producer.rangeShardsFull = true;
      /*
       * The value-range contract is fixed by the plan: the server must not re-choose the
       * producer dimension or output mode from its snapshot, or the shard set the consumer
       * pairs with would change underneath it.
       */
      producer.serverSelectDimension = false;
      producer.serverSelectOutputMode = false;
      pAggNode->paraPlan.para.maxParaCount = rangeShards;
      /*
       * The consumer runs one aggregate per value range. Mark its descriptor with the same key
       * slot/type so the executor can aggregate through a dense per-value state array instead of
       * the generic group hash: every row it receives is already inside its own key interval.
       */
      pAggNode->paraPlan.para.rangeKeySlot = rangeKeySlot;
      pAggNode->paraPlan.para.rangeKeyType = rangeKeyType;
    }
    planDebug("QID:0x%" PRIx64 ", %s shuffles raw rows by %s, consumerGroupId:%d, producerGroupId:%d, "
              "shards:%d, keySlot:%d, keyType:%d",
              pCxt->queryId, __func__, rangeShuffle ? "group-key value range" : "group-key hash",
              pOwner->id.groupId, pCxt->groupId + 1, producer.maxParaCount,
              rangeShuffle ? (int)rangeKeySlot : -1, rangeShuffle ? (int)rangeKeyType : -1);
  } else {
    SLogicNode* pPartAgg = NULL;
    /*
     * The parallel aggregate rewrite always asks for the bounded partial mode: this path only
     * runs inside the parallel analysis stage.
     */
    code = splCreatePartAggNode(pAgg, true, &pPartAgg);
    if (TSDB_CODE_SUCCESS != code || NULL == pPartAgg) {
      planError("QID:0x%" PRIx64 ", %s failed to build the partial aggregate, code:%s", pCxt->queryId, __func__,
                tstrerror(code));
      return TSDB_CODE_SUCCESS == code ? TSDB_CODE_PLAN_INTERNAL_ERROR : code;
    }
    pProducerRoot = pPartAgg;
  }
  if (sampleBounds != NULL) {
    taosArrayDestroy(sampleBounds);
    sampleBounds = NULL;
  }

  int32_t             groupId = pCxt->groupId + 1;
  SExchangeLogicNode* pExchange = NULL;
  code = splCreateParaProducerExchange(pAggNode, pProducerRoot, groupId, &pExchange);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to build the exchange, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    nodesDestroyNode((SNode*)pProducerRoot);
    return code;
  }
  planBuildExchangeParaContract(&producer, &pExchange->paraContract);
  bool localBlockExchange = rangeShuffle;
  /*
   * A time-partitioned window join publishes one tiny result block per window group; handing
   * those blocks over by pointer makes every block bounce through the producer's handoff pool
   * and costs more than encoding the block on the producer's own thread.
   */
  if (!localBlockExchange && !dynamicVstable && !stbJoinComposition && !seqWinTimeJoin &&
      (producer.outputMode == OUTPUT_SHARD_HASH_GROUP || producer.outputMode == OUTPUT_SHARD_KEEP_INPUT) &&
      planProducerInputLocalBlock(pProducerInput)) {
    /*
     * The hash-sharded partial rows and their final aggregate all run in one taosd process when
     * the producer's scans share one endpoint. Hand the blocks over as pointers and route them
     * locally instead of encoding/fetching through the exchange.
     */
    localBlockExchange = true;
  }
  if (localBlockExchange) {
    /*
     * A value-range or locally hash-routed shard carries rows to a consumer that aggregates them
     * directly, so the block is handed over as a pointer inside this process instead of being
     * serialized. The plan contract requires the exchange-hosting subplan to be pinned to its
     * children's execution node, which is what makes the pointer meaningful.
     */
    pExchange->localBlockExchange = true;
    pOwner->execOnChildNode = true;
  }

  SLogicSubplan* pProducerSubplan = splCreateParaProducerSubplan(pCxt, pProducerRoot, groupId);
  if (NULL == pProducerSubplan) {
    planError("QID:0x%" PRIx64 ", %s failed to build the producer subplan, code:%s", pCxt->queryId, __func__,
              tstrerror(terrno));
    nodesDestroyNode((SNode*)pProducerRoot);
    return terrno;
  }
  if (stbJoinComposition) {
    /*
     * The stable-join fragment drives its child scan subplans through exchanges; it binds to no
     * vnode of its own, so it enters the scheduler as a merge (compute) subplan.
     */
    pProducerSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  }
  if (localBlockExchange) {
    pProducerSubplan->splitFlag |= SUBPLAN_SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE;
  }
  if (!dynamicVstable && !stbJoinComposition) {
    /*
     * A virtual-stable producer is a compute fragment: the DQC drives the child scans and must
     * stay on the coordinator. Adopting the owner's vgroups would hand the whole fragment to a
     * vnode, where the DQC would run over local scans (exchange parameters only exist below an
     * exchange operator). The stable-join producer is the same kind of compute fragment.
     */
    planParaAdoptOwnerVgroups(pOwner, pProducerSubplan);
  }
  /* The producer's own output dimension is derived from its input split, before the optional cut
   * turns its input into an exchange. */
  planSetProducerOutputDim(&producer);

  bool cutAggScan = false;
  if (splitAggScan && !shuffleFirst && !dynamicVstable) {
    SLogicNode* pCutScan = NULL;
    if (planCanCutAggScan(pCxt, &producer, pProducerRoot, &pCutScan)) {
      code = planCutAggScanProducer(pCxt, pProducerSubplan, pCutScan, groupId + 1, &producer);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      cutAggScan = true;
    } else {
      planDebug("QID:0x%" PRIx64 ", %s keeps the fused scan/aggregate fragment: shape not eligible, "
                "groupId:%d",
                pCxt->queryId, __func__, pOwner->id.groupId);
    }
  }
  pProducerRoot->paraPlan.para = producer;
  int32_t stbJoinExtraGroups = 0;
  bool    stbJoinLocalBlock = false;
  if (stbJoinComposition) {
    int32_t nextGroupId = groupId + 1;
    code = planStbJoinBuildTagProducers(pCxt, pProducerSubplan, pStbDqc, producer.maxParaCount, &nextGroupId,
                                        &stbJoinLocalBlock);
    if (TSDB_CODE_SUCCESS != code) {
      planError("QID:0x%" PRIx64 ", %s failed to build the stable-join tag producers, code:%s", pCxt->queryId,
                __func__, tstrerror(code));
      return code;
    }
    stbJoinExtraGroups = nextGroupId - (groupId + 1);
    if (stbJoinLocalBlock) {
      /*
       * The scan exchanges are in-process now: the DQC fragment must run where its scans run, and
       * the aggregate stage follows it so the join output exchange stays in-process too. Only the
       * final result crosses back to the client.
       */
      pProducerSubplan->execOnChildNode = true;
      pOwner->execOnChildNode = true;
    }
  }
  if (!hasGroupKeys && ((PARA_EXEC_TABLE == producer.inputType &&
                         (planScanGroupsByTbname(pProducerInput) || tagGroupedProducer)) ||
                        (!stbJoinComposition && seqWinTimeJoin))) {
    /*
     * Every group is one table and every table lives in exactly one TABLE shard, or a
     * time-partitioned window join owns each window group in exactly one time shard, so a
     * producer's aggregate rows are final for its shard's groups. Consume the published shards
     * one clone per shard and let the ordered sink concatenate them; a single-mouth consumer
     * would re-group the whole result in one task for no benefit.
     */
    SParaExecDesc shardConsumer = pAggNode->paraPlan.para;
    shardConsumer.inputType = PARA_EXEC_EXCHANGE;
    shardConsumer.inputMethod = PARA_METHOD_HASH;
    shardConsumer.outputMode = OUTPUT_SHARD_KEEP_INPUT;
    shardConsumer.selfOutputValid = true;
    shardConsumer.selfOutputMode = OUTPUT_SHARD_KEEP_INPUT;
    shardConsumer.selfOutputShardCount = TMAX(producer.maxParaCount, 1);
    shardConsumer.shardOrderedOutput = true;
    shardConsumer.fetchMode = PARA_FETCH_CONCURRENT;
    shardConsumer.outputDimValid = true;
    shardConsumer.outputDim.type = OUTPUT_DIM_COLUMN;
    shardConsumer.outputDim.numColumns = 0;
    shardConsumer.serverSelectDimension = false;
    shardConsumer.serverSelectOutputMode = false;
    pAggNode->paraPlan.para = shardConsumer;
    planDebug("QID:0x%" PRIx64 ", %s %s producer publishes final shards, consumer per shard, "
              "groupId:%d, shards:%d",
              pCxt->queryId, __func__, seqWinTimeJoin && !tagGroupedProducer ? "window-join time-split" : "table-grouped",
              pOwner->id.groupId, shardConsumer.selfOutputShardCount);
  }
  if (dynamicVstable) {
    SDynQueryCtrlLogicNode* pDqc = planFindVirtualStableDqc(pProducerRoot);
    /*
     * A DQC nested under the producer root gets a disabled copy of the descriptor: the decision
     * belongs to the producer above it, whose contract the fragment already carries. When the
     * DQC *is* the producer root (shuffle-first hands the virtual scan itself to the fragment)
     * disabling it would leave the fragment without the very contract that makes it parallel.
     */
    if (NULL != pDqc && (SLogicNode*)pDqc != pProducerRoot) {
      pDqc->node.paraPlan.para = producer;
      pDqc->node.paraPlan.para.pRangeBoundsOwned = false;  // borrowed from pProducerRoot
      pDqc->node.paraPlan.para.enabled = false;
    }
  }
  if (!shuffleFirst) {
    pProducerRoot->groupAction = GROUP_ACTION_KEEP;
  }
  pAggNode->splitDone = true;
  splMarkParaOwnedFragment(pProducerSubplan, dynamicVstable ? "parallel virtual-stable producer"
                                 : (shuffleFirst ? "parallel shuffle aggregate producer"
                                                 : (hasGroupKeys ? "parallel group aggregate producer"
                                                                 : "parallel global aggregate producer")));

  /*
   * Standalone sharder stage. Group-key routing sits at the end of every producer's per-para
   * pipeline: scan and partial aggregation must finish a block before its rows reach the shared
   * output-shard caches. When that routing work is large enough to pay for its own task
   * (measured work above two task startups), the producers publish their partial rows unchanged
   * and a row-wise projection stage consumes every published shard and republishes by group key.
   * Routing then overlaps the producers instead of extending their critical path. The projection
   * stage's own publication is described by selfOutput, independent of its exchange input
   * contract, which is exactly the split-sharder contract.
   */
  SLogicSubplan* pSharderSubplan = NULL;
  /*
   * Optional standalone sharder stages are not inserted by the client in this version. The
   * mandatory sharder at the aggregate boundary remains; an extra redistribution stage needs a
   * local benefit estimate, which is deferred until the server-side selector owns that decision.
   */
  bool splitSharder = false;
  if (splitSharder) {
    /*
     * The sharder is a row-wise partition operator keyed by the aggregate's group keys: it keeps
     * every row, assigns each key its value-stable group id, and its sink routes whole blocks by
     * that id. A projection would have to resolve its inputs through the project slot naming
     * rules, while the partial-aggregate output columns only carry their aggregate names; the
     * partition operator resolves keys and targets the same way the exchange published them.
     */
    SPartitionLogicNode* pSharder = NULL;
    code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_PARTITION, (SNode**)&pSharder);
    if (TSDB_CODE_SUCCESS != code || NULL == pSharder) {
      planError("QID:0x%" PRIx64 ", %s failed to build the sharder stage, code:%s", pCxt->queryId, __func__,
                tstrerror(code));
      return TSDB_CODE_SUCCESS == code ? TSDB_CODE_PLAN_INTERNAL_ERROR : code;
    }
    pSharder->node.precision = pProducerRoot->precision;
    pSharder->node.dynamicOp = pProducerRoot->dynamicOp;
    pSharder->node.inputTsOrder = pProducerRoot->outputTsOrder;
    pSharder->node.outputTsOrder = pProducerRoot->outputTsOrder;
    pSharder->node.groupAction = GROUP_ACTION_KEEP;
    pSharder->phasedMode = false;
    pSharder->needBlockOutputTsOrder = false;
    /*
     * splitDone keeps the later analysis rounds from taking this stage for a user partition: its
     * descriptor is an exchange consumer that republishes, not a partition cut that still needs a
     * producer topology, and its own topology is already complete.
     */
    pSharder->node.splitDone = true;
    if (TSDB_CODE_SUCCESS != nodesCloneList(pProducerRoot->pTargets, &pSharder->node.pTargets) ||
        TSDB_CODE_SUCCESS != nodesCloneList(pAgg->pGroupKeys, &pSharder->pPartitionKeys) ||
        NULL == pSharder->pPartitionKeys) {
      planError("QID:0x%" PRIx64 ", %s failed to clone the sharder inputs, code:%s", pCxt->queryId, __func__,
                tstrerror(terrno));
      nodesDestroyNode((SNode*)pSharder);
      return terrno;
    }

    int32_t             sharderGroupId = groupId + 1;
    SExchangeLogicNode* pSharderExchange = NULL;
    code = splCreateParaProducerExchange((SLogicNode*)pSharder, pProducerRoot, groupId, &pSharderExchange);
    if (TSDB_CODE_SUCCESS != code) {
      planError("QID:0x%" PRIx64 ", %s failed to build the sharder input exchange, code:%s", pCxt->queryId,
                __func__, tstrerror(code));
      nodesDestroyNode((SNode*)pSharder);
      return code;
    }

    SParaExecDesc sharderDesc = producer;
    sharderDesc.pRangeBounds = NULL;
    sharderDesc.pRangeBoundsOwned = false;
    sharderDesc.inputType = PARA_EXEC_EXCHANGE;
    sharderDesc.inputMethod = PARA_METHOD_HASH;
    sharderDesc.outputMode = OUTPUT_SHARD_HASH_GROUP;
    sharderDesc.selfOutputValid = true;
    sharderDesc.selfOutputMode = OUTPUT_SHARD_HASH_GROUP;
    sharderDesc.selfOutputShardCount = producer.maxParaCount;
    sharderDesc.durationDimension = false;
    sharderDesc.fileSetDimension = false;
    sharderDesc.fetchMode = PARA_FETCH_CONCURRENT;
    sharderDesc.pGroupKeySlots = NULL;

    SParaExecDesc producerKeep = producer;
    producerKeep.outputMode = OUTPUT_SHARD_KEEP_INPUT;
    producerKeep.selfOutputValid = false;
    producerKeep.selfOutputMode = OUTPUT_SHARD_NONE;
    producerKeep.selfOutputShardCount = 0;

    planSetProducerOutputDim(&producerKeep);
    pProducerRoot->paraPlan.para = producerKeep;
    pSharder->node.paraPlan.para = sharderDesc;
    planBuildExchangeParaContract(&producerKeep, &pSharderExchange->paraContract);
    pExchange->srcStartGroupId = sharderGroupId;
    pExchange->srcEndGroupId = sharderGroupId;
    planBuildExchangeParaContract(&sharderDesc, &pExchange->paraContract);

    pSharderSubplan = splCreateParaProducerSubplan(pCxt, (SLogicNode*)pSharder, sharderGroupId);
    if (NULL == pSharderSubplan) {
      planError("QID:0x%" PRIx64 ", %s failed to build the sharder subplan, code:%s", pCxt->queryId, __func__,
                tstrerror(terrno));
      nodesDestroyNode((SNode*)pSharder);
      return terrno;
    }
    // The sharder has no scan and binds no vgroups: it runs as a merge stage over its input
    // exchange, so the scheduler must not treat it as a vnode scan subplan.
    pSharderSubplan->subplanType = SUBPLAN_TYPE_MERGE;
    code = nodesListMakeStrictAppend(&pSharderSubplan->pChildren, (SNode*)pProducerSubplan);
    if (TSDB_CODE_SUCCESS != code) {
      planError("QID:0x%" PRIx64 ", %s failed to attach the producer under the sharder, code:%s", pCxt->queryId,
                __func__, tstrerror(code));
      nodesDestroyNode((SNode*)pSharderSubplan);
      return code;
    }
    code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pSharderSubplan);
    if (TSDB_CODE_SUCCESS != code) {
      planError("QID:0x%" PRIx64 ", %s failed to attach the sharder subplan, code:%s", pCxt->queryId, __func__,
                tstrerror(code));
      return code;
    }
    pOwner->subplanType = SUBPLAN_TYPE_MERGE;
    pCxt->groupId = sharderGroupId + 1;
    planDebug("QID:0x%" PRIx64 ", %s split group-key routing into a sharder stage, sharderGroupId:%d, "
              "producerGroupId:%d, shards:%d",
              pCxt->queryId, __func__, sharderGroupId, groupId, producer.maxParaCount);
  } else {
    code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pProducerSubplan);
    if (TSDB_CODE_SUCCESS != code) {
      planError("QID:0x%" PRIx64 ", %s failed to attach the producer subplan, code:%s", pCxt->queryId, __func__,
                tstrerror(code));
      return code;
    }
    pOwner->subplanType = SUBPLAN_TYPE_MERGE;
    /* The optional scan cut took the id right after the aggregate producer's, and the
     * stable-join tag producers took the ids after that. */
    pCxt->groupId = groupId + (cutAggScan ? 2 : 1) + stbJoinExtraGroups;
  }

  if (NULL != pAdded) {
    if (NULL == taosArrayPush(pAdded, &pExchange)) {
      planError("QID:0x%" PRIx64 ", %s failed to record the exchange node, code:%s", pCxt->queryId, __func__,
                tstrerror(terrno));
      return terrno;
    }
  }

  planDebug("QID:0x%" PRIx64 ", %s rewrote %s aggregate into exchange consumers, consumerGroupId:%d, "
            "producerGroupId:%d, outputMode:%d, producerInput:%d",
            pCxt->queryId, __func__, hasGroupKeys ? "group" : "global", pOwner->id.groupId, groupId,
            (int)producer.outputMode, (int)producer.inputType);
  return TSDB_CODE_SUCCESS;
}

static bool planParaNodeIsSortConsumer(const SLogicNode* pNode) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_SORT != nodeType((const SNode*)pNode) ||
      !pNode->paraPlan.para.enabled || pNode->splitDone) {
    return false;
  }
  return PARA_EXEC_EXCHANGE == pNode->paraPlan.para.inputType &&
         PARA_METHOD_HASH == pNode->paraPlan.para.inputMethod &&
         OUTPUT_SHARD_NONE == pNode->paraPlan.para.outputMode;
}

static SLogicNode* planFindParaSortConsumerInNode(SLogicNode* pNode) {
  if (planParaNodeIsSortConsumer(pNode)) {
    return pNode;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    SLogicNode* pFound = planFindParaSortConsumerInNode((SLogicNode*)pChild);
    if (NULL != pFound) {
      return pFound;
    }
  }
  return NULL;
}

static bool planFindParaSortConsumer(SLogicSubplan* pSubplan, SPlanParaRewriteTarget* pTarget) {
  if (NULL == pSubplan) {
    return false;
  }
  SLogicNode* pSort = planFindParaSortConsumerInNode(pSubplan->pNode);
  if (NULL != pSort) {
    pTarget->pSubplan = pSubplan;
    pTarget->pAgg = pSort;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    if (planFindParaSortConsumer((SLogicSubplan*)pChild, pTarget)) {
      return true;
    }
  }
  return false;
}

/*
 * The value-range sharded sort publishes one ordered shard per value range and relies on the
 * ordered sink to concatenate them in shard-id order. That is a complete ordered stream only
 * when the sort (or a pass-through projection) is the last operator of the fragment: qworker
 * clones the fragment once per input shard, so any stateful operator above the sort would be
 * cloned as well and its partial results concatenated. Keep the value-range shape for a
 * fragment-tail sort and fall back to the two-phase partial sort otherwise.
 */
static bool planParaSortIsFragmentTail(const SLogicSubplan* pOwner, const SLogicNode* pSortNode) {
  if (NULL == pOwner || NULL == pOwner->pNode || NULL == pSortNode) {
    return false;
  }
  const SLogicNode* pNode = pSortNode;
  while (pNode != pOwner->pNode) {
    const SLogicNode* pParent = pNode->pParent;
    if (NULL == pParent || QUERY_NODE_LOGIC_PLAN_PROJECT != nodeType((const SNode*)pParent)) {
      return false;
    }
    pNode = pParent;
  }
  return true;
}

static bool planParaSubplanHasOtherStage(const SLogicSubplan* pOwner, const SLogicNode* pTarget,
                                         const SLogicNode* pInput0, const SLogicNode* pInput1);

static int32_t planRewriteParaSortTopology(SPlanContext* pCxt, SPlanParaRewriteTarget* pTarget, SArray* pAdded) {
  SLogicSubplan* pOwner = pTarget->pSubplan;
  SLogicNode*    pSortNode = pTarget->pAgg;
  SSortLogicNode* pSort = (SSortLogicNode*)pSortNode;

  if (!planCanSplitSort(pSortNode)) {
    planDebug("QID:0x%" PRIx64 ", parallel sort stays serial: shape or limit not distributable, groupId:%d, "
              "sort:%p",
              pCxt->queryId, pOwner->id.groupId, pSortNode);
    planClearParaControl(pSortNode);
    return TSDB_CODE_SUCCESS;
  }
  if (1 != LIST_LENGTH(pSort->node.pChildren)) {
    planError("QID:0x%" PRIx64 ", %s parallel sort must have exactly one input, children:%d", pCxt->queryId,
              __func__, (int)LIST_LENGTH(pSort->node.pChildren));
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }
  if (planParaSubplanHasOtherStage(pOwner, pSortNode,
                                   (const SLogicNode*)nodesListGetNode(pSort->node.pChildren, 0), NULL)) {
    planDebug("QID:0x%" PRIx64 ", parallel sort stays serial: another stage owns this subplan, groupId:%d, sort:%p",
              pCxt->queryId, pOwner->id.groupId, pSortNode);
    planClearParaControl(pSortNode);
    return TSDB_CODE_SUCCESS;
  }

  if (planParaProducerNeedsSplit(pSortNode, (const SLogicNode*)nodesListGetNode(pSort->node.pChildren, 0))) {
    planDebug("QID:0x%" PRIx64 ", parallel sort stays serial: the producer hides a boundary the split owns, "
              "groupId:%d, sort:%p",
              pCxt->queryId, pOwner->id.groupId, pSortNode);
    planClearParaControl(pSortNode);
    return TSDB_CODE_SUCCESS;
  }

  SParaExecDesc producer = pSortNode->paraPlan.para;
  planSetParentSuggest(&producer, &pSortNode->paraPlan.para);
  EParaExecInput producerInput = pSortNode->paraPlan.producerInputType;
  SLogicNode*   pSortInput = (SLogicNode*)nodesListGetNode(pSort->node.pChildren, 0);
  if (PARA_EXEC_GROUP == producerInput && !planParaPrepareGroupOrderedInput(pSortInput)) {
    planDebug("QID:0x%" PRIx64 ", group-range sort producer falls back to TABLE: the scan has no tag groups, "
              "groupId:%d",
              pCxt->queryId, pOwner->id.groupId);
    producerInput = PARA_EXEC_TABLE;
  }
  if (PARA_EXEC_TABLE != producerInput && PARA_EXEC_TIME_RANGE != producerInput &&
      PARA_EXEC_GROUP != producerInput && PARA_EXEC_BLOCK_RANGE != producerInput) {
    producerInput = PARA_EXEC_TABLE;  // every other dimension is not a producer split yet
  }
  /*
   * A virtual stable cannot be sliced by a frozen table list: its children only exist at run
   * time, so the sort producer fragment keeps the DQC on the coordinator and lets the DQC
   * decide how many child-hash shards this query needs. Every shard sorts its own children and
   * the final sort merges the sorted streams.
   */
  bool dynamicVstable = planSubtreeIsVirtualStableScan(pSortInput);
  producer.inputType = dynamicVstable ? PARA_EXEC_TABLE : producerInput;
  producer.dynamicShards = dynamicVstable;
  /* Same as the aggregate producer: the DQC owns the shard set, so there is nothing to adjust. */
  if (dynamicVstable) {
    producer.allowAdjust = false;
  }
  producer.inputMethod = dynamicVstable ? PARA_METHOD_METADATA : PARA_METHOD_RANGE;
  producer.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  producer.fetchMode = PARA_FETCH_CONCURRENT;
  producer.durationDimension =
      PARA_EXEC_TIME_RANGE == producerInput && pSortNode->paraPlan.producerDurationDimension;
  producer.fileSetDimension =
      PARA_EXEC_TIME_RANGE == producerInput && pSortNode->paraPlan.producerFileSetDimension;
  producer.pGroupKeySlots = NULL;

  /*
   * Value-range sharded sort: one plain numeric/timestamp sort key. Instead of a partial sort
   * plus a merging consumer, the scan producer routes each raw row to the output whose value
   * range contains it (shard ids ascend with the ranges), every sort executor sorts its own
   * range, and the stage's ordered sink serves the outputs in shard-id order -- the
   * concatenation is globally sorted and no merging sort node is built.
   */
  {
    int32_t      code = TSDB_CODE_SUCCESS;
    const SNode* pKeyEntry = pSort->pSortKeys == NULL ? NULL : nodesListGetNode(pSort->pSortKeys, 0);
    const SNode* pRangeKey = NULL;
    bool         rangeStaticBounds = false;
    bool         rangeEligible = pKeyEntry != NULL && QUERY_NODE_ORDER_BY_EXPR == nodeType(pKeyEntry) &&
                                 ORDER_ASC == ((const SOrderByExprNode*)pKeyEntry)->order &&
                                 NULL_ORDER_LAST != ((const SOrderByExprNode*)pKeyEntry)->nullOrder &&
                                 !pSort->groupSort && 1 == LIST_LENGTH(pSort->pSortKeys) &&
                                 !planSortHasLimit(pSortNode) &&
                                 planParaSortIsFragmentTail(pOwner, pSortNode);
    if (rangeEligible) {
      pRangeKey = ((const SOrderByExprNode*)pKeyEntry)->pExpr;
      rangeEligible = pRangeKey != NULL && QUERY_NODE_COLUMN == nodeType(pRangeKey) &&
                      ((const SColumnNode*)pRangeKey)->slotId >= 0;
    }
    int32_t plannedRangeShards = producer.maxParaCount > 0 ? producer.maxParaCount : planParaTaskCap();
    if (plannedRangeShards > planParaTaskCap()) plannedRangeShards = planParaTaskCap();
    if (plannedRangeShards < 1) plannedRangeShards = 1;
    bool        rangeUseSampleDomain = false;
    long double sampleDomainLo = 0;
    long double sampleDomainHi = 0;
    bool        sampleMatches = false;
    if (rangeEligible && pRangeKey != NULL && QUERY_NODE_COLUMN == nodeType(pRangeKey)) {
      int8_t keyType = ((const SColumnNode*)pRangeKey)->node.resType.type;
      const SSampleColumnRange* pSample = pCxt->pSampleRange;
      if (pSample != NULL && pSample->requested && pSample->valid && pSample->type == keyType &&
          0 == taosStrcasecmp(pSample->colName, ((const SColumnNode*)pRangeKey)->colName)) {
        long double lo = planSampleDecodeKey(keyType, pSample->lo);
        long double hi = planSampleDecodeKey(keyType, pSample->hi);
        if (lo <= hi) {
          sampleMatches = true;
          sampleDomainLo = lo;
          sampleDomainHi = hi;
        }
      }
    }
    if (rangeEligible) {
      /*
       * Local sampling builds bounds per producer task, so only a single-task native table
       * scan can use it. A multi-task scan shares the catalog's observed key domain when one
       * is available; without a sample an automatic cut stays on the merging sort and an
       * explicit range rule keeps a deterministic boundary set.
       */
      const SLogicNode* pRangeInput = (const SLogicNode*)nodesListGetNode(pSort->node.pChildren, 0);
      if (NULL == pRangeInput || QUERY_NODE_LOGIC_PLAN_SCAN != nodeType((const SNode*)pRangeInput)) {
        rangeEligible = false;
      } else {
        const SScanLogicNode* pRangeScan = (const SScanLogicNode*)pRangeInput;
        if (SCAN_TYPE_TABLE != pRangeScan->scanType || pRangeScan->virtualStableScan) {
          rangeEligible = false;
        } else if (TSDB_SUPER_TABLE == pRangeScan->tableType ||
                   (NULL != pRangeScan->pVgroupList && pRangeScan->pVgroupList->numOfVgroups > 1)) {
          const SSampleColumnRange* pSample = pCxt->pSampleRange;
          bool autoSelect = pSortNode->paraPlan.para.serverSelectDimension;
          bool sampleWide = sampleMatches && pSample != NULL && pSample->distinct >= plannedRangeShards;
          if (sampleMatches && (!autoSelect || sampleWide)) {
            rangeUseSampleDomain = true;
          } else if (autoSelect) {
            rangeEligible = false;
          } else {
            rangeStaticBounds = true;
          }
        }
      }
    }
    if (rangeEligible) {
      switch (((const SColumnNode*)pRangeKey)->node.resType.type) {
        case TSDB_DATA_TYPE_TINYINT:
        case TSDB_DATA_TYPE_SMALLINT:
        case TSDB_DATA_TYPE_INT:
        case TSDB_DATA_TYPE_BIGINT:
        case TSDB_DATA_TYPE_UTINYINT:
        case TSDB_DATA_TYPE_USMALLINT:
        case TSDB_DATA_TYPE_UINT:
        case TSDB_DATA_TYPE_UBIGINT:
        case TSDB_DATA_TYPE_FLOAT:
        case TSDB_DATA_TYPE_DOUBLE:
        case TSDB_DATA_TYPE_TIMESTAMP:
          break;
        default:
          rangeEligible = false;
          break;
      }
    }
    if (rangeEligible) {
      /*
       * The sink routes rows of the producer's output block, whose column order is the scan's
       * target list -- not the order the sort resolved its key against. Find the key column in
       * that list by name; the scan targets carry the same column nodes. Without a plain column
       * in the producer layout the value-range shape does not apply and the two-phase sort
       * below takes over.
       */
      SLogicNode*        pRangeInput = (SLogicNode*)nodesListGetNode(pSort->node.pChildren, 0);
      const SColumnNode* pKeyCol = (const SColumnNode*)pRangeKey;
      int32_t            keySlot = -1;
      int8_t             rangeKeyType = ((const SColumnNode*)pRangeKey)->node.resType.type;
      SArray*            staticBounds = NULL;
      if (NULL != pRangeInput) {
        int32_t      idx = 0;
        const SNode* pTarget = NULL;
        FOREACH(pTarget, pRangeInput->pTargets) {
          const SNode* pExpr = pTarget;
          if (QUERY_NODE_TARGET == nodeType(pTarget)) {
            pExpr = ((const STargetNode*)pTarget)->pExpr;
          }
          if (QUERY_NODE_COLUMN == nodeType(pExpr) &&
              0 == strcmp(((const SColumnNode*)pExpr)->colName, pKeyCol->colName) &&
              (pKeyCol->tableName[0] == '\0' ||
               0 == strcmp(((const SColumnNode*)pExpr)->tableName, pKeyCol->tableName))) {
            keySlot = idx;
            break;
          }
          ++idx;
        }
      }
      if (keySlot >= 0) {
        int32_t rangeShards = plannedRangeShards;
        if (rangeStaticBounds) {
          staticBounds = planBuildStaticRangeBounds(rangeKeyType, rangeShards);
          if (NULL == staticBounds) {
            planDebug("QID:0x%" PRIx64 ", %s failed to build shared range bounds, using merging sort",
                      pCxt->queryId, __func__);
            keySlot = -1;
          }
        }
        if (keySlot >= 0) {
        SNodeList* pChildren = pSort->node.pChildren;
        pSort->node.pChildren = NULL;
        if (NULL != pChildren) {
          /* Take the node out of the list before destroying it: nodesListErase destroys the node
           * it unlinks, and this node becomes the producer subplan root. */
          pRangeInput = (SLogicNode*)nodesListGetNode(pChildren, 0);
          if (NULL != pChildren->pHead) {
            pChildren->pHead->pNode = NULL;
          }
          nodesDestroyList(pChildren);
        }
        if (NULL == pRangeInput) {
          planError("QID:0x%" PRIx64 ", %s range sort lost its input", pCxt->queryId, __func__);
          return TSDB_CODE_PLAN_INTERNAL_ERROR;
        }
        pRangeInput->pParent = NULL;

        int32_t             rangeGroupId = pCxt->groupId + 1;
        SExchangeLogicNode* pRangeExchange = NULL;
        code = splCreateParaProducerExchange(pSortNode, pRangeInput, rangeGroupId, &pRangeExchange);
        if (TSDB_CODE_SUCCESS != code) {
          planError("QID:0x%" PRIx64 ", %s failed to build the range sort exchange, code:%s", pCxt->queryId,
                    __func__, tstrerror(code));
          return code;
        }
        producer.outputMode = OUTPUT_SHARD_RANGE;
        producer.rangeKeySlot = (int16_t)keySlot;
        producer.rangeKeyType = rangeKeyType;
        producer.rangeShardCount = rangeShards;
        producer.rangeDomainValid = false;
        producer.rangeBoundsSampled = !rangeUseSampleDomain && NULL == staticBounds;
        producer.pRangeBounds = staticBounds;
        producer.pRangeBoundsOwned = NULL != staticBounds;
        staticBounds = NULL;
        if (rangeUseSampleDomain) {
          producer.rangeDomainValid = true;
          producer.rangeDomainLo = planSampleEncodeKey(rangeKeyType, sampleDomainLo);
          producer.rangeDomainHi = planSampleEncodeKey(rangeKeyType, sampleDomainHi);
        }
        producer.shardOrderedOutput = false;
        /* The value-range contract is fixed by the plan: the server must not re-choose the
         * producer dimension or output mode from its snapshot. A hinted query never asked for
         * server selection; an automatic cut does, and its payload would replace the shard set
         * the ordered consumer pairs with. */
        producer.serverSelectDimension = false;
        producer.serverSelectOutputMode = false;
        planBuildExchangeParaContract(&producer, &pRangeExchange->paraContract);

        SLogicSubplan* pRangeProducerSubplan = splCreateParaProducerSubplan(pCxt, pRangeInput, rangeGroupId);
        if (NULL == pRangeProducerSubplan) {
          planError("QID:0x%" PRIx64 ", %s failed to build the range sort producer subplan, code:%s", pCxt->queryId,
                    __func__, tstrerror(terrno));
          return terrno;
        }
        pRangeInput->paraPlan.para = producer;
        pRangeInput->groupAction = GROUP_ACTION_KEEP;
        pSortNode->splitDone = true;
        /* The consumer sorts each range and keeps every shard's sorted result; its ordered sink
         * concatenates the shards in id order, so no merging sort sits above it. */
        pSortNode->paraPlan.para.maxParaCount = rangeShards;
        pSortNode->paraPlan.para.selfOutputValid = true;
        pSortNode->paraPlan.para.selfOutputMode = OUTPUT_SHARD_KEEP_INPUT;
        pSortNode->paraPlan.para.selfOutputShardCount = rangeShards;
        pSortNode->paraPlan.para.shardOrderedOutput = true;
        pSortNode->paraPlan.para.serverSelectDimension = false;
        pSortNode->paraPlan.para.serverSelectOutputMode = false;
        splMarkParaOwnedFragment(pRangeProducerSubplan, "parallel range sort producer");

        code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pRangeProducerSubplan);
        if (TSDB_CODE_SUCCESS != code) {
          planError("QID:0x%" PRIx64 ", %s failed to attach the range sort producer subplan, code:%s",
                    pCxt->queryId, __func__, tstrerror(code));
          return code;
        }
        pOwner->subplanType = SUBPLAN_TYPE_MERGE;
        pCxt->groupId = rangeGroupId + 1;
        if (NULL != pAdded && NULL == taosArrayPush(pAdded, &pRangeExchange)) {
          planError("QID:0x%" PRIx64 ", %s failed to record the range sort exchange, code:%s", pCxt->queryId,
                    __func__, tstrerror(terrno));
          return terrno;
        }
        planDebug("QID:0x%" PRIx64 ", %s rewrote global sort into value-range shards, consumerGroupId:%d, "
                  "producerGroupId:%d, shards:%d, keySlot:%d, keyType:%d",
                  pCxt->queryId, __func__, pOwner->id.groupId, rangeGroupId, rangeShards,
                  (int)producer.rangeKeySlot, (int)producer.rangeKeyType);
        return TSDB_CODE_SUCCESS;
        }
      }
      if (NULL != staticBounds) {
        taosArrayDestroy(staticBounds);
      }
      planDebug("QID:0x%" PRIx64 ", range sort key %s is not a plain producer column, using the merging sort",
                pCxt->queryId, pKeyCol->colName);
    }
  }

  SLogicNode* pPartSort = NULL;
  SNodeList*  pMergeKeys = NULL;
  int32_t     code = splCreatePartSortNode(pSort, &pPartSort, &pMergeKeys);
  if (TSDB_CODE_SUCCESS != code || NULL == pPartSort) {
    planError("QID:0x%" PRIx64 ", %s failed to build the partial sort, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    nodesDestroyList(pMergeKeys);
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_PLAN_INTERNAL_ERROR : code;
  }
  /* The consumer reads exchange rows whose layout is the partial sort's targets; use the
   * rewritten merge keys so expression sort columns map to the synthetic target columns. */
  pSort->pSortKeys = pMergeKeys;
  /*
   * The partial sort keeps only the per-shard top-N candidates.  The final sort above applies
   * the original limit/offset once over the merged stream; giving the partial sort the offset
   * too would drop rows from every shard before the global offset is applied.
   */
  if (NULL != pPartSort->pLimit && limitHasFiniteRows(pPartSort->pLimit)) {
    SLimitNode* pLocalLimit = (SLimitNode*)pPartSort->pLimit;
    if (NULL != pLocalLimit->offset) {
      pLocalLimit->limit->datum.i += pLocalLimit->offset->datum.i;
      pLocalLimit->offset->datum.i = 0;
    }
  }

  int32_t             groupId = pCxt->groupId + 1;
  SExchangeLogicNode* pExchange = NULL;
  code = splCreateParaProducerExchange(pSortNode, pPartSort, groupId, &pExchange);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to build the sort exchange, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    nodesDestroyNode((SNode*)pPartSort);
    return code;
  }
  /*
   * The exchange into the final sort must deliver every producer's top-N candidates: the final
   * sort applies the authoritative limit/offset once over the merged shards.  The exchange
   * helper copies the producer sort's limit onto the exchange, which would make the exchange stop
   * fetching after that many rows from whichever shards arrived first instead of feeding the sort
   * every candidate.
   */
  if (NULL != pExchange->node.pLimit) {
    nodesDestroyNode(pExchange->node.pLimit);
    pExchange->node.pLimit = NULL;
  }
  planBuildExchangeParaContract(&producer, &pExchange->paraContract);

  SLogicSubplan* pProducerSubplan = splCreateParaProducerSubplan(pCxt, pPartSort, groupId);
  if (NULL == pProducerSubplan) {
    planError("QID:0x%" PRIx64 ", %s failed to build the sort producer subplan, code:%s", pCxt->queryId, __func__,
              tstrerror(terrno));
    nodesDestroyNode((SNode*)pPartSort);
    return terrno;
  }
  if (!dynamicVstable) {
    planParaAdoptOwnerVgroups(pOwner, pProducerSubplan);
  }
  planSetProducerOutputDim(&producer);
  pPartSort->paraPlan.para = producer;
  if (dynamicVstable) {
    /* The partial sort above the DQC carries the fragment's contract; the DQC itself only reads
     * the capacity and dimension it needs for the runtime shard decision. */
    SDynQueryCtrlLogicNode* pDqc = planFindVirtualStableDqc(pPartSort);
    if (NULL != pDqc) {
      pDqc->node.paraPlan.para = producer;
      pDqc->node.paraPlan.para.pRangeBoundsOwned = false;  // borrowed from the producer node
      pDqc->node.paraPlan.para.enabled = false;
    }
  }
  pPartSort->groupAction = GROUP_ACTION_KEEP;
  pSortNode->splitDone = true;
  splMarkParaOwnedFragment(pProducerSubplan, "parallel global sort producer");

  code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pProducerSubplan);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to attach the sort producer subplan, code:%s", pCxt->queryId,
              __func__, tstrerror(code));
    return code;
  }
  pOwner->subplanType = SUBPLAN_TYPE_MERGE;
  pCxt->groupId = groupId + 1;

  if (NULL != pAdded && NULL == taosArrayPush(pAdded, &pExchange)) {
    planError("QID:0x%" PRIx64 ", %s failed to record the sort exchange, code:%s", pCxt->queryId, __func__,
              tstrerror(terrno));
    return terrno;
  }

  planDebug("QID:0x%" PRIx64 ", %s rewrote global sort into exchange consumers, consumerGroupId:%d, "
            "producerGroupId:%d, outputMode:%d, producerInput:%d",
            pCxt->queryId, __func__, pOwner->id.groupId, groupId, (int)producer.outputMode,
            (int)producer.inputType);
  return TSDB_CODE_SUCCESS;
}

static bool planParaNodeIsJoinConsumer(const SLogicNode* pNode) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_JOIN != nodeType((const SNode*)pNode) ||
      !pNode->paraPlan.para.enabled || pNode->splitDone) {
    return false;
  }
  return PARA_EXEC_EXCHANGE == pNode->paraPlan.para.inputType &&
         PARA_METHOD_HASH == pNode->paraPlan.para.inputMethod &&
         (OUTPUT_SHARD_KEEP_INPUT == pNode->paraPlan.para.outputMode ||
          OUTPUT_SHARD_NONE == pNode->paraPlan.para.outputMode);
}

static SLogicNode* planFindParaJoinConsumerInNode(SLogicNode* pNode) {
  if (planParaNodeIsJoinConsumer(pNode)) {
    return pNode;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    SLogicNode* pFound = planFindParaJoinConsumerInNode((SLogicNode*)pChild);
    if (NULL != pFound) {
      return pFound;
    }
  }
  return NULL;
}

static bool planFindParaJoinConsumer(SLogicSubplan* pSubplan, SPlanParaRewriteTarget* pTarget) {
  if (NULL == pSubplan) {
    return false;
  }
  SLogicNode* pJoin = planFindParaJoinConsumerInNode(pSubplan->pNode);
  if (NULL != pJoin) {
    pTarget->pSubplan = pSubplan;
    pTarget->pAgg = pJoin;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    if (planFindParaJoinConsumer((SLogicSubplan*)pChild, pTarget)) {
      return true;
    }
  }
  return false;
}

/*
 * Co-partitioning both inputs of a hash join requires the sharder to hash the same values on both
 * sides. That is only guaranteed when every equality key is a plain column and both sides have
 * the same type: the sharder hashes raw slot bytes, while normalizeHashJoinKeyTypes() only changes
 * the expression type seen by the join. Anything else keeps the old input-parallel plan.
 */
static bool planJoinCondKeysAreHashable(const SNode* pCond, int32_t* pKeyCount) {
  if (NULL == pCond) {
    return true;
  }

  switch (nodeType(pCond)) {
    case QUERY_NODE_LOGIC_CONDITION: {
      const SLogicConditionNode* pLogic = (const SLogicConditionNode*)pCond;
      if (LOGIC_COND_TYPE_AND != pLogic->condType || NULL == pLogic->pParameterList) {
        return false;
      }
      const SNode* pChild = NULL;
      FOREACH(pChild, pLogic->pParameterList) {
        if (!planJoinCondKeysAreHashable(pChild, pKeyCount)) {
          return false;
        }
      }
      return true;
    }
    case QUERY_NODE_OPERATOR: {
      const SOperatorNode* pOp = (const SOperatorNode*)pCond;
      if (OP_TYPE_EQUAL != pOp->opType) {
        return false;
      }
      SNode* pLeft = pOp->pLeft;
      SNode* pRight = pOp->pRight;
      if (NULL != pLeft && QUERY_NODE_TARGET == nodeType(pLeft)) {
        pLeft = ((STargetNode*)pLeft)->pExpr;
      }
      if (NULL != pRight && QUERY_NODE_TARGET == nodeType(pRight)) {
        pRight = ((STargetNode*)pRight)->pExpr;
      }
      if (NULL == pLeft || NULL == pRight || QUERY_NODE_COLUMN != nodeType(pLeft) ||
          QUERY_NODE_COLUMN != nodeType(pRight)) {
        return false;
      }
      if (((const SColumnNode*)pLeft)->node.resType.type != ((const SColumnNode*)pRight)->node.resType.type) {
        return false;
      }
      ++(*pKeyCount);
      return true;
    }
    default:
      return false;
  }
}

static bool planParaJoinShardLocal(const SLogicNode* pNode, const SLogicNode* pJoin) {
  if (pNode == pJoin) {
    return true;
  }
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_PROJECT != nodeType((const SNode*)pNode) ||
      NULL != pNode->pLimit || NULL != pNode->pSlimit) {
    return false;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planParaJoinShardLocal((const SLogicNode*)pChild, pJoin)) {
      return true;
    }
  }
  return false;
}

/*
 * A Project/Sort chain above the join can keep the join itself single-mouth while its two
 * input producers publish shards: each exchange merges the side into one stream, the join
 * runs once, and the Sort/Limit above it also runs once.  Anything else (an aggregate, a
 * window, another join) owns a parallel rewrite of its own and is not a plain consumer.
 */
static bool planParaJoinSingleMouthConsumer(const SLogicNode* pNode, const SLogicNode* pJoin) {
  if (pNode == pJoin) {
    return true;
  }
  if (NULL == pNode) {
    return false;
  }
  ENodeType type = nodeType((const SNode*)pNode);
  if (type != QUERY_NODE_LOGIC_PLAN_PROJECT && type != QUERY_NODE_LOGIC_PLAN_SORT) {
    return false;
  }
  if (type == QUERY_NODE_LOGIC_PLAN_SORT && ((const SSortLogicNode*)pNode)->groupSort) {
    return false;
  }
  if (1 != LIST_LENGTH(pNode->pChildren)) {
    return false;
  }
  return planParaJoinSingleMouthConsumer((const SLogicNode*)nodesListGetNode(pNode->pChildren, 0), pJoin);
}

/* Nearest enabled operator on the path root -> join, excluding the join itself. A partial
 * aggregate producer above the join is the stage that absorbs the join shards; a final aggregate
 * consumer (inputType EXCHANGE) is not. */
static SLogicNode* planFindEnabledAncestor(const SLogicNode* pNode, const SLogicNode* pJoin, bool* pContains) {
  *pContains = false;
  if (pNode == pJoin) {
    *pContains = true;
    return NULL;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    bool        childContains = false;
    SLogicNode* pFound = planFindEnabledAncestor((const SLogicNode*)pChild, pJoin, &childContains);
    if (!childContains) {
      continue;
    }
    *pContains = true;
    if (pNode->paraPlan.para.enabled) {
      return (SLogicNode*)pNode;
    }
    return pFound;
  }
  return NULL;
}

static bool planJoinKeysAreHashable(const SJoinLogicNode* pJoin, int32_t* pKeyCount) {
  *pKeyCount = 0;
  if (NULL == pJoin) {
    return false;
  }
  if (!planJoinCondKeysAreHashable(pJoin->pPrimKeyEqCond, pKeyCount) ||
      !planJoinCondKeysAreHashable(pJoin->pColEqCond, pKeyCount) ||
      !planJoinCondKeysAreHashable(pJoin->pTagEqCond, pKeyCount)) {
    planDebug("%s join has a non-column or mixed-type equality key", __func__);
    return false;
  }
  if (*pKeyCount <= 0) {
    planDebug("%s join has no hashable equality keys", __func__);
    return false;
  }
  return true;
}

static SVgroupsInfo* planDupVgroups(const SVgroupsInfo* pSrc) {
  if (pSrc == NULL) {
    return NULL;
  }
  size_t bytes = VGROUPS_INFO_SIZE(pSrc);
  SVgroupsInfo* pDst = taosMemoryMalloc(bytes);
  if (pDst != NULL) {
    memcpy(pDst, pSrc, bytes);
  }
  return pDst;
}

/* The Sort that provides a merge-join input's order, possibly behind a row-wise Project. */
static SLogicNode* planFindTimeSortBoundary(SLogicNode* pInput) {
  SLogicNode* p = pInput;
  while (NULL != p) {
    ENodeType type = nodeType((const SNode*)p);
    if (QUERY_NODE_LOGIC_PLAN_SORT == type) {
      return p;
    }
    if (QUERY_NODE_LOGIC_PLAN_PROJECT != type && QUERY_NODE_LOGIC_PLAN_PARTITION != type) {
      return NULL;
    }
    if (NULL != p->pLimit || NULL != p->pSlimit || 1 != LIST_LENGTH(p->pChildren)) {
      return NULL;
    }
    p = (SLogicNode*)nodesListGetNode(p->pChildren, 0);
  }
  return NULL;
}

/*
 * A theta join is a nested-loop join: it consumes whole blocks and never reads its inputs in
 * order. The stable scans feeding it were promoted to merge scans only because the planner asks
 * every join input for globally ordered data. A merge scan's table list is emitted group-ordered
 * and cannot be cut, so demote the single scan below the input back to a plain table scan -- its
 * per-vgroup producers can then slice the table list and scan in parallel.
 */
static void planThetaDemoteSuperScan(SLogicNode* pInput) {
  int32_t         scanCount = 0;
  SScanLogicNode* pScan = planParaFindSingleScanMutable(pInput, &scanCount);
  if (NULL != pScan && 1 == scanCount && SCAN_TYPE_TABLE_MERGE == pScan->scanType &&
      TSDB_SUPER_TABLE == pScan->tableType) {
    pScan->scanType = SCAN_TYPE_TABLE;
  }
}

static bool planThetaRowSameColumn(const SNode* pProjExpr, const SNode* pJoinTarget) {
  if (NULL == pProjExpr || NULL == pJoinTarget) {
    return false;
  }
  const SNode* pTargetExpr = pJoinTarget;
  if (QUERY_NODE_TARGET == nodeType(pJoinTarget)) {
    pTargetExpr = ((const STargetNode*)pJoinTarget)->pExpr;
  }
  if (QUERY_NODE_COLUMN != nodeType(pProjExpr) || QUERY_NODE_COLUMN != nodeType(pTargetExpr)) {
    return false;
  }
  const SColumnNode* pProj = (const SColumnNode*)pProjExpr;
  const SColumnNode* pTargetCol = (const SColumnNode*)pTargetExpr;
  return 0 == strcmp(pProj->colName, pTargetCol->colName) &&
         0 == strcmp(pProj->tableAlias, pTargetCol->tableAlias) &&
         0 == strcmp(pProj->node.aliasName, pTargetCol->node.aliasName) &&
         pProj->node.resType.type == pTargetCol->node.resType.type &&
         pProj->node.resType.bytes == pTargetCol->node.resType.bytes &&
         pProj->node.resType.precision == pTargetCol->node.resType.precision &&
         pProj->node.resType.scale == pTargetCol->node.resType.scale;
}

/*
 * A row-output CROSS/inner join is normally wrapped by a top-level Projection that only renames
 * the join's columns slot for slot. The join itself can publish its output shards and hand its
 * blocks to the result sink directly; keeping the projection would both copy every output block
 * (or require an identity-passthrough special case) and keep the join one operator level below
 * the parallel stage root.
 */
static bool planThetaRowIdentityProjection(SLogicNode* pRoot, const SLogicNode* pJoin) {
  if (NULL == pRoot || NULL == pJoin || QUERY_NODE_LOGIC_PLAN_PROJECT != nodeType((const SNode*)pRoot)) {
    return false;
  }
  SProjectLogicNode* pProj = (SProjectLogicNode*)pRoot;
  if (NULL != pRoot->pConditions || NULL != pRoot->pLimit || NULL != pRoot->pSlimit || pProj->timeAlignProject ||
      pProj->timeAlignOutputOrder || pProj->isSetOpProj) {
    return false;
  }
  if (NULL == pRoot->pChildren || 1 != LIST_LENGTH(pRoot->pChildren) ||
      nodesListGetNode(pRoot->pChildren, 0) != (const SNode*)pJoin) {
    return false;
  }
  if (NULL == pProj->pProjections || NULL == pJoin->pTargets ||
      LIST_LENGTH(pProj->pProjections) != LIST_LENGTH(pJoin->pTargets)) {
    return false;
  }
  SNode* pProjExpr = NULL;
  SNode* pJoinTarget = NULL;
  FORBOTH(pProjExpr, pProj->pProjections, pJoinTarget, pJoin->pTargets) {
    if (!planThetaRowSameColumn(pProjExpr, pJoinTarget)) {
      return false;
    }
  }
  return true;
}

static int32_t planRewriteParaJoinTopology(SPlanContext* pCxt, SPlanParaRewriteTarget* pTarget, SArray* pAdded) {
  SLogicSubplan* pOwner = pTarget->pSubplan;
  SLogicNode*    pJoinNode = pTarget->pAgg;

  if (2 != LIST_LENGTH(pJoinNode->pChildren)) {
    planError("QID:0x%" PRIx64 ", %s parallel join must have two inputs, children:%d", pCxt->queryId, __func__,
              (int)LIST_LENGTH(pJoinNode->pChildren));
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }

  /*
   * Time-partitioned join: both inputs are the same table/stable with the same bounded scan range
   * and the join has a primary-timestamp equality. Each input splits into the same time shards and
   * the join runs once per shard; a matching pair always carries the same ts, so no match crosses
   * a window. This is preferred over hash co-partitioning whenever it applies.
   */
  bool joinTimePartition = planJoinTimePartitionInfo((const SJoinLogicNode*)pJoinNode, NULL);
  const SLogicNode* pLeftIn = (const SLogicNode*)nodesListGetNode(pJoinNode->pChildren, 0);
  const SLogicNode* pRightIn = (const SLogicNode*)nodesListGetNode(pJoinNode->pChildren, 1);
  /*
   * A theta join is split by its LEFT input only; the right input is replayed inside every join
   * shard. A boundary that would have to be split for a co-partitioned join is harmless in the
   * right input here, because that subtree is never divided. The left input must still be a
   * boundary-free producer, and the right input must not already contain a parallel stage (its
   * shards would then multiply per clone).
   */
  bool thetaJoinShape = !joinTimePartition && planCanSplitThetaJoinAsProducer((const SJoinLogicNode*)pJoinNode);
  bool leftNeedsSplit = planParaProducerNeedsSplit(pJoinNode, pLeftIn);
  bool rightNeedsSplit = thetaJoinShape ? false : planParaProducerNeedsSplit(pJoinNode, pRightIn);
  bool leftTimeBoundary = joinTimePartition && leftNeedsSplit && planJoinTimeInputIsSortBoundary(pLeftIn);
  bool rightTimeBoundary = joinTimePartition && rightNeedsSplit && planJoinTimeInputIsSortBoundary(pRightIn);
  if ((leftNeedsSplit && !leftTimeBoundary) || (rightNeedsSplit && !rightTimeBoundary)) {
    planDebug("QID:0x%" PRIx64 ", parallel join stays serial: an input hides a boundary the split owns, "
              "groupId:%d, join:%p, time:%d",
              pCxt->queryId, pOwner->id.groupId, pJoinNode, (int)joinTimePartition);
    planClearParaControl(pJoinNode);
    return TSDB_CODE_SUCCESS;
  }

  SNodeList* pChildren = pJoinNode->pChildren;
  SLogicNode* pLeft = (SLogicNode*)nodesListGetNode(pChildren, 0);
  SLogicNode* pRight = (SLogicNode*)nodesListGetNode(pChildren, 1);
  if (NULL == pLeft || NULL == pRight || NULL == pChildren->pHead || NULL == pChildren->pHead->pNext) {
    planError("QID:0x%" PRIx64 ", %s failed to detach the join inputs", pCxt->queryId, __func__);
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }
  /*
   * A limit over a join input is a per-input limit: splitting the input would duplicate it.
   * A limit above the join is a consumer-side limit; a single-mouth consumer chain
   * (Project/Sort) can absorb the join's merged output once, so the join itself stays serial
   * while its two input producers publish shards.
   */
  bool        singleMouthChain = planParaJoinSingleMouthConsumer(pOwner->pNode, pJoinNode);
  bool        serialJoinInputCut = false;
  if (planParaSubtreeHasLimit(pLeft) || planParaSubtreeHasLimit(pRight)) {
    planDebug("QID:0x%" PRIx64 ", parallel join stays serial: a limit sits inside a join input, groupId:%d, "
              "join:%p",
              pCxt->queryId, pOwner->id.groupId, pJoinNode);
    planClearParaControl(pJoinNode);
    return TSDB_CODE_SUCCESS;
  }
  if (planParaSubtreeHasLimit(pOwner->pNode) && !singleMouthChain) {
    planDebug("QID:0x%" PRIx64 ", parallel join stays serial: limit in the same subplan without a "
              "single-mouth consumer chain, groupId:%d, join:%p",
              pCxt->queryId, pOwner->id.groupId, pJoinNode);
    planClearParaControl(pJoinNode);
    return TSDB_CODE_SUCCESS;
  }
  bool        ancestorContains = false;
  SLogicNode* pStageRoot = planFindEnabledAncestor(pOwner->pNode, pJoinNode, &ancestorContains);
  bool        shardLocal = planParaJoinShardLocal(pOwner->pNode, pJoinNode);
  serialJoinInputCut = singleMouthChain && !shardLocal;
  /*
   * A time-range dimension on the join rule asks for the same co-partitioned time windows the
   * automatic planner selects: both inputs split the same scan range into the same ordered
   * shards, so merge/ASOF/WINDOW joins stay ordered per shard and the shards concatenate in
   * time order. An explicit time-range rule on a hash join asks for the same shape when the
   * equality includes the primary timestamp.
   */
  EParaExecInput joinHintInput = pJoinNode->paraPlan.producerInputType;
  bool autoJoinDimension = PARA_EXEC_NONE == joinHintInput;
  int32_t keyCount = 0;
  bool    hashable = planJoinKeysAreHashable((const SJoinLogicNode*)pJoinNode, &keyCount);
  bool manualTimeJoin = PARA_EXEC_TIME_RANGE == joinHintInput;
  bool timePartitionable = joinTimePartition && !serialJoinInputCut && (autoJoinDimension || manualTimeJoin);
  /*
   * The pointer handoff is valid on one table/stable (every shard's two scans run on the same
   * vgroup's node) or when the whole join's scan vgroups are placed on one endpoint. In both
   * cases force the local block mode for this parallel join.
   */
  bool joinOneNode = planJoinInputsShareOneNode(pLeft, pRight);
  bool localBlockAllowed = timePartitionable || joinOneNode;
  planDebug("QID:0x%" PRIx64 ", parallel join local block, time:%d oneNode:%d use:%d, join:%p",
            pCxt->queryId, (int)timePartitionable, (int)joinOneNode, (int)localBlockAllowed, pJoinNode);
  /*
   * The partial aggregate producer above the join is the stage that absorbs the join shards. A
   * grouped partial publishes HASH_GROUP shards; a global partial publishes KEEP (one partial per
   * join shard). Both compose with either split: the final aggregate over a global partial is a
   * single-mouth merge of every partial row (counts add up whatever the shard source), and a
   * time-split KEEP stage additionally keeps its windows disjoint.
   */
  /*
   * The stage above a theta join publishes one partial result per join shard (KEEP), just like
   * the time-partitioned join's global partial. Accept that shape here; the theta branch below
   * rewrites the stage's producer contract to the exchange consumer it really is.
   */
  bool partialWindowStage =
      NULL != pStageRoot && pStageRoot->paraPlan.para.enabled &&
      QUERY_NODE_LOGIC_PLAN_WINDOW == nodeType((const SNode*)pStageRoot) &&
      WINDOW_TYPE_INTERVAL == ((const SWindowLogicNode*)pStageRoot)->winType &&
      0 == ((const SWindowLogicNode*)pStageRoot)->partType &&
      INTERVAL_ALGO_HASH == ((const SWindowLogicNode*)pStageRoot)->windowAlgo &&
      pStageRoot->paraPlan.para.inputType != PARA_EXEC_EXCHANGE &&
      pStageRoot->paraPlan.para.outputMode == OUTPUT_SHARD_KEEP_INPUT;
  bool producerStage = NULL != pStageRoot && pStageRoot->paraPlan.para.enabled &&
                       (QUERY_NODE_LOGIC_PLAN_AGG == nodeType((const SNode*)pStageRoot) || partialWindowStage) &&
                       pStageRoot->paraPlan.para.inputType != PARA_EXEC_EXCHANGE &&
                       (pStageRoot->paraPlan.para.outputMode == OUTPUT_SHARD_HASH_GROUP ||
                        pStageRoot->paraPlan.para.outputMode == OUTPUT_SHARD_KEEP_INPUT);
  if (partialWindowStage) {
    pStageRoot->paraPlan.para.serverSelectDimension = false;
    pStageRoot->paraPlan.para.serverSelectOutputMode = false;
  }
  /*
   * A row-output join (COUNT-less query) has no aggregate stage above it. When the join was
   * auto-selected as a theta consumer and only row-wise projections sit between it and the
   * subplan root, the join can publish its output rows as KEEP shards: qworker clones the
   * fragment per left shard and the subplan's dispatcher sink merges the clones' row streams
   * back into the client's single stream. The contract is moved to the projection root, which is
   * the node qworker inspects.
   */
  bool thetaOwnStage = false;
  if (!producerStage && thetaJoinShape && NULL != pOwner->pNode && pOwner->pNode != (SLogicNode*)pJoinNode &&
      pJoinNode->paraPlan.para.enabled && PARA_EXEC_EXCHANGE == pJoinNode->paraPlan.para.inputType &&
      OUTPUT_SHARD_KEEP_INPUT == pJoinNode->paraPlan.para.outputMode &&
      planParaJoinShardLocal(pOwner->pNode, pJoinNode)) {
    thetaOwnStage = true;
  }
  /*
   * Theta replication: the LEFT input splits into producer shards and every join shard replays the
   * whole right input. The left input must be a single native scan the producer contract can
   * split: by time windows or by balanced row slices.
   */
  bool thetaLeftSplittable = false;
  if (thetaJoinShape && !timePartitionable && !serialJoinInputCut && !hashable &&
      (producerStage || thetaOwnStage)) {
    int32_t leftScanCount = 0;
    const SScanLogicNode* pLeftScanForTheta = planAutoFindSingleScan(pLeftIn, &leftScanCount);
    if (NULL != pLeftScanForTheta && 1 == leftScanCount) {
      thetaLeftSplittable = SCAN_TYPE_TABLE == pLeftScanForTheta->scanType ||
                            (SCAN_TYPE_TABLE_MERGE == pLeftScanForTheta->scanType &&
                             TSDB_SUPER_TABLE == pLeftScanForTheta->tableType);
    }
  }
  bool thetaReplicate = thetaLeftSplittable;
  planDebug("QID:0x%" PRIx64 ", theta join check shape:%d time:%d serialCut:%d hashable:%d producerStage:%d "
            "leftScan:%d stageRoot:%p rootType:%d rootEnabled:%d", pCxt->queryId, (int)thetaJoinShape,
            (int)timePartitionable, (int)serialJoinInputCut, (int)hashable, (int)producerStage,
            (int)thetaLeftSplittable, pStageRoot,
            pStageRoot == NULL ? -1 : (int)nodeType((SNode*)pStageRoot),
            pStageRoot == NULL ? -1 : (int)pStageRoot->paraPlan.para.enabled);
  if (!timePartitionable && JOIN_ALGO_HASH != ((const SJoinLogicNode*)pJoinNode)->joinAlgo && !thetaReplicate) {
    planDebug("QID:0x%" PRIx64 ", parallel join stays serial: the time split is the only option for algo:%d, "
              "groupId:%d, join:%p",
              pCxt->queryId, (int)((const SJoinLogicNode*)pJoinNode)->joinAlgo, pOwner->id.groupId, pJoinNode);
    planClearParaControl(pJoinNode);
    return TSDB_CODE_SUCCESS;
  }
  if (!shardLocal && !((producerStage || thetaOwnStage) && (hashable || timePartitionable || thetaReplicate)) &&
      !serialJoinInputCut) {
    planDebug("QID:0x%" PRIx64 ", parallel join stays serial: non-row-wise ancestor without a mergeable "
              "producer stage, groupId:%d, rootType:%d, stageRoot:%p, producerStage:%d, hashable:%d, time:%d",
              pCxt->queryId, pOwner->id.groupId, (int)nodeType(pOwner->pNode), pStageRoot, (int)producerStage,
              (int)hashable, (int)timePartitionable);
    planClearParaControl(pJoinNode);
    return TSDB_CODE_SUCCESS;
  }

  SLogicNode* pLeftSort = planFindTimeSortBoundary(pLeft);
  SLogicNode* pRightSort = planFindTimeSortBoundary(pRight);
  const SScanLogicNode* pLeftScan = planJoinSingleNativeScan(pLeft);
  const SScanLogicNode* pRightScan = planJoinSingleNativeScan(pRight);
  /*
   * A super-table merge join needs one globally ordered stream per input. Only the
   * merge-shard shape below (a producer stage above the join) runs the per-window
   * Merge that orders the vgroup streams; without such a stage, keep the serial
   * stable-split plan instead of feeding a merge join concatenated vgroup streams.
   */
  if (timePartitionable && !producerStage && JOIN_ALGO_MERGE == ((const SJoinLogicNode*)pJoinNode)->joinAlgo &&
      NULL != pLeftScan && NULL != pRightScan &&
      TSDB_SUPER_TABLE == pLeftScan->tableType && TSDB_SUPER_TABLE == pRightScan->tableType &&
      NULL != pLeftScan->pVgroupList && pLeftScan->pVgroupList->numOfVgroups > 1 &&
      NULL != pRightScan->pVgroupList && pRightScan->pVgroupList->numOfVgroups > 1) {
    planDebug("QID:0x%" PRIx64 ", parallel super-table merge join stays serial without a producer stage, "
              "groupId:%d, join:%p",
              pCxt->queryId, pOwner->id.groupId, pJoinNode);
    planClearParaControl(pJoinNode);
    return TSDB_CODE_SUCCESS;
  }
  bool mergeShardShape = timePartitionable && producerStage && NULL == pLeftSort && NULL == pRightSort &&
                         NULL != pLeftScan && NULL != pRightScan &&
                         TSDB_SUPER_TABLE == pLeftScan->tableType &&
                         TSDB_SUPER_TABLE == pRightScan->tableType &&
                         SCAN_TYPE_TABLE_MERGE == pLeftScan->scanType &&
                         SCAN_TYPE_TABLE_MERGE == pRightScan->scanType && NULL != pLeftScan->pVgroupList &&
                         pLeftScan->pVgroupList->numOfVgroups > 1 && NULL != pRightScan->pVgroupList &&
                         pRightScan->pVgroupList->numOfVgroups > 1;
  if (timePartitionable && producerStage && NULL == pLeftSort && NULL == pRightSort) {
    planDebug("QID:0x%" PRIx64 ", merge shard shape check, leftScan:%p type:%d vgroups:%d range:[%" PRId64
              ",%" PRId64 "] rightScan:%p type:%d vgroups:%d range:[%" PRId64 ",%" PRId64 "] shape:%d",
              pCxt->queryId, pLeftScan, NULL == pLeftScan ? -1 : (int)pLeftScan->scanType,
              NULL == pLeftScan || NULL == pLeftScan->pVgroupList ? 0 : pLeftScan->pVgroupList->numOfVgroups,
              NULL == pLeftScan ? 0 : pLeftScan->scanRange.skey,
              NULL == pLeftScan ? 0 : pLeftScan->scanRange.ekey, pRightScan,
              NULL == pRightScan ? -1 : (int)pRightScan->scanType,
              NULL == pRightScan || NULL == pRightScan->pVgroupList ? 0 : pRightScan->pVgroupList->numOfVgroups,
              NULL == pRightScan ? 0 : pRightScan->scanRange.skey,
              NULL == pRightScan ? 0 : pRightScan->scanRange.ekey, (int)mergeShardShape);
  }
  if (mergeShardShape) {
    /*
     * Super-table merge join: time-slice each vgroup's table-merge scan, then merge the same
     * window of every vgroup back into one ordered stream before the join runs on it. The Merge
     * inside the clone owns one channel per producer task (vgroup); its exchange children keep
     * that task's output shards, and the consumer clone owns one window, so its exchanges hand
     * the Merge that window of each vgroup. Windows then run concurrently; their ordered outputs
     * concatenate in window order, which is the order the serial plan produced.
     */
    int32_t branchParas = pJoinNode->paraPlan.para.maxParaCount;
    if (branchParas < 2) {
      branchParas = planParaTaskCap();
    }
    /*
     * One stable scan task runs per vgroup, and all vgroups pair shard i of the left and right
     * sides. A fixed, modest slice count keeps that grid identical on every vnode; a full
     * per-vnode task budget multiplies by the vgroup count and oversubscribes the stage.
     */
    int32_t scanParas = TMIN(branchParas, 8);
    pStageRoot->paraPlan.para.inputType = PARA_EXEC_EXCHANGE;
    pStageRoot->paraPlan.para.inputMethod = PARA_METHOD_HASH;
    pStageRoot->paraPlan.para.maxParaCount = branchParas;
    pStageRoot->paraPlan.para.allowAdjust = false;
    pStageRoot->paraPlan.para.selfOutputValid = true;
    bool groupedStage = QUERY_NODE_LOGIC_PLAN_AGG == nodeType((const SNode*)pStageRoot) &&
                        NULL != ((const SAggLogicNode*)pStageRoot)->pGroupKeys &&
                        LIST_LENGTH(((const SAggLogicNode*)pStageRoot)->pGroupKeys) > 0;
    pStageRoot->paraPlan.para.selfOutputMode = groupedStage ? OUTPUT_SHARD_HASH_GROUP : OUTPUT_SHARD_KEEP_INPUT;
    pStageRoot->paraPlan.para.selfOutputShardCount = branchParas;
    int32_t groupId = pCxt->groupId + 1;
    SScanLogicNode* pScans[2] = {(SScanLogicNode*)pLeftScan, (SScanLogicNode*)pRightScan};
    for (int32_t side = 0; side < 2; ++side) {
      SScanLogicNode* pScan = pScans[side];
      SLogicNode*     pParent = pScan->node.pParent;
      SNodeList*      pMergeKeys = NULL;
      SNode*          pTs = NULL;
      SNode*          pPk = NULL;
      int32_t         code = TSDB_CODE_SUCCESS;
      if (NULL == pParent) {
        planClearParaControl(pJoinNode);
        return TSDB_CODE_SUCCESS;
      }
      code = stbSplFindPrimaryKeyFromScan(pScan, &pTs);
      if (TSDB_CODE_SUCCESS == code && NULL != pTs) {
        code = stbSplCreateMergeKeysByExpr(pTs, pScan->scanSeq[0] > 0 ? ORDER_ASC : ORDER_DESC, &pMergeKeys);
      } else if (TSDB_CODE_SUCCESS == code) {
        code = TSDB_CODE_PLAN_INTERNAL_ERROR;
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = stbSplFindPkFromScan(pScan, &pPk);
      }
      if (TSDB_CODE_SUCCESS == code && NULL != pPk) {
        code = stbSplCreateMergeKeysByExpr(pPk, pScan->scanSeq[0] > 0 ? ORDER_ASC : ORDER_DESC, &pMergeKeys);
      }
      SMergeLogicNode* pMerge = NULL;
      if (TSDB_CODE_SUCCESS == code) {
        code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_MERGE, (SNode**)&pMerge);
      }
      if (TSDB_CODE_SUCCESS == code) {
        pMerge->needSort = true;
        pMerge->localBlockExchange = true;
        pMerge->numOfChannels = pScan->pVgroupList->numOfVgroups;
        pMerge->srcGroupId = groupId + side;
        pMerge->srcEndGroupId = groupId + side;
        pMerge->numOfSubplans = 1;
        pMerge->groupSort = ((const SJoinLogicNode*)pJoinNode)->grpJoin;
        pMerge->node.precision = pScan->node.precision;
        pMerge->node.dynamicOp = false;
        pMerge->node.inputTsOrder = pScan->node.outputTsOrder;
        pMerge->node.outputTsOrder = pScan->node.outputTsOrder;
        pMerge->node.requireDataOrder = pScan->node.requireDataOrder;
        pMerge->node.resultDataOrder = pScan->node.resultDataOrder;
        pMerge->pMergeKeys = pMergeKeys;
        pMergeKeys = NULL;
        pMerge->node.stmtRoot = pScan->node.stmtRoot;
        pScan->node.stmtRoot = false;
        code = nodesCloneList(pScan->node.pTargets, &pMerge->pInputs);
      }
      if (TSDB_CODE_SUCCESS == code) {
        code = nodesCloneList(pScan->node.pTargets, &pMerge->node.pTargets);
      }
      /* The Merge takes the scan's exact slot; the scan becomes the producer subplan root. */
      if (TSDB_CODE_SUCCESS == code) {
        bool  replaced = false;
        SNode* pNode = NULL;
        FOREACH(pNode, pParent->pChildren) {
          if (nodesEqualNode(pNode, (SNode*)pScan)) {
            REPLACE_NODE(pMerge);
            replaced = true;
            break;
          }
        }
        code = replaced ? TSDB_CODE_SUCCESS : TSDB_CODE_PLAN_INTERNAL_ERROR;
      }
      if (TSDB_CODE_SUCCESS == code) {
        pScan->node.pParent = NULL;
        pMerge->node.pParent = pParent;
        SParaExecDesc scanProducer = {0};
        scanProducer.enabled = true;
        scanProducer.inputType = PARA_EXEC_TIME_RANGE;
        scanProducer.inputMethod = PARA_METHOD_RANGE;
        scanProducer.maxParaCount = scanParas;
        scanProducer.allowAdjust = false;
        scanProducer.force = false;
        scanProducer.outputMode = OUTPUT_SHARD_KEEP_INPUT;
        scanProducer.fetchMode = PARA_FETCH_CONCURRENT;
        /* The Merge pairs output shard i across vgroups, so every vgroup and both join sides
         * must cut the same intervals: the executor splits the statement's unified scan range
         * instead of letting each vnode narrow it by local file extents or letting the server
         * choose a duration per side or per query. */
        scanProducer.serverSelectDimension = false;
        scanProducer.serverSelectOutputMode = false;
        scanProducer.durationDimension = false;
        scanProducer.fileSetDimension = false;
        scanProducer.dynamicShards = false;
        scanProducer.outputDimValid = true;
        scanProducer.outputDim.type = OUTPUT_DIM_COLUMN;
        scanProducer.outputDim.numColumns = 0;
        /* Windows cut from the statement's unified scan range: every vgroup and both scan
         * sides get the same boundaries, so window i of each vgroup can be merged before the
         * join runs on it. This is independent of the database duration: the contract is the
         * fixed shard count and boundary set derived from the scan range. */
        scanProducer.alignedTimeWindows = true;
        scanProducer.fileDurationMs = pCxt->daysPerFile > 0 ? (int64_t)pCxt->daysPerFile * 60 * 1000 : 0;
        const SSampleColumnRange* pTimeSample = pCxt->pSampleRange;
        if (pTimeSample != NULL && pTimeSample->requested && pTimeSample->valid &&
            TSDB_DATA_TYPE_TIMESTAMP == pTimeSample->type && pTimeSample->lo <= pTimeSample->hi) {
          scanProducer.alignedTimeDomainValid = true;
          scanProducer.alignedTimeLo = pTimeSample->lo;
          scanProducer.alignedTimeHi = pTimeSample->hi;
        }
        pScan->node.paraPlan.para = scanProducer;
        SLogicSubplan* pProducerSubplan = splCreateParaProducerSubplan(pCxt, (SLogicNode*)pScan, groupId + side);
        if (NULL == pProducerSubplan) {
          /* The Merge already owns the scan's slot; the plan teardown frees it. */
          nodesDestroyNode((SNode*)pScan);
          planClearParaControl(pJoinNode);
          return terrno;
        }
        splMarkParaOwnedFragment(pProducerSubplan, "merge join scan time producer");
        pProducerSubplan->splitFlag |= SUBPLAN_SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE;
        code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pProducerSubplan);
        if (TSDB_CODE_SUCCESS != code) {
          planClearParaControl(pJoinNode);
          return code;
        }
        /* The Merge output is ordered per cloned window; the clone block check already permits
         * cloning plain merge nodes, so no Sort-style ordered-output override is needed here. */
        pMerge->node.paraPlan.para.enabled = false;
      } else {
        nodesDestroyList(pMergeKeys);
        if (NULL != pMerge) {
          nodesDestroyNode((SNode*)pMerge);
        }
        planClearParaControl(pJoinNode);
        return code;
      }
    }
    planClearParaControl(pJoinNode);
    pJoinNode->splitDone = true;
    pOwner->subplanType = SUBPLAN_TYPE_MERGE;
    /* The transfer blocks stay pointers: the join stage must run on the scan's node. */
    pOwner->execOnChildNode = true;
    pCxt->groupId = groupId + 2;
    planDebug("QID:0x%" PRIx64 ", %s rewrote merge join over time-sharded merge scans, consumerGroupId:%d, "
              "paras:%d", pCxt->queryId, __func__, pOwner->id.groupId, branchParas);
    return TSDB_CODE_SUCCESS;
  }
  /*
   * Super-table merge join with an explicit ordered-input Sort (legacy shape): keep the Sort
   * inside the fragment and put a time-sharded scan producer below it.
   */
  bool sortShardShape = timePartitionable && producerStage && NULL != pLeftSort && NULL != pRightSort;
  if (sortShardShape) {
    int32_t branchParas = pJoinNode->paraPlan.para.maxParaCount;
    if (branchParas < 2) {
      branchParas = planParaTaskCap();
    }
    pStageRoot->paraPlan.para.inputType = PARA_EXEC_EXCHANGE;
    pStageRoot->paraPlan.para.inputMethod = PARA_METHOD_HASH;
    pStageRoot->paraPlan.para.maxParaCount = branchParas;
    pStageRoot->paraPlan.para.allowAdjust = false;
    pStageRoot->paraPlan.para.selfOutputValid = true;
    bool groupedStage = QUERY_NODE_LOGIC_PLAN_AGG == nodeType((const SNode*)pStageRoot) &&
                        NULL != ((const SAggLogicNode*)pStageRoot)->pGroupKeys &&
                        LIST_LENGTH(((const SAggLogicNode*)pStageRoot)->pGroupKeys) > 0;
    pStageRoot->paraPlan.para.selfOutputMode = groupedStage ? OUTPUT_SHARD_HASH_GROUP : OUTPUT_SHARD_KEEP_INPUT;
    pStageRoot->paraPlan.para.selfOutputShardCount = branchParas;
    int32_t groupId = pCxt->groupId + 1;
    for (int32_t side = 0; side < 2; ++side) {
      SLogicNode* pSort = side == 0 ? pLeftSort : pRightSort;
      SLogicNode* pScan = (SLogicNode*)nodesListGetNode(pSort->pChildren, 0);
      if (NULL == pScan || QUERY_NODE_LOGIC_PLAN_SCAN != nodeType((SNode*)pScan)) {
        planClearParaControl(pJoinNode);
        return TSDB_CODE_SUCCESS;
      }
      SListCell* pScanCell = pSort->pChildren->pHead;
      pScanCell->pNode = NULL;
      pScan->pParent = NULL;
      SExchangeLogicNode* pExchange = NULL;
      int32_t code = splCreateParaProducerExchange(pSort, pScan, groupId + side, &pExchange);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      pExchange->localBlockExchange = true;
      nodesListErase(pSort->pChildren, pScanCell);
      SParaExecDesc scanProducer = {0};
      scanProducer.enabled = true;
      scanProducer.inputType = PARA_EXEC_TIME_RANGE;
      scanProducer.inputMethod = PARA_METHOD_RANGE;
      scanProducer.maxParaCount = branchParas;
      scanProducer.allowAdjust = false;
      scanProducer.force = false;
      scanProducer.outputMode = OUTPUT_SHARD_KEEP_INPUT;
      scanProducer.fetchMode = PARA_FETCH_CONCURRENT;
      scanProducer.serverSelectDimension = true;
      scanProducer.serverSelectOutputMode = false;
      scanProducer.durationDimension = false;
      scanProducer.fileSetDimension = false;
      scanProducer.dynamicShards = false;
      scanProducer.outputDimValid = true;
      scanProducer.outputDim.type = OUTPUT_DIM_COLUMN;
      scanProducer.outputDim.numColumns = 0;
      planBuildExchangeParaContract(&scanProducer, &pExchange->paraContract);
      pScan->paraPlan.para = scanProducer;
      SLogicSubplan* pProducerSubplan = splCreateParaProducerSubplan(pCxt, pScan, groupId + side);
      if (NULL == pProducerSubplan) {
        return terrno;
      }
      splMarkParaOwnedFragment(pProducerSubplan, "merge join scan time producer");
      pProducerSubplan->splitFlag |= SUBPLAN_SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE;
      code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pProducerSubplan);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      if (NULL != pAdded && NULL == taosArrayPush(pAdded, &pExchange)) {
        return terrno;
      }
      /* The Sort orders one scan shard inside each clone; these flags tell qworker the Sort does
       * not block cloning the fragment per published shard. */
      pSort->paraPlan.para.enabled = false;
      pSort->paraPlan.para.shardOrderedOutput = true;
      pSort->paraPlan.para.selfOutputValid = true;
      pSort->paraPlan.para.selfOutputMode = OUTPUT_SHARD_KEEP_INPUT;
      pSort->paraPlan.para.selfOutputShardCount = branchParas;
      pSort->paraPlan.para.outputDimValid = true;
      pSort->paraPlan.para.outputDim.type = OUTPUT_DIM_COLUMN;
      pSort->paraPlan.para.outputDim.numColumns = 0;
    }
    planClearParaControl(pJoinNode);
    pJoinNode->splitDone = true;
    pOwner->subplanType = SUBPLAN_TYPE_MERGE;
    pOwner->execOnChildNode = true;
    pCxt->groupId = groupId + 2;
    planDebug("QID:0x%" PRIx64 ", %s rewrote merge join over time-sharded sorted scans, consumerGroupId:%d, "
              "paras:%d", pCxt->queryId, __func__, pOwner->id.groupId, branchParas);
    return TSDB_CODE_SUCCESS;
  }

  /*
   * Theta replication: shard the LEFT input, keep the right input inside the consumer fragment.
   * Every join clone runs one left-row slice against a full replay of the right input; each output
   * row belongs to exactly one left row, so the clones' results are disjoint and the partial
   * aggregate above publishes one local result per join shard.
   */
  if (thetaReplicate) {
    bool    rowJoinOwnsStage = false;
    int32_t branchParas = pJoinNode->paraPlan.para.maxParaCount;
    if (branchParas < 2) {
      branchParas = planParaTaskCap();
    }
    /*
     * The left rows are split by file windows when the planner can prove the bounded scan range
     * covers at least two of them: every window is read once, publishes one KEEP shard, and pairs
     * one-to-one with a join clone, so the blocks can be handed over by pointer. When the volume
     * is unknown (unbounded side, no database duration) or too small for a window split, the rows
     * are split round-robin as each scan block is produced instead.
     */
    int32_t               leftScanCount = 0;
    const SScanLogicNode* pLeftScan = planAutoFindSingleScan(pLeftIn, &leftScanCount);
    int32_t               leftWindows = 0;
    /*
     * Both ends must be bounded: an unbounded side makes the window count a lower bound on the
     * axis, not on the rows, and the executing node may then find a single file window inside
     * it. Such a scan pairs with a single KEEP shard and the theta stage collapses to one
     * executor, so the row split has to stay in charge for it.
     */
    bool leftRangeBounded = NULL != pLeftScan && pLeftScan->scanRange.skey != INT64_MIN &&
                            pLeftScan->scanRange.ekey != INT64_MAX;
    bool leftFileSplit = leftRangeBounded && 1 == leftScanCount &&
                         planAutoDurationWindowCount(pCxt, pLeftScan, &leftWindows) && leftWindows >= 2;
    /*
     * A super-table scan is demoted to a plain table scan (see planThetaDemoteSuperScan) so its
     * per-vgroup tasks can slice the table list and run the scan in parallel inside every vnode.
     * The rows those tasks produce are still split round-robin by the sink: table slices are not
     * balanced (data correlates with table order, so one slice can hold every matching row),
     * while the row split hands every join clone an equal share of one block stream.
     */
    planThetaDemoteSuperScan((SLogicNode*)pLeftIn);
    if (producerStage) {
      pStageRoot->paraPlan.para.inputType = PARA_EXEC_EXCHANGE;
      pStageRoot->paraPlan.para.inputMethod = PARA_METHOD_HASH;
      pStageRoot->paraPlan.para.maxParaCount = branchParas;
      pStageRoot->paraPlan.para.allowAdjust = false;
      pStageRoot->paraPlan.para.selfOutputValid = true;
      bool groupedStage = QUERY_NODE_LOGIC_PLAN_AGG == nodeType((const SNode*)pStageRoot) &&
                          NULL != ((const SAggLogicNode*)pStageRoot)->pGroupKeys &&
                          LIST_LENGTH(((const SAggLogicNode*)pStageRoot)->pGroupKeys) > 0;
      pStageRoot->paraPlan.para.selfOutputMode = groupedStage ? OUTPUT_SHARD_HASH_GROUP : OUTPUT_SHARD_KEEP_INPUT;
      pStageRoot->paraPlan.para.selfOutputShardCount = branchParas;
    } else {
      if (planThetaRowIdentityProjection(pOwner->pNode, pJoinNode)) {
        SProjectLogicNode* pRowProj = (SProjectLogicNode*)pOwner->pNode;
        int32_t            replCode = replaceLogicNode(pOwner, pOwner->pNode, pJoinNode);
        if (TSDB_CODE_SUCCESS != replCode) {
          planClearParaControl(pJoinNode);
          return replCode;
        }
        NODES_CLEAR_LIST(pRowProj->node.pChildren);
        nodesDestroyNode((SNode*)pRowProj);
        rowJoinOwnsStage = true;
      }
      /*
       * Row output: when the identity projection was removed the join is the stage root itself.
       * Every join clone publishes its own KEEP shard; the client fetches the shards
       * concurrently instead of the clones merging through a single dispatcher stream. With a
       * non-identity projection the projection root owns the exchange contract and qworker
       * clones the whole fragment per left shard into the single result stream.
       */
      SParaExecDesc rowStage = pJoinNode->paraPlan.para;
      rowStage.enabled = true;
      rowStage.inputType = PARA_EXEC_EXCHANGE;
      rowStage.inputMethod = PARA_METHOD_HASH;
      rowStage.maxParaCount = branchParas;
      rowStage.allowAdjust = false;
      if (rowJoinOwnsStage) {
        rowStage.selfOutputValid = true;
        rowStage.selfOutputMode = OUTPUT_SHARD_KEEP_INPUT;
        rowStage.selfOutputShardCount = branchParas;
        rowStage.shardOrderedOutput = false;
        rowStage.replayOutput = false;
      } else {
        rowStage.selfOutputValid = false;
        rowStage.selfOutputMode = OUTPUT_SHARD_NONE;
        rowStage.selfOutputShardCount = 0;
      }
      rowStage.outputMode = OUTPUT_SHARD_KEEP_INPUT;
      rowStage.outputDimValid = true;
      rowStage.outputDim.type = OUTPUT_DIM_COLUMN;
      rowStage.outputDim.numColumns = 0;
      rowStage.fetchMode = PARA_FETCH_CONCURRENT;
      rowStage.serverSelectDimension = false;
      rowStage.serverSelectOutputMode = false;
      pOwner->pNode->paraPlan.para = rowStage;
    }

    int32_t             groupId = pCxt->groupId + 1;
    SLogicNode*         pLeftKeep = (SLogicNode*)nodesListGetNode(pJoinNode->pChildren, 0);
    SExchangeLogicNode* pExchange = NULL;
    int32_t code = splReplaceWithParaProducerExchange(pOwner, pLeftKeep, groupId, &pExchange);
    if (TSDB_CODE_SUCCESS != code) {
      planClearParaControl(pJoinNode);
      return code;
    }
    if (joinOneNode) {
      pExchange->localBlockExchange = true;
    }

    /*
     * A file-window split reads each window once and publishes one KEEP shard per window, so the
     * join clones consume disjoint windows one-to-one and can receive the blocks by pointer. The
     * row split is the fallback: the left input is read once and each scan block is cut into
     * equal contiguous row slices, one per join shard. These inputs are often far too small for a
     * scan-level split (one file window), but the join work grows with left rows x right rows, so
     * the row split is the axis that matters; unlike a hash split it is exactly balanced, which
     * the count-only plan in particular depends on.
     */
    SParaExecDesc leftProducer = {0};
    leftProducer.enabled = true;
    leftProducer.inputType = leftFileSplit ? PARA_EXEC_TIME_RANGE : PARA_EXEC_TABLE;
    leftProducer.inputMethod = PARA_METHOD_RANGE;
    leftProducer.maxParaCount = leftFileSplit ? TMIN(branchParas, leftWindows) : branchParas;
    leftProducer.allowAdjust = false;
    leftProducer.force = false;
    leftProducer.outputMode = leftFileSplit ? OUTPUT_SHARD_KEEP_INPUT : OUTPUT_SHARD_ROUND_ROBIN;
    leftProducer.fetchMode = PARA_FETCH_CONCURRENT;
    leftProducer.serverSelectDimension = false;
    leftProducer.serverSelectOutputMode = false;
    leftProducer.durationDimension = leftFileSplit;
    leftProducer.fileSetDimension = false;
    leftProducer.fileDurationMs = pCxt->daysPerFile > 0 ? (int64_t)pCxt->daysPerFile * 60 * 1000 : 0;
    leftProducer.dynamicShards = false;
    leftProducer.outputDimValid = true;
    leftProducer.outputDim.type = OUTPUT_DIM_COLUMN;
    leftProducer.outputDim.numColumns = 0;
    planBuildExchangeParaContract(&leftProducer, &pExchange->paraContract);
    pLeftKeep->paraPlan.para = leftProducer;
    pLeftKeep->groupAction = GROUP_ACTION_KEEP;

    SLogicSubplan* pProducerSubplan = splCreateParaProducerSubplan(pCxt, pLeftKeep, groupId);
    if (NULL == pProducerSubplan) {
      planClearParaControl(pJoinNode);
      return terrno;
    }
    if (joinOneNode) {
      pProducerSubplan->splitFlag |= SUBPLAN_SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE;
    }
    splMarkParaOwnedFragment(pProducerSubplan, "theta join left producer");
    code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pProducerSubplan);
    if (TSDB_CODE_SUCCESS != code) {
      planClearParaControl(pJoinNode);
      return code;
    }
    if (NULL != pAdded && NULL == taosArrayPush(pAdded, &pExchange)) {
      planClearParaControl(pJoinNode);
      return terrno;
    }

    /*
     * The right input is materialized once, as a retained KEEP fragment: every join clone reads
     * all of its output shards through a broadcast exchange with its own cursor, so the right
     * scan runs once per shard and the clones replay the same blocks. The producer retains its
     * queued blocks until it ends (replayOutput), so a clone that starts late still reads all of
     * them; the exchange is not tied to the clone's left-shard input range. The table list is
     * sliced like the left input's: a super-table scan emits one shard per table slice, and the
     * slices of one vnode scan in parallel instead of serializing that vnode's whole table list.
     */
    SLogicNode*         pRightKeep = (SLogicNode*)nodesListGetNode(pJoinNode->pChildren, 1);
    planThetaDemoteSuperScan(pRightKeep);
    int32_t             rightGroupId = groupId + 1;
    SExchangeLogicNode* pRightExchange = NULL;
    code = splReplaceWithParaProducerExchange(pOwner, pRightKeep, rightGroupId, &pRightExchange);
    if (TSDB_CODE_SUCCESS != code) {
      planClearParaControl(pJoinNode);
      return code;
    }
    pRightExchange->broadcastSources = true;

    SParaExecDesc rightProducer = {0};
    rightProducer.enabled = true;
    rightProducer.inputType = PARA_EXEC_TABLE;
    rightProducer.inputMethod = PARA_METHOD_RANGE;
    rightProducer.maxParaCount = branchParas;
    rightProducer.allowAdjust = false;
    rightProducer.force = false;
    rightProducer.outputMode = OUTPUT_SHARD_KEEP_INPUT;
    rightProducer.replayOutput = true;
    rightProducer.fetchMode = PARA_FETCH_CONCURRENT;
    rightProducer.serverSelectDimension = false;
    rightProducer.serverSelectOutputMode = false;
    rightProducer.durationDimension = false;
    rightProducer.fileSetDimension = false;
    rightProducer.dynamicShards = false;
    rightProducer.outputDimValid = true;
    rightProducer.outputDim.type = OUTPUT_DIM_COLUMN;
    rightProducer.outputDim.numColumns = 0;
    planBuildExchangeParaContract(&rightProducer, &pRightExchange->paraContract);
    pRightKeep->paraPlan.para = rightProducer;
    pRightKeep->groupAction = GROUP_ACTION_KEEP;

    SLogicSubplan* pRightSubplan = splCreateParaProducerSubplan(pCxt, pRightKeep, rightGroupId);
    if (NULL == pRightSubplan) {
      planClearParaControl(pJoinNode);
      return terrno;
    }
    splMarkParaOwnedFragment(pRightSubplan, "theta join right replay producer");
    code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pRightSubplan);
    if (TSDB_CODE_SUCCESS != code) {
      planClearParaControl(pJoinNode);
      return code;
    }
    if (NULL != pAdded && NULL == taosArrayPush(pAdded, &pRightExchange)) {
      planClearParaControl(pJoinNode);
      return terrno;
    }

    /* The join runs inside each clone; its right input comes from the shared materialization.
     * When the join itself is the stage root, its own contract must stay enabled. */
    if (!rowJoinOwnsStage) {
      planClearParaControl(pJoinNode);
    }
    pJoinNode->splitDone = true;
    pOwner->subplanType = SUBPLAN_TYPE_MERGE;
    if (joinOneNode) {
      pOwner->execOnChildNode = true;
    }
    pCxt->groupId = rightGroupId + 1;
    planDebug("QID:0x%" PRIx64 ", %s rewrote theta join by left shards with a shared right replay, "
              "consumerGroupId:%d, leftProducerGroupId:%d, rightProducerGroupId:%d, paras:%d",
              pCxt->queryId, __func__, pOwner->id.groupId, groupId, rightGroupId, branchParas);
    return TSDB_CODE_SUCCESS;
  }

  pChildren->pHead->pNode = NULL;
  pChildren->pHead->pNext->pNode = NULL;
  nodesDestroyList(pChildren);
  pJoinNode->pChildren = NULL;
  pLeft->pParent = NULL;
  pRight->pParent = NULL;

  SParaExecDesc producer = pJoinNode->paraPlan.para;
  producer.inputType = PARA_EXEC_TABLE;
  producer.inputMethod = PARA_METHOD_RANGE;
  producer.fetchMode = PARA_FETCH_CONCURRENT;
  producer.pGroupKeySlots = NULL;

  const SLogicNode* pInputs[2] = {pLeft, pRight};
  bool              hashCoPartition = hashable && !serialJoinInputCut;
  bool              coPartition = hashCoPartition || timePartitionable;
  int32_t           requestedParas = producer.maxParaCount;
  int32_t           commonParas = requestedParas;
  if (commonParas < 2) {
    coPartition = false;
    hashCoPartition = false;
    timePartitionable = false;
  }
  /*
   * A time-partitioned join preferred the time split even when the equality keys are hashable:
   * each input publishes one KEEP shard per time window and the join pairs shard i of both sides.
   */
  bool publishHashShards = hashCoPartition && !timePartitionable;

  /*
   * Co-partitioned: both producers publish the same shard set. A hash join routes by the join
   * equality slots (HASH_GROUP); a time-partitioned join splits both inputs into the same time
   * windows (KEEP). qworker clones the join once per published shard. Its dispatcher sink merges
   * those consumers for the client. Otherwise keep the older shape: independent input producers
   * with KEEP and one single-mouth join.
   */
  if (coPartition && producerStage) {
    /*
     * The partial aggregate above the join is the stage that absorbs the join shards. It consumes
     * one join shard per clone (EXCHANGE input) and publishes group-key shards of its own
     * (selfOutput), which the final aggregate consumes. The join itself is internal to the clone,
     * so its own descriptor is disabled after its input exchanges are built.
     */
    pStageRoot->paraPlan.para.inputType = PARA_EXEC_EXCHANGE;
    pStageRoot->paraPlan.para.inputMethod = PARA_METHOD_HASH;
    pStageRoot->paraPlan.para.maxParaCount = commonParas;
    pStageRoot->paraPlan.para.allowAdjust = false;
    pStageRoot->paraPlan.para.selfOutputValid = true;
    // A global partial aggregate has one group, so its shards only need to be merged; KEEP keeps
    // the join shard identity and avoids a keyed re-shard. A grouped partial aggregate must be
    // re-sharded by group key for the final aggregate consumers.
    bool groupedStage = QUERY_NODE_LOGIC_PLAN_AGG == nodeType((const SNode*)pStageRoot) &&
                        NULL != ((const SAggLogicNode*)pStageRoot)->pGroupKeys &&
                        LIST_LENGTH(((const SAggLogicNode*)pStageRoot)->pGroupKeys) > 0;
    pStageRoot->paraPlan.para.selfOutputMode = groupedStage ? OUTPUT_SHARD_HASH_GROUP : OUTPUT_SHARD_KEEP_INPUT;
    pStageRoot->paraPlan.para.selfOutputShardCount = commonParas;
  }

  producer.outputMode = publishHashShards ? OUTPUT_SHARD_HASH_GROUP : OUTPUT_SHARD_KEEP_INPUT;
  producer.maxParaCount = coPartition ? commonParas : requestedParas;
  producer.allowAdjust = coPartition ? false : producer.allowAdjust;
  if (!serialJoinInputCut) {
    pJoinNode->paraPlan.para.outputMode = coPartition ? OUTPUT_SHARD_KEEP_INPUT : OUTPUT_SHARD_NONE;
    pJoinNode->paraPlan.para.maxParaCount = coPartition ? commonParas : requestedParas;
    pJoinNode->paraPlan.para.allowAdjust = coPartition ? false : pJoinNode->paraPlan.para.allowAdjust;
    // The join republishes its consumers' shards when co-partitioned, otherwise it has one
    // single-mouth output. Keep the structural dimension in step with that decision.
    pJoinNode->paraPlan.para.outputDimValid = true;
    pJoinNode->paraPlan.para.outputDim.type = coPartition ? OUTPUT_DIM_COLUMN : OUTPUT_DIM_NONE;
    pJoinNode->paraPlan.para.outputDim.numColumns = 0;
    if (timePartitionable) {
      /* Windows ascend with the shard id, so concatenating the join clones in shard order keeps
       * the time order the serial join produced. The server must not re-choose this stage's
       * input dimension or output mode: the pairing is fixed by the plan. */
      pJoinNode->paraPlan.para.shardOrderedOutput = true;
      pJoinNode->paraPlan.para.serverSelectDimension = false;
      pJoinNode->paraPlan.para.serverSelectOutputMode = false;
    }
    planSetParentSuggest(&producer, &pJoinNode->paraPlan.para);
  } else {
    /*
     * The join is the single-mouth consumer of its two merged input streams; the input
     * producers own the parallel shards.  Clear the join's own contract so qworker does not
     * clone the owner subplan (and the Sort/Limit above it) per shard.
     */
    planClearParaControl(pJoinNode);
  }

  /*
   * The rule's dimension decides how the inputs split: TABLE/TIME_RANGE (with the DURATION or
   * FILE_SET flag) are producer-splittable, anything else means "no explicit choice", and the
   * automatic path picks per side. Each side may split differently as long as the published
   * shard set stays the co-partitioned HASH_GROUP count above.
   */
  EParaExecInput hintInput = pJoinNode->paraPlan.producerInputType;
  bool           hintDuration = pJoinNode->paraPlan.producerDurationDimension;
  bool           hintFileSet = pJoinNode->paraPlan.producerFileSetDimension;
  bool           perSideAuto = (PARA_EXEC_TABLE != hintInput && PARA_EXEC_TIME_RANGE != hintInput);
  int32_t groupId = pCxt->groupId + 1;
  bool manualTimeJoinHint = PARA_EXEC_TIME_RANGE == hintInput;
  for (int32_t side = 0; side < 2; ++side) {
    SParaExecDesc sideProducer = producer;
    bool           sideDuration = false;
    if (timePartitionable) {
      /*
       * Both sides split the identical scan range into the same time shards. A manual time-range
       * rule keeps the requested time/file window axis; the automatic path lets the node size the
       * duration windows from its own block/file statistics. Neither side may re-choose the
       * dimension (TABLE would pair different tables) or the KEEP publication.
       */
      sideProducer.inputType = PARA_EXEC_TIME_RANGE;
      sideProducer.inputMethod = PARA_METHOD_RANGE;
      sideProducer.durationDimension = manualTimeJoinHint && hintDuration;
      sideProducer.fileSetDimension = manualTimeJoinHint && hintFileSet;
      sideProducer.serverSelectDimension = !manualTimeJoinHint;
      sideProducer.serverSelectOutputMode = false;
      sideProducer.outputMode = OUTPUT_SHARD_KEEP_INPUT;
      sideProducer.maxParaCount = commonParas;
      sideProducer.allowAdjust = false;
      sideProducer.fetchMode = PARA_FETCH_CONCURRENT;
      sideProducer.dynamicShards = false;
      sideProducer.durationTimeSplit = JOIN_STYPE_WIN == ((const SJoinLogicNode*)pJoinNode)->subType;
    } else {
      if (perSideAuto) {
        SPlanAutoProducerChoice sideChoice;
        planAutoProducerDimensions(pCxt, pInputs[side], &sideChoice);
        sideDuration = (sideChoice.allowedDimensions & (1U << PLAN_STAGE_DIM_DURATION)) != 0;
      } else {
        sideDuration = (PARA_EXEC_TIME_RANGE == hintInput) && hintDuration;
      }
      sideProducer.inputType = (perSideAuto ? sideDuration : PARA_EXEC_TIME_RANGE == hintInput)
                                   ? PARA_EXEC_TIME_RANGE
                                   : PARA_EXEC_TABLE;
      sideProducer.inputMethod =
          planSubtreeIsVirtualStableScan(pInputs[side]) ? PARA_METHOD_METADATA : PARA_METHOD_RANGE;
      if (planSubtreeIsVirtualStableScan(pInputs[side])) {
        sideProducer.inputType = PARA_EXEC_TABLE;
        sideProducer.durationDimension = false;
        sideProducer.fileSetDimension = false;
        /* A virtual stable has no plan-time table list to slice. Its side producer is a dynamic
         * fragment: the DQC decides the execution shards at run time and the scan subplans below
         * materialise them one fetch at a time, exactly like the aggregate/sort rewrites. */
        sideProducer.dynamicShards = true;
        sideProducer.allowAdjust = false;
      } else {
        sideProducer.durationDimension = sideDuration;
        sideProducer.fileSetDimension = (PARA_EXEC_TIME_RANGE == hintInput) && hintFileSet;
      }
    }
    SLogicNode* pInput = side == 0 ? pLeft : pRight;
    if (1 == side && JOIN_STYPE_ASOF == ((const SJoinLogicNode*)pJoinNode)->subType) {
      /*
       * A probe row may match the newest build row before its slice start. Only the build
       * (matched, right) scan carries that row; the probe side must stay closed.
       */
      int32_t         buildScanCount = 0;
      SScanLogicNode* pBuildScan = planParaFindSingleScanMutable(pInput, &buildScanCount);
      if (NULL != pBuildScan && 1 == buildScanCount) {
        pBuildScan->temporalCarry = true;
        planDebug("QID:0x%" PRIx64 ", %s ASOF build scan carries the row before each slice, scan:%p join:%p",
                  pCxt->queryId, __func__, pBuildScan, pJoinNode);
      }
    }
    if (1 == side && JOIN_STYPE_WIN == ((const SJoinLogicNode*)pJoinNode)->subType) {
      /*
       * A window match crosses the slice boundary by the window offsets. Give the build scan the
       * probe range (so both producers derive identical time shards) and widen what each build
       * slice reads by the offsets.
       */
      int32_t                  probeScanCount = 0;
      int32_t                  buildScanCount = 0;
      SScanLogicNode*          pProbeScan = planParaFindSingleScanMutable(pLeft, &probeScanCount);
      SScanLogicNode*          pBuildScan = planParaFindSingleScanMutable(pInput, &buildScanCount);
      const SWindowOffsetNode* offsets = (const SWindowOffsetNode*)((const SJoinLogicNode*)pJoinNode)->pWindowOffset;
      if (NULL == offsets || QUERY_NODE_WINDOW_OFFSET != nodeType((const SNode*)offsets) ||
          NULL == offsets->pStartOffset || NULL == offsets->pEndOffset ||
          QUERY_NODE_VALUE != nodeType(offsets->pStartOffset) || QUERY_NODE_VALUE != nodeType(offsets->pEndOffset)) {
        planError("QID:0x%" PRIx64 ", %s WINDOW time partition lost its offsets", pCxt->queryId, __func__);
        return TSDB_CODE_PLAN_INTERNAL_ERROR;
      }
      const SValueNode* pLo = (const SValueNode*)offsets->pStartOffset;
      const SValueNode* pHi = (const SValueNode*)offsets->pEndOffset;
      if (NULL == pProbeScan || NULL == pBuildScan || 1 != probeScanCount || 1 != buildScanCount) {
        planError("QID:0x%" PRIx64 ", %s WINDOW time partition lost its scans", pCxt->queryId, __func__);
        return TSDB_CODE_PLAN_INTERNAL_ERROR;
      }
      pBuildScan->scanRange = pProbeScan->scanRange;
      pBuildScan->temporalWinExpand = true;
      pBuildScan->temporalWinBeginOffset = pLo->datum.i;
      pBuildScan->temporalWinEndOffset = pHi->datum.i;
      planDebug("QID:0x%" PRIx64 ", %s WINDOW build scan widens each slice by [%" PRId64 ", %" PRId64 "], scan:%p",
                pCxt->queryId, __func__, pLo->datum.i, pHi->datum.i, pBuildScan);
    }
    int32_t     sideGroupId = groupId + side;
    SExchangeLogicNode* pExchange = NULL;
    int32_t code = splCreateParaProducerExchange(pJoinNode, pInput, sideGroupId, &pExchange);
    if (TSDB_CODE_SUCCESS != code) {
      planError("QID:0x%" PRIx64 ", %s failed to build the join input exchange, side:%d, code:%s", pCxt->queryId,
                __func__, side, tstrerror(code));
      return code;
    }
    planBuildExchangeParaContract(&sideProducer, &pExchange->paraContract);
    if (localBlockAllowed) {
      /* The producer and the join run on the same node here, so the scan blocks can cross as
       * pointers instead of being encoded and fetched. */
      pExchange->localBlockExchange = true;
    }

    SLogicSubplan* pProducerSubplan = splCreateParaProducerSubplan(pCxt, pInput, sideGroupId);
    if (NULL == pProducerSubplan) {
      planError("QID:0x%" PRIx64 ", %s failed to build the join input subplan, side:%d, code:%s", pCxt->queryId,
                __func__, side, tstrerror(terrno));
      return terrno;
    }
    planSetProducerOutputDim(&sideProducer);
    pInput->paraPlan.para = sideProducer;
    pInput->groupAction = GROUP_ACTION_KEEP;
    /*
     * A single-mouth join's input producers are separate subplans, so each native side
     * needs the owner's vgroup list (the scheduler derives the data-source epSet from it).
     * The virtual-stable side is a dynamic fragment on the coordinator and must not inherit it.
     */
    if (serialJoinInputCut && !planSubtreeIsVirtualStableScan(pInput) &&
        pProducerSubplan->pVgroupList == NULL && pOwner->pVgroupList != NULL) {
      pProducerSubplan->pVgroupList = planDupVgroups(pOwner->pVgroupList);
    }
    splMarkParaOwnedFragment(pProducerSubplan, "parallel join input producer");
    if (localBlockAllowed) {
      pProducerSubplan->splitFlag |= SUBPLAN_SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE;
    }

    code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pProducerSubplan);
    if (TSDB_CODE_SUCCESS != code) {
      planError("QID:0x%" PRIx64 ", %s failed to attach the join input subplan, side:%d, code:%s", pCxt->queryId,
                __func__, side, tstrerror(code));
      return code;
    }
    if (NULL != pAdded && NULL == taosArrayPush(pAdded, &pExchange)) {
      planError("QID:0x%" PRIx64 ", %s failed to record the join input exchange, side:%d, code:%s", pCxt->queryId,
                __func__, side, tstrerror(terrno));
      return terrno;
    }
  }

  if (coPartition && producerStage) {
    planClearParaControl(pJoinNode);
  }
  pJoinNode->splitDone = true;
  /*
   * The scans now live in the input producer subplans, so the owner is a merge consumer in
   * every join shape.  Leaving it a scan-type subplan would make the scheduler require an
   * execNode epSet it no longer has (TSDB_CODE_SCH_DATA_SRC_EP_MISS).
   */
  pOwner->subplanType = SUBPLAN_TYPE_MERGE;
  if (localBlockAllowed) {
    pOwner->execOnChildNode = true;
  }
  pCxt->groupId = groupId + 2;

  planDebug("QID:0x%" PRIx64 ", %s rewrote join inputs into exchange consumers, consumerGroupId:%d, "
            "leftProducerGroupId:%d, rightProducerGroupId:%d, coPartition:%d, time:%d, keyCount:%d, "
            "producerOutput:%d, consumerOutput:%d, paras:%d",
            pCxt->queryId, __func__, pOwner->id.groupId, groupId, groupId + 1, (int)coPartition,
            (int)timePartitionable, keyCount, (int)producer.outputMode,
            (int)pJoinNode->paraPlan.para.outputMode, commonParas);
  return TSDB_CODE_SUCCESS;
}

/*
 * Some optimized plans already moved the scan's vgroup list onto the containing subplan (the
 * multi-vgroup PARTITION BY window rewrite does). The stage-generated producer inherits every
 * scan of the fragment, so it must inherit that list too; the merge consumer keeps none.
 */
static void planParaAdoptOwnerVgroups(SLogicSubplan* pOwner, SLogicSubplan* pProducer) {
  if (NULL == pOwner || NULL == pProducer || NULL != pProducer->pVgroupList) {
    return;
  }
  if (NULL != pOwner->pVgroupList) {
    TSWAP(pProducer->pVgroupList, pOwner->pVgroupList);
  }
}

static bool planParaNodeIsWindowConsumer(const SLogicNode* pNode) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_WINDOW != nodeType((const SNode*)pNode) ||
      !pNode->paraPlan.para.enabled || pNode->splitDone) {
    return false;
  }
  return PARA_EXEC_EXCHANGE == pNode->paraPlan.para.inputType &&
         PARA_METHOD_HASH == pNode->paraPlan.para.inputMethod &&
         (OUTPUT_SHARD_NONE == pNode->paraPlan.para.outputMode ||
          OUTPUT_SHARD_KEEP_INPUT == pNode->paraPlan.para.outputMode);
}

static SLogicNode* planFindParaWindowConsumerInNode(SLogicNode* pNode) {
  if (planParaNodeIsWindowConsumer(pNode)) {
    return pNode;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    SLogicNode* pFound = planFindParaWindowConsumerInNode((SLogicNode*)pChild);
    if (NULL != pFound) {
      return pFound;
    }
  }
  return NULL;
}

static bool planFindParaWindowConsumer(SLogicSubplan* pSubplan, SPlanParaRewriteTarget* pTarget) {
  if (NULL == pSubplan) {
    return false;
  }
  SLogicNode* pWindow = planFindParaWindowConsumerInNode(pSubplan->pNode);
  if (NULL != pWindow) {
    pTarget->pSubplan = pSubplan;
    pTarget->pAgg = pWindow;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    if (planFindParaWindowConsumer((SLogicSubplan*)pChild, pTarget)) {
      return true;
    }
  }
  return false;
}

/*
 * Two-phase interval window. The producer runs the original window functions over its own input
 * shard and publishes the partial rows (KEEP). The final merge window keeps the original node
 * position, gets the merge variants of the window functions, and consumes every published shard
 * through a sort on the window-start merge keys. It is a single-mouth merge, so it publishes no
 * shards and qworker never clones it per input shard.
 */
/*
 * A physical subplan carries at most one enabled execution-parallelism operator. Two hint rules can
 * still enable two stages inside the same subplan (for example one rule per sibling window). The
 * producer inputs are handed to the split-owned fragment, so an enabled node inside them does not
 * count against this subplan; any other enabled node does.
 */
static int32_t planParaCountStagesOutsideInput(const SLogicNode* pNode, const SLogicNode* pTarget,
                                               const SLogicNode* pInput0, const SLogicNode* pInput1) {
  if (NULL == pNode || pNode == pInput0 || pNode == pInput1) {
    return 0;
  }
  int32_t count = (pNode != pTarget && pNode->paraPlan.para.enabled) ? 1 : 0;
  SNode*  pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    count += planParaCountStagesOutsideInput((const SLogicNode*)pChild, pTarget, pInput0, pInput1);
  }
  return count;
}

static bool planParaSubplanHasOtherStage(const SLogicSubplan* pOwner, const SLogicNode* pTarget,
                                         const SLogicNode* pInput0, const SLogicNode* pInput1) {
  return NULL != pOwner && planParaCountStagesOutsideInput(pOwner->pNode, pTarget, pInput0, pInput1) > 0;
}

static int32_t planRewriteParaWindowGroupedPartition(SPlanContext* pCxt, SPlanParaRewriteTarget* pTarget,
                                                   SArray* pAdded, bool clientFacing) {
  SLogicSubplan*    pOwner = pTarget->pSubplan;
  SLogicNode*       pWinNode = pTarget->pAgg;
  SWindowLogicNode* pWin = (SWindowLogicNode*)pWinNode;
  SLogicNode*       pInput = (SLogicNode*)nodesListGetNode(pWin->node.pChildren, 0);

  /*
   * A partitioned window runs whole per shard, so each shard must contain complete tag groups and
   * keep their rows ordered; the scan therefore has to materialise its tag groups. Time-range
   * shards would cut a group's time axis and duplicate or truncate session/state windows, so
   * DURATION is not used here.
   */
  if (!planParaPrepareGroupOrderedInput(pInput)) {
    planDebug("QID:0x%" PRIx64 ", grouped window stays serial: the input has no materialisable tag groups, "
              "groupId:%d, window:%p",
              pCxt->queryId, pOwner->id.groupId, pWinNode);
    planClearParaControl(pWinNode);
    return TSDB_CODE_SUCCESS;
  }

  SParaExecDesc            producer = pWinNode->paraPlan.para;
  planSetParentSuggest(&producer, &pWinNode->paraPlan.para);
  producer.inputType = PARA_EXEC_GROUP;
  producer.inputMethod = PARA_METHOD_RANGE;
  producer.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  producer.fetchMode = PARA_FETCH_CONCURRENT;
  producer.durationDimension = false;
  producer.fileSetDimension = false;
  producer.pGroupKeySlots = NULL;


  /* A client-facing stage keeps one mouth; a nested unit publishes its table-partition shards. */
  pWinNode->paraPlan.para.outputMode = clientFacing ? OUTPUT_SHARD_NONE : OUTPUT_SHARD_KEEP_INPUT;
  pWinNode->paraPlan.para.outputDimValid = true;
  pWinNode->paraPlan.para.outputDim.type = clientFacing ? OUTPUT_DIM_NONE : OUTPUT_DIM_COLUMN;
  pWinNode->paraPlan.para.outputDim.numColumns = 0;

  SNodeList* pInputList = pWinNode->pChildren;
  if (NULL == pInputList || NULL == pInputList->pHead || NULL == pInputList->pHead->pNode ||
      NULL != pInputList->pHead->pNext) {
    planError("QID:0x%" PRIx64 ", %s invalid window input list, groupId:%d", pCxt->queryId, __func__,
              pOwner->id.groupId);
    planClearParaControl(pWinNode);
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }
  pInputList->pHead->pNode = NULL;
  nodesDestroyList(pInputList);
  pWinNode->pChildren = NULL;

  int32_t             groupId = pCxt->groupId + 1;
  SExchangeLogicNode* pExchange = NULL;
  int32_t             code = splCreateParaProducerExchange(pWinNode, pInput, groupId, &pExchange);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to build the grouped window exchange, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    return code;
  }
  planBuildExchangeParaContract(&producer, &pExchange->paraContract);

  SLogicSubplan* pProducerSubplan = splCreateParaProducerSubplan(pCxt, pInput, groupId);
  if (NULL == pProducerSubplan) {
    planError("QID:0x%" PRIx64 ", %s failed to build the grouped window producer subplan, code:%s", pCxt->queryId,
              __func__, tstrerror(terrno));
    return terrno;
  }
  planParaAdoptOwnerVgroups(pOwner, pProducerSubplan);
  planSetProducerOutputDim(&producer);
  pInput->paraPlan.para = producer;
  pInput->groupAction = GROUP_ACTION_KEEP;
  pWinNode->splitDone = true;
  splMarkParaOwnedFragment(pProducerSubplan, "parallel grouped window producer");

  code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pProducerSubplan);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to attach the grouped window producer subplan, code:%s", pCxt->queryId,
              __func__, tstrerror(code));
    return code;
  }
  pOwner->subplanType = SUBPLAN_TYPE_MERGE;
  pCxt->groupId = groupId + 1;

  if (NULL != pAdded && NULL == taosArrayPush(pAdded, &pExchange)) {
    planError("QID:0x%" PRIx64 ", %s failed to record the grouped window exchange, code:%s", pCxt->queryId, __func__,
              tstrerror(terrno));
    return terrno;
  }

  planDebug("QID:0x%" PRIx64 ", %s rewrote grouped window into group-range producers, "
            "consumerGroupId:%d, producerGroupId:%d, clientFacing:%d",
            pCxt->queryId, __func__, pOwner->id.groupId, groupId, (int)clientFacing);
  return TSDB_CODE_SUCCESS;
}

/*
 * Ordered window stage: producers publish raw rows with KEEP, the consumer sorts every shard by
 * group tags + timestamp (and the state second primary key) and runs one whole window over the
 * ordered stream. Groups that span vgroups therefore stay complete and ordered, which the plain
 * per-shard clone cannot guarantee; the consumer is always single-mouth.
 */
static int32_t planParaAppendTargetIfMissing(SNodeList** ppTargets, const SNode* pExpr) {
  if (NULL == ppTargets || NULL == pExpr) {
    return TSDB_CODE_SUCCESS;
  }
  SNode* pTarget = NULL;
  FOREACH(pTarget, *ppTargets) {
    if (nodesEqualNode(pTarget, (SNode*)pExpr)) {
      return TSDB_CODE_SUCCESS;
    }
  }
  SNode*  pNew = NULL;
  int32_t code = nodesCloneNode((SNode*)pExpr, &pNew);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  return nodesListMakeStrictAppend(ppTargets, pNew);
}

/*
 * The tag-partition optimizer folds the partition into the scan and drops the tag columns from
 * its output when only the block group id carried them. The ordered window stage orders rows by
 * (group keys, ts) and recomputes the group id from those keys, so the producer scan has to emit
 * the tag values again: the pseudo-column list makes the scan read them, and the target list
 * carries them through the exchange into the sort.
 */
static int32_t planParaMaterializeOrderGroupKeys(SLogicNode* pInput, SScanLogicNode* pScan,
                                                 const SNodeList* pGroupTags) {
  if (NULL == pInput || NULL == pScan || NULL == pGroupTags) {
    return TSDB_CODE_SUCCESS;
  }
  SNode* pTag = NULL;
  FOREACH(pTag, pGroupTags) {
    if (QUERY_NODE_COLUMN != nodeType((SNode*)pTag)) {
      continue;
    }
    int32_t code = planParaAppendTargetIfMissing(&pScan->pScanPseudoCols, pTag);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    code = planParaAppendTargetIfMissing(&pScan->node.pTargets, pTag);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    if (pInput != (SLogicNode*)pScan) {
      code = planParaAppendTargetIfMissing(&pInput->pTargets, pTag);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t planRewriteParaWindowOrderedStage(SPlanContext* pCxt, SPlanParaRewriteTarget* pTarget,
                                                 SArray* pAdded) {
  SLogicSubplan*    pOwner = pTarget->pSubplan;
  SLogicNode*       pWinNode = pTarget->pAgg;
  SWindowLogicNode* pWin = (SWindowLogicNode*)pWinNode;
  SLogicNode*       pInput = (SLogicNode*)nodesListGetNode(pWin->node.pChildren, 0);

  int32_t         scanCount = 0;
  SScanLogicNode* pScan = planParaFindSingleScanMutable(pInput, &scanCount);
  const SNodeList* pGroupTags = (NULL != pScan && 1 == scanCount) ? pScan->pGroupTags : NULL;

  SNodeList* pOrderKeys = NULL;
  int32_t    code = splCreateWindowOrderKeys(pWin, pGroupTags, pInput, &pOrderKeys);
  if (TSDB_CODE_SUCCESS != code || NULL == pOrderKeys) {
    planDebug("QID:0x%" PRIx64 ", ordered window stays serial: failed to build order keys, groupId:%d, "
              "window:%p, code:%s",
              pCxt->queryId, pOwner->id.groupId, pWinNode, tstrerror(code));
    nodesDestroyList(pOrderKeys);
    planClearParaControl(pWinNode);
    return TSDB_CODE_SUCCESS;
  }

  if (NULL != pScan && 1 == scanCount) {
    code = planParaMaterializeOrderGroupKeys(pInput, pScan, pGroupTags);
    if (TSDB_CODE_SUCCESS != code) {
      planDebug("QID:0x%" PRIx64 ", ordered window stays serial: cannot expose the group keys, groupId:%d, "
                "window:%p, code:%s",
                pCxt->queryId, pOwner->id.groupId, pWinNode, tstrerror(code));
      nodesDestroyList(pOrderKeys);
      planClearParaControl(pWinNode);
      return TSDB_CODE_SUCCESS;
    }
  }

  SParaExecDesc            producer = pWinNode->paraPlan.para;
  EParaExecInput           producerInput = pWinNode->paraPlan.producerInputType;
  /*
   * A window over a supertable reads a group-ordered table list: a merge scan materialises the
   * immutable per-group table ranges (tag partitions, or one group for a global session window),
   * and a tag-partitioned scan sorts its tables by group. TABLE shards may not cut through such
   * a group, so the producer splits by GROUP: every shard then owns whole groups, and the
   * consumer sort reorders the published shards by (group keys, ts) anyway. A single-group list
   * degenerates to one input and qworker serves it with the single-para path.
   */
  bool groupOrderedInput =
      NULL != pScan && 1 == scanCount &&
      (pScan->groupOrderScan || SCAN_TYPE_TABLE_MERGE == pScan->scanType ||
       (NULL != pScan->pGroupTags && LIST_LENGTH(pScan->pGroupTags) > 0));
  if (PARA_EXEC_TIME_RANGE == producerInput || PARA_EXEC_BLOCK_RANGE == producerInput) {
    /*
     * Explicit time-range (duration/file_set) and block-hash splits stay as requested: neither needs the
     * scan's groups to be whole, because the consumer sort merges every shard's stream.
     */
  } else if (groupOrderedInput) {
    if (NULL != pScan->pGroupTags && LIST_LENGTH(pScan->pGroupTags) > 0) {
      pScan->groupSort = true;
    }
    producerInput = PARA_EXEC_GROUP;
  } else {
    producerInput = PARA_EXEC_TABLE;
  }
  bool dynamicVstable = planSubtreeIsVirtualStableScan(pInput);
  if (dynamicVstable) {
    producer.inputType = PARA_EXEC_TABLE;
    producer.inputMethod = PARA_METHOD_METADATA;
    producer.dynamicShards = true;
    producer.allowAdjust = false;
  } else {
    producer.inputType = producerInput;
    producer.inputMethod = PARA_METHOD_RANGE;
  }
  producer.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  producer.fetchMode = PARA_FETCH_CONCURRENT;
  producer.durationDimension =
      PARA_EXEC_TIME_RANGE == producerInput && pWinNode->paraPlan.producerDurationDimension;
  producer.fileSetDimension =
      PARA_EXEC_TIME_RANGE == producerInput && pWinNode->paraPlan.producerFileSetDimension;
  producer.pGroupKeySlots = NULL;


  SSortLogicNode* pSort = NULL;
  code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SORT, (SNode**)&pSort);
  if (TSDB_CODE_SUCCESS != code || NULL == pSort) {
    planError("QID:0x%" PRIx64 ", %s failed to build the window order sort, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    nodesDestroyList(pOrderKeys);
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_PLAN_INTERNAL_ERROR : code;
  }
  pSort->pSortKeys = pOrderKeys;
  pSort->groupSort = false;
  /*
   * The sort prefix is the scan's tag group keys, so the sort recomputes each row's group id from
   * those keys instead of inheriting it from the input block. Without that, blocks mixing groups
   * after the sort would make the window operator merge unrelated groups.
   */
  if (NULL != pGroupTags && LIST_LENGTH(pGroupTags) > 0) {
    pSort->calcGroupId = true;
    pSort->numOfGroupKeys = (int32_t)LIST_LENGTH(pGroupTags);
    pSort->excludePkCol = false;
  }
  pSort->node.precision = pWin->node.precision;
  pSort->node.dynamicOp = pWin->node.dynamicOp;
  pSort->node.requireDataOrder = pWin->node.requireDataOrder;
  pSort->node.resultDataOrder = DATA_ORDER_LEVEL_GLOBAL;
  pSort->node.inputTsOrder = pWin->node.inputTsOrder;
  pSort->node.outputTsOrder = pWin->node.inputTsOrder;
  pSort->node.groupAction = GROUP_ACTION_KEEP;
  code = nodesCloneList(pInput->pTargets, &pSort->node.pTargets);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to clone the window order sort targets, code:%s", pCxt->queryId,
              __func__, tstrerror(code));
    nodesDestroyNode((SNode*)pSort);
    return code;
  }
  pWin->node.requireDataOrder = DATA_ORDER_LEVEL_GLOBAL;
  pWin->node.resultDataOrder = DATA_ORDER_LEVEL_GLOBAL;

  SNodeList* pInputList = pWinNode->pChildren;
  if (NULL == pInputList || NULL == pInputList->pHead || NULL == pInputList->pHead->pNode ||
      NULL != pInputList->pHead->pNext) {
    planError("QID:0x%" PRIx64 ", %s invalid window input list, groupId:%d", pCxt->queryId, __func__,
              pOwner->id.groupId);
    nodesDestroyNode((SNode*)pSort);
    planClearParaControl(pWinNode);
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }
  pInputList->pHead->pNode = NULL;
  nodesDestroyList(pInputList);
  pWinNode->pChildren = NULL;
  code = nodesListMakeStrictAppend(&pWinNode->pChildren, (SNode*)pSort);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to attach the window order sort, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    return code;
  }
  // The post-split rewrites walk these links (a Sort with no parent would be taken for the
  // subplan root and replaced by its child, detaching the whole window).
  pSort->node.pParent = pWinNode;

  int32_t             groupId = pCxt->groupId + 1;
  SExchangeLogicNode* pExchange = NULL;
  code = splCreateParaProducerExchange((SLogicNode*)pSort, pInput, groupId, &pExchange);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to build the ordered window exchange, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    return code;
  }
  planBuildExchangeParaContract(&producer, &pExchange->paraContract);

  SLogicSubplan* pProducerSubplan = splCreateParaProducerSubplan(pCxt, pInput, groupId);
  if (NULL == pProducerSubplan) {
    planError("QID:0x%" PRIx64 ", %s failed to build the ordered window producer subplan, code:%s", pCxt->queryId,
              __func__, tstrerror(terrno));
    return terrno;
  }
  planParaAdoptOwnerVgroups(pOwner, pProducerSubplan);
  planSetProducerOutputDim(&producer);
  pInput->paraPlan.para = producer;
  if (dynamicVstable) {
    SDynQueryCtrlLogicNode* pDqc = planFindVirtualStableDqc(pInput);
    if (NULL != pDqc) {
      pDqc->node.paraPlan.para = producer;
      pDqc->node.paraPlan.para.pRangeBoundsOwned = false;  // borrowed from the producer node
      pDqc->node.paraPlan.para.enabled = false;
    }
  }
  pInput->groupAction = GROUP_ACTION_KEEP;
  pWinNode->splitDone = true;
  splMarkParaOwnedFragment(pProducerSubplan, "parallel ordered window producer");

  code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pProducerSubplan);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to attach the ordered window producer subplan, code:%s",
              pCxt->queryId, __func__, tstrerror(code));
    return code;
  }
  pOwner->subplanType = SUBPLAN_TYPE_MERGE;
  pCxt->groupId = groupId + 1;

  if (NULL != pAdded && NULL == taosArrayPush(pAdded, &pExchange)) {
    planError("QID:0x%" PRIx64 ", %s failed to record the ordered window exchange, code:%s", pCxt->queryId,
              __func__, tstrerror(terrno));
    return terrno;
  }

  planDebug("QID:0x%" PRIx64 ", %s rewrote window into sorted exchange consumers, consumerGroupId:%d, "
            "producerGroupId:%d, winType:%d",
            pCxt->queryId, __func__, pOwner->id.groupId, groupId, (int)pWin->winType);
  return TSDB_CODE_SUCCESS;
}

/*
 * Find the window-start slot in the partial window's output target list. The partial and merge
 * windows exchange rows by that column, so its index is the producer block slot used by the
 * value-range sharder.
 */
static bool planWindowRangeKeySlot(const SWindowLogicNode* pWin, const SLogicNode* pPartWin, int16_t* pSlot,
                                   int8_t* pType) {
  if (NULL == pWin || NULL == pWin->pTspk || NULL == pPartWin || NULL == pPartWin->pTargets) {
    return false;
  }
  SNode* pKeyExpr = planUnwrapGroupKeyExpr(pWin->pTspk);
  if (NULL == pKeyExpr || QUERY_NODE_COLUMN != nodeType(pKeyExpr)) {
    return false;
  }
  const SColumnNode* pKeyCol = (const SColumnNode*)pKeyExpr;
  const char*        pKeyName = pKeyCol->colName[0] != '\0' ? pKeyCol->colName : pKeyCol->node.aliasName;
  int32_t            idx = 0;
  SNode*             pTarget = NULL;
  FOREACH(pTarget, pPartWin->pTargets) {
    SNode* pExpr = planUnwrapGroupKeyExpr(pTarget);
    if (NULL != pExpr && QUERY_NODE_COLUMN == nodeType(pExpr)) {
      const SColumnNode* pCol = (const SColumnNode*)pExpr;
      const char*        pName = pCol->colName[0] != '\0' ? pCol->colName : pCol->node.aliasName;
      if (NULL != pName && 0 == strcmp(pName, pKeyName) &&
          pCol->node.resType.type == pKeyCol->node.resType.type &&
          (pKeyCol->tableName[0] == '\0' || 0 == strcmp(pCol->tableName, pKeyCol->tableName))) {
        *pSlot = (int16_t)idx;
        *pType = pCol->node.resType.type;
        return true;
      }
    }
    ++idx;
  }
  return false;
}

/*
 * The value domain of the final merge stage: every window start of an unpartitioned, non-sliding
 * interval falls inside the query's bounded time range (expanded by one interval and offset for
 * the first partial window). A bounded range lets the partial producers route their window rows
 * by time range and the merge clones run per range without a global sort/merge.
 */
static bool planIntervalRangeDomain(const SWindowLogicNode* pWin, int64_t* pLo, int64_t* pHi) {
  if (NULL == pWin || WINDOW_TYPE_INTERVAL != pWin->winType || 0 != pWin->partType || pWin->fastInterval ||
      pWin->exInterval || pWin->hasFill) {
    return false;
  }
  if (pWin->interval <= 0) {
    return false;
  }
  if (pWin->sliding != 0 && (pWin->sliding != pWin->interval || pWin->slidingUnit != pWin->intervalUnit)) {
    return false;
  }
  int64_t skey = pWin->timeRange.skey;
  int64_t ekey = pWin->timeRange.ekey;
  if (skey >= ekey || skey == INT64_MIN || ekey == INT64_MAX) {
    return false;
  }
  if (pWin->offset == INT64_MIN) {
    return false;
  }
  int64_t off = pWin->offset >= 0 ? pWin->offset : -pWin->offset;
  if (off > INT64_MAX - pWin->interval) {
    return false;
  }
  int64_t margin = pWin->interval + off;
  if (skey < INT64_MIN + margin) {
    return false;
  }
  int64_t lo = skey - margin;
  if (lo >= ekey || (lo < 0 && ekey > INT64_MAX + lo)) {
    return false;
  }
  *pLo = lo;
  *pHi = ekey;
  return true;
}

static int32_t planRewriteParaWindowTopology(SPlanContext* pCxt, SPlanParaRewriteTarget* pTarget, SArray* pAdded,
                                             bool clientFacing) {
  SLogicSubplan*    pOwner = pTarget->pSubplan;
  SLogicNode*       pWinNode = pTarget->pAgg;
  SWindowLogicNode* pWin = (SWindowLogicNode*)pWinNode;

  if (planParaSubtreeHasLimit(pOwner->pNode)) {
    planDebug("QID:0x%" PRIx64 ", parallel window stays serial: limit in the same subplan, groupId:%d, window:%p",
              pCxt->queryId, pOwner->id.groupId, pWinNode);
    planClearParaControl(pWinNode);
    return TSDB_CODE_SUCCESS;
  }
  if (1 != LIST_LENGTH(pWin->node.pChildren)) {
    planError("QID:0x%" PRIx64 ", %s parallel window must have exactly one input, children:%d", pCxt->queryId,
              __func__, (int)LIST_LENGTH(pWin->node.pChildren));
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }
  if (planParaSubplanHasOtherStage(pOwner, pWinNode, (const SLogicNode*)nodesListGetNode(pWin->node.pChildren, 0),
                                   NULL)) {
    planDebug("QID:0x%" PRIx64 ", parallel window stays serial: another stage owns this subplan, groupId:%d, "
              "window:%p",
              pCxt->queryId, pOwner->id.groupId, pWinNode);
    planClearParaControl(pWinNode);
    return TSDB_CODE_SUCCESS;
  }
  if (!planCanSplitWindow(pWinNode)) {
    planDebug("QID:0x%" PRIx64 ", parallel window stays serial: shape is not distributable, groupId:%d, window:%p",
              pCxt->queryId, pOwner->id.groupId, pWinNode);
    planClearParaControl(pWinNode);
    return TSDB_CODE_SUCCESS;
  }

  const SLogicNode* pInput = (const SLogicNode*)nodesListGetNode(pWin->node.pChildren, 0);
  bool              producerNeedsSplit = planParaProducerNeedsSplit(pWinNode, pInput);
  bool              composeTimeJoin = producerNeedsSplit && planWindowOverComposableTimeJoin(pInput);
  if (producerNeedsSplit && !composeTimeJoin) {
    planDebug("QID:0x%" PRIx64 ", parallel window stays serial: the producer hides a boundary the split owns, "
              "groupId:%d, window:%p",
              pCxt->queryId, pOwner->id.groupId, pWinNode);
    planClearParaControl(pWinNode);
    return TSDB_CODE_SUCCESS;
  }
  if (composeTimeJoin) {
    planDebug("QID:0x%" PRIx64 ", parallel window composes with a time-partitionable join, "
              "groupId:%d, window:%p",
              pCxt->queryId, pOwner->id.groupId, pWinNode);
  }
  if (0 != (pWin->partType & WINDOW_PART_TB)) {
    return planRewriteParaWindowGroupedPartition(pCxt, pTarget, pAdded, clientFacing);
  }
  if (0 != pWin->partType || WINDOW_TYPE_INTERVAL != pWin->winType) {
    // Groups may span vgroups, so the consumer merges every shard into one ordered stream.
    return planRewriteParaWindowOrderedStage(pCxt, pTarget, pAdded);
  }


  SParaExecDesc          producer = pWinNode->paraPlan.para;
  planSetParentSuggest(&producer, &pWinNode->paraPlan.para);
  EParaExecInput         producerInput = pWinNode->paraPlan.producerInputType;
  if (PARA_EXEC_TABLE != producerInput && PARA_EXEC_TIME_RANGE != producerInput &&
      PARA_EXEC_BLOCK_RANGE != producerInput) {
    producerInput = PARA_EXEC_TABLE;  // every other dimension is not a producer split yet
  }
  producer.inputType = producerInput;
  producer.inputMethod = PARA_METHOD_RANGE;
  producer.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  producer.fetchMode = PARA_FETCH_CONCURRENT;
  producer.durationDimension =
      PARA_EXEC_TIME_RANGE == producerInput && pWinNode->paraPlan.producerDurationDimension;
  producer.fileSetDimension =
      PARA_EXEC_TIME_RANGE == producerInput && pWinNode->paraPlan.producerFileSetDimension;
  producer.pGroupKeySlots = NULL;


  SLogicNode* pPartWin = NULL;
  SNodeList*  pMergeKeys = NULL;
  int32_t     code = splCreatePartWindowNode(pCxt, pWin, &pPartWin, &pMergeKeys);
  if (TSDB_CODE_SUCCESS != code || NULL == pPartWin) {
    planError("QID:0x%" PRIx64 ", %s failed to build the partial window, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    nodesDestroyList(pMergeKeys);
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_PLAN_INTERNAL_ERROR : code;
  }
  /*
   * Route the partial window rows by window-start value range. Each range shard carries all
   * partial contributions of its complete windows; the consumer clones per range (sorting and
   * merging only their own slice) and the ordered sink concatenates the ranges, so the final
   * window stays globally sorted without the single-threaded sort + merge stage.
   */
  int16_t rangeKeySlot = -1;
  int8_t  rangeKeyType = 0;
  int64_t rangeLo = 0;
  int64_t rangeHi = 0;
  int32_t rangeShards = 0;
  bool    rangeMerge = false;
  /*
   * The value-range merge publishes range shards from a producer fragment that the node slices
   * itself. When the partial window wraps a time-partitionable join, the join rewrite owns the
   * fragment's input contract instead (the join splits both inputs into time shards and every
   * clone publishes one KEEP shard; the merge sort above merges them globally). Keep the KEEP
   * contract for that composition so the join rewrite recognises this stage, otherwise the join
   * stays inside an unsliceable multi-scan fragment and is not split at all.
   */
  if (!composeTimeJoin && pWinNode->paraPlan.para.enabled && ORDER_ASC == pWin->node.outputTsOrder &&
      planIntervalRangeDomain(pWin, &rangeLo, &rangeHi) &&
      planWindowRangeKeySlot(pWin, pPartWin, &rangeKeySlot, &rangeKeyType)) {
    rangeShards = pWinNode->paraPlan.para.maxParaCount > 0 ? pWinNode->paraPlan.para.maxParaCount
                                                           : planParaTaskCap();
    if (rangeShards > planParaTaskCap()) {
      rangeShards = planParaTaskCap();
    }
    if (rangeShards >= 2) {
      rangeMerge = true;
      producer.outputMode = OUTPUT_SHARD_RANGE;
      producer.rangeKeySlot = rangeKeySlot;
      producer.rangeKeyType = rangeKeyType;
      producer.rangeShardCount = rangeShards;
      producer.rangeBoundsSampled = false;
      producer.rangeDomainValid = true;
      producer.rangeDomainLo = rangeLo;
      producer.rangeDomainHi = rangeHi;
      producer.pRangeBounds = NULL;
      producer.pRangeBoundsOwned = false;
      producer.shardOrderedOutput = false;
      producer.rangeShardsFull = true;
      producer.serverSelectDimension = false;
      producer.serverSelectOutputMode = false;
      planDebug("QID:0x%" PRIx64 ", %s value-range interval merge, keySlot:%d keyType:%d shards:%d "
                "domain:%" PRId64 "-%" PRId64,
                pCxt->queryId, __func__, (int)rangeKeySlot, (int)rangeKeyType, rangeShards, rangeLo, rangeHi);
    }
  }
  ((SWindowLogicNode*)pPartWin)->windowAlgo = INTERVAL_ALGO_HASH;
  pWin->windowAlgo = INTERVAL_ALGO_MERGE;
  pWin->node.requireDataOrder = DATA_ORDER_LEVEL_GLOBAL;
  pWin->node.resultDataOrder = DATA_ORDER_LEVEL_GLOBAL;

  /*
   * The final merge window consumes globally ordered partial rows, so the exchange sits behind a
   * sort on the window-start merge keys; the sort also merges the per-shard sorted streams.
   */
  SSortLogicNode* pMergeSort = NULL;
  code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SORT, (SNode**)&pMergeSort);
  if (TSDB_CODE_SUCCESS != code || NULL == pMergeSort) {
    planError("QID:0x%" PRIx64 ", %s failed to build the window merge sort, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    nodesDestroyNode((SNode*)pPartWin);
    nodesDestroyList(pMergeKeys);
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_PLAN_INTERNAL_ERROR : code;
  }
  pMergeSort->pSortKeys = pMergeKeys;
  pMergeSort->groupSort = false;
  pMergeSort->node.precision = pWin->node.precision;
  pMergeSort->node.dynamicOp = pWin->node.dynamicOp;
  pMergeSort->node.requireDataOrder = pWin->node.requireDataOrder;
  pMergeSort->node.resultDataOrder = DATA_ORDER_LEVEL_GLOBAL;
  pMergeSort->node.inputTsOrder = pWin->node.outputTsOrder;
  pMergeSort->node.outputTsOrder = pWin->node.outputTsOrder;
  pMergeSort->node.groupAction = GROUP_ACTION_KEEP;
  code = nodesCloneList(pPartWin->pTargets, &pMergeSort->node.pTargets);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to clone the window merge sort targets, code:%s", pCxt->queryId,
              __func__, tstrerror(code));
    nodesDestroyNode((SNode*)pMergeSort);
    nodesDestroyNode((SNode*)pPartWin);
    return code;
  }
  code = nodesListMakeStrictAppend(&pWinNode->pChildren, (SNode*)pMergeSort);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to attach the window merge sort, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    nodesDestroyNode((SNode*)pPartWin);
    return code;
  }
  pMergeSort->node.pParent = pWinNode;

  int32_t             groupId = pCxt->groupId + 1;
  SExchangeLogicNode* pExchange = NULL;
  code = splCreateParaProducerExchange((SLogicNode*)pMergeSort, pPartWin, groupId, &pExchange);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to build the window exchange, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    nodesDestroyNode((SNode*)pPartWin);
    return code;
  }
  planBuildExchangeParaContract(&producer, &pExchange->paraContract);
  bool windowLocalBlock = planProducerInputLocalBlock(pInput);

  SLogicSubplan* pProducerSubplan = splCreateParaProducerSubplan(pCxt, pPartWin, groupId);
  if (NULL == pProducerSubplan) {
    planError("QID:0x%" PRIx64 ", %s failed to build the window producer subplan, code:%s", pCxt->queryId, __func__,
              tstrerror(terrno));
    nodesDestroyNode((SNode*)pPartWin);
    return terrno;
  }
  if (windowLocalBlock) {
    pExchange->localBlockExchange = true;
    pOwner->execOnChildNode = true;
    pProducerSubplan->splitFlag |= SUBPLAN_SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE;
  }
  planParaAdoptOwnerVgroups(pOwner, pProducerSubplan);
  planSetProducerOutputDim(&producer);
  pPartWin->paraPlan.para = producer;
  pPartWin->groupAction = GROUP_ACTION_KEEP;
  pWinNode->splitDone = true;
  if (rangeMerge) {
    /*
     * The merge consumer clones once per range shard, sorts and aligns only its own range, and
     * publishes the range as one KEEP shard; the ordered sink concatenates the shards in range
     * order to restore the global window-start ordering.
     */
    SParaExecDesc mergeDesc = pWinNode->paraPlan.para;
    mergeDesc.enabled = true;
    mergeDesc.inputType = PARA_EXEC_EXCHANGE;
    mergeDesc.inputMethod = PARA_METHOD_HASH;
    mergeDesc.maxParaCount = rangeShards;
    mergeDesc.allowAdjust = false;
    mergeDesc.force = false;
    mergeDesc.fetchMode = PARA_FETCH_CONCURRENT;
    mergeDesc.outputMode = OUTPUT_SHARD_KEEP_INPUT;
    mergeDesc.selfOutputValid = true;
    mergeDesc.selfOutputMode = OUTPUT_SHARD_KEEP_INPUT;
    mergeDesc.selfOutputShardCount = rangeShards;
    mergeDesc.shardOrderedOutput = true;
    mergeDesc.outputDimValid = true;
    mergeDesc.outputDim.type = OUTPUT_DIM_NONE;
    mergeDesc.outputDim.numColumns = 0;
    mergeDesc.pGroupKeySlots = NULL;
    mergeDesc.serverSelectDimension = false;
    mergeDesc.serverSelectOutputMode = false;
    pWinNode->paraPlan.para = mergeDesc;
  }
  planDebug("QID:0x%" PRIx64 ", parallel window producer subplan, groupId:%d, producerVgroups:%d, "
            "ownerVgroups:%d",
            pCxt->queryId, groupId,
            NULL == pProducerSubplan->pVgroupList ? -1 : pProducerSubplan->pVgroupList->numOfVgroups,
            NULL == pOwner->pVgroupList ? -1 : pOwner->pVgroupList->numOfVgroups);
  splMarkParaOwnedFragment(pProducerSubplan, "parallel interval window producer");

  code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pProducerSubplan);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to attach the window producer subplan, code:%s", pCxt->queryId,
              __func__, tstrerror(code));
    return code;
  }
  pOwner->subplanType = SUBPLAN_TYPE_MERGE;
  pCxt->groupId = groupId + 1;

  if (NULL != pAdded && NULL == taosArrayPush(pAdded, &pExchange)) {
    planError("QID:0x%" PRIx64 ", %s failed to record the window exchange, code:%s", pCxt->queryId, __func__,
              tstrerror(terrno));
    return terrno;
  }

  planDebug("QID:0x%" PRIx64 ", %s rewrote interval window into partial producers, consumerGroupId:%d, "
            "producerGroupId:%d, outputMode:%d",
            pCxt->queryId, __func__, pOwner->id.groupId, groupId, (int)producer.outputMode);
  return TSDB_CODE_SUCCESS;
}

static bool planParaNodeIsPartitionConsumer(const SLogicNode* pNode) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_PARTITION != nodeType((const SNode*)pNode) ||
      !pNode->paraPlan.para.enabled || pNode->splitDone) {
    return false;
  }
  return PARA_EXEC_EXCHANGE == pNode->paraPlan.para.inputType &&
         PARA_METHOD_HASH == pNode->paraPlan.para.inputMethod &&
         OUTPUT_SHARD_HASH_GROUP == pNode->paraPlan.para.outputMode;
}

static SLogicNode* planFindParaPartitionConsumerInNode(SLogicNode* pNode) {
  if (planParaNodeIsPartitionConsumer(pNode)) {
    return pNode;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    SLogicNode* pFound = planFindParaPartitionConsumerInNode((SLogicNode*)pChild);
    if (NULL != pFound) {
      return pFound;
    }
  }
  return NULL;
}

static bool planFindParaPartitionConsumer(SLogicSubplan* pSubplan, SPlanParaRewriteTarget* pTarget) {
  if (NULL == pSubplan) {
    return false;
  }
  SLogicNode* pPartition = planFindParaPartitionConsumerInNode(pSubplan->pNode);
  if (NULL != pPartition) {
    pTarget->pSubplan = pSubplan;
    pTarget->pAgg = pPartition;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    if (planFindParaPartitionConsumer((SLogicSubplan*)pChild, pTarget)) {
      return true;
    }
  }
  return false;
}

/*
 * Partition stage: the partition operator becomes an exchange consumer over a producer subplan.
 * Each consumer clone assigns value-stable group ids and republishes whole groups with HASH_GROUP;
 * with no group-key slots the sharder routes blocks by their group id, which is exactly the
 * PARTITION_OUTPUT routing rule. The operator is row-wise, so no partial stage is needed.
 */
static int32_t planRewriteParaPartitionTopology(SPlanContext* pCxt, SPlanParaRewriteTarget* pTarget,
                                                SArray* pAdded,
                                                bool clientFacing) {
  SLogicSubplan*           pOwner = pTarget->pSubplan;
  SLogicNode*              pPartNode = pTarget->pAgg;
  const SPartitionLogicNode* pPart = (const SPartitionLogicNode*)pPartNode;

  if (planParaSubtreeHasLimit(pOwner->pNode)) {
    planDebug("QID:0x%" PRIx64 ", parallel partition stays serial: limit in the same subplan, groupId:%d, "
              "partition:%p",
              pCxt->queryId, pOwner->id.groupId, pPartNode);
    planClearParaControl(pPartNode);
    return TSDB_CODE_SUCCESS;
  }
  if (1 != LIST_LENGTH(pPart->node.pChildren)) {
    planError("QID:0x%" PRIx64 ", %s parallel partition must have exactly one input, children:%d", pCxt->queryId,
              __func__, (int)LIST_LENGTH(pPart->node.pChildren));
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }
  if (!planCanSplitPartition(pPartNode)) {
    planDebug("QID:0x%" PRIx64 ", parallel partition stays serial: shape is not distributable, groupId:%d, "
              "partition:%p",
              pCxt->queryId, pOwner->id.groupId, pPartNode);
    planClearParaControl(pPartNode);
    return TSDB_CODE_SUCCESS;
  }

  SLogicNode* pInput = (SLogicNode*)nodesListGetNode(pPart->node.pChildren, 0);
  if (planParaProducerNeedsSplit(pPartNode, pInput) || planParaSubtreeHasEnabledStage(pInput)) {
    planDebug("QID:0x%" PRIx64 ", parallel partition stays serial: the producer fragment already hosts a "
              "stage or a boundary the split owns, groupId:%d, partition:%p",
              pCxt->queryId, pOwner->id.groupId, pPartNode);
    planClearParaControl(pPartNode);
    return TSDB_CODE_SUCCESS;
  }

  SParaExecDesc            producer = pPartNode->paraPlan.para;
  planSetParentSuggest(&producer, &pPartNode->paraPlan.para);
  EParaExecInput           producerInput = pPartNode->paraPlan.producerInputType;
  if (PARA_EXEC_TABLE != producerInput && PARA_EXEC_TIME_RANGE != producerInput &&
      PARA_EXEC_BLOCK_RANGE != producerInput) {
    producerInput = PARA_EXEC_TABLE;  // every other dimension is not a producer split yet
  }
  producer.inputType = producerInput;
  producer.inputMethod = PARA_METHOD_RANGE;
  producer.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  producer.fetchMode = PARA_FETCH_CONCURRENT;
  producer.durationDimension =
      PARA_EXEC_TIME_RANGE == producerInput && pPartNode->paraPlan.producerDurationDimension;
  producer.fileSetDimension =
      PARA_EXEC_TIME_RANGE == producerInput && pPartNode->paraPlan.producerFileSetDimension;
  producer.pGroupKeySlots = NULL;


  /*
   * Partitioning is row-wise and always cloneable, including when the stage is client-facing.
   * Each clone owns a disjoint input shard range and republishes whole groups by their stable
   * group id; the shared sink merges the cloned streams into the client result.
   */
  (void)clientFacing;

  /*
   * Detach the input subtree before the partition node gets its exchange child; the subtree is
   * handed to the producer subplan as a whole.
   */
  SNodeList* pInputList = pPartNode->pChildren;
  if (NULL == pInputList || NULL == pInputList->pHead || NULL == pInputList->pHead->pNode ||
      NULL != pInputList->pHead->pNext) {
    planError("QID:0x%" PRIx64 ", %s invalid partition input list, groupId:%d", pCxt->queryId, __func__,
              pOwner->id.groupId);
    planClearParaControl(pPartNode);
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }
  pInputList->pHead->pNode = NULL;
  nodesDestroyList(pInputList);
  pPartNode->pChildren = NULL;

  int32_t             groupId = pCxt->groupId + 1;
  SExchangeLogicNode* pExchange = NULL;
  int32_t             code = splCreateParaProducerExchange(pPartNode, pInput, groupId, &pExchange);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to build the partition exchange, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    return code;
  }
  planBuildExchangeParaContract(&producer, &pExchange->paraContract);

  SLogicSubplan* pProducerSubplan = splCreateParaProducerSubplan(pCxt, pInput, groupId);
  if (NULL == pProducerSubplan) {
    planError("QID:0x%" PRIx64 ", %s failed to build the partition producer subplan, code:%s", pCxt->queryId,
              __func__, tstrerror(terrno));
    return terrno;
  }
  planParaAdoptOwnerVgroups(pOwner, pProducerSubplan);
  planSetProducerOutputDim(&producer);
  pInput->paraPlan.para = producer;
  pInput->groupAction = GROUP_ACTION_KEEP;
  pPartNode->splitDone = true;
  splMarkParaOwnedFragment(pProducerSubplan, "parallel partition producer");

  code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pProducerSubplan);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to attach the partition producer subplan, code:%s", pCxt->queryId,
              __func__, tstrerror(code));
    return code;
  }
  pOwner->subplanType = SUBPLAN_TYPE_MERGE;
  pCxt->groupId = groupId + 1;

  if (NULL != pAdded && NULL == taosArrayPush(pAdded, &pExchange)) {
    planError("QID:0x%" PRIx64 ", %s failed to record the partition exchange, code:%s", pCxt->queryId, __func__,
              tstrerror(terrno));
    return terrno;
  }

  planDebug("QID:0x%" PRIx64 ", %s rewrote partition into an exchange consumer, consumerGroupId:%d, "
            "producerGroupId:%d, producerInput:%d",
            pCxt->queryId, __func__, pOwner->id.groupId, groupId, (int)producer.inputType);
  return TSDB_CODE_SUCCESS;
}

/* The authoritative limit still lives in the consumer fragment (a projection, sort or limit node
 * above the cut); a producer-side copy is only the optimizer's pushdown. */
static bool planHasLimitAbove(const SLogicNode* pNode) {
  for (const SLogicNode* p = NULL == pNode ? NULL : pNode->pParent; NULL != p; p = p->pParent) {
    if (NULL != p->pLimit || NULL != p->pSlimit) {
      return true;
    }
  }
  return false;
}

static void planDropSubtreeLimits(SLogicNode* pNode) {
  if (NULL == pNode) {
    return;
  }
  if (NULL != pNode->pLimit) {
    nodesDestroyNode(pNode->pLimit);
    pNode->pLimit = NULL;
  }
  if (NULL != pNode->pSlimit) {
    nodesDestroyNode(pNode->pSlimit);
    pNode->pSlimit = NULL;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) { planDropSubtreeLimits((SLogicNode*)pChild); }
}

/*
 * Virtual-stable scan stage: a scan rule over a virtual stable has no plan-time table list to
 * slice, so the contract recorded on the virtual scan moves onto the DQC that owns the runtime
 * child list. The DQC becomes the root of a dynamic producer fragment: it starts as one
 * execution shard, decides the real shard set at run time, and each shard keeps the children
 * hashing to it. Everything above the DQC stays in the consumer fragment and reads the published
 * per-shard streams through an exchange, exactly like the aggregate and sort producers.
 */
static bool planParaNodeIsVstableScanProducer(const SLogicNode* pNode) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN != nodeType((const SNode*)pNode) ||
      !pNode->paraPlan.para.enabled || pNode->splitDone) {
    return false;
  }
  return planScanControlUsesVstableProducer(pNode, PARA_RULE_OPERATOR_SCAN);
}

static SLogicNode* planFindParaScanProducerInNode(SLogicNode* pNode) {
  if (planParaNodeIsVstableScanProducer(pNode)) {
    return pNode;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    SLogicNode* pFound = planFindParaScanProducerInNode((SLogicNode*)pChild);
    if (NULL != pFound) {
      return pFound;
    }
  }
  return NULL;
}

/*
 * The parallel stage already built this fragment's topology, so its root carries the descriptor
 * the physical plan collects. A scan rule recorded inside it cannot take effect any more, and
 * leaving it enabled would make the subplan look like it has two parallel cut points.
 */
static void planDropNestedVstableScanControl(SLogicNode* pNode) {
  if (NULL == pNode) {
    return;
  }
  if (QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == nodeType((const SNode*)pNode) && pNode->paraPlan.para.enabled) {
    planDebug("%s drop the scan contract: its fragment is already a parallel producer, node:%p", __func__, pNode);
    planClearParaControl(pNode);
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) { planDropNestedVstableScanControl((SLogicNode*)pChild); }
}

static bool planFindParaScanProducer(SLogicSubplan* pSubplan, SPlanParaRewriteTarget* pTarget) {
  if (NULL == pSubplan) {
    return false;
  }
  if (splSubplanIsParaOwned(pSubplan)) {
    planDropNestedVstableScanControl(pSubplan->pNode);
    return false;
  }
  SLogicNode* pScan = planFindParaScanProducerInNode(pSubplan->pNode);
  if (NULL != pScan) {
    pTarget->pSubplan = pSubplan;
    pTarget->pAgg = pScan;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    if (planFindParaScanProducer((SLogicSubplan*)pChild, pTarget)) {
      return true;
    }
  }
  return false;
}

static int32_t planRewriteParaScanTopology(SPlanContext* pCxt, SPlanParaRewriteTarget* pTarget, SArray* pAdded) {
  SLogicSubplan* pOwner = pTarget->pSubplan;
  SLogicNode*    pScanNode = pTarget->pAgg;
  SLogicNode*    pDqcNode = pScanNode->pParent;

  if (NULL == pDqcNode || NULL == pDqcNode->pParent) {
    planDebug("QID:0x%" PRIx64 ", parallel virtual-stable scan stays serial: no consumer above the DQC, "
              "groupId:%d",
              pCxt->queryId, pOwner->id.groupId);
    planClearParaControl(pScanNode);
    return TSDB_CODE_SUCCESS;
  }
  /*
   * A limit inside the producer subtree is the optimizer's pushdown of the query limit; applying
   * it once per execution shard would drop rows the consumer's sort still needs. The producer
   * must not prune: drop the pushed copy and let the authoritative limit above the exchange run
   * once, after the merge.
   */
  if (planParaSubtreeHasLimit(pDqcNode)) {
    if (!planHasLimitAbove(pDqcNode)) {
      planDebug("QID:0x%" PRIx64 ", parallel virtual-stable scan stays serial: limit has no consumer-side "
                "copy to keep, groupId:%d",
                pCxt->queryId, pOwner->id.groupId);
      planClearParaControl(pScanNode);
      return TSDB_CODE_SUCCESS;
    }
    planDropSubtreeLimits(pDqcNode);
    planDebug("QID:0x%" PRIx64 ", drop the producer-side limit copies, groupId:%d", pCxt->queryId,
              pOwner->id.groupId);
  }

  SParaExecDesc producer = pScanNode->paraPlan.para;
  planClearParaControl(pScanNode);
  /*
   * The DQC derives every shard's child subset from this descriptor, so the dimension and the
   * method are the virtual-stable TABLE split by metadata; the shard set itself is a runtime
   * decision and is never adjusted by the client.
   */
  producer.dynamicShards = true;
  producer.allowAdjust = false;
  producer.inputType = PARA_EXEC_TABLE;
  producer.inputMethod = PARA_METHOD_METADATA;
  producer.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  producer.fetchMode = PARA_FETCH_CONCURRENT;
  producer.durationDimension = false;
  producer.fileSetDimension = false;
  producer.fileDurationMs = 0;
  producer.pGroupKeySlots = NULL;
  producer.selfOutputValid = false;
  producer.selfOutputMode = OUTPUT_SHARD_NONE;
  producer.selfOutputShardCount = 0;

  int32_t             groupId = pCxt->groupId + 1;
  SExchangeLogicNode* pExchange = NULL;
  int32_t             code = splReplaceWithParaProducerExchange(pOwner, pDqcNode, groupId, &pExchange);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to install the scan producer exchange, code:%s", pCxt->queryId,
              __func__, tstrerror(code));
    return code;
  }
  planBuildExchangeParaContract(&producer, &pExchange->paraContract);

  SLogicSubplan* pProducerSubplan = splCreateParaProducerSubplan(pCxt, pDqcNode, groupId);
  if (NULL == pProducerSubplan) {
    planError("QID:0x%" PRIx64 ", %s failed to build the scan producer subplan, code:%s", pCxt->queryId,
              __func__, tstrerror(terrno));
    return terrno;
  }
  /*
   * A virtual-stable producer is a compute fragment: the DQC drives the child scans and must
   * stay on the coordinator, so the owner's vgroups are not adopted here.
   */
  planSetProducerOutputDim(&producer);
  pDqcNode->paraPlan.para = producer;
  splMarkParaOwnedFragment(pProducerSubplan, "parallel virtual-stable scan producer");

  code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pProducerSubplan);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to attach the scan producer subplan, code:%s", pCxt->queryId,
              __func__, tstrerror(code));
    return code;
  }
  pOwner->subplanType = SUBPLAN_TYPE_MERGE;
  pCxt->groupId = groupId + 1;

  if (NULL != pAdded && NULL == taosArrayPush(pAdded, &pExchange)) {
    planError("QID:0x%" PRIx64 ", %s failed to record the scan exchange, code:%s", pCxt->queryId, __func__,
              tstrerror(terrno));
    return terrno;
  }

  planDebug("QID:0x%" PRIx64 ", %s rewrote the virtual-stable scan into a dynamic producer, consumerGroupId:%d, "
            "producerGroupId:%d, shards:%d",
            pCxt->queryId, __func__, pOwner->id.groupId, groupId, producer.maxParaCount);
  return TSDB_CODE_SUCCESS;
}

/*
 * Scan stage below a non-row-wise consumer: the scan itself becomes the producer fragment and
 * every operator above it -- sort, limit, distinct, a union branch, interval, ... -- stays in the
 * consumer fragment and reads one merged stream through the exchange. The producer publishes the
 * scan's own output shards, so the blocking operator above sees exactly the rows the serial scan
 * would have produced, in one stream.
 */
typedef struct SPlanShardSafetyCtx {
  bool unsafe;
} SPlanShardSafetyCtx;

/* Group keys and selected tags carry a value that is constant inside the group; their keep-order
 * flag describes how the value is read, not an ordering dependency of the result.  Merging scan
 * shards does not change them. */
static bool planShardSafetyGroupCarrier(const SFunctionNode* pFunc) {
  return fmIsGroupKeyFunc(pFunc->funcId) || fmisSelectGroupConstValueFunc(pFunc->funcId);
}

static EDealRes planShardSafetyExprWalker(SNode* pNode, void* pContext) {
  if (QUERY_NODE_FUNCTION == nodeType(pNode)) {
    const SFunctionNode* pFunc = (const SFunctionNode*)pNode;
    if (!planShardSafetyGroupCarrier(pFunc) && !fmIsPseudoColumnFunc(pFunc->funcId) &&
        (fmIsTimelineFunc(pFunc->funcId) || fmIsCumulativeFunc(pFunc->funcId) ||
         fmIsIndefiniteRowsFunc(pFunc->funcId) || fmIsMultiRowsFunc(pFunc->funcId) ||
         fmIsRepeatScanFunc(pFunc->funcId) || fmIsKeepOrderFunc((SFunctionNode*)pFunc))) {
      ((SPlanShardSafetyCtx*)pContext)->unsafe = true;
      return DEAL_RES_IGNORE_CHILD;
    }
  }
  return DEAL_RES_CONTINUE;
}

/*
 * A scan shard boundary merges the scan's shards concurrently, so every operator between the
 * scan and the first order-restoring Sort must tolerate a merged stream. Timeline, cumulative,
 * indefinite-row and multi-row functions need one continuous ordered stream; merge/ASOF joins
 * and window consumers need order the exchange does not provide. Any of them vetoes the cut.
 */
static bool planScanConsumerIsShardSafe(const SLogicNode* pScan) {
  /*
   * The sort-primary-key optimization replaces the Sort above a scan with the scan's own
   * ordering. Cutting that scan merges its shards in completion order, which silently loses the
   * query's ORDER BY (and, for an InitPlan, hands an external window a shard-major stream). No
   * operator above restores the order, so the scan must stay one ordered stream.
   */
  if (NULL != pScan && QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pScan) &&
      ((const SScanLogicNode*)pScan)->sortPrimaryKey) {
    planDebug("%s veto: the scan provides the query order, node:%p", __func__, pScan);
    return false;
  }
  bool virtualStableScan = NULL != pScan &&
                           QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN == nodeType((const SNode*)pScan) &&
                           planVirtualScanIsStable((const SVirtualScanLogicNode*)pScan);
  bool sawPartition = false;
  bool sawNonTbPartition = false;
  for (const SLogicNode* p = NULL == pScan ? NULL : pScan->pParent; NULL != p; p = p->pParent) {
    ENodeType type = nodeType((const SNode*)p);
    if (QUERY_NODE_LOGIC_PLAN_WINDOW == type &&
        NULL != ((const SWindowLogicNode*)p)->pTsmaSubplans &&
        LIST_LENGTH(((const SWindowLogicNode*)p)->pTsmaSubplans) > 0) {
      planDebug("%s veto: TSMA window owns its scan subplans, node:%p", __func__, p);
      return false;
    }
    if (QUERY_NODE_LOGIC_PLAN_AGG == type &&
        NULL != ((const SAggLogicNode*)p)->pTsmaSubplans &&
        LIST_LENGTH(((const SAggLogicNode*)p)->pTsmaSubplans) > 0) {
      planDebug("%s veto: TSMA aggregate owns its scan subplans, node:%p", __func__, p);
      return false;
    }
    if (QUERY_NODE_LOGIC_PLAN_SORT == type) {
      for (const SLogicNode* pAnc = p->pParent; NULL != pAnc; pAnc = pAnc->pParent) {
        if (QUERY_NODE_LOGIC_PLAN_AGG != nodeType((const SNode*)pAnc)) {
          continue;
        }
        const SAggLogicNode* pAgg = (const SAggLogicNode*)pAnc;
        bool groupedByTable = NULL != pScan && QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pScan) &&
                              TSDB_SUPER_TABLE == ((const SScanLogicNode*)pScan)->tableType &&
                              NULL != pAgg->pGroupKeys && keysHasTbname(pAgg->pGroupKeys);
        SNode* pFunc = NULL;
        FOREACH(pFunc, pAgg->pAggFuncs) {
          if (QUERY_NODE_FUNCTION != nodeType(pFunc)) {
            continue;
          }
          const SFunctionNode* pF = (const SFunctionNode*)pFunc;
          if (!groupedByTable && !planShardSafetyGroupCarrier(pF) && !fmIsPseudoColumnFunc(pF->funcId) &&
              (fmIsIndefiniteRowsFunc(pF->funcId) || fmIsCumulativeFunc(pF->funcId) ||
               fmIsTimelineFunc(pF->funcId) || fmIsMultiRowsFunc(pF->funcId) ||
               fmIsRepeatScanFunc(pF->funcId) || fmIsKeepOrderFunc((SFunctionNode*)pF))) {
            planDebug("%s veto: aggregate function %d above sort node:%p", __func__, (int)pF->funcId, p);
            return false;
          }
        }
        if (!groupedByTable) {
          SPlanShardSafetyCtx orderCtx = {.unsafe = false};
          nodesWalkExprs(pAgg->pAggFuncs, planShardSafetyExprWalker, &orderCtx);
          if (orderCtx.unsafe) {
            planDebug("%s veto: unsafe aggregate expression above sort node:%p", __func__, p);
            return false;
          }
        }
      }
      return true;
    }
    if (QUERY_NODE_LOGIC_PLAN_PARTITION == type) {
      sawPartition = true;
      if (!keysHasTbname(((const SPartitionLogicNode*)p)->pPartitionKeys)) {
        sawNonTbPartition = true;
      }
    }
    if (QUERY_NODE_LOGIC_PLAN_WINDOW == type) {
      const SWindowLogicNode* pWinNode = (const SWindowLogicNode*)p;
      if (WINDOW_TYPE_EXTERNAL == pWinNode->winType) {
        bool hasSortAbove = false;
        for (const SLogicNode* pAnc = p->pParent; NULL != pAnc; pAnc = pAnc->pParent) {
          if (QUERY_NODE_LOGIC_PLAN_SORT == nodeType((const SNode*)pAnc)) {
            hasSortAbove = true;
            break;
          }
        }
        if (hasSortAbove) {
          planDebug("%s veto: ordered external window owns its window-run contract, node:%p", __func__, p);
          return false;
        }
      }
      if (NULL != pWinNode->pFuncs) {
        SNode* pFuncNode = NULL;
        FOREACH(pFuncNode, pWinNode->pFuncs) {
          if (QUERY_NODE_FUNCTION != nodeType(pFuncNode)) {
            continue;
          }
          const SFunctionNode* pFunc = (const SFunctionNode*)pFuncNode;
          if (!planShardSafetyGroupCarrier(pFunc) && !fmIsPseudoColumnFunc(pFunc->funcId) &&
              (fmIsTimelineFunc(pFunc->funcId) || fmIsCumulativeFunc(pFunc->funcId) ||
               fmIsIndefiniteRowsFunc(pFunc->funcId) || fmIsMultiRowsFunc(pFunc->funcId) ||
               fmIsRepeatScanFunc(pFunc->funcId) || fmIsKeepOrderFunc((SFunctionNode*)pFunc))) {
            planDebug("%s veto: window function %d node:%p", __func__, (int)pFunc->funcId, p);
            return false;
          }
        }
        SPlanShardSafetyCtx winCtx = {.unsafe = false};
        nodesWalkExprs(pWinNode->pFuncs, planShardSafetyExprWalker, &winCtx);
        if (winCtx.unsafe) {
          planDebug("%s veto: unsafe window expression in node type:%d node:%p", __func__, (int)type, p);
          return false;
        }
      }
      bool computedKey = 0 != ((const SWindowLogicNode*)p)->partType &&
                         planWindowPartitionHasComputedExpr((const SWindowLogicNode*)p);
      if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pScan) &&
          planScanGroupTagsHaveComputedExpr((const SScanLogicNode*)pScan)) {
        computedKey = true;
      }
      if (computedKey) {
        planDebug("%s veto: partitioned window with computed key expression stays serial, node:%p", __func__, p);
        return false;
      }
      /*
       * A federated scan renders its remote SQL during preprocess; cutting it below a window
       * produces a shard contract the external window path cannot execute ("Invalid message").
       * External scans keep their serial window plan.
       */
      if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pScan) &&
          SCAN_TYPE_EXTERNAL == ((const SScanLogicNode*)pScan)->scanType) {
        planDebug("%s veto: external scan cut below a window, node:%p", __func__, p);
        return false;
      }
      /*
       * A window whose own input contract needs no more than per-block order (an interval window
       * without timeline functions; the interval adjustment raises only NONE to IN_BLOCK)
       * computes its windows by hashing rows, so the merged shard stream is a valid input: each
       * producer block stays internally ordered.  The window is itself the single-mouth operator
       * above the exchange, so everything above it reads one stream again and the walk ends here.
       */
      if (p->requireDataOrder > DATA_ORDER_LEVEL_IN_BLOCK) {
        planDebug("%s veto: window needs input order %d, node:%p", __func__, (int)p->requireDataOrder, p);
        return false;
      }
      if (sawPartition && !(virtualStableScan && !sawNonTbPartition)) {
        bool hasSortAbove = false;
        for (const SLogicNode* pAnc = p->pParent; NULL != pAnc; pAnc = pAnc->pParent) {
          if (QUERY_NODE_LOGIC_PLAN_SORT == nodeType((const SNode*)pAnc)) {
            hasSortAbove = true;
            break;
          }
        }
        if (!hasSortAbove) {
          planDebug("%s veto: scan cut below partition/window without an ordering consumer, node:%p", __func__,
                    pScan);
          return false;
        }
      }
      return true;
    }
    if (QUERY_NODE_LOGIC_PLAN_WINDOW_FUNC == type ||
        QUERY_NODE_LOGIC_PLAN_INTERP_FUNC == type || QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC == type ||
        QUERY_NODE_LOGIC_PLAN_ANALYSIS_FUNC == type || QUERY_NODE_LOGIC_PLAN_FORECAST_FUNC == type ||
        QUERY_NODE_LOGIC_PLAN_FILL == type) {
      planDebug("%s veto: order-restoring consumer type:%d node:%p", __func__, (int)type, p);
      return false;
    }
    if (QUERY_NODE_LOGIC_PLAN_JOIN == type) {
      /* A join has its own rewrite; a scan cut inside an un-parallelised join
       * input has no exchange endpoint contract and is rejected by the scheduler. */
      planDebug("%s veto: join node:%p", __func__, p);
      return false;
    }
    SPlanShardSafetyCtx ctx = {.unsafe = false};
    if (QUERY_NODE_LOGIC_PLAN_PROJECT == type) {
      nodesWalkExprs(((const SProjectLogicNode*)p)->pProjections, planShardSafetyExprWalker, &ctx);
    } else if (QUERY_NODE_LOGIC_PLAN_AGG == type) {
      const SAggLogicNode* pAgg = (const SAggLogicNode*)p;
      bool groupedByTable = NULL != pScan && QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((const SNode*)pScan) &&
                            TSDB_SUPER_TABLE == ((const SScanLogicNode*)pScan)->tableType &&
                            NULL != pAgg->pGroupKeys && keysHasTbname(pAgg->pGroupKeys);
      SNode* pFunc = NULL;
      FOREACH(pFunc, pAgg->pAggFuncs) {
        if (QUERY_NODE_FUNCTION == nodeType(pFunc)) {
          const SFunctionNode* pF = (const SFunctionNode*)pFunc;
          /*
           * A DISTINCT aggregate is not a veto here: the aggregate itself stays whole in the
           * consumer and sees every row, so only the two-phase aggregate cut (planCanSplitAgg)
           * must refuse it.
           */
          if (!groupedByTable && !planShardSafetyGroupCarrier(pF) && !fmIsPseudoColumnFunc(pF->funcId) &&
              (fmIsIndefiniteRowsFunc(pF->funcId) || fmIsCumulativeFunc(pF->funcId) ||
               fmIsTimelineFunc(pF->funcId) || fmIsMultiRowsFunc(pF->funcId) ||
               fmIsRepeatScanFunc(pF->funcId) || fmIsKeepOrderFunc((SFunctionNode*)pF))) {
            planDebug("%s veto: aggregate function %d node:%p", __func__, (int)pF->funcId, p);
            return false;
          }
        }
      }
      if (!groupedByTable) {
        nodesWalkExprs(pAgg->pAggFuncs, planShardSafetyExprWalker, &ctx);
      }
    }
    if (ctx.unsafe) {
      planDebug("%s veto: unsafe expression in node type:%d node:%p", __func__, (int)type, p);
      return false;
    }
  }
  return true;
}

static bool planParaScanSupportsExchangeCut(const SLogicNode* pNode) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_SCAN != nodeType((const SNode*)pNode)) {
    return false;
  }
  if (((const SScanLogicNode*)pNode)->virtualStableScan) {
    return false;  /* owned by a virtual-stable DQC */
  }
  /*
   * A table-merge plan already owns the order across its channels: each channel is a scan
   * subplan whose task can slice itself and publish shards to the merge exchange, so an extra
   * scan cut below the merge would nest two merge protocols. Keep the descriptor on the scan
   * and let the merge's own subplan split do the work.
   */
  for (const SLogicNode* p = pNode->pParent; NULL != p; p = p->pParent) {
    if (QUERY_NODE_LOGIC_PLAN_MERGE == nodeType((const SNode*)p)) {
      return false;
    }
  }
  return !planParaOutputStaysTableLocal(pNode) && planScanConsumerIsShardSafe(pNode);
}

static bool planParaNodeIsNativeScanProducer(const SLogicNode* pNode) {
  if (NULL == pNode || !pNode->paraPlan.para.enabled || pNode->splitDone) {
    return false;
  }
  return planParaScanSupportsExchangeCut(pNode);
}

static SLogicNode* planFindParaNativeScanProducerInNode(SLogicNode* pNode) {
  if (planParaNodeIsNativeScanProducer(pNode)) {
    return pNode;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    SLogicNode* pFound = planFindParaNativeScanProducerInNode((SLogicNode*)pChild);
    if (NULL != pFound) {
      return pFound;
    }
  }
  return NULL;
}

static bool planFindParaNativeScanProducer(SLogicSubplan* pSubplan, SPlanParaRewriteTarget* pTarget) {
  if (NULL == pSubplan || splSubplanIsParaOwned(pSubplan)) {
    return false;
  }
  SLogicNode* pScan = planFindParaNativeScanProducerInNode(pSubplan->pNode);
  if (NULL != pScan) {
    pTarget->pSubplan = pSubplan;
    pTarget->pAgg = pScan;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    if (planFindParaNativeScanProducer((SLogicSubplan*)pChild, pTarget)) {
      return true;
    }
  }
  return false;
}

static int32_t planRewriteParaNativeScanTopology(SPlanContext* pCxt, SPlanParaRewriteTarget* pTarget, SArray* pAdded) {
  SLogicSubplan* pOwner = pTarget->pSubplan;
  SLogicNode*    pScanNode = pTarget->pAgg;

  if (NULL == pScanNode->pParent) {
    planDebug("QID:0x%" PRIx64 ", parallel scan stays serial: the scan is the subplan root, groupId:%d",
              pCxt->queryId, pOwner->id.groupId);
    planClearParaControl(pScanNode);
    return TSDB_CODE_SUCCESS;
  }
  /*
   * A scan that was promoted to the query's sequencing operator owes its consumers one globally
   * ordered stream: the Sort above it was removed and its key pushed into the scan. The exchange
   * publishes its shards as they complete, so splitting this scan would silently drop that order
   * (ORDER BY ts would come back as a shard-major concatenation).
   */
  if (((const SScanLogicNode*)pScanNode)->sortPrimaryKey) {
    planDebug("QID:0x%" PRIx64 ", parallel scan stays serial: the scan provides the query order, "
              "groupId:%d",
              pCxt->queryId, pOwner->id.groupId);
    planClearParaControl(pScanNode);
    return TSDB_CODE_SUCCESS;
  }
  /*
   * An external-window subquery is fetched into the window operator as one ordered stream and
   * validated for non-decreasing window starts. Its consumer lives in another subplan, so the
   * ancestor walk inside this one never sees the ordering requirement; a shard cut here would
   * hand the window a shard-major stream and it would reject the query.
   */
  if (planIsExternalWindowSubquery(pCxt, pCxt->subqueryIndex)) {
    planDebug("QID:0x%" PRIx64 ", parallel scan stays serial: the scan feeds an external-window "
              "subquery, groupId:%d",
              pCxt->queryId, pOwner->id.groupId);
    planClearParaControl(pScanNode);
    return TSDB_CODE_SUCCESS;
  }
  /*
   * A scan limit is the optimizer's pushdown of the query limit; each producer shard must not
   * apply it. Drop it and let the authoritative copy above the exchange run once.
   */
  if (NULL != pScanNode->pLimit || NULL != pScanNode->pSlimit) {
    if (!planHasLimitAbove(pScanNode)) {
      planDebug("QID:0x%" PRIx64 ", parallel scan stays serial: scan limit has no consumer-side copy, "
                "groupId:%d",
                pCxt->queryId, pOwner->id.groupId);
      planClearParaControl(pScanNode);
      return TSDB_CODE_SUCCESS;
    }
    nodesDestroyNode(pScanNode->pLimit);
    pScanNode->pLimit = NULL;
    nodesDestroyNode(pScanNode->pSlimit);
    pScanNode->pSlimit = NULL;
  }

  SParaExecDesc producer = pScanNode->paraPlan.para;
  producer.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  producer.fetchMode = PARA_FETCH_CONCURRENT;
  producer.allowAdjust = false;
  producer.dynamicShards = false;
  producer.pGroupKeySlots = NULL;
  producer.selfOutputValid = false;
  producer.selfOutputMode = OUTPUT_SHARD_NONE;
  producer.selfOutputShardCount = 0;
  planSetProducerOutputDim(&producer);
  pScanNode->paraPlan.para = producer;

  int32_t             groupId = pCxt->groupId + 1;
  SExchangeLogicNode* pExchange = NULL;
  int32_t             code = splReplaceWithParaProducerExchange(pOwner, pScanNode, groupId, &pExchange);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to install the scan exchange, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    return code;
  }
  planBuildExchangeParaContract(&producer, &pExchange->paraContract);

  SLogicSubplan* pProducerSubplan = splCreateParaProducerSubplan(pCxt, pScanNode, groupId);
  if (NULL == pProducerSubplan) {
    planError("QID:0x%" PRIx64 ", %s failed to build the scan producer subplan, code:%s", pCxt->queryId,
              __func__, tstrerror(terrno));
    return terrno;
  }
  /*
   * The fragment is not marked parallel-owned: the generic split still has to bind the scan to
   * its vgroups (SuperTableSplit), which the producer needs before it can shard the table list.
   */
  code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pProducerSubplan);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to attach the scan producer subplan, code:%s", pCxt->queryId,
              __func__, tstrerror(code));
    return code;
  }
  pOwner->subplanType = SUBPLAN_TYPE_MERGE;
  pCxt->groupId = groupId + 1;

  if (NULL != pAdded && NULL == taosArrayPush(pAdded, &pExchange)) {
    planError("QID:0x%" PRIx64 ", %s failed to record the scan exchange, code:%s", pCxt->queryId, __func__,
              tstrerror(terrno));
    return terrno;
  }

  planDebug("QID:0x%" PRIx64 ", %s placed the scan below an exchange, consumerGroupId:%d, producerGroupId:%d, "
            "input:%d count:%d",
            pCxt->queryId, __func__, pOwner->id.groupId, groupId, (int)producer.inputType,
            producer.maxParaCount);
  return TSDB_CODE_SUCCESS;
}

/*
 * A stage that consumes an exchange can publish its own result as independent shards so a
 * blocking stage above it can run as another exchange consumer. The inner stage keeps running
 * its own topology; only its output becomes a round-robin stream that the new outer partial
 * stage clones split between themselves.
 */
static bool planLogicTreeReferencesGroup(const SLogicNode* pNode, int32_t groupId) {
  if (NULL == pNode) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_EXCHANGE == nodeType((const SNode*)pNode)) {
    const SExchangeLogicNode* pExchange = (const SExchangeLogicNode*)pNode;
    if (groupId >= pExchange->srcStartGroupId && groupId <= pExchange->srcEndGroupId) {
      return true;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planLogicTreeReferencesGroup((const SLogicNode*)pChild, groupId)) {
      return true;
    }
  }
  return false;
}

/* Move the child subplans referenced by a detached subtree under its new fragment root. */
static int32_t planMoveReferencedSubplans(SLogicSubplan* pFrom, SLogicSubplan* pTo, const SLogicNode* pSubtree) {
  if (NULL == pFrom || NULL == pTo || NULL == pSubtree) {
    return TSDB_CODE_SUCCESS;
  }
  SListCell* pCell = NULL != pFrom->pChildren ? pFrom->pChildren->pHead : NULL;
  while (NULL != pCell) {
    SListCell*     pNext = pCell->pNext;
    SLogicSubplan* pSub = (SLogicSubplan*)pCell->pNode;
    if (planLogicTreeReferencesGroup(pSubtree, pSub->id.groupId)) {
      /* Unlink first: StrictAppend consumes pSub on failure too, and the source list must
       * never keep a pointer to a node it no longer owns. */
      if (NULL != pCell->pPrev) {
        pCell->pPrev->pNext = pCell->pNext;
      } else {
        pFrom->pChildren->pHead = pCell->pNext;
      }
      if (NULL != pCell->pNext) {
        pCell->pNext->pPrev = pCell->pPrev;
      } else {
        pFrom->pChildren->pTail = pCell->pPrev;
      }
      --pFrom->pChildren->length;
      nodesFree(pCell);
      int32_t code = nodesListMakeStrictAppend(&pTo->pChildren, (SNode*)pSub);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
    pCell = pNext;
  }
  return TSDB_CODE_SUCCESS;
}

static void planInitChainedExchangeDesc(SParaExecDesc* pDesc, EOutputShardMode outputMode, bool selfOutput) {
  memset(pDesc, 0, sizeof(*pDesc));
  pDesc->enabled = true;
  pDesc->inputType = PARA_EXEC_EXCHANGE;
  pDesc->inputMethod = PARA_METHOD_HASH;
  pDesc->maxParaCount = planParaTaskCap();
  pDesc->fetchMode = PARA_FETCH_CONCURRENT;
  pDesc->outputMode = outputMode;
  pDesc->outputDimValid = true;
  pDesc->outputDim.type = OUTPUT_DIM_NONE;
  pDesc->outputDim.numColumns = 0;
  pDesc->selfOutputValid = selfOutput;
  pDesc->selfOutputMode = selfOutput ? outputMode : OUTPUT_SHARD_NONE;
  pDesc->selfOutputShardCount = 0;
  pDesc->serverSelectDimension = false;
  pDesc->serverSelectOutputMode = false;
}

/*
 * The physical hash aggregate appends the group-key columns to its output block even when the
 * optimizer pruned them from the logical target list. An exchange that replaces the aggregate
 * must publish the same column set, otherwise the producer block carries more columns than the
 * exchange descriptor expects and the fetch decoder rejects it.
 */
static int32_t planChainedAppendAggGroupKeyTargets(const SLogicNode* pProducer, SExchangeLogicNode* pExchange) {
  if (NULL == pProducer || NULL == pExchange || QUERY_NODE_LOGIC_PLAN_AGG != nodeType((const SNode*)pProducer)) {
    return TSDB_CODE_SUCCESS;
  }
  const SAggLogicNode* pAgg = (const SAggLogicNode*)pProducer;
  if (NULL == pAgg->pGroupKeys) {
    return TSDB_CODE_SUCCESS;
  }
  SNode* pKey = NULL;
  FOREACH(pKey, pAgg->pGroupKeys) {
    SNode* pKeyExpr = QUERY_NODE_TARGET == nodeType(pKey) ? ((const STargetNode*)pKey)->pExpr : pKey;
    if (QUERY_NODE_COLUMN != nodeType(pKeyExpr)) {
      continue;
    }
    const SColumnNode* pKeyCol = (const SColumnNode*)pKeyExpr;
    const char*        pKeyName = pKeyCol->node.aliasName[0] != '\0' ? pKeyCol->node.aliasName : pKeyCol->colName;
    bool               exists = false;
    SNode*             pTgt = NULL;
    FOREACH(pTgt, pExchange->node.pTargets) {
      SNode* pTgtExpr = QUERY_NODE_TARGET == nodeType(pTgt) ? ((const STargetNode*)pTgt)->pExpr : pTgt;
      if (QUERY_NODE_COLUMN != nodeType(pTgtExpr)) {
        continue;
      }
      const SColumnNode* pTgtCol = (const SColumnNode*)pTgtExpr;
      const char* pTgtName = pTgtCol->node.aliasName[0] != '\0' ? pTgtCol->node.aliasName : pTgtCol->colName;
      if (0 == taosStrcasecmp(pKeyName, pTgtName) && pKeyCol->node.resType.type == pTgtCol->node.resType.type &&
          pKeyCol->node.resType.bytes == pTgtCol->node.resType.bytes) {
        exists = true;
        break;
      }
    }
    if (!exists) {
      SNode*  pClone = NULL;
      int32_t code = nodesCloneNode(pKey, &pClone);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      code = nodesListMakeStrictAppend(&pExchange->node.pTargets, pClone);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}

/* Make an existing parallel consumer stage publish its output as a round-robin sharded stream. */
static void planMarkStageRoundRobinOutput(SLogicNode* pStage) {
  SParaExecDesc* pDesc = &pStage->paraPlan.para;
  pDesc->enabled = true;
  pDesc->inputType = PARA_EXEC_EXCHANGE;
  pDesc->inputMethod = PARA_METHOD_HASH;
  if (pDesc->maxParaCount <= 0) {
    pDesc->maxParaCount = planParaTaskCap();
  }
  pDesc->fetchMode = PARA_FETCH_CONCURRENT;
  pDesc->outputMode = OUTPUT_SHARD_ROUND_ROBIN;
  pDesc->outputDimValid = true;
  pDesc->outputDim.type = OUTPUT_DIM_NONE;
  pDesc->outputDim.numColumns = 0;
  pDesc->selfOutputValid = true;
  pDesc->selfOutputMode = OUTPUT_SHARD_ROUND_ROBIN;
  pDesc->selfOutputShardCount = 0;
  pDesc->pGroupKeySlots = NULL;
  pDesc->serverSelectDimension = false;
  pDesc->serverSelectOutputMode = false;
}

static bool planNodeIsChainedRowWise(const SLogicNode* pNode) {
  if (NULL == pNode || NULL != pNode->pLimit || NULL != pNode->pSlimit) {
    return false;
  }
  ENodeType type = nodeType((const SNode*)pNode);
  return QUERY_NODE_LOGIC_PLAN_PROJECT == type || QUERY_NODE_LOGIC_PLAN_PARTITION == type;
}

static SLogicNode* planFindChainedStageBelow(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return NULL;
  }
  if (pNode->paraPlan.para.enabled) {
    if (PARA_EXEC_EXCHANGE == pNode->paraPlan.para.inputType && pNode->splitDone) {
      return (SLogicNode*)pNode;
    }
    return NULL;
  }
  if (!planNodeIsChainedRowWise(pNode) || 1 != LIST_LENGTH(pNode->pChildren)) {
    return NULL;
  }
  return planFindChainedStageBelow((const SLogicNode*)nodesListGetNode(pNode->pChildren, 0));
}

static bool planFindChainedAggTarget(SLogicNode* pNode, SLogicNode** ppAgg, SLogicNode** ppStage) {
  if (NULL == pNode || NULL == ppAgg || NULL == ppStage) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_AGG == nodeType((const SNode*)pNode) && !pNode->paraPlan.para.enabled &&
      !pNode->splitDone && 1 == LIST_LENGTH(pNode->pChildren)) {
    const SLogicNode* pInput = (const SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
    SLogicNode*       pStage = planFindChainedStageBelow(pInput);
    if (NULL != pStage) {
      *ppAgg = pNode;
      *ppStage = pStage;
      return true;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planFindChainedAggTarget((SLogicNode*)pChild, ppAgg, ppStage)) {
      return true;
    }
  }
  return false;
}

static bool planFindChainedAggInSubplan(SLogicSubplan* pSubplan, SLogicSubplan** ppOwner, SLogicNode** ppAgg,
                                        SLogicNode** ppStage) {
  if (NULL == pSubplan || splSubplanIsParaOwned(pSubplan)) {
    return false;
  }
  SLogicNode* pAgg = NULL;
  SLogicNode* pStage = NULL;
  if (planFindChainedAggTarget(pSubplan->pNode, &pAgg, &pStage)) {
    *ppOwner = pSubplan;
    *ppAgg = pAgg;
    *ppStage = pStage;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    if (planFindChainedAggInSubplan((SLogicSubplan*)pChild, ppOwner, ppAgg, ppStage)) {
      return true;
    }
  }
  return false;
}

/*
 * Stack an outer blocking aggregate on top of an already parallel inner stage.
 *
 * The inner stage moves into its own producer subplan and publishes round-robin shards. The
 * outer aggregate becomes a two-phase stage: its partial half consumes those shards (together
 * with any row-wise Partition/Projection layers between the two, so those run in parallel as
 * well) and hashes partial states by the outer group keys; its final half merges each group
 * exactly once. Repeating the pass handles any number of stacked aggregates/layers.
 */
static int32_t planRewriteChainedAggStage(SPlanContext* pCxt, SLogicSubplan* pOwner, SLogicNode* pAggNode,
                                          SLogicNode* pStage, SArray* pAdded) {
  SAggLogicNode* pAgg = (SAggLogicNode*)pAggNode;
  bool hasGroupKeys = NULL != pAgg->pGroupKeys && LIST_LENGTH(pAgg->pGroupKeys) > 0;
  int32_t stageGroup = pCxt->groupId + 1;
  int32_t partGroup = stageGroup + 1;

  SParaExecDesc finalDesc = {0};
  planInitChainedExchangeDesc(&finalDesc, hasGroupKeys ? OUTPUT_SHARD_HASH_GROUP : OUTPUT_SHARD_NONE, false);
  finalDesc.outputDimValid = true;
  finalDesc.outputDim.type = hasGroupKeys ? OUTPUT_DIM_COLUMN : OUTPUT_DIM_NONE;
  finalDesc.outputDim.numColumns = 0;
  if (hasGroupKeys) {
    planFillGroupKeyColumns(pAgg->pGroupKeys, &finalDesc.outputDim);
  }
  SParaExecDesc partDesc = {0};
  planInitChainedExchangeDesc(&partDesc, hasGroupKeys ? OUTPUT_SHARD_HASH_GROUP : OUTPUT_SHARD_KEEP_INPUT, true);
  partDesc.outputDimValid = true;
  partDesc.outputDim.type = hasGroupKeys ? OUTPUT_DIM_COLUMN : OUTPUT_DIM_NONE;
  partDesc.outputDim.numColumns = 0;
  if (hasGroupKeys) {
    planFillGroupKeyColumns(pAgg->pGroupKeys, &partDesc.outputDim);
  }

  planDebug("QID:0x%" PRIx64 ", chained outer aggregate stage, owner:%d, agg:%p, innerStage:%p type:%d, "
            "stageGroup:%d, partGroup:%d, grouped:%d",
            pCxt->queryId, pOwner->id.groupId, pAggNode, pStage, (int)nodeType((SNode*)pStage), stageGroup, partGroup,
            (int)hasGroupKeys);

  /*
   * An inner stage that already clones once per value-range shard and publishes ordered KEEP
   * shards (a range-partitioned interval merge) keeps its contract: its shards already carry
   * every row once in range order, which the outer exchange and its consumers can use directly.
   * Marking it round-robin would overwrite the per-range cloning contract.
   */
  bool keepStageShards = pStage->paraPlan.para.selfOutputValid &&
                         pStage->paraPlan.para.selfOutputMode == OUTPUT_SHARD_KEEP_INPUT &&
                         pStage->paraPlan.para.shardOrderedOutput &&
                         OUTPUT_SHARD_NONE != pStage->paraPlan.para.outputMode;
  if (!keepStageShards) {
    planMarkStageRoundRobinOutput(pStage);
  } else {
    /*
     * The outer aggregate is order-insensitive, so the inner stage can publish each range clone
     * as its own KEEP shard instead of collapsing all ranges into the single ordered stream the
     * root sink would expose. The outer exchange then fans the aggregate out over all range shards.
     */
    pStage->paraPlan.para.shardOrderedOutput = false;
    pStage->paraPlan.para.outputMode = OUTPUT_SHARD_KEEP_INPUT;
    pStage->paraPlan.para.selfOutputMode = OUTPUT_SHARD_KEEP_INPUT;
  }

  SExchangeLogicNode* pInnerExchange = NULL;
  int32_t             code = splReplaceWithParaProducerExchange(pOwner, pStage, stageGroup, &pInnerExchange);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to cut inner stage exchange, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    return code;
  }
  code = planChainedAppendAggGroupKeyTargets(pStage, pInnerExchange);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  planBuildExchangeParaContract(&pStage->paraPlan.para, &pInnerExchange->paraContract);

  bool chainLocalBlock = pOwner->execOnChildNode || planProducerInputLocalBlock(pStage);
  SLogicSubplan* pInnerSubplan = splCreateParaProducerSubplan(pCxt, pStage, stageGroup);
  if (NULL == pInnerSubplan) {
    planError("QID:0x%" PRIx64 ", %s failed to create inner stage subplan, code:%s", pCxt->queryId, __func__,
              tstrerror(terrno));
    return terrno;
  }
  pInnerSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  if (pOwner->execOnChildNode) {
    pInnerSubplan->execOnChildNode = true;
    pOwner->execOnChildNode = false;
  }
  if (chainLocalBlock) {
    pInnerExchange->localBlockExchange = true;
    pInnerSubplan->execOnChildNode = true;
    pInnerSubplan->splitFlag |= SUBPLAN_SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE;
  }
  code = planMoveReferencedSubplans(pOwner, pInnerSubplan, pStage);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to move inner stage children, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    return code;
  }
  splMarkParaOwnedFragment(pInnerSubplan, "chained outer stage inner producer");

  SLogicNode* pPartAgg = NULL;
  code = splCreatePartAggNode(pAgg, true, &pPartAgg);
  if (TSDB_CODE_SUCCESS != code || NULL == pPartAgg) {
    planError("QID:0x%" PRIx64 ", %s failed to build chained partial aggregate, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_PLAN_INTERNAL_ERROR : code;
  }
  ((SAggLogicNode*)pPartAgg)->partialAgg = true;
  pPartAgg->paraPlan.para = partDesc;
  pPartAgg->splitDone = true;

  SExchangeLogicNode* pOuterExchange = NULL;
  code = splCreateParaProducerExchange(pAggNode, pPartAgg, partGroup, &pOuterExchange);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to create chained outer exchange, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    nodesDestroyNode((SNode*)pPartAgg);
    return code;
  }
  planBuildExchangeParaContract(&partDesc, &pOuterExchange->paraContract);

  pAggNode->paraPlan.para = finalDesc;
  pAggNode->splitDone = true;

  SLogicSubplan* pPartSubplan = splCreateParaProducerSubplan(pCxt, pPartAgg, partGroup);
  if (NULL == pPartSubplan) {
    planError("QID:0x%" PRIx64 ", %s failed to create partial aggregate subplan, code:%s", pCxt->queryId, __func__,
              tstrerror(terrno));
    return terrno;
  }
  pPartSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  if (chainLocalBlock) {
    pPartSubplan->execOnChildNode = true;
    pPartSubplan->splitFlag |= SUBPLAN_SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE;
    pOuterExchange->localBlockExchange = true;
    pOwner->execOnChildNode = true;
  }
  code = nodesListMakeStrictAppend(&pPartSubplan->pChildren, (SNode*)pInnerSubplan);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to attach inner stage subplan, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    return code;
  }
  splMarkParaOwnedFragment(pPartSubplan, "chained outer aggregate partial producer");

  code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pPartSubplan);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", %s failed to attach partial aggregate subplan, code:%s", pCxt->queryId, __func__,
              tstrerror(code));
    return code;
  }
  pOwner->subplanType = SUBPLAN_TYPE_MERGE;
  pCxt->groupId = partGroup;

  if (NULL != pAdded) {
    if (NULL == taosArrayPush(pAdded, &pInnerExchange) || NULL == taosArrayPush(pAdded, &pOuterExchange)) {
      return terrno;
    }
  }
  planDebug("QID:0x%" PRIx64 ", chained outer aggregate producer ready, consumerGroupId:%d, innerGroupId:%d, "
            "partGroupId:%d, outputMode:%d",
            pCxt->queryId, pOwner->id.groupId, stageGroup, partGroup, (int)partDesc.outputMode);
  return TSDB_CODE_SUCCESS;
}

static void planMarkStageHashedGroupOutput(SLogicNode* pStage) {
  SParaExecDesc* pDesc = &pStage->paraPlan.para;
  pDesc->maxParaCount = planParaTaskCap();
  pDesc->allowAdjust = false;
  pDesc->outputMode = OUTPUT_SHARD_HASH_GROUP;
  pDesc->outputDimValid = true;
  pDesc->outputDim.type = OUTPUT_DIM_COLUMN;
  pDesc->outputDim.numColumns = 0;
  pDesc->selfOutputValid = true;
  pDesc->selfOutputMode = OUTPUT_SHARD_HASH_GROUP;
  pDesc->selfOutputShardCount = 0;
  pDesc->pGroupKeySlots = NULL;
  pDesc->serverSelectDimension = false;
  pDesc->serverSelectOutputMode = false;
}

static const SColumnNode* planChainedColumnExpr(const SNode* pNode) {
  if (NULL == pNode) {
    return NULL;
  }
  const SNode* pExpr = QUERY_NODE_TARGET == nodeType(pNode) ? ((const STargetNode*)pNode)->pExpr : pNode;
  return QUERY_NODE_COLUMN == nodeType(pExpr) ? (const SColumnNode*)pExpr : NULL;
}

static bool planNodeIsChainedJoinTarget(const SLogicNode* pNode, SLogicNode** ppLeftStage,
                                        SLogicNode** ppRightStage) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_JOIN != nodeType((const SNode*)pNode) ||
      pNode->paraPlan.para.enabled || pNode->splitDone) {
    return false;
  }
  const SJoinLogicNode* pJoin = (const SJoinLogicNode*)pNode;
  if (JOIN_ALGO_HASH != pJoin->joinAlgo || pJoin->joinType >= JOIN_TYPE_MAX_VALUE ||
      (JOIN_STYPE_NONE != pJoin->subType && JOIN_STYPE_OUTER != pJoin->subType) || pJoin->grpJoin ||
      pJoin->seqWinGroup || pJoin->countOnly) {
    return false;
  }
  if (2 != LIST_LENGTH(pNode->pChildren) || NULL != pNode->pLimit || NULL != pNode->pSlimit) {
    return false;
  }
  if (NULL == pJoin->pLeftEqNodes || NULL == pJoin->pRightEqNodes ||
      LIST_LENGTH(pJoin->pLeftEqNodes) <= 0 ||
      LIST_LENGTH(pJoin->pLeftEqNodes) != LIST_LENGTH(pJoin->pRightEqNodes)) {
    return false;
  }
  const SLogicNode* pLeftRoot = (const SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
  const SLogicNode* pRightRoot = (const SLogicNode*)nodesListGetNode(pNode->pChildren, 1);
  if (NULL == pLeftRoot || NULL == pRightRoot) {
    return false;
  }
  SLogicNode* pLeftStage = planFindChainedStageBelow(pLeftRoot);
  SLogicNode* pRightStage = planFindChainedStageBelow(pRightRoot);
  if (NULL == pLeftStage || NULL == pRightStage || pLeftStage == pRightStage) {
    return false;
  }
  int32_t keyCount = LIST_LENGTH(pJoin->pLeftEqNodes);
  for (int32_t i = 0; i < keyCount; ++i) {
    const SNode* pLeftNode = nodesListGetNode(pJoin->pLeftEqNodes, i);
    const SNode* pRightNode = nodesListGetNode(pJoin->pRightEqNodes, i);
    const SColumnNode* pLeftKey = planChainedColumnExpr(pLeftNode);
    const SColumnNode* pRightKey = planChainedColumnExpr(pRightNode);
    if (NULL == pLeftKey || NULL == pRightKey ||
        pLeftKey->node.resType.type != pRightKey->node.resType.type ||
        pLeftKey->node.resType.bytes != pRightKey->node.resType.bytes) {
      planDebug("chained outer join skipped: join keys are not matching plain column types");
      return false;
    }
  }
  *ppLeftStage = pLeftStage;
  *ppRightStage = pRightStage;
  return true;
}

static bool planFindChainedJoinTargetInNode(SLogicNode* pNode, SLogicNode** ppJoin, SLogicNode** ppLeftStage,
                                            SLogicNode** ppRightStage) {
  if (NULL == pNode) {
    return false;
  }
  SLogicNode* pLeftStage = NULL;
  SLogicNode* pRightStage = NULL;
  if (planNodeIsChainedJoinTarget(pNode, &pLeftStage, &pRightStage)) {
    *ppJoin = pNode;
    *ppLeftStage = pLeftStage;
    *ppRightStage = pRightStage;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planFindChainedJoinTargetInNode((SLogicNode*)pChild, ppJoin, ppLeftStage, ppRightStage)) {
      return true;
    }
  }
  return false;
}

static bool planFindChainedJoinInSubplan(SLogicSubplan* pSubplan, SLogicSubplan** ppOwner, SLogicNode** ppJoin,
                                         SLogicNode** ppLeftStage, SLogicNode** ppRightStage) {
  if (NULL == pSubplan || splSubplanIsParaOwned(pSubplan)) {
    return false;
  }
  SLogicNode* pJoin = NULL;
  SLogicNode* pLeftStage = NULL;
  SLogicNode* pRightStage = NULL;
  if (planFindChainedJoinTargetInNode(pSubplan->pNode, &pJoin, &pLeftStage, &pRightStage)) {
    *ppOwner = pSubplan;
    *ppJoin = pJoin;
    *ppLeftStage = pLeftStage;
    *ppRightStage = pRightStage;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    if (planFindChainedJoinInSubplan((SLogicSubplan*)pChild, ppOwner, ppJoin, ppLeftStage, ppRightStage)) {
      return true;
    }
  }
  return false;
}

static int32_t planChainedJoinDetachSide(SPlanContext* pCxt, SLogicSubplan* pOwner, SLogicNode* pSideRoot,
                                         SLogicNode* pStage, int32_t stageGroup, bool inheritChildNode,
                                         SExchangeLogicNode** ppExchange, SLogicSubplan** ppSideSubplan,
                                         SArray* pAdded) {
  planMarkStageHashedGroupOutput(pStage);
  SExchangeLogicNode* pExchange = NULL;
  int32_t             code = splReplaceWithParaProducerExchange(pOwner, pSideRoot, stageGroup, &pExchange);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  code = planChainedAppendAggGroupKeyTargets(pSideRoot, pExchange);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  planBuildExchangeParaContract(&pStage->paraPlan.para, &pExchange->paraContract);

  SLogicSubplan* pSideSubplan = splCreateParaProducerSubplan(pCxt, pSideRoot, stageGroup);
  if (NULL == pSideSubplan) {
    return terrno;
  }
  pSideSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  if (inheritChildNode || planNodeSubtreeHasLocalBlockExchange(pSideRoot)) {
    pSideSubplan->execOnChildNode = true;
  }
  code = planMoveReferencedSubplans(pOwner, pSideSubplan, pSideRoot);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  splMarkParaOwnedFragment(pSideSubplan, "chained outer join side producer");
  code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pSideSubplan);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (NULL != pAdded && NULL == taosArrayPush(pAdded, &pExchange)) {
    return terrno;
  }
  *ppExchange = pExchange;
  *ppSideSubplan = pSideSubplan;
  return TSDB_CODE_SUCCESS;
}

static int32_t planRewriteChainedJoinStage(SPlanContext* pCxt, SLogicSubplan* pOwner, SLogicNode* pJoinNode,
                                           SLogicNode* pLeftStage, SLogicNode* pRightStage, SArray* pAdded) {
  int32_t leftGroup = pCxt->groupId + 1;
  int32_t rightGroup = leftGroup + 1;
  bool    inheritChildNode = pOwner->execOnChildNode;
  if (inheritChildNode) {
    pOwner->execOnChildNode = false;
  }

  SLogicNode* pLeftRoot = (SLogicNode*)nodesListGetNode(pJoinNode->pChildren, 0);
  SLogicNode* pRightRoot = (SLogicNode*)nodesListGetNode(pJoinNode->pChildren, 1);
  SExchangeLogicNode* pLeftExchange = NULL;
  SExchangeLogicNode* pRightExchange = NULL;
  SLogicSubplan*      pLeftSubplan = NULL;
  SLogicSubplan*      pRightSubplan = NULL;
  int32_t             code = planChainedJoinDetachSide(pCxt, pOwner, pLeftRoot, pLeftStage, leftGroup,
                                                       inheritChildNode, &pLeftExchange, &pLeftSubplan, pAdded);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  code = planChainedJoinDetachSide(pCxt, pOwner, pRightRoot, pRightStage, rightGroup, inheritChildNode,
                                   &pRightExchange, &pRightSubplan, pAdded);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }

  SParaExecDesc joinDesc = {0};
  joinDesc.enabled = true;
  joinDesc.inputType = PARA_EXEC_EXCHANGE;
  joinDesc.inputMethod = PARA_METHOD_HASH;
  joinDesc.maxParaCount = planParaTaskCap();
  joinDesc.allowAdjust = false;
  joinDesc.force = false;
  joinDesc.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  joinDesc.fetchMode = PARA_FETCH_CONCURRENT;
  joinDesc.outputDimValid = true;
  joinDesc.outputDim.type = OUTPUT_DIM_COLUMN;
  joinDesc.outputDim.numColumns = 0;
  joinDesc.serverSelectDimension = false;
  joinDesc.serverSelectOutputMode = false;
  pJoinNode->paraPlan.para = joinDesc;
  pJoinNode->splitDone = true;

  pOwner->subplanType = SUBPLAN_TYPE_MERGE;
  pCxt->groupId = rightGroup;
  planDebug("QID:0x%" PRIx64 ", chained outer hash join producer ready, owner:%d, leftGroup:%d, rightGroup:%d",
            pCxt->queryId, pOwner->id.groupId, leftGroup, rightGroup);
  return TSDB_CODE_SUCCESS;
}

static int32_t planRewriteChainedOuterJoins(SPlanContext* pCxt, SLogicSubplan* pRoot, SArray* pAdded) {
  for (;;) {
    SLogicSubplan* pOwner = NULL;
    SLogicNode*    pJoin = NULL;
    SLogicNode*    pLeftStage = NULL;
    SLogicNode*    pRightStage = NULL;
    if (!planFindChainedJoinInSubplan(pRoot, &pOwner, &pJoin, &pLeftStage, &pRightStage)) {
      break;
    }
    if (planParaSubtreeHasLimit(pOwner->pNode)) {
      planDebug("QID:0x%" PRIx64 ", chained outer join skipped: limit in the same subplan, groupId:%d, join:%p",
                pCxt->queryId, pOwner->id.groupId, pJoin);
      break;
    }
    int32_t code = planRewriteChainedJoinStage(pCxt, pOwner, pJoin, pLeftStage, pRightStage, pAdded);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static bool planNodeIsChainedSortTarget(const SLogicNode* pNode, SLogicNode** ppStage) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_SORT != nodeType((const SNode*)pNode) ||
      pNode->paraPlan.para.enabled || pNode->splitDone) {
    return false;
  }
  if (!planCanSplitSort(pNode) || 1 != LIST_LENGTH(pNode->pChildren)) {
    return false;
  }
  const SLogicNode* pInput = (const SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
  SLogicNode*       pStage = planFindChainedStageBelow(pInput);
  if (NULL == pStage) {
    return false;
  }
  if (QUERY_NODE_LOGIC_PLAN_AGG == nodeType((const SNode*)pStage)) {
    const SAggLogicNode* pAgg = (const SAggLogicNode*)pStage;
    if (NULL == pAgg->pGroupKeys || LIST_LENGTH(pAgg->pGroupKeys) <= 0) {
      if (!pAgg->hasGroup) {
        return false;
      }
    } else {
      bool allConst = true;
      SNode* pKey = NULL;
      FOREACH(pKey, pAgg->pGroupKeys) {
        SNode* pExpr = pKey;
        if (QUERY_NODE_TARGET == nodeType(pExpr)) {
          pExpr = ((const STargetNode*)pExpr)->pExpr;
        }
        if (NULL != pExpr && QUERY_NODE_VALUE != nodeType(pExpr)) {
          allConst = false;
          break;
        }
      }
      if (allConst) {
        return false;
      }
    }
  }
  *ppStage = pStage;
  return true;
}

static bool planFindChainedSortTargetInNode(SLogicNode* pNode, SLogicNode** ppSort, SLogicNode** ppStage) {
  if (NULL == pNode) {
    return false;
  }
  SLogicNode* pStage = NULL;
  if (planNodeIsChainedSortTarget(pNode, &pStage)) {
    *ppSort = pNode;
    *ppStage = pStage;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planFindChainedSortTargetInNode((SLogicNode*)pChild, ppSort, ppStage)) {
      return true;
    }
  }
  return false;
}

static bool planFindChainedSortInSubplan(SLogicSubplan* pSubplan, SLogicSubplan** ppOwner, SLogicNode** ppSort,
                                         SLogicNode** ppStage) {
  if (NULL == pSubplan || splSubplanIsParaOwned(pSubplan)) {
    return false;
  }
  SLogicNode* pSort = NULL;
  SLogicNode* pStage = NULL;
  if (planFindChainedSortTargetInNode(pSubplan->pNode, &pSort, &pStage)) {
    *ppOwner = pSubplan;
    *ppSort = pSort;
    *ppStage = pStage;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    if (planFindChainedSortInSubplan((SLogicSubplan*)pChild, ppOwner, ppSort, ppStage)) {
      return true;
    }
  }
  return false;
}

static int32_t planRewriteChainedSortStage(SPlanContext* pCxt, SLogicSubplan* pOwner, SLogicNode* pSortNode,
                                           SLogicNode* pStage, SArray* pAdded) {
  SSortLogicNode* pSort = (SSortLogicNode*)pSortNode;
  int32_t         stageGroup = pCxt->groupId + 1;
  int32_t         partGroup = stageGroup + 1;

  SLogicNode* pPartSort = NULL;
  SNodeList*  pMergeKeys = NULL;
  int32_t     code = splCreatePartSortNode(pSort, &pPartSort, &pMergeKeys);
  if (TSDB_CODE_SUCCESS != code || NULL == pPartSort) {
    nodesDestroyList(pMergeKeys);
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_PLAN_INTERNAL_ERROR : code;
  }
  /* The outer sort consumes the partial sort's published targets, so its keys must use the
   * rewritten merge-key columns (which carry the aggregate group-key targets) instead of the
   * original input columns. */
  pSort->pSortKeys = pMergeKeys;

  planMarkStageRoundRobinOutput(pStage);
  SExchangeLogicNode* pInnerExchange = NULL;
  code = splReplaceWithParaProducerExchange(pOwner, pStage, stageGroup, &pInnerExchange);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pPartSort);
    return code;
  }
  code = planChainedAppendAggGroupKeyTargets(pStage, pInnerExchange);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pPartSort);
    return code;
  }
  planBuildExchangeParaContract(&pStage->paraPlan.para, &pInnerExchange->paraContract);

  bool stageHasLocalBlock = planNodeSubtreeHasLocalBlockExchange(pStage);
  SLogicSubplan* pInnerSubplan = splCreateParaProducerSubplan(pCxt, pStage, stageGroup);
  if (NULL == pInnerSubplan) {
    nodesDestroyNode((SNode*)pPartSort);
    return terrno;
  }
  pInnerSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  if (pOwner->execOnChildNode) {
    pInnerSubplan->execOnChildNode = true;
  }
  if (stageHasLocalBlock) {
    pInnerSubplan->execOnChildNode = true;
  }
  if (pOwner->execOnChildNode && !planNodeSubtreeHasLocalBlockExchange(pOwner->pNode)) {
    pOwner->execOnChildNode = false;
  }
  code = planMoveReferencedSubplans(pOwner, pInnerSubplan, pStage);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pPartSort);
    return code;
  }
  splMarkParaOwnedFragment(pInnerSubplan, "chained outer sort inner producer");

  SParaExecDesc partDesc = {0};
  partDesc.enabled = true;
  partDesc.inputType = PARA_EXEC_EXCHANGE;
  partDesc.inputMethod = PARA_METHOD_HASH;
  partDesc.maxParaCount = planParaTaskCap();
  partDesc.allowAdjust = false;
  partDesc.force = false;
  partDesc.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  partDesc.fetchMode = PARA_FETCH_CONCURRENT;
  partDesc.selfOutputValid = true;
  partDesc.selfOutputMode = OUTPUT_SHARD_KEEP_INPUT;
  partDesc.selfOutputShardCount = 0;
  partDesc.outputDimValid = true;
  partDesc.outputDim.type = OUTPUT_DIM_COLUMN;
  partDesc.outputDim.numColumns = 0;
  partDesc.serverSelectDimension = false;
  partDesc.serverSelectOutputMode = false;
  pPartSort->paraPlan.para = partDesc;
  pPartSort->groupAction = GROUP_ACTION_KEEP;

  SExchangeLogicNode* pOuterExchange = NULL;
  code = splCreateParaProducerExchange(pSortNode, pPartSort, partGroup, &pOuterExchange);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pPartSort);
    return code;
  }
  planBuildExchangeParaContract(&partDesc, &pOuterExchange->paraContract);
  /* The partial sorts are cloned once per producer shard and each publishes its own sorted
   * slice; concatenating those slices over the exchange is not globally ordered. The outer Sort
   * must stay in the plan to establish the global order. */
  pOuterExchange->node.resultDataOrder = DATA_ORDER_LEVEL_NONE;

  SParaExecDesc finalDesc = {0};
  finalDesc.enabled = true;
  finalDesc.inputType = PARA_EXEC_EXCHANGE;
  finalDesc.inputMethod = PARA_METHOD_HASH;
  finalDesc.maxParaCount = planParaTaskCap();
  finalDesc.allowAdjust = false;
  finalDesc.force = false;
  finalDesc.outputMode = OUTPUT_SHARD_NONE;
  finalDesc.outputDimValid = true;
  finalDesc.outputDim.type = OUTPUT_DIM_NONE;
  finalDesc.outputDim.numColumns = 0;
  finalDesc.fetchMode = PARA_FETCH_CONCURRENT;
  finalDesc.serverSelectDimension = false;
  finalDesc.serverSelectOutputMode = false;
  pSortNode->paraPlan.para = finalDesc;
  pSortNode->splitDone = true;

  SLogicSubplan* pPartSubplan = splCreateParaProducerSubplan(pCxt, pPartSort, partGroup);
  if (NULL == pPartSubplan) {
    nodesDestroyNode((SNode*)pPartSort);
    return terrno;
  }
  pPartSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  code = nodesListMakeStrictAppend(&pPartSubplan->pChildren, (SNode*)pInnerSubplan);
  if (TSDB_CODE_SUCCESS == code) {
    splMarkParaOwnedFragment(pPartSubplan, "chained outer sort partial producer");
    code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pPartSubplan);
  }
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  pOwner->subplanType = SUBPLAN_TYPE_MERGE;
  pCxt->groupId = partGroup;

  if (NULL != pAdded) {
    if (NULL == taosArrayPush(pAdded, &pInnerExchange) || NULL == taosArrayPush(pAdded, &pOuterExchange)) {
      return terrno;
    }
  }
  planDebug("QID:0x%" PRIx64 ", chained outer sort producer ready, consumerGroupId:%d, innerGroupId:%d, "
            "partGroupId:%d",
            pCxt->queryId, pOwner->id.groupId, stageGroup, partGroup);
  return TSDB_CODE_SUCCESS;
}

static int32_t planRewriteChainedOuterSorts(SPlanContext* pCxt, SLogicSubplan* pRoot, SArray* pAdded) {
  for (;;) {
    SLogicSubplan* pOwner = NULL;
    SLogicNode*    pSort = NULL;
    SLogicNode*    pStage = NULL;
    if (!planFindChainedSortInSubplan(pRoot, &pOwner, &pSort, &pStage)) {
      break;
    }
    if (planParaSubtreeHasLimit(pOwner->pNode)) {
      planDebug("QID:0x%" PRIx64 ", chained outer sort skipped: limit in the same subplan, groupId:%d, sort:%p",
                pCxt->queryId, pOwner->id.groupId, pSort);
      break;
    }
    int32_t code = planRewriteChainedSortStage(pCxt, pOwner, pSort, pStage, pAdded);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static bool planNodeIsChainedWindowTarget(const SLogicNode* pNode, SLogicNode** ppStage) {
  if (NULL == pNode || QUERY_NODE_LOGIC_PLAN_WINDOW != nodeType((const SNode*)pNode) ||
      pNode->paraPlan.para.enabled || pNode->splitDone) {
    return false;
  }
  const SWindowLogicNode* pWin = (const SWindowLogicNode*)pNode;
  if (WINDOW_TYPE_INTERVAL != pWin->winType || 0 != pWin->partType || !planCanSplitWindow(pNode)) {
    return false;
  }
  if (1 != LIST_LENGTH(pNode->pChildren)) {
    return false;
  }
  const SLogicNode* pInput = (const SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
  SLogicNode*       pStage = planFindChainedStageBelow(pInput);
  if (NULL == pStage) {
    return false;
  }
  *ppStage = pStage;
  return true;
}

static bool planFindChainedWindowTargetInNode(SLogicNode* pNode, SLogicNode** ppWin, SLogicNode** ppStage) {
  if (NULL == pNode) {
    return false;
  }
  SLogicNode* pStage = NULL;
  if (planNodeIsChainedWindowTarget(pNode, &pStage)) {
    *ppWin = pNode;
    *ppStage = pStage;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planFindChainedWindowTargetInNode((SLogicNode*)pChild, ppWin, ppStage)) {
      return true;
    }
  }
  return false;
}

static bool planFindChainedWindowInSubplan(SLogicSubplan* pSubplan, SLogicSubplan** ppOwner, SLogicNode** ppWin,
                                           SLogicNode** ppStage) {
  if (NULL == pSubplan || splSubplanIsParaOwned(pSubplan)) {
    return false;
  }
  SLogicNode* pWin = NULL;
  SLogicNode* pStage = NULL;
  if (planFindChainedWindowTargetInNode(pSubplan->pNode, &pWin, &pStage)) {
    *ppOwner = pSubplan;
    *ppWin = pWin;
    *ppStage = pStage;
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    if (planFindChainedWindowInSubplan((SLogicSubplan*)pChild, ppOwner, ppWin, ppStage)) {
      return true;
    }
  }
  return false;
}

static int32_t planRewriteChainedWindowStage(SPlanContext* pCxt, SLogicSubplan* pOwner, SLogicNode* pWinNode,
                                             SLogicNode* pStage, SArray* pAdded) {
  SWindowLogicNode* pWin = (SWindowLogicNode*)pWinNode;
  int32_t           stageGroup = pCxt->groupId + 1;
  int32_t           partGroup = stageGroup + 1;

  SLogicNode* pPartWin = NULL;
  SNodeList*  pMergeKeys = NULL;
  int32_t     code = splCreatePartWindowNode(pCxt, pWin, &pPartWin, &pMergeKeys);
  if (TSDB_CODE_SUCCESS != code || NULL == pPartWin) {
    nodesDestroyList(pMergeKeys);
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_PLAN_INTERNAL_ERROR : code;
  }
  ((SWindowLogicNode*)pPartWin)->windowAlgo = INTERVAL_ALGO_HASH;
  pWin->windowAlgo = INTERVAL_ALGO_MERGE;
  pWin->node.requireDataOrder = DATA_ORDER_LEVEL_GLOBAL;
  pWin->node.resultDataOrder = DATA_ORDER_LEVEL_GLOBAL;
  pPartWin->splitDone = true;

  planMarkStageRoundRobinOutput(pStage);
  SExchangeLogicNode* pInnerExchange = NULL;
  code = splReplaceWithParaProducerExchange(pOwner, pStage, stageGroup, &pInnerExchange);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyList(pMergeKeys);
    nodesDestroyNode((SNode*)pPartWin);
    return code;
  }
  code = planChainedAppendAggGroupKeyTargets(pStage, pInnerExchange);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  planBuildExchangeParaContract(&pStage->paraPlan.para, &pInnerExchange->paraContract);

  bool windowChainLocal = pOwner->execOnChildNode || planProducerInputLocalBlock(pStage);
  SLogicSubplan* pInnerSubplan = splCreateParaProducerSubplan(pCxt, pStage, stageGroup);
  if (NULL == pInnerSubplan) {
    nodesDestroyList(pMergeKeys);
    nodesDestroyNode((SNode*)pPartWin);
    return terrno;
  }
  pInnerSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  if (pOwner->execOnChildNode) {
    pInnerSubplan->execOnChildNode = true;
    pOwner->execOnChildNode = false;
  }
  if (windowChainLocal) {
    pInnerExchange->localBlockExchange = true;
    pInnerSubplan->execOnChildNode = true;
    pInnerSubplan->splitFlag |= SUBPLAN_SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE;
  }
  code = planMoveReferencedSubplans(pOwner, pInnerSubplan, pStage);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyList(pMergeKeys);
    nodesDestroyNode((SNode*)pPartWin);
    return code;
  }
  splMarkParaOwnedFragment(pInnerSubplan, "chained outer window inner producer");

  SSortLogicNode* pMergeSort = NULL;
  code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SORT, (SNode**)&pMergeSort);
  if (TSDB_CODE_SUCCESS != code || NULL == pMergeSort) {
    nodesDestroyList(pMergeKeys);
    nodesDestroyNode((SNode*)pPartWin);
    return TSDB_CODE_SUCCESS == code ? TSDB_CODE_PLAN_INTERNAL_ERROR : code;
  }
  pMergeSort->pSortKeys = pMergeKeys;
  pMergeKeys = NULL;
  pMergeSort->groupSort = false;
  pMergeSort->node.precision = pWin->node.precision;
  pMergeSort->node.dynamicOp = pWin->node.dynamicOp;
  pMergeSort->node.requireDataOrder = pWin->node.requireDataOrder;
  pMergeSort->node.resultDataOrder = DATA_ORDER_LEVEL_GLOBAL;
  pMergeSort->node.inputTsOrder = pWin->node.outputTsOrder;
  pMergeSort->node.outputTsOrder = pWin->node.outputTsOrder;
  pMergeSort->node.groupAction = GROUP_ACTION_KEEP;
  code = nodesCloneList(pPartWin->pTargets, &pMergeSort->node.pTargets);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pMergeSort);
    nodesDestroyNode((SNode*)pPartWin);
    return code;
  }
  code = nodesListMakeStrictAppend(&pWinNode->pChildren, (SNode*)pMergeSort);
  if (TSDB_CODE_SUCCESS != code) {
    /* StrictAppend consumed pMergeSort on failure. */
    nodesDestroyNode((SNode*)pPartWin);
    return code;
  }
  pMergeSort->node.pParent = pWinNode;

  SParaExecDesc partDesc = {0};
  partDesc.enabled = true;
  partDesc.inputType = PARA_EXEC_EXCHANGE;
  partDesc.inputMethod = PARA_METHOD_HASH;
  partDesc.maxParaCount = planParaTaskCap();
  partDesc.allowAdjust = false;
  partDesc.force = false;
  partDesc.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  partDesc.fetchMode = PARA_FETCH_CONCURRENT;
  partDesc.selfOutputValid = true;
  partDesc.selfOutputMode = OUTPUT_SHARD_KEEP_INPUT;
  partDesc.selfOutputShardCount = 0;
  partDesc.outputDimValid = true;
  partDesc.outputDim.type = OUTPUT_DIM_COLUMN;
  partDesc.outputDim.numColumns = 0;
  partDesc.serverSelectDimension = false;
  partDesc.serverSelectOutputMode = false;
  pPartWin->paraPlan.para = partDesc;
  pPartWin->groupAction = GROUP_ACTION_KEEP;

  SExchangeLogicNode* pOuterExchange = NULL;
  code = splCreateParaProducerExchange((SLogicNode*)pMergeSort, pPartWin, partGroup, &pOuterExchange);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pPartWin);
    return code;
  }
  planBuildExchangeParaContract(&partDesc, &pOuterExchange->paraContract);

  SParaExecDesc finalDesc = {0};
  finalDesc.enabled = true;
  finalDesc.inputType = PARA_EXEC_EXCHANGE;
  finalDesc.inputMethod = PARA_METHOD_HASH;
  finalDesc.maxParaCount = planParaTaskCap();
  finalDesc.allowAdjust = false;
  finalDesc.force = false;
  finalDesc.outputMode = OUTPUT_SHARD_NONE;
  finalDesc.outputDimValid = true;
  finalDesc.outputDim.type = OUTPUT_DIM_NONE;
  finalDesc.outputDim.numColumns = 0;
  finalDesc.fetchMode = PARA_FETCH_CONCURRENT;
  finalDesc.serverSelectDimension = false;
  finalDesc.serverSelectOutputMode = false;
  pWinNode->paraPlan.para = finalDesc;
  pWinNode->splitDone = true;

  SLogicSubplan* pPartSubplan = splCreateParaProducerSubplan(pCxt, pPartWin, partGroup);
  if (NULL == pPartSubplan) {
    nodesDestroyNode((SNode*)pPartWin);
    return terrno;
  }
  pPartSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  if (windowChainLocal) {
    pPartSubplan->execOnChildNode = true;
    pPartSubplan->splitFlag |= SUBPLAN_SPLIT_FLAG_LOCAL_BLOCK_EXCHANGE;
    pOuterExchange->localBlockExchange = true;
    pOwner->execOnChildNode = true;
  }
  code = nodesListMakeStrictAppend(&pPartSubplan->pChildren, (SNode*)pInnerSubplan);
  if (TSDB_CODE_SUCCESS == code) {
    splMarkParaOwnedFragment(pPartSubplan, "chained outer window partial producer");
    code = nodesListMakeStrictAppend(&pOwner->pChildren, (SNode*)pPartSubplan);
  }
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  pOwner->subplanType = SUBPLAN_TYPE_MERGE;
  pCxt->groupId = partGroup;

  if (NULL != pAdded) {
    if (NULL == taosArrayPush(pAdded, &pInnerExchange) || NULL == taosArrayPush(pAdded, &pOuterExchange)) {
      return terrno;
    }
  }
  planDebug("QID:0x%" PRIx64 ", chained outer window producer ready, consumerGroupId:%d, innerGroupId:%d, "
            "partGroupId:%d, interval:%" PRId64,
            pCxt->queryId, pOwner->id.groupId, stageGroup, partGroup, pWin->interval);
  return TSDB_CODE_SUCCESS;
}

static int32_t planRewriteChainedOuterWindows(SPlanContext* pCxt, SLogicSubplan* pRoot, SArray* pAdded) {
  for (;;) {
    SLogicSubplan* pOwner = NULL;
    SLogicNode*    pWin = NULL;
    SLogicNode*    pStage = NULL;
    if (!planFindChainedWindowInSubplan(pRoot, &pOwner, &pWin, &pStage)) {
      break;
    }
    if (planParaSubtreeHasLimit(pOwner->pNode)) {
      planDebug("QID:0x%" PRIx64 ", chained outer window skipped: limit in the same subplan, groupId:%d, "
                "window:%p",
                pCxt->queryId, pOwner->id.groupId, pWin);
      break;
    }
    int32_t code = planRewriteChainedWindowStage(pCxt, pOwner, pWin, pStage, pAdded);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t planRewriteChainedOuterAggs(SPlanContext* pCxt, SLogicSubplan* pRoot, SArray* pAdded) {
  for (;;) {
    SLogicSubplan* pOwner = NULL;
    SLogicNode*    pAgg = NULL;
    SLogicNode*    pStage = NULL;
    if (!planFindChainedAggInSubplan(pRoot, &pOwner, &pAgg, &pStage)) {
      break;
    }
    if (planParaSubtreeHasLimit(pOwner->pNode) || !planCanSplitAgg(pAgg)) {
      planDebug("QID:0x%" PRIx64 ", chained outer aggregate skipped: limits or shape, groupId:%d, agg:%p",
                pCxt->queryId, pOwner->id.groupId, pAgg);
      break;
    }
    int32_t code = planRewriteChainedAggStage(pCxt, pOwner, pAgg, pStage, pAdded);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t planRewriteParaTopologyForUnit(SPlanQueryUnit* pUnit, SArray* pAdded) {
  if (NULL == pUnit || NULL == pUnit->pCtx || NULL == pUnit->pLogicSubplan) {
    return TSDB_CODE_SUCCESS;
  }
  for (;;) {
    SPlanParaRewriteTarget target = {0};
    if (!planFindParaAggConsumer(pUnit->pLogicSubplan, &target)) {
      break;
    }
    int32_t code = planRewriteParaAggTopology(pUnit->pCtx, &target, pAdded);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  for (;;) {
    SPlanParaRewriteTarget target = {0};
    if (!planFindParaSortConsumer(pUnit->pLogicSubplan, &target)) {
      break;
    }
    int32_t code = planRewriteParaSortTopology(pUnit->pCtx, &target, pAdded);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  for (;;) {
    SPlanParaRewriteTarget target = {0};
    if (!planFindParaWindowConsumer(pUnit->pLogicSubplan, &target)) {
      break;
    }
    /*
     * Only the unit's own subplan is rewritten. A window found in a child subplan (the inner
     * window of a multi-vgroup PARTITION BY window, or a join input window) feeds a boundary the
     * surrounding subplan was split for; replacing it with an exchange consumer leaves that
     * boundary without matching sources. The child subplan still runs serial, and its hint is
     * cleared so qworker does not clone the window per input shard.
     */
    if (target.pSubplan != pUnit->pLogicSubplan) {
      planDebug("QID:0x%" PRIx64 ", parallel window stays serial: window lives in a child subplan, "
                "groupId:%d, window:%p",
                pUnit->pCtx->queryId, NULL == target.pSubplan ? -1 : target.pSubplan->id.groupId, target.pAgg);
      planClearParaControl(target.pAgg);
      continue;
    }
    int32_t code = planRewriteParaWindowTopology(pUnit->pCtx, &target, pAdded, pUnit->isRoot);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  for (;;) {
    SPlanParaRewriteTarget target = {0};
    if (!planFindParaJoinConsumer(pUnit->pLogicSubplan, &target)) {
      break;
    }
    int32_t code = planRewriteParaJoinTopology(pUnit->pCtx, &target, pAdded);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  for (;;) {
    SPlanParaRewriteTarget target = {0};
    if (!planFindParaPartitionConsumer(pUnit->pLogicSubplan, &target)) {
      break;
    }
    /*
     * A partition stage nested in another stage's producer fragment cannot be rewritten on its
     * own: the fragment is cloned as a whole. Keep it serial inside the fragment.
     */
    if (splSubplanIsParaOwned(target.pSubplan)) {
      planDebug("QID:0x%" PRIx64 ", parallel partition stays serial: the subplan is a parallel-owned "
                "producer fragment, groupId:%d, partition:%p",
                pUnit->pCtx->queryId, target.pSubplan->id.groupId, target.pAgg);
      planClearParaControl(target.pAgg);
      continue;
    }
    bool clientFacing = pUnit->isRoot && target.pSubplan == pUnit->pLogicSubplan;
    int32_t code = planRewriteParaPartitionTopology(pUnit->pCtx, &target, pAdded, clientFacing);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  /*
   * The scan stage runs last: a scan rule over a virtual stable only becomes a fragment of its
   * own when no aggregate/sort/join/window/partition stage already took the DQC subtree.
   */
  for (;;) {
    SPlanParaRewriteTarget target = {0};
    int32_t code = TSDB_CODE_SUCCESS;
    if (planFindParaScanProducer(pUnit->pLogicSubplan, &target)) {
      code = planRewriteParaScanTopology(pUnit->pCtx, &target, pAdded);
    } else if (planFindParaNativeScanProducer(pUnit->pLogicSubplan, &target)) {
      code = planRewriteParaNativeScanTopology(pUnit->pCtx, &target, pAdded);
    } else {
      break;
    }
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  for (int32_t round = 0; round < 64; ++round) {
    int32_t beforeGroupId = pUnit->pCtx->groupId;
    int32_t chainCode = planRewriteChainedOuterAggs(pUnit->pCtx, pUnit->pLogicSubplan, pAdded);
    if (TSDB_CODE_SUCCESS != chainCode) {
      return chainCode;
    }
    chainCode = planRewriteChainedOuterWindows(pUnit->pCtx, pUnit->pLogicSubplan, pAdded);
    if (TSDB_CODE_SUCCESS != chainCode) {
      return chainCode;
    }
    chainCode = planRewriteChainedOuterSorts(pUnit->pCtx, pUnit->pLogicSubplan, pAdded);
    if (TSDB_CODE_SUCCESS != chainCode) {
      return chainCode;
    }
    chainCode = planRewriteChainedOuterJoins(pUnit->pCtx, pUnit->pLogicSubplan, pAdded);
    if (TSDB_CODE_SUCCESS != chainCode) {
      return chainCode;
    }
    if (pUnit->pCtx->groupId == beforeGroupId) {
      break;
    }
  }
  return TSDB_CODE_SUCCESS;
}

/*
 * A subplan's own output shards exist so that a downstream exchange can fetch them one by one.
 * The unit root has no such consumer: its result goes to the client as one stream, and nothing
 * ever asks for shard 1..N. Keeping the fan-out would silently drop everything except the first
 * shard, so the mode is cleared here -- in the stage that owns the output mode -- instead of
 * during physical creation, which must only materialise what was decided.
 *
 * Only a descriptor that describes what this subplan itself publishes is downgraded. An exchange
 * contract's output mode describes the upstream's shards and must survive untouched.
 */
static void planClearTopLevelOutputShards(SLogicNode* pNode) {
  if (NULL == pNode) {
    return;
  }
  int32_t type = (int32_t)nodeType((SNode*)pNode);
  if (type < QUERY_NODE_LOGIC_PLAN_SCAN || type >= QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN) {
    planError("%s walked out of the logic plan, node:%p type:%d", __func__, pNode, type);
    return;
  }
  if (pNode->paraPlan.para.enabled && OUTPUT_SHARD_NONE != pNode->paraPlan.para.outputMode &&
      PARA_EXEC_EXCHANGE != pNode->paraPlan.para.inputType) {
    planDebug("%s clear top-level output fan-out, nodeType:%d outputMode:%d", __func__, (int)nodeType((SNode*)pNode),
              (int)pNode->paraPlan.para.outputMode);
    pNode->paraPlan.para.outputMode = OUTPUT_SHARD_NONE;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) { planClearTopLevelOutputShards((SLogicNode*)pChild); }
}

/*
 * Whether the unit's answer depends on the order of the blocks it produces. A bare table scan
 * promises nothing about the order in which its blocks are consumed, so the client may pipeline
 * its fetches freely; every other shape (a sort, an absorbed sort, a merge, an aggregate, a
 * window, a join, an exchange) is consumed in stream order and keeps the ordered fetch path.
 * Only the tests a scan itself carries can promise an order: the absorbed ORDER BY
 * (sortPrimaryKey) and the group-ordered scans.
 */
static bool planResultKeepsStreamOrder(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return true;
  }
  switch (nodeType(pNode)) {
    case QUERY_NODE_LOGIC_PLAN_PROJECT:
      if (1 != LIST_LENGTH(pNode->pChildren)) {
        return true;
      }
      return planResultKeepsStreamOrder((const SLogicNode*)nodesListGetNode(pNode->pChildren, 0));
    case QUERY_NODE_LOGIC_PLAN_SCAN: {
      const SScanLogicNode* pScan = (const SScanLogicNode*)pNode;
      return pScan->sortPrimaryKey || pScan->groupSort || pScan->groupOrderScan ||
             SCAN_TYPE_TABLE != pScan->scanType;
    }
    case QUERY_NODE_LOGIC_PLAN_JOIN: {
      const SJoinLogicNode* pJoin = (const SJoinLogicNode*)pNode;
      const SParaExecDesc*  pPara = &pNode->paraPlan.para;
      if (NULL == pNode->pParent && JOIN_ALGO_THETA == pJoin->joinAlgo && pPara->enabled &&
          PARA_EXEC_EXCHANGE == pPara->inputType && pPara->selfOutputValid &&
          OUTPUT_SHARD_KEEP_INPUT == pPara->selfOutputMode) {
        /* A row-output parallel theta join publishes independent shards through the result
         * pipeline; nothing above it consumes a concatenated block order. */
        return false;
      }
      return true;
    }
    default:
      return true;
  }
}

static bool planSubplanHasEnabledPara(const SLogicSubplan* pSubplan);

static void planFinalizeTopLevelOutput(SLogicSubplan* pSubplan, bool isQueryRoot) {
  if (NULL == pSubplan || SUBPLAN_TYPE_MODIFY == pSubplan->subplanType) {
    return;
  }
  planDebug("%s finalise top-level output, groupId:%d, subplanType:%d, rootType:%d, queryRoot:%d", __func__,
            pSubplan->id.groupId, (int)pSubplan->subplanType,
            NULL == pSubplan->pNode ? -1 : (int)nodeType((SNode*)pSubplan->pNode), (int)isQueryRoot);
  planClearTopLevelOutputShards(pSubplan->pNode);
  pSubplan->keepResultOrder = planResultKeepsStreamOrder(pSubplan->pNode);
  planDebug("%s keep result order, groupId:%d, keep:%d", __func__, pSubplan->id.groupId,
            (int)pSubplan->keepResultOrder);
  if (isQueryRoot && NULL != pSubplan->pNode && planSubplanHasEnabledPara(pSubplan)) {
    pSubplan->pNode->paraPlan.para.isRoot = true;
    pSubplan->pNode->paraPlan.para.outputDimValid = true;
    pSubplan->pNode->paraPlan.para.outputDim.type = OUTPUT_DIM_NONE;
    pSubplan->pNode->paraPlan.para.outputDim.numColumns = 0;
  }
}

static int32_t planSplitParaExecution(SPlanQueryUnit* pUnit, SArray* pAdded) {
  if (NULL == pUnit || NULL == pUnit->pCtx || NULL == pUnit->pLogicSubplan || NULL == pAdded) {
    planError("%s invalid parameter, unit:%p, added:%p", __func__, pUnit, pAdded);
    return TSDB_CODE_INVALID_PARA;
  }
  SHashObj* pBefore = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
  SHashObj* pVisited = NULL;
  int32_t   code = TSDB_CODE_SUCCESS;
  if (NULL == pBefore) {
    planError("%s failed to create pre-split snapshot, code:%s", __func__, tstrerror(terrno));
    return terrno;
  }
  code = planCollectSubplanLogicNodes(pUnit->pLogicSubplan, pBefore);
  if (TSDB_CODE_SUCCESS == code) {
    code = splitLogicPlan(pUnit->pCtx, pUnit->pLogicSubplan);
  }
  if (TSDB_CODE_SUCCESS == code) {
    pVisited = taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
    if (NULL == pVisited) {
      code = terrno;
      planError("%s failed to create post-split snapshot, code:%s", __func__, tstrerror(code));
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = planCollectAddedSubplanLogicNodes(pUnit->pLogicSubplan, pBefore, pVisited, pAdded);
  }
  taosHashCleanup(pVisited);
  taosHashCleanup(pBefore);
  return code;
}

static bool planRulesHaveAllTargetForNode(const SParaControlRules* pRules, const SLogicNode* pNode) {
  if (NULL == pRules || !pRules->hasAllRule || NULL == pRules->pRules) {
    return false;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pRules->pRules); ++i) {
    const SParaOperatorRule* pRule = taosArrayGet(pRules->pRules, i);
    if (pRule->allOperators && planNodeMatchesParaRuleOperator(pNode, pRule->operatorType)) {
      return true;
    }
  }
  return false;
}

static void planUpdateUnresolvedOrdinals(SLogicNode* pNode, SArray* pUnresolved) {
  if (NULL == pNode || NULL == pUnresolved || !pNode->paraPlan.operatorIdentity.assigned) {
    return;
  }
  for (int32_t i = taosArrayGetSize(pUnresolved) - 1; i >= 0; --i) {
    SParaOrdinalKey* pKey = taosArrayGet(pUnresolved, i);
    if (pKey->ordinal == pNode->paraPlan.operatorIdentity.ordinal && planNodeMatchesParaRuleOperator(pNode, pKey->operatorType)) {
      taosArrayRemove(pUnresolved, i);
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    planUpdateUnresolvedOrdinals((SLogicNode*)pChild, pUnresolved);
  }
}

static void planUpdateSubplanUnresolvedOrdinals(SLogicSubplan* pSubplan, SArray* pUnresolved) {
  if (NULL == pSubplan) {
    return;
  }
  planUpdateUnresolvedOrdinals(pSubplan->pNode, pUnresolved);
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    planUpdateSubplanUnresolvedOrdinals((SLogicSubplan*)pChild, pUnresolved);
  }
}

static void planAssignAddedParaOrdinals(SArray* pAdded, SParaOrdinalContext* pCtx) {
  if (NULL == pAdded || NULL == pCtx) {
    return;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pAdded) && TSDB_CODE_SUCCESS == pCtx->code; ++i) {
    SLogicNode* pNode = *(SLogicNode**)taosArrayGet(pAdded, i);
    planAssignParaOrdinalsImpl(pNode, pCtx);
  }
}

static void planUpdateAddedUnresolvedOrdinals(SArray* pAdded, SArray* pUnresolved) {
  if (NULL == pAdded || NULL == pUnresolved) {
    return;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pAdded); ++i) {
    SLogicNode* pNode = *(SLogicNode**)taosArrayGet(pAdded, i);
    planUpdateUnresolvedOrdinals(pNode, pUnresolved);
  }
}

static void planApplyParaControlToAddedNodes(SArray* pAdded, const SParaControlRules* pRules) {
  if (NULL == pAdded || NULL == pRules) {
    return;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pAdded); ++i) {
    SLogicNode* pNode = *(SLogicNode**)taosArrayGet(pAdded, i);
    planApplyParaControlToNode(pNode, pRules, false);
  }
}

static int32_t planInitUnresolvedOrdinals(const SParaControlRules* pRules, SArray** ppUnresolved) {
  SArray* pUnresolved = taosArrayInit(8, sizeof(SParaOrdinalKey));
  if (NULL == pUnresolved) {
    planError("%s failed to create unresolved ordinal list, code:%s", __func__, tstrerror(terrno));
    return terrno;
  }
  if (NULL != pRules->pRules) {
    for (int32_t i = 0; i < taosArrayGetSize(pRules->pRules); ++i) {
      const SParaOperatorRule* pRule = taosArrayGet(pRules->pRules, i);
      if (pRule->allOperators || NULL == pRule->pOrdinals) {
        continue;
      }
      for (int32_t j = 0; j < taosArrayGetSize(pRule->pOrdinals); ++j) {
        SParaOrdinalKey key = {.operatorType = pRule->operatorType, .ordinal = *(int32_t*)taosArrayGet(pRule->pOrdinals, j)};
        bool duplicated = false;
        for (int32_t k = 0; k < taosArrayGetSize(pUnresolved); ++k) {
          SParaOrdinalKey* pExisting = taosArrayGet(pUnresolved, k);
          if (pExisting->operatorType == key.operatorType && pExisting->ordinal == key.ordinal) {
            duplicated = true;
            break;
          }
        }
        if (!duplicated && NULL == taosArrayPush(pUnresolved, &key)) {
          int32_t code = terrno;
          planError("%s failed to append unresolved ordinal, operator:%d, ordinal:%d, code:%s", __func__,
                    (int)key.operatorType, key.ordinal, tstrerror(code));
          taosArrayDestroy(pUnresolved);
          return code;
        }
      }
    }
  }
  *ppUnresolved = pUnresolved;
  return TSDB_CODE_SUCCESS;
}

static int32_t planSyncUnresolvedOrdinals(const SArray* pUnresolved, SHashObj* pUnresolvedSet) {
  if (NULL == pUnresolvedSet) {
    return TSDB_CODE_SUCCESS;
  }
  taosHashClear(pUnresolvedSet);
  if (NULL == pUnresolved) {
    return TSDB_CODE_SUCCESS;
  }
  for (int32_t i = 0; i < taosArrayGetSize(pUnresolved); ++i) {
    const SParaOrdinalKey* pKey = taosArrayGet(pUnresolved, i);
    int8_t                  unresolved = 1;
    int32_t code = taosHashPut(pUnresolvedSet, pKey, sizeof(*pKey), &unresolved, sizeof(unresolved));
    if (TSDB_CODE_SUCCESS != code) {
      planError("%s failed to record unresolved ordinal, operator:%d ordinal:%d code:%s", __func__,
                (int)pKey->operatorType, pKey->ordinal, tstrerror(code));
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static SPlanQueryUnit* planGetRetainedSubqueryUnit(const SPlanSubqueryState* pState, int32_t finalSubQIdx) {
  for (int32_t i = 0; i < pState->numSubQueries; ++i) {
    SPlanQueryUnit* pUnit = pState->pSubqueryUnits[i];
    if (NULL != pUnit && finalSubQIdx == pUnit->finalSubQIdx && NULL != pUnit->pLogicSubplan &&
        !pUnit->pLogicSubplan->pushedDown) {
      return pUnit;
    }
  }
  return NULL;
}

static SPlanQueryUnit* planGetCorrelationUnitAt(const SPlanSubqueryState* pState, int32_t idx) {
  if (NULL == pState || idx < 0 || idx >= pState->numSubQueries) {
    return NULL;
  }
  SPlanQueryUnit* pUnit = pState->pSubqueryUnits[idx];
  if (NULL == pUnit || NULL == pUnit->pCorrelationCall || NULL == pUnit->pLogicSubplan ||
      pUnit->pLogicSubplan->pushedDown) {
    return NULL;
  }
  return pUnit;
}

static bool planNodeHasEnabledPara(const SLogicNode* pNode) {
  if (NULL == pNode) {
    return false;
  }
  if (pNode->paraPlan.para.enabled) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    if (planNodeHasEnabledPara((const SLogicNode*)pChild)) {
      return true;
    }
  }
  return false;
}

static bool planSubplanHasEnabledPara(const SLogicSubplan* pSubplan) {
  if (NULL == pSubplan) {
    return false;
  }
  if (planNodeHasEnabledPara(pSubplan->pNode)) {
    return true;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    if (planSubplanHasEnabledPara((const SLogicSubplan*)pChild)) {
      return true;
    }
  }
  return false;
}

/*
 * Parallel topologies are built by several rewrites and then partly consumed by the generic
 * split, so when a producer or consumer fragment goes missing the final physical plan no longer
 * shows which step dropped it. Dump the logic tree around those two phases (debug level only)
 * so the surviving shape can be compared with the rewrite that built it.
 */
static void planDumpParaNodeTree(const SLogicNode* pNode, const SLogicSubplan* pSubplan, const char* phase,
                                 int32_t depth) {
  if (NULL == pNode) {
    return;
  }
  planDebug("QID:0x%" PRIx64 ", para plan tree, phase:%s, groupId:%d, depth:%d, node:%s(%d), splitDone:%d, "
            "paraEnabled:%d, inputType:%d, inputMethod:%d, outputMode:%d, children:%d",
            NULL == pSubplan ? 0 : pSubplan->id.queryId, phase, NULL == pSubplan ? -1 : pSubplan->id.groupId,
            depth, nodesNodeName(nodeType((SNode*)pNode)), (int)nodeType((SNode*)pNode), (int)pNode->splitDone,
            (int)pNode->paraPlan.para.enabled, (int)pNode->paraPlan.para.inputType,
            (int)pNode->paraPlan.para.inputMethod, (int)pNode->paraPlan.para.outputMode,
            NULL == pNode->pChildren ? 0 : (int)LIST_LENGTH(pNode->pChildren));
  if (QUERY_NODE_LOGIC_PLAN_SCAN == nodeType((SNode*)pNode)) {
    const SScanLogicNode* pScan = (const SScanLogicNode*)pNode;
    planDebug("QID:0x%" PRIx64 ", para plan tree, phase:%s, groupId:%d, depth:%d, scan, scanType:%d, "
              "groupSort:%d, groupOrderScan:%d, groupTags:%d, dataRequired:%d, resultDataOrder:%d",
              NULL == pSubplan ? 0 : pSubplan->id.queryId, phase,
              NULL == pSubplan ? -1 : pSubplan->id.groupId, depth, (int)pScan->scanType, (int)pScan->groupSort,
              (int)pScan->groupOrderScan,
              NULL == pScan->pGroupTags ? 0 : (int)LIST_LENGTH(pScan->pGroupTags), (int)pScan->dataRequired,
              (int)pNode->resultDataOrder);
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    planDumpParaNodeTree((const SLogicNode*)pChild, pSubplan, phase, depth + 1);
  }
}

static void planDumpParaSubplanTree(const SLogicSubplan* pSubplan, const char* phase, int32_t depth) {
  if (NULL == pSubplan) {
    return;
  }
  planDebug("QID:0x%" PRIx64 ", para plan tree, phase:%s, groupId:%d, depth:%d, subplanNode:%s(%d), level:%d, "
            "children:%d",
            pSubplan->id.queryId, phase, pSubplan->id.groupId, depth,
            NULL == pSubplan->pNode ? "null" : nodesNodeName(nodeType((SNode*)pSubplan->pNode)),
            NULL == pSubplan->pNode ? -1 : (int)nodeType((SNode*)pSubplan->pNode), pSubplan->level,
            NULL == pSubplan->pChildren ? 0 : (int)LIST_LENGTH(pSubplan->pChildren));
  planDumpParaNodeTree(pSubplan->pNode, pSubplan, phase, depth);
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    planDumpParaSubplanTree((const SLogicSubplan*)pChild, phase, depth + 1);
  }
}

static int32_t planAnalyzeAndSplitParaExecution(SPlanSubqueryState* pState) {
  if (NULL == pState || NULL == pState->rootUnit.pLogicSubplan) {
    planError("%s invalid subquery state:%p", __func__, pState);
    return TSDB_CODE_INVALID_PARA;
  }

  SParaControlRules rules = {0};
  const SParaControlHint* pHint = planGetParaControlHint(pState);
  bool hasValidHint = planParseParaControlHint(pHint, &rules);
  /*
   * Auto cuts are applied below, after this point, and their producer subplans must carry
   * operator identities too: EXPLAIN ANALYZE matches the executors' ordinal records against
   * them. A hinted query already gets identities from its rule positions.
   */
  bool autoOwnsQuery = 0 != tsQueryParaAutoEnable && !hasValidHint && (NULL == pHint || !pHint->specified);
  /* SPLIT_OPERATOR with explicit ordinals targets numbered instances, so number them too. */
  bool needOrdinals = planExplainNeedsOrdinals(pState->rootUnit.pCtx) || (hasValidHint && rules.hasPositionRules) ||
                      autoOwnsQuery;
  SParaOrdinalContext ordinalCtx = {
      .analysis =
          {
              .numberingTriggered = needOrdinals,
              .userRulePresent = hasValidHint && rules.hasPositionRules,
          },
      .code = TSDB_CODE_SUCCESS,
  };
  SArray* pAdded = NULL;
  SArray* pUnresolved = NULL;
  int32_t code = TSDB_CODE_SUCCESS;

  if (needOrdinals) {
    ordinalCtx.analysis.pNextOrdinalByType =
        taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), true, HASH_ENTRY_LOCK);
    ordinalCtx.analysis.pNumberedNodes =
        taosHashInit(64, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
    if (NULL == ordinalCtx.analysis.pNextOrdinalByType || NULL == ordinalCtx.analysis.pNumberedNodes) {
      code = terrno;
      planError("%s failed to create ordinal analysis maps, code:%s", __func__, tstrerror(code));
      goto _return;
    }
  }
  if (hasValidHint && rules.hasPositionRules) {
    code = planInitUnresolvedOrdinals(&rules, &pUnresolved);
    if (TSDB_CODE_SUCCESS != code) {
      goto _return;
    }
    ordinalCtx.analysis.pUnresolvedOrdinals =
        taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
    if (NULL == ordinalCtx.analysis.pUnresolvedOrdinals) {
      code = terrno;
      planError("%s failed to create unresolved ordinal set, code:%s", __func__, tstrerror(code));
      goto _return;
    }
    code = planSyncUnresolvedOrdinals(pUnresolved, ordinalCtx.analysis.pUnresolvedOrdinals);
    if (TSDB_CODE_SUCCESS != code) {
      goto _return;
    }
  }
  pAdded = taosArrayInit(8, sizeof(SLogicNode*));
  if (NULL == pAdded) {
    code = terrno;
    planError("%s failed to create split-added list, code:%s", __func__, tstrerror(code));
    goto _return;
  }
  ordinalCtx.analysis.pSplitAddedNodes = pAdded;
  if (rules.hasAllRule) {
    ordinalCtx.analysis.pPendingAllTargets =
        taosHashInit(8, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
    if (NULL == ordinalCtx.analysis.pPendingAllTargets) {
      code = terrno;
      planError("%s failed to create pending all-target set, code:%s", __func__, tstrerror(code));
      goto _return;
    }
  }

  /*
   * Automatic cuts only run when the user did not write a PARA_CONTROL hint. A specified hint --
   * even an invalid one -- keeps the user in charge of the affected query, while
   * queryParaAutoEnable owns queries without a hint.
   */
  if (0 != tsQueryParaAutoEnable && (!hasValidHint && (NULL == pHint || !pHint->specified))) {
    planDebug("QID:0x%" PRIx64 ", auto para analysis start", pState->rootUnit.pCtx->queryId);
    planApplyAutoParaToUnit(&pState->rootUnit, true, pState->numSubQueries > 0);
    for (int32_t finalSubQIdx = 0; finalSubQIdx < pState->numSubQueries; ++finalSubQIdx) {
      SPlanQueryUnit* pUnit = planGetRetainedSubqueryUnit(pState, finalSubQIdx);
      if (NULL != pUnit) {
        planApplyAutoParaToUnit(pUnit, false, true);
      }
    }
  }

  for (int32_t round = 0; round < PLAN_PARA_ANALYSIS_MAX_ROUNDS; ++round) {
    if (needOrdinals) {
      if (round == 0) {
        planAssignParaOrdinalsForSubplan(pState->rootUnit.pLogicSubplan, &ordinalCtx);
        for (int32_t finalSubQIdx = 0;
             TSDB_CODE_SUCCESS == ordinalCtx.code && finalSubQIdx < pState->numSubQueries; ++finalSubQIdx) {
          SPlanQueryUnit* pUnit = planGetRetainedSubqueryUnit(pState, finalSubQIdx);
          if (NULL != pUnit) {
            planAssignParaOrdinalsForSubplan(pUnit->pLogicSubplan, &ordinalCtx);
          }
        }
        for (int32_t i = 0; TSDB_CODE_SUCCESS == ordinalCtx.code && i < pState->numSubQueries; ++i) {
          SPlanQueryUnit* pUnit = planGetCorrelationUnitAt(pState, i);
          if (NULL != pUnit) {
            planAssignParaOrdinalsForSubplan(pUnit->pLogicSubplan, &ordinalCtx);
          }
        }
      } else {
        planAssignAddedParaOrdinals(pAdded, &ordinalCtx);
      }
      code = ordinalCtx.code;
      if (TSDB_CODE_SUCCESS != code) {
        goto _return;
      }
      if (NULL != pUnresolved) {
        if (round == 0) {
          planUpdateSubplanUnresolvedOrdinals(pState->rootUnit.pLogicSubplan, pUnresolved);
          for (int32_t finalSubQIdx = 0; finalSubQIdx < pState->numSubQueries; ++finalSubQIdx) {
            SPlanQueryUnit* pUnit = planGetRetainedSubqueryUnit(pState, finalSubQIdx);
            if (NULL != pUnit) {
              planUpdateSubplanUnresolvedOrdinals(pUnit->pLogicSubplan, pUnresolved);
            }
          }
          for (int32_t i = 0; i < pState->numSubQueries; ++i) {
            SPlanQueryUnit* pUnit = planGetCorrelationUnitAt(pState, i);
            if (NULL != pUnit) {
              planUpdateSubplanUnresolvedOrdinals(pUnit->pLogicSubplan, pUnresolved);
            }
          }
        } else {
          planUpdateAddedUnresolvedOrdinals(pAdded, pUnresolved);
        }
        code = planSyncUnresolvedOrdinals(pUnresolved, ordinalCtx.analysis.pUnresolvedOrdinals);
        if (TSDB_CODE_SUCCESS != code) {
          goto _return;
        }
      }
    }

    if (hasValidHint) {
      if (round == 0) {
        planApplyParaControlForSubplan(pState->rootUnit.pLogicSubplan, &rules);
        for (int32_t finalSubQIdx = 0; finalSubQIdx < pState->numSubQueries; ++finalSubQIdx) {
          SPlanQueryUnit* pUnit = planGetRetainedSubqueryUnit(pState, finalSubQIdx);
          if (NULL != pUnit) {
            planApplyParaControlForSubplan(pUnit->pLogicSubplan, &rules);
          }
        }
        for (int32_t i = 0; i < pState->numSubQueries; ++i) {
          SPlanQueryUnit* pUnit = planGetCorrelationUnitAt(pState, i);
          if (NULL != pUnit) {
            planApplyParaControlForSubplan(pUnit->pLogicSubplan, &rules);
          }
        }
      } else {
        planApplyParaControlToAddedNodes(pAdded, &rules);
      }
    }

    taosArrayClear(pAdded);

    // S4: build the parallel topology the stage decided, then let the generic split run over it.
    code = planRewriteParaTopologyForUnit(&pState->rootUnit, pAdded);
    for (int32_t finalSubQIdx = 0; TSDB_CODE_SUCCESS == code && finalSubQIdx < pState->numSubQueries; ++finalSubQIdx) {
      SPlanQueryUnit* pUnit = planGetRetainedSubqueryUnit(pState, finalSubQIdx);
      if (NULL != pUnit) {
        code = planRewriteParaTopologyForUnit(pUnit, pAdded);
      }
    }
    for (int32_t i = 0; TSDB_CODE_SUCCESS == code && i < pState->numSubQueries; ++i) {
      SPlanQueryUnit* pUnit = planGetCorrelationUnitAt(pState, i);
      if (NULL != pUnit) {
        code = planRewriteParaTopologyForUnit(pUnit, pAdded);
      }
    }
    if (TSDB_CODE_SUCCESS != code) {
      goto _return;
    }

    if (planSubplanHasEnabledPara(pState->rootUnit.pLogicSubplan)) {
      planDumpParaSubplanTree(pState->rootUnit.pLogicSubplan, "after-rewrite", 0);
    }

    code = planSplitParaExecution(&pState->rootUnit, pAdded);
    for (int32_t finalSubQIdx = 0; TSDB_CODE_SUCCESS == code && finalSubQIdx < pState->numSubQueries; ++finalSubQIdx) {
      SPlanQueryUnit* pUnit = planGetRetainedSubqueryUnit(pState, finalSubQIdx);
      if (NULL != pUnit) {
        if (pState->rootUnit.pCtx->streamCxt.isCalc) {
          if (pState->rootUnit.pCtx->groupId >= INT32_MAX - 1) {
            code = TSDB_CODE_PLAN_INTERNAL_ERROR;
            break;
          }
          pUnit->pCtx->groupId = pState->rootUnit.pCtx->groupId + 1;
        }
        code = planSplitParaExecution(pUnit, pAdded);
        if (TSDB_CODE_SUCCESS == code && pState->rootUnit.pCtx->streamCxt.isCalc) {
          if (pUnit->pCtx->groupId >= INT32_MAX - 1) {
            code = TSDB_CODE_PLAN_INTERNAL_ERROR;
            break;
          }
          pState->rootUnit.pCtx->groupId = pUnit->pCtx->groupId + 1;
        }
      }
    }
    for (int32_t i = 0; TSDB_CODE_SUCCESS == code && i < pState->numSubQueries; ++i) {
      SPlanQueryUnit* pUnit = planGetCorrelationUnitAt(pState, i);
      if (NULL != pUnit) {
        if (pState->rootUnit.pCtx->streamCxt.isCalc) {
          if (pState->rootUnit.pCtx->groupId >= INT32_MAX - 1) {
            code = TSDB_CODE_PLAN_INTERNAL_ERROR;
            break;
          }
          pUnit->pCtx->groupId = pState->rootUnit.pCtx->groupId + 1;
        }
        code = planSplitParaExecution(pUnit, pAdded);
        if (TSDB_CODE_SUCCESS == code && pState->rootUnit.pCtx->streamCxt.isCalc) {
          if (pUnit->pCtx->groupId >= INT32_MAX - 1) {
            code = TSDB_CODE_PLAN_INTERNAL_ERROR;
            break;
          }
          pState->rootUnit.pCtx->groupId = pUnit->pCtx->groupId + 1;
        }
      }
    }
    if (TSDB_CODE_SUCCESS != code) {
      goto _return;
    }

    if (planSubplanHasEnabledPara(pState->rootUnit.pLogicSubplan)) {
      planDumpParaSubplanTree(pState->rootUnit.pLogicSubplan, "after-split", 0);
    }

    // S6: the split decided which subplan is the unit root; finalise its own output mode here.
    planFinalizeTopLevelOutput(pState->rootUnit.pLogicSubplan, true);
    for (int32_t finalSubQIdx = 0; finalSubQIdx < pState->numSubQueries; ++finalSubQIdx) {
      SPlanQueryUnit* pUnit = planGetRetainedSubqueryUnit(pState, finalSubQIdx);
      if (NULL != pUnit) {
        planFinalizeTopLevelOutput(pUnit->pLogicSubplan, false);
      }
    }
    for (int32_t i = 0; i < pState->numSubQueries; ++i) {
      SPlanQueryUnit* pUnit = planGetCorrelationUnitAt(pState, i);
      if (NULL != pUnit) {
        planFinalizeTopLevelOutput(pUnit->pLogicSubplan, false);
      }
    }

    if (NULL != ordinalCtx.analysis.pPendingAllTargets) {
      taosHashClear(ordinalCtx.analysis.pPendingAllTargets);
    }
    for (int32_t i = 0; i < taosArrayGetSize(pAdded); ++i) {
      SLogicNode* pNode = *(SLogicNode**)taosArrayGet(pAdded, i);
      if (planRulesHaveAllTargetForNode(&rules, pNode)) {
        int8_t pending = 1;
        code = taosHashPut(ordinalCtx.analysis.pPendingAllTargets, &pNode, sizeof(pNode), &pending, sizeof(pending));
        if (TSDB_CODE_SUCCESS != code) {
          planError("%s failed to record pending all target:%p, code:%s", __func__, pNode, tstrerror(code));
          goto _return;
        }
      }
    }
    int32_t pendingAllTargets =
        NULL == ordinalCtx.analysis.pPendingAllTargets ? 0 : (int32_t)taosHashGetSize(ordinalCtx.analysis.pPendingAllTargets);
    if (!rules.hasPositionRules || taosArrayGetSize(pAdded) == 0 ||
        ((NULL == pUnresolved || taosArrayGetSize(pUnresolved) == 0) && 0 == pendingAllTargets)) {
      break;
    }
    if (round + 1 == PLAN_PARA_ANALYSIS_MAX_ROUNDS) {
      code = TSDB_CODE_PLAN_INTERNAL_ERROR;
      planError("QID:0x%" PRIx64 ", parallel analysis exceeded max rounds:%d, unresolved:%d, pendingAll:%d",
                pState->rootUnit.pCtx->queryId, PLAN_PARA_ANALYSIS_MAX_ROUNDS,
                NULL == pUnresolved ? 0 : (int32_t)taosArrayGetSize(pUnresolved), pendingAllTargets);
      goto _return;
    }
  }

_return:
  taosArrayDestroy(pAdded);
  taosArrayDestroy(pUnresolved);
  taosHashCleanup(ordinalCtx.analysis.pPendingAllTargets);
  taosHashCleanup(ordinalCtx.analysis.pUnresolvedOrdinals);
  taosHashCleanup(ordinalCtx.analysis.pNumberedNodes);
  taosHashCleanup(ordinalCtx.analysis.pNextOrdinalByType);
  planDestroyParaControlRules(&rules);
  if (TSDB_CODE_SUCCESS != code) {
    planError("QID:0x%" PRIx64 ", parallel analysis/split failed, code:%s", pState->rootUnit.pCtx->queryId,
              tstrerror(code));
  } else {
    planDebug("QID:0x%" PRIx64 ", parallel analysis/split completed, paraHint:%d, ordinals:%d", pState->rootUnit.pCtx->queryId,
              (int)hasValidHint, (int)needOrdinals);
  }
  return code;
}

typedef struct SPlanFinalizeCorrelationContext {
  int32_t code;
} SPlanFinalizeCorrelationContext;

static EDealRes planFinalizeCorrelationExpr(SNode* pNode, void* pContext) {
  SPlanFinalizeCorrelationContext* pCxt = (SPlanFinalizeCorrelationContext*)pContext;
  int32_t                          code = TSDB_CODE_SUCCESS;
  if (QUERY_NODE_OUTER_REF == nodeType(pNode)) {
    PLAN_ERR_JRET(TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  }
  if (QUERY_NODE_CORRELATED_SUBQUERY != nodeType(pNode)) {
    return DEAL_RES_CONTINUE;
  }

  SCorrelatedSubqueryNode* pCall = (SCorrelatedSubqueryNode*)pNode;
  SNode* pBindingNode = NULL;
  FOREACH(pBindingNode, pCall->pParamBindings) {
    SCorrelationParamBindingNode* pBinding = (SCorrelationParamBindingNode*)pBindingNode;
    if (CORRELATION_SOURCE_INHERITED == pBinding->sourceKind) {
      continue;
    }
    if (NULL == pBinding->pSource || QUERY_NODE_COLUMN != nodeType(pBinding->pSource)) {
      PLAN_ERR_JRET(TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
    }
    SColumnNode* pSource = (SColumnNode*)pBinding->pSource;
    if (pSource->dataBlockId < 0 || pSource->slotId < 0) {
      PLAN_ERR_JRET(TSDB_CODE_PLAN_SLOT_NOT_FOUND);
    }
    pBinding->sourceKind = CORRELATION_SOURCE_BLOCK;
    pBinding->sourceBlockId = pSource->dataBlockId;
    pBinding->sourceSlotId = pSource->slotId;
  }
  return DEAL_RES_IGNORE_CHILD;

_return:
  pCxt->code = code;
  planError("%s failed since %s", __func__, tstrerror(code));
  return DEAL_RES_ERROR;
}

static void planWalkPhysiCorrelationExprs(SPhysiNode* pNode, FNodeWalker walker, void* pContext, int32_t* pCode) {
  if (NULL == pNode || TSDB_CODE_SUCCESS != *pCode) {
    return;
  }

  nodesWalkExpr(pNode->pConditions, walker, pContext);
  if (TSDB_CODE_SUCCESS == *pCode) {
    nodesWalkExpr(pNode->pLimit, walker, pContext);
  }
  if (TSDB_CODE_SUCCESS == *pCode) {
    nodesWalkExpr(pNode->pSlimit, walker, pContext);
  }
  if (TSDB_CODE_SUCCESS != *pCode) {
    return;
  }
  switch (nodeType((SNode*)pNode)) {
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT: {
      nodesWalkExprs(((SProjectPhysiNode*)pNode)->pProjections, walker, pContext);
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG: {
      SAggPhysiNode* pAgg = (SAggPhysiNode*)pNode;
      nodesWalkExprs(pAgg->pExprs, walker, pContext);
      if (TSDB_CODE_SUCCESS == *pCode) {
        nodesWalkExprs(pAgg->pGroupKeys, walker, pContext);
      }
      if (TSDB_CODE_SUCCESS == *pCode) {
        nodesWalkExprs(pAgg->pAggFuncs, walker, pContext);
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
    case QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT: {
      SSortPhysiNode* pSort = (SSortPhysiNode*)pNode;
      nodesWalkExprs(pSort->pExprs, walker, pContext);
      if (TSDB_CODE_SUCCESS == *pCode) {
        nodesWalkExprs(pSort->pSortKeys, walker, pContext);
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_PARTITION: {
      SPartitionPhysiNode* pPart = (SPartitionPhysiNode*)pNode;
      nodesWalkExprs(pPart->pExprs, walker, pContext);
      if (TSDB_CODE_SUCCESS == *pCode) {
        nodesWalkExprs(pPart->pPartitionKeys, walker, pContext);
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN: {
      SHashJoinPhysiNode* pJoin = (SHashJoinPhysiNode*)pNode;
      nodesWalkExpr(pJoin->pLeftOnCond, walker, pContext);
      if (TSDB_CODE_SUCCESS == *pCode) {
        nodesWalkExpr(pJoin->pRightOnCond, walker, pContext);
      }
      if (TSDB_CODE_SUCCESS == *pCode) {
        nodesWalkExpr(pJoin->pFullOnCond, walker, pContext);
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN: {
      SSortMergeJoinPhysiNode* pJoin = (SSortMergeJoinPhysiNode*)pNode;
      nodesWalkExpr(pJoin->pColOnCond, walker, pContext);
      if (TSDB_CODE_SUCCESS == *pCode) {
        nodesWalkExpr(pJoin->pFullOnCond, walker, pContext);
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL: {
      SWindowPhysiNode* pWindow = (SWindowPhysiNode*)pNode;
      nodesWalkExprs(pWindow->pExprs, walker, pContext);
      if (TSDB_CODE_SUCCESS == *pCode) {
        nodesWalkExprs(pWindow->pFuncs, walker, pContext);
      }
      if (TSDB_CODE_SUCCESS == *pCode) {
        nodesWalkExprs(pWindow->pProjs, walker, pContext);
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC: {
      SWindowFuncPhysiNode* pWindow = (SWindowFuncPhysiNode*)pNode;
      nodesWalkExprs(pWindow->pExprs, walker, pContext);
      if (TSDB_CODE_SUCCESS == *pCode) {
        nodesWalkExprs(pWindow->pPartitionKeys, walker, pContext);
      }
      if (TSDB_CODE_SUCCESS == *pCode) {
        nodesWalkExprs(pWindow->pOrderKeys, walker, pContext);
      }
      if (TSDB_CODE_SUCCESS == *pCode) {
        nodesWalkExprs(pWindow->pFuncs, walker, pContext);
      }
      break;
    }
    case QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC: {
      SIndefRowsFuncPhysiNode* pFunc = (SIndefRowsFuncPhysiNode*)pNode;
      nodesWalkExprs(pFunc->pExprs, walker, pContext);
      if (TSDB_CODE_SUCCESS == *pCode) {
        nodesWalkExprs(pFunc->pFuncs, walker, pContext);
      }
      break;
    }
    default:
      break;
  }

  if (TSDB_CODE_SUCCESS != *pCode) {
    return;
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    planWalkPhysiCorrelationExprs((SPhysiNode*)pChild, walker, pContext, pCode);
  }
}

static int32_t planFinalizeCorrelationPlan(SQueryPlan* pPlan) {
  int32_t                         code = TSDB_CODE_SUCCESS;
  SPlanFinalizeCorrelationContext cxt = {.code = TSDB_CODE_SUCCESS};
  SNode*                          pLevel = NULL;
  FOREACH(pLevel, pPlan->pSubplans) {
    SNode* pSubplanNode = NULL;
    FOREACH(pSubplanNode, ((SNodeListNode*)pLevel)->pNodeList) {
      planWalkPhysiCorrelationExprs(((SSubplan*)pSubplanNode)->pNode, planFinalizeCorrelationExpr, &cxt,
                                    &cxt.code);
      PLAN_ERR_JRET(cxt.code);
    }
  }
  return code;

_return:
  planError("%s failed since %s", __func__, tstrerror(code));
  return code;
}

static void planFillFileDurationNode(SLogicNode* pNode, int64_t durationMs) {
  if (NULL == pNode) {
    return;
  }
  /*
   * The server may replace an automatic structural candidate (TABLE on a single
   * input) with a duration-window split, so an auto descriptor needs the database
   * duration even when its planner candidate is not DURATION.
   */
  if (pNode->paraPlan.para.enabled &&
      (pNode->paraPlan.para.durationDimension || pNode->paraPlan.para.serverSelectDimension)) {
    pNode->paraPlan.para.fileDurationMs = durationMs;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    planFillFileDurationNode((SLogicNode*)pChild, durationMs);
  }
}

static void planFillFileDurationSubplan(SLogicSubplan* pSubplan, int64_t durationMs) {
  if (NULL == pSubplan) {
    return;
  }
  planFillFileDurationNode(pSubplan->pNode, durationMs);
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    planFillFileDurationSubplan((SLogicSubplan*)pChild, durationMs);
  }
}

static int32_t planBuildPhysiForUnit(SPlanQueryUnit* pUnit, SArray* pExecNodeList, bool logicPlanSplit) {
  planDebug("QID:0x%" PRIx64 ", stage4 physi start, queryRole:%s, origSubQIdx:%d",
            pUnit->pCtx->queryId, pUnit->isRoot ? "root" : "subquery", pUnit->origSubQIdx);
  int32_t code = TSDB_CODE_SUCCESS;
  if (!logicPlanSplit) {
    code = splitLogicPlan(pUnit->pCtx, pUnit->pLogicSubplan);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = postSplitOptimize(pUnit->pCtx, pUnit->pLogicSubplan);
  }
  /*
   * The scheduler decides from this whether the unit's fetch may be pipelined out of order.
   * Record it on the final logic tree here, because a plan without parallel analysis never
   * reaches planFinalizeTopLevelOutput (that runs inside the analysis stage only). Without
   * parallel execution the unit keeps the serial contract: one stream, blocks in issue order.
   */
  if (TSDB_CODE_SUCCESS == code && NULL != pUnit->pLogicSubplan) {
    pUnit->pLogicSubplan->keepResultOrder =
        !pUnit->pCtx->paraExecution || planResultKeepsStreamOrder(pUnit->pLogicSubplan->pNode);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = scaleOutLogicPlan(pUnit->pCtx, pUnit->pLogicSubplan, pUnit->pCorrelationCall != NULL, &pUnit->pLogicPlan);
  }
  if (TSDB_CODE_SUCCESS == code && pUnit->pCtx->daysPerFile > 0 && pUnit->pLogicPlan != NULL) {
    /*
     * Fill the scaled-out plan: scaleOutLogicPlan clones each subplan's node tree, so descriptors
     * written back to pLogicSubplan here would never reach the physical plan.
     * daysPerFile carries the database duration in minutes (see TSDB_DEFAULT_DAYS_PER_FILE).
     */
    int64_t durationMs = (int64_t)pUnit->pCtx->daysPerFile * 60 * 1000;
    SNode*  pTopSubplan = NULL;
    FOREACH(pTopSubplan, pUnit->pLogicPlan->pTopSubplans) {
      planFillFileDurationSubplan((SLogicSubplan*)pTopSubplan, durationMs);
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = createPhysiPlan(pUnit->pCtx, pUnit->pLogicPlan, &pUnit->pPhysiPlan, pExecNodeList);
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pUnit->pPhysiPlan) {
    pUnit->pPhysiPlan->costSignature = pUnit->pCtx->costSignature;
    pUnit->pPhysiPlan->planFingerprint = pUnit->pCtx->planFingerprint;
    pUnit->pPhysiPlan->dataEpoch = pUnit->pCtx->dataEpoch;
    pUnit->pPhysiPlan->paraExecution = pUnit->pCtx->paraExecution;
  }
  if (TSDB_CODE_SUCCESS == code && NULL != pUnit->pDependencies && NULL == pUnit->pCorrelationCall) {
    pUnit->pPhysiPlan->subqueryDepsKnown = true;
    pUnit->pPhysiPlan->pSubqueryDeps = pUnit->pDependencies;
    pUnit->pDependencies = NULL;
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = planFinalizeCorrelationPlan(pUnit->pPhysiPlan);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = validateQueryPlan(pUnit->pCtx, pUnit->pPhysiPlan);
  }
  if (TSDB_CODE_SUCCESS == code) {
    planDebug("QID:0x%" PRIx64 ", stage4 physi done, queryRole:%s, origSubQIdx:%d, physiSubplans:%d",
              pUnit->pCtx->queryId, pUnit->isRoot ? "root" : "subquery", pUnit->origSubQIdx,
              pUnit->pPhysiPlan ? pUnit->pPhysiPlan->numOfSubplans : -1);
  }
  return code;
}

static bool planIsSubquerySlotPassthrough(const SPhysiNode* node) {
  if (nodeType(node) != QUERY_NODE_PHYSICAL_PLAN_PROJECT) return false;
  const SProjectPhysiNode* proj = (const SProjectPhysiNode*)node;
  if (proj->timeAlignProject || proj->isUnionDedup || LIST_LENGTH(proj->pProjections) != 1) return false;
  SNode* expr = nodesListGetNode(proj->pProjections, 0);
  if (nodeType(expr) == QUERY_NODE_TARGET) {
    const STargetNode* target = (const STargetNode*)expr;
    if (target->slotId != 0 || !target->pExpr) return false;
    expr = target->pExpr;
  }
  return nodeType(expr) == QUERY_NODE_COLUMN && ((const SColumnNode*)expr)->slotId == 0;
}

// Every consumer of this group in the root must expose the same unmodified slot.
static bool planCheckSubqueryExchange(const SPhysiNode* node, int32_t groupId, bool transparent, bool* found) {
  if (!node) return false;
  transparent = transparent && !node->dynamicOp && !node->pConditions && !node->pLimit && !node->pSlimit;
  if (nodeType(node) == QUERY_NODE_PHYSICAL_PLAN_EXCHANGE) {
    const SExchangePhysiNode* exchange = (const SExchangePhysiNode*)node;
    if (groupId < exchange->srcStartGroupId || groupId > exchange->srcEndGroupId) return true;
    *found = true;
    return transparent && exchange->localBlockExchange;
  }
  transparent = transparent && planIsSubquerySlotPassthrough(node);
  SNode* child;
  FOREACH(child, node->pChildren) {
    if (!planCheckSubqueryExchange((SPhysiNode*)child, groupId, transparent, found)) return false;
  }
  return true;
}

static bool planIsStaticSubquerySource(const SPhysiNode* node) {
  if (!node || node->dynamicOp || nodeType(node) == QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN) return false;
  SNode* child;
  FOREACH(child, node->pChildren) {
    if (!planIsStaticSubquerySource((const SPhysiNode*)child)) return false;
  }
  return true;
}

// The parent exchange can be a bare transparent consumer while this producer still
// computes the slot. Local reduction is valid only for the unmodified column.
static bool planOutputsUnmodifiedSlot(const SPhysiNode* node) {
  if (!node || node->dynamicOp || node->pLimit || node->pSlimit) return false;
  if (nodeType(node) == QUERY_NODE_PHYSICAL_PLAN_PROJECT && !planIsSubquerySlotPassthrough(node)) return false;
  SNode* child;
  FOREACH(child, node->pChildren) {
    if (!planOutputsUnmodifiedSlot((const SPhysiNode*)child)) return false;
  }
  return true;
}

static void planMarkLocalSubquerySources(SQueryPlan* plan) {
  if (plan->subQType != E_SUB_QUERY_ROWNUM && !subqueryCanPreprocessColumn(plan->subQType)) return;
  if (!LIST_LENGTH(plan->pSubplans)) return;
  SNodeListNode* roots = (SNodeListNode*)nodesListGetNode(plan->pSubplans, 0);
  SNode* root;
  FOREACH(root, roots->pNodeList) {
    SSubplan* subplan = (SSubplan*)root;
    SNode* entry;
    FOREACH(entry, subplan->pChildren) {
      SSubplan* child = (SSubplan*)entry;
      bool found = false;
      if (child->localBlockExchange && LIST_LENGTH(child->pParents) == 1 && planIsStaticSubquerySource(child->pNode) &&
          planOutputsUnmodifiedSlot(child->pNode) &&
          planCheckSubqueryExchange(subplan->pNode, child->id.groupId, true, &found) && found) {
        child->localPreprocSubQType = plan->subQType;
      }
    }
  }
}

static void markStreamSubquerySubplans(SQueryPlan* plan, bool needsSerialFetch) {
  if (!needsSerialFetch) {
    SNode* level = NULL;
    FOREACH(level, plan->pSubplans) {
      SNode* node = NULL;
      FOREACH(node, ((SNodeListNode*)level)->pNodeList) {
        ((SSubplan*)node)->streamSubquery = true;
      }
    }
  }

  bool singleRow = plan->subQType == E_SUB_QUERY_SCALAR || plan->subQType == E_SUB_QUERY_ROW;
  if (singleRow && LIST_LENGTH(plan->pSubplans) > 0) {
    SNodeListNode* output = (SNodeListNode*)nodesListGetNode(plan->pSubplans, 0);
    if (LIST_LENGTH(output->pNodeList) == 1) {
      ((SSubplan*)nodesListGetNode(output->pNodeList, 0))->streamScalarSubquery = true;
    }
  }
}

static int32_t planAppendRetainedSubqueryPlans(SPlanSubqueryState* pState) {
  SQueryPlan* pRootPlan = pState->rootUnit.pPhysiPlan;
  for (int32_t i = 0; i < pState->numSubQueries; ++i) {
    SPlanQueryUnit* pUnit = pState->pSubqueryUnits[i];
    if (NULL == pUnit || NULL == pUnit->pLogicSubplan || pUnit->pLogicSubplan->pushedDown ||
        NULL != pUnit->pCorrelationCall) {
      continue;
    }
    pUnit->pPhysiPlan->subSql = nodesGetSubSql(pUnit->pAstRoot);
    pUnit->pPhysiPlan->costSignature = pUnit->pCtx->costSignature;
    pUnit->pPhysiPlan->planFingerprint = pUnit->pCtx->planFingerprint;
    pUnit->pPhysiPlan->dataEpoch = pUnit->pCtx->dataEpoch;
    nodesGetSubQType(pUnit->pAstRoot, (int32_t*)&pUnit->pPhysiPlan->subQType);
    planMarkLocalSubquerySources(pUnit->pPhysiPlan);
    if (pUnit->pCtx->streamCxt.isCalc) {
      markStreamSubquerySubplans(pUnit->pPhysiPlan, pUnit->streamSubqueryNeedsSerialFetch);
    }
    int32_t code = nodesListMakeStrictAppend(&pRootPlan->pChildren, (SNode*)pUnit->pPhysiPlan);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    pRootPlan->numOfSubplans += pUnit->pPhysiPlan->numOfSubplans;
    planDebug("QID:0x%" PRIx64 ", stage4 attach retained subquery plan, origSubQIdx:%d, newSubQIdx:%d, subplans:%d",
              pState->rootUnit.pCtx->queryId, pUnit->origSubQIdx, pUnit->finalSubQIdx,
              pUnit->pPhysiPlan->numOfSubplans);
    pUnit->pPhysiPlan = NULL;
  }
  return TSDB_CODE_SUCCESS;
}

static EDealRes planFindDeferredQueryTime(SNode* pNode, void* pContext) {
  if (QUERY_NODE_VALUE == nodeType(pNode) &&
      (((SValueNode*)pNode)->flag & VALUE_FLAG_DEFERRED_QUERY_TIME)) {
    *(bool*)pContext = true;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

static int32_t planAppendTimeRangeInit(SCorrelationTemplateNode* pTemplate, const SSelectStmt* pSelect,
                                       const SSubplanId* pSubplanId, const SPhysiNode* pNode,
                                       bool interpRange) {
  int32_t                        code = TSDB_CODE_SUCCESS;
  int32_t                        lino = 0;
  SCorrelationTimeRangeInitNode* pInit = NULL;
  const SNode*                   pRangeExpr = interpRange ? pSelect->pRange : pSelect->pWhere;
  QUERY_CHECK_NULL(pRangeExpr, code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  QUERY_CHECK_NULL(pNode->pOutputDataBlockDesc, code, lino, _return, TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_CORRELATION_TIME_RANGE_INIT, (SNode**)&pInit));
  pInit->scopeId = pTemplate->scopeId;
  pInit->precision = pSelect->precision;
  pInit->interpRange = interpRange;
  pInit->allowNoTimeRange = !interpRange && pSelect->deferredFillAllowNoTimeRange;
  pInit->targetSubplanId = *pSubplanId;
  pInit->targetBlockId = pNode->pOutputDataBlockDesc->dataBlockId;
  pInit->targetNodeType = nodeType((const SNode*)pNode);
  PLAN_ERR_JRET(nodesCloneNode(pRangeExpr, &pInit->pRangeExpr));
  code = nodesListMakeStrictAppend(&pTemplate->pTimeRangeInit, (SNode*)pInit);
  pInit = NULL;  // consumed or destroyed by StrictAppend
  PLAN_ERR_JRET(code);
  return code;

_return:
  planError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
  nodesDestroyNode((SNode*)pInit);
  return code;
}

static int32_t planCollectTimeRangeInitTargets(SCorrelationTemplateNode* pTemplate,
                                                const SSelectStmt* pSelect, const SSubplanId* pSubplanId,
                                                const SPhysiNode* pNode) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (NULL == pNode) {
    return code;
  }
  bool interpRange = false;
  bool needsInit = false;
  switch (nodeType((const SNode*)pNode)) {
    case QUERY_NODE_PHYSICAL_PLAN_PROJECT:
      if (pSelect->timeRangeParamDependent) {
        nodesWalkExprs(((SProjectPhysiNode*)pNode)->pProjections, planFindDeferredQueryTime, &needsInit);
      }
      break;
    case QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL:
    case QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL:
    case QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL:
      needsInit = pSelect->timeRangeParamDependent;
      break;
    case QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC:
      interpRange = true;
      needsInit = pSelect->interpRangeParamDependent;
      break;
    case QUERY_NODE_PHYSICAL_PLAN_FILL:
      interpRange = pSelect->hasInterpFunc;
      needsInit = interpRange ? pSelect->interpRangeParamDependent : pSelect->timeRangeParamDependent;
      break;
    default:
      break;
  }
  if (needsInit) {
    PLAN_ERR_JRET(planAppendTimeRangeInit(pTemplate, pSelect, pSubplanId, pNode, interpRange));
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    PLAN_ERR_JRET(planCollectTimeRangeInitTargets(pTemplate, pSelect, pSubplanId,
                                                  (const SPhysiNode*)pChild));
  }
  return code;

_return:
  planError("%s failed since %s", __func__, tstrerror(code));
  return code;
}

static int32_t planAttachTimeRangeInit(SCorrelationTemplateNode* pTemplate, const SPlanQueryUnit* pUnit) {
  int32_t code = TSDB_CODE_SUCCESS;
  if (QUERY_NODE_SELECT_STMT != nodeType(pUnit->pAstRoot)) {
    return code;
  }
  const SSelectStmt* pSelect = (const SSelectStmt*)pUnit->pAstRoot;
  if (!pSelect->timeRangeParamDependent && !pSelect->interpRangeParamDependent) {
    return code;
  }
  SNode* pLevel = NULL;
  FOREACH(pLevel, pUnit->pPhysiPlan->pSubplans) {
    SNode* pSubplanNode = NULL;
    FOREACH(pSubplanNode, ((SNodeListNode*)pLevel)->pNodeList) {
      const SSubplan* pSubplan = (const SSubplan*)pSubplanNode;
      PLAN_ERR_JRET(planCollectTimeRangeInitTargets(pTemplate, pSelect, &pSubplan->id, pSubplan->pNode));
    }
  }
  return code;

_return:
  planError("%s failed since %s", __func__, tstrerror(code));
  return code;
}

static int32_t planCreateCorrelationTemplate(SPlanQueryUnit* pUnit, SCorrelationTemplateNode** ppTemplate) {
  int32_t                        code = TSDB_CODE_SUCCESS;
  SCorrelationTemplateNode*      pTemplate = NULL;
  const SCorrelatedSubqueryNode* pCall = pUnit->pCorrelationCall;

  PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_CORRELATION_TEMPLATE, (SNode**)&pTemplate));
  pTemplate->templateId = pUnit->origSubQIdx;
  pTemplate->scopeId = pCall->scopeId;
  pTemplate->resultType = pCall->node.resType;
  const char* pResultName = pCall->node.aliasName;
  if ('\0' == pResultName[0]) {
    snprintf(pTemplate->resultName, sizeof(pTemplate->resultName), "#correlation_result_%d", pTemplate->templateId);
  } else {
    tstrncpy(pTemplate->resultName, pResultName, sizeof(pTemplate->resultName));
  }

  SNode* pBindingNode = NULL;
  FOREACH(pBindingNode, pCall->pParamBindings) {
    const SCorrelationParamBindingNode* pBinding = (const SCorrelationParamBindingNode*)pBindingNode;
    SCorrelationParamNode* pParam = NULL;
    PLAN_ERR_JRET(nodesMakeNode(QUERY_NODE_CORRELATION_PARAM, (SNode**)&pParam));
    pParam->paramId = pBinding->paramId;
    pParam->node.resType = pBinding->dataType;
    code = nodesListMakeStrictAppend(&pTemplate->pParams, (SNode*)pParam);
    if (TSDB_CODE_SUCCESS != code) {
      PLAN_ERR_JRET(code);
    }
  }

  PLAN_ERR_JRET(planAttachTimeRangeInit(pTemplate, pUnit));
  if (NULL != pUnit->pPhysiPlan->pPostPlan) {
    PLAN_ERR_JRET(TSDB_CODE_QRY_INVALID_CORRELATION_NODE);
  }
  SNode* pLevel = NULL;
  FOREACH(pLevel, pUnit->pPhysiPlan->pSubplans) {
    SNode* pSubplan = NULL;
    FOREACH(pSubplan, ((SNodeListNode*)pLevel)->pNodeList) {
      ((SSubplan*)pSubplan)->requiresAncestorContext = true;
    }
  }
  pUnit->pPhysiPlan->subSql = nodesGetSubSql(pUnit->pAstRoot);
  pUnit->pPhysiPlan->costSignature = pUnit->pCtx->costSignature;
  pUnit->pPhysiPlan->planFingerprint = pUnit->pCtx->planFingerprint;
  pUnit->pPhysiPlan->dataEpoch = pUnit->pCtx->dataEpoch;
  nodesGetSubQType(pUnit->pAstRoot, (int32_t*)&pUnit->pPhysiPlan->subQType);
  PLAN_ERR_JRET(nodesNodeToMsg((SNode*)pUnit->pPhysiPlan, &pTemplate->pPlan, &pTemplate->planLen));
  *ppTemplate = pTemplate;
  return code;

_return:
  planError("%s failed since %s", __func__, tstrerror(code));
  nodesDestroyNode((SNode*)pTemplate);
  return code;
}

typedef struct SPlanFindCorrelationCallContext {
  int32_t templateId;
  bool    found;
} SPlanFindCorrelationCallContext;

static EDealRes planFindCorrelationCall(SNode* pNode, void* pContext) {
  if (QUERY_NODE_CORRELATED_SUBQUERY != nodeType(pNode)) {
    return DEAL_RES_CONTINUE;
  }
  SPlanFindCorrelationCallContext* pCxt = pContext;
  if (((SCorrelatedSubqueryNode*)pNode)->templateId == pCxt->templateId) {
    pCxt->found = true;
  }
  return DEAL_RES_IGNORE_CHILD;
}

static bool planPhysiPlanHasCorrelationCall(const SQueryPlan* pPlan, int32_t templateId) {
  SPlanFindCorrelationCallContext cxt = {.templateId = templateId};
  int32_t                         code = TSDB_CODE_SUCCESS;
  SNode*                          pLevel = NULL;
  FOREACH(pLevel, pPlan->pSubplans) {
    SNode* pSubplanNode = NULL;
    FOREACH(pSubplanNode, ((SNodeListNode*)pLevel)->pNodeList) {
      planWalkPhysiCorrelationExprs(((SSubplan*)pSubplanNode)->pNode, planFindCorrelationCall, &cxt, &code);
      if (cxt.found) {
        return true;
      }
    }
  }
  return false;
}

// A runtime template receives its caller's endpoint array, including sources
// used only by nested templates. Attribute those reads to the scheduled job.
static int32_t planAddTemplateDependencies(SPlanSubqueryState* pState, SPlanQueryUnit* pOwner, SNodeList* pTemplates) {
  SArray* deps = pOwner->pPhysiPlan->pSubqueryDeps;
  SNode* node = NULL;
  FOREACH(node, pTemplates) {
    SCorrelationTemplateNode* tpl = (SCorrelationTemplateNode*)node;
    SArray* reads = pState->pSubqueryUnits[tpl->templateId]->pDependencies;
    for (int32_t i = 0; i < taosArrayGetSize(reads); ++i) {
      int32_t idx = *(int32_t*)taosArrayGet(reads, i);
      if (!pOwner->isRoot && idx >= pOwner->finalSubQIdx) return TSDB_CODE_PLAN_INTERNAL_ERROR;
      PLAN_ERR_RET(planAddSubqueryDependency(deps, idx));
    }
    PLAN_ERR_RET(planAddTemplateDependencies(pState, pOwner, tpl->pNestedTemplates));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t planAppendCorrelationTemplates(SPlanSubqueryState* pState) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;
  int32_t numTemplates = 0;
  for (int32_t i = 0; i < pState->numSubQueries; ++i) {
    SPlanQueryUnit* pUnit = pState->pSubqueryUnits[i];
    if (NULL != pUnit && NULL != pUnit->pCorrelationCall && NULL != pUnit->pPhysiPlan) {
      ++numTemplates;
    }
  }
  if (0 == numTemplates) {
    return code;
  }

  SCorrelationTemplateNode** pTemplates = taosMemoryCalloc((size_t)pState->numSubQueries, sizeof(*pTemplates));
  uint8_t* pOwned = taosMemoryCalloc((size_t)pState->numSubQueries, sizeof(*pOwned));
  QUERY_CHECK_NULL(pTemplates, code, lino, _return, terrno);
  QUERY_CHECK_NULL(pOwned, code, lino, _return, terrno);

  for (int32_t i = 0; i < pState->numSubQueries; ++i) {
    SPlanQueryUnit* pUnit = pState->pSubqueryUnits[i];
    if (NULL == pUnit || NULL == pUnit->pCorrelationCall || NULL == pUnit->pPhysiPlan) {
      continue;
    }
    PLAN_ERR_JRET(planCreateCorrelationTemplate(pUnit, &pTemplates[i]));
    nodesDestroyNode((SNode*)pUnit->pPhysiPlan);
    pUnit->pPhysiPlan = NULL;
  }

  for (int32_t i = 0; i < pState->numSubQueries; ++i) {
    if (NULL == pTemplates[i]) {
      continue;
    }
    const SCorrelatedSubqueryNode* pCall = pState->pCorrelationCalls[i];
    SNodeList** ppList = &pState->rootUnit.pPhysiPlan->pCorrelationTemplates;
    for (int32_t j = 0; j < pState->numSubQueries; ++j) {
      if (j != i && NULL != pTemplates[j] && pTemplates[j]->scopeId == pCall->parentScopeId) {
        ppList = &pTemplates[j]->pNestedTemplates;
        break;
      }
    }
    if (ppList == &pState->rootUnit.pPhysiPlan->pCorrelationTemplates) {
      for (int32_t j = 0; j < pState->numSubQueries; ++j) {
        SPlanQueryUnit* pUnit = pState->pSubqueryUnits[j];
        if (NULL == pUnit || NULL != pUnit->pCorrelationCall || NULL == pUnit->pPhysiPlan) {
          continue;
        }
        if (planPhysiPlanHasCorrelationCall(pUnit->pPhysiPlan, i)) {
          ppList = &pUnit->pPhysiPlan->pCorrelationTemplates;
          break;
        }
      }
    }
    code = nodesListMakeStrictAppend(ppList, (SNode*)pTemplates[i]);
    pTemplates[i] = NULL;  // consumed or destroyed by StrictAppend
    PLAN_ERR_JRET(code);
    pOwned[i] = 1;
  }
  if (pState->concurrentSubqueries) {
    for (int32_t i = -1; i < pState->numSubQueries; ++i) {
      SPlanQueryUnit* owner = i < 0 ? &pState->rootUnit : pState->pSubqueryUnits[i];
      if (owner && owner->pPhysiPlan) {
        PLAN_ERR_JRET(planAddTemplateDependencies(pState, owner, owner->pPhysiPlan->pCorrelationTemplates));
      }
    }
  }

_return:
  if (TSDB_CODE_SUCCESS != code) {
    if (lino > 0) {
      planError("%s failed at line %d since %s", __func__, lino, tstrerror(code));
    } else {
      planError("%s failed since %s", __func__, tstrerror(code));
    }
    if (NULL != pTemplates) {
      for (int32_t i = 0; i < pState->numSubQueries; ++i) {
        if (NULL != pTemplates[i] && (NULL == pOwned || !pOwned[i])) {
          nodesDestroyNode((SNode*)pTemplates[i]);
        }
      }
    }
  }
  taosMemoryFree(pOwned);
  taosMemoryFree(pTemplates);
  return code;
}

#define PLAN_FP_SEED  1469598103934665603ULL
#define PLAN_FP_PRIME 1099511628211ULL

static uint64_t planFingerprintMix(uint64_t h, uint64_t value) {
  for (int32_t i = 0; i < 8; ++i) {
    h ^= (value >> (i * 8)) & 0xFFULL;
    h *= PLAN_FP_PRIME;
  }
  return h;
}

/*
 * Canonical shape of one logic node: operator type, child count, output column count, then the
 * children in order. Costs, ordinals and parallel descriptors are deliberately excluded so the
 * fingerprint describes what the query is, not how this run chose to execute it.
 */
static uint64_t planFingerprintLogicNode(const SLogicNode* pNode, uint64_t h) {
  if (NULL == pNode) {
    return h;
  }
  h = planFingerprintMix(h, (uint64_t)nodeType((const SNode*)pNode));
  h = planFingerprintMix(h, (uint64_t)LIST_LENGTH(pNode->pChildren));
  h = planFingerprintMix(h, (uint64_t)LIST_LENGTH(pNode->pTargets));
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    h = planFingerprintLogicNode((const SLogicNode*)pChild, h);
  }
  return h;
}

static uint64_t planFingerprintLogicSubplan(const SLogicSubplan* pSubplan, uint64_t h) {
  if (NULL == pSubplan) {
    return h;
  }
  h = planFingerprintMix(h, (uint64_t)pSubplan->subplanType);
  h = planFingerprintLogicNode(pSubplan->pNode, h);
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    h = planFingerprintLogicSubplan((const SLogicSubplan*)pChild, h);
  }
  return h;
}

static uint64_t planFingerprintQueryState(const SPlanSubqueryState* pState) {
  uint64_t h = PLAN_FP_SEED;
  if (NULL == pState) {
    return h;
  }
  h = planFingerprintLogicSubplan(pState->rootUnit.pLogicSubplan, h);
  for (int32_t i = 0; i < pState->numSubQueries; ++i) {
    SPlanQueryUnit* pUnit = pState->pSubqueryUnits[i];
    if (NULL == pUnit || NULL == pUnit->pLogicSubplan || pUnit->pLogicSubplan->pushedDown) {
      continue;
    }
    h = planFingerprintLogicSubplan(pUnit->pLogicSubplan, h);
  }
  return h;
}

static EDealRes keepNestedScalarTemplate(SNode* node, void* arg) {
  if (nodeType(node) == QUERY_NODE_CORRELATED_SUBQUERY) {
    SPlanRemoteMarkCtx* mark = arg;
    SPlanQueryUnit* unit = planGetQueryUnitImpl(mark->pCxt, ((SCorrelatedSubqueryNode*)node)->templateId);
    if (unit) unit->canDecorrelate = false;
    return DEAL_RES_IGNORE_CHILD;
  }
  return DEAL_RES_CONTINUE;
}

static int32_t planDecorrelateQueryUnits(SPlanContext* ctx, SPlanSubqueryState* state) {
  if (state->numSubQueries == 0 || !state->rootUnit.canDecorrelate || ctx->topicQuery || ctx->rSmaQuery ||
      ctx->streamCxt.isCalc || ctx->streamCxt.isTrigger || ctx->streamCxt.isVtableCalc ||
      (nodeType(ctx->pAstRoot) != QUERY_NODE_SELECT_STMT && nodeType(ctx->pAstRoot) != QUERY_NODE_EXPLAIN_STMT))
    return TSDB_CODE_SUCCESS;

  bool hasCandidate = false;
  for (int32_t i = 0; i < state->numSubQueries; ++i) {
    SPlanQueryUnit* unit = state->pSubqueryUnits[i];
    if (unit && unit->canDecorrelate && unit->pCorrelationCall) {
      hasCandidate = true;
      break;
    }
  }
  if (!hasCandidate) return TSDB_CODE_SUCCESS;

  // Other units keep their own evaluation scope. A template referenced by
  // any of them must still be available when physical plans are attached.
  SPlanRemoteMarkCtx mark = {.pCxt = ctx};
  for (int32_t i = 0; i < state->numSubQueries; ++i) {
    SPlanQueryUnit* unit = state->pSubqueryUnits[i];
    if (unit && unit->pLogicSubplan) {
      planWalkLogicTreeForMark(unit->pLogicSubplan->pNode, keepNestedScalarTemplate, &mark);
    }
  }

  // Filter the joined rows before adding any projection cardinality checks.
  for (int32_t stage = 0; stage < 2; ++stage) {
    for (int32_t i = 0; i < state->numSubQueries; ++i) {
      SPlanQueryUnit* unit = state->pSubqueryUnits[i];
      if (unit && unit->canDecorrelate && unit->pCorrelationCall && !unit->pLogicSubplan->pushedDown) {
        PLAN_ERR_RET(planDecorrelateScalar(ctx, state->rootUnit.pLogicSubplan, unit->pLogicSubplan,
                                           unit->pCorrelationCall, state->numSubQueries == 1, stage == 0));
      }
    }
  }
  return TSDB_CODE_SUCCESS;
}


/*
 * COUNT(*) over a join needs only the number of rows the join would produce. The rewrite marks
 * the join count-only (the executor then emits one BIGINT row holding that number) and turns the
 * aggregate into SUM(join count), preserving the original function alias and result type. It runs
 * after logical optimization so the ordinary column-pruning rules have already settled the join's
 * targets, and before the parallel analysis so the partial/final aggregate pair is built from the
 * rewritten SUM.
 */
static bool planIsCountStarAggFunc(const SFunctionNode* pFunc) {
  if (NULL == pFunc || FUNCTION_TYPE_COUNT != pFunc->funcType || pFunc->isDistinct) {
    return false;
  }
  if (pFunc->isCountStar) {
    // COUNT(*) / COUNT(<non-NULL constant>) already rewritten to count(ts) by the parser.
    return true;
  }
  if (NULL == pFunc->pParameterList || 1 != LIST_LENGTH(pFunc->pParameterList)) {
    return false;
  }
  SNode* pParam = nodesListGetNode(pFunc->pParameterList, 0);
  if (NULL == pParam) {
    return false;
  }
  if (QUERY_NODE_COLUMN == nodeType(pParam)) {
    return 0 == strcmp(((const SColumnNode*)pParam)->colName, "*");
  }
  if (QUERY_NODE_VALUE == nodeType(pParam)) {
    return !((const SValueNode*)pParam)->isNull;
  }
  return false;
}

static bool planAggEligibleForJoinCount(const SAggLogicNode* pAgg) {
  if (NULL == pAgg || pAgg->partialAgg || NULL != pAgg->pTsmaSubplans) {
    return false;
  }
  if (NULL != pAgg->pGroupKeys && LIST_LENGTH(pAgg->pGroupKeys) > 0) {
    return false;
  }
  if (NULL != pAgg->node.pConditions) {
    return false;
  }
  if (pAgg->hasLastRow || pAgg->hasLast || pAgg->hasTimeLineFunc || pAgg->onlyHasKeepOrderFunc) {
    return false;
  }
  if (NULL == pAgg->pAggFuncs || 1 != LIST_LENGTH(pAgg->pAggFuncs)) {
    return false;
  }
  // The output targets mirror the aggregate functions; anything else above the join would need
  // columns the count-only join no longer produces.
  if (NULL == pAgg->node.pTargets || 1 != LIST_LENGTH(pAgg->node.pTargets)) {
    return false;
  }
  SNode* pFuncNode = nodesListGetNode(pAgg->pAggFuncs, 0);
  if (NULL == pFuncNode || QUERY_NODE_FUNCTION != nodeType(pFuncNode)) {
    return false;
  }
  return planIsCountStarAggFunc((const SFunctionNode*)pFuncNode);
}

/*
 * True when the join sits directly under a global COUNT(*) aggregate that the count-only
 * rewrite will accept. The hash algorithm is selected for the ts-count shape during logical
 * optimization, before the rewrite runs, so the choice is gated on this prospective aggregate
 * instead of pJoin->countOnly.
 */
bool planJoinParentAggCountsRows(const SJoinLogicNode* pJoin) {
  if (NULL == pJoin || NULL == pJoin->node.pParent ||
      QUERY_NODE_LOGIC_PLAN_AGG != nodeType((const SNode*)pJoin->node.pParent)) {
    return false;
  }
  return planAggEligibleForJoinCount((const SAggLogicNode*)pJoin->node.pParent);
}

static bool planJoinEligibleForCountOnly(const SJoinLogicNode* pJoin) {
  if (NULL == pJoin) {
    return false;
  }
  // The hash-join table also lists the ordinary join types; ASOF/WINDOW are merge-only and keep
  // their row-producing semantics.
  /*
   * An INNER ASOF join emits one row per matched left row, so COUNT(*) over it is a row count
   * like any other inner join's. The ASOF physical is merge-only, which is why it is absent
   * from the hash-join table checked here.
   */
  bool asofInner = JOIN_STYPE_ASOF == pJoin->subType && JOIN_TYPE_INNER == pJoin->joinType;
  if (!asofInner && !nodesIsValidPhysiJoin(QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN, pJoin->joinType, pJoin->subType)) {
    return false;
  }
  if (NULL != pJoin->node.pLimit || NULL != pJoin->node.pSlimit) {
    return false;
  }
  if (pJoin->multiGroupJoin || pJoin->grpJoin || pJoin->scalarSubqueryJoin || pJoin->isLowLevelJoin) {
    return false;
  }
  return true;
}

static int32_t planCreateJoinCountSumFunc(const SFunctionNode* pCount, SFunctionNode** ppSum);

int32_t planRewriteAggOverJoinCountOnly(SAggLogicNode* pAgg, SJoinLogicNode* pJoin, bool* pRewritten) {
  if (NULL != pRewritten) {
    *pRewritten = false;
  }
  if (NULL == pAgg || NULL == pJoin) {
    return TSDB_CODE_SUCCESS;
  }
  if (!planAggEligibleForJoinCount(pAgg) || !planJoinEligibleForCountOnly(pJoin)) {
    return TSDB_CODE_SUCCESS;
  }
  SFunctionNode* pCount = (SFunctionNode*)nodesListGetNode(pAgg->pAggFuncs, 0);
  SFunctionNode* pSum = NULL;
  int32_t        code = planCreateJoinCountSumFunc(pCount, &pSum);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  SNodeList* pNewFuncs = NULL;
  code = nodesListMakeStrictAppend(&pNewFuncs, (SNode*)pSum);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  nodesDestroyList(pAgg->pAggFuncs);
  pAgg->pAggFuncs = pNewFuncs;
  pJoin->countOnly = true;
  if (NULL != pRewritten) {
    *pRewritten = true;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t planCreateJoinCountSumFunc(const SFunctionNode* pCount, SFunctionNode** ppSum) {
  SFunctionNode* pSum = NULL;
  SColumnNode*   pCol = NULL;
  int32_t        code = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&pSum);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  tstrncpy(pSum->functionName, "sum", TSDB_FUNC_NAME_LEN);

  code = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pSum);
    return code;
  }
  tstrncpy(pCol->colName, PLAN_JOIN_COUNT_COL_NAME, TSDB_COL_NAME_LEN);
  tstrncpy(pCol->node.aliasName, PLAN_JOIN_COUNT_COL_NAME, TSDB_COL_NAME_LEN);
  pCol->colType = COLUMN_TYPE_COLUMN;
  pCol->dataBlockId = -1;
  pCol->slotId = -1;
  pCol->node.resType.type = TSDB_DATA_TYPE_BIGINT;
  pCol->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;

  code = nodesListMakeStrictAppend(&pSum->pParameterList, (SNode*)pCol);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pSum);
    return code;
  }
  code = fmGetFuncInfo(pSum, NULL, 0);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pSum);
    return code;
  }
  // The aggregate's output target was created from the COUNT function; keep its name so the
  // physical output descriptor and every consumer above the aggregate stay unchanged.
  tstrncpy(pSum->node.aliasName, pCount->node.aliasName, TSDB_COL_NAME_LEN);
  tstrncpy(pSum->node.userAlias, pCount->node.userAlias, TSDB_COL_NAME_LEN);
  *ppSum = pSum;
  return TSDB_CODE_SUCCESS;
}

static int32_t planRewriteJoinCountOnlyNode(SLogicNode* pNode) {
  if (NULL == pNode) {
    return TSDB_CODE_SUCCESS;
  }

  if (QUERY_NODE_LOGIC_PLAN_AGG == nodeType((SNode*)pNode)) {
    SAggLogicNode* pAgg = (SAggLogicNode*)pNode;
    if (planAggEligibleForJoinCount(pAgg) && 1 == LIST_LENGTH(pAgg->node.pChildren)) {
      SLogicNode* pChild = (SLogicNode*)nodesListGetNode(pAgg->node.pChildren, 0);
      if (NULL != pChild && QUERY_NODE_LOGIC_PLAN_JOIN == nodeType((SNode*)pChild)) {
        SJoinLogicNode* pJoin = (SJoinLogicNode*)pChild;
        if (planJoinEligibleForCountOnly(pJoin)) {
          SFunctionNode* pCount = (SFunctionNode*)nodesListGetNode(pAgg->pAggFuncs, 0);
          SFunctionNode* pSum = NULL;
          int32_t        code = planCreateJoinCountSumFunc(pCount, &pSum);
          if (TSDB_CODE_SUCCESS != code) {
            return code;
          }
          SNodeList* pNewFuncs = NULL;
          code = nodesListMakeStrictAppend(&pNewFuncs, (SNode*)pSum);
          if (TSDB_CODE_SUCCESS != code) {
            return code;
          }
          nodesDestroyList(pAgg->pAggFuncs);
          pAgg->pAggFuncs = pNewFuncs;
          pJoin->countOnly = true;
          planDebug("count-only join: aggregate rewritten to sum(%s), join:%p type:%d/%d", PLAN_JOIN_COUNT_COL_NAME,
                    pJoin, (int)pJoin->joinType, (int)pJoin->subType);
        }
      }
    }
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    int32_t code = planRewriteJoinCountOnlyNode((SLogicNode*)pChild);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t planRewriteJoinCountOnlySubplan(SLogicSubplan* pSubplan) {
  if (NULL == pSubplan) {
    return TSDB_CODE_SUCCESS;
  }
  PLAN_ERR_RET(planRewriteJoinCountOnlyNode(pSubplan->pNode));
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    PLAN_ERR_RET(planRewriteJoinCountOnlySubplan((SLogicSubplan*)pChild));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t planRewriteJoinCountOnly(SPlanSubqueryState* pState) {
  PLAN_ERR_RET(planRewriteJoinCountOnlySubplan(pState->rootUnit.pLogicSubplan));
  for (int32_t i = 0; i < pState->numSubQueries; ++i) {
    SPlanQueryUnit* pUnit = pState->pSubqueryUnits[i];
    if (NULL == pUnit || NULL == pUnit->pLogicSubplan || pUnit->pLogicSubplan->pushedDown) {
      continue;
    }
    PLAN_ERR_RET(planRewriteJoinCountOnlySubplan(pUnit->pLogicSubplan));
  }
  return TSDB_CODE_SUCCESS;
}

/*
 * A LEFT ASOF join emits exactly one output row per left row: it either finds the one match
 * (nearest timestamp) or emits the left row null-extended. The ON clause only decides what the
 * match looks like, never whether the left row survives, so COUNT(*) over such a join is simply
 * the number of left rows. Dropping the join for that shape avoids running the entire matching
 * pipeline only to count its rows, and the remaining plain count over the left input runs
 * through the ordinary parallel aggregate path.
 *
 * LEFT WINDOW joins are excluded: their aggregates are evaluated per left row (the join emits
 * the window-aggregated columns, one row per left row with per-row values), so a COUNT over one
 * is not the left input's cardinality.
 */

/*
 * ASOF count proofs assume the join input exposes the complete scan row set unchanged. Only a
 * direct native scan guarantees that: LIMIT/SLIMIT on an intervening Project/Sort would truncate
 * the rows while leaving the underlying scan unlimited, and other operators can filter, combine
 * or rewrite rows/timestamps. Keep the proof conservative by requiring the input itself to be
 * the scan.
 */
static const SScanLogicNode* planJoinAsofProofScan(const SLogicNode* pInput) {
  if (NULL == pInput || QUERY_NODE_LOGIC_PLAN_SCAN != nodeType((const SNode*)pInput)) {
    return NULL;
  }
  const SScanLogicNode* pScan = (const SScanLogicNode*)pInput;
  if (pScan->virtualStableScan || SCAN_TYPE_EXTERNAL == pScan->scanType) {
    return NULL;
  }
  if (NULL != pScan->node.pLimit || NULL != pScan->node.pSlimit) {
    return NULL;
  }
  return pScan;
}

/*
 * A filter on the right primary timestamp that keeps every probe row's self-match: the
 * condition is a conjunction of upper bounds b.ts < v / b.ts <= v and the left scan already
 * guarantees every probe timestamp is below the bound. A backward ASOF join on the same
 * sub-table then matches every probe row to itself (same timestamp), the matched row passes
 * the filter, and COUNT(*) is the probe scan's row count.
 */
static bool planRightTsUpperBoundCond(const SNode* pCond, SSHashObj* pRightAliases,
                                      const SScanLogicNode* pLeft, bool* pOk) {
  *pOk = false;
  if (NULL == pCond) {
    *pOk = true;
    return true;
  }
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(pCond)) {
    const SLogicConditionNode* pLogic = (const SLogicConditionNode*)pCond;
    if (LOGIC_COND_TYPE_AND != pLogic->condType) {
      return false;
    }
    const SNode* pChild = NULL;
    FOREACH(pChild, pLogic->pParameterList) {
      if (!planRightTsUpperBoundCond(pChild, pRightAliases, pLeft, pOk)) {
        return false;
      }
      if (!*pOk) {
        return false;
      }
    }
    *pOk = true;
    return true;
  }
  if (QUERY_NODE_OPERATOR != nodeType(pCond)) {
    return false;
  }
  const SOperatorNode* pOp = (const SOperatorNode*)pCond;
  const SNode* pColSide = pOp->pLeft;
  const SNode* pValSide = pOp->pRight;
  EOperatorType op = pOp->opType;
  if (QUERY_NODE_COLUMN == nodeType(pValSide) && QUERY_NODE_VALUE == nodeType(pColSide)) {
    const SNode* tmp = pColSide;
    pColSide = pValSide;
    pValSide = tmp;
    if (OP_TYPE_LOWER_THAN == op) op = OP_TYPE_GREATER_THAN;
    else if (OP_TYPE_LOWER_EQUAL == op) op = OP_TYPE_GREATER_EQUAL;
    else if (OP_TYPE_GREATER_THAN == op) op = OP_TYPE_LOWER_THAN;
    else if (OP_TYPE_GREATER_EQUAL == op) op = OP_TYPE_LOWER_EQUAL;
  }
  if (QUERY_NODE_COLUMN != nodeType(pColSide) || QUERY_NODE_VALUE != nodeType(pValSide)) {
    return false;
  }
  const SColumnNode* pCol = (const SColumnNode*)pColSide;
  if (PRIMARYKEY_TIMESTAMP_COL_ID != pCol->colId || '\0' == pCol->tableAlias[0] ||
      NULL == tSimpleHashGet(pRightAliases, pCol->tableAlias, strlen(pCol->tableAlias))) {
    return false;
  }
  const SValueNode* pVal = (const SValueNode*)pValSide;
  if (pVal->isNull) {
    return false;
  }
  int64_t bound = pVal->datum.i;
  if (INT64_MAX == pLeft->scanRange.ekey) {
    return false;
  }
  if (OP_TYPE_LOWER_THAN == op) {
    if (pLeft->scanRange.ekey >= bound) {
      return false;
    }
  } else if (OP_TYPE_LOWER_EQUAL == op) {
    if (pLeft->scanRange.ekey > bound) {
      return false;
    }
  } else {
    return false;
  }
  *pOk = true;
  return true;
}

static bool planJoinAsOfKeyIncludesEquality(const SJoinLogicNode* pJoin);

static bool planCanDropFilteredLeftAsOfJoinForCount(const SAggLogicNode* pAgg, const SJoinLogicNode* pJoin) {
  if (NULL == pAgg || NULL == pJoin || JOIN_TYPE_LEFT != pJoin->joinType || JOIN_STYPE_ASOF != pJoin->subType) {
    return false;
  }
  if (!planAggEligibleForJoinCount(pAgg) || NULL != pAgg->node.pConditions) {
    return false;
  }
  if (NULL != pJoin->node.pLimit || NULL != pJoin->node.pSlimit || NULL != pJoin->pJLimit) {
    return false;
  }
  if (pJoin->multiGroupJoin || pJoin->grpJoin || pJoin->scalarSubqueryJoin || pJoin->isLowLevelJoin ||
      2 != LIST_LENGTH(pJoin->node.pChildren)) {
    return false;
  }
  if (!planJoinAsOfKeyIncludesEquality(pJoin) || !planJoinAsOfKeyIsPlainPrimaryTs(pJoin->pPrimKeyEqCond)) {
    return false;
  }
  if (!planJoinEqKeyIsSameColumnPair(pJoin->pFullOnCond) ||
      !planJoinEqKeyIsSameColumnPair(pJoin->pColEqCond) ||
      !planJoinEqKeyIsSameColumnPair(pJoin->pTagEqCond)) {
    return false;
  }
  if (NULL != pJoin->pColOnCond || NULL != pJoin->pTagOnCond || NULL != pJoin->pLeftOnCond ||
      NULL != pJoin->pRightOnCond) {
    return false;
  }
  const SScanLogicNode* pLeft =
      planJoinAsofProofScan((const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 0));
  const SScanLogicNode* pRight =
      planJoinAsofProofScan((const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 1));
  if (NULL == pLeft || NULL == pRight) {
    return false;
  }
  if ((TSDB_NORMAL_TABLE != pLeft->tableType && TSDB_CHILD_TABLE != pLeft->tableType) ||
      pLeft->tableType != pRight->tableType || 0 == pLeft->tableId || pLeft->tableId != pRight->tableId ||
      pLeft->tableHasPk || pRight->tableHasPk || NULL != pLeft->pAlignCols || NULL != pRight->pAlignCols) {
    return false;
  }
  if (pLeft->scanRange.skey != pRight->scanRange.skey || pLeft->scanRange.ekey != pRight->scanRange.ekey) {
    return false;
  }
  if (SCAN_TYPE_TABLE != pRight->scanType || NULL != pRight->node.pConditions ||
      NULL != pRight->node.pLimit || NULL != pRight->node.pSlimit || NULL != pRight->pTagCond ||
      NULL != pRight->pTagIndexCond || NULL != pRight->pPrimaryCond || NULL != pRight->pExtScanRange ||
      pRight->ratio < 1.0) {
    return false;
  }
  SSHashObj* pRightAliases = NULL;
  if (TSDB_CODE_SUCCESS != collectTableAliasFromNodes(nodesListGetNode(pJoin->node.pChildren, 1), &pRightAliases)) {
    return false;
  }
  bool ok = false;
  bool safe = planRightTsUpperBoundCond(pJoin->node.pConditions, pRightAliases, pLeft, &ok) && ok;
  tSimpleHashCleanup(pRightAliases);
  return safe;
}

static bool planCanDropLeftPreservingJoinForCount(const SAggLogicNode* pAgg, const SJoinLogicNode* pJoin) {
  if (NULL == pAgg || NULL == pJoin) {
    return false;
  }
  if (JOIN_TYPE_LEFT != pJoin->joinType) {
    return false;
  }
  if (JOIN_STYPE_ASOF != pJoin->subType) {
    return false;
  }
  if (!planAggEligibleForJoinCount(pAgg)) {
    return false;
  }
  /*
   * A post-join WHERE clause would filter the emitted rows (including null-extended ones), so it
   * must have been pushed into the inputs. Anything left on the join or the aggregate keeps the
   * join in place, except a plain-table backward ASOF filter that every probe row's self-match
   * already satisfies (see planCanDropFilteredLeftAsOfJoinForCount).
   */
  if (NULL != pJoin->node.pConditions) {
    return planCanDropFilteredLeftAsOfJoinForCount(pAgg, pJoin);
  }
  if (NULL != pAgg->node.pConditions) {
    return false;
  }
  if (NULL != pJoin->node.pLimit || NULL != pJoin->node.pSlimit || NULL != pJoin->pJLimit) {
    return false;
  }
  if (pJoin->multiGroupJoin || pJoin->grpJoin || pJoin->scalarSubqueryJoin || pJoin->isLowLevelJoin) {
    return false;
  }
  return 2 == LIST_LENGTH(pJoin->node.pChildren);
}

/*
 * True when a sub-table ASOF key includes equality (>= or <=), so a probe row matches a build
 * row at its own timestamp. A strict key (>, <) would skip that row.
 */
static bool planJoinAsOfKeyIncludesEquality(const SJoinLogicNode* pJoin) {
  if (NULL == pJoin || NULL == pJoin->pPrimKeyEqCond ||
      QUERY_NODE_OPERATOR != nodeType(pJoin->pPrimKeyEqCond)) {
    return false;
  }
  const SOperatorNode* pOp = (const SOperatorNode*)pJoin->pPrimKeyEqCond;
  return OP_TYPE_GREATER_EQUAL == pOp->opType || OP_TYPE_LOWER_EQUAL == pOp->opType;
}

/*
 * An INNER ASOF join normally drops probe rows that find no match, so COUNT(*) is not the left
 * cardinality. When both sides scan the same sub-table over the same range, every probe row
 * matches at least its own row: the ASOF key includes equality, the row pair (x, x) satisfies
 * every remaining ON condition (all of them a.x = b.x), the timestamp is unique per row (no
 * user primary keys), and without an ASOF LIMIT the join emits exactly one output row per
 * probe row. The join can then be dropped for the count exactly like the LEFT shape above.
 */
static bool planCanDropSelfMatchedJoinForCount(const SAggLogicNode* pAgg, const SJoinLogicNode* pJoin) {
  if (NULL == pAgg || NULL == pJoin) {
    return false;
  }
  if (JOIN_TYPE_INNER != pJoin->joinType || JOIN_STYPE_ASOF != pJoin->subType) {
    return false;
  }
  if (!planAggEligibleForJoinCount(pAgg)) {
    return false;
  }
  /*
   * A post-join WHERE clause or an ASOF LIMIT changes how many rows each probe contributes;
   * both must be absent for the join to be exactly one row per left row.
   */
  if (NULL != pJoin->node.pConditions || NULL != pAgg->node.pConditions) {
    return false;
  }
  if (NULL != pJoin->node.pLimit || NULL != pJoin->node.pSlimit || NULL != pJoin->pJLimit) {
    return false;
  }
  if (pJoin->multiGroupJoin || pJoin->grpJoin || pJoin->scalarSubqueryJoin || pJoin->isLowLevelJoin) {
    return false;
  }
  if (2 != LIST_LENGTH(pJoin->node.pChildren)) {
    return false;
  }
  /* The self pair must satisfy every other ON condition, and no single-side ON filter may
   * remove the row from either stream. */
  if (!planJoinEqKeyIsSameColumnPair(pJoin->pFullOnCond) ||
      !planJoinEqKeyIsSameColumnPair(pJoin->pColEqCond) ||
      !planJoinEqKeyIsSameColumnPair(pJoin->pTagEqCond)) {
    return false;
  }
  if (NULL != pJoin->pColOnCond || NULL != pJoin->pTagOnCond || NULL != pJoin->pLeftOnCond ||
      NULL != pJoin->pRightOnCond) {
    return false;
  }
  if (!planJoinAsOfKeyIncludesEquality(pJoin) || !planJoinAsOfKeyIsPlainPrimaryTs(pJoin->pPrimKeyEqCond)) {
    return false;
  }
  const SScanLogicNode* pLeft =
      planJoinAsofProofScan((const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 0));
  const SScanLogicNode* pRight =
      planJoinAsofProofScan((const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 1));
  if (NULL == pLeft || NULL == pRight) {
    return false;
  }
  if (TSDB_NORMAL_TABLE != pLeft->tableType && TSDB_CHILD_TABLE != pLeft->tableType) {
    return false;
  }
  bool sameTable = pLeft->tableType == pRight->tableType && pLeft->tableId != 0 &&
                   pLeft->tableId == pRight->tableId;
  if (!sameTable || pLeft->tableHasPk || pRight->tableHasPk) {
    return false;
  }
  if (pLeft->pAlignCols != NULL || pRight->pAlignCols != NULL) {
    return false;
  }
  /*
   * Both scans must read exactly the same rows, so the probe row is really in the build stream:
   * the ranges must match, and the build scan may not narrow, filter, prune or sample its rows
   * (those conditions would change which rows the serial join could match).
   */
  if (pLeft->scanRange.skey != pRight->scanRange.skey || pLeft->scanRange.ekey != pRight->scanRange.ekey) {
    return false;
  }
  if (SCAN_TYPE_TABLE != pRight->scanType || NULL != pRight->node.pConditions ||
      NULL != pRight->node.pLimit || NULL != pRight->node.pSlimit ||
      NULL != pRight->pTagCond || NULL != pRight->pTagIndexCond || NULL != pRight->pPrimaryCond ||
      NULL != pRight->pExtScanRange) {
    return false;
  }
  if (pRight->ratio < 1.0) {
    return false;
  }
  return true;
}

static int32_t planCreateIsNullCond(const SNode* pExpr, SNode** ppCond) {
  int32_t code = planCreateIsNotNullCond(pExpr, ppCond);
  if (TSDB_CODE_SUCCESS == code && NULL != ppCond && NULL != *ppCond) {
    ((SOperatorNode*)*ppCond)->opType = OP_TYPE_IS_NULL;
  }
  return code;
}

static int32_t planCloneScanKeyFilterExpr(const SScanLogicNode* pScan, const SNode* pKey, SNode** ppExpr) {
  *ppExpr = NULL;
  if (NULL == pKey) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  if (QUERY_NODE_COLUMN == nodeType(pKey)) {
    const SColumnNode* pKeyCol = (const SColumnNode*)pKey;
    const SNode* pTarget = NULL;
    FOREACH(pTarget, pScan->node.pTargets) {
      if (QUERY_NODE_COLUMN != nodeType(pTarget)) {
        continue;
      }
      const SColumnNode* pTargetCol = (const SColumnNode*)pTarget;
      if (pTargetCol->colType != pKeyCol->colType) {
        continue;
      }
      if ((pTargetCol->colId != 0 && pTargetCol->colId == pKeyCol->colId) ||
          (0 == taosStrcasecmp(pTargetCol->colName, pKeyCol->colName))) {
        return nodesCloneNode((SNode*)pTargetCol, ppExpr);
      }
    }
  }
  return nodesCloneNode(pKey, ppExpr);
}

static int32_t planBuildScanKeyFilterCond(const SScanLogicNode* pScan, SNodeList* pKeys, bool anyNull,
                                          SNode** ppCond) {
  *ppCond = NULL;
  if (NULL == pScan || NULL == pKeys || LIST_LENGTH(pKeys) <= 0) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  int32_t             nKeys = (int32_t)LIST_LENGTH(pKeys);
  SLogicConditionNode* pLogic = NULL;
  int32_t             code = TSDB_CODE_SUCCESS;
  if (nKeys > 1) {
    code = nodesMakeNode(QUERY_NODE_LOGIC_CONDITION, (SNode**)&pLogic);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    pLogic->condType = anyNull ? LOGIC_COND_TYPE_OR : LOGIC_COND_TYPE_AND;
    pLogic->node.resType.type = TSDB_DATA_TYPE_BOOL;
    pLogic->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
  }
  SNode* pKey = NULL;
  FOREACH(pKey, pKeys) {
    SNode* pExpr = NULL;
    code = planCloneScanKeyFilterExpr(pScan, pKey, &pExpr);
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
    SNode* pCond = NULL;
    code = anyNull ? planCreateIsNullCond(pExpr, &pCond) : planCreateIsNotNullCond(pExpr, &pCond);
    nodesDestroyNode(pExpr);
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
    if (nKeys == 1) {
      *ppCond = pCond;
      return TSDB_CODE_SUCCESS;
    }
    code = nodesListMakeStrictAppend(&pLogic->pParameterList, pCond);
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    *ppCond = (SNode*)pLogic;
    return TSDB_CODE_SUCCESS;
  }
  nodesDestroyNode((SNode*)pLogic);
  return code != TSDB_CODE_SUCCESS ? code : TSDB_CODE_OUT_OF_MEMORY;
}

/*
 * A nullable-key SEMI self-match under COUNT(*) keeps every probe row whose nullable keys are
 * all non-NULL. With one nullable key that is exactly COUNT(key): replace the row-count
 * function's primary-timestamp argument with the scan's key column so the aggregate counts
 * non-NULL keys directly (and block SMA can answer it without loading data).
 */
static int32_t planRewriteCountStarToKeyCount(SAggLogicNode* pAgg, const SScanLogicNode* pScan, const SNode* pKey) {
  if (NULL == pAgg || NULL == pScan || NULL == pKey || NULL == pAgg->pAggFuncs ||
      LIST_LENGTH(pAgg->pAggFuncs) != 1) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  SNode* pFuncNode = nodesListGetNode(pAgg->pAggFuncs, 0);
  if (NULL == pFuncNode || QUERY_NODE_FUNCTION != nodeType(pFuncNode)) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  SNode* pColExpr = NULL;
  int32_t code = planCloneScanKeyFilterExpr(pScan, pKey, &pColExpr);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  SFunctionNode* pNewFunc = NULL;
  code = nodesCloneNode(pFuncNode, (SNode**)&pNewFunc);
  if (TSDB_CODE_SUCCESS != code || NULL == pNewFunc) {
    nodesDestroyNode(pColExpr);
    return TSDB_CODE_SUCCESS == code ? terrno : code;
  }
  nodesDestroyList(pNewFunc->pParameterList);
  pNewFunc->pParameterList = NULL;
  pNewFunc->isCountStar = false;
  code = nodesListMakeStrictAppend(&pNewFunc->pParameterList, pColExpr);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pNewFunc);
    return code;
  }
  SNodeList* pNewFuncs = NULL;
  code = nodesListMakeStrictAppend(&pNewFuncs, (SNode*)pNewFunc);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyList(pNewFuncs);
    return code;
  }
  nodesDestroyList(pAgg->pAggFuncs);
  pAgg->pAggFuncs = pNewFuncs;
  return TSDB_CODE_SUCCESS;
}

/*
 * LEFT SEMI / LEFT ANTI under a global COUNT(*) with the self-match proof: every non-NULL-key
 * probe row has its self match, so the semi join emits those probe rows and the anti join emits
 * the rows with at least one NULL equality key. When every key is non-NULL the join can be
 * dropped without a filter (the semi case counts the probe input, the anti case pins LIMIT 0).
 * With nullable keys the join is still dropped: a single-key SEMI counts that key directly, a
 * multi-key SEMI merges IS NOT NULL conjuncts into the probe scan, and an ANTI merges an IS NULL
 * disjunction over every nullable equality key; LIMIT 0 is only valid when all keys are non-NULL.
 */
static bool planCanDropSemiAntiJoinForCount(const SAggLogicNode* pAgg, const SJoinLogicNode* pJoin,
                                            SNodeList** ppNullableKeys) {
  if (NULL != ppNullableKeys) {
    *ppNullableKeys = NULL;
  }
  if (NULL == pAgg || NULL == pJoin || !planAggEligibleForJoinCount(pAgg)) {
    return false;
  }
  if (JOIN_TYPE_LEFT != pJoin->joinType) {
    return false;
  }
  if (JOIN_STYPE_SEMI != pJoin->subType && JOIN_STYPE_ANTI != pJoin->subType) {
    return false;
  }
  if (NULL != pJoin->node.pConditions || NULL != pAgg->node.pConditions) {
    return false;
  }
  if (NULL != pJoin->node.pLimit || NULL != pJoin->node.pSlimit) {
    return false;
  }
  if (pJoin->multiGroupJoin || pJoin->grpJoin || pJoin->scalarSubqueryJoin || pJoin->isLowLevelJoin) {
    return false;
  }
  if (2 != LIST_LENGTH(pJoin->node.pChildren)) {
    return false;
  }
  /* A limit on the probe input would be overwritten by the anti case's LIMIT 0. */
  const SLogicNode* pProbe = (const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 0);
  if (NULL == pProbe || NULL != pProbe->pLimit || NULL != pProbe->pSlimit) {
    return false;
  }
  if (planJoinHasSelfMatch(pJoin)) {
    return true;
  }
  if (NULL == ppNullableKeys || QUERY_NODE_LOGIC_PLAN_SCAN != nodeType((const SNode*)pProbe)) {
    return false;
  }
  if (!planJoinCollectNullableSelfMatchKeys(pJoin, ppNullableKeys)) {
    return false;
  }
  if (NULL != *ppNullableKeys && LIST_LENGTH(*ppNullableKeys) > 0) {
    return true;
  }
  nodesDestroyList(*ppNullableKeys);
  *ppNullableKeys = NULL;
  return false;
}

static int32_t planRewriteLeftPreservingJoinCountNode(SLogicNode* pNode, SPlanContext* pPlanCxt) {
  if (NULL == pNode) {
    return TSDB_CODE_SUCCESS;
  }
  if (QUERY_NODE_LOGIC_PLAN_AGG == nodeType((const SNode*)pNode) && 1 == LIST_LENGTH(pNode->pChildren)) {
    SAggLogicNode* pAgg = (SAggLogicNode*)pNode;
    SNode*         pChild = nodesListGetNode(pNode->pChildren, 0);
    if (NULL != pChild && QUERY_NODE_LOGIC_PLAN_JOIN == nodeType((const SNode*)pChild)) {
      const SJoinLogicNode* pJ = (const SJoinLogicNode*)pChild;
      bool dropPreserving = planCanDropLeftPreservingJoinForCount(pAgg, pJ);
      bool dropSelfMatched = planCanDropSelfMatchedJoinForCount(pAgg, pJ);
      SNodeList* pNullableKeys = NULL;
      bool dropSemiAnti = planCanDropSemiAntiJoinForCount(pAgg, pJ, &pNullableKeys);
      bool semiAntiNullable = dropSemiAnti && NULL != pNullableKeys && LIST_LENGTH(pNullableKeys) > 0;
      if (dropPreserving || dropSelfMatched || dropSemiAnti) {
        SLogicNode* pJoin = (SLogicNode*)pChild;
        SListCell*  pLeftCell = pJoin->pChildren->pHead;
        SLogicNode* pLeft = (SLogicNode*)pLeftCell->pNode;
        bool     anti = dropSemiAnti && JOIN_STYPE_ANTI == pJ->subType;
        bool     useZeroLimit = anti && !semiAntiNullable;
        bool     useKeyCount = semiAntiNullable && !anti && NULL != pLeft &&
                               LIST_LENGTH(pNullableKeys) == 1;
        SNode*   pPreviewFilter = NULL;
        int32_t  filterCode = TSDB_CODE_SUCCESS;
        if (semiAntiNullable && !useKeyCount && NULL != pLeft) {
          filterCode = planBuildScanKeyFilterCond((const SScanLogicNode*)pLeft, pNullableKeys, anti,
                                                  &pPreviewFilter);
        }
        if (useKeyCount) {
          filterCode = planRewriteCountStarToKeyCount(pAgg, (const SScanLogicNode*)pLeft,
                                                      nodesListGetNode(pNullableKeys, 0));
        }
        SNode*   pZeroLimit = NULL;
        int32_t  limitCode = filterCode;
        if (NULL != pLeft && useZeroLimit && TSDB_CODE_SUCCESS == limitCode) {
          /* Build the LIMIT 0 before detaching anything so a failure keeps the join. */
          SLimitNode* pLimit = NULL;
          limitCode = nodesMakeNode(QUERY_NODE_LIMIT, (SNode**)&pLimit);
          if (TSDB_CODE_SUCCESS == limitCode) {
            limitCode = nodesMakeValueNodeFromInt64(0, (SNode**)&pLimit->limit);
          }
          if (TSDB_CODE_SUCCESS == limitCode) {
            limitCode = nodesMakeValueNodeFromInt64(0, (SNode**)&pLimit->offset);
          }
          if (TSDB_CODE_SUCCESS == limitCode) {
            pZeroLimit = (SNode*)pLimit;
          } else {
            nodesDestroyNode((SNode*)pLimit);
          }
        }
        if (NULL != pLeft && TSDB_CODE_SUCCESS == limitCode) {
          int32_t joinSubType = (int)pJ->subType;
          /* Detach the left input before the join (and the right input) is destroyed. */
          pLeftCell->pNode = NULL;
          nodesDestroyNode((SNode*)pJoin);
          pAgg->node.pChildren->pHead->pNode = (SNode*)pLeft;
          pLeft->pParent = (SLogicNode*)pAgg;
          if (NULL != pZeroLimit) {
            pLeft->pLimit = pZeroLimit;
          }
          if (NULL != pPreviewFilter) {
            int32_t mergeCode = nodesMergeNode(&pLeft->pConditions, &pPreviewFilter);
            nodesDestroyNode(pPreviewFilter);
            pPreviewFilter = NULL;
            if (TSDB_CODE_SUCCESS != mergeCode) {
              nodesDestroyList(pNullableKeys);
              return mergeCode;
            }
          }
          if (dropSemiAnti) {
            /*
             * The semi/anti join kept its inputs ordered only for its own merge; a global count
             * does not need that, and a super-table merge scan cannot serve the table-sliced
             * parallel producer the count stage wants. Demote it and drop the stale ordering
             * metadata that would otherwise select an ordered producer.
             */
            planThetaDemoteSuperScan(pLeft);
            pAgg->node.inputTsOrder = TSDB_ORDER_NONE;
            pAgg->node.requireDataOrder = DATA_ORDER_LEVEL_NONE;
            if (semiAntiNullable) {
              int32_t paraCode = planReoptimizeJoinedCountScan(pPlanCxt, (SLogicNode*)pAgg, pLeft);
              if (TSDB_CODE_SUCCESS != paraCode) {
                nodesDestroyList(pNullableKeys);
                return paraCode;
              }
            }
          }
          planDebug("join dropped for count-only, agg:%p joinSubType:%d antiZero:%d nullable:%d", pAgg,
                    joinSubType, (int)useZeroLimit, (int)semiAntiNullable);
        } else {
          nodesDestroyNode(pPreviewFilter);
        }
      }
      nodesDestroyList(pNullableKeys);
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    int32_t code = planRewriteLeftPreservingJoinCountNode((SLogicNode*)pChild, pPlanCxt);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t planRewriteLeftPreservingJoinCountSubplan(SLogicSubplan* pSubplan, SPlanContext* pPlanCxt) {
  if (NULL == pSubplan) {
    return TSDB_CODE_SUCCESS;
  }
  PLAN_ERR_RET(planRewriteLeftPreservingJoinCountNode(pSubplan->pNode, pPlanCxt));
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    PLAN_ERR_RET(planRewriteLeftPreservingJoinCountSubplan((SLogicSubplan*)pChild, pPlanCxt));
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t planRewriteLeftPreservingJoinCount(SPlanSubqueryState* pState, SPlanContext* pPlanCxt) {
  PLAN_ERR_RET(planRewriteLeftPreservingJoinCountSubplan(pState->rootUnit.pLogicSubplan, pPlanCxt));
  for (int32_t i = 0; i < pState->numSubQueries; ++i) {
    SPlanQueryUnit* pUnit = pState->pSubqueryUnits[i];
    if (NULL == pUnit || NULL == pUnit->pLogicSubplan || pUnit->pLogicSubplan->pushedDown) {
      continue;
    }
    PLAN_ERR_RET(planRewriteLeftPreservingJoinCountSubplan(pUnit->pLogicSubplan, pPlanCxt));
  }
  return TSDB_CODE_SUCCESS;
}

/*
 * A FULL theta join cannot be split by the left-row replication alone: the right-unmatched
 * rows are not owned by any single left shard, so every clone would count them. Split it into
 * the two disjoint parts a FULL join is made of:
 *
 *     COUNT(a FULL JOIN b ON cond)
 *       = COUNT(a LEFT JOIN b ON cond) + COUNT(b LEFT ANTI JOIN a ON cond)
 *
 * Each part is a LEFT join over the same inputs, so the left-row replication parallelizes both
 * (the first splits a and replays b, the second splits b and replays a). The two part counts are
 * combined by a UNION ALL and a final SUM; with count-only joins each part emits just one row
 * per shard, so the union and sum are trivial. Branch B is a full clone of the join with its
 * children swapped: the ON condition columns resolve by alias, so the comparison stays the same
 * predicate over the same pair of rows.
 *
 * The rewrite only applies to the count-only shape (direct COUNT(*) over the join, theta
 * algorithm) and only when both future left sides are single native scans that the theta
 * replication can split; otherwise the ordinary serial FULL join stays.
 */
static bool planIsThetaFullCandidate(const SJoinLogicNode* pJoin) {
  if (JOIN_TYPE_FULL != pJoin->joinType) {
    return false;
  }
  if (JOIN_ALGO_HASH == pJoin->joinAlgo || JOIN_ALGO_MERGE == pJoin->joinAlgo) {
    return false;
  }
  if (JOIN_STYPE_ASOF == pJoin->subType || JOIN_STYPE_WIN == pJoin->subType) {
    return false;
  }
  return true;
}

/* A theta replication left side: one native scan the producer contract can split. */
static bool planThetaBranchHasSplittableLeft(const SLogicNode* pInput) {
  SLogicNode* pScan = NULL;
  int32_t     scanCount = 0;
  bool        hasSort = false;
  planFindSingleScanBelow(pInput, &pScan, &scanCount, &hasSort);
  if (NULL == pScan || 1 != scanCount || QUERY_NODE_LOGIC_PLAN_SCAN != nodeType((SNode*)pScan)) {
    return false;
  }
  const SScanLogicNode* pS = (const SScanLogicNode*)pScan;
  return SCAN_TYPE_TABLE == pS->scanType ||
         (SCAN_TYPE_TABLE_MERGE == pS->scanType && TSDB_SUPER_TABLE == pS->tableType);
}

static bool planCanExpandFullThetaCountJoin(const SAggLogicNode* pAgg, const SJoinLogicNode* pJoin) {
  if (!planIsThetaFullCandidate(pJoin) || !planAggEligibleForJoinCount(pAgg) ||
      !planJoinEligibleForCountOnly(pJoin)) {
    return false;
  }
  if (2 != LIST_LENGTH(pJoin->node.pChildren)) {
    return false;
  }
  const SLogicNode* pLeft = (const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 0);
  const SLogicNode* pRight = (const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 1);
  if (NULL == pLeft || NULL == pRight) {
    return false;
  }
  /* Both sides become a replication left side in one of the two branches. */
  if (!planThetaBranchHasSplittableLeft(pLeft) || !planThetaBranchHasSplittableLeft(pRight)) {
    return false;
  }
  if (planParaSubtreeHasLimit(pLeft) || planParaSubtreeHasLimit(pRight)) {
    return false;
  }
  return true;
}

/* Node clones carry no parent links; restore them for the whole cloned subtree. */
static void planSetSubtreeParent(SLogicNode* pNode, SLogicNode* pParent) {
  if (NULL == pNode) {
    return;
  }
  pNode->pParent = pParent;
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    planSetSubtreeParent((SLogicNode*)pChild, pNode);
  }
}

static int32_t planCreateUnionCountSumFunc(const SFunctionNode* pCount, SNode* pUnionCol,
                                           SFunctionNode** ppSum) {
  SFunctionNode* pSum = NULL;
  SColumnNode*   pCol = NULL;
  int32_t        code = nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&pSum);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  tstrncpy(pSum->functionName, "sum", TSDB_FUNC_NAME_LEN);

  code = nodesCloneNode((SNode*)pUnionCol, (SNode**)&pCol);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pSum);
    return code;
  }
  pCol->colType = COLUMN_TYPE_COLUMN;
  pCol->dataBlockId = -1;
  pCol->slotId = -1;
  code = nodesListMakeStrictAppend(&pSum->pParameterList, (SNode*)pCol);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pSum);
    return code;
  }
  code = fmGetFuncInfo(pSum, NULL, 0);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pSum);
    return code;
  }
  if (NULL != pCount) {
    tstrncpy(pSum->node.aliasName, pCount->node.aliasName, TSDB_COL_NAME_LEN);
    tstrncpy(pSum->node.userAlias, pCount->node.userAlias, TSDB_COL_NAME_LEN);
  }
  *ppSum = pSum;
  return TSDB_CODE_SUCCESS;
}

static int32_t planBuildFullThetaUnion(SAggLogicNode* pAgg, SJoinLogicNode* pJoin, SLogicNode** ppNew) {
  SFunctionNode* pCount = (SFunctionNode*)nodesListGetNode(pAgg->pAggFuncs, 0);
  SLogicNode*    pOldParent = pAgg->node.pParent;
  int32_t        code = TSDB_CODE_SUCCESS;

  /* Branch B's aggregate: the original aggregate without its input subtree. */
  SNodeList*     pSavedChildren = pAgg->node.pChildren;
  SAggLogicNode* pAggB = NULL;
  pAgg->node.pChildren = NULL;
  code = nodesCloneNode((SNode*)pAgg, (SNode**)&pAggB);
  pAgg->node.pChildren = pSavedChildren;
  if (TSDB_CODE_SUCCESS != code || NULL == pAggB) {
    return TSDB_CODE_SUCCESS == code ? terrno : code;
  }

  /* Branch B's join: a full clone with the two inputs swapped. */
  SJoinLogicNode* pJoinB = NULL;
  code = nodesCloneNode((SNode*)pJoin, (SNode**)&pJoinB);
  if (TSDB_CODE_SUCCESS != code || NULL == pJoinB) {
    nodesDestroyNode((SNode*)pAggB);
    return TSDB_CODE_SUCCESS == code ? terrno : code;
  }
  if (NULL == pJoinB->node.pChildren || 2 != LIST_LENGTH(pJoinB->node.pChildren)) {
    nodesDestroyNode((SNode*)pJoinB);
    nodesDestroyNode((SNode*)pAggB);
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }
  SListCell* pCell0 = pJoinB->node.pChildren->pHead;
  SListCell* pCell1 = pCell0->pNext;
  TSWAP(pCell0->pNode, pCell1->pNode);
  pJoinB->joinType = JOIN_TYPE_LEFT;
  pJoinB->subType = JOIN_STYPE_ANTI;
  code = nodesListMakeStrictAppend(&pAggB->node.pChildren, (SNode*)pJoinB);
  if (TSDB_CODE_SUCCESS != code) {
    /* StrictAppend consumed pJoinB on failure. */
    nodesDestroyNode((SNode*)pAggB);
    return code;
  }
  planSetSubtreeParent((SLogicNode*)pJoinB, (SLogicNode*)pAggB);
  pJoinB = NULL;

  /* UNION ALL of the two branch counts. */
  SProjectLogicNode* pUnion = NULL;
  code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_PROJECT, (SNode**)&pUnion);
  if (TSDB_CODE_SUCCESS != code || NULL == pUnion) {
    nodesDestroyNode((SNode*)pAggB);
    return TSDB_CODE_SUCCESS == code ? terrno : code;
  }
  pUnion->isSetOpProj = true;
  pUnion->ignoreGroupId = true;
  pUnion->node.precision = pAgg->node.precision;
  pUnion->node.dynamicOp = pAgg->node.dynamicOp;
  code = nodesCloneList(pAgg->node.pTargets, &pUnion->pProjections);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCloneList(pAgg->node.pTargets, &pUnion->node.pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pUnion->node.pChildren, (SNode*)pAggB);
    if (TSDB_CODE_SUCCESS == code) {
      pAggB->node.pParent = (SLogicNode*)pUnion;
    }
    pAggB = NULL;  // owned by pUnion on success, destroyed by StrictAppend on failure
  }
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pAggB);
    nodesDestroyNode((SNode*)pUnion);
    return code;
  }

  /* Final SUM over the two branch counts. */
  SAggLogicNode* pSum = NULL;
  code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_AGG, (SNode**)&pSum);
  if (TSDB_CODE_SUCCESS != code || NULL == pSum) {
    nodesDestroyNode((SNode*)pUnion);
    return TSDB_CODE_SUCCESS == code ? terrno : code;
  }
  pSum->node.precision = pAgg->node.precision;
  pSum->node.dynamicOp = pAgg->node.dynamicOp;
  SFunctionNode* pSumFunc = NULL;
  code = planCreateUnionCountSumFunc(pCount, nodesListGetNode(pUnion->node.pTargets, 0), &pSumFunc);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pSum->pAggFuncs, (SNode*)pSumFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCloneList(pAgg->node.pTargets, &pSum->node.pTargets);
  }
  bool unionOwnedBySum = false;
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pSum->node.pChildren, (SNode*)pUnion);
    if (TSDB_CODE_SUCCESS == code) {
      pUnion->node.pParent = (SLogicNode*)pSum;
      unionOwnedBySum = true;
    } else {
      /* StrictAppend destroyed pUnion (and branch B inside it). */
      pUnion = NULL;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    /*
     * Attach the original aggregate last, and with the non-consuming list append: until the
     * caller swaps the subtree in, pAgg is still owned by its old parent. A failure here must
     * leave that original tree intact while only the newly built union subtree is released.
     */
    int32_t appendCode = nodesListAppend(pUnion->node.pChildren, (SNode*)pAgg);
    if (TSDB_CODE_SUCCESS == appendCode) {
      pAgg->node.pParent = (SLogicNode*)pUnion;
      pJoin->joinType = JOIN_TYPE_LEFT;
      pSum->node.pParent = pOldParent;
      *ppNew = (SLogicNode*)pSum;
      planDebug("full theta join expanded for parallel count, agg:%p join:%p", pAgg, pJoin);
      return TSDB_CODE_SUCCESS;
    }
    code = appendCode;
  }

  if (pUnion != NULL && !unionOwnedBySum) {
    nodesDestroyNode((SNode*)pUnion);
  }
  nodesDestroyNode((SNode*)pSum);
  return code;
}

/* Replace an expandable count-only FULL theta join's aggregate with the union tree. */
static int32_t planExpandFullThetaJoinNode(SLogicNode* pNode, SLogicNode** ppOut) {
  *ppOut = pNode;
  if (NULL == pNode) {
    return TSDB_CODE_SUCCESS;
  }
  if (QUERY_NODE_LOGIC_PLAN_AGG == nodeType((const SNode*)pNode) && 1 == LIST_LENGTH(pNode->pChildren)) {
    SLogicNode* pChild = (SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
    if (NULL != pChild && QUERY_NODE_LOGIC_PLAN_JOIN == nodeType((const SNode*)pChild) &&
        planCanExpandFullThetaCountJoin((const SAggLogicNode*)pNode, (const SJoinLogicNode*)pChild)) {
      SLogicNode* pNew = NULL;
      int32_t     code = planBuildFullThetaUnion((SAggLogicNode*)pNode, (SJoinLogicNode*)pChild, &pNew);
      if (TSDB_CODE_SUCCESS != code) {
        return code;
      }
      *ppOut = pNew;
      return TSDB_CODE_SUCCESS;
    }
  }
  SListCell* pCell = NULL != pNode->pChildren ? pNode->pChildren->pHead : NULL;
  while (NULL != pCell) {
    SLogicNode* pChild = (SLogicNode*)pCell->pNode;
    SLogicNode* pReplacement = NULL;
    int32_t     code = planExpandFullThetaJoinNode(pChild, &pReplacement);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    if (pReplacement != pChild) {
      pCell->pNode = (SNode*)pReplacement;
      pReplacement->pParent = pNode;
    }
    pCell = pCell->pNext;
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t planExpandFullThetaJoinSubplan(SLogicSubplan* pSubplan) {
  if (NULL == pSubplan) {
    return TSDB_CODE_SUCCESS;
  }
  SLogicNode* pReplacement = NULL;
  int32_t     code = planExpandFullThetaJoinNode(pSubplan->pNode, &pReplacement);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (pReplacement != pSubplan->pNode) {
    pSubplan->pNode = pReplacement;
    pReplacement->pParent = NULL;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    code = planExpandFullThetaJoinSubplan((SLogicSubplan*)pChild);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t planExpandFullThetaJoin(SPlanSubqueryState* pState) {
  /*
   * The expansion is an automatic-plan choice: it doubles the scan work of the two parts, which
   * only pays off once both parts are replicated in parallel. A manual PARA_CONTROL hint owns the
   * plan and keeps the ordinary single FULL join.
   */
  const SParaControlHint* pHint = planGetParaControlHint(pState);
  bool                    expand = 0 != tsQueryParaAutoEnable && (NULL == pHint || !pHint->specified);
  if (!expand && planParaControlHintEffective(pHint)) {
    /*
     * A manual hint that targets the join (and normally the aggregate above it) asks for the
     * parallel shape, which needs the same LEFT + ANTI expansion as auto mode. A hint without
     * an operator rule keeps the single serial FULL join.
     */
    SParaControlRules rules = {0};
    if (planParseParaControlHint(pHint, &rules) && NULL != rules.pRules) {
      for (int32_t i = 0; i < taosArrayGetSize(rules.pRules); ++i) {
        const SParaOperatorRule* pRule = taosArrayGet(rules.pRules, i);
        if (PARA_RULE_OPERATOR_JOIN == pRule->operatorType) {
          expand = true;
          break;
        }
      }
    }
    planDestroyParaControlRules(&rules);
  }
  if (!expand) {
    return TSDB_CODE_SUCCESS;
  }
  PLAN_ERR_RET(planExpandFullThetaJoinSubplan(pState->rootUnit.pLogicSubplan));
  for (int32_t i = 0; i < pState->numSubQueries; ++i) {
    SPlanQueryUnit* pUnit = pState->pSubqueryUnits[i];
    if (NULL == pUnit || NULL == pUnit->pLogicSubplan || pUnit->pLogicSubplan->pushedDown) {
      continue;
    }
    PLAN_ERR_RET(planExpandFullThetaJoinSubplan(pUnit->pLogicSubplan));
  }
  return TSDB_CODE_SUCCESS;
}

/*
 * Nullable self-match outer joins under COUNT(*):
 *   COUNT(a LEFT JOIN b ON eq) = COUNT(a INNER JOIN b ON eq) + COUNT(a WHERE any key IS NULL)
 *   COUNT(a FULL JOIN b ON eq) = COUNT(a INNER JOIN b ON eq) + 2 * COUNT(a WHERE any key IS NULL)
 * The FULL join self-match proof requires both scans to be pristine and cover the same range, so
 * the left and right NULL-key row counts are identical. The NULL-key branch scans only the probe
 * input, and the inner join branch keeps the ordinary parallel count-only join rewrite.
 */
static bool planCanRewriteNullableSelfMatchOuterCount(const SAggLogicNode* pAgg, const SJoinLogicNode* pJoin,
                                                      bool* pIsFull, SNodeList** ppNullableKeys) {
  if (NULL == pAgg || NULL == pJoin || NULL == pIsFull || NULL == ppNullableKeys) {
    return false;
  }
  *pIsFull = false;
  *ppNullableKeys = NULL;
  if (!planAggEligibleForJoinCount(pAgg) || JOIN_STYPE_OUTER != pJoin->subType) {
    return false;
  }
  bool isLeft = JOIN_TYPE_LEFT == pJoin->joinType;
  bool isFull = JOIN_TYPE_FULL == pJoin->joinType;
  if (!isLeft && !isFull) {
    return false;
  }
  if (NULL != pJoin->node.pConditions || NULL != pAgg->node.pConditions) {
    return false;
  }
  if (!planJoinCollectNullableSelfMatchKeys(pJoin, ppNullableKeys)) {
    return false;
  }
  if (NULL == *ppNullableKeys || 0 == LIST_LENGTH(*ppNullableKeys)) {
    nodesDestroyList(*ppNullableKeys);
    *ppNullableKeys = NULL;
    return false;
  }
  *pIsFull = isFull;
  return true;
}

static int32_t planCloneAggWithoutChildren(SAggLogicNode* pAgg, SAggLogicNode** ppClone) {
  *ppClone = NULL;
  SNodeList* pSavedChildren = pAgg->node.pChildren;
  pAgg->node.pChildren = NULL;
  int32_t code = nodesCloneNode((SNode*)pAgg, (SNode**)ppClone);
  pAgg->node.pChildren = pSavedChildren;
  return code;
}

static int32_t planBuildNullScanCountBranch(SAggLogicNode* pAgg, const SLogicNode* pProbe, SNodeList* pKeys,
                                            SPlanContext* pPlanCxt, SNode** ppBranch) {
  *ppBranch = NULL;
  if (NULL == pProbe || QUERY_NODE_LOGIC_PLAN_SCAN != nodeType((const SNode*)pProbe)) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }
  SAggLogicNode* pAggB = NULL;
  int32_t        code = planCloneAggWithoutChildren(pAgg, &pAggB);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  SLogicNode* pScanB = NULL;
  code = nodesCloneNode((SNode*)pProbe, (SNode**)&pScanB);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pAggB);
    return code;
  }

  SNode* pCond = NULL;
  code = planBuildScanKeyFilterCond((const SScanLogicNode*)pScanB, pKeys, true, &pCond);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pScanB);
    nodesDestroyNode((SNode*)pAggB);
    return code;
  }
  code = nodesMergeNode(&pScanB->pConditions, &pCond);
  nodesDestroyNode(pCond);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pScanB);
    nodesDestroyNode((SNode*)pAggB);
    return code;
  }
  code = nodesListMakeStrictAppend(&pAggB->node.pChildren, (SNode*)pScanB);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pAggB);
    return code;
  }
  pScanB->pParent = (SLogicNode*)pAggB;
  code = planReoptimizeJoinedCountScan(pPlanCxt, (SLogicNode*)pAggB, pScanB);
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode((SNode*)pAggB);
    return code;
  }
  *ppBranch = (SNode*)pAggB;
  return TSDB_CODE_SUCCESS;
}

static int32_t planBuildNullableSelfMatchOuterUnion(SAggLogicNode* pAgg, SJoinLogicNode* pJoin,
                                                    SNodeList* pKeys, bool isFull, SPlanContext* pPlanCxt,
                                                    SLogicNode** ppNew) {
  *ppNew = NULL;
  SFunctionNode* pCount = (SFunctionNode*)nodesListGetNode(pAgg->pAggFuncs, 0);
  SLogicNode*    pOldParent = pAgg->node.pParent;
  int32_t        code = TSDB_CODE_SUCCESS;
  SNode*         pBranchB = NULL;
  SNode*         pBranchC = NULL;
  SProjectLogicNode* pUnion = NULL;
  SAggLogicNode* pSum = NULL;
  bool unionOwnedBySum = false;

  if (2 != LIST_LENGTH(pJoin->node.pChildren)) {
    return TSDB_CODE_PLAN_INTERNAL_ERROR;
  }
  const SLogicNode* pLeftInput = (const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 0);
  const SLogicNode* pRightInput = (const SLogicNode*)nodesListGetNode(pJoin->node.pChildren, 1);
  code = planBuildNullScanCountBranch(pAgg, pLeftInput, pKeys, pPlanCxt, &pBranchB);
  if (TSDB_CODE_SUCCESS == code && isFull) {
    code = planBuildNullScanCountBranch(pAgg, pRightInput, pKeys, pPlanCxt, &pBranchC);
  }
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(pBranchB);
    nodesDestroyNode(pBranchC);
    return code;
  }

  EJoinType    origType = pJoin->joinType;
  EJoinSubType origSubType = pJoin->subType;
  pJoin->joinType = JOIN_TYPE_INNER;
  pJoin->subType = JOIN_STYPE_NONE;
  code = planNormalizeSelfMatchInnerJoin(pJoin);
  if (TSDB_CODE_SUCCESS != code) {
    pJoin->joinType = origType;
    pJoin->subType = origSubType;
    nodesDestroyNode(pBranchB);
    nodesDestroyNode(pBranchC);
    return code;
  }

  code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_PROJECT, (SNode**)&pUnion);
  if (TSDB_CODE_SUCCESS != code || NULL == pUnion) {
    nodesDestroyNode(pBranchB);
    nodesDestroyNode(pBranchC);
    return TSDB_CODE_SUCCESS == code ? terrno : code;
  }
  pUnion->isSetOpProj = true;
  pUnion->ignoreGroupId = true;
  pUnion->node.precision = pAgg->node.precision;
  pUnion->node.dynamicOp = pAgg->node.dynamicOp;
  code = nodesCloneList(pAgg->node.pTargets, &pUnion->pProjections);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCloneList(pAgg->node.pTargets, &pUnion->node.pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pUnion->node.pChildren, pBranchB);
    pBranchB = NULL;
  }
  if (TSDB_CODE_SUCCESS == code && pBranchC != NULL) {
    code = nodesListMakeStrictAppend(&pUnion->node.pChildren, pBranchC);
    pBranchC = NULL;
  }
  if (TSDB_CODE_SUCCESS != code) {
    nodesDestroyNode(pBranchB);
    nodesDestroyNode(pBranchC);
    nodesDestroyNode((SNode*)pUnion);
    return code;
  }
  for (SListCell* pCell = pUnion->node.pChildren->pHead; NULL != pCell; pCell = pCell->pNext) {
    planSetSubtreeParent((SLogicNode*)pCell->pNode, (SLogicNode*)pUnion);
  }

  code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_AGG, (SNode**)&pSum);
  if (TSDB_CODE_SUCCESS != code || NULL == pSum) {
    nodesDestroyNode((SNode*)pUnion);
    return TSDB_CODE_SUCCESS == code ? terrno : code;
  }
  pSum->node.precision = pAgg->node.precision;
  pSum->node.dynamicOp = pAgg->node.dynamicOp;
  SFunctionNode* pSumFunc = NULL;
  code = planCreateUnionCountSumFunc(pCount, nodesListGetNode(pUnion->node.pTargets, 0), &pSumFunc);
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pSum->pAggFuncs, (SNode*)pSumFunc);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesCloneList(pAgg->node.pTargets, &pSum->node.pTargets);
  }
  if (TSDB_CODE_SUCCESS == code) {
    code = nodesListMakeStrictAppend(&pSum->node.pChildren, (SNode*)pUnion);
    if (TSDB_CODE_SUCCESS == code) {
      pUnion->node.pParent = (SLogicNode*)pSum;
      unionOwnedBySum = true;
    } else {
      pUnion = NULL;
    }
  }
  if (TSDB_CODE_SUCCESS == code) {
    int32_t appendCode = nodesListAppend(pUnion->node.pChildren, (SNode*)pAgg);
    if (TSDB_CODE_SUCCESS == appendCode) {
      pAgg->node.pParent = (SLogicNode*)pUnion;
      pSum->node.pParent = pOldParent;
      *ppNew = (SLogicNode*)pSum;
      planDebug("nullable self-match join expanded for count, agg:%p join:%p full:%d", pAgg, pJoin, (int)isFull);
      return TSDB_CODE_SUCCESS;
    }
    code = appendCode;
  }
  if (pUnion != NULL && !unionOwnedBySum) {
    nodesDestroyNode((SNode*)pUnion);
  }
  nodesDestroyNode((SNode*)pSum);
  return code;
}

static int32_t planRewriteNullableSelfMatchOuterCountNode(SLogicNode* pNode, SPlanContext* pPlanCxt,
                                                          SLogicNode** ppOut, bool* pChanged) {
  *ppOut = pNode;
  if (NULL == pNode) {
    return TSDB_CODE_SUCCESS;
  }
  if (QUERY_NODE_LOGIC_PLAN_AGG == nodeType((const SNode*)pNode) && 1 == LIST_LENGTH(pNode->pChildren)) {
    SLogicNode* pChild = (SLogicNode*)nodesListGetNode(pNode->pChildren, 0);
    if (NULL != pChild && QUERY_NODE_LOGIC_PLAN_JOIN == nodeType((const SNode*)pChild)) {
      bool       isFull = false;
      SNodeList* pKeys = NULL;
      if (planCanRewriteNullableSelfMatchOuterCount((const SAggLogicNode*)pNode,
                                                    (const SJoinLogicNode*)pChild, &isFull, &pKeys)) {
        SLogicNode* pNew = NULL;
        int32_t     code = planBuildNullableSelfMatchOuterUnion((SAggLogicNode*)pNode, (SJoinLogicNode*)pChild,
                                                                pKeys, isFull, pPlanCxt, &pNew);
        nodesDestroyList(pKeys);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
        *ppOut = pNew;
        *pChanged = true;
        return TSDB_CODE_SUCCESS;
      }
    }
  }
  SListCell* pCell = NULL != pNode->pChildren ? pNode->pChildren->pHead : NULL;
  while (NULL != pCell) {
    SLogicNode* pChild = (SLogicNode*)pCell->pNode;
    SLogicNode* pReplacement = NULL;
    int32_t     code = planRewriteNullableSelfMatchOuterCountNode(pChild, pPlanCxt, &pReplacement, pChanged);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
    if (pReplacement != pChild) {
      pCell->pNode = (SNode*)pReplacement;
      pReplacement->pParent = pNode;
    }
    pCell = pCell->pNext;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t planRewriteNullableSelfMatchOuterCountSubplan(SLogicSubplan* pSubplan, SPlanContext* pPlanCxt, bool* pChanged) {
  if (NULL == pSubplan) {
    return TSDB_CODE_SUCCESS;
  }
  SLogicNode* pReplacement = NULL;
  int32_t     code = planRewriteNullableSelfMatchOuterCountNode(pSubplan->pNode, pPlanCxt, &pReplacement, pChanged);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (pReplacement != pSubplan->pNode) {
    pSubplan->pNode = pReplacement;
    pReplacement->pParent = NULL;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pSubplan->pChildren) {
    code = planRewriteNullableSelfMatchOuterCountSubplan((SLogicSubplan*)pChild, pPlanCxt, pChanged);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t createAndOptimizeLogicPlans(SPlanContext* pCxt,
                                           SPlanSubqueryState** ppState) {
  pCxt->splitScan = hasSplitScanHint(pCxt->pAstRoot);
  PLAN_ERR_RET(planCreateSubqueryState(pCxt, ppState));
  SPlanSubqueryState* pState = *ppState;
  PLAN_ERR_RET(planCollectCorrelationCalls(pState));
  pState->concurrentSubqueries = !pCxt->topicQuery && !pCxt->rSmaQuery &&
      !pCxt->streamCxt.isCalc && !pCxt->streamCxt.isTrigger &&
      !pCxt->streamCxt.isVtableCalc;
  PLAN_ERR_RET(planCollectSharedSubqueries(pCxt, pState));

  // Create logic plans for the root and all global subqueries.
  PLAN_ERR_RET(planCreateAllLogicPlans(pCxt, pState));
  PLAN_ERR_RET(planDecorrelateQueryUnits(pCxt, pState));
  // Optimize the root first, then the subqueries that have not been absorbed.
  return planOptimizeAllLogicPlans(pState);
}

int32_t qValidateWindowJoinOffsets(const SPlanContext* pCxt,
                                   const SNode* pRoot) {
  // Planning may rewrite the AST and populate stream outputs.
  SPlanContext plan = *pCxt;
  plan.pAstRoot = NULL;
  plan.streamCxt.calcScanPlanArray = NULL;
  plan.streamCxt.triggerScanList = NULL;
  int32_t code = nodesCloneNode(pRoot, &plan.pAstRoot);
  if (code != TSDB_CODE_SUCCESS) return code;

  SPlanSubqueryState* pState = NULL;
  code = createAndOptimizeLogicPlans(&plan, &pState);
  planDestroySubqueryState(pState, false);
  nodesDestroyList(plan.streamCxt.triggerScanList);
  nodesDestroyNode(plan.pAstRoot);
  return code;
}

int32_t qCreateQueryPlan(SPlanContext* pCxt, SQueryPlan** pPlan, SArray* pExecNodeList) {
  SPlanSubqueryState* pState = NULL;
  int32_t             code = TSDB_CODE_SUCCESS;
  int32_t             lino = 0;
  bool                allocatorReleased = false;
  bool                paraExecutionAnalyzed = false;
  int32_t*            pOldToNew = NULL;
  int32_t             retainedSubQueries = 0;

  planDebug("QID:0x%" PRIx64 ", planner start, allocatorId:%" PRId64 ", astType:%d, rootSubQIdx:%d",
            pCxt->queryId, pCxt->allocatorId, pCxt->pAstRoot ? (int)nodeType(pCxt->pAstRoot) : -1, pCxt->subqueryIndex);

  pCxt->costSignature = 0;

  TAOS_CHECK_EXIT(nodesAcquireAllocator(pCxt->allocatorId));
  TAOS_CHECK_EXIT(createAndOptimizeLogicPlans(pCxt, &pState));

  // Stage 3: remove pushed-down subqueries, renumber surviving subqueries, and attach render logic.
  TAOS_CHECK_EXIT(planReorderAllSubqueries(pState, &pOldToNew, &retainedSubQueries));
  planDebug("QID:0x%" PRIx64 ", stage3 summary, retainedSubQueries:%d, removedSubQueries:%d", pCxt->queryId,
            retainedSubQueries, pState->numSubQueries - retainedSubQueries);

  /*
   * COUNT(*) over a LEFT ASOF/WINDOW join is the left input's row count: the join never drops a
   * left row, so the matching pipeline can be skipped entirely.
   */
  TAOS_CHECK_EXIT(planRewriteLeftPreservingJoinCount(pState, pCxt));

  /*
   * A count-only FULL theta join splits into a LEFT join plus a swapped LEFT ANTI join (UNION
   * ALL + SUM) before the count-only rewrite, so both parts get the parallel treatment.
   */
  TAOS_CHECK_EXIT(planExpandFullThetaJoin(pState));

  // COUNT(*) over a join only needs the joined row count; rewrite before the parallel analysis so
  // the partial/final aggregate pair is built from the rewritten SUM.
  TAOS_CHECK_EXIT(planRewriteJoinCountOnly(pState));

  /*
   * Calibration's plan fingerprint is a property of the optimized logic plan, which exists for
   * every query -- not only for the ones that run parallel analysis. Compute it here, before any
   * parallel rewrite can change the tree, and share it with every unit's plan context.
   */
  uint64_t planFingerprint = planFingerprintQueryState(pState);
  pCxt->planFingerprint = planFingerprint;
  for (int32_t i = 0; i < pState->numSubQueries; ++i) {
    SPlanQueryUnit* pUnit = pState->pSubqueryUnits[i];
    if (NULL != pUnit && NULL != pUnit->pCtx) {
      pUnit->pCtx->planFingerprint = planFingerprint;
    }
  }

  /*
   * The parallel decision is a property of the whole statement and is made once here: every
   * unit shares it, so the split and fetch stages can keep the serial implementation when an
   * operator-level rewrite happens to leave a unit without any parallel node.
   */
  bool paraExecution = planNeedParaExecutionAnalysis(pState);
  pCxt->paraExecution = paraExecution;
  for (int32_t i = 0; i < pState->numSubQueries; ++i) {
    SPlanQueryUnit* pUnit = pState->pSubqueryUnits[i];
    if (NULL != pUnit && NULL != pUnit->pCtx) {
      pUnit->pCtx->paraExecution = paraExecution;
    }
  }

  if (paraExecution) {
    TAOS_CHECK_EXIT(planAnalyzeAndSplitParaExecution(pState));
    paraExecutionAnalyzed = true;
  }

  // Stage 4: build physical plans only for root + surviving subqueries.
  TAOS_CHECK_EXIT(planBuildPhysiForUnit(&pState->rootUnit, pExecNodeList, paraExecutionAnalyzed));
  for (int32_t i = 0; i < pState->numSubQueries; ++i) {
    SPlanQueryUnit* pUnit = pState->pSubqueryUnits[i];
    if (NULL == pUnit || NULL == pUnit->pLogicSubplan || pUnit->pLogicSubplan->pushedDown) {
      continue;
    }

    // 3.0 creates a stream calc subquery after the root physical plan has
    // consumed its group IDs. Rebase the retained child context here to keep
    // reader subplans and exchange source ranges in the same ID sequence.
    if (pCxt->streamCxt.isCalc) {
      if (pCxt->groupId >= INT32_MAX - 1) {
        TAOS_CHECK_EXIT(TSDB_CODE_PLAN_INTERNAL_ERROR);
      }
      pUnit->pCtx->groupId = pCxt->groupId + 1;
    }
    TAOS_CHECK_EXIT(planBuildPhysiForUnit(pUnit, pExecNodeList, paraExecutionAnalyzed));
    if (pCxt->streamCxt.isCalc) {
      if (pUnit->pCtx->groupId >= INT32_MAX - 1) {
        TAOS_CHECK_EXIT(TSDB_CODE_PLAN_INTERNAL_ERROR);
      }
      pCxt->groupId = pUnit->pCtx->groupId + 1;
    }
  }
  TAOS_CHECK_EXIT(planAppendCorrelationTemplates(pState));
  TAOS_CHECK_EXIT(planAppendRetainedSubqueryPlans(pState));

  *pPlan = pState->rootUnit.pPhysiPlan;
  pState->rootUnit.pPhysiPlan = NULL;
  // No node may leave the planner without a decided block handoff mode. Validating the finished
  // plan here makes that a property of the plan rather than of each construction site, and rejects
  // a TRANSFER node whose operator has no refill hook before the plan is shipped to a vnode.
  TAOS_CHECK_EXIT(qPlanValidateBlockHandoff(*pPlan));
  TAOS_CHECK_EXIT(dumpQueryPlan(*pPlan));

  pCxt->pSubqueryState = NULL;
  pCxt->subqueryIndex = -1;
  taosMemoryFree(pOldToNew);
  pOldToNew = NULL;
  planDestroySubqueryState(pState, false);
  pState = NULL;
  (void)nodesReleaseAllocator(pCxt->allocatorId);
  allocatorReleased = true;

_exit:
  if (TSDB_CODE_SUCCESS != code) {
    pCxt->pSubqueryState = NULL;
    pCxt->subqueryIndex = -1;
    taosMemoryFree(pOldToNew);
    planDestroySubqueryState(pState, true);
    if (!allocatorReleased) {
      (void)nodesReleaseAllocator(pCxt->allocatorId);
    }
    planError("QID:0x%" PRIx64 ", qCreateQueryPlan failed at line:%d, code:%s", pCxt->queryId, lino, tstrerror(code));
  }

  terrno = code;
  return code;
}

/** Add vgId to exchange's childrenVgIds if not present. */
static int32_t addVgIdToExchange(SExchangePhysiNode* pExchange, int32_t vgId) {
  int32_t code = TSDB_CODE_SUCCESS;
  int32_t lino = 0;

  if (NULL == pExchange->childrenVgIds) {
    pExchange->childrenVgIds = taosArrayInit(4, sizeof(int32_t));
    QUERY_CHECK_NULL(pExchange->childrenVgIds, code, lino, _end, terrno);
  }

  int32_t vgCnt = (int32_t)taosArrayGetSize(pExchange->childrenVgIds);
  for (int32_t i = 0; i < vgCnt; ++i) {
    const int32_t* pCurr = taosArrayGet(pExchange->childrenVgIds, i);
    if (pCurr && *pCurr == vgId) {
      return TSDB_CODE_SUCCESS;
    }
  }
  QUERY_CHECK_NULL(taosArrayPush(pExchange->childrenVgIds, &vgId), code, lino,
                   _end, terrno);

_end:
  if (TSDB_CODE_SUCCESS != code) {
    planError("%s, failed to add vgId to exchange at line %d, code:%d",
              __func__, lino, code);
  }
  return code;
}

/*
 * Stamp the exchange's handoff decision onto one of its sources.
 *
 * The source is the consumer's only description of how the producer will publish blocks, and it
 * is built (and rebuilt) by the scheduler long after the plan was created. Deriving it from the
 * exchange every time, rather than copying it from whatever source happened to be at hand, keeps
 * the two ends of the exchange from disagreeing after a task is rerouted or restarted.
 */
static void setSourceBlockHandoff(const SExchangePhysiNode* pExchange, SDownstreamSourceNode* pSource) {
  if (pExchange == NULL || pSource == NULL) {
    return;
  }

  pSource->blockHandoff = pExchange->localBlockExchange ? BLOCK_HANDOFF_TRANSFER : BLOCK_HANDOFF_COPY;
}

static int32_t setSubplanExecutionNode(SPhysiNode* pNode, int32_t groupId,
                                       SDownstreamSourceNode* pSource) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (QUERY_NODE_PHYSICAL_PLAN_EXCHANGE == nodeType(pNode)) {
    SExchangePhysiNode* pExchange = (SExchangePhysiNode*)pNode;
    if (groupId >= pExchange->srcStartGroupId && groupId <= pExchange->srcEndGroupId) {
      code = addVgIdToExchange(pExchange, pSource->addr.nodeId);
      if (TSDB_CODE_SUCCESS != code) {
        planError("%s, failed to add vgId to exchange at line %d, code:%d",
                  __func__, __LINE__, code);
        return code;
      }

      SNode* pNew = NULL;
      code = nodesCloneNode((SNode*)pSource, &pNew);
      if (TSDB_CODE_SUCCESS == code) {
        setSourceBlockHandoff(pExchange, (SDownstreamSourceNode*)pNew);
        return nodesListMakeStrictAppend(&pExchange->pSrcEndPoints, pNew);
      }
    }
  } else if (QUERY_NODE_PHYSICAL_PLAN_MERGE == nodeType(pNode)) {
    SMergePhysiNode* pMerge = (SMergePhysiNode*)pNode;
    bool onlyExchangeChildren = true;
    SNode* pMergeChild = NULL;
    FOREACH(pMergeChild, pMerge->node.pChildren) {
      if (QUERY_NODE_PHYSICAL_PLAN_EXCHANGE != nodeType(pMergeChild)) {
        onlyExchangeChildren = false;
        break;
      }
    }
    if (onlyExchangeChildren && pMerge->srcGroupId <= groupId && pMerge->srcEndGroupId >= groupId) {
      /*
       * One merge channel is one producer task. A producer may publish several output shards
       * (its execution slices), and every one of them belongs to the same channel: append to
       * the exchange that already carries this producer instead of taking the next exchange,
       * which would scatter one producer's slices across channels and interleave their rows
       * (a sort merge then sees each channel's rows out of order).
       */
      SExchangePhysiNode* pMergeExchange = NULL;
      SNode*              pExchangeNode = NULL;
      FOREACH(pExchangeNode, pMerge->node.pChildren) {
        SExchangePhysiNode* pCandidate = (SExchangePhysiNode*)pExchangeNode;
        SNode*              pSourceNode = NULL;
        FOREACH(pSourceNode, pCandidate->pSrcEndPoints) {
          SDownstreamSourceNode* pExisting = (SDownstreamSourceNode*)pSourceNode;
          if (NULL != pExisting && pExisting->clientId == pSource->clientId &&
              pExisting->taskId == pSource->taskId) {
            pMergeExchange = pCandidate;
            break;
          }
        }
        if (NULL != pMergeExchange) {
          break;
        }
      }
      if (NULL == pMergeExchange) {
        pMergeExchange = (SExchangePhysiNode*)nodesListGetNode(pMerge->node.pChildren, pMerge->numOfChannels - 1);
        if (1 == pMerge->numOfChannels) {
          pMerge->numOfChannels = LIST_LENGTH(pMerge->node.pChildren);
        } else {
          --(pMerge->numOfChannels);
        }
        if (NULL == pMergeExchange) {
          planError("%s no merge channel left for source, groupId:%d", __func__, groupId);
          return TSDB_CODE_PLAN_INTERNAL_ERROR;
        }
      }
      code = addVgIdToExchange(pMergeExchange, pSource->addr.nodeId);
      if (TSDB_CODE_SUCCESS != code) {
        planError("%s, failed to add vgId to merge exchange at line %d, code:%d",
                  __func__, __LINE__, code);
        return code;
      }

      SNode* pNew = NULL;
      code = nodesCloneNode((SNode*)pSource, &pNew);
      if (TSDB_CODE_SUCCESS == code) {
        setSourceBlockHandoff(pMergeExchange, (SDownstreamSourceNode*)pNew);
        return nodesListMakeStrictAppend(&pMergeExchange->pSrcEndPoints, pNew);
      }
    }
  }

  SNode* pChild = NULL;
  if (TSDB_CODE_SUCCESS == code) {
  FOREACH(pChild, pNode->pChildren) {
      if (TSDB_CODE_SUCCESS != (code = setSubplanExecutionNode((SPhysiNode*)pChild, groupId, pSource))) {
        return code;
      }
    }
  }
  return code;
}

int32_t qContinuePlanPostQuery(void* pPostPlan) {
  // TODO
  return TSDB_CODE_SUCCESS;
}

int32_t qSetSubplanExecutionNode(SSubplan* subplan, int32_t groupId, SDownstreamSourceNode* pSource) {
  planDebug("QID:0x%" PRIx64 ", set subplan execution node, groupId:%d", subplan->id.queryId, groupId);
  return setSubplanExecutionNode(subplan->pNode, groupId, pSource);
}

static bool isSameExecutionSource(const SDownstreamSourceNode* pSource, uint64_t clientId, uint64_t taskId) {
  return NULL != pSource && pSource->clientId == clientId && pSource->taskId == taskId;
}

static int32_t buildExecutionSourceList(const SExchangePhysiNode* pExchange, const SArray* pSources,
                                        SNodeList** ppList) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (NULL == pSources || NULL == ppList || taosArrayGetSize(pSources) <= 0) {
    planError("%s invalid runtime source list:%p", __func__, pSources);
    return TSDB_CODE_INVALID_PARA;
  }

  for (int32_t i = 0; i < taosArrayGetSize(pSources); ++i) {
    SDownstreamSourceNode* pSource = taosArrayGet(pSources, i);
    SNode*                  pClone = NULL;
    if (NULL == pSource || QUERY_NODE_DOWNSTREAM_SOURCE != pSource->type) {
      code = TSDB_CODE_INVALID_PARA;
      break;
    }

    code = nodesCloneNode((SNode*)pSource, &pClone);
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }

    setSourceBlockHandoff(pExchange, (SDownstreamSourceNode*)pClone);

    code = nodesListMakeStrictAppend(ppList, pClone);
    if (TSDB_CODE_SUCCESS != code) {
      break;
    }
  }

  if (TSDB_CODE_SUCCESS != code) {
    NODES_DESTORY_LIST(*ppList);
    planError("%s failed to clone runtime source list, code:%s", __func__, tstrerror(code));
  }
  return code;
}

static void rebuildExchangeVgIds(SExchangePhysiNode* pExchange) {
  SArray* pVgIds = NULL;

  if (NULL == pExchange || NULL == pExchange->pSrcEndPoints) {
    return;
  }

  pVgIds = taosArrayInit(LIST_LENGTH(pExchange->pSrcEndPoints), sizeof(int32_t));
  if (NULL == pVgIds) {
    planError("%s failed to rebuild exchange vnode ids", __func__);
    return;
  }

  SNode* pNode = NULL;
  FOREACH(pNode, pExchange->pSrcEndPoints) {
    SDownstreamSourceNode* pSource = (SDownstreamSourceNode*)pNode;
    if (QUERY_NODE_DOWNSTREAM_SOURCE != nodeType(pNode)) {
      continue;
    }

    bool found = false;
    for (int32_t i = 0; i < taosArrayGetSize(pVgIds); ++i) {
      int32_t* pVgId = taosArrayGet(pVgIds, i);
      if (NULL != pVgId && *pVgId == pSource->addr.nodeId) {
        found = true;
        break;
      }
    }
    if (!found && NULL == taosArrayPush(pVgIds, &pSource->addr.nodeId)) {
      taosArrayDestroy(pVgIds);
      planError("%s failed to append exchange vnode id", __func__);
      return;
    }
  }

  taosArrayDestroy(pExchange->childrenVgIds);
  pExchange->childrenVgIds = pVgIds;
}

static int32_t replaceExecutionSource(SPhysiNode* pNode, int32_t groupId, uint64_t clientId, uint64_t taskId,
                                      const SArray* pSources, bool* pReplaced) {
  int32_t code = TSDB_CODE_SUCCESS;

  if (QUERY_NODE_PHYSICAL_PLAN_EXCHANGE == nodeType(pNode)) {
    SExchangePhysiNode* pExchange = (SExchangePhysiNode*)pNode;
    if (groupId >= pExchange->srcStartGroupId && groupId <= pExchange->srcEndGroupId &&
        NULL != pExchange->pSrcEndPoints) {
      bool   found = false;
      SNode* pEndpoint = NULL;
      FOREACH(pEndpoint, pExchange->pSrcEndPoints) {
        if (QUERY_NODE_DOWNSTREAM_SOURCE == nodeType(pEndpoint) &&
            isSameExecutionSource((SDownstreamSourceNode*)pEndpoint, clientId, taskId)) {
          found = true;
          break;
        }
      }

      if (found) {
        SNodeList* pNewSources = NULL;
        code = buildExecutionSourceList(pExchange, pSources, &pNewSources);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }

        WHERE_EACH(pEndpoint, pExchange->pSrcEndPoints) {
          if (QUERY_NODE_DOWNSTREAM_SOURCE == nodeType(pEndpoint) &&
              isSameExecutionSource((SDownstreamSourceNode*)pEndpoint, clientId, taskId)) {
            ERASE_NODE(pExchange->pSrcEndPoints);
          } else {
            WHERE_NEXT;
          }
        }
        code = nodesListStrictAppendList(pExchange->pSrcEndPoints, pNewSources);
        if (TSDB_CODE_SUCCESS != code) {
          return code;
        }
        rebuildExchangeVgIds(pExchange);
        *pReplaced = true;
      }
    }
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    code = replaceExecutionSource((SPhysiNode*)pChild, groupId, clientId, taskId, pSources, pReplaced);
    if (TSDB_CODE_SUCCESS != code) {
      return code;
    }
  }
  return TSDB_CODE_SUCCESS;
}

int32_t qReplaceSubplanExecutionNodeForTask(SSubplan* pSubplan, int32_t groupId, uint64_t clientId, uint64_t taskId,
                                            const SArray* pSources, bool* pReplaced) {
  if (NULL == pSubplan || NULL == pSubplan->pNode || NULL == pSources || NULL == pReplaced ||
      taosArrayGetSize(pSources) <= 0) {
    planError("%s invalid parameter, subplan:%p, sources:%p, replaced:%p", __func__, pSubplan, pSources, pReplaced);
    return TSDB_CODE_INVALID_PARA;
  }

  *pReplaced = false;
  planDebug("QID:0x%" PRIx64 ", replace subplan execution source, groupId:%d, clientId:%" PRIu64 ", taskId:%" PRIu64,
            pSubplan->id.queryId, groupId, clientId, taskId);
  return replaceExecutionSource(pSubplan->pNode, groupId, clientId, taskId, pSources, pReplaced);
}

static void clearSubplanExecutionNode(SPhysiNode* pNode) {
  if (QUERY_NODE_PHYSICAL_PLAN_EXCHANGE == nodeType(pNode)) {
    SExchangePhysiNode* pExchange = (SExchangePhysiNode*)pNode;
    NODES_DESTORY_LIST(pExchange->pSrcEndPoints);
    taosArrayDestroy(pExchange->childrenVgIds);
    pExchange->childrenVgIds = NULL;
  } else if (QUERY_NODE_PHYSICAL_PLAN_MERGE == nodeType(pNode)) {
    SMergePhysiNode* pMerge = (SMergePhysiNode*)pNode;
    pMerge->numOfChannels = LIST_LENGTH(pMerge->node.pChildren);
    SNode* pChild = NULL;
    FOREACH(pChild, pMerge->node.pChildren) {
      if (QUERY_NODE_PHYSICAL_PLAN_EXCHANGE == nodeType(pChild)) {
        NODES_DESTORY_LIST(((SExchangePhysiNode*)pChild)->pSrcEndPoints);
        taosArrayDestroy(((SExchangePhysiNode*)pChild)->childrenVgIds);
        ((SExchangePhysiNode*)pChild)->childrenVgIds = NULL;
      }
    }
  }

  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) { clearSubplanExecutionNode((SPhysiNode*)pChild); }
}

void qClearSubplanExecutionNode(SSubplan* pSubplan) {
  planDebug("QID:0x%" PRIx64 ", clear subplan execution node, groupId:%d", pSubplan->id.queryId, pSubplan->id.groupId);
  clearSubplanExecutionNode(pSubplan->pNode);
}

int32_t qSubPlanToString(const SSubplan* pSubplan, char** pStr, int32_t* pLen) {
  if (SUBPLAN_TYPE_MODIFY == pSubplan->subplanType && NULL == pSubplan->pNode) {
    SDataInserterNode* insert = (SDataInserterNode*)pSubplan->pDataSink;
    *pLen = insert->size;
    *pStr = insert->pData;
    insert->pData = NULL;
    return TSDB_CODE_SUCCESS;
  }
  return nodesNodeToString((const SNode*)pSubplan, false, pStr, pLen);
}

int32_t qStringToSubplan(const char* pStr, SSubplan** pSubplan) { return nodesStringToNode(pStr, (SNode**)pSubplan); }

static int32_t wrapSubplanMsg(const SSubplan* pSubplan, int32_t code, char** pStr, int32_t* pLen) {
  if (TSDB_CODE_SUCCESS != code || !pSubplan->requiresAncestorContext) {
    return code;
  }

  // The outer TLV type is deliberately unknown to older nodes, which must reject this plan before execution.
  const int32_t envelopeLen = sizeof(int16_t) + sizeof(int32_t);
  if (*pLen > INT32_MAX - envelopeLen) {
    taosMemoryFreeClear(*pStr);
    *pLen = 0;
    return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
  }
  char* pWrapped = taosMemoryMalloc(envelopeLen + *pLen);
  if (NULL == pWrapped) {
    code = terrno;
    taosMemoryFreeClear(*pStr);
    *pLen = 0;
    return code;
  }
  int16_t type = htons(INT16_MAX);
  int32_t length = htonl(*pLen);
  memcpy(pWrapped, &type, sizeof(type));
  memcpy(pWrapped + sizeof(type), &length, sizeof(length));
  memcpy(pWrapped + envelopeLen, *pStr, *pLen);
  taosMemoryFree(*pStr);
  *pStr = pWrapped;
  *pLen += envelopeLen;
  return TSDB_CODE_SUCCESS;
}

int32_t qSubPlanBuildInvariantBody(const SSubplan* pPlan, char** ppBody, int32_t* pLen) {
  return nodesSubplanInvariantToMsg(pPlan, ppBody, pLen);
}

int32_t qSubPlanAssembleMsg(const SSubplan* pPlan, const char* body, int32_t bodyLen, const SSubplanTarget* target,
                            char** ppMsg, int32_t* pLen) {
  int32_t code = nodesSubplanAssembleMsg(pPlan, body, bodyLen, target, ppMsg, pLen);
  return wrapSubplanMsg(pPlan, code, ppMsg, pLen);
}

int32_t qSubPlanToMsg(const SSubplan* pSubplan, char** pStr, int32_t* pLen) {
  if (NULL == pSubplan) {
    return TSDB_CODE_INVALID_PARA;
  }

  if (SUBPLAN_TYPE_MODIFY == pSubplan->subplanType && NULL == pSubplan->pNode) {
    SDataInserterNode* insert = (SDataInserterNode*)pSubplan->pDataSink;
    *pLen = insert->size;
    *pStr = insert->pData;
    insert->pData = NULL;
    return TSDB_CODE_SUCCESS;
  }

  int32_t code = nodesNodeToMsg((const SNode*)pSubplan, pStr, pLen);
  return wrapSubplanMsg(pSubplan, code, pStr, pLen);
}

static int32_t validateRegexValuePattern(const SValueNode* value, void* charsetCxt) {
  if (value->isNull || value->node.resType.type == TSDB_DATA_TYPE_NULL) return TSDB_CODE_SUCCESS;
  if (value->translate && !IS_VAL_UNSET(value->flag) && value->datum.p != NULL) {
    return taosCheckRegexValue(value->datum.p, value->node.resType.type, charsetCxt);
  }
  return value->literal != NULL ? taosCheckRegexCharset(value->literal, charsetCxt) : TSDB_CODE_SUCCESS;
}

static int32_t validateRegexNode(const SNode* pNode) {
  if (nodeType(pNode) == QUERY_NODE_OPERATOR) {
    const SOperatorNode* op = (const SOperatorNode*)pNode;
    if (nodesIsMatchRegularOp(op)) {
      int32_t code = taosCheckRegexLocale(op->charsetCxt);
      if (code != 0 || op->pRight == NULL || nodeType(op->pRight) != QUERY_NODE_VALUE) return code;
      return validateRegexValuePattern((const SValueNode*)op->pRight, op->charsetCxt);
    }
  } else if (nodeType(pNode) == QUERY_NODE_FUNCTION) {
    const SFunctionNode* func = (const SFunctionNode*)pNode;
    EFunctionType type = fmGetFuncTypeFromId(func->funcId);
    // regexp_in_set(pattern, set [, sep]); regexp_extract(str, pattern [, group]).
    int32_t patIdx = type == FUNCTION_TYPE_REGEXP_IN_SET ? 0 : type == FUNCTION_TYPE_REGEXP_EXTRACT ? 1 : -1;
    if (patIdx < 0) return TSDB_CODE_SUCCESS;
    if (type == FUNCTION_TYPE_REGEXP_EXTRACT) {
      const SNode* group = nodesListGetNode(func->pParameterList, 2);
      if (group != NULL && nodeType(group) == QUERY_NODE_VALUE) {
        const SValueNode* value = (const SValueNode*)group;
        // An explicit NULL group returns NULL without evaluating the pattern.
        if (value->isNull || value->node.resType.type == TSDB_DATA_TYPE_NULL) return TSDB_CODE_SUCCESS;
      }
    }
    int32_t code = taosCheckRegexLocale(func->charsetCxt);
    if (code != 0) return code;
    const SNode* patNode = nodesListGetNode(func->pParameterList, patIdx);
    if (patNode == NULL || nodeType(patNode) != QUERY_NODE_VALUE) return TSDB_CODE_SUCCESS;
    return validateRegexValuePattern((const SValueNode*)patNode, func->charsetCxt);
  }
  return TSDB_CODE_SUCCESS;
}

int32_t qMsgToSubplan(const char* pStr, int32_t len, SSubplan** pSubplan) {
  if (NULL == pStr || NULL == pSubplan || len <= 0) {
    return TSDB_CODE_QRY_INVALID_MSG;
  }

  const int32_t envelopeLen = sizeof(int16_t) + sizeof(int32_t);
  bool wrapped = false;
  if (len >= sizeof(int16_t)) {
    int16_t type = 0;
    memcpy(&type, pStr, sizeof(type));
    wrapped = INT16_MAX == ntohs(type);
  }
  if (wrapped) {
    if (len < envelopeLen) {
      return TSDB_CODE_QRY_INVALID_MSG;
    }
    int32_t length = 0;
    memcpy(&length, pStr + sizeof(int16_t), sizeof(length));
    if (ntohl(length) != len - envelopeLen) {
      return TSDB_CODE_QRY_INVALID_MSG;
    }
    pStr += envelopeLen;
    len -= envelopeLen;
  }

  int32_t code = nodesMsgToNodeWithValidator(pStr, len, (SNode**)pSubplan, validateRegexNode);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (NULL == *pSubplan) {
    return TSDB_CODE_QRY_INVALID_MSG;
  }
  if (wrapped != (*pSubplan)->requiresAncestorContext) {
    nodesDestroyNode((SNode*)*pSubplan);
    *pSubplan = NULL;
    return TSDB_CODE_QRY_INVALID_CORRELATION_NODE;
  }
  return TSDB_CODE_SUCCESS;
}

SQueryPlan* qStringToQueryPlan(const char* pStr) {
  SQueryPlan* pPlan = NULL;
  if (TSDB_CODE_SUCCESS != nodesStringToNode(pStr, (SNode**)&pPlan)) {
    return NULL;
  }
  return pPlan;
}

void qDestroyQueryPlan(SQueryPlan* pPlan) { nodesDestroyNode((SNode*)pPlan); }

static bool streamReuseReaderExpr(const SNode* pNode, const SScanPhysiNode* pScan, bool allowPartitionPlaceholder);

static bool streamReuseReaderExprs(const SNodeList* pList, const SScanPhysiNode* pScan,
                                   bool allowPartitionPlaceholder) {
  SNode* pNode = NULL;
  FOREACH(pNode, pList) {
    if (!streamReuseReaderExpr(pNode, pScan, allowPartitionPlaceholder)) return false;
  }
  return true;
}

static bool streamReusePartitionPlaceholder(const SNode* pNode) {
  if (pNode == NULL || nodeType(pNode) != QUERY_NODE_FUNCTION) return false;
  const SFunctionNode* pFunc = (const SFunctionNode*)pNode;
  if (pFunc->funcType != FUNCTION_TYPE_PLACEHOLDER_COLUMN || pFunc->node.relatedTo != 0 || pFunc->pOver != NULL ||
      LIST_LENGTH(pFunc->pParameterList) != 2)
    return false;
  const SNode* pValue = nodesListGetNode(pFunc->pParameterList, 0);
  const SNode* pIndex = nodesListGetNode(pFunc->pParameterList, 1);
  return pValue != NULL && nodeType(pValue) == QUERY_NODE_VALUE && ((const SValueNode*)pValue)->isNull &&
         pIndex != NULL && nodeType(pIndex) == QUERY_NODE_VALUE && ((const SValueNode*)pIndex)->translate &&
         !((const SValueNode*)pIndex)->isNull && ((const SValueNode*)pIndex)->datum.i > 0;
}

static bool streamReuseReaderExpr(const SNode* pNode, const SScanPhysiNode* pScan, bool allowPartitionPlaceholder) {
  if (pNode == NULL) return true;
  switch (nodeType(pNode)) {
    case QUERY_NODE_TARGET: {
      const STargetNode* pTarget = (const STargetNode*)pNode;
      return pTarget->pExpr != NULL && streamReuseReaderExpr(pTarget->pExpr, pScan, allowPartitionPlaceholder);
    }
    case QUERY_NODE_COLUMN: {
      const SColumnNode* pCol = (const SColumnNode*)pNode;
      return (pCol->colType == COLUMN_TYPE_COLUMN || pCol->colType == COLUMN_TYPE_TAG) && pCol->colId > 0 &&
             (pCol->tableId == pScan->uid || pCol->tableId == pScan->suid) && !pCol->hasDep && !pCol->hasRef &&
             pCol->node.relatedTo == 0;
    }
    case QUERY_NODE_VALUE: {
      const SValueNode* pValue = (const SValueNode*)pNode;
      return pValue->translate && pValue->node.resType.type > TSDB_DATA_TYPE_NULL &&
             pValue->node.resType.type < TSDB_DATA_TYPE_MAX && pValue->placeholderNo == 0 &&
             pValue->node.relatedTo == 0 && !IS_VAL_UNSET(pValue->flag) && !IS_TIME_OFFSET_VAL(pValue->flag) &&
             !IS_RAW_SQL_FRAG(pValue->flag);
    }
    case QUERY_NODE_OPERATOR: {
      const SOperatorNode* pOp = (const SOperatorNode*)pNode;
      if (pOp->node.relatedTo != 0 || pOp->pLeft == NULL) return false;
      if (allowPartitionPlaceholder && pOp->opType == OP_TYPE_EQUAL && pOp->pRight != NULL &&
          (streamReusePartitionPlaceholder(pOp->pLeft) || streamReusePartitionPlaceholder(pOp->pRight))) {
        const SNode* pOther = streamReusePartitionPlaceholder(pOp->pLeft) ? pOp->pRight : pOp->pLeft;
        return pOther != NULL && nodeType(pOther) == QUERY_NODE_COLUMN && streamReuseReaderExpr(pOther, pScan, false);
      }
      switch (pOp->opType) {
        case OP_TYPE_ADD:
        case OP_TYPE_SUB:
        case OP_TYPE_MULTI:
        case OP_TYPE_DIV:
        case OP_TYPE_REM:
        case OP_TYPE_INT_DIV:
        case OP_TYPE_BIT_AND:
        case OP_TYPE_BIT_OR:
        case OP_TYPE_BIT_XOR:
        case OP_TYPE_BIT_LSHIFT:
        case OP_TYPE_BIT_RSHIFT:
        case OP_TYPE_GREATER_THAN:
        case OP_TYPE_GREATER_EQUAL:
        case OP_TYPE_LOWER_THAN:
        case OP_TYPE_LOWER_EQUAL:
        case OP_TYPE_EQUAL:
        case OP_TYPE_NOT_EQUAL:
        case OP_TYPE_LIKE:
        case OP_TYPE_NOT_LIKE:
          return pOp->pRight != NULL && streamReuseReaderExpr(pOp->pLeft, pScan, allowPartitionPlaceholder) &&
                 streamReuseReaderExpr(pOp->pRight, pScan, allowPartitionPlaceholder);
        case OP_TYPE_MINUS:
        case OP_TYPE_BIT_NOT:
        case OP_TYPE_IS_NULL:
        case OP_TYPE_IS_NOT_NULL:
          return pOp->pRight == NULL && streamReuseReaderExpr(pOp->pLeft, pScan, allowPartitionPlaceholder);
        default:
          return false;
      }
    }
    case QUERY_NODE_LOGIC_CONDITION: {
      const SLogicConditionNode* pCond = (const SLogicConditionNode*)pNode;
      return pCond->node.relatedTo == 0 &&
             (pCond->condType == LOGIC_COND_TYPE_AND || pCond->condType == LOGIC_COND_TYPE_OR ||
              pCond->condType == LOGIC_COND_TYPE_NOT) &&
             LIST_LENGTH(pCond->pParameterList) > 0 &&
             streamReuseReaderExprs(pCond->pParameterList, pScan, allowPartitionPlaceholder);
    }
    default:
      // Functions (including context placeholders), subqueries and unknown expressions are unproven.
      return false;
  }
}

static bool streamReuseReader(const SSubplan* pReader, bool allowPartitionPlaceholder) {
  if (pReader->subplanType != SUBPLAN_TYPE_SCAN || pReader->dynTbname || pReader->pVTables != NULL ||
      LIST_LENGTH(pReader->pSubQ) != 0 || LIST_LENGTH(pReader->pChildren) != 0 || pReader->pNode == NULL ||
      nodeType(pReader->pNode) != QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN) {
    return false;
  }
  const STableScanPhysiNode* pTable = (const STableScanPhysiNode*)pReader->pNode;
  const SScanPhysiNode*      pScan = &pTable->scan;
  const SPhysiNode*          pNode = &pScan->node;
  if (pScan->uid == 0 ||
      (pScan->tableType != TSDB_SUPER_TABLE && pScan->tableType != TSDB_CHILD_TABLE &&
       pScan->tableType != TSDB_NORMAL_TABLE) ||
      pScan->virtualStableScan || pScan->useTriggerTableList || pNode->dynamicOp ||
      LIST_LENGTH(pNode->pChildren) != 0 || pNode->pLimit != NULL || pNode->pSlimit != NULL ||
      LIST_LENGTH(pScan->pScanCols) == 0 || pTable->scanSeq[0] != 1 || pTable->scanSeq[1] != 0 || pTable->ratio != 1 ||
      pTable->scanRange.skey > pTable->scanRange.ekey || pTable->pExtScanRange != NULL || pTable->interval != 0 ||
      pTable->sliding != 0 || (allowPartitionPlaceholder && pTable->pDynamicScanFuncs != NULL)) {
    return false;
  }
  // requiresAncestorContext is a transport requirement, not an expression dependency.
  return streamReuseReaderExpr(pReader->pTagCond, pScan, allowPartitionPlaceholder) &&
         streamReuseReaderExpr(pReader->pTagIndexCond, pScan, allowPartitionPlaceholder) &&
         streamReuseReaderExpr(pNode->pConditions, pScan, allowPartitionPlaceholder) &&
         streamReuseReaderExpr(pTable->pPrimaryCond, pScan, false) &&
         streamReuseReaderExpr(pTable->pTimeRange, pScan, false) &&
         streamReuseReaderExpr(pTable->pExtTimeRange, pScan, false) &&
         streamReuseReaderExpr(pTable->pSubtable, pScan, false) &&
         streamReuseReaderExprs(pScan->pScanCols, pScan, false) &&
         streamReuseReaderExprs(pScan->pScanPseudoCols, pScan, false) &&
         streamReuseReaderExprs(pTable->pDynamicScanFuncs, pScan, false) &&
         streamReuseReaderExprs(pTable->pGroupTags, pScan, false) &&
         streamReuseReaderExprs(pTable->pTags, pScan, false);
}

static bool streamReuseExchange(const SExchangePhysiNode* pExchange, const SSubplan* pRunner, const SNodeList* pReaders,
                                bool allowPartitionPlaceholder) {
  // A direct table input has one execution group, potentially many vgroup Readers.
  if (pExchange->srcStartGroupId != pExchange->srcEndGroupId || pExchange->dynTbname || pExchange->node.dynamicOp ||
      pExchange->node.pConditions != NULL || pExchange->node.pLimit != NULL || pExchange->node.pSlimit != NULL ||
      LIST_LENGTH(pExchange->node.pChildren) != 0)
    return false;
  int32_t references = 0;
  SNode*  pRef = NULL;
  FOREACH(pRef, pRunner->pChildren) {
    if (nodeType(pRef) != QUERY_NODE_VALUE) {
      if (nodeType(pRef) != QUERY_NODE_PHYSICAL_SUBPLAN || ((SSubplan*)pRef)->id.groupId == pExchange->srcStartGroupId)
        return false;
      continue;
    }
    const SValueNode* pValue = (const SValueNode*)pRef;
    if (pValue->node.resType.type != TSDB_DATA_TYPE_BIGINT || !pValue->translate || pValue->isNull ||
        IS_VAL_UNSET(pValue->flag))
      return false;
    int32_t groupId = (int32_t)((uint64_t)pValue->datum.i >> 32);
    int32_t subplanId = (int32_t)((uint64_t)pValue->datum.i & UINT32_MAX);
    if (groupId != pExchange->srcStartGroupId) continue;
    SNode* pOther = NULL;
    FOREACH(pOther, pRunner->pChildren) {
      if (pOther != pRef && nodeType(pOther) == QUERY_NODE_VALUE && ((SValueNode*)pOther)->datum.i == pValue->datum.i)
        return false;
    }
    const SSubplan* pMatch = NULL;
    SNode*          pReaderNode = NULL;
    FOREACH(pReaderNode, pReaders) {
      if (nodeType(pReaderNode) != QUERY_NODE_PHYSICAL_SUBPLAN) return false;
      const SSubplan* pReader = (const SSubplan*)pReaderNode;
      if (pReader->id.queryId == pRunner->id.queryId && pReader->id.groupId == groupId &&
          pReader->id.subplanId == subplanId) {
        if (pMatch != NULL) return false;
        pMatch = pReader;
      }
    }
    if (pMatch == NULL || !streamReuseReader(pMatch, allowPartitionPlaceholder)) return false;
    ++references;
  }
  return references > 0;
}

static void streamSetBroadcastReuse(SPhysiNode* pNode, const SSubplan* pRunner, const SNodeList* pReaders,
                                    bool multiGroupJoinQualified) {
  if (pNode == NULL) return;
  if (nodeType(pNode) == QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN && ((SHashJoinPhysiNode*)pNode)->multiGroupJoin) {
    multiGroupJoinQualified = true;
  }
  if (nodeType(pNode) == QUERY_NODE_PHYSICAL_PLAN_HASH_EXTERNAL ||
      nodeType(pNode) == QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL) {
    SExternalWindowPhysiNode* pWindow = (SExternalWindowPhysiNode*)pNode;
    pWindow->broadcastInputReusable = false;
    pWindow->broadcastReaderBatch = false;
    SNode* pChild = nodesListGetNode(pNode->pChildren, 0);
    if (nodeType(pNode) != QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_EXTERNAL &&
        pWindow->extWinInputMode == EXT_WIN_INPUT_BROADCAST && !pWindow->calcWithPartition &&
        pWindow->pSubquery == NULL && !pWindow->window.indefRowsFunc && pWindow->window.pFuncs == NULL &&
        LIST_LENGTH(pNode->pChildren) == 1 && pChild != NULL && nodeType(pChild) == QUERY_NODE_PHYSICAL_PLAN_EXCHANGE) {
      pWindow->broadcastInputReusable = streamReuseExchange((SExchangePhysiNode*)pChild, pRunner, pReaders, false);
      if (multiGroupJoinQualified && pWindow->pWindowConditions == NULL) {
        pWindow->broadcastReaderBatch = streamReuseExchange((SExchangePhysiNode*)pChild, pRunner, pReaders, true);
      }
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    streamSetBroadcastReuse((SPhysiNode*)pChild, pRunner, pReaders, multiGroupJoinQualified);
  }
}

int32_t qSetStreamBroadcastReuse(SSubplan* pRunner, const SNodeList* pReaderSubplans) {
  if (pRunner == NULL || nodeType(pRunner) != QUERY_NODE_PHYSICAL_SUBPLAN) return TSDB_CODE_INVALID_PARA;
  streamSetBroadcastReuse(pRunner->pNode, pRunner, pReaderSubplans, pRunner->inheritedMultiGroupJoin);
  return TSDB_CODE_SUCCESS;
}

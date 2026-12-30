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

// FQ remotePlan logic-node TLV round-trip tests (T1).
//
// SFederatedScanPhysiNode.pRemotePlan carries a *logic* sub-tree that is
// serialized over the wire (TLV) to the executor.  Before T1, logic-plan
// operators had no TLV codec and were silently dropped on deserialization
// (the JSON path used by EXPLAIN masked the gap).  These tests assert the
// minimal field set survives a nodesNodeToMsg → nodesMsgToNode round-trip.

#include <gtest/gtest.h>
#include <memory>

#include "functionMgt.h"
#include "nodes.h"
#include "plannodes.h"
#include "querynodes.h"

using namespace std;

namespace {

SNode* makeColumn(const char* name) {
  SColumnNode* pCol = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_COLUMN, (SNode**)&pCol);
  if (TSDB_CODE_SUCCESS != code) {
    ADD_FAILURE() << "failed to create column node, code=" << code;
    return NULL;
  }
  snprintf(pCol->colName, sizeof(pCol->colName), "%s", name);
  pCol->node.resType.type = TSDB_DATA_TYPE_INT;
  pCol->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_INT].bytes;
  return (SNode*)pCol;
}

SNode* makeQualifiedColumn(const char* tableAlias, const char* name) {
  SColumnNode* pCol = (SColumnNode*)makeColumn(name);
  if (NULL == pCol) return NULL;
  snprintf(pCol->tableAlias, sizeof(pCol->tableAlias), "%s", tableAlias);
  return (SNode*)pCol;
}

SNode* makeBinaryOp(EOperatorType opType, SNode* pLeft, SNode* pRight) {
  if (NULL == pLeft || NULL == pRight) {
    ADD_FAILURE() << "cannot create binary operator with a missing operand";
    nodesDestroyNode(pLeft);
    nodesDestroyNode(pRight);
    return NULL;
  }
  SOperatorNode* pOp = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_OPERATOR, (SNode**)&pOp);
  if (TSDB_CODE_SUCCESS != code) {
    ADD_FAILURE() << "failed to create operator node, code=" << code;
    nodesDestroyNode(pLeft);
    nodesDestroyNode(pRight);
    return NULL;
  }
  pOp->opType = opType;
  pOp->pLeft = pLeft;
  pOp->pRight = pRight;
  pOp->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pOp->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
  return (SNode*)pOp;
}

// Strict append consumes pNode on both success and failure.
bool appendTestNode(SNodeList** ppList, SNode* pNode) {
  if (NULL == pNode) return false;
  int32_t code = nodesListMakeStrictAppend(ppList, pNode);
  if (TSDB_CODE_SUCCESS == code) return true;
  ADD_FAILURE() << "failed to append test node, code=" << code;
  return false;
}

SScanLogicNode* makeJoinScan(const char* table, const char* alias, bool filtered) {
  SScanLogicNode* pScan = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SCAN, (SNode**)&pScan);
  if (TSDB_CODE_SUCCESS != code) {
    ADD_FAILURE() << "failed to create scan node, code=" << code;
    return NULL;
  }
  pScan->scanType = SCAN_TYPE_EXTERNAL;
  for (const char* name : {"id", "val"}) {
    SNode* pColumn = makeQualifiedColumn(alias, name);
    if (NULL == pColumn) {
      nodesDestroyNode((SNode*)pScan);
      return NULL;
    }
    bool appended = appendTestNode(&pScan->pScanCols, pColumn);
    pColumn = NULL;
    if (!appended) {
      nodesDestroyNode((SNode*)pScan);
      return NULL;
    }
  }

  SExtTableNode* pExt = NULL;
  code = nodesMakeNode(QUERY_NODE_EXTERNAL_TABLE, (SNode**)&pExt);
  if (TSDB_CODE_SUCCESS != code) {
    ADD_FAILURE() << "failed to create external table node, code=" << code;
    nodesDestroyNode((SNode*)pScan);
    return NULL;
  }
  snprintf(pExt->remoteTableName, sizeof(pExt->remoteTableName), "%s", table);
  snprintf(pExt->table.tableAlias, sizeof(pExt->table.tableAlias), "%s", alias);
  pExt->sourceType = EXT_SOURCE_MYSQL;
  pScan->pExtTableNode = (SNode*)pExt;

  if (filtered) {
    SNode* pValue = NULL;
    code = nodesMakeValueNodeFromInt64(20, &pValue);
    if (TSDB_CODE_SUCCESS != code) {
      ADD_FAILURE() << "failed to create filter value, code=" << code;
      nodesDestroyNode((SNode*)pScan);
      return NULL;
    }
    SNode* pColumn = makeQualifiedColumn(alias, "val");
    if (NULL == pColumn) {
      nodesDestroyNode(pValue);
      nodesDestroyNode((SNode*)pScan);
      return NULL;
    }
    pScan->node.pConditions = makeBinaryOp(OP_TYPE_GREATER_THAN, pColumn, pValue);
    if (NULL == pScan->node.pConditions) {
      nodesDestroyNode((SNode*)pScan);
      return NULL;
    }
  }
  return pScan;
}

SJoinLogicNode* makeFilteredNestedJoinPlan(EJoinType joinType, bool nestedOnLeft) {
  SScanLogicNode* pNestedLeft = makeJoinScan("nested_left_t", "a", false);
  SScanLogicNode* pNestedRight = makeJoinScan("nested_right_t", "b", false);
  SJoinLogicNode* pNested = NULL;
  SNode*          pValue = NULL;
  SScanLogicNode* pFlat = NULL;
  SJoinLogicNode* pParent = NULL;
  SNode*          pChild = NULL;
  bool            appended = false;
  if (NULL == pNestedLeft || NULL == pNestedRight) {
    nodesDestroyNode((SNode*)pNestedLeft);
    nodesDestroyNode((SNode*)pNestedRight);
    return NULL;
  }
  int32_t code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_JOIN, (SNode**)&pNested);
  if (TSDB_CODE_SUCCESS != code) {
    ADD_FAILURE() << "failed to create nested join, code=" << code;
    nodesDestroyNode((SNode*)pNestedLeft);
    nodesDestroyNode((SNode*)pNestedRight);
    return NULL;
  }
  pNested->joinType = JOIN_TYPE_INNER;
  pNested->subType = JOIN_STYPE_OUTER;
  SNode* pLeftId = makeQualifiedColumn("a", "id");
  SNode* pRightId = makeQualifiedColumn("b", "id");
  if (NULL == pLeftId || NULL == pRightId) {
    nodesDestroyNode(pLeftId);
    nodesDestroyNode(pRightId);
    goto _nested_error;
  }
  pNested->pFullOnCond = makeBinaryOp(OP_TYPE_EQUAL, pLeftId, pRightId);
  if (NULL == pNested->pFullOnCond) goto _nested_error;
  code = nodesMakeValueNodeFromInt64(20, &pValue);
  if (TSDB_CODE_SUCCESS != code) {
    ADD_FAILURE() << "failed to create nested filter value, code=" << code;
    goto _nested_error;
  }
  pNested->node.pConditions =
      makeBinaryOp(OP_TYPE_GREATER_THAN, makeQualifiedColumn("a", "val"), pValue);
  pValue = NULL;
  if (NULL == pNested->node.pConditions) goto _nested_error;
  pChild = (SNode*)pNestedLeft;
  pNestedLeft = NULL;
  appended = appendTestNode(&pNested->node.pChildren, pChild);
  if (!appended) goto _nested_error;
  pChild = (SNode*)pNestedRight;
  pNestedRight = NULL;
  appended = appendTestNode(&pNested->node.pChildren, pChild);
  if (!appended) goto _nested_error;

  pFlat = makeJoinScan("flat_t", "c", false);
  if (NULL == pFlat) goto _nested_error;
  code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_JOIN, (SNode**)&pParent);
  if (TSDB_CODE_SUCCESS != code) {
    ADD_FAILURE() << "failed to create parent join, code=" << code;
    goto _nested_error;
  }
  pParent->joinType = joinType;
  pParent->subType = JOIN_STYPE_OUTER;
  pParent->pFullOnCond = makeBinaryOp(OP_TYPE_EQUAL,
      makeQualifiedColumn(nestedOnLeft ? "a" : "c", "id"),
      makeQualifiedColumn(nestedOnLeft ? "c" : "a", "id"));
  if (NULL == pParent->pFullOnCond) goto _parent_error;
  pChild = (SNode*)(nestedOnLeft ? (SLogicNode*)pNested : (SLogicNode*)pFlat);
  if (nestedOnLeft) pNested = NULL;
  else pFlat = NULL;
  appended = appendTestNode(&pParent->node.pChildren, pChild);
  if (!appended) goto _parent_error;
  pChild = (SNode*)(nestedOnLeft ? (SLogicNode*)pFlat : (SLogicNode*)pNested);
  pNested = NULL;
  pFlat = NULL;
  appended = appendTestNode(&pParent->node.pChildren, pChild);
  if (!appended) goto _parent_error;
  if (!appendTestNode(&pParent->node.pTargets, makeQualifiedColumn("a", "id")) ||
      !appendTestNode(&pParent->node.pTargets, makeQualifiedColumn("c", "id"))) {
    goto _parent_error;
  }
  return pParent;

_parent_error:
  nodesDestroyNode((SNode*)pParent);
_nested_error:
  nodesDestroyNode(pValue);
  nodesDestroyNode((SNode*)pFlat);
  nodesDestroyNode((SNode*)pNested);
  nodesDestroyNode((SNode*)pNestedLeft);
  nodesDestroyNode((SNode*)pNestedRight);
  return NULL;
}

SNode* makeTimestampColumn(const char* name) {
  SColumnNode* pCol = (SColumnNode*)makeColumn(name);
  pCol->node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
  pCol->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_TIMESTAMP].bytes;
  pCol->node.resType.precision = TSDB_TIME_PRECISION_MILLI;
  pCol->colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  pCol->isPrimTs = true;
  return (SNode*)pCol;
}

SNode* makeLimit(int64_t limit, int64_t offset) {
  SLimitNode* pLimit = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_LIMIT, (SNode**)&pLimit), TSDB_CODE_SUCCESS);
  EXPECT_NE(pLimit, nullptr);
  EXPECT_EQ(nodesMakeValueNodeFromInt64(limit, (SNode**)&pLimit->limit), TSDB_CODE_SUCCESS);
  if (offset > 0) {
    EXPECT_EQ(nodesMakeValueNodeFromInt64(offset, (SNode**)&pLimit->offset), TSDB_CODE_SUCCESS);
  }
  return (SNode*)pLimit;
}

// Build: PROJECT(pProjections=[c1]) -> SORT(pSortKeys=[c1]) -> SCAN(EXTERNAL,
// pScanCols=[c1,c2], pExtTableNode, node.pConditions, LIMIT)
SNode* buildRemotePlanTree() {
  // Leaf external scan
  SScanLogicNode* pScan = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SCAN, (SNode**)&pScan), TSDB_CODE_SUCCESS);
  pScan->scanType = SCAN_TYPE_EXTERNAL;
  nodesListMakeStrictAppend(&pScan->pScanCols, makeColumn("c1"));
  nodesListMakeStrictAppend(&pScan->pScanCols, makeColumn("c2"));

  SExtTableNode* pExt = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_EXTERNAL_TABLE, (SNode**)&pExt), TSDB_CODE_SUCCESS);
  snprintf(pExt->sourceName, sizeof(pExt->sourceName), "%s", "mysrc");
  snprintf(pExt->remoteTableName, sizeof(pExt->remoteTableName), "%s", "remote_t");
  pExt->sourceType = 1;
  pScan->pExtTableNode = (SNode*)pExt;

  pScan->node.pConditions = makeColumn("remote_cond");  // minimal WHERE payload consumed by remote SQL rendering

  // Sort above scan
  SSortLogicNode* pSort = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SORT, (SNode**)&pSort), TSDB_CODE_SUCCESS);
  nodesListMakeStrictAppend(&pSort->pSortKeys, makeColumn("c1"));
  nodesListMakeStrictAppend(&pSort->node.pChildren, (SNode*)pScan);

  // Project on top, carrying a LIMIT
  SProjectLogicNode* pProj = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_PROJECT, (SNode**)&pProj), TSDB_CODE_SUCCESS);
  nodesListMakeStrictAppend(&pProj->pProjections, makeColumn("c1"));
  pProj->isSetOpProj = true;
  pProj->isUnionDedup = false;
  pProj->node.pLimit = makeLimit(10, 5);
  nodesListMakeStrictAppend(&pProj->node.pChildren, (SNode*)pSort);

  return (SNode*)pProj;
}

SNode* buildQuotedExternalScanPlan(const char* database, const char* schema, const char* table,
                                   const char* remoteTable, const char* column) {
  SScanLogicNode* pScan = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SCAN, (SNode**)&pScan), TSDB_CODE_SUCCESS);
  pScan->scanType = SCAN_TYPE_EXTERNAL;
  nodesListMakeStrictAppend(&pScan->pScanCols, makeColumn(column));

  SExtTableNode* pExt = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_EXTERNAL_TABLE, (SNode**)&pExt), TSDB_CODE_SUCCESS);
  snprintf(pExt->sourceName, sizeof(pExt->sourceName), "%s", "quoted_source");
  snprintf(pExt->table.dbName, sizeof(pExt->table.dbName), "%s", database);
  snprintf(pExt->schemaName, sizeof(pExt->schemaName), "%s", schema);
  snprintf(pExt->table.tableName, sizeof(pExt->table.tableName), "%s", table);
  snprintf(pExt->remoteTableName, sizeof(pExt->remoteTableName), "%s", remoteTable);
  pScan->pExtTableNode = (SNode*)pExt;

  return (SNode*)pScan;
}

SNode* buildExternalCountPlan(const char* column) {
  SScanLogicNode* pScan = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SCAN, (SNode**)&pScan), TSDB_CODE_SUCCESS);
  pScan->scanType = SCAN_TYPE_EXTERNAL;
  nodesListMakeStrictAppend(&pScan->pScanCols, makeColumn(column));

  SExtTableNode* pExt = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_EXTERNAL_TABLE, (SNode**)&pExt), TSDB_CODE_SUCCESS);
  snprintf(pExt->sourceName, sizeof(pExt->sourceName), "%s", "count_source");
  snprintf(pExt->table.tableName, sizeof(pExt->table.tableName), "%s", "count_t");
  pScan->pExtTableNode = (SNode*)pExt;

  SFunctionNode* pCount = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_FUNCTION, (SNode**)&pCount), TSDB_CODE_SUCCESS);
  snprintf(pCount->functionName, sizeof(pCount->functionName), "%s", "count");
  pCount->funcType = FUNCTION_TYPE_COUNT;
  nodesListMakeStrictAppend(&pCount->pParameterList, makeColumn(column));

  SProjectLogicNode* pProject = NULL;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_PROJECT, (SNode**)&pProject), TSDB_CODE_SUCCESS);
  nodesListMakeStrictAppend(&pProject->pProjections, (SNode*)pCount);
  nodesListMakeStrictAppend(&pProject->node.pChildren, (SNode*)pScan);
  return (SNode*)pProject;
}

}  // namespace

class RemotePlanTlvTest : public testing::Test {};

TEST_F(RemotePlanTlvTest, projectSortScanRoundTrip) {
  SNode* pTree = buildRemotePlanTree();
  ASSERT_NE(pTree, nullptr);

  char*   pMsg = NULL;
  int32_t len = 0;
  ASSERT_EQ(nodesNodeToMsg(pTree, &pMsg, &len), TSDB_CODE_SUCCESS);
  ASSERT_NE(pMsg, nullptr);
  ASSERT_GT(len, 0);

  SNode* pBack = NULL;
  ASSERT_EQ(nodesMsgToNode(pMsg, len, &pBack), TSDB_CODE_SUCCESS);
  ASSERT_NE(pBack, nullptr);

  // Root: PROJECT
  ASSERT_EQ(nodeType(pBack), QUERY_NODE_LOGIC_PLAN_PROJECT);
  SProjectLogicNode* pProj = (SProjectLogicNode*)pBack;
  EXPECT_EQ(LIST_LENGTH(pProj->pProjections), 1);
  EXPECT_TRUE(pProj->isSetOpProj);
  EXPECT_FALSE(pProj->isUnionDedup);
  ASSERT_NE(pProj->node.pLimit, nullptr);
  EXPECT_EQ(((SLimitNode*)pProj->node.pLimit)->limit != NULL
                ? ((SLimitNode*)pProj->node.pLimit)->limit->datum.i
                : -1,
            10);
  ASSERT_EQ(LIST_LENGTH(pProj->node.pChildren), 1);

  // Child: SORT
  SNode* pSortBack = nodesListGetNode(pProj->node.pChildren, 0);
  ASSERT_EQ(nodeType(pSortBack), QUERY_NODE_LOGIC_PLAN_SORT);
  SSortLogicNode* pSort = (SSortLogicNode*)pSortBack;
  EXPECT_EQ(LIST_LENGTH(pSort->pSortKeys), 1);
  ASSERT_EQ(LIST_LENGTH(pSort->node.pChildren), 1);

  // Leaf: SCAN
  SNode* pScanBack = nodesListGetNode(pSort->node.pChildren, 0);
  ASSERT_EQ(nodeType(pScanBack), QUERY_NODE_LOGIC_PLAN_SCAN);
  SScanLogicNode* pScan = (SScanLogicNode*)pScanBack;
  EXPECT_EQ(pScan->scanType, SCAN_TYPE_EXTERNAL);
  EXPECT_EQ(LIST_LENGTH(pScan->pScanCols), 2);
  ASSERT_NE(pScan->pExtTableNode, nullptr);
  EXPECT_EQ(nodeType(pScan->pExtTableNode), QUERY_NODE_EXTERNAL_TABLE);
  EXPECT_STREQ(((SExtTableNode*)pScan->pExtTableNode)->remoteTableName, "remote_t");
  ASSERT_NE(pScan->node.pConditions, nullptr);
  EXPECT_EQ(nodeType(pScan->node.pConditions), QUERY_NODE_COLUMN);
  EXPECT_STREQ(((SColumnNode*)pScan->node.pConditions)->colName, "remote_cond");

  taosMemoryFree(pMsg);
  nodesDestroyNode(pBack);
  nodesDestroyNode(pTree);
}

TEST_F(RemotePlanTlvTest, runtimeTimeRangeIsRenderedWithoutMutatingRemotePlan) {
  SScanLogicNode* pScan = NULL;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SCAN, (SNode**)&pScan), TSDB_CODE_SUCCESS);
  pScan->scanType = SCAN_TYPE_EXTERNAL;
  ASSERT_EQ(nodesListMakeStrictAppend(&pScan->pScanCols, makeTimestampColumn("ts")), TSDB_CODE_SUCCESS);
  ASSERT_EQ(nodesListMakeStrictAppend(&pScan->node.pTargets, makeTimestampColumn("ts")), TSDB_CODE_SUCCESS);
  SColumnNode* pScanTs = (SColumnNode*)nodesListGetNode(pScan->pScanCols, 0);
  SColumnNode* pTargetTs = (SColumnNode*)nodesListGetNode(pScan->node.pTargets, 0);
  pScanTs->node.resType.precision = TSDB_TIME_PRECISION_NANO;
  pTargetTs->node.resType.precision = TSDB_TIME_PRECISION_NANO;

  SExtTableNode* pExt = NULL;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_EXTERNAL_TABLE, (SNode**)&pExt), TSDB_CODE_SUCCESS);
  snprintf(pExt->sourceName, sizeof(pExt->sourceName), "%s", "mysrc");
  snprintf(pExt->remoteTableName, sizeof(pExt->remoteTableName), "%s", "remote_t");
  pExt->sourceType = EXT_SOURCE_MYSQL;
  pScan->pExtTableNode = (SNode*)pExt;

  STimeWindow range = {};
  range.skey = 1123456789;
  range.ekey = 2123456789;
  SNodesRemoteSQLCtx ctx = {};
  ctx.pRuntimeTimeRange = &range;
  char* pSql = NULL;
  ASSERT_EQ(nodesRemotePlanToSQL((SLogicNode*)pScan, EXT_SOURCE_MYSQL, &ctx, &pSql), TSDB_CODE_SUCCESS);
  ASSERT_NE(pSql, nullptr);
  EXPECT_NE(strstr(pSql, "WHERE ("), nullptr);
  EXPECT_NE(strstr(pSql, " >= "), nullptr);
  EXPECT_NE(strstr(pSql, " <= "), nullptr);
  EXPECT_EQ(strstr(pSql, " < "), nullptr);
  EXPECT_NE(strstr(pSql, ".123456"), nullptr);
  EXPECT_EQ(strstr(pSql, ".123456789"), nullptr);
  taosMemoryFree(pSql);

  pSql = NULL;
  ASSERT_EQ(nodesRemotePlanToSQL((SLogicNode*)pScan, EXT_SOURCE_MYSQL, NULL, &pSql), TSDB_CODE_SUCCESS);
  ASSERT_NE(pSql, nullptr);
  EXPECT_EQ(strstr(pSql, "WHERE ("), nullptr);
  taosMemoryFree(pSql);
  nodesDestroyNode((SNode*)pScan);
}

TEST_F(RemotePlanTlvTest, aggRoundTrip) {
  SAggLogicNode* pAgg = NULL;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_AGG, (SNode**)&pAgg), TSDB_CODE_SUCCESS);
  nodesListMakeStrictAppend(&pAgg->pGroupKeys, makeColumn("g1"));
  nodesListMakeStrictAppend(&pAgg->pAggFuncs, makeColumn("a1"));

  SScanLogicNode* pScan = NULL;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SCAN, (SNode**)&pScan), TSDB_CODE_SUCCESS);
  pScan->scanType = SCAN_TYPE_EXTERNAL;
  nodesListMakeStrictAppend(&pScan->pScanCols, makeColumn("g1"));
  nodesListMakeStrictAppend(&pAgg->node.pChildren, (SNode*)pScan);

  char*   pMsg = NULL;
  int32_t len = 0;
  ASSERT_EQ(nodesNodeToMsg((SNode*)pAgg, &pMsg, &len), TSDB_CODE_SUCCESS);

  SNode* pBack = NULL;
  ASSERT_EQ(nodesMsgToNode(pMsg, len, &pBack), TSDB_CODE_SUCCESS);
  ASSERT_EQ(nodeType(pBack), QUERY_NODE_LOGIC_PLAN_AGG);
  SAggLogicNode* pAggBack = (SAggLogicNode*)pBack;
  EXPECT_EQ(LIST_LENGTH(pAggBack->pGroupKeys), 1);
  EXPECT_EQ(LIST_LENGTH(pAggBack->pAggFuncs), 1);
  ASSERT_EQ(LIST_LENGTH(pAggBack->node.pChildren), 1);
  EXPECT_EQ(nodeType(nodesListGetNode(pAggBack->node.pChildren, 0)), QUERY_NODE_LOGIC_PLAN_SCAN);

  taosMemoryFree(pMsg);
  nodesDestroyNode(pBack);
  nodesDestroyNode((SNode*)pAgg);
}

TEST_F(RemotePlanTlvTest, indefRowsFuncRoundTrip) {
  SIndefRowsFuncLogicNode* pIndef = NULL;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC, (SNode**)&pIndef), TSDB_CODE_SUCCESS);
  nodesListMakeStrictAppend(&pIndef->pFuncs, makeColumn("lag_f"));

  SScanLogicNode* pScan = NULL;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SCAN, (SNode**)&pScan), TSDB_CODE_SUCCESS);
  pScan->scanType = SCAN_TYPE_EXTERNAL;
  nodesListMakeStrictAppend(&pIndef->node.pChildren, (SNode*)pScan);

  char*   pMsg = NULL;
  int32_t len = 0;
  ASSERT_EQ(nodesNodeToMsg((SNode*)pIndef, &pMsg, &len), TSDB_CODE_SUCCESS);

  SNode* pBack = NULL;
  ASSERT_EQ(nodesMsgToNode(pMsg, len, &pBack), TSDB_CODE_SUCCESS);
  ASSERT_EQ(nodeType(pBack), QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC);
  EXPECT_EQ(LIST_LENGTH(((SIndefRowsFuncLogicNode*)pBack)->pFuncs), 1);

  taosMemoryFree(pMsg);
  nodesDestroyNode(pBack);
  nodesDestroyNode((SNode*)pIndef);
}

TEST_F(RemotePlanTlvTest, physicalParaContractRoundTrip) {
  SProjectPhysiNode* pProject = NULL;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, (SNode**)&pProject), TSDB_CODE_SUCCESS);
  pProject->node.paraPlan.operatorIdentity.ordinal = 19;
  pProject->node.paraPlan.operatorIdentity.assigned = true;
  pProject->node.paraPlan.para.enabled = true;
  pProject->node.paraPlan.para.force = true;
  pProject->node.paraPlan.para.inputType = PARA_EXEC_TABLE;
  pProject->node.paraPlan.para.inputMethod = PARA_METHOD_RANGE;
  pProject->node.paraPlan.para.maxParaCount = 5;
  pProject->node.paraPlan.para.allowAdjust = true;
  pProject->node.paraPlan.para.forceDownstreamSameNode = true;
  pProject->node.paraPlan.para.outputMode = OUTPUT_SHARD_STATIC_ROUTE;
  pProject->node.paraPlan.para.fetchMode = PARA_FETCH_CONCURRENT;
  pProject->node.paraPlan.para.localMergeScope = LOCAL_MERGE_DNODE_VNODE_TASKS;
  pProject->node.paraPlan.para.localMergeRole = LOCAL_MERGE_ROLE_PRODUCER;
  pProject->node.paraPlan.para.localMergeFunctionId = 23;
  pProject->node.paraPlan.para.localMergeReducerId = 29;
  pProject->node.paraPlan.para.localMergeRange.type = PARA_EXEC_TIME_RANGE;
  pProject->node.paraPlan.para.localMergeRange.range.timeRange.begin = 100;
  pProject->node.paraPlan.para.localMergeRange.range.timeRange.endExclusive = 200;

  char* pMsg = NULL;
  int32_t len = 0;
  ASSERT_EQ(nodesNodeToMsg((SNode*)pProject, &pMsg, &len), TSDB_CODE_SUCCESS);
  SNode* pBack = NULL;
  ASSERT_EQ(nodesMsgToNode(pMsg, len, &pBack), TSDB_CODE_SUCCESS);
  ASSERT_EQ(nodeType(pBack), QUERY_NODE_PHYSICAL_PLAN_PROJECT);
  SProjectPhysiNode* pDecoded = (SProjectPhysiNode*)pBack;
  EXPECT_EQ(19, pDecoded->node.paraPlan.operatorIdentity.ordinal);
  EXPECT_TRUE(pDecoded->node.paraPlan.operatorIdentity.assigned);
  EXPECT_TRUE(pDecoded->node.paraPlan.para.enabled);
  EXPECT_TRUE(pDecoded->node.paraPlan.para.force);
  EXPECT_EQ(PARA_EXEC_TABLE, pDecoded->node.paraPlan.para.inputType);
  EXPECT_EQ(PARA_METHOD_RANGE, pDecoded->node.paraPlan.para.inputMethod);
  EXPECT_EQ(5, pDecoded->node.paraPlan.para.maxParaCount);
  EXPECT_TRUE(pDecoded->node.paraPlan.para.allowAdjust);
  EXPECT_TRUE(pDecoded->node.paraPlan.para.forceDownstreamSameNode);
  EXPECT_EQ(OUTPUT_SHARD_STATIC_ROUTE, pDecoded->node.paraPlan.para.outputMode);
  EXPECT_EQ(PARA_FETCH_CONCURRENT, pDecoded->node.paraPlan.para.fetchMode);
  EXPECT_EQ(LOCAL_MERGE_DNODE_VNODE_TASKS, pDecoded->node.paraPlan.para.localMergeScope);
  EXPECT_EQ(LOCAL_MERGE_ROLE_PRODUCER, pDecoded->node.paraPlan.para.localMergeRole);
  EXPECT_EQ(23, pDecoded->node.paraPlan.para.localMergeFunctionId);
  EXPECT_EQ(29, pDecoded->node.paraPlan.para.localMergeReducerId);
  EXPECT_EQ(PARA_EXEC_TIME_RANGE, pDecoded->node.paraPlan.para.localMergeRange.type);
  EXPECT_EQ(100, pDecoded->node.paraPlan.para.localMergeRange.range.timeRange.begin);
  EXPECT_EQ(200, pDecoded->node.paraPlan.para.localMergeRange.range.timeRange.endExclusive);

  taosMemoryFree(pMsg);
  nodesDestroyNode(pBack);
  nodesDestroyNode((SNode*)pProject);
}

TEST_F(RemotePlanTlvTest, exchangeParallelContractRoundTrip) {
  SExchangePhysiNode* pExchange = NULL;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_EXCHANGE, (SNode**)&pExchange), TSDB_CODE_SUCCESS);
  pExchange->paraContract.para.enabled = true;
  pExchange->paraContract.para.force = true;
  pExchange->paraContract.para.inputType = PARA_EXEC_TABLE;
  pExchange->paraContract.para.inputMethod = PARA_METHOD_RANGE;
  pExchange->paraContract.para.maxParaCount = 4;
  pExchange->paraContract.para.allowAdjust = true;
  pExchange->paraContract.para.outputMode = OUTPUT_SHARD_STATIC_ROUTE;
  pExchange->paraContract.para.fetchMode = PARA_FETCH_ORDERED;
  pExchange->paraContract.outputShardRequired = true;
  pExchange->paraContract.outputShardCanStaticRoute = true;
  pExchange->paraContract.dynamicAdjustAllowed = true;
  pExchange->paraContract.exchangeFetchOrdered = true;

  SNode* pClone = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode((SNode*)pExchange, &pClone));
  ASSERT_NE(nullptr, pClone);
  SExchangePhysiNode* pClonedExchange = (SExchangePhysiNode*)pClone;
  EXPECT_TRUE(pClonedExchange->paraContract.para.enabled);
  EXPECT_EQ(OUTPUT_SHARD_STATIC_ROUTE, pClonedExchange->paraContract.para.outputMode);
  EXPECT_TRUE(pClonedExchange->paraContract.outputShardCanStaticRoute);
  nodesDestroyNode(pClone);

  char* pMsg = NULL;
  int32_t len = 0;
  ASSERT_EQ(nodesNodeToMsg((SNode*)pExchange, &pMsg, &len), TSDB_CODE_SUCCESS);
  SNode* pBack = NULL;
  ASSERT_EQ(nodesMsgToNode(pMsg, len, &pBack), TSDB_CODE_SUCCESS);
  ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_EXCHANGE, nodeType(pBack));
  SExchangePhysiNode* pDecoded = (SExchangePhysiNode*)pBack;
  EXPECT_TRUE(pDecoded->paraContract.para.enabled);
  EXPECT_TRUE(pDecoded->paraContract.para.force);
  EXPECT_EQ(PARA_EXEC_TABLE, pDecoded->paraContract.para.inputType);
  EXPECT_EQ(PARA_METHOD_RANGE, pDecoded->paraContract.para.inputMethod);
  EXPECT_EQ(4, pDecoded->paraContract.para.maxParaCount);
  EXPECT_TRUE(pDecoded->paraContract.para.allowAdjust);
  EXPECT_EQ(OUTPUT_SHARD_STATIC_ROUTE, pDecoded->paraContract.para.outputMode);
  EXPECT_EQ(PARA_FETCH_ORDERED, pDecoded->paraContract.para.fetchMode);
  EXPECT_TRUE(pDecoded->paraContract.outputShardRequired);
  EXPECT_TRUE(pDecoded->paraContract.outputShardCanStaticRoute);
  EXPECT_TRUE(pDecoded->paraContract.dynamicAdjustAllowed);
  EXPECT_TRUE(pDecoded->paraContract.exchangeFetchOrdered);

  taosMemoryFree(pMsg);
  nodesDestroyNode(pBack);
  nodesDestroyNode((SNode*)pExchange);
}

TEST_F(RemotePlanTlvTest, rejectsInvalidPhysicalParallelContract) {
  SProjectPhysiNode* pProject = NULL;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, (SNode**)&pProject), TSDB_CODE_SUCCESS);
  pProject->node.paraPlan.para.enabled = true;
  pProject->node.paraPlan.para.inputType = (EParaExecInput)99;
  pProject->node.paraPlan.para.inputMethod = PARA_METHOD_RANGE;
  pProject->node.paraPlan.para.maxParaCount = 2;
  pProject->node.paraPlan.para.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  pProject->node.paraPlan.para.fetchMode = PARA_FETCH_CONCURRENT;

  char* pMsg = NULL;
  int32_t len = 0;
  ASSERT_EQ(nodesNodeToMsg((SNode*)pProject, &pMsg, &len), TSDB_CODE_SUCCESS);
  SNode* pBack = NULL;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, nodesMsgToNode(pMsg, len, &pBack));
  EXPECT_EQ(nullptr, pBack);

  taosMemoryFree(pMsg);
  nodesDestroyNode((SNode*)pProject);
}

TEST_F(RemotePlanTlvTest, autoParallelCountRoundTripsAndNegativeIsRejected) {
  SProjectPhysiNode* pProject = NULL;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, (SNode**)&pProject), TSDB_CODE_SUCCESS);
  pProject->node.paraPlan.para.enabled = true;
  pProject->node.paraPlan.para.inputType = PARA_EXEC_TABLE;
  pProject->node.paraPlan.para.inputMethod = PARA_METHOD_RANGE;
  // 0 means "this node decides how many": a legal enabled contract, unlike a negative count.
  pProject->node.paraPlan.para.maxParaCount = 0;
  pProject->node.paraPlan.para.outputMode = OUTPUT_SHARD_NONE;
  pProject->node.paraPlan.para.fetchMode = PARA_FETCH_SINGLE;

  char* pMsg = NULL;
  int32_t len = 0;
  ASSERT_EQ(nodesNodeToMsg((SNode*)pProject, &pMsg, &len), TSDB_CODE_SUCCESS);
  SNode* pBack = NULL;
  ASSERT_EQ(nodesMsgToNode(pMsg, len, &pBack), TSDB_CODE_SUCCESS);
  ASSERT_EQ(nodeType(pBack), QUERY_NODE_PHYSICAL_PLAN_PROJECT);
  const SProjectPhysiNode* pDecoded = (const SProjectPhysiNode*)pBack;
  EXPECT_TRUE(pDecoded->node.paraPlan.para.enabled);
  EXPECT_EQ(0, pDecoded->node.paraPlan.para.maxParaCount);
  taosMemoryFree(pMsg);
  nodesDestroyNode(pBack);
  nodesDestroyNode((SNode*)pProject);

  pProject = NULL;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, (SNode**)&pProject), TSDB_CODE_SUCCESS);
  pProject->node.paraPlan.para.enabled = true;
  pProject->node.paraPlan.para.inputType = PARA_EXEC_TABLE;
  pProject->node.paraPlan.para.inputMethod = PARA_METHOD_RANGE;
  pProject->node.paraPlan.para.maxParaCount = -1;
  pProject->node.paraPlan.para.outputMode = OUTPUT_SHARD_NONE;
  pProject->node.paraPlan.para.fetchMode = PARA_FETCH_SINGLE;

  pMsg = NULL;
  len = 0;
  ASSERT_EQ(nodesNodeToMsg((SNode*)pProject, &pMsg, &len), TSDB_CODE_SUCCESS);
  pBack = NULL;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, nodesMsgToNode(pMsg, len, &pBack));
  EXPECT_EQ(nullptr, pBack);
  taosMemoryFree(pMsg);
  nodesDestroyNode((SNode*)pProject);
}

TEST_F(RemotePlanTlvTest, rejectsInconsistentExchangeParallelContract) {
  SExchangePhysiNode* pExchange = NULL;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_EXCHANGE, (SNode**)&pExchange), TSDB_CODE_SUCCESS);
  pExchange->paraContract.para.enabled = true;
  pExchange->paraContract.para.inputType = PARA_EXEC_TABLE;
  pExchange->paraContract.para.inputMethod = PARA_METHOD_RANGE;
  pExchange->paraContract.para.maxParaCount = 2;
  pExchange->paraContract.para.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  pExchange->paraContract.para.fetchMode = PARA_FETCH_CONCURRENT;
  pExchange->paraContract.outputShardRequired = true;
  pExchange->paraContract.outputShardCanKeepInput = false;
  pExchange->paraContract.exchangeFetchConcurrent = true;

  char* pMsg = NULL;
  int32_t len = 0;
  ASSERT_EQ(nodesNodeToMsg((SNode*)pExchange, &pMsg, &len), TSDB_CODE_SUCCESS);
  SNode* pBack = NULL;
  EXPECT_EQ(TSDB_CODE_INVALID_MSG, nodesMsgToNode(pMsg, len, &pBack));
  EXPECT_EQ(nullptr, pBack);

  taosMemoryFree(pMsg);
  nodesDestroyNode((SNode*)pExchange);
}

TEST_F(RemotePlanTlvTest, subplanLocalMergeContractRoundTrip) {
  SSubplan* pSubplan = NULL;
  SProjectPhysiNode* pProject = NULL;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_SUBPLAN, (SNode**)&pSubplan), TSDB_CODE_SUCCESS);
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, (SNode**)&pProject), TSDB_CODE_SUCCESS);
  pSubplan->id.queryId = 101;
  pSubplan->pNode = &pProject->node;
  pSubplan->pLocalMergeContract = (SLocalMergeRuntimeContract*)taosMemoryCalloc(1, sizeof(*pSubplan->pLocalMergeContract));
  ASSERT_NE(nullptr, pSubplan->pLocalMergeContract);
  pSubplan->pLocalMergeContract->registryKey.queryId = 101;
  pSubplan->pLocalMergeContract->registryKey.clientId = 102;
  pSubplan->pLocalMergeContract->registryKey.functionId = 103;
  pSubplan->pLocalMergeContract->pProducerIds = taosArrayInit(1, sizeof(SLocalMergeProducerIdentity));
  ASSERT_NE(nullptr, pSubplan->pLocalMergeContract->pProducerIds);
  SLocalMergeProducerIdentity producer = {0};
  producer.sId = 105;
  producer.queryId = 101;
  producer.clientId = 102;
  producer.taskId = 106;
  producer.refId = 107;
  producer.execId = 108;
  producer.addr.nodeId = 109;
  producer.addr.epSet.inUse = 0;
  producer.addr.epSet.numOfEps = 1;
  TAOS_STRCPY(producer.addr.epSet.eps[0].fqdn, "local-merge-vnode");
  producer.addr.epSet.eps[0].port = 6030;
  ASSERT_NE(nullptr, taosArrayPush(pSubplan->pLocalMergeContract->pProducerIds, &producer));
  ASSERT_EQ(TSDB_CODE_SUCCESS, tBuildLocalMergeMembershipVersion(pSubplan->pLocalMergeContract->pProducerIds,
                                                                  &pSubplan->pLocalMergeContract->membershipVersion));

  char* pInvalidMsg = nullptr;
  int32_t invalidLen = 0;
  ++pSubplan->pLocalMergeContract->membershipVersion;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, nodesNodeToMsg((SNode*)pSubplan, &pInvalidMsg, &invalidLen));
  EXPECT_EQ(nullptr, pInvalidMsg);
  --pSubplan->pLocalMergeContract->membershipVersion;

  char* pMsg = NULL;
  int32_t len = 0;
  ASSERT_EQ(nodesNodeToMsg((SNode*)pSubplan, &pMsg, &len), TSDB_CODE_SUCCESS);
  SNode* pBack = NULL;
  ASSERT_EQ(nodesMsgToNode(pMsg, len, &pBack), TSDB_CODE_SUCCESS);
  SSubplan* pDecoded = (SSubplan*)pBack;
  ASSERT_NE(nullptr, pDecoded->pLocalMergeContract);
  EXPECT_EQ(101U, pDecoded->pLocalMergeContract->registryKey.queryId);
  EXPECT_EQ(102U, pDecoded->pLocalMergeContract->registryKey.clientId);
  EXPECT_EQ(103, pDecoded->pLocalMergeContract->registryKey.functionId);
  EXPECT_EQ(pSubplan->pLocalMergeContract->membershipVersion, pDecoded->pLocalMergeContract->membershipVersion);
  ASSERT_NE(nullptr, pDecoded->pLocalMergeContract->pProducerIds);
  ASSERT_EQ(1, taosArrayGetSize(pDecoded->pLocalMergeContract->pProducerIds));
  const auto* pProducer = (const SLocalMergeProducerIdentity*)taosArrayGet(pDecoded->pLocalMergeContract->pProducerIds, 0);
  ASSERT_NE(nullptr, pProducer);
  EXPECT_EQ(105U, pProducer->sId);
  EXPECT_EQ(106U, pProducer->taskId);
  EXPECT_EQ(109, pProducer->addr.nodeId);
  EXPECT_EQ(1, pProducer->addr.epSet.numOfEps);
  EXPECT_STREQ("local-merge-vnode", pProducer->addr.epSet.eps[0].fqdn);
  EXPECT_EQ(6030, pProducer->addr.epSet.eps[0].port);

  taosMemoryFree(pMsg);
  nodesDestroyNode(pBack);
  nodesDestroyNode((SNode*)pSubplan);
}

TEST_F(RemotePlanTlvTest, subplanParallelAffinityContractRoundTrip) {
  SSubplan* pSubplan = NULL;
  SProjectPhysiNode* pProject = NULL;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_SUBPLAN, (SNode**)&pSubplan), TSDB_CODE_SUCCESS);
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, (SNode**)&pProject), TSDB_CODE_SUCCESS);
  pSubplan->pNode = &pProject->node;
  pSubplan->para.enabled = true;
  pSubplan->para.inputType = PARA_EXEC_TABLE;
  pSubplan->para.inputMethod = PARA_METHOD_RANGE;
  pSubplan->para.maxParaCount = 2;
  pSubplan->para.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  pSubplan->para.fetchMode = PARA_FETCH_CONCURRENT;
  pSubplan->para.forceDownstreamSameNode = true;
  pProject->node.paraPlan.para = pSubplan->para;

  char* pMsg = NULL;
  int32_t len = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg((SNode*)pSubplan, &pMsg, &len));
  SNode* pBack = NULL;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pMsg, len, &pBack));
  SSubplan* pDecoded = (SSubplan*)pBack;
  EXPECT_TRUE(pDecoded->para.enabled);
  EXPECT_TRUE(pDecoded->para.forceDownstreamSameNode);
  EXPECT_TRUE(((SProjectPhysiNode*)pDecoded->pNode)->node.paraPlan.para.forceDownstreamSameNode);

  taosMemoryFree(pMsg);
  nodesDestroyNode(pBack);
  nodesDestroyNode((SNode*)pSubplan);
}

TEST_F(RemotePlanTlvTest, escapesQuotedIdentifiersForEveryFederatedDialect) {
  struct RenderCase {
    int8_t      sourceType;
    const char* database;
    const char* schema;
    const char* table;
    const char* remoteTable;
    const char* column;
    const char* expectedSql;
  };

  const RenderCase cases[] = {
      {EXT_SOURCE_MYSQL, "db`name", "", "ignored", "table`name", "select`name",
       "SELECT `select``name` FROM `db``name`.`table``name`"},
      {EXT_SOURCE_MYSQL, "`db``name`", "", "ignored", "`table``name`", "`select``name`",
       "SELECT `select``name` FROM `db``name`.`table``name`"},
      {EXT_SOURCE_POSTGRESQL, "", "schema\"name", "table\"name", "", "select\"name",
       "SELECT \"select\"\"name\" FROM \"schema\"\"name\".\"table\"\"name\""},
      {EXT_SOURCE_INFLUXDB, "", "", "measurement\"name", "", "field\"name",
       "SELECT \"field\"\"name\" FROM \"measurement\"\"name\""},
  };

  for (const RenderCase& test : cases) {
    SCOPED_TRACE(test.sourceType);
    SNode* plan = buildQuotedExternalScanPlan(test.database, test.schema, test.table,
                                              test.remoteTable, test.column);
    ASSERT_NE(plan, nullptr);

    char* sql = NULL;
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              nodesRemotePlanToSQL((const SLogicNode*)plan, test.sourceType, NULL, &sql));
    ASSERT_NE(sql, nullptr);
    EXPECT_STREQ(test.expectedSql, sql);

    taosMemoryFree(sql);
    nodesDestroyNode(plan);
  }
}

TEST_F(RemotePlanTlvTest, keepsInfluxCountFieldDistinctFromCountStar) {
  struct RenderCase {
    const char* column;
    const char* expectedSql;
  };
  const RenderCase cases[] = {
      {"val", "SELECT COUNT(\"val\") FROM \"count_t\""},
      {"time", "SELECT COUNT(*) FROM \"count_t\""},
      {"_time", "SELECT COUNT(*) FROM \"count_t\""},
  };

  for (const RenderCase& test : cases) {
    SNode* plan = buildExternalCountPlan(test.column);
    ASSERT_NE(plan, nullptr);

    char* sql = NULL;
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              nodesRemotePlanToSQL((const SLogicNode*)plan, EXT_SOURCE_INFLUXDB, NULL, &sql));
    ASSERT_NE(sql, nullptr);
    EXPECT_STREQ(test.expectedSql, sql);

    taosMemoryFree(sql);
    nodesDestroyNode(plan);
  }
}

TEST_F(RemotePlanTlvTest, rendersFilteredFullJoinLegAsDerivedSource) {
  std::unique_ptr<SNode, decltype(&nodesDestroyNode)> pLeft((SNode*)makeJoinScan("left_t", "a", true), nodesDestroyNode);
  std::unique_ptr<SNode, decltype(&nodesDestroyNode)> pRight((SNode*)makeJoinScan("right_t", "b", false), nodesDestroyNode);
  ASSERT_NE(pLeft, nullptr);
  ASSERT_NE(pRight, nullptr);

  SJoinLogicNode* pJoin = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_JOIN, (SNode**)&pJoin);
  std::unique_ptr<SNode, decltype(&nodesDestroyNode)> joinOwner((SNode*)pJoin, nodesDestroyNode);
  ASSERT_EQ(code, TSDB_CODE_SUCCESS);
  pJoin->joinType = JOIN_TYPE_FULL;
  pJoin->subType = JOIN_STYPE_OUTER;
  pJoin->pFullOnCond = makeBinaryOp(OP_TYPE_EQUAL, makeQualifiedColumn("a", "id"),
                                    makeQualifiedColumn("b", "id"));
  ASSERT_NE(pJoin->pFullOnCond, nullptr);
  ASSERT_EQ(nodesListMakeStrictAppend(&pJoin->node.pChildren, pLeft.release()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(nodesListMakeStrictAppend(&pJoin->node.pChildren, pRight.release()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(nodesListMakeStrictAppend(&pJoin->node.pTargets, makeQualifiedColumn("a", "id")),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(nodesListMakeStrictAppend(&pJoin->node.pTargets, makeQualifiedColumn("b", "id")),
            TSDB_CODE_SUCCESS);

  char* pSql = NULL;
  code = nodesRemotePlanToSQL((SLogicNode*)pJoin, EXT_SOURCE_MYSQL, NULL, &pSql);
  auto freeSql = [](char* sql) { taosMemoryFree(sql); };
  std::unique_ptr<char, decltype(freeSql)> sqlOwner(pSql, freeSql);
  ASSERT_EQ(code, TSDB_CODE_SUCCESS);
  ASSERT_NE(pSql, nullptr);
  EXPECT_NE(strstr(pSql, " FROM (SELECT "), nullptr) << pSql;
  const char* pFullJoin = strstr(pSql, " FULL JOIN ");
  ASSERT_NE(pFullJoin, nullptr) << pSql;
  EXPECT_NE(strstr(pSql, "`val` > 20"), nullptr) << pSql;
  EXPECT_EQ(strstr(pFullJoin, "`val` > 20"), nullptr) << pSql;
}

TEST_F(RemotePlanTlvTest, usesUniqueAliasesForFilteredFullJoinLegs) {
  std::unique_ptr<SNode, decltype(&nodesDestroyNode)> pLeft((SNode*)makeJoinScan("left_t", "", true), nodesDestroyNode);
  std::unique_ptr<SNode, decltype(&nodesDestroyNode)> pRight((SNode*)makeJoinScan("right_t", "", true), nodesDestroyNode);
  ASSERT_NE(pLeft, nullptr);
  ASSERT_NE(pRight, nullptr);

  SJoinLogicNode* pJoin = NULL;
  int32_t code = nodesMakeNode(QUERY_NODE_LOGIC_PLAN_JOIN, (SNode**)&pJoin);
  std::unique_ptr<SNode, decltype(&nodesDestroyNode)> joinOwner((SNode*)pJoin, nodesDestroyNode);
  ASSERT_EQ(code, TSDB_CODE_SUCCESS);
  pJoin->joinType = JOIN_TYPE_FULL;
  pJoin->subType = JOIN_STYPE_OUTER;
  pJoin->pFullOnCond = makeBinaryOp(OP_TYPE_EQUAL, makeQualifiedColumn("", "id"),
                                    makeQualifiedColumn("", "id"));
  ASSERT_NE(pJoin->pFullOnCond, nullptr);
  ASSERT_EQ(nodesListMakeStrictAppend(&pJoin->node.pChildren, pLeft.release()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(nodesListMakeStrictAppend(&pJoin->node.pChildren, pRight.release()), TSDB_CODE_SUCCESS);
  ASSERT_EQ(nodesListMakeStrictAppend(&pJoin->node.pTargets, makeQualifiedColumn("", "id")),
            TSDB_CODE_SUCCESS);

  char* pSql = NULL;
  code = nodesRemotePlanToSQL((SLogicNode*)pJoin, EXT_SOURCE_MYSQL, NULL, &pSql);
  auto freeSql = [](char* sql) { taosMemoryFree(sql); };
  std::unique_ptr<char, decltype(freeSql)> sqlOwner(pSql, freeSql);
  ASSERT_EQ(code, TSDB_CODE_SUCCESS);
  ASSERT_NE(pSql, nullptr);
  EXPECT_NE(strstr(pSql, ") `_sq_l` FULL JOIN ("), nullptr) << pSql;
  EXPECT_NE(strstr(pSql, ") `_sq_r` ON "), nullptr) << pSql;
}

TEST_F(RemotePlanTlvTest, rendersFilteredNestedPreservedLegInParentWhere) {
  for (EJoinType joinType : {JOIN_TYPE_LEFT, JOIN_TYPE_RIGHT}) {
    bool nestedOnLeft = JOIN_TYPE_LEFT == joinType;
    SJoinLogicNode* pJoin = makeFilteredNestedJoinPlan(joinType, nestedOnLeft);
    std::unique_ptr<SNode, decltype(&nodesDestroyNode)> joinOwner((SNode*)pJoin, nodesDestroyNode);
    ASSERT_NE(pJoin, nullptr);
    char* pSql = NULL;
    int32_t code = nodesRemotePlanToSQL((SLogicNode*)pJoin, EXT_SOURCE_MYSQL, NULL, &pSql);
    auto freeSql = [](char* sql) { taosMemoryFree(sql); };
    std::unique_ptr<char, decltype(freeSql)> sqlOwner(pSql, freeSql);
    ASSERT_EQ(code, TSDB_CODE_SUCCESS);
    ASSERT_NE(pSql, nullptr);
    const char* pOuterJoin = strstr(pSql, JOIN_TYPE_LEFT == joinType ? " LEFT JOIN " : " RIGHT JOIN ");
    const char* pWhere = strstr(pSql, " WHERE ");
    const char* pFilter = strstr(pSql, "`a`.`val` > 20");
    ASSERT_NE(pOuterJoin, nullptr) << pSql;
    ASSERT_NE(pWhere, nullptr) << pSql;
    ASSERT_NE(pFilter, nullptr) << pSql;
    EXPECT_LT(pOuterJoin, pWhere) << pSql;
    const char* pDuplicateFilter = strstr(pFilter + 1, "`a`.`val` > 20");
    EXPECT_EQ(pDuplicateFilter, nullptr) << pSql;
  }
}

TEST_F(RemotePlanTlvTest, rejectsFilteredNestedNullableLeg) {
  for (EJoinType joinType : {JOIN_TYPE_LEFT, JOIN_TYPE_RIGHT}) {
    bool nestedOnLeft = JOIN_TYPE_RIGHT == joinType;
    SJoinLogicNode* pJoin = makeFilteredNestedJoinPlan(joinType, nestedOnLeft);
    std::unique_ptr<SNode, decltype(&nodesDestroyNode)> joinOwner((SNode*)pJoin, nodesDestroyNode);
    ASSERT_NE(pJoin, nullptr);
    char* pSql = NULL;
    int32_t code = nodesRemotePlanToSQL((SLogicNode*)pJoin, EXT_SOURCE_MYSQL, NULL, &pSql);
    auto freeSql = [](char* sql) { taosMemoryFree(sql); };
    std::unique_ptr<char, decltype(freeSql)> sqlOwner(pSql, freeSql);
    EXPECT_EQ(code, TSDB_CODE_EXT_SQL_RENDER_ERROR);
    EXPECT_EQ(pSql, nullptr);
  }
}

namespace {

std::string remoteSortPlanJson(const SNode* node) {
  char* json = nullptr;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesNodeToString(node, false, &json, nullptr));
  std::string result = json == nullptr ? "" : json;
  taosMemoryFree(json);
  return result;
}

SSortLogicNode* makeFilteredRemoteSort(EOrder order, ENullOrder nullOrder) {
  SScanLogicNode* scan = makeJoinScan("parity_t", "a", false);
  if (scan == nullptr) return nullptr;
  auto* ext = (SExtTableNode*)scan->pExtTableNode;
  tstrncpy(ext->table.tableName, "parity_t", sizeof(ext->table.tableName));
  tstrncpy(ext->schemaName, "public", sizeof(ext->schemaName));
  std::unique_ptr<SNode, decltype(&nodesDestroyNode)> owner(
      (SNode*)scan, nodesDestroyNode);
  if (!appendTestNode(&scan->pScanCols, makeQualifiedColumn("a", "time"))) {
    return nullptr;
  }
  SNode* column = nullptr;
  FOREACH(column, scan->pScanCols) {
    auto* col = (SColumnNode*)column;
    tstrncpy(col->node.aliasName, col->colName, sizeof(col->node.aliasName));
    tstrncpy(col->node.userAlias, col->colName, sizeof(col->node.userAlias));
  }
  auto* time = (SColumnNode*)nodesListGetNode(scan->pScanCols, 2);
  time->node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
  time->node.resType.bytes = sizeof(int64_t);
  tstrncpy(time->node.aliasName, "time_slot", sizeof(time->node.aliasName));
  tstrncpy(time->node.userAlias, "event_time", sizeof(time->node.userAlias));

  SSortLogicNode* sort = nullptr;
  EXPECT_EQ(TSDB_CODE_SUCCESS,
            nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SORT, (SNode**)&sort));
  if (sort == nullptr) return nullptr;
  if (!appendTestNode(&sort->node.pChildren, owner.release())) {
    nodesDestroyNode((SNode*)sort);
    return nullptr;
  }
  owner.reset((SNode*)sort);
  EXPECT_EQ(TSDB_CODE_SUCCESS,
            nodesCloneList(scan->pScanCols, &sort->node.pTargets));
  for (int index : {2, 1}) {
    SOrderByExprNode* key = nullptr;
    EXPECT_EQ(TSDB_CODE_SUCCESS,
              nodesMakeNode(QUERY_NODE_ORDER_BY_EXPR, (SNode**)&key));
    if (key == nullptr) return nullptr;
    key->order = index == 2 ? order : ORDER_DESC;
    key->nullOrder = index == 2 ? nullOrder : NULL_ORDER_LAST;
    EXPECT_EQ(TSDB_CODE_SUCCESS,
              nodesCloneNode(nodesListGetNode(scan->pScanCols, index),
                             &key->pExpr));
    if (!appendTestNode(&sort->pSortKeys, (SNode*)key)) return nullptr;
  }
  SNode* value = nullptr;
  EXPECT_EQ(TSDB_CODE_SUCCESS, nodesMakeValueNodeFromInt64(20, &value));
  sort->node.pConditions = makeBinaryOp(
      OP_TYPE_GREATER_THAN, makeQualifiedColumn("a", "val"), value);
  return (SSortLogicNode*)owner.release();
}

}  // namespace

TEST_F(RemotePlanTlvTest, filteredSortOrdersFinalSqlAfterLimitWrapper) {
  for (int8_t source : {EXT_SOURCE_MYSQL, EXT_SOURCE_POSTGRESQL,
                       EXT_SOURCE_INFLUXDB}) {
    for (EOrder order : {ORDER_ASC, ORDER_DESC}) {
      for (ENullOrder nullOrder : {NULL_ORDER_FIRST, NULL_ORDER_LAST}) {
        SCOPED_TRACE(source);
        SCOPED_TRACE(order);
        SCOPED_TRACE(nullOrder);
        auto* sort = makeFilteredRemoteSort(order, nullOrder);
        ASSERT_NE(sort, nullptr);
        std::unique_ptr<SNode, decltype(&nodesDestroyNode)> owner(
            (SNode*)sort, nodesDestroyNode);
        SLimitNode* limit = nullptr;
        ASSERT_EQ(TSDB_CODE_SUCCESS,
                  nodesMakeNode(QUERY_NODE_LIMIT, (SNode**)&limit));
        sort->node.pLimit = (SNode*)limit;
        ASSERT_EQ(TSDB_CODE_SUCCESS,
                  nodesMakeValueNodeFromInt64(3, (SNode**)&limit->limit));
        ASSERT_EQ(TSDB_CODE_SUCCESS,
                  nodesMakeValueNodeFromInt64(1, (SNode**)&limit->offset));
        EXPECT_EQ(sort, nodesGetRemoteQueryOutputSort(&sort->node));

        const auto original = remoteSortPlanJson((SNode*)sort);
        char* sql = nullptr;
        ASSERT_EQ(TSDB_CODE_SUCCESS,
                  nodesRemotePlanToSQL(&sort->node, source, nullptr, &sql));
        EXPECT_EQ(original, remoteSortPlanJson((SNode*)sort));
        std::string text(sql);
        taosMemoryFree(sql);
        SCOPED_TRACE(text);
        const auto wrapper = text.rfind(") _sq WHERE ");
        ASSERT_NE(wrapper, std::string::npos);
        EXPECT_LT(text.find(" LIMIT 3 OFFSET 1"), wrapper);
        const auto outer = text.substr(wrapper);
        EXPECT_EQ(outer.find(" LIMIT "), std::string::npos);
        ASSERT_NE(outer.find(" ORDER BY "), std::string::npos);
        const std::string quote = source == EXT_SOURCE_MYSQL ? "`" : "\"";
        const std::string key = quote + "time_slot" + quote;
        EXPECT_NE(outer.find(key + (order == ORDER_ASC ? " ASC" : " DESC")),
                  std::string::npos);
        EXPECT_NE(outer.find(quote + "val" + quote + " DESC"),
                  std::string::npos);
        if (source == EXT_SOURCE_MYSQL) {
          EXPECT_NE(outer.find("ISNULL(" + key + ")" +
                                  (nullOrder == NULL_ORDER_FIRST ?
                                       " DESC" : " ASC")),
                    std::string::npos);
        } else {
          EXPECT_NE(outer.find(key +
                                  (order == ORDER_ASC ? " ASC" : " DESC") +
                                  (nullOrder == NULL_ORDER_FIRST ?
                                       " NULLS FIRST" : " NULLS LAST")),
                    std::string::npos);
        }
      }
    }
  }
}

TEST_F(RemotePlanTlvTest, outputOrderProofStopsAtSqlScopeBoundary) {
  auto* sort = makeFilteredRemoteSort(ORDER_ASC, NULL_ORDER_FIRST);
  ASSERT_NE(sort, nullptr);
  std::unique_ptr<SNode, decltype(&nodesDestroyNode)> owner(
      (SNode*)sort, nodesDestroyNode);
  SProjectLogicNode* project = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesMakeNode(QUERY_NODE_LOGIC_PLAN_PROJECT, (SNode**)&project));
  ASSERT_TRUE(appendTestNode(&project->node.pChildren, owner.release()));
  owner.reset((SNode*)project);
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesCloneList(sort->node.pTargets, &project->pProjections));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesCloneList(sort->node.pTargets, &project->node.pTargets));
  EXPECT_EQ(nullptr, nodesGetRemoteQueryOutputSort(&project->node));
  EXPECT_EQ(sort, nodesGetRemoteQueryOutputSort(&sort->node));

  project->node.pConditions = sort->node.pConditions;
  sort->node.pConditions = nullptr;
  EXPECT_EQ(nullptr, nodesGetRemoteQueryOutputSort(&project->node));
  nodesDestroyNode(project->node.pConditions);
  project->node.pConditions = nullptr;
  EXPECT_EQ(sort, nodesGetRemoteQueryOutputSort(&project->node));

  for (SLogicNode* node : {&project->node, &sort->node}) {
    SLimitNode* limit = nullptr;
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              nodesMakeNode(QUERY_NODE_LIMIT, (SNode**)&limit));
    node->pLimit = (SNode*)limit;
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              nodesMakeValueNodeFromInt64(2, (SNode**)&limit->limit));
  }
  EXPECT_EQ(nullptr, nodesGetRemoteQueryOutputSort(&project->node));
  EXPECT_EQ(sort, nodesGetRemoteQueryOutputSort(&sort->node));
}

TEST_F(RemotePlanTlvTest, filteredSortRejectsHiddenWrapperKey) {
  auto* sort = makeFilteredRemoteSort(ORDER_ASC, NULL_ORDER_FIRST);
  ASSERT_NE(sort, nullptr);
  std::unique_ptr<SNode, decltype(&nodesDestroyNode)> owner(
      (SNode*)sort, nodesDestroyNode);
  nodesListErase(sort->node.pTargets,
                 nodesListGetCell(sort->node.pTargets, 2));
  EXPECT_EQ(nullptr, nodesGetRemoteQueryOutputSort(&sort->node));
  char* sql = nullptr;
  EXPECT_EQ(TSDB_CODE_EXT_SYNTAX_UNSUPPORTED,
            nodesRemotePlanToSQL(&sort->node, EXT_SOURCE_INFLUXDB, nullptr,
                                 &sql));
  taosMemoryFree(sql);
}

TEST_F(RemotePlanTlvTest, filteredSortRejectsKeyFromAnotherRelation) {
  auto* sort = makeFilteredRemoteSort(ORDER_ASC, NULL_ORDER_FIRST);
  ASSERT_NE(sort, nullptr);
  std::unique_ptr<SNode, decltype(&nodesDestroyNode)> owner(
      (SNode*)sort, nodesDestroyNode);
  auto* time = (SColumnNode*)nodesListGetNode(sort->node.pTargets, 2);
  tstrncpy(time->tableAlias, "b", sizeof(time->tableAlias));
  EXPECT_EQ(nullptr, nodesGetRemoteQueryOutputSort(&sort->node));
}

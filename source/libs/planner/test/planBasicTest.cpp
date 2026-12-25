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

#include "planTestUtil.h"

#include <cstring>

#include "functionMgt.h"
#include "mockCatalogService.h"
#include "planInt.h"
#include "planner.h"
#include "qcost.h"
#include "ttime.h"
#include "stub.h"
#include "tglobal.h"

extern "C" void nodesTestSetStrictAppendFailOnce(void);

using namespace std;

class PlanBasicTest : public PlannerTestBase {};

namespace {

int32_t failColumnClone(const SNode*, SNode** output) {
  *output = nullptr;
  return TSDB_CODE_OUT_OF_MEMORY;
}

template <typename T>
T* makePlanNode(ENodeType type) {
  T* pNode = nullptr;
  if (TSDB_CODE_SUCCESS != nodesMakeNode(type, reinterpret_cast<SNode**>(&pNode))) {
    return nullptr;
  }
  return pNode;
}

SColumnNode* makePlanColumn(const char* name) {
  SColumnNode* pColumn = makePlanNode<SColumnNode>(QUERY_NODE_COLUMN);
  if (pColumn == nullptr) {
    return nullptr;
  }
  pColumn->node.resType.type = TSDB_DATA_TYPE_INT;
  pColumn->node.resType.bytes = sizeof(int32_t);
  pColumn->colType = COLUMN_TYPE_COLUMN;
  tstrncpy(pColumn->colName, name, sizeof(pColumn->colName));
  tstrncpy(pColumn->node.aliasName, name, sizeof(pColumn->node.aliasName));
  tstrncpy(pColumn->node.userAlias, name, sizeof(pColumn->node.userAlias));
  return pColumn;
}

SExchangeLogicNode* makePlanExchange(int32_t groupId, const char* columnName) {
  SExchangeLogicNode* pExchange = makePlanNode<SExchangeLogicNode>(QUERY_NODE_LOGIC_PLAN_EXCHANGE);
  if (pExchange == nullptr) {
    return nullptr;
  }
  pExchange->srcStartGroupId = groupId;
  pExchange->srcEndGroupId = groupId;
  SColumnNode* pColumn = makePlanColumn(columnName);
  if (pColumn == nullptr ||
      TSDB_CODE_SUCCESS != nodesListMakeStrictAppend(&pExchange->node.pTargets, reinterpret_cast<SNode*>(pColumn))) {
    nodesDestroyNode(reinterpret_cast<SNode*>(pColumn));
    nodesDestroyNode(reinterpret_cast<SNode*>(pExchange));
    return nullptr;
  }
  return pExchange;
}

SMergeLogicNode* makePlanMerge(int32_t groupId, const char* columnName) {
  SMergeLogicNode* pMerge = makePlanNode<SMergeLogicNode>(QUERY_NODE_LOGIC_PLAN_MERGE);
  if (pMerge == nullptr) {
    return nullptr;
  }
  pMerge->srcGroupId = groupId;
  pMerge->srcEndGroupId = groupId;
  pMerge->numOfChannels = 1;
  pMerge->numOfSubplans = 1;
  SColumnNode* pColumn = makePlanColumn(columnName);
  if (pColumn == nullptr ||
      TSDB_CODE_SUCCESS != nodesListMakeStrictAppend(&pMerge->node.pTargets, reinterpret_cast<SNode*>(pColumn))) {
    nodesDestroyNode(reinterpret_cast<SNode*>(pColumn));
    nodesDestroyNode(reinterpret_cast<SNode*>(pMerge));
    return nullptr;
  }
  return pMerge;
}

SLogicSubplan* makeLogicSubplan(int32_t groupId, int32_t level, SLogicNode* pRoot) {
  SLogicSubplan* pSubplan = makePlanNode<SLogicSubplan>(QUERY_NODE_LOGIC_SUBPLAN);
  if (pSubplan == nullptr) {
    return nullptr;
  }
  pSubplan->id.queryId = 1;
  pSubplan->id.groupId = groupId;
  pSubplan->id.subplanId = groupId;
  pSubplan->level = level;
  pSubplan->subplanType = SUBPLAN_TYPE_MERGE;
  pSubplan->pNode = pRoot;
  return pSubplan;
}

const SPhysiNode* findPhysiNode(const SPhysiNode* pNode, ENodeType type) {
  if (pNode == nullptr) {
    return nullptr;
  }
  if (nodeType(reinterpret_cast<const SNode*>(pNode)) == type) {
    return pNode;
  }
  SNode* pChild = nullptr;
  FOREACH(pChild, pNode->pChildren) {
    const SPhysiNode* pFound = findPhysiNode(reinterpret_cast<const SPhysiNode*>(pChild), type);
    if (pFound != nullptr) {
      return pFound;
    }
  }
  return nullptr;
}

const SPhysiNode* findPhysiNodeInPlan(const SQueryPlan* pPlan, ENodeType type) {
  SNode* pLevelNode = nullptr;
  FOREACH(pLevelNode, pPlan->pSubplans) {
    SNode* pSubplanNode = nullptr;
    FOREACH(pSubplanNode, reinterpret_cast<SNodeListNode*>(pLevelNode)->pNodeList) {
      const SSubplan* pSubplan = reinterpret_cast<const SSubplan*>(pSubplanNode);
      const SPhysiNode* pFound = findPhysiNode(pSubplan->pNode, type);
      if (pFound != nullptr) {
        return pFound;
      }
    }
  }
  return nullptr;
}

const SSubplan* findPhysicalSubplan(const SQueryPlan* pPlan, int32_t groupId) {
  SNode* pLevelNode = nullptr;
  FOREACH(pLevelNode, pPlan->pSubplans) {
    SNode* pSubplanNode = nullptr;
    FOREACH(pSubplanNode, reinterpret_cast<SNodeListNode*>(pLevelNode)->pNodeList) {
      const SSubplan* pSubplan = reinterpret_cast<const SSubplan*>(pSubplanNode);
      if (pSubplan->id.groupId == groupId) {
        return pSubplan;
      }
    }
  }
  return nullptr;
}

const SSubplan* getPhysicalChild(const SSubplan* pParent, int32_t index, int32_t expectedGroupId) {
  if (pParent == nullptr) {
    return nullptr;
  }
  const SSubplan* pChild = reinterpret_cast<const SSubplan*>(nodesListGetNode(pParent->pChildren, index));
  if (pChild == nullptr) {
    return nullptr;
  }
  EXPECT_EQ(expectedGroupId, pChild->id.groupId);
  EXPECT_EQ(expectedGroupId, pChild->id.subplanId);
  EXPECT_EQ(1, LIST_LENGTH(pChild->pParents));
  if (LIST_LENGTH(pChild->pParents) != 1) {
    return nullptr;
  }
  EXPECT_EQ(pParent, reinterpret_cast<const SSubplan*>(nodesListGetNode(pChild->pParents, 0)));
  return pChild;
}

class MultiParentLogicPlanOwner {
 public:
  MultiParentLogicPlanOwner(SQueryLogicPlan* pPlan, SLogicSubplan* pSecondaryParent)
      : pPlan_(pPlan), pSecondaryParent_(pSecondaryParent) {}

  ~MultiParentLogicPlanOwner() {
    if (pSecondaryParent_ != nullptr) {
      nodesClearList(pSecondaryParent_->pChildren);
      pSecondaryParent_->pChildren = nullptr;
    }
    nodesDestroyNode(reinterpret_cast<SNode*>(pPlan_));
  }

  MultiParentLogicPlanOwner(const MultiParentLogicPlanOwner&) = delete;
  MultiParentLogicPlanOwner& operator=(const MultiParentLogicPlanOwner&) = delete;

 private:
  SQueryLogicPlan* pPlan_;
  SLogicSubplan*   pSecondaryParent_;
};

int32_t compositePrimaryKeyCatalogGetTableMeta(
    SCatalog*, SRequestConnInfo*, const SName* pTableName,
    STableMeta** ppTableMeta) {
  int32_t code =
      g_mockCatalogService->catalogGetTableMeta(pTableName, ppTableMeta);
  if (code == TSDB_CODE_SUCCESS && ppTableMeta != nullptr &&
      *ppTableMeta != nullptr &&
      strcmp(tNameGetTableName(pTableName), "t1") == 0) {
    if ((*ppTableMeta)->tableInfo.numOfColumns <= 1) {
      ADD_FAILURE() << "composite primary-key mock requires two columns";
      return TSDB_CODE_PLAN_INTERNAL_ERROR;
    }
    (*ppTableMeta)->tableInfo.numOfPKs = 1;
    (*ppTableMeta)->schema[1].flags |= COL_IS_KEY;
  }
  return code;
}

class CompositePrimaryKeyMetaGuard {
 public:
  CompositePrimaryKeyMetaGuard() {
    stub_.set(catalogGetTableMeta,
              compositePrimaryKeyCatalogGetTableMeta);
  }

  ~CompositePrimaryKeyMetaGuard() {
    stub_.reset(catalogGetTableMeta);
  }

 private:
  Stub stub_;
};

void addCompositePrimaryKeyScanColumn(SScanLogicNode* pScan) {
  SNode* pNode = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_COLUMN, &pNode), TSDB_CODE_SUCCESS);
  std::unique_ptr<SNode, void (*)(SNode*)> columnGuard(pNode,
                                                       nodesDestroyNode);
  SColumnNode* pColumn = reinterpret_cast<SColumnNode*>(pNode);
  pColumn->isPrimTs = true;
  pColumn->tableHasPk = true;
  pColumn->numOfPKs = 1;
  ASSERT_EQ(nodesListMakeStrictAppend(&pScan->pScanCols, pNode),
            TSDB_CODE_SUCCESS);
  columnGuard.release();
}

}  // namespace

TEST(PlanPhysicalCreationTest, MultiGroupJoinQualificationFollowsExactEdgesAcrossCuts) {
  constexpr int32_t kRootGroup = 1;
  constexpr int32_t kExchangeChildGroup = 2;
  constexpr int32_t kMergeChildGroup = 3;
  constexpr int32_t kGrandchildGroup = 4;
  constexpr int32_t kUnrelatedChildGroup = 6;
  constexpr int32_t kUnqualifiedRootGroup = 7;

  SProjectLogicNode* pProject = makePlanNode<SProjectLogicNode>(QUERY_NODE_LOGIC_PLAN_PROJECT);
  SJoinLogicNode*    pJoin = makePlanNode<SJoinLogicNode>(QUERY_NODE_LOGIC_PLAN_JOIN);
  ASSERT_NE(nullptr, pProject);
  ASSERT_NE(nullptr, pJoin);
  pJoin->joinAlgo = JOIN_ALGO_HASH;
  pJoin->joinType = JOIN_TYPE_INNER;
  pJoin->subType = JOIN_STYPE_NONE;
  pJoin->multiGroupJoin = true;

  SExchangeLogicNode* pJoinExchange = makePlanExchange(kExchangeChildGroup, "left_key");
  SMergeLogicNode*    pJoinMerge = makePlanMerge(kMergeChildGroup, "right_key");
  SExchangeLogicNode* pUnrelatedExchange = makePlanExchange(kUnrelatedChildGroup, "unrelated_key");
  ASSERT_NE(nullptr, pJoinExchange);
  ASSERT_NE(nullptr, pJoinMerge);
  ASSERT_NE(nullptr, pUnrelatedExchange);
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pJoin->node.pChildren, reinterpret_cast<SNode*>(pJoinExchange)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pJoin->node.pChildren, reinterpret_cast<SNode*>(pJoinMerge)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pProject->node.pChildren, reinterpret_cast<SNode*>(pJoin)));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pProject->node.pChildren, reinterpret_cast<SNode*>(pUnrelatedExchange)));

  SOperatorNode* pEquality = makePlanNode<SOperatorNode>(QUERY_NODE_OPERATOR);
  ASSERT_NE(nullptr, pEquality);
  pEquality->opType = OP_TYPE_EQUAL;
  pEquality->pLeft = reinterpret_cast<SNode*>(makePlanColumn("left_key"));
  pEquality->pRight = reinterpret_cast<SNode*>(makePlanColumn("right_key"));
  ASSERT_NE(nullptr, pEquality->pLeft);
  ASSERT_NE(nullptr, pEquality->pRight);
  pJoin->pColEqCond = reinterpret_cast<SNode*>(pEquality);
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pJoin->node.pTargets, reinterpret_cast<SNode*>(makePlanColumn("left_key"))));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pJoin->node.pTargets, reinterpret_cast<SNode*>(makePlanColumn("right_key"))));

  SLogicSubplan* pRoot = makeLogicSubplan(kRootGroup, 0, reinterpret_cast<SLogicNode*>(pProject));
  SLogicSubplan* pExchangeChild = makeLogicSubplan(
      kExchangeChildGroup, 1, reinterpret_cast<SLogicNode*>(makePlanExchange(kGrandchildGroup, "grandchild_key")));
  SLogicSubplan* pMergeChild =
      makeLogicSubplan(kMergeChildGroup, 1, reinterpret_cast<SLogicNode*>(makePlanExchange(30, "merge_leaf_key")));
  SLogicSubplan* pGrandchild =
      makeLogicSubplan(kGrandchildGroup, 2, reinterpret_cast<SLogicNode*>(makePlanExchange(40, "leaf_key")));
  SLogicSubplan* pUnrelatedChild = makeLogicSubplan(
      kUnrelatedChildGroup, 1, reinterpret_cast<SLogicNode*>(makePlanExchange(60, "unrelated_leaf_key")));
  SProjectLogicNode*  pUnqualifiedProject = makePlanNode<SProjectLogicNode>(QUERY_NODE_LOGIC_PLAN_PROJECT);
  SExchangeLogicNode* pUnqualifiedRoute = makePlanExchange(kExchangeChildGroup, "unqualified_route_key");
  ASSERT_NE(nullptr, pUnqualifiedProject);
  ASSERT_NE(nullptr, pUnqualifiedRoute);
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pUnqualifiedProject->node.pChildren,
                                                         reinterpret_cast<SNode*>(pUnqualifiedRoute)));
  SLogicSubplan* pUnqualifiedRoot =
      makeLogicSubplan(kUnqualifiedRootGroup, 0, reinterpret_cast<SLogicNode*>(pUnqualifiedProject));
  ASSERT_NE(nullptr, pRoot);
  ASSERT_NE(nullptr, pExchangeChild);
  ASSERT_NE(nullptr, pMergeChild);
  ASSERT_NE(nullptr, pGrandchild);
  ASSERT_NE(nullptr, pUnrelatedChild);
  ASSERT_NE(nullptr, pUnqualifiedRoot);
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pRoot->pChildren, reinterpret_cast<SNode*>(pExchangeChild)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pRoot->pChildren, reinterpret_cast<SNode*>(pMergeChild)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pRoot->pChildren, reinterpret_cast<SNode*>(pUnrelatedChild)));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pExchangeChild->pChildren, reinterpret_cast<SNode*>(pGrandchild)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeAppend(&pExchangeChild->pParents, reinterpret_cast<SNode*>(pRoot)));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeAppend(&pExchangeChild->pParents, reinterpret_cast<SNode*>(pUnqualifiedRoot)));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeAppend(&pUnqualifiedRoot->pChildren, reinterpret_cast<SNode*>(pExchangeChild)));

  SQueryLogicPlan* pLogicPlan = makePlanNode<SQueryLogicPlan>(QUERY_NODE_LOGIC_PLAN);
  ASSERT_NE(nullptr, pLogicPlan);
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pLogicPlan->pTopSubplans, reinterpret_cast<SNode*>(pRoot)));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pLogicPlan->pTopSubplans, reinterpret_cast<SNode*>(pUnqualifiedRoot)));
  MultiParentLogicPlanOwner logicPlanOwner(pLogicPlan, pUnqualifiedRoot);

  SNode ast = {};
  ast.type = QUERY_NODE_SELECT_STMT;
  SPlanContext planContext = {};
  planContext.queryId = 1;
  planContext.pAstRoot = &ast;
  SQueryPlan* pPhysicalPlan = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, createPhysiPlan(&planContext, pLogicPlan, &pPhysicalPlan, nullptr));
  unique_ptr<SNode, decltype(&nodesDestroyNode)> physicalPlanGuard(reinterpret_cast<SNode*>(pPhysicalPlan),
                                                                   nodesDestroyNode);

  const SSubplan* pPhysicalRoot = findPhysicalSubplan(pPhysicalPlan, kRootGroup);
  const SSubplan* pPhysicalUnqualifiedRoot = findPhysicalSubplan(pPhysicalPlan, kUnqualifiedRootGroup);
  ASSERT_NE(nullptr, pPhysicalRoot);
  ASSERT_NE(nullptr, pPhysicalUnqualifiedRoot);
  EXPECT_EQ(8, pPhysicalPlan->numOfSubplans);
  EXPECT_EQ(kRootGroup, pPhysicalRoot->id.subplanId);
  EXPECT_EQ(kUnqualifiedRootGroup, pPhysicalUnqualifiedRoot->id.subplanId);
  EXPECT_EQ(0, LIST_LENGTH(pPhysicalRoot->pParents));
  EXPECT_EQ(0, LIST_LENGTH(pPhysicalUnqualifiedRoot->pParents));
  EXPECT_FALSE(pPhysicalRoot->inheritedMultiGroupJoin);
  EXPECT_FALSE(pPhysicalUnqualifiedRoot->inheritedMultiGroupJoin);

  const SSubplan* pQualifiedExchangeChild = getPhysicalChild(pPhysicalRoot, 0, kExchangeChildGroup);
  const SSubplan* pQualifiedMergeChild = getPhysicalChild(pPhysicalRoot, 1, kMergeChildGroup);
  const SSubplan* pUnrelatedChildBranch = getPhysicalChild(pPhysicalRoot, 2, kUnrelatedChildGroup);
  const SSubplan* pUnqualifiedExchangeChild = getPhysicalChild(pPhysicalUnqualifiedRoot, 0, kExchangeChildGroup);
  ASSERT_NE(nullptr, pQualifiedExchangeChild);
  ASSERT_NE(nullptr, pQualifiedMergeChild);
  ASSERT_NE(nullptr, pUnrelatedChildBranch);
  ASSERT_NE(nullptr, pUnqualifiedExchangeChild);
  EXPECT_TRUE(pQualifiedExchangeChild->inheritedMultiGroupJoin);
  EXPECT_TRUE(pQualifiedMergeChild->inheritedMultiGroupJoin);
  EXPECT_FALSE(pUnrelatedChildBranch->inheritedMultiGroupJoin);
  EXPECT_FALSE(pUnqualifiedExchangeChild->inheritedMultiGroupJoin);
  EXPECT_NE(pQualifiedExchangeChild, pUnqualifiedExchangeChild);
  EXPECT_EQ(pQualifiedExchangeChild->id.groupId, pUnqualifiedExchangeChild->id.groupId);
  EXPECT_EQ(pQualifiedExchangeChild->id.subplanId, pUnqualifiedExchangeChild->id.subplanId);

  const SSubplan* pQualifiedGrandchild = getPhysicalChild(pQualifiedExchangeChild, 0, kGrandchildGroup);
  const SSubplan* pUnqualifiedGrandchild = getPhysicalChild(pUnqualifiedExchangeChild, 0, kGrandchildGroup);
  ASSERT_NE(nullptr, pQualifiedGrandchild);
  ASSERT_NE(nullptr, pUnqualifiedGrandchild);
  EXPECT_TRUE(pQualifiedGrandchild->inheritedMultiGroupJoin);
  EXPECT_FALSE(pUnqualifiedGrandchild->inheritedMultiGroupJoin);
  EXPECT_NE(pQualifiedGrandchild, pUnqualifiedGrandchild);
  EXPECT_EQ(pQualifiedGrandchild->id.groupId, pUnqualifiedGrandchild->id.groupId);
  EXPECT_EQ(pQualifiedGrandchild->id.subplanId, pUnqualifiedGrandchild->id.subplanId);
}

TEST(PlanPhysicalCreationTest, NestedMultiGroupJoinsQualifyOnlyTheirExactSubplanEdges) {
  constexpr int32_t kRootGroup = 101;
  constexpr int32_t kOuterExchangeGroup = 102;
  constexpr int32_t kInnerExchangeGroup = 103;
  constexpr int32_t kInnerMergeGroup = 104;
  constexpr int32_t kSiblingGroup = 105;
  constexpr int32_t kOuterDescendantGroup = 202;
  constexpr int32_t kInnerExchangeDescendantGroup = 203;
  constexpr int32_t kInnerMergeDescendantGroup = 204;
  constexpr int32_t kSiblingDescendantGroup = 205;
  constexpr int32_t kInnerMarkedRootGroup = 111;
  constexpr int32_t kInnerMarkedOuterExchangeGroup = 112;
  constexpr int32_t kMarkedInnerExchangeGroup = 113;
  constexpr int32_t kMarkedInnerMergeGroup = 114;
  constexpr int32_t kInnerMarkedSiblingGroup = 115;
  constexpr int32_t kInnerMarkedOuterDescendantGroup = 212;
  constexpr int32_t kMarkedInnerExchangeDescendantGroup = 213;
  constexpr int32_t kMarkedInnerMergeDescendantGroup = 214;
  constexpr int32_t kInnerMarkedSiblingDescendantGroup = 215;

  SExchangeLogicNode* pInnerExchange = makePlanExchange(kInnerExchangeGroup, "inner_left_key");
  SMergeLogicNode*    pInnerMerge = makePlanMerge(kInnerMergeGroup, "inner_right_key");
  SJoinLogicNode*     pInnerJoin = makePlanNode<SJoinLogicNode>(QUERY_NODE_LOGIC_PLAN_JOIN);
  ASSERT_NE(nullptr, pInnerExchange);
  ASSERT_NE(nullptr, pInnerMerge);
  ASSERT_NE(nullptr, pInnerJoin);
  pInnerJoin->joinAlgo = JOIN_ALGO_HASH;
  pInnerJoin->joinType = JOIN_TYPE_INNER;
  pInnerJoin->subType = JOIN_STYPE_NONE;
  pInnerJoin->multiGroupJoin = false;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pInnerJoin->node.pChildren, reinterpret_cast<SNode*>(pInnerExchange)));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pInnerJoin->node.pChildren, reinterpret_cast<SNode*>(pInnerMerge)));

  SOperatorNode* pInnerEquality = makePlanNode<SOperatorNode>(QUERY_NODE_OPERATOR);
  ASSERT_NE(nullptr, pInnerEquality);
  pInnerEquality->opType = OP_TYPE_EQUAL;
  pInnerEquality->pLeft = reinterpret_cast<SNode*>(makePlanColumn("inner_left_key"));
  pInnerEquality->pRight = reinterpret_cast<SNode*>(makePlanColumn("inner_right_key"));
  ASSERT_NE(nullptr, pInnerEquality->pLeft);
  ASSERT_NE(nullptr, pInnerEquality->pRight);
  pInnerJoin->pColEqCond = reinterpret_cast<SNode*>(pInnerEquality);
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pInnerJoin->node.pTargets,
                                                         reinterpret_cast<SNode*>(makePlanColumn("inner_left_key"))));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pInnerJoin->node.pTargets,
                                                         reinterpret_cast<SNode*>(makePlanColumn("inner_right_key"))));

  SExchangeLogicNode* pOuterExchange = makePlanExchange(kOuterExchangeGroup, "outer_right_key");
  SJoinLogicNode*     pOuterJoin = makePlanNode<SJoinLogicNode>(QUERY_NODE_LOGIC_PLAN_JOIN);
  ASSERT_NE(nullptr, pOuterExchange);
  ASSERT_NE(nullptr, pOuterJoin);
  pOuterJoin->joinAlgo = JOIN_ALGO_HASH;
  pOuterJoin->joinType = JOIN_TYPE_INNER;
  pOuterJoin->subType = JOIN_STYPE_NONE;
  pOuterJoin->multiGroupJoin = true;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pOuterJoin->node.pChildren, reinterpret_cast<SNode*>(pInnerJoin)));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pOuterJoin->node.pChildren, reinterpret_cast<SNode*>(pOuterExchange)));

  SOperatorNode* pOuterEquality = makePlanNode<SOperatorNode>(QUERY_NODE_OPERATOR);
  ASSERT_NE(nullptr, pOuterEquality);
  pOuterEquality->opType = OP_TYPE_EQUAL;
  pOuterEquality->pLeft = reinterpret_cast<SNode*>(makePlanColumn("inner_left_key"));
  pOuterEquality->pRight = reinterpret_cast<SNode*>(makePlanColumn("outer_right_key"));
  ASSERT_NE(nullptr, pOuterEquality->pLeft);
  ASSERT_NE(nullptr, pOuterEquality->pRight);
  pOuterJoin->pColEqCond = reinterpret_cast<SNode*>(pOuterEquality);
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pOuterJoin->node.pTargets,
                                                         reinterpret_cast<SNode*>(makePlanColumn("inner_left_key"))));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pOuterJoin->node.pTargets,
                                                         reinterpret_cast<SNode*>(makePlanColumn("outer_right_key"))));

  SProjectLogicNode*  pProject = makePlanNode<SProjectLogicNode>(QUERY_NODE_LOGIC_PLAN_PROJECT);
  SExchangeLogicNode* pSiblingExchange = makePlanExchange(kSiblingGroup, "sibling_key");
  ASSERT_NE(nullptr, pProject);
  ASSERT_NE(nullptr, pSiblingExchange);
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pProject->node.pChildren, reinterpret_cast<SNode*>(pOuterJoin)));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pProject->node.pChildren, reinterpret_cast<SNode*>(pSiblingExchange)));

  SLogicSubplan* pRoot = makeLogicSubplan(kRootGroup, 0, reinterpret_cast<SLogicNode*>(pProject));
  SLogicSubplan* pOuterChild =
      makeLogicSubplan(kOuterExchangeGroup, 1,
                       reinterpret_cast<SLogicNode*>(makePlanExchange(kOuterDescendantGroup, "outer_descendant_key")));
  SLogicSubplan* pInnerExchangeChild = makeLogicSubplan(
      kInnerExchangeGroup, 1,
      reinterpret_cast<SLogicNode*>(makePlanExchange(kInnerExchangeDescendantGroup, "inner_exchange_descendant_key")));
  SLogicSubplan* pInnerMergeChild = makeLogicSubplan(
      kInnerMergeGroup, 1,
      reinterpret_cast<SLogicNode*>(makePlanExchange(kInnerMergeDescendantGroup, "inner_merge_descendant_key")));
  SLogicSubplan* pSiblingChild = makeLogicSubplan(
      kSiblingGroup, 1,
      reinterpret_cast<SLogicNode*>(makePlanExchange(kSiblingDescendantGroup, "sibling_descendant_key")));
  SLogicSubplan* pOuterDescendant = makeLogicSubplan(
      kOuterDescendantGroup, 2, reinterpret_cast<SLogicNode*>(makePlanExchange(302, "outer_leaf_key")));
  SLogicSubplan* pInnerExchangeDescendant =
      makeLogicSubplan(kInnerExchangeDescendantGroup, 2,
                       reinterpret_cast<SLogicNode*>(makePlanExchange(303, "inner_exchange_leaf_key")));
  SLogicSubplan* pInnerMergeDescendant = makeLogicSubplan(
      kInnerMergeDescendantGroup, 2, reinterpret_cast<SLogicNode*>(makePlanExchange(304, "inner_merge_leaf_key")));
  SLogicSubplan* pSiblingDescendant = makeLogicSubplan(
      kSiblingDescendantGroup, 2, reinterpret_cast<SLogicNode*>(makePlanExchange(305, "sibling_leaf_key")));
  ASSERT_NE(nullptr, pRoot);
  ASSERT_NE(nullptr, pOuterChild);
  ASSERT_NE(nullptr, pInnerExchangeChild);
  ASSERT_NE(nullptr, pInnerMergeChild);
  ASSERT_NE(nullptr, pSiblingChild);
  ASSERT_NE(nullptr, pOuterDescendant);
  ASSERT_NE(nullptr, pInnerExchangeDescendant);
  ASSERT_NE(nullptr, pInnerMergeDescendant);
  ASSERT_NE(nullptr, pSiblingDescendant);
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pRoot->pChildren, reinterpret_cast<SNode*>(pOuterChild)));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pRoot->pChildren, reinterpret_cast<SNode*>(pInnerExchangeChild)));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pRoot->pChildren, reinterpret_cast<SNode*>(pInnerMergeChild)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pRoot->pChildren, reinterpret_cast<SNode*>(pSiblingChild)));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pOuterChild->pChildren, reinterpret_cast<SNode*>(pOuterDescendant)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pInnerExchangeChild->pChildren,
                                                         reinterpret_cast<SNode*>(pInnerExchangeDescendant)));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pInnerMergeChild->pChildren, reinterpret_cast<SNode*>(pInnerMergeDescendant)));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pSiblingChild->pChildren, reinterpret_cast<SNode*>(pSiblingDescendant)));

  SExchangeLogicNode* pMarkedInnerExchange = makePlanExchange(kMarkedInnerExchangeGroup, "marked_inner_left_key");
  SMergeLogicNode*    pMarkedInnerMerge = makePlanMerge(kMarkedInnerMergeGroup, "marked_inner_right_key");
  SJoinLogicNode*     pMarkedInnerJoin = makePlanNode<SJoinLogicNode>(QUERY_NODE_LOGIC_PLAN_JOIN);
  ASSERT_NE(nullptr, pMarkedInnerExchange);
  ASSERT_NE(nullptr, pMarkedInnerMerge);
  ASSERT_NE(nullptr, pMarkedInnerJoin);
  pMarkedInnerJoin->joinAlgo = JOIN_ALGO_HASH;
  pMarkedInnerJoin->joinType = JOIN_TYPE_INNER;
  pMarkedInnerJoin->subType = JOIN_STYPE_NONE;
  pMarkedInnerJoin->multiGroupJoin = true;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pMarkedInnerJoin->node.pChildren,
                                                         reinterpret_cast<SNode*>(pMarkedInnerExchange)));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pMarkedInnerJoin->node.pChildren, reinterpret_cast<SNode*>(pMarkedInnerMerge)));

  SOperatorNode* pMarkedInnerEquality = makePlanNode<SOperatorNode>(QUERY_NODE_OPERATOR);
  ASSERT_NE(nullptr, pMarkedInnerEquality);
  pMarkedInnerEquality->opType = OP_TYPE_EQUAL;
  pMarkedInnerEquality->pLeft = reinterpret_cast<SNode*>(makePlanColumn("marked_inner_left_key"));
  pMarkedInnerEquality->pRight = reinterpret_cast<SNode*>(makePlanColumn("marked_inner_right_key"));
  ASSERT_NE(nullptr, pMarkedInnerEquality->pLeft);
  ASSERT_NE(nullptr, pMarkedInnerEquality->pRight);
  pMarkedInnerJoin->pColEqCond = reinterpret_cast<SNode*>(pMarkedInnerEquality);
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pMarkedInnerJoin->node.pTargets,
                                      reinterpret_cast<SNode*>(makePlanColumn("marked_inner_left_key"))));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pMarkedInnerJoin->node.pTargets,
                                      reinterpret_cast<SNode*>(makePlanColumn("marked_inner_right_key"))));

  SExchangeLogicNode* pInnerMarkedOuterExchange =
      makePlanExchange(kInnerMarkedOuterExchangeGroup, "inner_marked_outer_right_key");
  SJoinLogicNode* pUnmarkedOuterJoin = makePlanNode<SJoinLogicNode>(QUERY_NODE_LOGIC_PLAN_JOIN);
  ASSERT_NE(nullptr, pInnerMarkedOuterExchange);
  ASSERT_NE(nullptr, pUnmarkedOuterJoin);
  pUnmarkedOuterJoin->joinAlgo = JOIN_ALGO_HASH;
  pUnmarkedOuterJoin->joinType = JOIN_TYPE_INNER;
  pUnmarkedOuterJoin->subType = JOIN_STYPE_NONE;
  pUnmarkedOuterJoin->multiGroupJoin = false;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pUnmarkedOuterJoin->node.pChildren, reinterpret_cast<SNode*>(pMarkedInnerJoin)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pUnmarkedOuterJoin->node.pChildren,
                                                         reinterpret_cast<SNode*>(pInnerMarkedOuterExchange)));

  SOperatorNode* pUnmarkedOuterEquality = makePlanNode<SOperatorNode>(QUERY_NODE_OPERATOR);
  ASSERT_NE(nullptr, pUnmarkedOuterEquality);
  pUnmarkedOuterEquality->opType = OP_TYPE_EQUAL;
  pUnmarkedOuterEquality->pLeft = reinterpret_cast<SNode*>(makePlanColumn("marked_inner_left_key"));
  pUnmarkedOuterEquality->pRight = reinterpret_cast<SNode*>(makePlanColumn("inner_marked_outer_right_key"));
  ASSERT_NE(nullptr, pUnmarkedOuterEquality->pLeft);
  ASSERT_NE(nullptr, pUnmarkedOuterEquality->pRight);
  pUnmarkedOuterJoin->pColEqCond = reinterpret_cast<SNode*>(pUnmarkedOuterEquality);
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pUnmarkedOuterJoin->node.pTargets,
                                      reinterpret_cast<SNode*>(makePlanColumn("marked_inner_left_key"))));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pUnmarkedOuterJoin->node.pTargets,
                                      reinterpret_cast<SNode*>(makePlanColumn("inner_marked_outer_right_key"))));

  SProjectLogicNode*  pInnerMarkedProject = makePlanNode<SProjectLogicNode>(QUERY_NODE_LOGIC_PLAN_PROJECT);
  SExchangeLogicNode* pInnerMarkedSiblingExchange =
      makePlanExchange(kInnerMarkedSiblingGroup, "inner_marked_sibling_key");
  ASSERT_NE(nullptr, pInnerMarkedProject);
  ASSERT_NE(nullptr, pInnerMarkedSiblingExchange);
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pInnerMarkedProject->node.pChildren,
                                                         reinterpret_cast<SNode*>(pUnmarkedOuterJoin)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pInnerMarkedProject->node.pChildren,
                                                         reinterpret_cast<SNode*>(pInnerMarkedSiblingExchange)));

  SLogicSubplan* pInnerMarkedRoot =
      makeLogicSubplan(kInnerMarkedRootGroup, 0, reinterpret_cast<SLogicNode*>(pInnerMarkedProject));
  SLogicSubplan* pInnerMarkedOuterChild =
      makeLogicSubplan(kInnerMarkedOuterExchangeGroup, 1,
                       reinterpret_cast<SLogicNode*>(
                           makePlanExchange(kInnerMarkedOuterDescendantGroup, "inner_marked_outer_descendant_key")));
  SLogicSubplan* pMarkedInnerExchangeChild =
      makeLogicSubplan(kMarkedInnerExchangeGroup, 1,
                       reinterpret_cast<SLogicNode*>(makePlanExchange(kMarkedInnerExchangeDescendantGroup,
                                                                      "marked_inner_exchange_descendant_key")));
  SLogicSubplan* pMarkedInnerMergeChild =
      makeLogicSubplan(kMarkedInnerMergeGroup, 1,
                       reinterpret_cast<SLogicNode*>(
                           makePlanExchange(kMarkedInnerMergeDescendantGroup, "marked_inner_merge_descendant_key")));
  SLogicSubplan* pInnerMarkedSiblingChild =
      makeLogicSubplan(kInnerMarkedSiblingGroup, 1,
                       reinterpret_cast<SLogicNode*>(makePlanExchange(kInnerMarkedSiblingDescendantGroup,
                                                                      "inner_marked_sibling_descendant_key")));
  SLogicSubplan* pInnerMarkedOuterDescendant =
      makeLogicSubplan(kInnerMarkedOuterDescendantGroup, 2,
                       reinterpret_cast<SLogicNode*>(makePlanExchange(312, "inner_marked_outer_leaf_key")));
  SLogicSubplan* pMarkedInnerExchangeDescendant =
      makeLogicSubplan(kMarkedInnerExchangeDescendantGroup, 2,
                       reinterpret_cast<SLogicNode*>(makePlanExchange(313, "marked_inner_exchange_leaf_key")));
  SLogicSubplan* pMarkedInnerMergeDescendant =
      makeLogicSubplan(kMarkedInnerMergeDescendantGroup, 2,
                       reinterpret_cast<SLogicNode*>(makePlanExchange(314, "marked_inner_merge_leaf_key")));
  SLogicSubplan* pInnerMarkedSiblingDescendant =
      makeLogicSubplan(kInnerMarkedSiblingDescendantGroup, 2,
                       reinterpret_cast<SLogicNode*>(makePlanExchange(315, "inner_marked_sibling_leaf_key")));
  ASSERT_NE(nullptr, pInnerMarkedRoot);
  ASSERT_NE(nullptr, pInnerMarkedOuterChild);
  ASSERT_NE(nullptr, pMarkedInnerExchangeChild);
  ASSERT_NE(nullptr, pMarkedInnerMergeChild);
  ASSERT_NE(nullptr, pInnerMarkedSiblingChild);
  ASSERT_NE(nullptr, pInnerMarkedOuterDescendant);
  ASSERT_NE(nullptr, pMarkedInnerExchangeDescendant);
  ASSERT_NE(nullptr, pMarkedInnerMergeDescendant);
  ASSERT_NE(nullptr, pInnerMarkedSiblingDescendant);
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pInnerMarkedRoot->pChildren, reinterpret_cast<SNode*>(pInnerMarkedOuterChild)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pInnerMarkedRoot->pChildren,
                                                         reinterpret_cast<SNode*>(pMarkedInnerExchangeChild)));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pInnerMarkedRoot->pChildren, reinterpret_cast<SNode*>(pMarkedInnerMergeChild)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pInnerMarkedRoot->pChildren,
                                                         reinterpret_cast<SNode*>(pInnerMarkedSiblingChild)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pInnerMarkedOuterChild->pChildren,
                                                         reinterpret_cast<SNode*>(pInnerMarkedOuterDescendant)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pMarkedInnerExchangeChild->pChildren,
                                                         reinterpret_cast<SNode*>(pMarkedInnerExchangeDescendant)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pMarkedInnerMergeChild->pChildren,
                                                         reinterpret_cast<SNode*>(pMarkedInnerMergeDescendant)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pInnerMarkedSiblingChild->pChildren,
                                                         reinterpret_cast<SNode*>(pInnerMarkedSiblingDescendant)));

  SQueryLogicPlan* pLogicPlan = makePlanNode<SQueryLogicPlan>(QUERY_NODE_LOGIC_PLAN);
  ASSERT_NE(nullptr, pLogicPlan);
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pLogicPlan->pTopSubplans, reinterpret_cast<SNode*>(pRoot)));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesListMakeStrictAppend(&pLogicPlan->pTopSubplans, reinterpret_cast<SNode*>(pInnerMarkedRoot)));
  unique_ptr<SNode, decltype(&nodesDestroyNode)> logicPlanGuard(reinterpret_cast<SNode*>(pLogicPlan), nodesDestroyNode);

  SNode ast = {};
  ast.type = QUERY_NODE_SELECT_STMT;
  SPlanContext planContext = {};
  planContext.queryId = 1;
  planContext.pAstRoot = &ast;
  SQueryPlan* pPhysicalPlan = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, createPhysiPlan(&planContext, pLogicPlan, &pPhysicalPlan, nullptr));
  unique_ptr<SNode, decltype(&nodesDestroyNode)> physicalPlanGuard(reinterpret_cast<SNode*>(pPhysicalPlan),
                                                                   nodesDestroyNode);

  const SSubplan* pPhysicalRoot = findPhysicalSubplan(pPhysicalPlan, kRootGroup);
  const SSubplan* pPhysicalInnerMarkedRoot = findPhysicalSubplan(pPhysicalPlan, kInnerMarkedRootGroup);
  ASSERT_NE(nullptr, pPhysicalRoot);
  ASSERT_NE(nullptr, pPhysicalInnerMarkedRoot);
  EXPECT_EQ(18, pPhysicalPlan->numOfSubplans);
  EXPECT_EQ(kRootGroup, pPhysicalRoot->id.subplanId);
  EXPECT_EQ(kInnerMarkedRootGroup, pPhysicalInnerMarkedRoot->id.subplanId);
  EXPECT_EQ(0, LIST_LENGTH(pPhysicalRoot->pParents));
  EXPECT_EQ(0, LIST_LENGTH(pPhysicalInnerMarkedRoot->pParents));
  EXPECT_FALSE(pPhysicalRoot->inheritedMultiGroupJoin);
  EXPECT_FALSE(pPhysicalInnerMarkedRoot->inheritedMultiGroupJoin);

  const SPhysiNode* pPhysicalProject = pPhysicalRoot->pNode;
  ASSERT_NE(nullptr, pPhysicalProject);
  ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_PROJECT, nodeType(pPhysicalProject));
  ASSERT_EQ(2, LIST_LENGTH(pPhysicalProject->pChildren));
  const auto* pPhysicalOuterJoin =
      reinterpret_cast<const SHashJoinPhysiNode*>(nodesListGetNode(pPhysicalProject->pChildren, 0));
  const SPhysiNode* pPhysicalSiblingRoute =
      reinterpret_cast<const SPhysiNode*>(nodesListGetNode(pPhysicalProject->pChildren, 1));
  ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN, nodeType(pPhysicalOuterJoin));
  ASSERT_TRUE(pPhysicalOuterJoin->multiGroupJoin);
  ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_EXCHANGE, nodeType(pPhysicalSiblingRoute));
  EXPECT_EQ(kSiblingGroup, reinterpret_cast<const SExchangePhysiNode*>(pPhysicalSiblingRoute)->srcStartGroupId);
  EXPECT_EQ(kSiblingGroup, reinterpret_cast<const SExchangePhysiNode*>(pPhysicalSiblingRoute)->srcEndGroupId);

  ASSERT_EQ(2, LIST_LENGTH(pPhysicalOuterJoin->node.pChildren));
  const auto* pPhysicalInnerJoin =
      reinterpret_cast<const SHashJoinPhysiNode*>(nodesListGetNode(pPhysicalOuterJoin->node.pChildren, 0));
  const SPhysiNode* pPhysicalOuterRoute =
      reinterpret_cast<const SPhysiNode*>(nodesListGetNode(pPhysicalOuterJoin->node.pChildren, 1));
  ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN, nodeType(pPhysicalInnerJoin));
  ASSERT_FALSE(pPhysicalInnerJoin->multiGroupJoin);
  ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_EXCHANGE, nodeType(pPhysicalOuterRoute));
  EXPECT_EQ(kOuterExchangeGroup, reinterpret_cast<const SExchangePhysiNode*>(pPhysicalOuterRoute)->srcStartGroupId);
  EXPECT_EQ(kOuterExchangeGroup, reinterpret_cast<const SExchangePhysiNode*>(pPhysicalOuterRoute)->srcEndGroupId);

  ASSERT_EQ(2, LIST_LENGTH(pPhysicalInnerJoin->node.pChildren));
  const SPhysiNode* pPhysicalInnerExchangeRoute =
      reinterpret_cast<const SPhysiNode*>(nodesListGetNode(pPhysicalInnerJoin->node.pChildren, 0));
  const SPhysiNode* pPhysicalInnerMergeRoute =
      reinterpret_cast<const SPhysiNode*>(nodesListGetNode(pPhysicalInnerJoin->node.pChildren, 1));
  ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_EXCHANGE, nodeType(pPhysicalInnerExchangeRoute));
  EXPECT_EQ(kInnerExchangeGroup,
            reinterpret_cast<const SExchangePhysiNode*>(pPhysicalInnerExchangeRoute)->srcStartGroupId);
  EXPECT_EQ(kInnerExchangeGroup,
            reinterpret_cast<const SExchangePhysiNode*>(pPhysicalInnerExchangeRoute)->srcEndGroupId);
  ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_MERGE, nodeType(pPhysicalInnerMergeRoute));
  EXPECT_EQ(kInnerMergeGroup, reinterpret_cast<const SMergePhysiNode*>(pPhysicalInnerMergeRoute)->srcGroupId);
  EXPECT_EQ(kInnerMergeGroup, reinterpret_cast<const SMergePhysiNode*>(pPhysicalInnerMergeRoute)->srcEndGroupId);

  const SSubplan* pPhysicalOuterChild = getPhysicalChild(pPhysicalRoot, 0, kOuterExchangeGroup);
  const SSubplan* pPhysicalInnerExchangeChild = getPhysicalChild(pPhysicalRoot, 1, kInnerExchangeGroup);
  const SSubplan* pPhysicalInnerMergeChild = getPhysicalChild(pPhysicalRoot, 2, kInnerMergeGroup);
  const SSubplan* pPhysicalSiblingChild = getPhysicalChild(pPhysicalRoot, 3, kSiblingGroup);
  ASSERT_NE(nullptr, pPhysicalOuterChild);
  ASSERT_NE(nullptr, pPhysicalInnerExchangeChild);
  ASSERT_NE(nullptr, pPhysicalInnerMergeChild);
  ASSERT_NE(nullptr, pPhysicalSiblingChild);
  EXPECT_TRUE(pPhysicalOuterChild->inheritedMultiGroupJoin);
  EXPECT_TRUE(pPhysicalInnerExchangeChild->inheritedMultiGroupJoin);
  EXPECT_TRUE(pPhysicalInnerMergeChild->inheritedMultiGroupJoin);
  EXPECT_FALSE(pPhysicalSiblingChild->inheritedMultiGroupJoin);

  const SSubplan* pPhysicalOuterDescendant = getPhysicalChild(pPhysicalOuterChild, 0, kOuterDescendantGroup);
  const SSubplan* pPhysicalInnerExchangeDescendant =
      getPhysicalChild(pPhysicalInnerExchangeChild, 0, kInnerExchangeDescendantGroup);
  const SSubplan* pPhysicalInnerMergeDescendant =
      getPhysicalChild(pPhysicalInnerMergeChild, 0, kInnerMergeDescendantGroup);
  const SSubplan* pPhysicalSiblingDescendant = getPhysicalChild(pPhysicalSiblingChild, 0, kSiblingDescendantGroup);
  ASSERT_NE(nullptr, pPhysicalOuterDescendant);
  ASSERT_NE(nullptr, pPhysicalInnerExchangeDescendant);
  ASSERT_NE(nullptr, pPhysicalInnerMergeDescendant);
  ASSERT_NE(nullptr, pPhysicalSiblingDescendant);
  EXPECT_TRUE(pPhysicalOuterDescendant->inheritedMultiGroupJoin);
  EXPECT_TRUE(pPhysicalInnerExchangeDescendant->inheritedMultiGroupJoin);
  EXPECT_TRUE(pPhysicalInnerMergeDescendant->inheritedMultiGroupJoin);
  EXPECT_FALSE(pPhysicalSiblingDescendant->inheritedMultiGroupJoin);

  const SPhysiNode* pPhysicalInnerMarkedProject = pPhysicalInnerMarkedRoot->pNode;
  ASSERT_NE(nullptr, pPhysicalInnerMarkedProject);
  ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_PROJECT, nodeType(pPhysicalInnerMarkedProject));
  ASSERT_EQ(2, LIST_LENGTH(pPhysicalInnerMarkedProject->pChildren));
  const auto* pPhysicalUnmarkedOuterJoin =
      reinterpret_cast<const SHashJoinPhysiNode*>(nodesListGetNode(pPhysicalInnerMarkedProject->pChildren, 0));
  const auto* pPhysicalInnerMarkedSiblingRoute =
      reinterpret_cast<const SExchangePhysiNode*>(nodesListGetNode(pPhysicalInnerMarkedProject->pChildren, 1));
  ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN, nodeType(pPhysicalUnmarkedOuterJoin));
  ASSERT_FALSE(pPhysicalUnmarkedOuterJoin->multiGroupJoin);
  ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_EXCHANGE, nodeType(pPhysicalInnerMarkedSiblingRoute));
  EXPECT_EQ(kInnerMarkedSiblingGroup, pPhysicalInnerMarkedSiblingRoute->srcStartGroupId);
  EXPECT_EQ(kInnerMarkedSiblingGroup, pPhysicalInnerMarkedSiblingRoute->srcEndGroupId);

  ASSERT_EQ(2, LIST_LENGTH(pPhysicalUnmarkedOuterJoin->node.pChildren));
  const auto* pPhysicalMarkedInnerJoin =
      reinterpret_cast<const SHashJoinPhysiNode*>(nodesListGetNode(pPhysicalUnmarkedOuterJoin->node.pChildren, 0));
  const auto* pPhysicalInnerMarkedOuterRoute =
      reinterpret_cast<const SExchangePhysiNode*>(nodesListGetNode(pPhysicalUnmarkedOuterJoin->node.pChildren, 1));
  ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN, nodeType(pPhysicalMarkedInnerJoin));
  ASSERT_TRUE(pPhysicalMarkedInnerJoin->multiGroupJoin);
  ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_EXCHANGE, nodeType(pPhysicalInnerMarkedOuterRoute));
  EXPECT_EQ(kInnerMarkedOuterExchangeGroup, pPhysicalInnerMarkedOuterRoute->srcStartGroupId);
  EXPECT_EQ(kInnerMarkedOuterExchangeGroup, pPhysicalInnerMarkedOuterRoute->srcEndGroupId);

  ASSERT_EQ(2, LIST_LENGTH(pPhysicalMarkedInnerJoin->node.pChildren));
  const auto* pPhysicalMarkedInnerExchangeRoute =
      reinterpret_cast<const SExchangePhysiNode*>(nodesListGetNode(pPhysicalMarkedInnerJoin->node.pChildren, 0));
  const auto* pPhysicalMarkedInnerMergeRoute =
      reinterpret_cast<const SMergePhysiNode*>(nodesListGetNode(pPhysicalMarkedInnerJoin->node.pChildren, 1));
  ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_EXCHANGE, nodeType(pPhysicalMarkedInnerExchangeRoute));
  EXPECT_EQ(kMarkedInnerExchangeGroup, pPhysicalMarkedInnerExchangeRoute->srcStartGroupId);
  EXPECT_EQ(kMarkedInnerExchangeGroup, pPhysicalMarkedInnerExchangeRoute->srcEndGroupId);
  ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_MERGE, nodeType(pPhysicalMarkedInnerMergeRoute));
  EXPECT_EQ(kMarkedInnerMergeGroup, pPhysicalMarkedInnerMergeRoute->srcGroupId);
  EXPECT_EQ(kMarkedInnerMergeGroup, pPhysicalMarkedInnerMergeRoute->srcEndGroupId);

  const SSubplan* pPhysicalInnerMarkedOuterChild =
      getPhysicalChild(pPhysicalInnerMarkedRoot, 0, kInnerMarkedOuterExchangeGroup);
  const SSubplan* pPhysicalMarkedInnerExchangeChild =
      getPhysicalChild(pPhysicalInnerMarkedRoot, 1, kMarkedInnerExchangeGroup);
  const SSubplan* pPhysicalMarkedInnerMergeChild =
      getPhysicalChild(pPhysicalInnerMarkedRoot, 2, kMarkedInnerMergeGroup);
  const SSubplan* pPhysicalInnerMarkedSiblingChild =
      getPhysicalChild(pPhysicalInnerMarkedRoot, 3, kInnerMarkedSiblingGroup);
  ASSERT_NE(nullptr, pPhysicalInnerMarkedOuterChild);
  ASSERT_NE(nullptr, pPhysicalMarkedInnerExchangeChild);
  ASSERT_NE(nullptr, pPhysicalMarkedInnerMergeChild);
  ASSERT_NE(nullptr, pPhysicalInnerMarkedSiblingChild);
  EXPECT_FALSE(pPhysicalInnerMarkedOuterChild->inheritedMultiGroupJoin);
  EXPECT_TRUE(pPhysicalMarkedInnerExchangeChild->inheritedMultiGroupJoin);
  EXPECT_TRUE(pPhysicalMarkedInnerMergeChild->inheritedMultiGroupJoin);
  EXPECT_FALSE(pPhysicalInnerMarkedSiblingChild->inheritedMultiGroupJoin);

  const SSubplan* pPhysicalInnerMarkedOuterDescendant =
      getPhysicalChild(pPhysicalInnerMarkedOuterChild, 0, kInnerMarkedOuterDescendantGroup);
  const SSubplan* pPhysicalMarkedInnerExchangeDescendant =
      getPhysicalChild(pPhysicalMarkedInnerExchangeChild, 0, kMarkedInnerExchangeDescendantGroup);
  const SSubplan* pPhysicalMarkedInnerMergeDescendant =
      getPhysicalChild(pPhysicalMarkedInnerMergeChild, 0, kMarkedInnerMergeDescendantGroup);
  const SSubplan* pPhysicalInnerMarkedSiblingDescendant =
      getPhysicalChild(pPhysicalInnerMarkedSiblingChild, 0, kInnerMarkedSiblingDescendantGroup);
  ASSERT_NE(nullptr, pPhysicalInnerMarkedOuterDescendant);
  ASSERT_NE(nullptr, pPhysicalMarkedInnerExchangeDescendant);
  ASSERT_NE(nullptr, pPhysicalMarkedInnerMergeDescendant);
  ASSERT_NE(nullptr, pPhysicalInnerMarkedSiblingDescendant);
  EXPECT_FALSE(pPhysicalInnerMarkedOuterDescendant->inheritedMultiGroupJoin);
  EXPECT_TRUE(pPhysicalMarkedInnerExchangeDescendant->inheritedMultiGroupJoin);
  EXPECT_TRUE(pPhysicalMarkedInnerMergeDescendant->inheritedMultiGroupJoin);
  EXPECT_FALSE(pPhysicalInnerMarkedSiblingDescendant->inheritedMultiGroupJoin);
}

TEST_F(PlanBasicTest, selectClause) {
  useDb("root", "test");

  run("SELECT * FROM t1");

  run("SELECT MAX(c1) c2, c2 FROM t1");

  run("SELECT MAX(c1) c2, c2 FROM st1");
}

TEST_F(PlanBasicTest, paraControlHintCoordinator) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() { tsQueryParaAutoEnable = previous; }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;

  runFullQueryPlan("SELECT /*+ PARA_CONTROL(false, 1, table, range, false, none, single, false, \"\") */ * FROM t1");
  ASSERT_FALSE(planContains("\"ParaOrdinalAssigned\":true"));
  ASSERT_FALSE(planContains("\"ParaEnabled\":true"));
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, keep, concurrent, true, "
      "\"scan((1, 2), 2, table, range), scan(all, 3, table, range)\") */ * FROM st1");
  ASSERT_TRUE(planContains("\"ParaOrdinalAssigned\":true"));
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_TRUE(planContains("\"ParaInputType\":"));
  ASSERT_TRUE(planContains("\"ParaMaxCount\":"));
  ASSERT_TRUE(planContains("\"ParaOutputMode\":"));
  ASSERT_TRUE(planContains("\"ParaFetchMode\":"));
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, keep, concurrent, false, "
      "\"scan(0, 2, table, range), unknown(all, 2, table, range)\") */ * FROM st1");
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, true, keep, concurrent, false, "
      "\"aggregate(all, 2, table, range)\") */ c1, count(*) FROM st1 GROUP BY c1");
  ASSERT_TRUE(planContains("\"ParaOrdinalAssigned\":true"));
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
}

TEST_F(PlanBasicTest, paraControlStoresContractOnPhysicalSubplan) {
  useDb("root", "test");

  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, true, 4, table, range, false, keep, concurrent, true, "
      "\"scan(all, 4, table, range)\") */ c1 + 1 FROM st1");
  ASSERT_TRUE(planContains("\"ParaExecution\":{\"Enabled\":true"));
  ASSERT_TRUE(planContains("\"ForceDownstreamSameNode\":true"));
  ASSERT_TRUE(planContains("\"ParaInputType\":"));
}

TEST_F(PlanBasicTest, paraScanRuleShardsTheScanBelowAnAggregate) {
  useDb("root", "test");

  // The aggregate cannot be split by the scan rule, but it does not need to be: the scan becomes
  // the producer fragment and the aggregate consumes the merged shard stream as one single-mouth
  // stage. The aggregate itself stays serial (no partial aggregate per shard).
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, true, none, single, false, \"\") */ COUNT(*) FROM st1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  EXPECT_EQ(0, countPlanNodesContaining("Agg", "\"ParaEnabled\":true"));
  EXPECT_GE(countPlanNode("Exchange"), 1);
}

TEST_F(PlanBasicTest, paraGatesKeepSerialImplementationWhenParallelDisabled) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() { tsQueryParaAutoEnable = previous; }
  } guard{tsQueryParaAutoEnable};

  auto allSubplansKeepResultOrder = [](const SQueryPlan* plan, bool expected) {
    int32_t checked = 0;
    SNode*  level = nullptr;
    FOREACH(level, plan->pSubplans) {
      if (QUERY_NODE_NODE_LIST != nodeType(level)) {
        continue;
      }
      SNode* node = nullptr;
      FOREACH(node, ((const SNodeListNode*)level)->pNodeList) {
        if (QUERY_NODE_PHYSICAL_SUBPLAN != nodeType(node)) {
          continue;
        }
        EXPECT_EQ(expected, ((const SSubplan*)node)->keepResultOrder);
        ++checked;
      }
    }
    EXPECT_GT(checked, 0);
  };

  tsQueryParaAutoEnable = 0;

  // The plan flag drives both the scheduler pipeline and the client prefetch window: it must be
  // false whenever the statement did not run parallel analysis.
  runFullPlan("SELECT * FROM t1", [](const SQueryPlan* plan) { EXPECT_FALSE(plan->paraExecution); });

  // Serial super-table scan: keep the server-side exchange that merges the vgroup streams
  // instead of the client-side multi-root stream topology.
  runFullQueryPlan("SELECT * FROM st1");
  EXPECT_GE(countPlanNode("Exchange"), 1);

  // Serial aggregate split: keep the ordinary aggregate execution instead of the bounded,
  // batched partial mode, which belongs to parallel execution.
  runFullQueryPlan("SELECT COUNT(*) FROM st1 GROUP BY tag1");
  EXPECT_FALSE(planContains("\"PartialAgg\":true"));

  // Serial fetch keeps issue order: the scheduler must not switch to arrival-order delivery.
  runFullPlan("SELECT * FROM t1", [&](const SQueryPlan* plan) { allSubplansKeepResultOrder(plan, true); });

  // With parallel execution enabled the same statement keeps its parallel plan.
  tsQueryParaAutoEnable = 1;
  runFullPlan("SELECT * FROM t1", [](const SQueryPlan* plan) { EXPECT_TRUE(plan->paraExecution); });
  runFullQueryPlan("SELECT COUNT(*) FROM st1 GROUP BY tag1");
  EXPECT_TRUE(planContains("\"PartialAgg\":true"));
}

TEST_F(PlanBasicTest, paraScanRuleStillRunsATablePartitionedWindow) {
  useDb("root", "test");

  // Every window of a PARTITION BY TBNAME query belongs to exactly one table, hence to exactly one
  // para: concatenating the paras reproduces the serial result, so the contract is passed on.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, true, none, single, false, \"\") */ "
      "TBNAME, _WSTART, COUNT(*) FROM st1 PARTITION BY TBNAME INTERVAL(10s)");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
}

TEST_F(PlanBasicTest, topLevelSubplanDoesNotFanOutIntoOutputShards) {
  useDb("root", "test");

  // Nothing fetches output shard 1..N of a top-level subplan: its consumer is the client, which
  // reads one stream. Keeping the fan-out would answer the query with the first shard only.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 2, table, range, true, keep, single, false, \"\") */ * FROM t1");
  ASSERT_TRUE(planContains("\"ParaExecution\":{\"Enabled\":true"));
  ASSERT_EQ(0, countPlanNodesContaining("PhysiSharder", "\"OutputMode\""));
}

TEST_F(PlanBasicTest, parallelFragmentOwnershipIsMarkedForSplitSkip) {
  SLogicSubplan* pSubplan = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_LOGIC_SUBPLAN, (SNode**)&pSubplan));
  ASSERT_NE(nullptr, pSubplan);
  ASSERT_FALSE(splSubplanIsParaOwned(pSubplan));

  splMarkParaOwnedFragment(pSubplan, "unit test");

  EXPECT_TRUE(splSubplanIsParaOwned(pSubplan));
  nodesDestroyNode((SNode*)pSubplan);
}

TEST_F(PlanBasicTest, paraGlobalAggregateUsesPartialAndFinalStages) {
  useDb("root", "test");

  // A global aggregate has no group keys, so it cannot be answered by concatenating per-para
  // results. The mandatory cut rewrites it into a partial aggregate per input split and one final
  // aggregate, and the final stage keeps a single-mouth output.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
      "\"aggregate(all, 4, table, range)\") */ COUNT(*) FROM st1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  // Partial aggregate per owned producer fragment plus the single final aggregate.
  ASSERT_GE(countPlanNode("Agg"), 2);
  ASSERT_GE(countPlanNode("Sharder"), 1);
}

TEST_F(PlanBasicTest, paraGlobalDistinctAggregateUsesInnerGroupedStage) {
  useDb("root", "test");

  // A global DISTINCT aggregate over one argument is rewritten into a grouped inner aggregate
  // over that argument; the inner aggregate distributes over the producer shards and the outer
  // aggregate reads one row per distinct value.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
      "\"aggregate(all, 4, table, range)\") */ COUNT(DISTINCT c1) FROM st1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_GE(countPlanNode("Agg"), 2);
  ASSERT_GE(countPlanNode("Exchange"), 1);
}

TEST_F(PlanBasicTest, paraAggregateWithNoFunctionsKeepsStageSerial) {
  useDb("root", "test");

  // Group keys only is DISTINCT without an aggregate function: there is nothing to split into
  // partial and final stages, so the aggregate stage stays serial. The scan below it still
  // shards, and the pushed-down producer limit is dropped: the authoritative limit above the
  // exchange applies once, after the merge.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, keep, concurrent, false, "
      "\"aggregate(all, 4, table, range)\") */ c1 FROM st1 GROUP BY c1 LIMIT 3");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  EXPECT_EQ(0, countPlanNodesContaining("Agg", "\"ParaEnabled\":true"));
  EXPECT_GE(countPlanNode("Exchange"), 1);
}

TEST_F(PlanBasicTest, paraSortUsesShardedRanges) {
  useDb("root", "test");

  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
      "\"sort(all, 4, table, range)\") */ c1 FROM st1 ORDER BY c1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  // The range-sharded sort keeps one consumer sort: its shards cover disjoint key ranges and the
  // ordered sink serves them in shard order, so no local plus final merge sort is needed.
  ASSERT_EQ(1, countPlanNode("Sort"));
  ASSERT_GE(countPlanNode("Sharder"), 1);
  ASSERT_TRUE(planContains("\"ParaSelfOutputMode\":\"1\""));

  // A finite top-N limit is distributable: every producer sorts its shard with the adjusted
  // limit+offset bound and the final sort merges the per-shard top-N rows.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
      "\"sort(all, 4, table, range)\") */ c1 FROM st1 ORDER BY c1 LIMIT 3");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_GE(countPlanNode("Sort"), 2);
  ASSERT_GE(countPlanNode("Exchange"), 1);
}

TEST_F(PlanBasicTest, paraJoinParallelisesBothInputs) {
  useDb("root", "test");

  runFullQueryPlan(
      "SELECT /*+ HASH_JOIN() PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
      "\"join(all, 4, table, range)\") */ a.c1 FROM st1 a JOIN st2 b ON a.ts = b.ts");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_GE(countPlanNode("Exchange"), 2);
  ASSERT_GE(countPlanNode("HashJoin"), 1);
  // Both producers publish hash-group shards; the join consumers keep their input shard.
  ASSERT_GE(countPlanNodesContaining("Sharder", "\"OutputMode\":\"3\""), 2);
}

TEST_F(PlanBasicTest, paraFileSetDimensionUsesTimeRange) {
  useDb("root", "test");
  // daysPerFile is the database duration in minutes: 10d == 14400 minutes.
  setPlanDaysPerFile(10 * 24 * 60);

  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, time, range, false, keep, concurrent, false, "
      "\"scan(all, 4, file_set, range)\") */ c1 FROM t1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_TRUE(planContains("\"ParaInputType\":\"4\""));
  ASSERT_TRUE(planContains("\"ParaFileSetDimension\":true"));
  // FILE_SET splits at physical file ranges; it does not carry the duration window width.
  ASSERT_FALSE(planContains("\"ParaDurationDimension\""));
  ASSERT_FALSE(planContains("\"ParaFileDurationMs\""));
}

TEST_F(PlanBasicTest, paraDurationCarriesDbDurationInMilliseconds) {
  useDb("root", "test");
  // daysPerFile is the database duration in minutes: 10d == 14400 minutes.
  setPlanDaysPerFile(10 * 24 * 60);

  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, time, range, false, keep, concurrent, false, "
      "\"scan(all, 4, duration, range)\") */ c1 FROM t1");
  ASSERT_TRUE(planContains("\"ParaDurationDimension\":true"));
  ASSERT_TRUE(planContains("\"ParaFileDurationMs\":\"864000000\""));
  ASSERT_FALSE(planContains("\"ParaFileSetDimension\""));
}

TEST_F(PlanBasicTest, paraAutoScanPlansFromCoarseEstimate) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() {
      tsQueryParaAutoEnable = previous;
      qcostClearStats();
    }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;
  // No seeded vgroup stats: the client must still emit a parallel plan from the coarse
  // rows-per-table default; preprocess owns the real shard count.
  qcostClearStats();
  setPlanDaysPerFile(24 * 60);

  runFullQueryPlan("SELECT c1 FROM t1 WHERE ts >= '2020-01-01 00:00:00' AND ts < '2020-03-01 00:00:00'");
  ASSERT_TRUE(planContains("\"ParaDurationDimension\":true"));
  ASSERT_TRUE(planContains("\"ParaFileDurationMs\":\"86400000\""));

  // Unbounded single-table scans have no duration-window estimate; the capability is still known,
  // so the requested count is emitted and preprocess derives the windows from the vnode.
  runFullQueryPlan("SELECT c1 FROM t1");
  ASSERT_TRUE(planContains("\"ParaDurationDimension\":true"));
}

TEST_F(PlanBasicTest, paraAutoScanUsesDurationForSingleTable) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() {
      tsQueryParaAutoEnable = previous;
      qcostClearStats();
    }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;
  qcostClearStats();

  SQCostVgroupStats stats = {0};
  stats.numOfTables = 1;
  stats.numOfGroups = 1;
  stats.numOfRows = 1000000;
  stats.numOfBlocks = 1000;
  stats.rowsAccuracy = QCOST_META_ESTIMATE;
  stats.vgId = 1;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutVgroupStats("test", &stats));

  setPlanDaysPerFile(24 * 60);
  runFullQueryPlan("SELECT c1 FROM t1 WHERE ts >= '2020-01-01 00:00:00' AND ts < '2020-03-01 00:00:00'");
  ASSERT_TRUE(planContains("\"ParaDurationDimension\":true"));
  ASSERT_TRUE(planContains("\"ParaFileDurationMs\":\"86400000\""));
}

TEST_F(PlanBasicTest, paraAutoAggregateUsesDurationForSingleTableScan) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() {
      tsQueryParaAutoEnable = previous;
      qcostClearStats();
    }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;
  qcostClearStats();

  SQCostVgroupStats stats = {0};
  stats.numOfTables = 1;
  stats.numOfGroups = 1;
  stats.numOfRows = 1000000;
  stats.numOfBlocks = 1000;
  stats.rowsAccuracy = QCOST_META_ESTIMATE;
  stats.vgId = 1;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutVgroupStats("test", &stats));

  // One day per duration window and a 60-day predicate: the table axis has a single table, so
  // the stage selector must pick DURATION to get more than one shard.
  setPlanDaysPerFile(24 * 60);
  runFullQueryPlan(
      "SELECT COUNT(*) FROM t1 WHERE ts >= '2020-01-01 00:00:00' AND ts < '2020-03-01 00:00:00'");
  ASSERT_TRUE(planContains("\"ParaDurationDimension\":true"));
  ASSERT_TRUE(planContains("\"ParaFileDurationMs\":\"86400000\""));
  ASSERT_TRUE(planContains("\"ParaInputType\":\"4\""));
}

TEST_F(PlanBasicTest, paraPartitionOutputDimensionUsesGroupSlices) {
  useDb("root", "test");

  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, group, hash, false, keep, concurrent, false, "
      "\"scan(all, 4, partition_output, hash)\") */ tag1 FROM st1 PARTITION BY tag1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_TRUE(planContains("\"ParaInputType\":\"3\""));
}

TEST_F(PlanBasicTest, paraTagDimensionsUseGroupSlices) {
  useDb("root", "test");

  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, group, hash, false, keep, concurrent, false, "
      "\"scan(all, 4, tag_value, hash)\") */ tag1 FROM st1 PARTITION BY tag1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_TRUE(planContains("\"ParaInputType\":\"3\""));

  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, group, range, false, keep, concurrent, false, "
      "\"scan(all, 4, tag_index, range)\") */ tag1 FROM st1 PARTITION BY tag1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_TRUE(planContains("\"ParaInputType\":\"3\""));

  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, group, range, false, keep, concurrent, false, "
      "\"scan(all, 4, key_range, range)\") */ tag1 FROM st1 PARTITION BY tag1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_TRUE(planContains("\"ParaInputType\":\"3\""));
}

TEST_F(PlanBasicTest, paraKeyHashDimensionRoutesGroupKeys) {
  useDb("root", "test");

  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, keep, concurrent, false, "
      "\"aggregate(all, 4, key_hash, range)\") */ c1, COUNT(*) FROM st1 GROUP BY c1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  // KEY_HASH is the existing hash-group output: the producer publishes slots and the final
  // aggregate consumes every published shard.
  ASSERT_TRUE(planContains("\"ParaOutputMode\":\"3\""));
  ASSERT_GE(countPlanNode("Sharder"), 1);
}

TEST_F(PlanBasicTest, queryParaAutoEnableCutsLargeAggregate) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() {
      tsQueryParaAutoEnable = previous;
      qcostClearStats();
    }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;
  qcostClearStats();

  // t1 lives in vgId 2 in the mock catalog. Seeding a large vgroup cardinality above
  // targetRowsPerPara * cutMargin makes the automatic cut choose the two-phase aggregate without
  // any PARA_CONTROL hint.
  SQCostVgroupStats stats = {0};
  stats.numOfTables = 1;
  stats.numOfGroups = 1;
  stats.numOfRows = 1000000;
  stats.numOfBlocks = 1000;
  stats.rowsAccuracy = QCOST_META_ESTIMATE;
  stats.vgId = 1;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutVgroupStats("test", &stats));

  runFullQueryPlan("SELECT c1, COUNT(*) FROM t1 GROUP BY c1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  /* A plain-column grouping shuffles the raw rows, so the consumer aggregate
   * is the only aggregate node and the sharder carries the group-key slots. */
  ASSERT_GE(countPlanNode("Agg"), 1);
  ASSERT_GE(countPlanNode("Sharder"), 1);
  ASSERT_TRUE(planContains("\"ParaOutputMode\":\"3\""));
}

TEST_F(PlanBasicTest, paraAutoPlanDoesNotNeedCostCache) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() {
      tsQueryParaAutoEnable = previous;
      qcostClearStats();
    }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;
  qcostClearStats();

  // With no cached vgroup statistics at all, the client must still emit the structurally legal
  // two-phase aggregate. The server chooses dimension/output mode/N from its own metadata.
  runFullQueryPlan("SELECT c1, COUNT(*) FROM t1 GROUP BY c1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_TRUE(planContains("\"ParaMaxCount\":\"64\""));
  ASSERT_GE(countPlanNode("Sharder"), 1);
  ASSERT_TRUE(planContains("\"ParaOutputMode\":\"3\""));
}

TEST_F(PlanBasicTest, paraHintValueIsNotCappedByClientConfig) {
  useDb("root", "test");

  struct STaskCountGuard {
    int32_t previous;
    ~STaskCountGuard() { tsQueryParaMaxTaskCount = previous; }
  } guard{tsQueryParaMaxTaskCount};
  tsQueryParaMaxTaskCount = 4;

  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 64, table, range, false, keep, concurrent, true, "
      "\"aggregate(all, 64, table, range)\") */ COUNT(*) FROM t1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  // The hint is carried verbatim; qworker decides whether it exceeds the node limit.
  ASSERT_TRUE(planContains("\"ParaMaxCount\":\"64\""));
}

TEST_F(PlanBasicTest, paraAutoCarriesServerDimensionSelection) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() {
      tsQueryParaAutoEnable = previous;
      qcostClearStats();
    }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;
  qcostClearStats();

  runFullQueryPlan("SELECT c1, COUNT(*) FROM t1 GROUP BY c1");
  EXPECT_TRUE(planContains("\"ParaServerSelectDimension\":true"));

  // A hint keeps its dimension authoritative; the server must not replace it.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, keep, concurrent, false, "
      "\"aggregate(all, 4, table, range)\") */ c1, COUNT(*) FROM t1 GROUP BY c1");
  EXPECT_FALSE(planContains("\"ParaServerSelectDimension\":true"));
}

TEST_F(PlanBasicTest, paraAutoCarriesServerOutputModeSelection) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() {
      tsQueryParaAutoEnable = previous;
      qcostClearStats();
    }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;
  qcostClearStats();

  runFullQueryPlan("SELECT COUNT(*) FROM t1");
  EXPECT_TRUE(planContains("\"ParaServerSelectOutputMode\":true"));

  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, none, single, false, \"\") */ COUNT(*) FROM t1");
  EXPECT_FALSE(planContains("\"ParaServerSelectOutputMode\":true"));
}

TEST_F(PlanBasicTest, paraSinkCanBeRebuiltForServerOutputMode) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() { tsQueryParaAutoEnable = previous; }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;

  bool rebuilt = false;
  runFullPlan("SELECT COUNT(*) FROM t1", [&](const SQueryPlan* pPlan) {
    SNode* pLevelNode = nullptr;
    FOREACH(pLevelNode, pPlan->pSubplans) {
      SNode* pSubplanNode = nullptr;
      FOREACH(pSubplanNode, reinterpret_cast<SNodeListNode*>(pLevelNode)->pNodeList) {
        SSubplan* pSubplan = reinterpret_cast<SSubplan*>(pSubplanNode);
        if (pSubplan->para.enabled && pSubplan->pDataSink != nullptr &&
            QUERY_NODE_PHYSICAL_PLAN_SHARDER == nodeType((SNode*)pSubplan->pDataSink)) {
          ASSERT_EQ(TSDB_CODE_SUCCESS, planRebuildParaSink(pSubplan, OUTPUT_SHARD_NONE));
          EXPECT_EQ(QUERY_NODE_PHYSICAL_PLAN_DISPATCH, nodeType((SNode*)pSubplan->pDataSink));
          EXPECT_EQ(OUTPUT_SHARD_NONE, pSubplan->para.outputMode);
          ASSERT_EQ(TSDB_CODE_SUCCESS, planRebuildParaSink(pSubplan, OUTPUT_SHARD_KEEP_INPUT));
          EXPECT_EQ(QUERY_NODE_PHYSICAL_PLAN_SHARDER, nodeType((SNode*)pSubplan->pDataSink));
          EXPECT_EQ(OUTPUT_SHARD_KEEP_INPUT, pSubplan->para.outputMode);
          rebuilt = true;
          return;
        }
      }
    }
  });
  EXPECT_TRUE(rebuilt);
}

TEST_F(PlanBasicTest, paraGroupedAggregateUnderSortPublishesShards) {
  useDb("root", "test");

  struct QCostGuard {
    ~QCostGuard() { qcostClearStats(); }
  } guard;
  qcostClearStats();

  // A plain-column grouping shuffles the raw rows and every consumer aggregate owns a disjoint
  // group set. The chained outer sort splits into a parallel partial sort and a final sort, and
  // the inner aggregate is driven in round-robin mode below that sort.
  int32_t consumers = 0;
  int32_t shardedMouths = 0;
  int32_t sortParallel = 0;
  runFullPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, keep, concurrent, true, "
      "\"aggregate(all, 4, table, range)\") */ c1, COUNT(*) FROM t1 GROUP BY c1 ORDER BY 2",
      [&](const SQueryPlan* pPlan) {
        std::function<void(const SPhysiNode*)> walk = [&](const SPhysiNode* pNode) {
          if (nullptr == pNode) {
            return;
          }
          if (pNode->paraPlan.para.enabled && QUERY_NODE_PHYSICAL_PLAN_HASH_AGG == nodeType((const SNode*)pNode) &&
              PARA_EXEC_EXCHANGE == pNode->paraPlan.para.inputType) {
            ++consumers;
            if (OUTPUT_SHARD_HASH_GROUP == pNode->paraPlan.para.outputMode) {
              ++shardedMouths;
            }
          }
          if (QUERY_NODE_PHYSICAL_PLAN_SORT == nodeType((const SNode*)pNode) && pNode->paraPlan.para.enabled) {
            ++sortParallel;
          }
          SNode* pChild = nullptr;
          FOREACH(pChild, pNode->pChildren) { walk((const SPhysiNode*)pChild); }
        };
        SNode* pLevelNode = nullptr;
        FOREACH(pLevelNode, pPlan->pSubplans) {
          SNode* pSubplanNode = nullptr;
          FOREACH(pSubplanNode, reinterpret_cast<SNodeListNode*>(pLevelNode)->pNodeList) {
            walk(reinterpret_cast<const SSubplan*>(pSubplanNode)->pNode);
          }
        }
      });
  EXPECT_TRUE(planContains("\"ParaEnabled\":true"));
  EXPECT_EQ(1, consumers);
  EXPECT_EQ(0, shardedMouths);
  // The outer sort is chained as a parallel partial sort plus a final sort.
  EXPECT_EQ(2, sortParallel);
  ASSERT_GE(countPlanNode("Agg"), 1);
  ASSERT_GE(countPlanNode("Sharder"), 1);
}

TEST_F(PlanBasicTest, paraJoinOutputDimensionMatchesCoPartitionMode) {
  useDb("root", "test");

  int32_t joinConsumers = 0;
  int32_t joinDimColumns = 0;
  runFullPlan(
      "SELECT /*+ HASH_JOIN() PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
      "\"join(all, 4, table, range)\") */ a.c1 FROM st1 a JOIN st2 b ON a.ts = b.ts",
      [&](const SQueryPlan* pPlan) {
        std::function<void(const SPhysiNode*)> walk = [&](const SPhysiNode* pNode) {
          if (nullptr == pNode) {
            return;
          }
          if (pNode->paraPlan.para.enabled && QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN == nodeType((const SNode*)pNode) &&
              PARA_EXEC_EXCHANGE == pNode->paraPlan.para.inputType) {
            ++joinConsumers;
            if (OUTPUT_SHARD_KEEP_INPUT == pNode->paraPlan.para.outputMode &&
                pNode->paraPlan.para.outputDimValid &&
                OUTPUT_DIM_COLUMN == pNode->paraPlan.para.outputDim.type) {
              ++joinDimColumns;
            }
          }
          SNode* pChild = nullptr;
          FOREACH(pChild, pNode->pChildren) { walk((const SPhysiNode*)pChild); }
        };
        SNode* pLevelNode = nullptr;
        FOREACH(pLevelNode, pPlan->pSubplans) {
          SNode* pSubplanNode = nullptr;
          FOREACH(pSubplanNode, reinterpret_cast<SNodeListNode*>(pLevelNode)->pNodeList) {
            walk(reinterpret_cast<const SSubplan*>(pSubplanNode)->pNode);
          }
        }
      });
  EXPECT_EQ(1, joinConsumers);
  EXPECT_EQ(1, joinDimColumns);
}

TEST_F(PlanBasicTest, paraAutoSetsStaySerialOverSetOperations) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() {
      tsQueryParaAutoEnable = previous;
      qcostClearStats();
    }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;
  qcostClearStats();

  // UNION ALL is a multi-child projection that the generic split turns into an exchange. The
  // parallel stage generates its producer fragment whole and the split skips it, so a cut whose
  // producer would contain the union can never be completed. The planner must keep those cuts
  // serial instead of emitting a fragment with an unsplit set operation.
  runFullQueryPlan("SELECT COUNT(*) FROM (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1)");
  ASSERT_FALSE(planContains("\"ParaEnabled\":true"));
  ASSERT_EQ(1, countPlanNode("Agg"));
  ASSERT_GE(countPlanNode("Exchange"), 1);

  runFullQueryPlan("SELECT c1 FROM (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1) ORDER BY c1");
  ASSERT_FALSE(planContains("\"ParaEnabled\":true"));

  runFullQueryPlan("SELECT c1, COUNT(*) FROM (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1) GROUP BY c1");
  ASSERT_FALSE(planContains("\"ParaEnabled\":true"));

  // A set operation below a join input is just as unsplittable inside the producer.
  runFullQueryPlan(
      "SELECT COUNT(*) FROM (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1) a JOIN t1 b ON a.c1 = b.c1");
  ASSERT_FALSE(planContains("\"ParaEnabled\":true"));
}

TEST_F(PlanBasicTest, paraPartitionOperatorStageConsumesExchange) {
  useDb("root", "test");

  struct QCostGuard {
    ~QCostGuard() { qcostClearStats(); }
  } guard;
  qcostClearStats();

  // A partition operator republishes whole groups; the stage puts an exchange in front of it so
  // each consumer clone partitions its own input shard and the sink routes blocks by group id.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
      "\"partition(all, 4, table, range)\") */ * FROM (SELECT ts, c1, tag1 FROM st1) PARTITION BY tag1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_GE(countPlanNode("Partition"), 1);
  EXPECT_TRUE(planNodeAppearsAbove("Partition", "Exchange"));
}

TEST_F(PlanBasicTest, paraTagGroupedProducerUsesGroupRange) {
  useDb("root", "test");

  struct QCostGuard {
    ~QCostGuard() { qcostClearStats(); }
  } guard;
  qcostClearStats();

  // tag_value/tag_index/key_range/partition_output all resolve to group-range shards: the stage
  // makes the scan group-ordered and preprocess slices its immutable tag groups.
  const char *dims[] = {"tag_value", "tag_index", "key_range", "partition_output"};
  for (size_t i = 0; i < sizeof(dims) / sizeof(dims[0]); ++i) {
    std::string sql = std::string(
                          "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
                          "\"aggregate(all, 4, ") +
                      dims[i] + ", range)\") */ tag1, COUNT(*) FROM st1 GROUP BY tag1";
    runFullQueryPlan(sql.c_str());
    ASSERT_TRUE(planContains("\"ParaEnabled\":true")) << dims[i];
    ASSERT_TRUE(planContains("\"ParaInputType\":\"3\"")) << dims[i];
  }

  // Without tag groups the scan cannot serve group offsets, so the cut falls back to tables.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
      "\"aggregate(all, 4, tag_value, range)\") */ COUNT(*) FROM t1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_TRUE(planContains("\"ParaInputType\":\"2\""));
  ASSERT_FALSE(planContains("\"ParaInputType\":\"3\""));
}

TEST_F(PlanBasicTest, paraIntervalWindowBuildsTwoPhaseTopology) {
  useDb("root", "test");

  struct QCostGuard {
    ~QCostGuard() { qcostClearStats(); }
  } guard;
  qcostClearStats();

  // The producer runs hash interval windows over its own input shard; the consumer keeps the
  // original window node as a single-mouth merge-aligned interval fed by a sort of every
  // published partial row.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
      "\"interval(all, 4, table, range)\") */ _wstart, COUNT(*) FROM st1 INTERVAL(1d)");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_GE(countPlanNode("HashInterval"), 1);
  ASSERT_GE(countPlanNode("MergeAlignedInterval"), 1);
  ASSERT_GE(countPlanNode("Sort"), 1);
  ASSERT_GE(countPlanNode("Exchange"), 1);
  ASSERT_TRUE(planContains("\"ParaOutputMode\":\"0\""));
}

TEST_F(PlanBasicTest, paraIntervalHashMetadataAliasRange) {
  useDb("root", "test");

  struct QCostGuard {
    ~QCostGuard() { qcostClearStats(); }
  } guard;
  qcostClearStats();

  for (const char* method : {"hash", "metadata"}) {
    SCOPED_TRACE(method);
    std::string sql = std::string(
                          "SELECT /*+ PARA_CONTROL(true, 4, time, ") + method +
                      ", false, none, concurrent, false, "
                      "\"interval(all, 4, time, " + method + ")\") */ _wstart, COUNT(*) "
                      "FROM st1 INTERVAL(1d)";
    runFullQueryPlan(sql.c_str());
    ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
    ASSERT_GE(countPlanNode("HashInterval"), 1);
    ASSERT_GE(countPlanNode("MergeAlignedInterval"), 1);
    ASSERT_GE(countPlanNode("Sort"), 1);
    ASSERT_GE(countPlanNode("Exchange"), 1);
  }
}

TEST_F(PlanBasicTest, paraSessionWindowShardsItsInputScan) {
  useDb("root", "test");

  struct QCostGuard {
    ~QCostGuard() { qcostClearStats(); }
  } guard;
  qcostClearStats();

  // COUNT/SESSION/STATE/EVENT windows are deferred: their boundary stitching is not a
  // row-additive two-phase rewrite, so the window stage stays single-mouth. Its input scan is
  // still sharded locally: the inserted Sort restores the global order the window needs.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
      "\"window(all, 4, table, range)\") */ _wstart, COUNT(*) FROM st1 SESSION(ts, 1s)");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  EXPECT_EQ(0, countPlanNodesContaining("SessionWindow", "\"ParaEnabled\":true"));
  EXPECT_GE(countPlanNode("SessionWindow"), 1);
  EXPECT_GE(countPlanNode("Sort"), 1);

  // The partitioned form behaves the same: the tag/group split does not make the window stage
  // parallel, but the scan cut stays.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
      "\"window(all, 4, table, range)\") */ _wstart, COUNT(*) FROM st1 PARTITION BY tag1 "
      "SESSION(ts, 1s)");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  EXPECT_EQ(0, countPlanNodesContaining("SessionWindow", "\"ParaEnabled\":true"));
  EXPECT_GE(countPlanNode("SessionWindow"), 1);
}

TEST_F(PlanBasicTest, paraDeferredWindowTypesKeepTheStageSerial) {
  useDb("root", "test");

  const char* sqls[] = {
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
      "\"window(all, 4, table, range)\") */ _wstart, COUNT(*) FROM st1 EVENT_WINDOW "
      "START WITH c1 > 10 END WITH c2 = 'abc'",
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
      "\"window(all, 4, table, range)\") */ _wstart, COUNT(*) FROM st1 COUNT_WINDOW(4, 2)",
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
      "\"window(all, 4, table, range)\") */ _wstart, COUNT(*) FROM st1 STATE_WINDOW(c1)"};

  // The deferred window types never become a parallel stage; their input scan still shards and
  // the Sort under the window restores the order the stage reads.
  for (const char* sql : sqls) {
    runFullQueryPlan(sql);
    ASSERT_TRUE(planContains("\"ParaEnabled\":true")) << sql;
    EXPECT_EQ(0, countPlanNodesContaining("Event", "\"ParaEnabled\":true")) << sql;
    EXPECT_EQ(0, countPlanNodesContaining("Count", "\"ParaEnabled\":true")) << sql;
    EXPECT_EQ(0, countPlanNodesContaining("State", "\"ParaEnabled\":true")) << sql;
  }
}

TEST_F(PlanBasicTest, paraBlockRangeDimensionShardsBlocks) {
  useDb("root", "test");

  struct QCostGuard {
    ~QCostGuard() { qcostClearStats(); }
  } guard;
  qcostClearStats();

  // BLOCK_RANGE is parsed and mapped to the block-hash execution path.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 8, block_range, range, false, none, concurrent, false, "
      "\"aggregate(all, 8, block_range, range)\") */ c1, COUNT(*) FROM t1 GROUP BY c1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_TRUE(planContains("\"ParaInputType\":\"6\""));
}

TEST_F(PlanBasicTest, paraAutoCutsStaySerialWhenProducerNeedsSplit) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() {
      tsQueryParaAutoEnable = previous;
      qcostClearStats();
    }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;
  qcostClearStats();

  // A node that needs the generic split must not be hidden inside another cut's producer: each
  // producer shard would run it on its own slice. The aggregate above a window therefore stays
  // serial while the window itself is cut into its own two-phase topology (partial producers plus
  // one merge-aligned consumer).
  runFullQueryPlan("SELECT COUNT(*), SUM(c) FROM (SELECT _wstart, COUNT(*) c FROM st1 INTERVAL(1d))");
  EXPECT_EQ(0, countPlanNodesContaining("Agg", "\"ParaEnabled\":true"));
  EXPECT_GE(countPlanNode("HashInterval"), 1);
  EXPECT_GE(countPlanNode("MergeAlignedInterval"), 1);

  // Same rule for a join whose input would otherwise be hidden: the join stays serial, and the
  // window inside its input is the parallel stage instead.
  runFullQueryPlan("SELECT COUNT(*) FROM (SELECT a.c1 FROM st1 a JOIN t1 b ON a.c1 = b.c1) x");
  EXPECT_EQ(0, countPlanNodesContaining("Join", "\"ParaEnabled\":true"));
}

TEST_F(PlanBasicTest, queryParaAutoEnableCutsLargeSort) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() {
      tsQueryParaAutoEnable = previous;
      qcostClearStats();
    }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;
  qcostClearStats();

  SQCostVgroupStats stats = {0};
  stats.numOfTables = 1;
  stats.numOfGroups = 1;
  stats.numOfRows = 1000000;
  stats.numOfBlocks = 1000;
  stats.rowsAccuracy = QCOST_META_ESTIMATE;
  stats.vgId = 1;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutVgroupStats("test", &stats));

  runFullQueryPlan("SELECT c1 FROM t1 ORDER BY c1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  // The automatic cut builds the same range-sharded sort as the manual hint: one consumer sort
  // over disjoint key ranges, served in shard order by the ordered sink.
  ASSERT_EQ(1, countPlanNode("Sort"));
  ASSERT_GE(countPlanNode("Sharder"), 1);
  ASSERT_TRUE(planContains("\"ParaSelfOutputMode\":\"1\""));
}

TEST_F(PlanBasicTest, paraJoinUsesFileSetForSingleTableInputs) {
  useDb("root", "test");
  setPlanDaysPerFile(24 * 60);

  runFullQueryPlan(
      "SELECT /*+ HASH_JOIN() PARA_CONTROL(true, 4, file_set, range, false, none, concurrent, false, "
      "\"join(all, 4, file_set, range)\") */ a.c1 FROM st1 a JOIN st2 b ON a.ts = b.ts");
  ASSERT_TRUE(planContains("\"ParaFileSetDimension\":true"));
  ASSERT_FALSE(planContains("\"ParaDurationDimension\""));

  runFullQueryPlan(
      "SELECT /*+ HASH_JOIN() PARA_CONTROL(true, 4, duration, range, false, none, concurrent, false, "
      "\"join(all, 4, duration, range)\") */ a.c1 FROM st1 a JOIN st2 b ON a.ts = b.ts");
  ASSERT_TRUE(planContains("\"ParaDurationDimension\":true"));
  ASSERT_TRUE(planContains("\"ParaFileDurationMs\":\"86400000\""));
}

TEST_F(PlanBasicTest, paraTagAndTableIdentifierDimensions) {
  useDb("root", "test");

  // TAG is the tag-space slice, shared with tag_value/tag_index.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, tag, range, false, keep, concurrent, false, "
      "\"scan(all, 4, tag, range)\") */ tag1 FROM st1 PARTITION BY tag1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_TRUE(planContains("\"ParaInputType\":\"3\""));

  // UID and TBNAME are table-object dimensions; both use the existing table-list range.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, uid, range, false, keep, concurrent, false, "
      "\"scan(all, 4, uid, range)\") */ c1 FROM st1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_TRUE(planContains("\"ParaInputType\":\"2\""));

  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, tbname, range, false, keep, concurrent, false, "
      "\"scan(all, 4, tbname, range)\") */ c1 FROM st1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_TRUE(planContains("\"ParaInputType\":\"2\""));
}

TEST_F(PlanBasicTest, paraDataSourceDimensionShardsBlocks) {
  useDb("root", "test");

  // STORAGE/DATA_SOURCE share the block-hash execution path with BLOCK_RANGE.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, data_source, range, false, keep, concurrent, false, "
      "\"scan(all, 4, data_source, range)\") */ c1 FROM t1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_TRUE(planContains("\"ParaInputType\":\"6\""));
}

TEST_F(PlanBasicTest, paraColumnUsesGroupHashFallback) {
  useDb("root", "test");

  // A scan-time column slice is not implemented; COLUMN keeps the table-fed group-key hash path
  // for grouped aggregates, which preserves the result and still exercises the hash sharder.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, column, range, false, keep, concurrent, false, "
      "\"aggregate(all, 4, column, range)\") */ c1, COUNT(*) FROM st1 GROUP BY c1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_TRUE(planContains("\"ParaOutputMode\":\"3\""));
  ASSERT_GE(countPlanNode("Sharder"), 1);
}

TEST_F(PlanBasicTest, paraDurationHintUsesDuration) {
  useDb("root", "test");
  setPlanDaysPerFile(24 * 60);

  // DURATION slices at database duration windows. The execution slice is still TIME_RANGE, but
  // the descriptor must retain durationDimension so qworker aligns the ranges to duration windows
  // instead of making arbitrary time cuts.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, duration, range, false, keep, concurrent, false, "
      "\"scan(all, 4, duration, range)\") */ c1 FROM t1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_TRUE(planContains("\"ParaDurationDimension\":true"));
  ASSERT_TRUE(planContains("\"ParaFileDurationMs\":\"86400000\""));
  ASSERT_FALSE(planContains("\"ParaFileSetDimension\""));

  // Top-level duration also has to set the flag; operator rules used to be the only path that did.
  runFullQueryPlan(
      "SELECT /*+ PARA_CONTROL(true, 4, duration, range, false, none, concurrent, false, \"\") */ c1 FROM t1");
  ASSERT_TRUE(planContains("\"ParaDurationDimension\":true"));
}

TEST_F(PlanBasicTest, paraAutoSortUsesDurationForSingleTableScan) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() {
      tsQueryParaAutoEnable = previous;
      qcostClearStats();
    }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;
  qcostClearStats();

  SQCostVgroupStats stats = {0};
  stats.numOfTables = 1;
  stats.numOfGroups = 1;
  stats.numOfRows = 1000000;
  stats.numOfBlocks = 1000;
  stats.rowsAccuracy = QCOST_META_ESTIMATE;
  stats.vgId = 1;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutVgroupStats("test", &stats));

  setPlanDaysPerFile(24 * 60);
  runFullQueryPlan(
      "SELECT c1 FROM t1 WHERE ts >= '2020-01-01 00:00:00' AND ts < '2020-03-01 00:00:00' ORDER BY c1");
  ASSERT_TRUE(planContains("\"ParaDurationDimension\":true"));
  ASSERT_TRUE(planContains("\"ParaFileDurationMs\":\"86400000\""));
}

TEST_F(PlanBasicTest, queryParaAutoEnableCutsLargeHashJoin) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() {
      tsQueryParaAutoEnable = previous;
      qcostClearStats();
    }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;
  qcostClearStats();

  SQCostVgroupStats stats = {0};
  stats.numOfTables = 1;
  stats.numOfGroups = 1;
  stats.numOfRows = 1000000;
  stats.numOfBlocks = 1000;
  stats.rowsAccuracy = QCOST_META_ESTIMATE;
  stats.vgId = 1;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutVgroupStats("test", &stats));

  runFullQueryPlan(
      "SELECT /*+ HASH_JOIN() */ a.c1 FROM st1 a JOIN st2 b ON a.ts = b.ts");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_GE(countPlanNode("HashJoin"), 1);
  ASSERT_GE(countPlanNode("Exchange"), 2);
  ASSERT_GE(countPlanNodesContaining("Sharder", "\"OutputMode\":\"3\""), 2);
}

TEST_F(PlanBasicTest, paraJoinComposesWithPartialAggregate) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() {
      tsQueryParaAutoEnable = previous;
      qcostClearStats();
    }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;
  qcostClearStats();

  SQCostVgroupStats stats = {0};
  stats.numOfTables = 1;
  stats.numOfGroups = 1;
  stats.numOfRows = 1000000;
  stats.numOfBlocks = 1000;
  stats.rowsAccuracy = QCOST_META_ESTIMATE;
  stats.vgId = 1;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutVgroupStats("test", &stats));

  runFullQueryPlan("SELECT /*+ HASH_JOIN() PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, \"aggregate(all, 4, table, range), join(all, 4, table, range)\") */ count(*) FROM st1 a JOIN st2 b ON a.ts = b.ts");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_GE(countPlanNode("HashJoin"), 1);
  // The partial aggregate above the join is the parallel stage: it keeps the shard set of its
  // table-sliced input and the final aggregate consumes it through the exchange.
  ASSERT_TRUE(planContains("\"ParaOutputMode\":\"1\""));
  ASSERT_TRUE(planContains("\"ParaInputType\":\"5\""));
  ASSERT_GE(countPlanNode("Exchange"), 1);
  ASSERT_GE(countPlanNode("Sharder"), 1);

  /*
   * The same composition on a self-join of one stable: the global partial aggregate keeps its
   * KEEP shards, so both join inputs must still be co-partitioned. Leaving the join serial in the
   * aggregate fragment would run the whole join on one vnode and miss every other vgroup's tables.
   */
  runFullQueryPlan(
      "SELECT /*+ HASH_JOIN() PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
      "\"aggregate(all, 4, table, range), join(all, 4, table, range)\") */ count(*) "
      "FROM st1 a JOIN st1 b ON a.ts = b.ts AND a.c1 = b.c1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_GE(countPlanNode("HashJoin"), 1);
  ASSERT_GE(countPlanNode("Exchange"), 2);
  ASSERT_GE(countPlanNodesContaining("Sharder", "\"OutputMode\":\"3\""), 2);
}

TEST_F(PlanBasicTest, paraJoinComposesWithGroupedAggregate) {
  useDb("root", "test");

  runFullQueryPlan(
      "SELECT /*+ HASH_JOIN() PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, "
      "\"aggregate(all, 4, table, range), join(all, 4, table, range)\") */ a.c1, count(*) "
      "FROM st1 a JOIN st2 b ON a.ts = b.ts GROUP BY a.c1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_GE(countPlanNode("HashJoin"), 1);
  // The grouped aggregate may shuffle the join output by its group keys (HASH_GROUP output),
  // or a sharding join stage may republish its own shards; both compose the two stages.
  ASSERT_TRUE(planContains("\"ParaSelfOutputMode\":\"3\"") || planContains("\"ParaOutputMode\":\"3\""));
  ASSERT_GE(countPlanNode("Sharder"), 1);
}

TEST_F(PlanBasicTest, paraJoinParallelisesEveryHashJoinType) {
  useDb("root", "test");

  const char *joins[] = {
      "INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "LEFT SEMI JOIN", "LEFT ANTI JOIN",
  };
  for (size_t i = 0; i < sizeof(joins) / sizeof(joins[0]); ++i) {
    std::string sql = std::string("SELECT /*+ HASH_JOIN() PARA_CONTROL(true, 4, table, range, false, none, "
                                  "concurrent, false, \"join(all, 4, table, range)\") */ a.c1 FROM st1 a ") +
                      joins[i] + " st2 b ON a.ts = b.ts";
    runFullQueryPlan(sql.c_str());
    ASSERT_TRUE(planContains("\"ParaEnabled\":true")) << joins[i];
    ASSERT_GE(countPlanNode("Exchange"), 2) << joins[i];
  }
}

TEST_F(PlanBasicTest, queryParaAutoEnableCutsSortWithLimit) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() {
      tsQueryParaAutoEnable = previous;
      qcostClearStats();
    }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;
  qcostClearStats();

  SQCostVgroupStats stats = {0};
  stats.numOfTables = 1;
  stats.numOfGroups = 1;
  stats.numOfRows = 1000000;
  stats.numOfBlocks = 1000;
  stats.rowsAccuracy = QCOST_META_ESTIMATE;
  stats.vgId = 1;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qcostPutVgroupStats("test", &stats));

  runFullQueryPlan("SELECT c1 FROM t1 ORDER BY c1 LIMIT 3");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_GE(countPlanNode("Sort"), 2);
  ASSERT_GE(countPlanNode("Exchange"), 1);
}

TEST_F(PlanBasicTest, queryParaAutoEnableEnablesTableScan) {
  useDb("root", "test");

  ASSERT_EQ(0, tsQueryParaAutoEnable);

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() { tsQueryParaAutoEnable = previous; }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;

  // A row-wise consumer (a top-level projection) lets the scan itself be the
  // automatic cut: the supertable's table list is split and the per-table slice
  // results concatenate in order.
  runFullQueryPlan("SELECT * FROM st1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_GE(countPlanNodesContaining("TableScan", "\"ParaEnabled\":true"), 1);
}

TEST_F(PlanBasicTest, queryParaAutoEnableEnablesGroupAggregate) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() {
      tsQueryParaAutoEnable = previous;
      qcostClearStats();
    }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;
  qcostClearStats();

  // Auto mode cuts a plain-column group aggregate: the consumer aggregate owns
  // the shuffle shards and the producer scan feeds the sharder.
  runFullQueryPlan("SELECT c1, count(*) FROM t1 GROUP BY c1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  ASSERT_GE(countPlanNode("Agg"), 1);
  ASSERT_GE(countPlanNode("Sharder"), 1);
  ASSERT_TRUE(planContains("\"ParaOutputMode\":\"3\""));
}

TEST_F(PlanBasicTest, queryParaAutoEnableKeepsGroupStagesSerial) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() { tsQueryParaAutoEnable = previous; }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;

  // Group-keys-only stages (DISTINCT without an aggregate function) cannot be
  // partially aggregated, so both aggregate stages stay single-mouth. Their
  // input scan is still cut locally and the merged stream feeds the stages.
  runFullQueryPlan("SELECT c1, count(*) FROM (SELECT c1 FROM st1 GROUP BY c1) s GROUP BY c1");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  EXPECT_EQ(0, countPlanNodesContaining("Agg", "\"ParaEnabled\":true"));
  ASSERT_GE(countPlanNodesContaining("TableScan", "\"ParaEnabled\":true"), 1);

  runFullQueryPlan("SELECT c1 FROM (SELECT c1 FROM st1 GROUP BY c1) s");
  ASSERT_TRUE(planContains("\"ParaEnabled\":true"));
  EXPECT_EQ(0, countPlanNodesContaining("Agg", "\"ParaEnabled\":true"));
  ASSERT_GE(countPlanNodesContaining("TableScan", "\"ParaEnabled\":true"), 1);
}

TEST_F(PlanBasicTest, queryParaAutoEnableLeavesDistinctGroupAggregateSerial) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() { tsQueryParaAutoEnable = previous; }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 1;

  runFullQueryPlan("SELECT c1, count(DISTINCT c2) FROM st1 GROUP BY c1");
  ASSERT_EQ(0, countPlanNodesContaining("Exchange", "\"ParaInputType\":\"5\""));
}

TEST_F(PlanBasicTest, explainWithoutParaControlKeepsLegacyMetadata) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() { tsQueryParaAutoEnable = previous; }
  } guard{tsQueryParaAutoEnable};
  tsQueryParaAutoEnable = 0;

  runFullQueryPlan("EXPLAIN SELECT * FROM t1");
  ASSERT_FALSE(planContains("\"ParaOrdinalAssigned\":true"));
  ASSERT_FALSE(planContains("\"ParaEnabled\":true"));
}

TEST_F(PlanBasicTest, explainWithoutParaControlDoesNotNumberRepeatedOperators) {
  useDb("root", "test");

  runFullQueryPlan("EXPLAIN SELECT c1 FROM st1s1 UNION ALL SELECT c1 FROM st1s2");
  ASSERT_FALSE(planContains("\"ParaOrdinalAssigned\":true"));
}


TEST_F(PlanBasicTest, whereClause) {
  useDb("root", "test");

  run("SELECT * FROM t1 WHERE c1 > 10");

  run("SELECT * FROM t1 WHERE ts > TIMESTAMP '2022-04-01 00:00:00' and ts < TIMESTAMP '2022-04-30 23:59:59'");

  run("SELECT ts, c1 FROM t1 WHERE ts > NOW AND ts IS NULL AND (c1 > 0 OR c3 < 20)");
}

TEST_F(PlanBasicTest, caseWhen) {
  useDb("root", "test");

  run("SELECT CASE WHEN ts > '2020-1-1 10:10:10' THEN c1 + 10 ELSE c1 - 10 END FROM t1 "
      "WHERE CASE c1 WHEN c2 + 20 THEN c4 - 1 WHEN c2 + 10 THEN c4 - 2 ELSE 10 END > 0");
}

TEST_F(PlanBasicTest, func) {
  useDb("root", "test");

  run("SELECT DIFF(c1) FROM t1");

  run("SELECT PERCENTILE(c1, 60) FROM t1");

  run("SELECT TOP(c1, 60) FROM t1");

  run("SELECT TOP(c1, 60) FROM st1");
}

namespace {

const SFunctionNode* firstAggFunction(const SAggPhysiNode* pAgg) {
  const STargetNode* pTarget = reinterpret_cast<const STargetNode*>(nodesListGetNode(pAgg->pAggFuncs, 0));
  if (pTarget == nullptr || pTarget->pExpr == nullptr || nodeType(pTarget->pExpr) != QUERY_NODE_FUNCTION) {
    return nullptr;
  }
  return reinterpret_cast<const SFunctionNode*>(pTarget->pExpr);
}

}  // namespace

TEST_F(PlanBasicTest, constantAggregateParameters) {
  useDb("root", "test");

  // A constant data argument stays a VALUE parameter: no precalc column is generated and
  // the scan keeps the SMA path so the executor can weight it by smaSourceRows.
  runFullPlan("SELECT SUM(1) FROM t1", [](const SQueryPlan* pPlan) {
    const SAggPhysiNode* pAgg =
        reinterpret_cast<const SAggPhysiNode*>(findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_HASH_AGG));
    ASSERT_NE(nullptr, pAgg);
    ASSERT_EQ(1, LIST_LENGTH(pAgg->pAggFuncs));
    const SFunctionNode* pFunc = firstAggFunction(pAgg);
    ASSERT_NE(nullptr, pFunc);
    const SNode* pParam = nodesListGetNode(pFunc->pParameterList, 0);
    ASSERT_NE(nullptr, pParam);
    EXPECT_EQ(QUERY_NODE_VALUE, nodeType(const_cast<SNode*>(pParam)));
    EXPECT_EQ(nullptr, pAgg->pExprs);

    const STableScanPhysiNode* pScan =
        reinterpret_cast<const STableScanPhysiNode*>(findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN));
    ASSERT_NE(nullptr, pScan);
    EXPECT_EQ(FUNC_DATA_REQUIRED_SMA_LOAD, pScan->dataRequired);
  });

  // COUNT(<non-NULL constant expression>) is rewritten as COUNT(ts), so the scan can skip
  // loading block data altogether.
  runFullPlan("SELECT COUNT(CAST(1 AS INT)) FROM t1", [](const SQueryPlan* pPlan) {
    const SAggPhysiNode* pAgg =
        reinterpret_cast<const SAggPhysiNode*>(findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_HASH_AGG));
    ASSERT_NE(nullptr, pAgg);
    ASSERT_EQ(1, LIST_LENGTH(pAgg->pAggFuncs));
    const SFunctionNode* pFunc = firstAggFunction(pAgg);
    ASSERT_NE(nullptr, pFunc);
    const SNode* pParam = nodesListGetNode(pFunc->pParameterList, 0);
    ASSERT_NE(nullptr, pParam);
    EXPECT_EQ(QUERY_NODE_COLUMN, nodeType(const_cast<SNode*>(pParam)));
    EXPECT_EQ(PRIMARYKEY_TIMESTAMP_COL_ID, reinterpret_cast<const SColumnNode*>(pParam)->colId);
    EXPECT_EQ(nullptr, pAgg->pExprs);

    const STableScanPhysiNode* pScan =
        reinterpret_cast<const STableScanPhysiNode*>(findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN));
    ASSERT_NE(nullptr, pScan);
    EXPECT_EQ(FUNC_DATA_REQUIRED_NOT_LOAD, pScan->dataRequired);
  });

  // Decimal constants keep the per-row data path; the precalc column is retained so the
  // value is materialized for every physical row.
  runFullPlan("SELECT SUM(CAST(1 AS DECIMAL(10,2))) FROM t1", [](const SQueryPlan* pPlan) {
    const SAggPhysiNode* pAgg =
        reinterpret_cast<const SAggPhysiNode*>(findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_HASH_AGG));
    ASSERT_NE(nullptr, pAgg);
    ASSERT_EQ(1, LIST_LENGTH(pAgg->pAggFuncs));
    const SFunctionNode* pFunc = firstAggFunction(pAgg);
    ASSERT_NE(nullptr, pFunc);
    const SNode* pParam = nodesListGetNode(pFunc->pParameterList, 0);
    ASSERT_NE(nullptr, pParam);
    EXPECT_EQ(QUERY_NODE_COLUMN, nodeType(const_cast<SNode*>(pParam)));
    EXPECT_NE(nullptr, pAgg->pExprs);

    const STableScanPhysiNode* pScan =
        reinterpret_cast<const STableScanPhysiNode*>(findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN));
    ASSERT_NE(nullptr, pScan);
    EXPECT_EQ(FUNC_DATA_REQUIRED_DATA_LOAD, pScan->dataRequired);
  });
}

TEST_F(PlanBasicTest, uniqueFunc) {
  useDb("root", "test");

  run("SELECT UNIQUE(c1) FROM t1");

  run("SELECT UNIQUE(c2 + 10) FROM t1 WHERE c1 > 10");

  run("SELECT UNIQUE(c2 + 10), c2 FROM t1 WHERE c1 > 10");

  run("SELECT UNIQUE(c2 + 10), ts, c2 FROM t1 WHERE c1 > 10");

  run("SELECT UNIQUE(c1) a FROM t1 ORDER BY a");

  run("SELECT ts, UNIQUE(c1) FROM st1 PARTITION BY TBNAME");

  run("SELECT ts, c2, UNIQUE(c1) FROM st1 PARTITION BY TBNAME ORDER BY TBNAME, ts, c2");

  run("SELECT TBNAME, UNIQUE(c1) FROM st1 PARTITION BY TBNAME");
}

TEST_F(PlanBasicTest, tailFunc) {
  useDb("root", "test");

  run("SELECT TAIL(c1, 10) FROM t1");

  run("SELECT TAIL(c2 + 10, 10, 80) FROM t1 WHERE c1 > 10");

  run("SELECT TAIL(c2 + 10, 10, 80) FROM t1 WHERE c1 > 10 PARTITION BY c1");

  run("SELECT TAIL(c2 + 10, 10, 80) FROM t1 WHERE c1 > 10 ORDER BY 1");

  run("SELECT TAIL(c2 + 10, 10, 80) FROM t1 WHERE c1 > 10 LIMIT 5");

  run("SELECT TAIL(c2 + 10, 10, 80) FROM t1 WHERE c1 > 10 PARTITION BY c1 LIMIT 5");

  run("SELECT TAIL(c1, 2, 1) FROM st1s1 UNION ALL SELECT c1 FROM st1s2");

  run("SELECT TAIL(c1, 1) FROM st2 WHERE jtag->'tag1' > 10");
}

TEST_F(PlanBasicTest, interpFunc) {
  useDb("root", "test");

  run("SELECT INTERP(c1) FROM t1 RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') EVERY(5s) FILL(LINEAR)");

  run("SELECT _IROWTS, INTERP(c1) FROM t1 RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') EVERY(5s) FILL(LINEAR)");

  run("SELECT _IROWTS, INTERP(c1), _ISFILLED FROM t1 RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') EVERY(5s) FILL(LINEAR)");

  run("SELECT TBNAME, _IROWTS, INTERP(c1) FROM t1 PARTITION BY TBNAME "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') EVERY(5s) FILL(LINEAR)");
}

struct SInterpUnsupportedScanCase {
  uint8_t numOfAsc;
  uint8_t numOfDesc;
  bool    dynamicOp;
};

static void checkInterpMainFirstPostSplit(
    const SInterpUnsupportedScanCase& scanCase,
    bool compositePrimaryKey, bool expectFinalized) {
  SNode* pNode = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_SUBPLAN, &pNode),
            TSDB_CODE_SUCCESS);
  std::unique_ptr<SNode, void (*)(SNode*)> subplanGuard(
      pNode, nodesDestroyNode);
  SLogicSubplan* pSubplan = reinterpret_cast<SLogicSubplan*>(pNode);

  pNode = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_INTERP_FUNC, &pNode),
            TSDB_CODE_SUCCESS);
  std::unique_ptr<SNode, void (*)(SNode*)> interpGuard(
      pNode, nodesDestroyNode);
  SInterpFuncLogicNode* pInterp =
      reinterpret_cast<SInterpFuncLogicNode*>(pNode);

  pNode = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SCAN, &pNode),
            TSDB_CODE_SUCCESS);
  std::unique_ptr<SNode, void (*)(SNode*)> scanGuard(
      pNode, nodesDestroyNode);
  SScanLogicNode* pScan = reinterpret_cast<SScanLogicNode*>(pNode);

  pInterp->interpMode = INTERP_MODE_MAIN_FIRST;
  pScan->interpMode = INTERP_MODE_MAIN_FIRST;
  pScan->scanType = SCAN_TYPE_TABLE;
  pScan->scanSeq[0] = scanCase.numOfAsc;
  pScan->scanSeq[1] = scanCase.numOfDesc;
  pScan->node.dynamicOp = scanCase.dynamicOp;
  if (compositePrimaryKey) {
    addCompositePrimaryKeyScanColumn(pScan);
  }
  pScan->node.pParent = reinterpret_cast<SLogicNode*>(pInterp);
  ASSERT_EQ(nodesListMakeAppend(&pInterp->node.pChildren, pNode),
            TSDB_CODE_SUCCESS);
  scanGuard.release();

  pSubplan->pNode = reinterpret_cast<SLogicNode*>(pInterp);
  interpGuard.release();
  ASSERT_EQ(postSplitOptimize(nullptr, pSubplan), TSDB_CODE_SUCCESS);
  int8_t expectedMode = expectFinalized ? INTERP_MODE_GROUP_FIRST
                                        : INTERP_MODE_LEGACY;
  EXPECT_EQ(pInterp->interpMode, expectedMode);
  EXPECT_EQ(pScan->interpMode, expectedMode);
}

TEST(PlanPostSplitTest,
     interpMainFirstFinalizesCompositePrimaryKeyAtomically) {
  checkInterpMainFirstPostSplit({1, 0, false}, true, true);
}

TEST(PlanPostSplitTest, interpMainFirstRejectsUnsupportedScanExecution) {
  const SInterpUnsupportedScanCase cases[] = {
      {0, 1, false},
      {2, 0, false},
      {1, 0, true},
  };

  for (const SInterpUnsupportedScanCase& scanCase : cases) {
    SCOPED_TRACE(testing::Message()
                 << "asc=" << static_cast<int32_t>(scanCase.numOfAsc)
                 << ", desc=" << static_cast<int32_t>(scanCase.numOfDesc)
                 << ", dynamic=" << scanCase.dynamicOp);
    checkInterpMainFirstPostSplit(scanCase, false, false);
  }
}

static void checkInterpMultiGroupPostSplit(EScanType scanType,
                                           bool dynamicOp,
                                           bool compositePrimaryKey,
                                           bool expectFinalized) {
  SNode* pNode = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_SUBPLAN, &pNode),
            TSDB_CODE_SUCCESS);
  std::unique_ptr<SNode, void (*)(SNode*)> subplanGuard(
      pNode, nodesDestroyNode);
  SLogicSubplan* pSubplan = reinterpret_cast<SLogicSubplan*>(pNode);

  pNode = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_INTERP_FUNC, &pNode),
            TSDB_CODE_SUCCESS);
  std::unique_ptr<SNode, void (*)(SNode*)> interpGuard(
      pNode, nodesDestroyNode);
  SInterpFuncLogicNode* pInterp =
      reinterpret_cast<SInterpFuncLogicNode*>(pNode);

  pNode = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_PARTITION, &pNode),
            TSDB_CODE_SUCCESS);
  std::unique_ptr<SNode, void (*)(SNode*)> partitionGuard(
      pNode, nodesDestroyNode);
  SPartitionLogicNode* pPartition =
      reinterpret_cast<SPartitionLogicNode*>(pNode);

  pNode = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SCAN, &pNode),
            TSDB_CODE_SUCCESS);
  std::unique_ptr<SNode, void (*)(SNode*)> scanGuard(
      pNode, nodesDestroyNode);
  SScanLogicNode* pScan = reinterpret_cast<SScanLogicNode*>(pNode);

  pInterp->interpMode = INTERP_MODE_MULTI_GROUP;
  pPartition->phasedMode = true;
  pScan->interpMode = INTERP_MODE_MULTI_GROUP;
  pScan->scanType = scanType;
  pScan->scanSeq[0] = 1;
  pScan->node.dynamicOp = dynamicOp;
  pScan->dataRequired = FUNC_DATA_REQUIRED_NOT_LOAD;
  if (compositePrimaryKey) {
    addCompositePrimaryKeyScanColumn(pScan);
  }
  pScan->pExtScanRange = static_cast<STimeWindow*>(
      taosMemoryCalloc(1, sizeof(STimeWindow)));
  ASSERT_NE(pScan->pExtScanRange, nullptr);

  SNode* pKey = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_COLUMN, &pKey), TSDB_CODE_SUCCESS);
  reinterpret_cast<SColumnNode*>(pKey)->colType = COLUMN_TYPE_COLUMN;
  ASSERT_EQ(nodesListMakeStrictAppend(&pPartition->pPartitionKeys, pKey),
            TSDB_CODE_SUCCESS);

  pScan->node.pParent = reinterpret_cast<SLogicNode*>(pPartition);
  ASSERT_EQ(nodesListMakeAppend(&pPartition->node.pChildren, pNode),
            TSDB_CODE_SUCCESS);
  scanGuard.release();

  pPartition->node.pParent = reinterpret_cast<SLogicNode*>(pInterp);
  ASSERT_EQ(nodesListMakeAppend(&pInterp->node.pChildren,
                                reinterpret_cast<SNode*>(pPartition)),
            TSDB_CODE_SUCCESS);
  partitionGuard.release();

  pSubplan->pNode = reinterpret_cast<SLogicNode*>(pInterp);
  interpGuard.release();
  ASSERT_EQ(postSplitOptimize(nullptr, pSubplan), TSDB_CODE_SUCCESS);

  if (expectFinalized) {
    EXPECT_EQ(pInterp->interpMode, INTERP_MODE_MULTI_GROUP);
    EXPECT_EQ(pScan->interpMode, INTERP_MODE_MULTI_GROUP);
    EXPECT_TRUE(pPartition->phasedMode);
    EXPECT_EQ(pScan->dataRequired, FUNC_DATA_REQUIRED_DATA_LOAD);
  } else {
    EXPECT_EQ(pInterp->interpMode, INTERP_MODE_LEGACY);
    EXPECT_EQ(pScan->interpMode, INTERP_MODE_LEGACY);
    EXPECT_FALSE(pPartition->phasedMode);
    EXPECT_EQ(pScan->dataRequired, FUNC_DATA_REQUIRED_NOT_LOAD);
  }
}

TEST(PlanPostSplitTest, interpMultiGroupFinalizesSingleVgroupAtomically) {
  checkInterpMultiGroupPostSplit(SCAN_TYPE_TABLE, false, false, true);
  checkInterpMultiGroupPostSplit(SCAN_TYPE_TABLE_MERGE, false, false,
                                 true);
}

TEST(PlanPostSplitTest, interpMultiGroupDowngradesAtomically) {
  checkInterpMultiGroupPostSplit(SCAN_TYPE_TABLE, true, false, false);
}

TEST(PlanPostSplitTest,
     interpMultiGroupFinalizesCompositePrimaryKeyAtomically) {
  checkInterpMultiGroupPostSplit(SCAN_TYPE_TABLE, false, true, true);
}

TEST(PlanPostSplitTest, interpPendingSplitRollsBackAfterAdjacencyChange) {
  SNode* pNode = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_SUBPLAN, &pNode),
            TSDB_CODE_SUCCESS);
  std::unique_ptr<SNode, void (*)(SNode*)> subplanGuard(
      pNode, nodesDestroyNode);
  SLogicSubplan* pSubplan = reinterpret_cast<SLogicSubplan*>(pNode);

  pNode = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_INTERP_FUNC, &pNode),
            TSDB_CODE_SUCCESS);
  std::unique_ptr<SNode, void (*)(SNode*)> interpGuard(
      pNode, nodesDestroyNode);
  SInterpFuncLogicNode* pInterp =
      reinterpret_cast<SInterpFuncLogicNode*>(pNode);

  pNode = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_PROJECT, &pNode),
            TSDB_CODE_SUCCESS);
  std::unique_ptr<SNode, void (*)(SNode*)> projectGuard(
      pNode, nodesDestroyNode);
  SLogicNode* pProject = reinterpret_cast<SLogicNode*>(pNode);

  pNode = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_PARTITION, &pNode),
            TSDB_CODE_SUCCESS);
  std::unique_ptr<SNode, void (*)(SNode*)> partitionGuard(
      pNode, nodesDestroyNode);
  SPartitionLogicNode* pPartition =
      reinterpret_cast<SPartitionLogicNode*>(pNode);

  pNode = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SCAN, &pNode),
            TSDB_CODE_SUCCESS);
  std::unique_ptr<SNode, void (*)(SNode*)> scanGuard(
      pNode, nodesDestroyNode);
  SScanLogicNode* pScan = reinterpret_cast<SScanLogicNode*>(pNode);

  pInterp->interpMode = INTERP_MODE_MULTI_GROUP;
  pPartition->phasedMode = true;
  pScan->interpMode = INTERP_MODE_MULTI_GROUP;
  pScan->groupSort = true;

  SNode* pKey = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_COLUMN, &pKey),
            TSDB_CODE_SUCCESS);
  reinterpret_cast<SColumnNode*>(pKey)->colType = COLUMN_TYPE_TAG;
  ASSERT_EQ(nodesListMakeStrictAppend(
                &pPartition->pInterpPreSplitPartitionKeys, pKey),
            TSDB_CODE_SUCCESS);

  pKey = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_COLUMN, &pKey),
            TSDB_CODE_SUCCESS);
  reinterpret_cast<SColumnNode*>(pKey)->colType = COLUMN_TYPE_COLUMN;
  ASSERT_EQ(nodesListMakeStrictAppend(
                &pPartition->pInterpPreSplitPartitionKeys, pKey),
            TSDB_CODE_SUCCESS);

  pKey = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_COLUMN, &pKey),
            TSDB_CODE_SUCCESS);
  reinterpret_cast<SColumnNode*>(pKey)->colType = COLUMN_TYPE_COLUMN;
  ASSERT_EQ(nodesListMakeStrictAppend(&pPartition->pPartitionKeys, pKey),
            TSDB_CODE_SUCCESS);

  pKey = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_COLUMN, &pKey),
            TSDB_CODE_SUCCESS);
  reinterpret_cast<SColumnNode*>(pKey)->colType = COLUMN_TYPE_TAG;
  ASSERT_EQ(nodesListMakeStrictAppend(&pScan->pGroupTags, pKey),
            TSDB_CODE_SUCCESS);

  pScan->node.pParent = reinterpret_cast<SLogicNode*>(pPartition);
  ASSERT_EQ(nodesListMakeAppend(&pPartition->node.pChildren, pNode),
            TSDB_CODE_SUCCESS);
  scanGuard.release();

  pPartition->node.pParent = pProject;
  ASSERT_EQ(nodesListMakeAppend(
                &pProject->pChildren,
                reinterpret_cast<SNode*>(pPartition)),
            TSDB_CODE_SUCCESS);
  partitionGuard.release();

  pProject->pParent = reinterpret_cast<SLogicNode*>(pInterp);
  ASSERT_EQ(nodesListMakeAppend(
                &pInterp->node.pChildren,
                reinterpret_cast<SNode*>(pProject)),
            TSDB_CODE_SUCCESS);
  projectGuard.release();

  pSubplan->pNode = reinterpret_cast<SLogicNode*>(pInterp);
  interpGuard.release();

  ASSERT_EQ(postSplitOptimize(nullptr, pSubplan), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pInterp->interpMode, INTERP_MODE_LEGACY);
  EXPECT_FALSE(pPartition->phasedMode);
  EXPECT_EQ(pPartition->pInterpPreSplitPartitionKeys, nullptr);
  EXPECT_EQ(pScan->pGroupTags, nullptr);
  EXPECT_FALSE(pScan->groupSort);
  ASSERT_EQ(LIST_LENGTH(pPartition->pPartitionKeys), 2);
  EXPECT_EQ(reinterpret_cast<SColumnNode*>(
                nodesListGetNode(pPartition->pPartitionKeys, 0))->colType,
            COLUMN_TYPE_TAG);
  EXPECT_EQ(reinterpret_cast<SColumnNode*>(
                nodesListGetNode(pPartition->pPartitionKeys, 1))->colType,
            COLUMN_TYPE_COLUMN);
}

static SLogicNode* findPostSplitNode(SLogicNode* pNode,
                                     ENodeType type) {
  if (nullptr == pNode || nodeType(pNode) == type) {
    return pNode;
  }

  SNode* pChild = nullptr;
  FOREACH(pChild, pNode->pChildren) {
    SLogicNode* pFound = findPostSplitNode(
        reinterpret_cast<SLogicNode*>(pChild), type);
    if (nullptr != pFound) {
      return pFound;
    }
  }
  return nullptr;
}

static SLogicNode* findPostSplitNode(SLogicSubplan* pSubplan,
                                     ENodeType type) {
  if (nullptr == pSubplan) {
    return nullptr;
  }

  SLogicNode* pFound = findPostSplitNode(pSubplan->pNode, type);
  if (nullptr != pFound) {
    return pFound;
  }

  SNode* pChild = nullptr;
  FOREACH(pChild, pSubplan->pChildren) {
    pFound = findPostSplitNode(
        reinterpret_cast<SLogicSubplan*>(pChild), type);
    if (nullptr != pFound) {
      return pFound;
    }
  }
  return nullptr;
}

TEST_F(PlanBasicTest, TimeAlignTriggerWideRawScanPreservesColumnOrder) {
  constexpr int width = 4096;  // Timestamp and 4,095 value columns.
  auto*         select = makePlanNode<SSelectStmt>(QUERY_NODE_SELECT_STMT);
  ASSERT_NE(nullptr, select);
  unique_ptr<SNode, decltype(&nodesDestroyNode)> ast(reinterpret_cast<SNode*>(select), nodesDestroyNode);
  auto*                                          table = makePlanNode<SRealTableNode>(QUERY_NODE_REAL_TABLE);
  ASSERT_NE(nullptr, table);
  select->pFromTable = reinterpret_cast<SNode*>(table);
  table->pMeta = static_cast<STableMeta*>(taosMemoryCalloc(1, sizeof(STableMeta) + width * sizeof(SSchema)));
  ASSERT_NE(nullptr, table->pMeta);
  table->pMeta->tableType = TSDB_VIRTUAL_NORMAL_TABLE;
  table->pMeta->tableInfo.numOfColumns = width;
  tstrncpy(table->table.tableName, "wide", sizeof(table->table.tableName));
  tstrncpy(table->table.tableAlias, "wide", sizeof(table->table.tableAlias));
  for (int i = 0; i < width; ++i) {
    auto& col = table->pMeta->schema[i];
    col.colId = i == width - 1 ? INT16_MAX : i + 1;
    col.type = i == 0 ? TSDB_DATA_TYPE_TIMESTAMP : TSDB_DATA_TYPE_INT;
    col.bytes = tDataTypes[col.type].bytes;
    tsnprintf(col.name, sizeof(col.name), "c%d", col.colId);
  }
  auto* projected = makePlanColumn("c32767");
  ASSERT_NE(nullptr, projected);
  projected->colId = INT16_MAX;
  tstrncpy(projected->tableAlias, "wide", sizeof(projected->tableAlias));
  ASSERT_EQ(0, nodesListMakeStrictAppend(&select->pProjectionList, reinterpret_cast<SNode*>(projected)));
  table->outputRaw = true;
  table->pAlignCols = taosArrayInit(2, sizeof(SAlignOutCol));
  ASSERT_NE(nullptr, table->pAlignCols);
  for (const char* name : {"c6_prev", "c6_prev_short"}) {
    SAlignOutCol rule = {};
    rule.srcColId = 6;
    rule.method = ALIGN_METHOD_PREV;
    tstrncpy(rule.outName, name, sizeof(rule.outName));
    ASSERT_NE(nullptr, taosArrayPush(table->pAlignCols, &rule));
  }
  SPlanContext context = {};
  context.pAstRoot = ast.get();
  context.streamCxt.isTrigger = true;
  unique_ptr<SPlanContext, decltype(&planDestroyJoinPropsStore)> props(&context, planDestroyJoinPropsStore);
  SLogicSubplan*                                                 plan = nullptr;
  ASSERT_EQ(0, createLogicPlan(&context, &plan));
  unique_ptr<SNode, decltype(&nodesDestroyNode)> planGuard(reinterpret_cast<SNode*>(plan), nodesDestroyNode);
  auto* scan = reinterpret_cast<SScanLogicNode*>(findPostSplitNode(plan, QUERY_NODE_LOGIC_PLAN_SCAN));
  ASSERT_NE(nullptr, scan);
  // output_raw=TRUE exposes only the source columns referenced by the rules;
  // the projected aligned column, the referenced source and the primary timestamp remain.
  vector<col_id_t> expected{INT16_MAX, 6, PRIMARYKEY_TIMESTAMP_COL_ID};
  vector<col_id_t> actual;
  SNode*           node = nullptr;
  FOREACH(node, scan->pScanCols) {
    ASSERT_EQ(QUERY_NODE_COLUMN, nodeType(node));
    actual.push_back(reinterpret_cast<SColumnNode*>(node)->colId);
  }
  EXPECT_EQ(expected, actual);
}

TEST_F(PlanBasicTest, TimeAlignWidePhysicalScanReadsOnlyUsedColumns) {
  constexpr int width = 128;
  for (bool useAligned : {false, true}) {
    auto* select = makePlanNode<SSelectStmt>(QUERY_NODE_SELECT_STMT);
    ASSERT_NE(nullptr, select);
    unique_ptr<SNode, decltype(&nodesDestroyNode)> ast(reinterpret_cast<SNode*>(select), nodesDestroyNode);
    auto* table = makePlanNode<SRealTableNode>(QUERY_NODE_REAL_TABLE);
    ASSERT_NE(nullptr, table);
    select->pFromTable = reinterpret_cast<SNode*>(table);
    table->pMeta = static_cast<STableMeta*>(taosMemoryCalloc(1, sizeof(STableMeta) + width * sizeof(SSchema)));
    ASSERT_NE(nullptr, table->pMeta);
    table->pMeta->tableType = TSDB_NORMAL_TABLE;
    table->pMeta->tableInfo.numOfColumns = width;
    tstrncpy(table->table.tableName, "wide", sizeof(table->table.tableName));
    tstrncpy(table->table.tableAlias, "wide", sizeof(table->table.tableAlias));
    table->pAlignCols = taosArrayInit(width, sizeof(SAlignOutCol));
    ASSERT_NE(nullptr, table->pAlignCols);
    for (int i = 0; i < width; ++i) {
      auto& col = table->pMeta->schema[i];
      col.colId = i + PRIMARYKEY_TIMESTAMP_COL_ID;
      col.type = i == 0 ? TSDB_DATA_TYPE_TIMESTAMP : TSDB_DATA_TYPE_INT;
      col.bytes = tDataTypes[col.type].bytes;
      tsnprintf(col.name, sizeof(col.name), "c%d", i);
      if (i == 0) continue;
      SAlignOutCol rule = {};
      rule.srcColId = col.colId;
      rule.method = ALIGN_METHOD_PREV;
      tstrncpy(rule.outName, col.name, sizeof(rule.outName));
      ASSERT_NE(nullptr, taosArrayPush(table->pAlignCols, &rule));
    }
    int index = useAligned ? width - 1 : 0;
    auto* projected = makePlanColumn(table->pMeta->schema[index].name);
    ASSERT_NE(nullptr, projected);
    projected->colId = table->pMeta->schema[index].colId;
    projected->isAlignOut = useAligned;
    tstrncpy(projected->tableAlias, "wide", sizeof(projected->tableAlias));
    ASSERT_EQ(0, nodesListMakeStrictAppend(&select->pProjectionList, reinterpret_cast<SNode*>(projected)));
    SPlanContext context = {};
    context.pAstRoot = ast.get();
    unique_ptr<SPlanContext, decltype(&planDestroyJoinPropsStore)> props(&context, planDestroyJoinPropsStore);
    SLogicSubplan* plan = nullptr;
    ASSERT_EQ(0, createLogicPlan(&context, &plan));
    unique_ptr<SNode, decltype(&nodesDestroyNode)> owner(reinterpret_cast<SNode*>(plan), nodesDestroyNode);
    auto* scan = reinterpret_cast<SScanLogicNode*>(findPostSplitNode(plan, QUERY_NODE_LOGIC_PLAN_SCAN));
    ASSERT_NE(nullptr, scan);
    EXPECT_EQ(useAligned ? 2 : 1, LIST_LENGTH(scan->pScanCols));
    if (useAligned) {
      ASSERT_EQ(1, LIST_LENGTH(scan->pAlignCols));
      EXPECT_EQ(table->pMeta->schema[index].colId,
                reinterpret_cast<SColumnNode*>(nodesListGetNode(scan->pAlignCols, 0))->colId);
    } else {
      EXPECT_EQ(nullptr, scan->pAlignCols);
    }
  }
}

TEST_F(PlanBasicTest, WideVirtualTimeAlignUsesTheSameSortedSlotsInAllThreeNodes) {
  constexpr int width = 128;
  auto makeMeta = [](int type, int count) {
    auto* meta = static_cast<STableMeta*>(taosMemoryCalloc(1, sizeof(STableMeta) + count * sizeof(SSchema)));
    if (!meta) return meta;
    meta->tableType = type;
    meta->tableInfo.numOfColumns = count;
    for (int i = 0; i < count; ++i) {
      auto& col = meta->schema[i];
      col.colId = i + PRIMARYKEY_TIMESTAMP_COL_ID;
      col.type = i == 0 ? TSDB_DATA_TYPE_TIMESTAMP : TSDB_DATA_TYPE_INT;
      col.bytes = tDataTypes[col.type].bytes;
      tsnprintf(col.name, sizeof(col.name), "c%d", i);
    }
    return meta;
  };
  for (int variant : {0, 1, 2}) {
    SCOPED_TRACE(variant);
    auto* select = makePlanNode<SSelectStmt>(QUERY_NODE_SELECT_STMT);
    ASSERT_NE(nullptr, select);
    unique_ptr<SNode, decltype(&nodesDestroyNode)> ast(reinterpret_cast<SNode*>(select), nodesDestroyNode);
    auto* table = makePlanNode<SVirtualTableNode>(QUERY_NODE_VIRTUAL_TABLE);
    ASSERT_NE(nullptr, table);
    select->pFromTable = reinterpret_cast<SNode*>(table);
    table->pMeta = makeMeta(TSDB_SUPER_TABLE, width + 1);
    ASSERT_NE(nullptr, table->pMeta);
    tstrncpy(table->table.tableName, "wide", sizeof(table->table.tableName));
    tstrncpy(table->table.tableAlias, "wide", sizeof(table->table.tableAlias));
    table->pMeta->tableInfo.numOfColumns = width;
    table->pMeta->tableInfo.numOfTags = 1;
    table->outputRaw = variant == 1;
    table->pAlignCols = taosArrayInit(width, sizeof(SAlignOutCol));
    ASSERT_NE(nullptr, table->pAlignCols);
    // Parser expands *:PREV: into one rule per data column.
    for (int i = 1; i < width; ++i) {
      if (variant != 2 && i != 7 && i != 119) continue;
      SAlignOutCol rule{};
      rule.srcColId = table->pMeta->schema[i].colId;
      rule.method = ALIGN_METHOD_PREV;
      tsnprintf(rule.outName, sizeof(rule.outName), "c%d_prev", i);
      ASSERT_NE(nullptr, taosArrayPush(table->pAlignCols, &rule));
    }
    for (bool system : {false, true}) {
      auto* child = makePlanNode<SRealTableNode>(QUERY_NODE_REAL_TABLE);
      ASSERT_NE(nullptr, child);
      ASSERT_EQ(0, nodesListMakeStrictAppend(&table->refTables, reinterpret_cast<SNode*>(child)));
      child->pMeta = makeMeta(system ? TSDB_SYSTEM_TABLE : TSDB_NORMAL_TABLE, system ? 10 : width);
      ASSERT_NE(nullptr, child->pMeta);
      child->pVgroupList = static_cast<SVgroupsInfo*>(taosMemoryCalloc(1, sizeof(SVgroupsInfo)));
      ASSERT_NE(nullptr, child->pVgroupList);
      tstrncpy(child->table.tableName, system ? "ins_columns" : "wide", sizeof(child->table.tableName));
      tstrncpy(child->table.tableAlias, child->table.tableName, sizeof(child->table.tableAlias));
    }
    auto* result = makePlanColumn("c119_prev");
    ASSERT_NE(nullptr, result);
    result->isAlignOut = true;
    result->colId = table->pMeta->schema[119].colId;
    tstrncpy(result->tableAlias, "wide", sizeof(result->tableAlias));
    ASSERT_EQ(0, nodesListMakeStrictAppend(&select->pProjectionList, reinterpret_cast<SNode*>(result)));
    SPlanContext context{};
    context.pAstRoot = ast.get();
    unique_ptr<SPlanContext, decltype(&planDestroyJoinPropsStore)> props(&context, planDestroyJoinPropsStore);
    SLogicSubplan* plan = nullptr;
    ASSERT_EQ(0, createLogicPlan(&context, &plan));
    unique_ptr<SNode, decltype(&nodesDestroyNode)> owner(reinterpret_cast<SNode*>(plan), nodesDestroyNode);
    auto* vscan = reinterpret_cast<SVirtualScanLogicNode*>(findPostSplitNode(plan, QUERY_NODE_LOGIC_PLAN_VIRTUAL_TABLE_SCAN));
    auto* dyn = reinterpret_cast<SDynQueryCtrlLogicNode*>(findPostSplitNode(plan, QUERY_NODE_LOGIC_PLAN_DYN_QUERY_CTRL));
    ASSERT_NE(nullptr, vscan);
    ASSERT_NE(nullptr, dyn);
    SScanLogicNode* real = nullptr;
    SNode* child = nullptr;
    FOREACH(child, vscan->node.pChildren) {
      if (nodeType(child) == QUERY_NODE_LOGIC_PLAN_SCAN &&
          reinterpret_cast<SScanLogicNode*>(child)->scanType == SCAN_TYPE_TABLE) {
        real = reinterpret_cast<SScanLogicNode*>(child);
      }
    }
    ASSERT_NE(nullptr, real);
    vector<col_id_t> expected;
    for (int i = 0; i < width; ++i) {
      if (variant == 2 || i == 0 || i == 7 || i == 119) expected.push_back(table->pMeta->schema[i].colId);
    }
    for (auto* cols : {real->pScanCols, vscan->pScanCols, dyn->vtbScan.pScanCols}) {
      vector<col_id_t> ids;
      SNode* node = nullptr;
      FOREACH(node, cols) {
        auto* col = reinterpret_cast<SColumnNode*>(node);
        if (col->colType == COLUMN_TYPE_COLUMN) ids.push_back(col->colId);
      }
      EXPECT_EQ(expected, ids);
    }
  }
}

extern "C" int32_t planTestAlignTimeRange(SPlanContext*, SNode*, SNodeList*, int8_t, STimeWindow*, uint8_t*);

TEST(TimeAlignBounds, KeepPredicateAndDeriveSeedDirectionOrSpan) {
  constexpr int64_t timestamp = 1750046400000;
  for (bool lower : {true, false}) {
    auto* op = makePlanNode<SOperatorNode>(QUERY_NODE_OPERATOR);
    ASSERT_NE(nullptr, op);
    unique_ptr<SNode, decltype(&nodesDestroyNode)> owner(reinterpret_cast<SNode*>(op), nodesDestroyNode);
    op->opType = lower ? OP_TYPE_GREATER_EQUAL : OP_TYPE_LOWER_EQUAL;
    op->node.resType.type = TSDB_DATA_TYPE_BOOL;
    op->node.resType.bytes = 1;
    auto* ts = makePlanColumn("ts");
    ASSERT_NE(nullptr, ts);
    ts->colId = PRIMARYKEY_TIMESTAMP_COL_ID;
    ts->node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
    ts->node.resType.bytes = sizeof(int64_t);
    op->pLeft = reinterpret_cast<SNode*>(ts);
    ASSERT_EQ(0, nodesMakeValueNodeFromTimestamp(timestamp, &op->pRight));
    SNode* original = nullptr;
    ASSERT_EQ(0, nodesCloneNode(owner.get(), &original));
    unique_ptr<SNode, decltype(&nodesDestroyNode)> originalGuard(original, nodesDestroyNode);
    for (auto method : {ALIGN_METHOD_PREV, ALIGN_METHOD_NEXT}) {
      for (char unit : {'-', 's', 'n'}) {
        auto* col = makePlanColumn("v");
        ASSERT_NE(nullptr, col);
        col->alignMethod = method;
        col->alignHasSpan = unit != '-';
        col->alignSpanUnit = unit;
        col->alignSpanValue = unit == 'n' ? 1 : 10;
        SNodeList* cols = nullptr;
        ASSERT_EQ(0, nodesListMakeStrictAppend(&cols, reinterpret_cast<SNode*>(col)));
        unique_ptr<SNodeList, decltype(&nodesDestroyList)> guard(cols, nodesDestroyList);
        SPlanContext plan{};
        STimeWindow range{};
        uint8_t mode = 0;
        ASSERT_EQ(0, planTestAlignTimeRange(&plan, owner.get(), cols, TSDB_TIME_PRECISION_MILLI, &range, &mode));
        if (method == ALIGN_METHOD_PREV) {
          STimeWindow streamRange{};
          uint8_t     streamMode = ALIGN_SEED_NONE;
          plan.streamCxt.isCalc = true;
          ASSERT_EQ(0, planTestAlignTimeRange(&plan, owner.get(), cols, TSDB_TIME_PRECISION_MILLI, &streamRange,
                                              &streamMode));
          EXPECT_EQ(range.skey, streamRange.skey);
          EXPECT_EQ(range.ekey, streamRange.ekey);
          EXPECT_EQ(mode, streamMode);
        }
        EXPECT_TRUE(nodesEqualNode(original, owner.get()));
        bool needsBound = lower == (method == ALIGN_METHOD_PREV);
        EXPECT_EQ(needsBound && unit == '-' ? (lower ? ALIGN_SEED_PREV : ALIGN_SEED_NEXT) : ALIGN_SEED_NONE, mode);
        int64_t bound = lower ? range.skey : range.ekey;
        EXPECT_EQ(lower ? TSKEY_MAX : TSKEY_MIN, lower ? range.ekey : range.skey);
        if (!needsBound || unit == '-') EXPECT_EQ(timestamp, bound);
        else if (unit == 's') EXPECT_EQ(timestamp + (lower ? -10000 : 10000), bound);
        else {
          int64_t delta = lower ? timestamp - bound : bound - timestamp;
          EXPECT_GE(delta, INT64_C(28) * 86400000);
          EXPECT_LE(delta, INT64_C(36) * 86400000);
        }
        if (needsBound && unit == 's') {
          auto* unlimited = makePlanColumn("w");
          ASSERT_NE(nullptr, unlimited);
          unlimited->alignMethod = method;
          ASSERT_EQ(0, nodesListStrictAppend(cols, reinterpret_cast<SNode*>(unlimited)));
          ASSERT_EQ(0, planTestAlignTimeRange(&plan, owner.get(), cols, TSDB_TIME_PRECISION_MILLI, &range, &mode));
          EXPECT_EQ(lower ? ALIGN_SEED_PREV : ALIGN_SEED_NEXT, mode);
          EXPECT_EQ(timestamp, lower ? range.skey : range.ekey);
        }
      }
    }
  }
}

TEST(TimeAlignBounds, ConservativeClosedInterval) {
  for (int8_t coarse = 0; coarse < TSDB_TIME_PRECISION_NANO; ++coarse) {
    for (int8_t fine = coarse + 1; fine <= TSDB_TIME_PRECISION_NANO; ++fine) {
      int64_t factor = fine - coarse == 2 ? 1000000 : 1000;
      EXPECT_EQ(2 * factor, convertTimeAlignBound(2, coarse, fine, false));
      EXPECT_EQ(3 * factor - 1, convertTimeAlignBound(2, coarse, fine, true));
      EXPECT_EQ(-3 * factor + 1, convertTimeAlignBound(-2, coarse, fine, false));
      EXPECT_EQ(-2 * factor, convertTimeAlignBound(-2, coarse, fine, true));
      EXPECT_EQ(1 - factor, convertTimeAlignBound(0, coarse, fine, false));
      EXPECT_EQ(factor - 1, convertTimeAlignBound(0, coarse, fine, true));
      EXPECT_EQ(-3, convertTimeAlignBound(-2 * factor - 1, fine, coarse, false));
      EXPECT_EQ(3, convertTimeAlignBound(2 * factor + 1, fine, coarse, true));
      EXPECT_EQ(INT64_MIN, convertTimeAlignBound(INT64_MIN + 1, coarse, fine, false));
      EXPECT_EQ(INT64_MAX, convertTimeAlignBound(INT64_MAX - 1, coarse, fine, true));
    }
  }
}

TEST(VtableScanBounds, CoarserSourceRoundsInwards) {
  for (uint8_t src = 0; src < TSDB_TIME_PRECISION_NANO; ++src) {
    for (uint8_t dst = src + 1; dst <= TSDB_TIME_PRECISION_NANO; ++dst) {
      const int64_t factor = dst - src == 2 ? 1000000 : 1000;
      for (int64_t tick = -2; tick <= 2; ++tick) {
        const int64_t ts = tick * factor;
        EXPECT_EQ(tick, convertVtableScanBound(ts, dst, src, false));
        EXPECT_EQ(tick, convertVtableScanBound(ts, dst, src, true));
        EXPECT_EQ(tick + 1, convertVtableScanBound(ts + 1, dst, src, false));
        EXPECT_EQ(tick - 1, convertVtableScanBound(ts - 1, dst, src, true));
        EXPECT_EQ(tick, convertVtableScanBound(ts - 1, dst, src, false));
        EXPECT_EQ(tick, convertVtableScanBound(ts + 1, dst, src, true));
      }
      EXPECT_EQ(TSKEY_MIN, convertVtableScanBound(TSKEY_MIN, dst, src, false));
      EXPECT_EQ(TSKEY_MAX, convertVtableScanBound(TSKEY_MAX, dst, src, true));
    }
  }
}

TEST(VtableScanBounds, FinerSourceCoversFullVirtualTick) {
  constexpr int64_t T = INT64_C(1704067200000);
  EXPECT_EQ(T * 1000, convertVtableScanBound(T, TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO, false));
  EXPECT_EQ((T + 9999) * 1000 + 999,
            convertVtableScanBound(T + 9999, TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO, true));
  EXPECT_EQ((T + 9999) * 1000000 + 999999,
            convertVtableScanBound(T + 9999, TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_NANO, true));

  EXPECT_EQ(-999, convertVtableScanBound(0, TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO, false));
  EXPECT_EQ(999, convertVtableScanBound(0, TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO, true));
  EXPECT_EQ(-2999, convertVtableScanBound(-2, TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO, false));
  EXPECT_EQ(-2000, convertVtableScanBound(-2, TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO, true));

  EXPECT_EQ(T, convertVtableScanBound(T, TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MILLI, true));
  EXPECT_EQ(TSKEY_MIN, convertVtableScanBound(TSKEY_MIN, TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO, true));
  EXPECT_EQ(TSKEY_MAX, convertVtableScanBound(TSKEY_MAX, TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO, true));
}

static void rejectPostSplitMultiGroupProducer(SLogicSubplan* pSubplan) {
  SLogicNode* pNode = findPostSplitNode(
      pSubplan, QUERY_NODE_LOGIC_PLAN_SCAN);
  ASSERT_NE(pNode, nullptr);
  SScanLogicNode* pScan = reinterpret_cast<SScanLogicNode*>(pNode);
  ASSERT_EQ(pScan->interpMode, INTERP_MODE_MULTI_GROUP);
  pScan->node.dynamicOp = true;
}

static void checkMixedPartitionDowngrade(
    SLogicSubplan* pSubplan, int8_t staticKeyType,
    const char* pStaticKeyName) {
  SLogicNode* pNode = findPostSplitNode(
      pSubplan, QUERY_NODE_LOGIC_PLAN_INTERP_FUNC);
  ASSERT_NE(pNode, nullptr);
  EXPECT_EQ(reinterpret_cast<SInterpFuncLogicNode*>(pNode)->interpMode,
            INTERP_MODE_LEGACY);

  pNode = findPostSplitNode(
      pSubplan, QUERY_NODE_LOGIC_PLAN_PARTITION);
  ASSERT_NE(pNode, nullptr);
  SPartitionLogicNode* pPartition =
      reinterpret_cast<SPartitionLogicNode*>(pNode);
  EXPECT_FALSE(pPartition->phasedMode);
  EXPECT_EQ(pPartition->pInterpPreSplitPartitionKeys, nullptr);
  EXPECT_EQ(pPartition->pInterpPreSplitGroupTags, nullptr);
  ASSERT_EQ(LIST_LENGTH(pPartition->pPartitionKeys), 2);

  SNode* pTagKey = nodesListGetNode(pPartition->pPartitionKeys, 0);
  ASSERT_EQ(nodeType(pTagKey), QUERY_NODE_COLUMN);
  EXPECT_EQ(reinterpret_cast<SColumnNode*>(pTagKey)->colType,
            staticKeyType);
  EXPECT_STREQ(reinterpret_cast<SColumnNode*>(pTagKey)->colName,
               pStaticKeyName);

  SNode* pColumnKey = nodesListGetNode(
      pPartition->pPartitionKeys, 1);
  ASSERT_EQ(nodeType(pColumnKey), QUERY_NODE_COLUMN);
  EXPECT_EQ(reinterpret_cast<SColumnNode*>(pColumnKey)->colType,
            COLUMN_TYPE_COLUMN);
  EXPECT_STREQ(reinterpret_cast<SColumnNode*>(pColumnKey)->colName,
               "c2");

  pNode = findPostSplitNode(pSubplan, QUERY_NODE_LOGIC_PLAN_SCAN);
  ASSERT_NE(pNode, nullptr);
  SScanLogicNode* pScan = reinterpret_cast<SScanLogicNode*>(pNode);
  EXPECT_EQ(pScan->interpMode, INTERP_MODE_LEGACY);
  EXPECT_EQ(pScan->pGroupTags, nullptr);
  EXPECT_FALSE(pScan->groupSort);
}

static void checkMixedTagPartitionDowngrade(
    SLogicSubplan* pSubplan) {
  checkMixedPartitionDowngrade(
      pSubplan, COLUMN_TYPE_TAG, "tag1");
}

static void checkMixedTbnamePartitionDowngrade(
    SLogicSubplan* pSubplan) {
  checkMixedPartitionDowngrade(
      pSubplan, COLUMN_TYPE_TBNAME, "tbname");
}

TEST_F(PlanBasicTest, interpMixedPartitionDowngradeRestoresGrouping) {
  useDb("root", "test");

  runWithPostSplitHooks(
      "SELECT tag1, c2, INTERP(c1) FROM st1 "
      "PARTITION BY tag1, c2 "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)",
      rejectPostSplitMultiGroupProducer,
      checkMixedTagPartitionDowngrade);

  runWithPostSplitHooks(
      "SELECT TBNAME, c2, INTERP(c1) FROM st1 "
      "PARTITION BY TBNAME, c2 "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)",
      rejectPostSplitMultiGroupProducer,
      checkMixedTbnamePartitionDowngrade);
}

static void checkSortForGroupKeepsMixedKeys(SLogicSubplan* pSubplan) {
  // PartitionCols turns the Partition into a calcGroupId Sort under
  // sort_for_group(), so the interp split must never start: a destroyed
  // Partition takes the rollback state with it and would strand the tag in
  // the scan group tags while the Sort groups by the column alone.
  EXPECT_EQ(findPostSplitNode(pSubplan, QUERY_NODE_LOGIC_PLAN_PARTITION),
            nullptr);

  SLogicNode* pNode = findPostSplitNode(
      pSubplan, QUERY_NODE_LOGIC_PLAN_INTERP_FUNC);
  ASSERT_NE(pNode, nullptr);
  EXPECT_EQ(reinterpret_cast<SInterpFuncLogicNode*>(pNode)->interpMode,
            INTERP_MODE_LEGACY);

  pNode = findPostSplitNode(pSubplan, QUERY_NODE_LOGIC_PLAN_SORT);
  ASSERT_NE(pNode, nullptr);
  SSortLogicNode* pSort = reinterpret_cast<SSortLogicNode*>(pNode);
  ASSERT_EQ(LIST_LENGTH(pSort->pSortKeys), 2);

  const char* pExpected[] = {"tag1", "c2"};
  int32_t     index = 0;
  SNode*      pKey = nullptr;
  FOREACH(pKey, pSort->pSortKeys) {
    SNode* pExpr = reinterpret_cast<SOrderByExprNode*>(pKey)->pExpr;
    ASSERT_EQ(nodeType(pExpr), QUERY_NODE_COLUMN);
    EXPECT_STREQ(reinterpret_cast<SColumnNode*>(pExpr)->colName,
                 pExpected[index++]);
  }

  pNode = findPostSplitNode(pSubplan, QUERY_NODE_LOGIC_PLAN_SCAN);
  ASSERT_NE(pNode, nullptr);
  SScanLogicNode* pScan = reinterpret_cast<SScanLogicNode*>(pNode);
  EXPECT_EQ(pScan->pGroupTags, nullptr);
  EXPECT_FALSE(pScan->groupSort);
  EXPECT_EQ(pScan->interpMode, INTERP_MODE_LEGACY);
}

TEST_F(PlanBasicTest, interpMixedPartitionSkipsSplitForSortForGroup) {
  useDb("root", "test");

  runWithPostSplitHooks(
      "SELECT /*+ sort_for_group() */ tag1, c2, INTERP(c1) FROM st1 "
      "PARTITION BY tag1, c2 "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)",
      nullptr, checkSortForGroupKeepsMixedKeys);
}

TEST_F(PlanBasicTest, interpBatchModeSelection) {
  useDb("root", "test");
  auto expectLegacy = [this]() {
    EXPECT_GE(countPhysiPlanText("\"InterpMode\":\"0\""), 2);
    EXPECT_EQ(0, countPhysiPlanText("\"InterpMode\":\"1\""));
    EXPECT_EQ(0, countPhysiPlanText("\"InterpMode\":\"2\""));
    EXPECT_EQ(0, countPhysiPlanText("\"InterpMode\":\"3\""));
  };
  auto expectMainFirst = [this]() {
    EXPECT_GE(countPhysiPlanText("\"InterpMode\":\"1\""), 2);
    EXPECT_EQ(0, countPhysiPlanText("\"InterpMode\":\"2\""));
    EXPECT_EQ(0, countPhysiPlanText("\"InterpMode\":\"3\""));
  };
  auto expectGroupFirst = [this]() {
    EXPECT_TRUE(findPlanNode("TableScan"));
    EXPECT_GE(countPostSplitPlanText("\"InterpMode\":\"3\""), 2);
    EXPECT_EQ(0, countPostSplitPlanText("\"InterpMode\":\"1\""));
    EXPECT_GE(countPhysiPlanText("\"InterpMode\":\"3\""), 2);
    EXPECT_EQ(0, countPhysiPlanText("\"InterpMode\":\"1\""));
    EXPECT_EQ(0, countPhysiPlanText("\"InterpMode\":\"2\""));
  };
  auto expectMultiGroupPhase = [this, &expectLegacy](
                                   const char* scenario,
                                   bool expectFinalized) {
    SCOPED_TRACE(scenario);
    EXPECT_GE(countOptimizedPlanText("\"InterpMode\":\"2\""), 2);
    EXPECT_GE(countOptimizedPlanText("\"PhasedMode\":true"), 1);
    EXPECT_GE(countOptimizedPlanText(
                  "\"RequireMainMembership\":true"),
              1);
    if (expectFinalized) {
      EXPECT_GE(countPostSplitPlanText("\"InterpMode\":\"2\""), 2);
      EXPECT_GE(countPostSplitPlanText("\"PhasedMode\":true"), 1);
      EXPECT_GE(countPostSplitPlanText("\"DataRequired\":\"1\""), 1);
      EXPECT_GE(countPhysiPlanText("\"InterpMode\":\"2\""), 2);
      EXPECT_GE(countPhysiPlanText("\"PhasedMode\":true"), 1);
      EXPECT_GE(countPhysiPlanText("\"DataRequired\":\"1\""), 1);
    } else {
      EXPECT_EQ(0, countPostSplitPlanText("\"InterpMode\":\"2\""));
      EXPECT_EQ(0, countPostSplitPlanText("\"PhasedMode\":true"));
      expectLegacy();
    }
    EXPECT_GE(countPostSplitPlanText(
                  "\"RequireMainMembership\":true"),
              1);
    EXPECT_GE(countPhysiPlanText("\"RequireMainMembership\":true"), 1);
    EXPECT_EQ(0, countPostSplitPlanText("\"InterpMode\":\"3\""));
    EXPECT_EQ(0, countPhysiPlanText("\"InterpMode\":\"3\""));
  };

  // Batch interpolation selection must not opt a non-interp scan into the
  // phased producer protocol.
  run("SELECT c1 FROM t1");
  EXPECT_GE(countPhysiPlanText("\"InterpMode\":\"0\""), 1);
  EXPECT_EQ(0, countPhysiPlanText("\"InterpMode\":\"1\""));
  EXPECT_EQ(0, countPhysiPlanText("\"InterpMode\":\"2\""));
  EXPECT_EQ(0, countPhysiPlanText("\"InterpMode\":\"3\""));

  // MAIN_FIRST remains the semantic candidate until the final ordinary
  // TableScan selects GROUP_FIRST for both Interp and its producer.
  run("SELECT INTERP(c1) FROM t1 "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)");
  EXPECT_GE(countOptimizedPlanText("\"InterpMode\":\"1\""), 2);
  EXPECT_GE(countSplitPlanText("\"InterpMode\":\"1\""), 2);
  expectGroupFirst();

  run("SELECT INTERP(c1) FROM "
      "(SELECT ts, c1 FROM t1 WHERE c1 >= 0) "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)");
  expectGroupFirst();

  run("SELECT INTERP(c1) FROM "
      "(SELECT * FROM t1 ORDER BY ts DESC) "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)");
  expectLegacy();

  run("SELECT INTERP(c1) FROM t1 PARTITION BY c1 "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)");
  EXPECT_GE(countOptimizedPlanText("\"DataRequired\":\"1\""), 1);
  EXPECT_GE(countSplitPlanText("\"InterpMode\":\"2\""), 2);
  EXPECT_GE(countSplitPlanText("\"PhasedMode\":true"), 1);
  EXPECT_GE(countSplitPlanText("\"DataRequired\":\"1\""), 1);
  EXPECT_GE(countSplitPlanText("\"RequireMainMembership\":true"), 1);
  expectMultiGroupPhase("column partition", true);

  // Independent tag and column keys split into outer scan groups and inner
  // Partition groups.
  run("SELECT tag1, c2, INTERP(c1) FROM st1 "
      "PARTITION BY tag1, c2 "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)");
  EXPECT_GE(countOptimizedPlanText("\"GroupTags\":["), 1);
  EXPECT_GE(countPhysiPlanText("\"GroupSort\":true"), 1);
  EXPECT_GE(countPhysiPlanText("\"InputWithGroupId\":true"), 1);
  EXPECT_GE(countPhysiPlanText("\"OuterGroupPhaseMode\":true"), 1);
  expectMultiGroupPhase("mixed tag and column partition", true);

  run("SELECT TBNAME, c2, INTERP(c1) FROM st1 "
      "PARTITION BY TBNAME, c2 "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)");
  EXPECT_GE(countOptimizedPlanText("\"GroupTags\":["), 1);
  EXPECT_GE(countPhysiPlanText("\"GroupSort\":true"), 1);
  EXPECT_GE(countPhysiPlanText("\"InputWithGroupId\":true"), 1);
  EXPECT_GE(countPhysiPlanText("\"OuterGroupPhaseMode\":true"), 1);
  expectMultiGroupPhase("mixed tbname and column partition", true);

  // A single expression that mixes tag and data columns cannot be split.
  run("SELECT tag1 + c2, INTERP(c1) FROM st1 "
      "PARTITION BY tag1 + c2 "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)");
  expectMultiGroupPhase("inseparable mixed partition expression", false);

  for (const char* fill : {"PREV", "NEXT", "LINEAR", "NEAR", "NULL"}) {
    SCOPED_TRACE(fill);
    run(std::string("SELECT c2, INTERP(c1) FROM st1 PARTITION BY c2 ") +
        "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') " +
        "EVERY(5s) FILL(" + fill + ")");
    EXPECT_TRUE(planNodeAppearsAbove("InterpFunc", "Partition"));
    EXPECT_TRUE(planNodeAppearsAbove("Partition", "Merge"));
    EXPECT_TRUE(planNodeAppearsAbove("Merge", "Exchange"));
    EXPECT_TRUE(exchangeSubplansContain("TableMergeScan"));
    expectMultiGroupPhase("multi-vgroup column partition", true);
  }

  // Scalar partition expressions remain owned by Partition in T3.1.
  run("SELECT c1 + 1, INTERP(c1) FROM t1 "
      "PARTITION BY c1 + 1 "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)");
  expectMultiGroupPhase("scalar expression partition", true);

  // T2.5 keeps the phase protocol across the central Merge/Exchange shape.
  run("SELECT INTERP(c1) FROM st1 "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)");
  EXPECT_GE(countSplitPlanText("\"InterpMode\":\"1\""), 2);
  EXPECT_GE(countPostSplitPlanText("\"InterpMode\":\"1\""), 2);
  EXPECT_TRUE(findPlanNode("Exchange"));
  EXPECT_GE(countPhysiPlanText("\"SingleSource\":true"), 1);
  expectMainFirst();

  // A tag partition keeps each group time-ordered across remote sources.
  run("SELECT tag1, INTERP(c1) FROM st1 PARTITION BY tag1 "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)");
  EXPECT_TRUE(findPlanNode("Exchange"));
  EXPECT_GE(countPhysiPlanText("\"SingleSource\":true"), 1);
  expectMainFirst();

  // A stable contained by one vgroup has a direct TableMergeScan producer.
  run("SELECT INTERP(c1) FROM interp_single_vg.interp_st_single "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)");
  EXPECT_TRUE(findPlanNode("TableMergeScan"));
  EXPECT_FALSE(findPlanNode("Exchange"));
  expectMainFirst();

  run("SELECT c1, INTERP(c1) FROM "
      "interp_single_vg.interp_st_single PARTITION BY c1 "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)");
  EXPECT_TRUE(findPlanNode("TableMergeScan"));
  EXPECT_FALSE(findPlanNode("Exchange"));
  expectMultiGroupPhase("single-vgroup column partition", true);

  for (const char* staticKey : {"tag1", "TBNAME"}) {
    SCOPED_TRACE(staticKey);
    run(std::string("SELECT ") + staticKey + ", c1, INTERP(c1) FROM " +
        "interp_single_vg.interp_st_single PARTITION BY " + staticKey +
        ", c1 RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') " +
        "EVERY(5s) FILL(LINEAR)");
    EXPECT_FALSE(findPlanNode("Exchange"));
    EXPECT_GE(countPhysiPlanText("\"GroupSort\":true"), 1);
    expectMultiGroupPhase("single-vgroup mixed partition", true);
  }

  // groupSort keeps an ordinary TableScan and selects GROUP_FIRST.
  run("SELECT TBNAME, INTERP(c1) FROM st1 PARTITION BY TBNAME "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)");
  expectGroupFirst();

  run("SELECT /*+ para_tables_sort() */ INTERP(c1) FROM st1 "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)");
  expectLegacy();
}

TEST_F(PlanBasicTest, interpCompositePrimaryKeyUsesRangePruning) {
  CompositePrimaryKeyMetaGuard guard;
  useDb("root", "test");

  auto expectGroupFirst = [this](const char* scenario) {
    SCOPED_TRACE(scenario);
    EXPECT_GE(countOptimizedPlanText("\"InterpMode\":\"1\""), 2);
    EXPECT_EQ(0, countOptimizedPlanText("\"InterpMode\":\"2\""));
    EXPECT_GE(countSplitPlanText("\"InterpMode\":\"1\""), 2);
    EXPECT_TRUE(findPlanNode("TableScan"));
    EXPECT_GE(countPostSplitPlanText("\"InterpMode\":\"3\""), 2);
    EXPECT_EQ(0, countPostSplitPlanText("\"InterpMode\":\"1\""));
    EXPECT_GE(countPhysiPlanText("\"InterpMode\":\"3\""), 2);
    EXPECT_EQ(0, countPhysiPlanText("\"InterpMode\":\"1\""));
    EXPECT_EQ(0, countPhysiPlanText("\"InterpMode\":\"2\""));
  };

  run("SELECT INTERP(c3) FROM t1 "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)");
  expectGroupFirst("direct table");

  run("SELECT INTERP(c3) FROM "
      "(SELECT ts, c3 FROM t1 WHERE c3 IS NOT NULL) "
      "RANGE('2017-7-14 18:00:00', '2017-7-14 19:00:00') "
      "EVERY(5s) FILL(LINEAR)");
  expectGroupFirst("project over scan");
}

TEST_F(PlanBasicTest, lastRowFuncWithoutCache) {
  useDb("root", "test");

  run("SELECT LAST_ROW(c1) FROM t1");

  run("SELECT LAST_ROW(*) FROM t1");

  run("SELECT LAST_ROW(c1, c2) FROM t1");

  run("SELECT LAST_ROW(c1), c2 FROM t1");

  run("SELECT LAST_ROW(c1) FROM st1");

  run("SELECT LAST_ROW(c1) FROM st1 PARTITION BY TBNAME");

  run("SELECT LAST_ROW(c1), SUM(c3) FROM t1");
}

TEST_F(PlanBasicTest, timeLineFunc) {
  useDb("root", "test");

  run("SELECT CSUM(c1) FROM t1");

  run("SELECT CSUM(c1) FROM st1");

  run("SELECT TWA(c1) FROM t1");

  run("SELECT TWA(c1) FROM st1");
}

TEST_F(PlanBasicTest, multiResFunc) {
  useDb("root", "test");

  run("SELECT LAST(*) FROM t1");

  run("SELECT LAST(c1 + 10, c2) FROM st1");
}

TEST_F(PlanBasicTest, sampleFunc) {
  useDb("root", "test");

  run("SELECT SAMPLE(c1, 10) FROM t1");

  run("SELECT SAMPLE(c1, 10) FROM st1");

  run("SELECT SAMPLE(c1, 10) FROM st1 PARTITION BY TBNAME");
}

TEST_F(PlanBasicTest, pseudoColumn) {
  useDb("root", "test");

  run("SELECT _QSTART, _QEND, _QDURATION FROM t1");

  run("SELECT _QSTART, _QEND, _QDURATION FROM t1 WHERE ts BETWEEN '2017-7-14 18:00:00' AND '2017-7-14 19:00:00'");

  run("SELECT _QSTART, _QEND, _QDURATION, _WSTART, _WEND, _WDURATION, COUNT(*) FROM t1 "
      "WHERE ts BETWEEN '2017-7-14 18:00:00' AND '2017-7-14 19:00:00' INTERVAL(10S)");

  run("SELECT _TAGS, * FROM st1s1");
}


TEST_F(PlanBasicTest, indefiniteRowsFunc) {
  useDb("root", "test");

  run("SELECT DIFF(c1) FROM t1");

  run("SELECT DIFF(c1), c2 FROM t1");

  run("SELECT DIFF(c1), DIFF(c3), ts FROM t1");

  run("SELECT _rowts, lag(c1, 1) FROM t1 ORDER BY ts");

  run("SELECT TBNAME, _rowts, lag(c1, 1, -1) FROM st1 PARTITION BY TBNAME ORDER BY TBNAME, ts");
  ASSERT_TRUE(aggOutputsMatchFuncs());
}

TEST_F(PlanBasicTest, withoutFrom) {
  useDb("root", "test");

  run("SELECT 1");
}

TEST(PlanRuntimeRouteTest, ReplacesOnlyMatchingProducerRoutes) {
  SExchangePhysiNode* pExchange = makePlanNode<SExchangePhysiNode>(QUERY_NODE_PHYSICAL_PLAN_EXCHANGE);
  ASSERT_NE(nullptr, pExchange);
  pExchange->srcStartGroupId = 7;
  pExchange->srcEndGroupId = 7;

  SSubplan subplan = {};
  subplan.id.queryId = 1;
  subplan.pNode = &pExchange->node;

  SDownstreamSourceNode staticSource = {};
  staticSource.type = QUERY_NODE_DOWNSTREAM_SOURCE;
  staticSource.clientId = 10;
  staticSource.taskId = 100;
  staticSource.addr.nodeId = 1;
  SDownstreamSourceNode oldProducerSource = {};
  oldProducerSource.type = QUERY_NODE_DOWNSTREAM_SOURCE;
  oldProducerSource.clientId = 20;
  oldProducerSource.taskId = 200;
  oldProducerSource.addr.nodeId = 2;
  oldProducerSource.outputShardId = 1;
  oldProducerSource.outputShardVersion = 1;
  SDownstreamSourceNode otherProducerSource = {};
  otherProducerSource.type = QUERY_NODE_DOWNSTREAM_SOURCE;
  otherProducerSource.clientId = 30;
  otherProducerSource.taskId = 300;
  otherProducerSource.addr.nodeId = 3;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qSetSubplanExecutionNode(&subplan, 7, &staticSource));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qSetSubplanExecutionNode(&subplan, 7, &oldProducerSource));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qSetSubplanExecutionNode(&subplan, 7, &otherProducerSource));

  SArray* pReplacement = taosArrayInit(2, sizeof(SDownstreamSourceNode));
  ASSERT_NE(nullptr, pReplacement);
  SDownstreamSourceNode newShardOne = oldProducerSource;
  newShardOne.addr.nodeId = 4;
  newShardOne.outputShardId = 11;
  newShardOne.outputShardVersion = 2;
  SDownstreamSourceNode newShardTwo = newShardOne;
  newShardTwo.outputShardId = 12;
  ASSERT_NE(nullptr, taosArrayPush(pReplacement, &newShardOne));
  ASSERT_NE(nullptr, taosArrayPush(pReplacement, &newShardTwo));

  bool replaced = false;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qReplaceSubplanExecutionNodeForTask(&subplan, 7, oldProducerSource.clientId, oldProducerSource.taskId,
                                                 pReplacement, &replaced));
  ASSERT_TRUE(replaced);
  ASSERT_EQ(4, LIST_LENGTH(pExchange->pSrcEndPoints));

  int32_t staticCount = 0;
  int32_t otherProducerCount = 0;
  int32_t replacementCount = 0;
  SNode*  pNode = nullptr;
  FOREACH(pNode, pExchange->pSrcEndPoints) {
    const auto* pSource = reinterpret_cast<const SDownstreamSourceNode*>(pNode);
    if (pSource->clientId == staticSource.clientId && pSource->taskId == staticSource.taskId) {
      ++staticCount;
    } else if (pSource->clientId == otherProducerSource.clientId && pSource->taskId == otherProducerSource.taskId) {
      ++otherProducerCount;
    } else if (pSource->clientId == oldProducerSource.clientId && pSource->taskId == oldProducerSource.taskId) {
      ASSERT_EQ(2, pSource->outputShardVersion);
      ASSERT_TRUE(pSource->outputShardId == 11 || pSource->outputShardId == 12);
      ++replacementCount;
    }
  }
  EXPECT_EQ(1, staticCount);
  EXPECT_EQ(1, otherProducerCount);
  EXPECT_EQ(2, replacementCount);
  ASSERT_NE(nullptr, pExchange->childrenVgIds);
  EXPECT_EQ(3, taosArrayGetSize(pExchange->childrenVgIds));

  taosArrayDestroy(pReplacement);
  nodesDestroyNode(reinterpret_cast<SNode*>(pExchange));
}

TEST(PlanUtilTest, ColumnRewriteFailureClearsExistingOutputs) {
  for (bool useList : {false, true}) {
    SCOPED_TRACE(useList);
    auto* column = makePlanColumn("tag1");
    ASSERT_NE(column, nullptr);
    column->colType = COLUMN_TYPE_TAG;
    SNode* node = reinterpret_cast<SNode*>(column);
    SNodeList* inputs = nullptr;
    ASSERT_EQ(nodesListMakeStrictAppend(&inputs, node), 0);
    std::unique_ptr<SNodeList, void (*)(SNodeList*)> inputGuard(
        inputs, nodesDestroyList);
    SNodeList* output = nullptr;
    ASSERT_EQ(createColumnByRewriteExpr(node, &output), 0);
    ASSERT_EQ(LIST_LENGTH(output), 1);

    int32_t code = TSDB_CODE_SUCCESS;
    {
      Stub stub;
      stub.set(nodesCloneNode, failColumnClone);
      code = useList ? createColumnByRewriteExprs(inputs, &output) :
                      createColumnByRewriteExpr(node, &output);
    }
    EXPECT_EQ(code, TSDB_CODE_OUT_OF_MEMORY);
    EXPECT_EQ(output, nullptr);
  }
}

TEST(PlanUtilTest, ColumnRewriteAppendFailureClearsExistingOutputs) {
  for (ENodeType type : {QUERY_NODE_COLUMN, QUERY_NODE_VALUE}) {
    SCOPED_TRACE(type);
    for (bool useList : {false, true}) {
      SCOPED_TRACE(useList);
      SNode* node = makePlanNode<SNode>(type);
      ASSERT_NE(node, nullptr);
      SNodeList* inputs = nullptr;
      ASSERT_EQ(nodesListMakeStrictAppend(&inputs, node), 0);
      std::unique_ptr<SNodeList, void (*)(SNodeList*)> inputGuard(
          inputs, nodesDestroyList);
      SNodeList* output = nullptr;
      ASSERT_EQ(createColumnByRewriteExpr(node, &output), 0);
      ASSERT_EQ(LIST_LENGTH(output), 1);

      nodesTestSetStrictAppendFailOnce();
      int32_t code = useList ? createColumnByRewriteExprs(inputs, &output) :
                              createColumnByRewriteExpr(node, &output);
      EXPECT_EQ(code, TSDB_CODE_OUT_OF_MEMORY);
      EXPECT_EQ(output, nullptr);
      nodesDestroyList(output);
    }
  }
}

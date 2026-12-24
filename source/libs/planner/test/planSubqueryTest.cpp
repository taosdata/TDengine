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
#include "planner.h"
#include "filter.h"
#include "scalar.h"
#include "executor.h"
#include "ttime.h"
#include "tglobal.h"
#include "os.h"
#include "mockCatalogService.h"
#include "influxql.h"

using namespace std;

class PlanSubqeuryTest : public PlannerTestBase {};

TEST_F(PlanSubqeuryTest, StreamScalarSubqueryMarksThreeVgroupResultExchange) {
  useDb("root", "stream_streamdb");
  const char* db = "subquery_lookup";
  g_mockCatalogService->createDatabase(db);
  g_mockCatalogService->createTableBuilder(db, "filters", TSDB_SUPER_TABLE, 2, 1)
      .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
      .addColumn("cutoff", TSDB_DATA_TYPE_INT)
      .addTag("part", TSDB_DATA_TYPE_INT)
      .done();
  for (int vg : {2, 3, 4}) {
    g_mockCatalogService->createSubTable(db, "filters", "f" + to_string(vg), vg);
  }
  runCreateStream(
      "create stream stream_streamdb.s_fetch interval(1d) sliding(1d) "
      "from stream_triggerdb.st1 partition by tbname, tag1 into stream_outdb.stream_out as "
      "select _twstart as ts, sum(c1) as total from %%tbname where ts >= _twstart and ts < _twend "
      "and c1 > (select cutoff from subquery_lookup.filters where cutoff = %%2)",
      [](const SQueryPlan& plan, const SArray*) {
        ASSERT_EQ(1, LIST_LENGTH(plan.pChildren));
        auto* subquery = reinterpret_cast<const SQueryPlan*>(nodesListGetNode(plan.pChildren, 0));
        ASSERT_GE(LIST_LENGTH(subquery->pSubplans), 2);
        auto* roots = reinterpret_cast<const SNodeListNode*>(nodesListGetNode(subquery->pSubplans, 0));
        ASSERT_EQ(1, LIST_LENGTH(roots->pNodeList));
        auto* root = reinterpret_cast<const SSubplan*>(nodesListGetNode(roots->pNodeList, 0));
        EXPECT_EQ(0, root->level);
        EXPECT_TRUE(root->streamSubquery);
        EXPECT_TRUE(root->streamScalarSubquery);
        ASSERT_NE(nullptr, root->pNode);
        ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_EXCHANGE, nodeType(root->pNode));
        EXPECT_FALSE(reinterpret_cast<const SExchangePhysiNode*>(root->pNode)->seqRecvData);
        EXPECT_EQ(3, LIST_LENGTH(root->pChildren));
      });
}

TEST_F(PlanSubqeuryTest, joinFieldWalkPreservesFirstDependencyError) {
  SJoinLogicNode join = {};
  join.node.type = QUERY_NODE_LOGIC_PLAN_JOIN;
  SNode first = {};
  SNode second = {};
  first.type = second.type = QUERY_NODE_REMOTE_VALUE;
  join.pColOnCond = &first;
  join.pTagOnCond = &second;

  struct WalkState {
    SNode* failingField;
    int32_t code;
    int visits;
  } state = {&first, 0, 0};
  planWalkLogicExprFields(&join.node, [](SNode* field, void* param) {
    auto* state = static_cast<WalkState*>(param);
    ++state->visits;
    // Model a failed dependency append followed by a field whose dependency already exists.
    state->code = (field == state->failingField) ? TSDB_CODE_OUT_OF_MEMORY : TSDB_CODE_SUCCESS;
    return state->code ? DEAL_RES_END : DEAL_RES_IGNORE_CHILD;
  }, &state);
  EXPECT_EQ(state.code, TSDB_CODE_OUT_OF_MEMORY);
  EXPECT_EQ(state.visits, 1);
}

static EDealRes findCorrelatedCall(SNode* pNode, void* pContext) {
  if (QUERY_NODE_CORRELATED_SUBQUERY == nodeType(pNode)) {
    *(const SCorrelatedSubqueryNode**)pContext = (const SCorrelatedSubqueryNode*)pNode;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

static EDealRes findCorrelationParam(SNode* pNode, void* pContext) {
  if (QUERY_NODE_CORRELATION_PARAM == nodeType(pNode)) {
    *(const SCorrelationParamNode**)pContext = (const SCorrelationParamNode*)pNode;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

struct BoundTimeParam {
  int64_t value;
  int32_t code;
};

static EDealRes bindTimeRangeParam(SNode** ppNode, void* pContext) {
  if (QUERY_NODE_CORRELATION_PARAM != nodeType(*ppNode)) {
    return DEAL_RES_CONTINUE;
  }
  BoundTimeParam* pBound = (BoundTimeParam*)pContext;
  SNode* pValue = nullptr;
  pBound->code = nodesMakeValueNodeFromTimestamp(pBound->value, &pValue);
  if (TSDB_CODE_SUCCESS != pBound->code) {
    return DEAL_RES_ERROR;
  }
  ((SValueNode*)pValue)->node.resType = ((SExprNode*)*ppNode)->resType;
  nodesDestroyNode(*ppNode);
  *ppNode = pValue;
  return DEAL_RES_IGNORE_CHILD;
}

static EDealRes findTimestampValue(SNode* pNode, void* pContext) {
  if (QUERY_NODE_VALUE == nodeType(pNode) &&
      TSDB_DATA_TYPE_TIMESTAMP == ((SValueNode*)pNode)->node.resType.type) {
    *(const SValueNode**)pContext = (const SValueNode*)pNode;
    return DEAL_RES_END;
  }
  return DEAL_RES_CONTINUE;
}

static EDealRes countCorrelatedCall(SNode* pNode, void* pContext) {
  if (QUERY_NODE_CORRELATED_SUBQUERY == nodeType(pNode)) {
    ++*(int32_t*)pContext;
    return DEAL_RES_IGNORE_CHILD;
  }
  return DEAL_RES_CONTINUE;
}

static void countProjectCallsInTree(const SPhysiNode* pNode, int32_t* pCount) {
  if (NULL == pNode) {
    return;
  }
  if (QUERY_NODE_PHYSICAL_PLAN_PROJECT == nodeType((const SNode*)pNode)) {
    nodesWalkExprs(((const SProjectPhysiNode*)pNode)->pProjections, countCorrelatedCall, pCount);
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    countProjectCallsInTree((const SPhysiNode*)pChild, pCount);
  }
}

static int32_t countProjectCallsInPlan(const SQueryPlan* pPlan) {
  int32_t count = 0;
  SNode*  pLevel = NULL;
  FOREACH(pLevel, pPlan->pSubplans) {
    SNode* pSubplan = NULL;
    FOREACH(pSubplan, ((SNodeListNode*)pLevel)->pNodeList) {
      countProjectCallsInTree(((const SSubplan*)pSubplan)->pNode, &count);
    }
  }
  SNode* pChildPlan = NULL;
  FOREACH(pChildPlan, pPlan->pChildren) {
    count += countProjectCallsInPlan((const SQueryPlan*)pChildPlan);
  }
  return count;
}

static const SProjectPhysiNode* findProjectWithCorrelationParamInTree(const SPhysiNode* pNode) {
  if (NULL == pNode) {
    return NULL;
  }
  if (QUERY_NODE_PHYSICAL_PLAN_PROJECT == nodeType((const SNode*)pNode)) {
    const SProjectPhysiNode* pProject = (const SProjectPhysiNode*)pNode;
    const SCorrelationParamNode* pParam = NULL;
    nodesWalkExprs(pProject->pProjections, findCorrelationParam, &pParam);
    if (NULL != pParam) {
      return pProject;
    }
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    const SProjectPhysiNode* pFound = findProjectWithCorrelationParamInTree((const SPhysiNode*)pChild);
    if (NULL != pFound) {
      return pFound;
    }
  }
  return NULL;
}

static const SProjectPhysiNode* findProjectWithCorrelationParamInPlan(const SQueryPlan* pPlan) {
  SNode* pLevel = NULL;
  FOREACH(pLevel, pPlan->pSubplans) {
    SNode* pSubplan = NULL;
    FOREACH(pSubplan, ((SNodeListNode*)pLevel)->pNodeList) {
      const SProjectPhysiNode* pFound = findProjectWithCorrelationParamInTree(((SSubplan*)pSubplan)->pNode);
      if (NULL != pFound) {
        return pFound;
      }
    }
  }
  return NULL;
}

static const SPhysiNode* findPhysiNodeInTree(const SPhysiNode* pNode, ENodeType type) {
  if (NULL == pNode) {
    return NULL;
  }
  if (type == nodeType((const SNode*)pNode)) {
    return pNode;
  }
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    const SPhysiNode* pFound = findPhysiNodeInTree((const SPhysiNode*)pChild, type);
    if (NULL != pFound) {
      return pFound;
    }
  }
  return NULL;
}

static const SPhysiNode* findPhysiNodeInPlan(const SQueryPlan* pPlan, ENodeType type) {
  SNode* pLevel = NULL;
  FOREACH(pLevel, pPlan->pSubplans) {
    SNode* pSubplan = NULL;
    FOREACH(pSubplan, ((SNodeListNode*)pLevel)->pNodeList) {
      const SPhysiNode* pFound = findPhysiNodeInTree(((SSubplan*)pSubplan)->pNode, type);
      if (NULL != pFound) {
        return pFound;
      }
    }
  }
  return NULL;
}

TEST_F(PlanSubqeuryTest, binaryLiteralFederatedFiltersStayLocal) {
#ifndef TD_ENTERPRISE
  GTEST_SKIP() << "External tables require the enterprise SQL parser";
#else
  struct FederatedQueryGuard {
    bool previous = tsFederatedQueryEnable;
    ~FederatedQueryGuard() { tsFederatedQueryEnable = previous; }
  } guard;
  tsFederatedQueryEnable = true;
  useDb("root", "test");
  g_mockCatalogService->createExtSource("binary_remote", EXT_SOURCE_MYSQL, "127.0.0.1", 1, "user", "db");
  g_mockCatalogService->createExtTable("binary_remote", "db", "", "metrics", {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "timestamp"},
      {"v", TSDB_DATA_TYPE_BIGINT, false, true, false, "bigint"}});

  for (const auto& test : {
           std::make_pair("v = X'07'", false),
           std::make_pair("v = X'07' + 0 AND v > 100", true),
           std::make_pair("v = LENGTH(X'0102') AND v > 100", true),
           std::make_pair("v IN (1, X'07') AND v > 100", true),
           std::make_pair("v = X'07' OR v > 100", false)}) {
    SCOPED_TRACE(test.first);
    runFullPlan(std::string("SELECT v FROM binary_remote.db.metrics WHERE ") + test.first,
                [&](const SQueryPlan* plan) {
      auto* scan = (const SFederatedScanPhysiNode*)findPhysiNodeInPlan(
          plan, QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN);
      ASSERT_NE(nullptr, scan);
      ASSERT_NE(nullptr, scan->node.pConditions);
      EXPECT_TRUE(nodesExprHasBinaryLiteral(scan->node.pConditions));
      ASSERT_NE(nullptr, scan->pRemotePlan);
      char* text = nullptr;
      ASSERT_EQ(TSDB_CODE_SUCCESS,
                nodesRemotePlanToSQL((const SLogicNode*)scan->pRemotePlan, EXT_SOURCE_MYSQL, nullptr, &text));
      ASSERT_NE(nullptr, text);
      std::string remote(text);
      taosMemoryFree(text);
      EXPECT_EQ(test.second, remote.find("100") != std::string::npos) << remote;
      EXPECT_EQ(std::string::npos, remote.find(" = 7")) << remote;
      EXPECT_EQ(std::string::npos, remote.find(" = 2")) << remote;
    });
  }

  {
    for (const auto& test : {std::make_pair("binary_vms", TSDB_TIME_PRECISION_MILLI),
                             std::make_pair("binary_vus", TSDB_TIME_PRECISION_MICRO)}) {
      SCOPED_TRACE(test.first);
      g_mockCatalogService->createDatabase(test.first, false, 0, test.second);
      g_mockCatalogService->createTableBuilder(test.first, "source_metrics", TSDB_NORMAL_TABLE, 2)
          .setPrecision(test.second)
          .setVgid(1)
          .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
          .addColumn("v", TSDB_DATA_TYPE_BIGINT)
          .done();
      g_mockCatalogService->createTableBuilder(test.first, "vmetrics", TSDB_VIRTUAL_NORMAL_TABLE, 2)
          .setPrecision(test.second)
          .setVgid(1)
          .addColumn("ts", TSDB_DATA_TYPE_TIMESTAMP)
          .addColumn("v", TSDB_DATA_TYPE_BIGINT)
          .done();
      SColRef ref = {};
      ref.id = 2;
      ref.hasRef = true;
      strcpy(ref.refDbName, test.first);
      strcpy(ref.refTableName, "source_metrics");
      strcpy(ref.refColName, "v");
      g_mockCatalogService->setTableRefs(test.first, "vmetrics", {ref}, {});
      useDb("root", test.first);
      for (const char* predicate : {"ts >= X'07'", "ts >= X'07' + 0"}) {
        SCOPED_TRACE(predicate);
        runFullPlan(std::string("SELECT v FROM vmetrics WHERE ") + predicate, [](const SQueryPlan* plan) {
          auto* virtualScan = (const SVirtualScanPhysiNode*)findPhysiNodeInPlan(
              plan, QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN);
          ASSERT_NE(nullptr, virtualScan);
          ASSERT_NE(nullptr, virtualScan->scan.node.pConditions);
          EXPECT_TRUE(nodesExprHasBinaryLiteral(virtualScan->scan.node.pConditions));
        });
      }
    }
  }

  useDb("root", "test");
  for (const char* sql : {
           "SELECT v + X'07' FROM binary_remote.db.metrics WHERE v > 100",
           "SELECT v FROM (SELECT v FROM binary_remote.db.metrics WHERE v = X'07') a",
           "SELECT t.c1 FROM t1 t JOIN binary_remote.db.metrics e ON t.ts = e.ts "
           "WHERE e.v = X'07' AND e.v > 100"}) {
    SCOPED_TRACE(sql);
    runFullPlan(sql, [sql](const SQueryPlan* plan) {
      auto* scan = (const SFederatedScanPhysiNode*)findPhysiNodeInPlan(
          plan, QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN);
      ASSERT_NE(nullptr, scan);
      char* text = nullptr;
      ASSERT_EQ(TSDB_CODE_SUCCESS,
                nodesRemotePlanToSQL((const SLogicNode*)scan->pRemotePlan, EXT_SOURCE_MYSQL, nullptr, &text));
      ASSERT_NE(nullptr, text);
      std::string remote(text);
      taosMemoryFree(text);
      if (std::string(sql).find(" JOIN ") != std::string::npos) {
        EXPECT_NE(std::string::npos, remote.find("100")) << remote;
      }
      EXPECT_EQ(std::string::npos, remote.find(" = 7")) << remote;
      EXPECT_EQ(std::string::npos, remote.find(" + 7")) << remote;
    });
  }

  runFullPlan("SELECT EXISTS (SELECT v FROM binary_remote.db.metrics "
              "WHERE v = X'07' AND v > 100) FROM t1",
              [](const SQueryPlan* plan) {
    ASSERT_EQ(1, LIST_LENGTH(plan->pChildren));
    const auto* child = (const SQueryPlan*)nodesListGetNode(plan->pChildren, 0);
    auto* scan = (const SFederatedScanPhysiNode*)findPhysiNodeInPlan(
        child, QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN);
    ASSERT_NE(nullptr, scan);
    ASSERT_NE(nullptr, scan->node.pConditions);
    EXPECT_TRUE(nodesExprHasBinaryLiteral(scan->node.pConditions));
    char* text = nullptr;
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              nodesRemotePlanToSQL((const SLogicNode*)scan->pRemotePlan, EXT_SOURCE_MYSQL, nullptr, &text));
    ASSERT_NE(nullptr, text);
    std::string remote(text);
    taosMemoryFree(text);
    EXPECT_NE(std::string::npos, remote.find("100")) << remote;
    EXPECT_EQ(std::string::npos, remote.find(" = 7")) << remote;
  });

  g_mockCatalogService->createExtSource("binary_influx", EXT_SOURCE_INFLUXDB, "127.0.0.1", 1, "user", "db", "",
                                        R"({"version":"1.8"})");
  g_mockCatalogService->createExtTable("binary_influx", "", "", "metrics", {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "Timestamp"},
      {"v", TSDB_DATA_TYPE_BIGINT, false, true, false, "Int64"}});
  for (const auto& test : {
           std::make_pair("v = X'07' AND v > 100", true),
           std::make_pair("v = LENGTH(X'0102') OR v > 100", false)}) {
    SCOPED_TRACE(test.first);
    runFullPlan(std::string("SELECT v FROM binary_influx.metrics WHERE ") + test.first,
                [&](const SQueryPlan* plan) {
      auto* scan = (const SFederatedScanPhysiNode*)findPhysiNodeInPlan(
          plan, QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN);
      ASSERT_NE(nullptr, scan);
      ASSERT_NE(nullptr, scan->node.pConditions);
      EXPECT_TRUE(nodesExprHasBinaryLiteral(scan->node.pConditions));
      SInfluxQLRender* render = nullptr;
      ASSERT_EQ(TSDB_CODE_SUCCESS, nodesRemotePlanToInfluxQL((const SLogicNode*)scan->pRemotePlan, &render));
      ASSERT_NE(nullptr, render);
      std::string where = render->pWhere ? render->pWhere : "";
      nodesDestroyInfluxQLRender(render);
      EXPECT_EQ(test.second, where.find("100") != std::string::npos) << where;
      EXPECT_EQ(std::string::npos, where.find(" = 7")) << where;
      EXPECT_EQ(std::string::npos, where.find(" = 2")) << where;
    });
  }
#endif
}

static int32_t countPhysiNodesInTree(const SPhysiNode* pNode, ENodeType type) {
  if (NULL == pNode) {
    return 0;
  }
  int32_t count = type == nodeType((const SNode*)pNode);
  SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) {
    count += countPhysiNodesInTree((const SPhysiNode*)pChild, type);
  }
  return count;
}

static int32_t countPhysiNodesInPlan(const SQueryPlan* pPlan, ENodeType type) {
  int32_t count = 0;
  SNode*  pLevel = NULL;
  FOREACH(pLevel, pPlan->pSubplans) {
    SNode* pSubplan = NULL;
    FOREACH(pSubplan, ((SNodeListNode*)pLevel)->pNodeList) {
      count += countPhysiNodesInTree(((SSubplan*)pSubplan)->pNode, type);
    }
  }
  return count;
}

TEST_F(PlanSubqeuryTest, basic) {
  useDb("root", "test");

  run("SELECT * FROM (SELECT * FROM t1)");

  run("SELECT LAST(c1) FROM (SELECT * FROM t1)");

  run("SELECT c1 FROM (SELECT TODAY() AS c1 FROM t1)");

  run("SELECT NOW() FROM t1");

  run("SELECT NOW() FROM (SELECT * FROM t1)");

  run("SELECT * FROM (SELECT NOW() FROM t1)");

  run("SELECT NOW() FROM (SELECT * FROM t1) ORDER BY ts");

  run("SELECT * FROM (SELECT AVG(c1) a FROM st1 INTERVAL(10s)) WHERE a > 1");
}

TEST_F(PlanSubqeuryTest, emptyExpressionSubqueriesHaveNoChildPlan) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT c1 FROM t1 WHERE 1 = 0), "
              "c1 NOT IN (SELECT c1 FROM t1 LIMIT 0), "
              "EXISTS (SELECT c1 FROM t1 WHERE 1 = 0), "
              "c1 < ALL (SELECT c1 FROM t1 WHERE 1 = 0) FROM t1",
              [](const SQueryPlan* pPlan) {
                EXPECT_EQ(0, LIST_LENGTH(pPlan->pChildren));
                EXPECT_EQ(0, LIST_LENGTH(pPlan->pCorrelationTemplates));
                EXPECT_EQ(1, countPhysiNodesInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN));
              });
  runFullPlan("SELECT (SELECT c1 FROM t1 WHERE c1 IN "
              "(SELECT c1 FROM t1 WHERE 1 = 0)) FROM t1",
              [](const SQueryPlan* pPlan) {
                EXPECT_EQ(0, LIST_LENGTH(pPlan->pChildren));
                EXPECT_EQ(1, countPhysiNodesInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN));
              });
}

TEST_F(PlanSubqeuryTest, emptySubqueriesKeepOnlyLiveChildPlans) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT c1 FROM t1 WHERE 1 = 0), "
              "(SELECT MAX(c1) FROM t1) FROM t1",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pChildren));
                const auto* pChild = (const SQueryPlan*)nodesListGetNode(pPlan->pChildren, 0);
                EXPECT_EQ(0, LIST_LENGTH(pChild->pChildren));
                EXPECT_EQ(0, LIST_LENGTH(pPlan->pCorrelationTemplates));
              });
  runFullPlan("SELECT (SELECT c1 FROM t1 WHERE "
              "c1 > (SELECT c1 FROM t1 WHERE 1 = 0) OR c1 > 0 LIMIT 1), "
              "(SELECT MAX(c1) FROM t1) FROM t1",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(2, LIST_LENGTH(pPlan->pChildren));
                SNode* pChild = nullptr;
                FOREACH(pChild, pPlan->pChildren) {
                  EXPECT_EQ(0, LIST_LENGTH(((const SQueryPlan*)pChild)->pChildren));
                }
              });
}

TEST_F(PlanSubqeuryTest, emptySubqueriesPreserveCorrelatedTemplate) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT c1 FROM t1 WHERE 1 = 0), "
              "(SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1), "
              "(SELECT MAX(c1) FROM t1) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pChildren));
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const auto* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                EXPECT_EQ(0, pTemplate->templateId);
                const auto* pProject =
                    (const SProjectPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_PROJECT);
                ASSERT_NE(nullptr, pProject);
                const SCorrelatedSubqueryNode* pCall = nullptr;
                nodesWalkExprs(pProject->pProjections, findCorrelatedCall, &pCall);
                ASSERT_NE(nullptr, pCall);
                EXPECT_EQ(pTemplate->templateId, pCall->templateId);
                SNode* pDecoded = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pTemplate->pPlan, pTemplate->planLen, &pDecoded));
                std::unique_ptr<SNode, void (*)(SNode*)> decoded(pDecoded, nodesDestroyNode);
                EXPECT_EQ(0, LIST_LENGTH(((const SQueryPlan*)decoded.get())->pChildren));
              });
}

TEST_F(PlanSubqeuryTest, correlatedScalarTemplate) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_NE(nullptr, pPlan);
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                EXPECT_EQ(0, LIST_LENGTH(pPlan->pChildren));
                const SCorrelationTemplateNode* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pTemplate);
                EXPECT_GT(pTemplate->scopeId, 0);
                EXPECT_GT(pTemplate->planLen, 0);
                SNode* pDecoded = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pTemplate->pPlan, pTemplate->planLen, &pDecoded));
                std::unique_ptr<SNode, void (*)(SNode*)> decoded(pDecoded, nodesDestroyNode);
                const SQueryPlan* pInner = (const SQueryPlan*)decoded.get();
                EXPECT_GT(pInner->numOfSubplans, 0);
                EXPECT_EQ(0, LIST_LENGTH(pInner->pChildren));

                const SNodeListNode* pOuterLevel = (const SNodeListNode*)nodesListGetNode(pPlan->pSubplans, 0);
                ASSERT_NE(nullptr, pOuterLevel);
                const SSubplan* pOuterSubplan = (const SSubplan*)nodesListGetNode(pOuterLevel->pNodeList, 0);
                ASSERT_NE(nullptr, pOuterSubplan);
                ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_PROJECT, nodeType((SNode*)pOuterSubplan->pNode));
                const SProjectPhysiNode* pProject = (const SProjectPhysiNode*)pOuterSubplan->pNode;
                const SCorrelatedSubqueryNode* pCall = nullptr;
                nodesWalkExprs(pProject->pProjections, findCorrelatedCall, &pCall);
                ASSERT_NE(nullptr, pCall);
                ASSERT_EQ(1, LIST_LENGTH(pCall->pParamBindings));
                const SCorrelationParamBindingNode* pBinding =
                    (const SCorrelationParamBindingNode*)nodesListGetNode(pCall->pParamBindings, 0);
                ASSERT_NE(nullptr, pBinding);
                ASSERT_EQ(CORRELATION_SOURCE_BLOCK, pBinding->sourceKind);
                ASSERT_EQ(QUERY_NODE_COLUMN, nodeType(pBinding->pSource));
                const SColumnNode* pSource = (const SColumnNode*)pBinding->pSource;
                EXPECT_EQ(pSource->dataBlockId, pBinding->sourceBlockId);
                EXPECT_EQ(pSource->slotId, pBinding->sourceSlotId);
                EXPECT_NE(pProject->node.pOutputDataBlockDesc->dataBlockId, pBinding->sourceBlockId);

                int32_t outputSlots = 0;
                SNode* pSlot = nullptr;
                FOREACH(pSlot, pProject->node.pOutputDataBlockDesc->pSlots) {
                  outputSlots += ((SSlotDescNode*)pSlot)->output;
                }
                EXPECT_EQ(1, outputSlots);
              });
}

TEST_F(PlanSubqeuryTest, nestedCorrelationTemplateBelongsToNoncorrelatedChild) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT SUM(h.c1 + (SELECT AVG(c.c1) FROM st1s1 c "
              "WHERE c.c1 = h.c1)) FROM t1 h) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                EXPECT_EQ(0, LIST_LENGTH(pPlan->pCorrelationTemplates));
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pChildren));
                const SQueryPlan* pChild = (const SQueryPlan*)nodesListGetNode(pPlan->pChildren, 0);
                ASSERT_NE(nullptr, pChild);
                ASSERT_EQ(1, LIST_LENGTH(pChild->pCorrelationTemplates));
                const SCorrelationTemplateNode* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pChild->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pTemplate);
                EXPECT_EQ(0, pTemplate->templateId);
              });
}

TEST_F(PlanSubqeuryTest, correlatedTimeRangeDescriptorOnlyForDerivedRange) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT _qstart FROM st1s1 h WHERE h.ts >= r.ts LIMIT 1) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SCorrelationTemplateNode* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pTemplate);
                ASSERT_GT(LIST_LENGTH(pTemplate->pTimeRangeInit), 0);
                const SCorrelationTimeRangeInitNode* pInit =
                    (const SCorrelationTimeRangeInitNode*)nodesListGetNode(pTemplate->pTimeRangeInit, 0);
                ASSERT_NE(nullptr, pInit);
                EXPECT_EQ(pTemplate->scopeId, pInit->scopeId);
                EXPECT_EQ(QUERY_NODE_PHYSICAL_PLAN_PROJECT, pInit->targetNodeType);
                ASSERT_NE(nullptr, pInit->pRangeExpr);
                const SCorrelationParamNode* pParam = nullptr;
                nodesWalkExpr(pInit->pRangeExpr, findCorrelationParam, &pParam);
                EXPECT_NE(nullptr, pParam);
                char* pMsg = nullptr;
                int32_t msgLen = 0;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg((const SNode*)pInit, &pMsg, &msgLen));
                std::unique_ptr<char, void (*)(char*)> msg(pMsg, [](char* p) { taosMemoryFree(p); });
                SNode* pDecoded = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pMsg, msgLen, &pDecoded));
                std::unique_ptr<SNode, void (*)(SNode*)> decoded(pDecoded, nodesDestroyNode);
                EXPECT_TRUE(nodesEqualNode((const SNode*)pInit, pDecoded));
                char* pJson = nullptr;
                int32_t jsonLen = 0;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToString((const SNode*)pInit, false, &pJson, &jsonLen));
                std::unique_ptr<char, void (*)(char*)> json(pJson, [](char* p) { taosMemoryFree(p); });
                SNode* pFromJson = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesStringToNode(pJson, &pFromJson));
                std::unique_ptr<SNode, void (*)(SNode*)> fromJson(pFromJson, nodesDestroyNode);
                EXPECT_TRUE(nodesEqualNode((const SNode*)pInit, pFromJson));
              });
  runFullPlan("SELECT (SELECT h.c1 FROM st1s1 h WHERE h.ts >= r.ts LIMIT 1) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SCorrelationTemplateNode* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pTemplate);
                EXPECT_EQ(0, LIST_LENGTH(pTemplate->pTimeRangeInit));
              });
}

TEST_F(PlanSubqeuryTest, correlatedTimeRangeInitializesPrivateInstances) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT _qstart FROM st1s1 h WHERE h.ts >= r.ts LIMIT 1) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                const SCorrelationTemplateNode* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pTemplate);
                for (int64_t bound : {1000LL, 2000LL}) {
                  SNodeList* pInitList = nullptr;
                  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneList(pTemplate->pTimeRangeInit, &pInitList));
                  std::unique_ptr<SNodeList, void (*)(SNodeList*)> inits(pInitList, nodesDestroyList);
                  BoundTimeParam param = {};
                  param.value = bound;
                  param.code = TSDB_CODE_SUCCESS;
                  SNode* pInit = nullptr;
                  FOREACH(pInit, pInitList) {
                    nodesRewriteExpr(&((SCorrelationTimeRangeInitNode*)pInit)->pRangeExpr,
                                     bindTimeRangeParam, &param);
                  }
                  ASSERT_EQ(TSDB_CODE_SUCCESS, param.code);
                  const SCorrelationTimeRangeInitNode* pDescriptor =
                      (const SCorrelationTimeRangeInitNode*)nodesListGetNode(pInitList, 0);
                  ASSERT_NE(nullptr, pDescriptor);
                  SSubplan* pPrivate = nullptr;
                  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_SUBPLAN, (SNode**)&pPrivate));
                  std::unique_ptr<SNode, void (*)(SNode*)> privatePlan((SNode*)pPrivate, nodesDestroyNode);
                  pPrivate->id = pDescriptor->targetSubplanId;
                  SProjectPhysiNode* pProject = nullptr;
                  ASSERT_EQ(TSDB_CODE_SUCCESS,
                            nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, (SNode**)&pProject));
                  pPrivate->pNode = (SPhysiNode*)pProject;
                  ASSERT_EQ(TSDB_CODE_SUCCESS,
                            nodesMakeNode(QUERY_NODE_DATABLOCK_DESC,
                                          (SNode**)&pProject->node.pOutputDataBlockDesc));
                  pProject->node.pOutputDataBlockDesc->dataBlockId = pDescriptor->targetBlockId;
                  SNode* pValue = nullptr;
                  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeValueNodeFromTimestamp(0, &pValue));
                  ((SValueNode*)pValue)->flag |= VALUE_FLAG_DEFERRED_QSTART;
                  ASSERT_EQ(TSDB_CODE_SUCCESS,
                            nodesListMakeStrictAppend(&pProject->pProjections, pValue));
                  SNode* pDurationValue = nullptr;
                  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeValueNodeFromInt64(0, &pDurationValue));
                  ((SValueNode*)pDurationValue)->flag |= VALUE_FLAG_DEFERRED_QDURATION;
                  ASSERT_EQ(TSDB_CODE_SUCCESS,
                            nodesListMakeStrictAppend(&pProject->pProjections, pDurationValue));
                  ASSERT_EQ(TSDB_CODE_SUCCESS, qInitCorrelationTimeRange(pPrivate, pInitList));
                  const SValueNode* pQstart = nullptr;
                  nodesWalkExprs(pProject->pProjections, findTimestampValue, &pQstart);
                  ASSERT_NE(nullptr, pQstart);
                  EXPECT_EQ(bound, pQstart->datum.i);
                  EXPECT_EQ(0, pQstart->flag & VALUE_FLAG_DEFERRED_QUERY_TIME);
                  const SValueNode* pDuration = (const SValueNode*)nodesListGetNode(pProject->pProjections, 1);
                  EXPECT_TRUE(pDuration->isNull);
                  EXPECT_EQ(0, pDuration->flag & VALUE_FLAG_DEFERRED_QUERY_TIME);
                }
              });
}

TEST_F(PlanSubqeuryTest, correlatedDurationUsesClosedIntervalPrecision) {
  useDb("root", "test");
  auto checkDuration = [](const SQueryPlan* pPlan, int64_t bound, int64_t expected) {
                const SCorrelationTemplateNode* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pTemplate);
                ASSERT_GT(LIST_LENGTH(pTemplate->pTimeRangeInit), 0);
                SNode* pInitNode = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS,
                          nodesCloneNode(nodesListGetNode(pTemplate->pTimeRangeInit, 0), &pInitNode));
                SNodeList* pInitList = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pInitList, pInitNode));
                std::unique_ptr<SNodeList, void (*)(SNodeList*)> inits(pInitList, nodesDestroyList);
                SCorrelationTimeRangeInitNode* pInit = (SCorrelationTimeRangeInitNode*)pInitNode;
                BoundTimeParam param = {};
                param.value = bound;
                param.code = TSDB_CODE_SUCCESS;
                nodesRewriteExpr(&pInit->pRangeExpr, bindTimeRangeParam, &param);
                ASSERT_EQ(TSDB_CODE_SUCCESS, param.code);

                SSubplan* pPrivate = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_SUBPLAN, (SNode**)&pPrivate));
                std::unique_ptr<SNode, void (*)(SNode*)> privatePlan((SNode*)pPrivate, nodesDestroyNode);
                pPrivate->id = pInit->targetSubplanId;
                SProjectPhysiNode* pProject = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS,
                          nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, (SNode**)&pProject));
                pPrivate->pNode = (SPhysiNode*)pProject;
                ASSERT_EQ(TSDB_CODE_SUCCESS,
                          nodesMakeNode(QUERY_NODE_DATABLOCK_DESC,
                                        (SNode**)&pProject->node.pOutputDataBlockDesc));
                pProject->node.pOutputDataBlockDesc->dataBlockId = pInit->targetBlockId;
                SNode* pValue = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeValueNodeFromInt64(0, &pValue));
                ((SValueNode*)pValue)->flag |= VALUE_FLAG_DEFERRED_QDURATION;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pProject->pProjections, pValue));
                ASSERT_EQ(TSDB_CODE_SUCCESS, qInitCorrelationTimeRange(pPrivate, pInitList));
                const SValueNode* pDuration = (const SValueNode*)nodesListGetNode(pProject->pProjections, 0);
                EXPECT_FALSE(pDuration->isNull);
                EXPECT_EQ(expected, pDuration->datum.i);
              };
  runFullPlan("SELECT (SELECT _qduration FROM st1s1 h WHERE h.ts >= r.ts AND h.ts < r.ts + 100000 "
              "LIMIT 1) FROM t1 r",
              [checkDuration](const SQueryPlan* pPlan) { checkDuration(pPlan, 1000, 100000); });
  runFullPlan("SELECT (SELECT _qduration FROM st1s1 h WHERE h.ts >= r.ts AND h.ts < 1000 "
              "LIMIT 1) FROM t1 r",
              [checkDuration](const SQueryPlan* pPlan) { checkDuration(pPlan, 2000, 2); });
}

TEST_F(PlanSubqeuryTest, correlatedIntervalAndFillCarryTimeRangeDescriptors) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT COUNT(*) FROM st1s1 h WHERE h.ts >= r.ts AND h.ts < r.ts + 100000 "
              "INTERVAL(10s, AUTO) FILL(PREV) LIMIT 1) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SCorrelationTemplateNode* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pTemplate);
                bool hasInterval = false;
                bool hasFill = false;
                SNode* pInitNode = nullptr;
                FOREACH(pInitNode, pTemplate->pTimeRangeInit) {
                  const SCorrelationTimeRangeInitNode* pInit =
                      (const SCorrelationTimeRangeInitNode*)pInitNode;
                  hasInterval |= pInit->targetNodeType == QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL ||
                                 pInit->targetNodeType == QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL;
                  hasFill |= pInit->targetNodeType == QUERY_NODE_PHYSICAL_PLAN_FILL;
                  EXPECT_EQ(pTemplate->scopeId, pInit->scopeId);
                  EXPECT_NE(nullptr, pInit->pRangeExpr);
                }
                EXPECT_TRUE(hasInterval);
                EXPECT_TRUE(hasFill);
              });
}

TEST_F(PlanSubqeuryTest, correlatedInterpAndFillCarryRangeDescriptors) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT INTERP(h.c1) FROM st1s1 h RANGE(r.ts, r.ts + 100000) "
              "EVERY(10s) FILL(LINEAR) LIMIT 1) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                const SCorrelationTemplateNode* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pTemplate);
                const SCorrelationTimeRangeInitNode* pInterpInit = nullptr;
                SNode* pInitNode = nullptr;
                FOREACH(pInitNode, pTemplate->pTimeRangeInit) {
                  const SCorrelationTimeRangeInitNode* pInit =
                      (const SCorrelationTimeRangeInitNode*)pInitNode;
                  EXPECT_TRUE(pInit->interpRange);
                  if (pInit->targetNodeType == QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC) {
                    pInterpInit = pInit;
                  }
                }
                ASSERT_NE(nullptr, pInterpInit);
                SNode* pClone = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode((const SNode*)pInterpInit, &pClone));
                SNodeList* pInitList = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pInitList, pClone));
                std::unique_ptr<SNodeList, void (*)(SNodeList*)> inits(pInitList, nodesDestroyList);
                SCorrelationTimeRangeInitNode* pInit = (SCorrelationTimeRangeInitNode*)pClone;
                BoundTimeParam param = {};
                param.value = 123456;
                param.code = TSDB_CODE_SUCCESS;
                nodesRewriteExpr(&pInit->pRangeExpr, bindTimeRangeParam, &param);
                ASSERT_EQ(TSDB_CODE_SUCCESS, param.code);
                SSubplan* pPrivate = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_SUBPLAN, (SNode**)&pPrivate));
                std::unique_ptr<SNode, void (*)(SNode*)> privatePlan((SNode*)pPrivate, nodesDestroyNode);
                pPrivate->id = pInit->targetSubplanId;
                SInterpFuncPhysiNode* pInterp = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS,
                          nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC, (SNode**)&pInterp));
                pPrivate->pNode = (SPhysiNode*)pInterp;
                ASSERT_EQ(TSDB_CODE_SUCCESS,
                          nodesMakeNode(QUERY_NODE_DATABLOCK_DESC,
                                        (SNode**)&pInterp->node.pOutputDataBlockDesc));
                pInterp->node.pOutputDataBlockDesc->dataBlockId = pInit->targetBlockId;
                pInterp->fillMode = FILL_MODE_LINEAR;
                pInterp->interval = 10000;
                pInterp->intervalUnit = TIME_UNIT_SECOND;
                ASSERT_EQ(TSDB_CODE_SUCCESS, qInitCorrelationTimeRange(pPrivate, pInitList));
                EXPECT_EQ(123456, pInterp->timeRange.skey);
                EXPECT_EQ(223456, pInterp->timeRange.ekey);
              });
}

TEST_F(PlanSubqeuryTest, correlatedWindowAndFillInitializeAfterBinding) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT COUNT(*) FROM st1s1 h WHERE h.ts >= r.ts AND h.ts < r.ts + 100000 "
              "INTERVAL(10s, AUTO) FILL(PREV) LIMIT 1) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                const SCorrelationTemplateNode* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pTemplate);
                int32_t initialized = 0;
                SNode* pSource = nullptr;
                FOREACH(pSource, pTemplate->pTimeRangeInit) {
                  const SCorrelationTimeRangeInitNode* pSourceInit =
                      (const SCorrelationTimeRangeInitNode*)pSource;
                  bool isFill = pSourceInit->targetNodeType == QUERY_NODE_PHYSICAL_PLAN_FILL;
                  bool isInterval = pSourceInit->targetNodeType == QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL ||
                                    pSourceInit->targetNodeType == QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL;
                  if (!isFill && !isInterval) {
                    continue;
                  }
                  SNode* pClone = nullptr;
                  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode(pSource, &pClone));
                  SNodeList* pInitList = nullptr;
                  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesListMakeStrictAppend(&pInitList, pClone));
                  std::unique_ptr<SNodeList, void (*)(SNodeList*)> inits(pInitList, nodesDestroyList);
                  SCorrelationTimeRangeInitNode* pInit = (SCorrelationTimeRangeInitNode*)pClone;
                  BoundTimeParam param = {};
                  param.value = 123456;
                  param.code = TSDB_CODE_SUCCESS;
                  nodesRewriteExpr(&pInit->pRangeExpr, bindTimeRangeParam, &param);
                  ASSERT_EQ(TSDB_CODE_SUCCESS, param.code);

                  SSubplan* pPrivate = nullptr;
                  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(QUERY_NODE_PHYSICAL_SUBPLAN, (SNode**)&pPrivate));
                  std::unique_ptr<SNode, void (*)(SNode*)> privatePlan((SNode*)pPrivate, nodesDestroyNode);
                  pPrivate->id = pInit->targetSubplanId;
                  ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMakeNode(pInit->targetNodeType, (SNode**)&pPrivate->pNode));
                  ASSERT_EQ(TSDB_CODE_SUCCESS,
                            nodesMakeNode(QUERY_NODE_DATABLOCK_DESC,
                                          (SNode**)&pPrivate->pNode->pOutputDataBlockDesc));
                  pPrivate->pNode->pOutputDataBlockDesc->dataBlockId = pInit->targetBlockId;
                  if (isFill) {
                    SFillPhysiNode* pFill = (SFillPhysiNode*)pPrivate->pNode;
                    pFill->mode = FILL_MODE_PREV;
                    pFill->interval = pFill->sliding = 10000;
                    pFill->intervalUnit = pFill->slidingUnit = TIME_UNIT_SECOND;
                    pFill->offset = AUTO_DURATION_VALUE;
                  } else {
                    SIntervalPhysiNode* pInterval = (SIntervalPhysiNode*)pPrivate->pNode;
                    pInterval->interval = pInterval->sliding = 10000;
                    pInterval->intervalUnit = pInterval->slidingUnit = TIME_UNIT_SECOND;
                    pInterval->offset = AUTO_DURATION_VALUE;
                  }
                  ASSERT_EQ(TSDB_CODE_SUCCESS, qInitCorrelationTimeRange(pPrivate, pInitList));
                  const STimeWindow* pRange = isFill ? &((SFillPhysiNode*)pPrivate->pNode)->timeRange
                                                     : &((SIntervalPhysiNode*)pPrivate->pNode)->timeRange;
                  EXPECT_EQ(123456, pRange->skey);
                  EXPECT_EQ(223455, pRange->ekey);
                  int64_t offset = isFill ? ((SFillPhysiNode*)pPrivate->pNode)->offset
                                          : ((SIntervalPhysiNode*)pPrivate->pNode)->offset;
                  EXPECT_NE(AUTO_DURATION_VALUE, offset);
                  ++initialized;
                }
                EXPECT_GE(initialized, 2);
              });
}

TEST_F(PlanSubqeuryTest, deferredFillRangeChecksUseBoundPrecision) {
  for (int8_t precision : {TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO,
                           TSDB_TIME_PRECISION_NANO}) {
    int64_t ticksPerMs = precision == TSDB_TIME_PRECISION_MILLI ? 1 :
                         precision == TSDB_TIME_PRECISION_MICRO ? 1000 : 1000000;
    int64_t interval = 10000 * ticksPerMs;
    STimeWindow finite = {};
    finite.skey = 0;
    finite.ekey = interval * 10 - 1;
    EXPECT_EQ(TSDB_CODE_SUCCESS,
              filterValidateFillTimeRange(&finite, interval, TIME_UNIT_SECOND, precision, false));
    STimeWindow tooLarge = {};
    tooLarge.skey = 0;
    tooLarge.ekey = interval * MAX_INTERVAL_TIME_WINDOW;
    EXPECT_EQ(TSDB_CODE_PAR_INVALID_FILL_TIME_RANGE,
              filterValidateFillTimeRange(&tooLarge, interval, TIME_UNIT_SECOND, precision, false));
  }
  // TSWINDOW_*_INITIALIZER are C compound literals, which MSVC rejects in C++
  // (C4576), so spell the same values out here.
  STimeWindow unknown = {INT64_MIN, INT64_MAX};
  EXPECT_EQ(TSDB_CODE_PAR_INVALID_FILL_TIME_RANGE,
            filterValidateFillTimeRange(&unknown, 10000, TIME_UNIT_SECOND, TSDB_TIME_PRECISION_MILLI, false));
  EXPECT_EQ(TSDB_CODE_SUCCESS,
            filterValidateFillTimeRange(&unknown, 10000, TIME_UNIT_SECOND, TSDB_TIME_PRECISION_MILLI, true));
  STimeWindow empty = {INT64_MAX, INT64_MIN};
  EXPECT_EQ(TSDB_CODE_SUCCESS,
            filterValidateFillTimeRange(&empty, 10000, TIME_UNIT_SECOND, TSDB_TIME_PRECISION_MILLI, false));
}

TEST_F(PlanSubqeuryTest, correlatedSortKeepsOwnWorkStage) {
  useDb("root", "test");
  runFullPlan("SELECT r.c1 FROM t1 r ORDER BY "
              "(SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1)",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SSortPhysiNode* pSort =
                    (const SSortPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_SORT);
                ASSERT_NE(nullptr, pSort);
                const SCorrelatedSubqueryNode* pCall = nullptr;
                nodesWalkExprs(pSort->pExprs, findCorrelatedCall, &pCall);
                ASSERT_NE(nullptr, pCall);
                ASSERT_EQ(1, LIST_LENGTH(pCall->pParamBindings));
                const SCorrelationParamBindingNode* pBinding =
                    (const SCorrelationParamBindingNode*)nodesListGetNode(pCall->pParamBindings, 0);
                EXPECT_EQ(CORRELATION_SOURCE_BLOCK, pBinding->sourceKind);
                EXPECT_NE(pSort->node.pOutputDataBlockDesc->dataBlockId, pBinding->sourceBlockId);
              });
}

TEST_F(PlanSubqeuryTest, correlatedNestedTemplateInheritsAncestorParam) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT (SELECT z.c1 FROM t1 z WHERE z.c1 = r.c1 LIMIT 1) "
              "FROM st1s1 h LIMIT 1) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SCorrelationTemplateNode* pParent =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pParent);
                ASSERT_EQ(1, LIST_LENGTH(pParent->pNestedTemplates));
                const SCorrelationTemplateNode* pChild =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pParent->pNestedTemplates, 0);
                ASSERT_NE(nullptr, pChild);
                SNode* pDecoded = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pParent->pPlan, pParent->planLen, &pDecoded));
                std::unique_ptr<SNode, void (*)(SNode*)> decoded(pDecoded, nodesDestroyNode);
                const SQueryPlan* pParentPlan = (const SQueryPlan*)decoded.get();
                const SProjectPhysiNode* pProject =
                    (const SProjectPhysiNode*)findPhysiNodeInPlan(pParentPlan, QUERY_NODE_PHYSICAL_PLAN_PROJECT);
                ASSERT_NE(nullptr, pProject);
                const SCorrelatedSubqueryNode* pNestedCall = nullptr;
                nodesWalkExprs(pProject->pProjections, findCorrelatedCall, &pNestedCall);
                ASSERT_NE(nullptr, pNestedCall);
                const SCorrelationParamBindingNode* pBinding =
                    (const SCorrelationParamBindingNode*)nodesListGetNode(pNestedCall->pParamBindings, 0);
                ASSERT_NE(nullptr, pBinding);
                EXPECT_EQ(CORRELATION_SOURCE_INHERITED, pBinding->sourceKind);
                EXPECT_EQ(0, pBinding->inheritedParamId);
                EXPECT_EQ(nullptr, pBinding->pSource);
              });
}

TEST_F(PlanSubqeuryTest, correlatedNoFromTemplateKeepsVirtualInput) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT r.c1) FROM t1 r", [](const SQueryPlan* pPlan) {
    ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
    const SCorrelationTemplateNode* pTemplate =
        (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
    ASSERT_NE(nullptr, pTemplate);
    SNode* pDecoded = nullptr;
    ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pTemplate->pPlan, pTemplate->planLen, &pDecoded));
    std::unique_ptr<SNode, void (*)(SNode*)> decoded(pDecoded, nodesDestroyNode);
    const SQueryPlan* pInner = (const SQueryPlan*)decoded.get();
    const SProjectPhysiNode* pProject =
        (const SProjectPhysiNode*)findPhysiNodeInPlan(pInner, QUERY_NODE_PHYSICAL_PLAN_PROJECT);
    ASSERT_NE(nullptr, pProject);
    EXPECT_EQ(0, LIST_LENGTH(pProject->node.pChildren));
    EXPECT_NE(nullptr, findProjectWithCorrelationParamInPlan(pInner));
    EXPECT_EQ(0, LIST_LENGTH(pInner->pChildren));
  });
}

TEST_F(PlanSubqeuryTest, correlatedGroupOutputUsesAggregateResultBlock) {
  useDb("root", "test");
  runFullPlan("SELECT r.c2, (SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c2 LIMIT 1) "
              "FROM t1 r GROUP BY r.c2",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SProjectPhysiNode* pProject =
                    (const SProjectPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_PROJECT);
                ASSERT_NE(nullptr, pProject);
                const SCorrelatedSubqueryNode* pCall = nullptr;
                nodesWalkExprs(pProject->pProjections, findCorrelatedCall, &pCall);
                ASSERT_NE(nullptr, pCall);
                const SCorrelationParamBindingNode* pBinding =
                    (const SCorrelationParamBindingNode*)nodesListGetNode(pCall->pParamBindings, 0);
                ASSERT_NE(nullptr, pBinding);
                EXPECT_EQ(CORRELATION_SOURCE_BLOCK, pBinding->sourceKind);
                const SAggPhysiNode* pAgg =
                    (const SAggPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_HASH_AGG);
                ASSERT_NE(nullptr, pAgg);
                EXPECT_EQ(pAgg->node.pOutputDataBlockDesc->dataBlockId, pBinding->sourceBlockId);
              });
}

TEST_F(PlanSubqeuryTest, correlatedHavingUsesGroupOutputBlock) {
  useDb("root", "test");
  runFullPlan("SELECT r.c2 FROM t1 r GROUP BY r.c2 HAVING "
              "(SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c2 LIMIT 1) > 0",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SAggPhysiNode* pAgg =
                    (const SAggPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_HASH_AGG);
                ASSERT_NE(nullptr, pAgg);
                const SCorrelatedSubqueryNode* pCall = nullptr;
                nodesWalkExpr(pAgg->node.pConditions, findCorrelatedCall, &pCall);
                ASSERT_NE(nullptr, pCall);
                const SCorrelationParamBindingNode* pBinding =
                    (const SCorrelationParamBindingNode*)nodesListGetNode(pCall->pParamBindings, 0);
                ASSERT_NE(nullptr, pBinding);
                EXPECT_EQ(CORRELATION_SOURCE_BLOCK, pBinding->sourceKind);
                EXPECT_EQ(pAgg->node.pOutputDataBlockDesc->dataBlockId, pBinding->sourceBlockId);
              });
}

TEST_F(PlanSubqeuryTest, correlatedPartitionUsesOwnWorkStage) {
  useDb("root", "test");
  runFullPlan("SELECT r.c2 FROM t1 r PARTITION BY "
              "(SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1)",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SPartitionPhysiNode* pPart =
                    (const SPartitionPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_PARTITION);
                ASSERT_NE(nullptr, pPart);
                const SCorrelatedSubqueryNode* pCall = nullptr;
                nodesWalkExprs(pPart->pExprs, findCorrelatedCall, &pCall);
                ASSERT_NE(nullptr, pCall);
                const SCorrelationParamBindingNode* pBinding =
                    (const SCorrelationParamBindingNode*)nodesListGetNode(pCall->pParamBindings, 0);
                ASSERT_NE(nullptr, pBinding);
                const SPhysiNode* pInput = (const SPhysiNode*)nodesListGetNode(pPart->node.pChildren, 0);
                ASSERT_NE(nullptr, pInput);
                EXPECT_EQ(pInput->pOutputDataBlockDesc->dataBlockId, pBinding->sourceBlockId);
              });
}

TEST_F(PlanSubqeuryTest, correlatedInnerKeepsGroupHavingSortAndLimit) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT h.c2 FROM st1s1 h WHERE h.c1 = r.c1 "
              "GROUP BY h.c2 HAVING MAX(h.c1) > 0 ORDER BY h.c2 LIMIT 1) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SCorrelationTemplateNode* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pTemplate);
                SNode* pDecoded = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pTemplate->pPlan, pTemplate->planLen, &pDecoded));
                std::unique_ptr<SNode, void (*)(SNode*)> decoded(pDecoded, nodesDestroyNode);
                const SQueryPlan* pInner = (const SQueryPlan*)decoded.get();
                const SAggPhysiNode* pAgg =
                    (const SAggPhysiNode*)findPhysiNodeInPlan(pInner, QUERY_NODE_PHYSICAL_PLAN_HASH_AGG);
                ASSERT_NE(nullptr, pAgg);
                EXPECT_NE(nullptr, pAgg->node.pConditions);
                EXPECT_NE(nullptr, findPhysiNodeInPlan(pInner, QUERY_NODE_PHYSICAL_PLAN_SORT));
                const SProjectPhysiNode* pProject =
                    (const SProjectPhysiNode*)findPhysiNodeInPlan(pInner, QUERY_NODE_PHYSICAL_PLAN_PROJECT);
                ASSERT_NE(nullptr, pProject);
                EXPECT_NE(nullptr, pProject->node.pLimit);
              });
}

TEST_F(PlanSubqeuryTest, correlatedInnerKeepsDistinct) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT DISTINCT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SCorrelationTemplateNode* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pTemplate);
                SNode* pDecoded = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pTemplate->pPlan, pTemplate->planLen, &pDecoded));
                std::unique_ptr<SNode, void (*)(SNode*)> decoded(pDecoded, nodesDestroyNode);
                const SQueryPlan* pInner = (const SQueryPlan*)decoded.get();
                const SAggPhysiNode* pDistinct =
                    (const SAggPhysiNode*)findPhysiNodeInPlan(pInner, QUERY_NODE_PHYSICAL_PLAN_HASH_AGG);
                ASSERT_NE(nullptr, pDistinct);
                EXPECT_GT(LIST_LENGTH(pDistinct->pGroupKeys), 0);
              });
}

TEST_F(PlanSubqeuryTest, correlatedMixedAggregateKeepsInnerAggregateInput) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT AVG(h.c1 + r.c1) FROM st1s1 h LIMIT 1) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SCorrelationTemplateNode* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pTemplate);
                SNode* pDecoded = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pTemplate->pPlan, pTemplate->planLen, &pDecoded));
                std::unique_ptr<SNode, void (*)(SNode*)> decoded(pDecoded, nodesDestroyNode);
                const SQueryPlan* pInner = (const SQueryPlan*)decoded.get();
                EXPECT_NE(nullptr, findPhysiNodeInPlan(pInner, QUERY_NODE_PHYSICAL_PLAN_HASH_AGG));
                EXPECT_EQ(1, LIST_LENGTH(pTemplate->pParams));
              });
}

TEST_F(PlanSubqeuryTest, correlatedAndOrdinarySubqueriesKeepSeparateOwnership) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1), "
              "(SELECT MAX(c1) FROM t1) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                EXPECT_EQ(1, LIST_LENGTH(pPlan->pChildren));
                const SCorrelationTemplateNode* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pTemplate);
                SNode* pDecoded = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pTemplate->pPlan, pTemplate->planLen, &pDecoded));
                std::unique_ptr<SNode, void (*)(SNode*)> decoded(pDecoded, nodesDestroyNode);
                EXPECT_EQ(0, LIST_LENGTH(((SQueryPlan*)decoded.get())->pChildren));
              });
}

TEST_F(PlanSubqeuryTest, ordinaryDependencyInsideCorrelationStaysInRootJob) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT MAX(h.c1) FROM st1s1 h WHERE h.c1 = r.c1 "
              "AND h.c1 > (SELECT MIN(z.c1) FROM t1 z)) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pChildren));
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SCorrelationTemplateNode* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pTemplate);
                SNode* pDecoded = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pTemplate->pPlan, pTemplate->planLen, &pDecoded));
                std::unique_ptr<SNode, void (*)(SNode*)> decoded(pDecoded, nodesDestroyNode);
                EXPECT_EQ(0, LIST_LENGTH(((SQueryPlan*)decoded.get())->pChildren));
              });
}

TEST_F(PlanSubqeuryTest, correlatedCallInsideOrdinarySubqueryUsesOrdinaryPlan) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT (SELECT z.c1 FROM t1 z WHERE z.c1 = h.c1 LIMIT 1) "
              "FROM st1s1 h LIMIT 1) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pChildren));
                EXPECT_EQ(0, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SQueryPlan* pOrdinary = (const SQueryPlan*)nodesListGetNode(pPlan->pChildren, 0);
                ASSERT_NE(nullptr, pOrdinary);
                ASSERT_EQ(1, LIST_LENGTH(pOrdinary->pCorrelationTemplates));
                const SCorrelationTemplateNode* pNested =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pOrdinary->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pNested);
                EXPECT_EQ(0, LIST_LENGTH(pNested->pNestedTemplates));
              });
}

TEST_F(PlanSubqeuryTest, correlatedFilterRetainsHiddenParameterColumn) {
  useDb("root", "test");
  runFullPlan("SELECT r.c2 FROM t1 r WHERE "
              "(SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1) > 0",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SScanPhysiNode* pScan =
                    (const SScanPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN);
                ASSERT_NE(nullptr, pScan);
                const SCorrelatedSubqueryNode* pCall = nullptr;
                nodesWalkExpr(pScan->node.pConditions, findCorrelatedCall, &pCall);
                ASSERT_NE(nullptr, pCall);
                const SCorrelationParamBindingNode* pBinding =
                    (const SCorrelationParamBindingNode*)nodesListGetNode(pCall->pParamBindings, 0);
                ASSERT_NE(nullptr, pBinding);
                EXPECT_EQ(CORRELATION_SOURCE_BLOCK, pBinding->sourceKind);
                EXPECT_EQ(pScan->node.pOutputDataBlockDesc->dataBlockId, pBinding->sourceBlockId);
                const SProjectPhysiNode* pProject =
                    (const SProjectPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_PROJECT);
                ASSERT_NE(nullptr, pProject);
                int32_t outputSlots = 0;
                SNode* pSlot = nullptr;
                FOREACH(pSlot, pProject->node.pOutputDataBlockDesc->pSlots) {
                  outputSlots += ((SSlotDescNode*)pSlot)->output;
                }
                EXPECT_EQ(1, outputSlots);
              });
}

TEST_F(PlanSubqeuryTest, correlatedDistributedOuterUsesActualInputBlock) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT h.c1 FROM t1 h WHERE h.c1 = r.c1 LIMIT 1) FROM st1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SProjectPhysiNode* pProject =
                    (const SProjectPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_PROJECT);
                ASSERT_NE(nullptr, pProject);
                const SCorrelatedSubqueryNode* pCall = nullptr;
                nodesWalkExprs(pProject->pProjections, findCorrelatedCall, &pCall);
                ASSERT_NE(nullptr, pCall);
                const SCorrelationParamBindingNode* pBinding =
                    (const SCorrelationParamBindingNode*)nodesListGetNode(pCall->pParamBindings, 0);
                ASSERT_NE(nullptr, pBinding);
                const SPhysiNode* pInput = (const SPhysiNode*)nodesListGetNode(pProject->node.pChildren, 0);
                ASSERT_NE(nullptr, pInput);
                EXPECT_EQ(pInput->pOutputDataBlockDesc->dataBlockId, pBinding->sourceBlockId);
                EXPECT_GE(pPlan->numOfSubplans, 1);
              });
}

TEST_F(PlanSubqeuryTest, correlatedJoinOnKeepsBothInputIdentities) {
  useDb("root", "test");
  runFullPlan("SELECT a.c1 FROM t1 a JOIN t1 b ON a.ts = b.ts AND "
              "(SELECT h.c1 FROM st1s1 h WHERE h.c1 = a.c1 + b.c1 LIMIT 1) > 0",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SPhysiNode* pJoin = findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN);
                if (NULL == pJoin) {
                  pJoin = findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN);
                }
                ASSERT_NE(nullptr, pJoin);
                const SCorrelatedSubqueryNode* pCall = nullptr;
                SNode* pOnCond = QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN == nodeType((const SNode*)pJoin)
                                     ? ((const SHashJoinPhysiNode*)pJoin)->pFullOnCond
                                     : ((const SSortMergeJoinPhysiNode*)pJoin)->pFullOnCond;
                nodesWalkExpr(pOnCond, findCorrelatedCall, &pCall);
                ASSERT_NE(nullptr, pCall);
                ASSERT_EQ(2, LIST_LENGTH(pCall->pParamBindings));
                const SCorrelationParamBindingNode* pLeft =
                    (const SCorrelationParamBindingNode*)nodesListGetNode(pCall->pParamBindings, 0);
                const SCorrelationParamBindingNode* pRight =
                    (const SCorrelationParamBindingNode*)nodesListGetNode(pCall->pParamBindings, 1);
                EXPECT_NE(pLeft->bindingId, pRight->bindingId);
                EXPECT_NE(pLeft->tableRefId, pRight->tableRefId);
                EXPECT_TRUE(pLeft->sourceBlockId != pRight->sourceBlockId ||
                            pLeft->sourceSlotId != pRight->sourceSlotId);
              });
}

TEST_F(PlanSubqeuryTest, correlatedUnionTemplateKeepsBothBranches) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 "
              "UNION ALL SELECT z.c1 FROM t1 z WHERE z.c1 = r.c1 LIMIT 1) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const SCorrelationTemplateNode* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                ASSERT_NE(nullptr, pTemplate);
                SNode* pDecoded = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pTemplate->pPlan, pTemplate->planLen, &pDecoded));
                std::unique_ptr<SNode, void (*)(SNode*)> decoded(pDecoded, nodesDestroyNode);
                const SQueryPlan* pInner = (const SQueryPlan*)decoded.get();
                EXPECT_GE(countPhysiNodesInPlan(pInner, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN), 2);
                EXPECT_EQ(0, LIST_LENGTH(pInner->pChildren));
              });
}

TEST_F(PlanSubqeuryTest, doubleGroupBy) {
  useDb("root", "test");

  run("SELECT COUNT(*) FROM ("
      "SELECT c1 + c3 a, c1 + COUNT(*) b FROM t1 WHERE c2 = 'abc' GROUP BY c1, c3) "
      "WHERE a > 100 GROUP BY b");
}

TEST_F(PlanSubqeuryTest, innerSetOperator) {
  useDb("root", "test");

  run("SELECT c1 FROM (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1)");

  run("SELECT c1 FROM (SELECT c1 FROM t1 UNION SELECT c1 FROM t1)");
}

TEST_F(PlanSubqeuryTest, innerFill) {
  useDb("root", "test");

  run("SELECT cnt FROM (SELECT _WSTART ts, COUNT(*) cnt FROM t1 "
      "WHERE ts > '2022-04-01 00:00:00' and ts < '2022-04-30 23:59:59' INTERVAL(10s) FILL(LINEAR)) "
      "WHERE ts > '2022-04-06 00:00:00'");
}

TEST_F(PlanSubqeuryTest, innerOrderBy) {
  useDb("root", "test");

  run("SELECT c2 FROM (SELECT c2 FROM st1 ORDER BY c1, _rowts)");
}

TEST_F(PlanSubqeuryTest, outerInterval) {
  useDb("root", "test");

  run("SELECT COUNT(*) FROM (SELECT * FROM st1) INTERVAL(5s)");

  run("SELECT COUNT(*) + SUM(c1) FROM (SELECT * FROM st1) INTERVAL(5s)");

  run("SELECT COUNT(*) FROM (SELECT ts, TOP(c1, 10) FROM st1s1) INTERVAL(5s)");

  run("SELECT COUNT(*) FROM (SELECT ts, TOP(c1, 1) FROM st1s1) INTERVAL(5s)");
}

TEST_F(PlanSubqeuryTest, outerPartition) {
  useDb("root", "test");

  run("SELECT c1, COUNT(*) FROM (SELECT ts, c1 FROM st1) PARTITION BY c1");
}

TEST_F(PlanSubqeuryTest, correlatedOptimizerKeepsMaterializedCallForRepeatedRead) {
  useDb("root", "test");
  runFullPlan("SELECT x.v + x.v FROM (SELECT "
              "(SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1) AS v FROM t1 r) x",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                EXPECT_EQ(1, countProjectCallsInPlan(pPlan));
              });
  runFullPlan("SELECT (SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1), "
              "(SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(2, LIST_LENGTH(pPlan->pCorrelationTemplates));
                EXPECT_EQ(2, countProjectCallsInPlan(pPlan));
              });
}

TEST_F(PlanSubqeuryTest, correlatedOptimizerKeepsLimitAfterCall) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1) "
              "FROM t1 r LIMIT 1",
              [](const SQueryPlan* pPlan) {
                const SProjectPhysiNode* pProject =
                    (const SProjectPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_PROJECT);
                const SScanPhysiNode* pScan =
                    (const SScanPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN);
                ASSERT_NE(nullptr, pProject);
                ASSERT_NE(nullptr, pScan);
                EXPECT_NE(nullptr, pProject->node.pLimit);
                EXPECT_EQ(nullptr, pScan->node.pLimit);
                EXPECT_EQ(1, countProjectCallsInPlan(pPlan));
              });
  runFullPlan("SELECT r.c2 FROM t1 r WHERE "
              "(SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1) > 0 LIMIT 1",
              [](const SQueryPlan* pPlan) {
                const SProjectPhysiNode* pProject =
                    (const SProjectPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_PROJECT);
                const SScanPhysiNode* pScan =
                    (const SScanPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN);
                ASSERT_NE(nullptr, pProject);
                ASSERT_NE(nullptr, pScan);
                EXPECT_NE(nullptr, pProject->node.pLimit);
                EXPECT_EQ(nullptr, pScan->node.pLimit);
                const SCorrelatedSubqueryNode* pCall = nullptr;
                nodesWalkExpr(pScan->node.pConditions, findCorrelatedCall, &pCall);
                EXPECT_NE(nullptr, pCall);
              });
}

TEST_F(PlanSubqeuryTest, correlatedOptimizerExtractsOnlyFixedAndTimeCondition) {
  useDb("root", "test");
  runFullPlan("SELECT r.c2 FROM t1 r WHERE r.ts >= 1000 AND "
              "(SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1) > 0",
              [](const SQueryPlan* pPlan) {
                const SScanPhysiNode* pScan =
                    (const SScanPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN);
                ASSERT_NE(nullptr, pScan);
                EXPECT_TRUE(IS_TSWINDOW_SPECIFIED(((const STableScanPhysiNode*)pScan)->scanRange));
                const SCorrelatedSubqueryNode* pCall = nullptr;
                nodesWalkExpr(pScan->node.pConditions, findCorrelatedCall, &pCall);
                EXPECT_NE(nullptr, pCall);
                SFilterInfo* pFilter = nullptr;
                EXPECT_EQ(TSDB_CODE_SUCCESS,
                          filterInitFromNode(pScan->node.pConditions, &pFilter, FLT_OPTION_NO_REWRITE, nullptr));
                filterFreeInfo(pFilter);
              });
  runFullPlan("SELECT r.c2 FROM t1 r WHERE r.ts >= 1000 OR "
              "(SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1) > 0",
              [](const SQueryPlan* pPlan) {
                const SScanPhysiNode* pScan =
                    (const SScanPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN);
                ASSERT_NE(nullptr, pScan);
                EXPECT_FALSE(IS_TSWINDOW_SPECIFIED(((const STableScanPhysiNode*)pScan)->scanRange));
                const SCorrelatedSubqueryNode* pCall = nullptr;
                nodesWalkExpr(pScan->node.pConditions, findCorrelatedCall, &pCall);
                EXPECT_NE(nullptr, pCall);
              });
}

TEST_F(PlanSubqeuryTest, correlatedOptimizerDoesNotFoldCaseAway) {
  useDb("root", "test");
  runFullPlan("SELECT CASE WHEN 1 = 1 THEN 1 ELSE "
              "(SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1) END FROM t1 r",
              [](const SQueryPlan* pPlan) {
                EXPECT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                EXPECT_EQ(1, countProjectCallsInPlan(pPlan));
                const SProjectPhysiNode* pProject =
                    (const SProjectPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_PROJECT);
                ASSERT_NE(nullptr, pProject);
                SNode* pCopy = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesCloneNode(nodesListGetNode(pProject->pProjections, 0), &pCopy));
                SNode* pResult = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, scalarCalculateConstants(pCopy, &pResult));
                std::unique_ptr<SNode, void (*)(SNode*)> result(pResult, nodesDestroyNode);
                const SCorrelatedSubqueryNode* pCall = nullptr;
                nodesWalkExpr(result.get(), findCorrelatedCall, &pCall);
                EXPECT_NE(nullptr, pCall);
              });
  runFullPlan("SELECT NULL = (SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.c1 LIMIT 1) "
              "FROM t1 r",
              [](const SQueryPlan* pPlan) {
                EXPECT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                EXPECT_EQ(1, countProjectCallsInPlan(pPlan));
              });
}

TEST_F(PlanSubqeuryTest, correlatedAggregateCaseKeepsCallBindings) {
  useDb("root", "test");
  runFullPlan("SELECT SUM(CASE WHEN r.c1 > 0 THEN 0 ELSE "
              "(SELECT h.c1 FROM st1s1 h WHERE h.c2 = r.c2) END) FROM t1 r",
              [](const SQueryPlan* pPlan) { EXPECT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates)); });
}

TEST_F(PlanSubqeuryTest, correlatedOptimizerKeepsTagCallOutOfStaticTagFilter) {
  useDb("root", "test");
  runFullPlan("SELECT r.c1 FROM st1 r WHERE r.tag1 > 4 AND "
              "(SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.tag1 LIMIT 1) > 0",
              [](const SQueryPlan* pPlan) {
                SNode* pLevel = nullptr;
                FOREACH(pLevel, pPlan->pSubplans) {
                  SNode* pSubplan = nullptr;
                  FOREACH(pSubplan, ((SNodeListNode*)pLevel)->pNodeList) {
                    EXPECT_FALSE(nodesExprHasCorrelation(((SSubplan*)pSubplan)->pTagCond));
                    EXPECT_FALSE(nodesExprHasCorrelation(((SSubplan*)pSubplan)->pTagIndexCond));
                  }
                }
                const SScanPhysiNode* pScan =
                    (const SScanPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN);
                ASSERT_NE(nullptr, pScan);
                EXPECT_EQ(COND_TYPE_NORMAL, filterClassifyCondition(pScan->node.pConditions));
                const SCorrelatedSubqueryNode* pCall = nullptr;
                nodesWalkExpr(pScan->node.pConditions, findCorrelatedCall, &pCall);
                EXPECT_NE(nullptr, pCall);
              });
  runFullPlan("SELECT r.c1 FROM st1 r WHERE r.tag1 > 4 OR "
              "(SELECT h.c1 FROM st1s1 h WHERE h.c1 = r.tag1 LIMIT 1) > 0",
              [](const SQueryPlan* pPlan) {
                SNode* pLevel = nullptr;
                FOREACH(pLevel, pPlan->pSubplans) {
                  SNode* pSubplan = nullptr;
                  FOREACH(pSubplan, ((SNodeListNode*)pLevel)->pNodeList) {
                    EXPECT_EQ(nullptr, ((SSubplan*)pSubplan)->pTagCond);
                    EXPECT_EQ(nullptr, ((SSubplan*)pSubplan)->pTagIndexCond);
                  }
                }
                const SScanPhysiNode* pScan =
                    (const SScanPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN);
                ASSERT_NE(nullptr, pScan);
                EXPECT_EQ(COND_TYPE_NORMAL, filterClassifyCondition(pScan->node.pConditions));
                const SCorrelatedSubqueryNode* pCall = nullptr;
                nodesWalkExpr(pScan->node.pConditions, findCorrelatedCall, &pCall);
                EXPECT_NE(nullptr, pCall);
              });
}

struct RemoteSubqueryReferences {
  int32_t count = 0;
  int32_t firstIndex = -1;
  int32_t minIndex = INT32_MAX;
  int32_t maxIndex = -1;
  bool sameIndex = true;
};

static EDealRes collectRemoteSubqueryReferences(SNode* pNode, void* pContext) {
  int32_t index = -1;
  switch (nodeType(pNode)) {
    case QUERY_NODE_REMOTE_VALUE:
    case QUERY_NODE_REMOTE_ZERO_ROWS:
      index = ((const SRemoteValueNode*)pNode)->subQIdx;
      break;
    case QUERY_NODE_REMOTE_VALUE_LIST:
      index = ((const SRemoteValueListNode*)pNode)->subQIdx;
      break;
    case QUERY_NODE_REMOTE_ROW:
      index = ((const SRemoteRowNode*)pNode)->subQIdx;
      break;
    default:
      return DEAL_RES_CONTINUE;
  }
  auto* pReferences = (RemoteSubqueryReferences*)pContext;
  pReferences->minIndex = index < pReferences->minIndex ? index : pReferences->minIndex;
  pReferences->maxIndex = index > pReferences->maxIndex ? index : pReferences->maxIndex;
  if (0 == pReferences->count) {
    pReferences->firstIndex = index;
  } else {
    pReferences->sameIndex &= index == pReferences->firstIndex;
  }
  ++pReferences->count;
  return DEAL_RES_IGNORE_CHILD;
}

TEST_F(PlanSubqeuryTest, duplicateExpressionSubqueriesShareScalarAcrossClauses) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT MAX(c1) FROM t1), (SELECT MAX(c1) FROM t1) "
              "FROM t1 WHERE c1 < (SELECT MAX(c1) FROM t1)",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pChildren));
                EXPECT_EQ(0, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const auto* pProject =
                    (const SProjectPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_PROJECT);
                ASSERT_NE(nullptr, pProject);
                RemoteSubqueryReferences references;
                nodesWalkExprs(pProject->pProjections, collectRemoteSubqueryReferences, &references);
                EXPECT_GT(references.count, 0);
                EXPECT_TRUE(references.sameIndex);
                EXPECT_EQ(0, references.firstIndex);
                const auto* pScan =
                    (const SScanPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN);
                ASSERT_NE(nullptr, pScan);
                nodesWalkExpr(pScan->node.pConditions, collectRemoteSubqueryReferences, &references);
                EXPECT_TRUE(references.sameIndex);
                char* pMsg = nullptr;
                int32_t msgLen = 0;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesNodeToMsg((const SNode*)pProject, &pMsg, &msgLen));
                std::unique_ptr<char, void (*)(char*)> msg(pMsg, [](char* p) { taosMemoryFree(p); });
                SNode* pDecoded = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pMsg, msgLen, &pDecoded));
                std::unique_ptr<SNode, void (*)(SNode*)> decoded(pDecoded, nodesDestroyNode);
                ASSERT_EQ(QUERY_NODE_PHYSICAL_PLAN_PROJECT, nodeType(pDecoded));
                const auto* pDecodedProject = (const SProjectPhysiNode*)pDecoded;
                RemoteSubqueryReferences decodedReferences;
                nodesWalkExprs(pDecodedProject->pProjections, collectRemoteSubqueryReferences, &decodedReferences);
                EXPECT_GT(decodedReferences.count, 0);
                EXPECT_EQ(references.firstIndex, decodedReferences.firstIndex);
                EXPECT_TRUE(decodedReferences.sameIndex);
              });
}

TEST_F(PlanSubqeuryTest, duplicateExpressionSubqueriesShareSameConsumerForm) {
  useDb("root", "test");
  for (const char* sql : {
           "SELECT c1 IN (SELECT c1 FROM t1), c1 IN (SELECT c1 FROM t1) FROM t1",
           "SELECT EXISTS (SELECT c1 FROM t1), EXISTS (SELECT c1 FROM t1) FROM t1",
           "SELECT c1 = ANY (SELECT c1 FROM t1), c1 = ANY (SELECT c1 FROM t1) FROM t1",
           "SELECT c1 <> ALL (SELECT c1 FROM t1), c1 <> ALL (SELECT c1 FROM t1) FROM t1"}) {
    SCOPED_TRACE(sql);
    runFullPlan(sql, [](const SQueryPlan* pPlan) {
      EXPECT_EQ(1, LIST_LENGTH(pPlan->pChildren));
      EXPECT_EQ(0, LIST_LENGTH(pPlan->pCorrelationTemplates));
    });
  }
}

TEST_F(PlanSubqeuryTest, duplicateExpressionSubqueriesRemapNestedDependencies) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT MAX(c1) FROM t1 WHERE c1 > (SELECT AVG(c1) FROM t1)), "
              "(SELECT MAX(c1) FROM t1 WHERE c1 > (SELECT AVG(c1) FROM t1)) FROM t1",
              [](const SQueryPlan* pPlan) {
                // Dependency leaves share a result; parents containing remote expressions remain separate.
                ASSERT_EQ(3, LIST_LENGTH(pPlan->pChildren));
                const auto* pProject =
                    (const SProjectPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_PROJECT);
                ASSERT_NE(nullptr, pProject);
                RemoteSubqueryReferences projections;
                nodesWalkExprs(pProject->pProjections, collectRemoteSubqueryReferences, &projections);
                EXPECT_EQ(2, projections.count);
                EXPECT_FALSE(projections.sameIndex);
                ASSERT_GE(projections.firstIndex, 0);
                ASSERT_LT(projections.firstIndex, LIST_LENGTH(pPlan->pChildren));
                RemoteSubqueryReferences dependencies;
                SNode* pChild = nullptr;
                FOREACH(pChild, pPlan->pChildren) {
                  const auto* pScan =
                      (const SScanPhysiNode*)findPhysiNodeInPlan((const SQueryPlan*)pChild,
                                                               QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN);
                  ASSERT_NE(nullptr, pScan);
                  nodesWalkExpr(pScan->node.pConditions, collectRemoteSubqueryReferences, &dependencies);
                }
                ASSERT_EQ(2, dependencies.count);
                EXPECT_TRUE(dependencies.sameIndex);
                EXPECT_GE(dependencies.firstIndex, 0);
                EXPECT_LT(dependencies.firstIndex, LIST_LENGTH(pPlan->pChildren));
                EXPECT_NE(projections.firstIndex, dependencies.firstIndex);
              });
}

TEST_F(PlanSubqeuryTest, duplicateExpressionSubqueriesKeepDifferentInputs) {
  useDb("root", "test");
  for (const char* sql : {
           "SELECT (SELECT MAX(c1) FROM t1 WHERE c1 > 1), "
           "(SELECT MAX(c1) FROM t1 WHERE c1 > 2) FROM t1",
           "SELECT (SELECT c1 FROM t1 LIMIT 1), (SELECT c1 FROM t1 LIMIT 2) FROM t1",
           "SELECT (SELECT c1 FROM t1 ORDER BY ts ASC LIMIT 1), "
           "(SELECT c1 FROM t1 ORDER BY ts DESC LIMIT 1) FROM t1",
           "SELECT (SELECT MAX(c1) FROM t1), (SELECT MAX(c1) FROM st1s1) FROM t1"}) {
    SCOPED_TRACE(sql);
    runFullPlan(sql, [](const SQueryPlan* pPlan) { EXPECT_EQ(2, LIST_LENGTH(pPlan->pChildren)); });
  }
}

TEST(SubqueryMergeTest, setOperatorOperandRepresentations) {
  SSetOperator* sets[2] = {};
  for (int index = 0; index < 2; ++index) {
    ASSERT_EQ(nodesMakeNode(QUERY_NODE_SET_OPERATOR, reinterpret_cast<SNode**>(&sets[index])), TSDB_CODE_SUCCESS);
    sets[index]->opType = SET_OP_TYPE_UNION_ALL;
    sets[index]->subQType = E_SUB_QUERY_COLUMN;
    for (int operand = 0; operand < 2; ++operand) {
      SSelectStmt* child = nullptr;
      SValueNode* value = nullptr;
      ASSERT_EQ(nodesMakeNode(QUERY_NODE_SELECT_STMT, reinterpret_cast<SNode**>(&child)), TSDB_CODE_SUCCESS);
      ASSERT_EQ(nodesMakeNode(QUERY_NODE_VALUE, reinterpret_cast<SNode**>(&value)), TSDB_CODE_SUCCESS);
      value->node.resType.type = TSDB_DATA_TYPE_INT;
      value->node.resType.bytes = sizeof(int32_t);
      value->translate = true;
      ASSERT_EQ(nodesSetValueNodeValue(value, &operand), TSDB_CODE_SUCCESS);
      ASSERT_EQ(nodesListMakeStrictAppend(&child->pProjectionList, reinterpret_cast<SNode*>(value)),
                TSDB_CODE_SUCCESS);
      if (index == 0) {
        ASSERT_EQ(nodesListMakeStrictAppend(&sets[index]->pOperands, reinterpret_cast<SNode*>(child)),
                  TSDB_CODE_SUCCESS);
      } else if (operand == 0) {
        sets[index]->pLeft = reinterpret_cast<SNode*>(child);
      } else {
        sets[index]->pRight = reinterpret_cast<SNode*>(child);
      }
    }
  }
  EXPECT_TRUE(planSubqueryCanShare(reinterpret_cast<SNode*>(sets[0]), reinterpret_cast<SNode*>(sets[1])));
  SNode* flatCopy = nullptr;
  ASSERT_EQ(nodesCloneNode(reinterpret_cast<SNode*>(sets[0]), &flatCopy), TSDB_CODE_SUCCESS);
  auto* changed = reinterpret_cast<SSelectStmt*>(setOperatorChildAt(reinterpret_cast<SSetOperator*>(flatCopy), 1));
  int32_t changedValue = 99;
  ASSERT_EQ(nodesSetValueNodeValue(reinterpret_cast<SValueNode*>(nodesListGetNode(changed->pProjectionList, 0)),
                                  &changedValue), TSDB_CODE_SUCCESS);
  EXPECT_FALSE(planSubqueryCanShare(reinterpret_cast<SNode*>(sets[0]), flatCopy));
  EXPECT_FALSE(planSubqueryCanShare(reinterpret_cast<SNode*>(sets[1]), flatCopy));
  nodesDestroyNode(flatCopy);
  nodesDestroyNode(reinterpret_cast<SNode*>(sets[0]));
  nodesDestroyNode(reinterpret_cast<SNode*>(sets[1]));
}

TEST_F(PlanSubqeuryTest, duplicateExpressionSubqueriesKeepDifferentUnionOperands) {
  useDb("root", "test");
  for (const char* sql : {
           "SELECT (SELECT MAX(s.c1) FROM (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1) s), "
           "(SELECT MAX(d.c1) FROM (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM st1s1) d) FROM t1",
           "SELECT c1 IN (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1 WHERE c1 > 1), "
           "c1 IN (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1 WHERE c1 > 2) FROM t1",
           "SELECT c1 IN (SELECT c1 FROM t1 WHERE c1 > 1 UNION SELECT c1 FROM t1), "
           "c1 IN (SELECT c1 FROM t1 WHERE c1 > 2 UNION SELECT c1 FROM t1) FROM t1",
           "SELECT c1 IN (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1), "
           "c1 IN (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM st1s1 UNION ALL SELECT c1 FROM t1) FROM t1",
           "SELECT c1 IN (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1), "
           "c1 IN (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1) FROM t1"}) {
    SCOPED_TRACE(sql);
    runFullPlan(sql, [](const SQueryPlan* pPlan) { EXPECT_EQ(2, LIST_LENGTH(pPlan->pChildren)); });
  }
  runFullPlan("SELECT c1 IN (SELECT a.c1 FROM t1 a UNION ALL SELECT b.c1 FROM t1 b "
              "UNION ALL SELECT c.c1 FROM t1 c), c1 IN (SELECT x.c1 FROM t1 x "
              "UNION ALL SELECT y.c1 FROM t1 y UNION ALL SELECT z.c1 FROM t1 z) FROM t1",
              [](const SQueryPlan* pPlan) { EXPECT_EQ(1, LIST_LENGTH(pPlan->pChildren)); });
}

TEST_F(PlanSubqeuryTest, duplicateExpressionSubqueriesKeepDifferentConsumerForms) {
  useDb("root", "test");
  for (const char* sql : {
           "SELECT (SELECT c1 FROM t1 LIMIT 1), c1 IN (SELECT c1 FROM t1 LIMIT 1) FROM t1",
           "SELECT c1 IN (SELECT c1 FROM t1), EXISTS (SELECT c1 FROM t1) FROM t1",
           "SELECT c1 IN (SELECT c1 FROM t1), CAST(c1 AS DOUBLE) IN (SELECT c1 FROM t1) FROM t1",
           "SELECT c1 > ANY (SELECT c1 FROM t1), c1 > ALL (SELECT c1 FROM t1) FROM t1"}) {
    SCOPED_TRACE(sql);
    runFullPlan(sql, [](const SQueryPlan* pPlan) { EXPECT_EQ(2, LIST_LENGTH(pPlan->pChildren)); });
  }
}

TEST_F(PlanSubqeuryTest, duplicateExpressionSubqueriesKeepVolatileAndUserFunctions) {
  useDb("root", "test");
  for (const char* sql : {
           "SELECT (SELECT RAND() FROM t1 LIMIT 1), (SELECT RAND() FROM t1 LIMIT 1) FROM t1",
           "SELECT (SELECT SLEEP(1) FROM t1 LIMIT 1), (SELECT SLEEP(1) FROM t1 LIMIT 1) FROM t1",
           "SELECT (SELECT udf1(c1) FROM t1 LIMIT 1), (SELECT udf1(c1) FROM t1 LIMIT 1) FROM t1"}) {
    SCOPED_TRACE(sql);
    runFullPlan(sql, [](const SQueryPlan* pPlan) { EXPECT_EQ(2, LIST_LENGTH(pPlan->pChildren)); });
  }
}

TEST_F(PlanSubqeuryTest, duplicateExpressionSubqueriesKeepExternalWindowPlans) {
  useDb("root", "test");
  for (const char* sql : {
           "SELECT COUNT(*), (SELECT MAX(c1) FROM t1) a, (SELECT MAX(c1) FROM t1) b FROM t1 "
           "EXTERNAL_WINDOW((SELECT ts, ts + 1000 AS endtime FROM t1) w)",
           "SELECT * FROM (SELECT COUNT(*), (SELECT MAX(c1) FROM t1) a, "
           "(SELECT MAX(c1) FROM t1) b FROM t1 "
           "EXTERNAL_WINDOW((SELECT ts, ts + 1000 AS endtime FROM t1) w)) x",
           "SELECT COUNT(*), MAX(c1), MAX(c1) FROM t1 UNION ALL "
           "SELECT COUNT(*), (SELECT MAX(c1) FROM t1) a, (SELECT MAX(c1) FROM t1) b FROM t1 "
           "EXTERNAL_WINDOW((SELECT ts, ts + 1000 AS endtime FROM t1) w)"}) {
    SCOPED_TRACE(sql);
    runFullPlan(sql,
              [](const SQueryPlan* pPlan) {
                ASSERT_TRUE(pPlan->subqueryDepsKnown);
                EXPECT_EQ(LIST_LENGTH(pPlan->pChildren), taosArrayGetSize(pPlan->pSubqueryDeps));
                int32_t scalarPlans = 0;
                SNode* pChild = nullptr;
                FOREACH(pChild, pPlan->pChildren) {
                  scalarPlans += E_SUB_QUERY_SCALAR == ((const SQueryPlan*)pChild)->subQType;
                }
                EXPECT_EQ(2, scalarPlans);
              });
  }
}

TEST_F(PlanSubqeuryTest, duplicateExpressionSubqueriesKeepStreamPlans) {
  useDb("root", "stream_streamdb");
  runCreateStream("CREATE STREAM stream_streamdb.s_duplicate_subquery INTERVAL(1s) SLIDING(1s) "
                  "FROM stream_triggerdb.st1 INTO stream_outdb.stream_out AS "
                  "SELECT ts, (SELECT MAX(c1) FROM stream_querydb.stream_t2) AS first_value, "
                  "(SELECT MAX(c1) FROM stream_querydb.stream_t2) AS second_value "
                  "FROM stream_querydb.stream_t2",
                  [](const SQueryPlan& plan, const SArray*) {
                    EXPECT_EQ(2, LIST_LENGTH(plan.pChildren));
                    EXPECT_FALSE(plan.subqueryDepsKnown);
                    SNode* child = nullptr;
                    FOREACH(child, plan.pChildren) {
                      EXPECT_FALSE(reinterpret_cast<const SQueryPlan*>(child)->subqueryDepsKnown);
                    }
                  });
}

TEST_F(PlanSubqeuryTest, duplicateExpressionSubqueriesKeepDerivedProjectionBindings) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT x FROM (SELECT CAST(c1 AS INT) AS x, "
              "CAST(c1 + 100 AS INT) AS y FROM t1) s LIMIT 1), "
              "(SELECT x FROM (SELECT CAST(c1 AS INT) AS y, "
              "CAST(c1 + 100 AS INT) AS x FROM t1) s LIMIT 1) FROM t1",
              [](const SQueryPlan* pPlan) { EXPECT_EQ(2, LIST_LENGTH(pPlan->pChildren)); });
}

TEST_F(PlanSubqeuryTest, duplicateExpressionSubqueriesShareRenamedBindings) {
  useDb("root", "test");
  for (const char* sql : {
           "SELECT (SELECT MAX(a.c1) AS x FROM t1 a WHERE a.c1 > 1), "
           "(SELECT MAX(b.c1) AS y FROM test.t1 b WHERE b.c1 > 1) FROM t1",
           "SELECT (SELECT MAX(c1) FROM t1), (SELECT MAX(b.c1) FROM t1 b) FROM t1",
           "SELECT c1 IN (SELECT a.c1 FROM t1 a), c1 IN (SELECT b.c1 FROM t1 b) FROM t1",
           "SELECT EXISTS (SELECT a.c1 FROM t1 a), EXISTS (SELECT b.c1 FROM t1 b) FROM t1",
           "SELECT c1 > ANY (SELECT c1 FROM t1), c1 > ANY (SELECT c1 FROM t1) FROM t1",
           "SELECT c1 > ALL (SELECT c1 FROM t1), c1 > ALL (SELECT c1 FROM t1) FROM t1",
           "SELECT (SELECT MAX(s.x) FROM (SELECT a.c1 AS x FROM t1 a) s), "
           "(SELECT MAX(d.y) FROM (SELECT b.c1 AS y FROM t1 b) d) FROM t1",
           "SELECT (SELECT MAX(s.x) FROM (SELECT s.c1 AS x FROM t1 s) s), "
           "(SELECT MAX(d.y) FROM (SELECT b.c1 AS y FROM t1 b) d) FROM t1",
           "SELECT (SELECT MAX(s.x) FROM (SELECT * FROM (SELECT a.c1 AS x FROM t1 a) z) s), "
           "(SELECT MAX(d.y) FROM (SELECT * FROM (SELECT b.c1 AS y FROM t1 b) z) d) FROM t1",
           "SELECT (SELECT MAX(s.x) FROM (SELECT a.c1 AS x FROM t1 a UNION ALL "
           "SELECT b.c1 AS x FROM t1 b) s), "
           "(SELECT MAX(d.y) FROM (SELECT c.c1 AS y FROM t1 c UNION ALL "
           "SELECT e.c1 AS y FROM t1 e) d) FROM t1",
           "SELECT (SELECT MAX(a.c1) FROM t1 a JOIN t1 b ON a.ts = b.ts), "
           "(SELECT MAX(x.c1) FROM t1 x JOIN t1 y ON x.ts = y.ts) FROM t1"}) {
    SCOPED_TRACE(sql);
    runFullPlan(sql, [](const SQueryPlan* pPlan) {
      ASSERT_EQ(1, LIST_LENGTH(pPlan->pChildren));
      const auto* pProject = (const SProjectPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_PROJECT);
      ASSERT_NE(nullptr, pProject);
      RemoteSubqueryReferences references;
      nodesWalkExprs(pProject->pProjections, collectRemoteSubqueryReferences, &references);
      EXPECT_EQ(2, references.count);
      EXPECT_TRUE(references.sameIndex);
      EXPECT_EQ(0, references.firstIndex);
    });
  }
}

TEST_F(PlanSubqeuryTest, duplicateExpressionSubqueriesKeepSelfJoinRoles) {
  useDb("root", "test");
  for (const char* sql : {
           "SELECT (SELECT MAX(a.c1) FROM t1 a JOIN t1 b ON a.ts = b.ts), "
           "(SELECT MAX(y.c1) FROM t1 x JOIN t1 y ON x.ts = y.ts) FROM t1",
           "SELECT (SELECT MAX(a.c1) FROM t1 a JOIN t1 b ON a.ts = b.ts WHERE a.c1 > 1), "
           "(SELECT MAX(x.c1) FROM t1 x JOIN t1 y ON x.ts = y.ts WHERE y.c1 > 1) FROM t1",
           "SELECT (SELECT MAX(s.x) FROM (SELECT c1 AS x, c1 + 100 AS y FROM t1) s), "
           "(SELECT MAX(d.x) FROM (SELECT c1 AS y, c1 + 100 AS x FROM t1) d) FROM t1"}) {
    SCOPED_TRACE(sql);
    runFullPlan(sql, [](const SQueryPlan* pPlan) { EXPECT_EQ(2, LIST_LENGTH(pPlan->pChildren)); });
  }
}

TEST_F(PlanSubqeuryTest, duplicateExpressionSubqueriesShareAcrossOperatorStages) {
  useDb("root", "test");
  for (const char* sql : {
           "SELECT (SELECT MAX(c1) FROM t1), COUNT(*) FROM t1 GROUP BY (SELECT MAX(c1) FROM t1)",
           "SELECT c1, SUM(c1), (SELECT MAX(c1) FROM t1) FROM t1 GROUP BY c1 "
           "HAVING SUM(c1) >= (SELECT MAX(c1) FROM t1)",
           "SELECT c1, (SELECT MAX(c1) FROM t1) FROM t1 ORDER BY (SELECT MAX(c1) FROM t1), ts",
           "SELECT c1, (SELECT MAX(c1) FROM t1) FROM t1 PARTITION BY (SELECT MAX(c1) FROM t1)",
           "SELECT SUM((SELECT MAX(c1) FROM t1)), MAX((SELECT MAX(c1) FROM t1)) FROM t1",
           "SELECT CASE WHEN c1 < (SELECT MAX(c1) FROM t1) THEN (SELECT MAX(c1) FROM t1) ELSE c1 END FROM t1",
           "SELECT r.c1, (SELECT MAX(c1) FROM t1) FROM t1 r JOIN t1 j "
           "ON r.ts = j.ts AND r.c1 <= (SELECT MAX(c1) FROM t1)",
           "SELECT x.s, y.s FROM (SELECT ts, (SELECT MAX(c1) FROM t1) AS s FROM t1) x "
           "JOIN (SELECT ts, (SELECT MAX(c1) FROM t1) AS s FROM t1) y ON x.ts = y.ts",
           "SELECT c1, (SELECT MAX(c1) FROM t1) FROM t1 WHERE c1 = 1 UNION ALL "
           "SELECT c1, (SELECT MAX(c1) FROM t1) FROM t1 WHERE c1 = 2",
           "SELECT COUNT(*), (SELECT MAX(c1) FROM t1) FROM t1 INTERVAL(10s) "
           "HAVING COUNT(*) < (SELECT MAX(c1) FROM t1)"}) {
    SCOPED_TRACE(sql);
    runFullPlan(sql, [](const SQueryPlan* pPlan) {
      EXPECT_EQ(1, LIST_LENGTH(pPlan->pChildren));
      EXPECT_EQ(0, LIST_LENGTH(pPlan->pCorrelationTemplates));
    });
  }
}

TEST_F(PlanSubqeuryTest, duplicatePredicateSubqueriesShareAcrossOperatorStages) {
  useDb("root", "test");
  for (const char* sql : {
           "SELECT EXISTS (SELECT c1 FROM t1) FROM t1 WHERE EXISTS (SELECT c1 FROM t1)",
           "SELECT c1 IN (SELECT c1 FROM t1) FROM t1 GROUP BY c1 HAVING c1 IN (SELECT c1 FROM t1)",
           "SELECT CASE WHEN c1 IN (SELECT c1 FROM t1) THEN 1 "
           "WHEN c1 NOT IN (SELECT c1 FROM t1) THEN 0 ELSE NULL END FROM t1",
           "SELECT c1 IN (SELECT c1 FROM t1) FROM t1 "
           "ORDER BY CASE WHEN c1 IN (SELECT c1 FROM t1) THEN 1 ELSE 0 END",
           "SELECT r.c1 IN (SELECT c1 FROM t1) FROM t1 r JOIN t1 j "
           "ON r.ts = j.ts AND r.c1 IN (SELECT c1 FROM t1)"}) {
    SCOPED_TRACE(sql);
    runFullPlan(sql, [](const SQueryPlan* pPlan) {
      EXPECT_EQ(1, LIST_LENGTH(pPlan->pChildren));
      EXPECT_EQ(0, LIST_LENGTH(pPlan->pCorrelationTemplates));
    });
  }
}

TEST_F(PlanSubqeuryTest, duplicateMixedSubqueriesKeepIndependentCorrelation) {
  useDb("root", "test");
  runFullPlan("SELECT /*+ NO_DECORRELATE() */ (SELECT MAX(a.c1) FROM t1 a), (SELECT MAX(b.c1) FROM t1 b), "
              "(SELECT MAX(h.c1) FROM st1s1 h WHERE h.c1 = r.c1), "
              "(SELECT MAX(h.c1) FROM st1s1 h WHERE h.c1 = r.c1), "
              "r.c1 IN (SELECT c.c1 FROM t1 c), r.c1 IN (SELECT d.c1 FROM t1 d) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(2, LIST_LENGTH(pPlan->pChildren));
                EXPECT_EQ(2, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const auto* pProject =
                    (const SProjectPhysiNode*)findPhysiNodeInPlan(pPlan, QUERY_NODE_PHYSICAL_PLAN_PROJECT);
                ASSERT_NE(nullptr, pProject);
                RemoteSubqueryReferences references;
                nodesWalkExprs(pProject->pProjections, collectRemoteSubqueryReferences, &references);
                EXPECT_EQ(4, references.count);
                EXPECT_FALSE(references.sameIndex);
                EXPECT_EQ(0, references.minIndex);
                EXPECT_EQ(1, references.maxIndex);
              });
}

TEST_F(PlanSubqeuryTest, duplicateOrdinaryDependencySharedWithCorrelatedTemplate) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT MAX(h.c1) FROM st1s1 h WHERE h.c1 = r.c1 "
              "AND h.c1 <= (SELECT MAX(a.c1) FROM t1 a)), "
              "(SELECT MAX(b.c1) FROM t1 b) FROM t1 r",
              [](const SQueryPlan* pPlan) {
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pChildren));
                ASSERT_EQ(1, LIST_LENGTH(pPlan->pCorrelationTemplates));
                const auto* pTemplate =
                    (const SCorrelationTemplateNode*)nodesListGetNode(pPlan->pCorrelationTemplates, 0);
                SNode* pDecoded = nullptr;
                ASSERT_EQ(TSDB_CODE_SUCCESS, nodesMsgToNode(pTemplate->pPlan, pTemplate->planLen, &pDecoded));
                std::unique_ptr<SNode, void (*)(SNode*)> decoded(pDecoded, nodesDestroyNode);
                EXPECT_EQ(0, LIST_LENGTH(((SQueryPlan*)decoded.get())->pChildren));
              });
}

TEST_F(PlanSubqeuryTest, duplicateExpressionSubqueriesShareNormalizedVariants) {
  useDb("root", "test");
  for (const char* sql : {
           "SELECT (SELECT COUNT(*) FROM t1), (SELECT COUNT(1) FROM t1) FROM t1",
           "SELECT (SELECT MAX(c1) FROM t1 WHERE c1 BETWEEN 1 AND 2), "
           "(SELECT MAX(c1) FROM t1 WHERE c1 >= 1 AND c1 <= 2) FROM t1",
           "SELECT c1 IN (SELECT c1 FROM t1), c1 = ANY (SELECT c1 FROM t1) FROM t1",
           "SELECT c1 = ANY (SELECT c1 FROM t1), c1 IN (SELECT c1 FROM t1) FROM t1",
           "SELECT c1 NOT IN (SELECT c1 FROM t1), c1 <> ALL (SELECT c1 FROM t1) FROM t1",
           "SELECT c1 <> ALL (SELECT c1 FROM t1), c1 NOT IN (SELECT c1 FROM t1) FROM t1",
           "SELECT c1 IN (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1), "
           "c1 = ANY (SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t1) FROM t1",
           "SELECT c1 = ALL (SELECT c1 FROM t1), "
           "c1 <> ANY (SELECT c1 FROM t1) FROM t1"}) {
    SCOPED_TRACE(sql);
    runFullPlan(sql, [](const SQueryPlan* pPlan) {
      EXPECT_EQ(1, LIST_LENGTH(pPlan->pChildren));
      EXPECT_EQ(0, LIST_LENGTH(pPlan->pCorrelationTemplates));
    });
  }
}

TEST_F(PlanSubqeuryTest, independentJobsHaveEmptyDependencyLists) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT AVG(c1) FROM t1), (SELECT MAX(c1) FROM t1), "
              "(SELECT MIN(c1) FROM t1), (SELECT SUM(c1) FROM t1) FROM t1",
              [](const SQueryPlan* plan) {
                ASSERT_TRUE(plan->subqueryDepsKnown);
                ASSERT_EQ(LIST_LENGTH(plan->pChildren), 4);
                EXPECT_EQ(taosArrayGetSize(plan->pSubqueryDeps), 4);
                SNode* child = nullptr;
                FOREACH(child, plan->pChildren) {
                  const auto* subplan = reinterpret_cast<const SQueryPlan*>(child);
                  EXPECT_TRUE(subplan->subqueryDepsKnown);
                  EXPECT_EQ(taosArrayGetSize(subplan->pSubqueryDeps), 0);
                }
              });
}

TEST_F(PlanSubqeuryTest, sqlWindowScalarSubqueriesKeepDependencies) {
  useDb("root", "test");
  for (const char* sql : {
           "SELECT SUM((SELECT MAX(c1) FROM t1)) OVER () FROM t1",
           "SELECT SUM(c1 + (SELECT MAX(c1) FROM t1)) OVER "
           "(PARTITION BY c2 ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t1"}) {
    SCOPED_TRACE(sql);
    runFullPlan(sql, [](const SQueryPlan* plan) {
      ASSERT_TRUE(plan->subqueryDepsKnown);
      ASSERT_EQ(LIST_LENGTH(plan->pChildren), 1);
      ASSERT_EQ(taosArrayGetSize(plan->pSubqueryDeps), 1);
      EXPECT_EQ(*static_cast<int32_t*>(taosArrayGet(plan->pSubqueryDeps, 0)), 0);
      const auto* child =
          reinterpret_cast<const SQueryPlan*>(nodesListGetNode(plan->pChildren, 0));
      ASSERT_TRUE(child->subqueryDepsKnown);
      EXPECT_EQ(taosArrayGetSize(child->pSubqueryDeps), 0);
      EXPECT_NE(findPhysiNodeInPlan(plan, QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC), nullptr);
    });
  }
}

TEST_F(PlanSubqeuryTest, sqlWindowSharedScalarReferenceUsesFinalIndex) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT MAX(c1) FROM t1), "
              "SUM(c1 + (SELECT MAX(c1) FROM t1)) OVER () FROM t1",
              [](const SQueryPlan* plan) {
                ASSERT_EQ(LIST_LENGTH(plan->pChildren), 1);
                ASSERT_TRUE(plan->subqueryDepsKnown);
                ASSERT_EQ(taosArrayGetSize(plan->pSubqueryDeps), 1);
                EXPECT_EQ(*static_cast<int32_t*>(taosArrayGet(plan->pSubqueryDeps, 0)), 0);
                const auto* window = reinterpret_cast<const SWindowFuncPhysiNode*>(
                    findPhysiNodeInPlan(plan, QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC));
                ASSERT_NE(window, nullptr);
                RemoteSubqueryReferences references;
                nodesWalkExprs(window->pExprs, collectRemoteSubqueryReferences, &references);
                nodesWalkExprs(window->pFuncs, collectRemoteSubqueryReferences, &references);
                ASSERT_EQ(references.count, 1);
                EXPECT_EQ(references.firstIndex, 0);
              });
}

TEST_F(PlanSubqeuryTest, sharedProducerDependenciesAreUniqueAndOrdered) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT MAX(c1) FROM t1 WHERE c1 > (SELECT AVG(c1) FROM t1)), "
              "(SELECT MIN(c1) FROM t1 WHERE c1 > (SELECT AVG(c1) FROM t1)) FROM t1",
              [](const SQueryPlan* plan) {
                ASSERT_TRUE(plan->subqueryDepsKnown);
                ASSERT_EQ(LIST_LENGTH(plan->pChildren), 3);
                int32_t index = 0;
                SNode* child = nullptr;
                FOREACH(child, plan->pChildren) {
                  const auto* subplan = reinterpret_cast<const SQueryPlan*>(child);
                  ASSERT_TRUE(subplan->subqueryDepsKnown);
                  ASSERT_EQ(taosArrayGetSize(subplan->pSubqueryDeps), index == 0 ? 0 : 1);
                  if (index > 0) EXPECT_EQ(*static_cast<int32_t*>(taosArrayGet(subplan->pSubqueryDeps, 0)), 0);
                  ++index;
                }
                EXPECT_EQ(taosArrayGetSize(plan->pSubqueryDeps), 2);
              });
}

TEST_F(PlanSubqeuryTest, independentJoinInputCanRunBeforeScalarSubquery) {
  useDb("root", "test");
  runFullPlan("SELECT a.c1, b.c1, (SELECT MAX(c1) FROM t1) FROM t1 a JOIN st1s1 b "
              "ON a.ts = b.ts AND a.c1 <= (SELECT MAX(c1) FROM t1) ORDER BY a.ts",
              [](const SQueryPlan* plan) {
                ASSERT_EQ(LIST_LENGTH(plan->pChildren), 1);
                int independent = 0;
                int consumers = 0;
                SNode* level = nullptr;
                FOREACH(level, plan->pSubplans) {
                  SNode* node = nullptr;
                  FOREACH(node, reinterpret_cast<SNodeListNode*>(level)->pNodeList) {
                    auto* fragment = reinterpret_cast<SSubplan*>(node);
                    ASSERT_TRUE(fragment->subqueryDepsKnown);
                    if (taosArrayGetSize(fragment->pSubqueryDeps) == 0) {
                      if (!LIST_LENGTH(fragment->pChildren)) ++independent;
                    } else {
                      ASSERT_EQ(taosArrayGetSize(fragment->pSubqueryDeps), 1);
                      EXPECT_EQ(*static_cast<int32_t*>(taosArrayGet(fragment->pSubqueryDeps, 0)), 0);
                      ++consumers;
                    }
                  }
                }
                EXPECT_GT(independent, 0);
                EXPECT_GT(consumers, 0);
              });
}

TEST_F(PlanSubqeuryTest, mixedQuerySchedulesIndependentJobs) {
  useDb("root", "test");
  runFullPlan("SELECT /*+ NO_DECORRELATE() */ (SELECT AVG(c1) FROM t1), (SELECT MIN(c1) FROM t1), "
              "(SELECT MAX(b.c1) FROM t1 b WHERE b.c1 = a.c1) FROM t1 a",
              [](const SQueryPlan* plan) {
                ASSERT_TRUE(plan->subqueryDepsKnown);
                ASSERT_EQ(LIST_LENGTH(plan->pCorrelationTemplates), 1);
                ASSERT_EQ(LIST_LENGTH(plan->pChildren), 2);
                SNode* child = nullptr;
                FOREACH(child, plan->pChildren) {
                  auto* sub = reinterpret_cast<const SQueryPlan*>(child);
                  EXPECT_TRUE(sub->subqueryDepsKnown);
                  EXPECT_EQ(taosArrayGetSize(sub->pSubqueryDeps), 0);
                }
              });
}

TEST_F(PlanSubqeuryTest, templateInputsAreDependenciesOfCaller) {
  useDb("root", "test");
  runFullPlan("SELECT (SELECT MAX(b.c1) FROM t1 b WHERE b.c1 = a.c1 "
              "AND b.c1 <= (SELECT AVG(c1) FROM t1)) FROM t1 a",
              [](const SQueryPlan* plan) {
                ASSERT_EQ(LIST_LENGTH(plan->pChildren), 1);
                ASSERT_EQ(taosArrayGetSize(plan->pSubqueryDeps), 1);
                EXPECT_EQ(*static_cast<const int32_t*>(taosArrayGet(plan->pSubqueryDeps, 0)), 0);
              });
}

TEST_F(PlanSubqeuryTest, remoteRenderingKeepsRetainedDependenciesInGlobalOrder) {
  useDb("root", "test");
  struct FederatedQueryGuard {
    bool previous = tsFederatedQueryEnable;
    ~FederatedQueryGuard() { tsFederatedQueryEnable = previous; }
  } guard;
  tsFederatedQueryEnable = true;
  std::vector<MockCatalogService::MockExtColDef> columns = {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "timestamp"},
      {"v", TSDB_DATA_TYPE_INT, false, true, false, "int"},
  };
  g_mockCatalogService->createExtSource("job_remote", EXT_SOURCE_MYSQL, "127.0.0.1", 1, "fake_user", "fake_db");
  g_mockCatalogService->createExtTable("job_remote", "fake_db", "", "metrics", columns);
  for (const char* sql : {
           "SELECT MAX(v) FROM job_remote.fake_db.metrics WHERE v > (SELECT AVG(v) FROM job_remote.fake_db.metrics)",
           "SELECT v FROM job_remote.fake_db.metrics WHERE v IN (SELECT v FROM job_remote.fake_db.metrics "
           "WHERE v > (SELECT AVG(c1) FROM t1))",
           "SELECT (SELECT MAX(v) FROM job_remote.fake_db.metrics WHERE v > (SELECT AVG(c1) FROM t1)), "
           "(SELECT AVG(c1) FROM t1) FROM t1"}) {
    SCOPED_TRACE(sql);
    runFullPlan(sql, [sql](const SQueryPlan* plan) {
      int32_t count = LIST_LENGTH(plan->pChildren);
      bool localDependency = false;
      for (int32_t index = 0; index <= count; ++index) {
        const auto* job = index == count ? plan :
            reinterpret_cast<const SQueryPlan*>(nodesListGetNode(plan->pChildren, index));
        ASSERT_TRUE(job->subqueryDepsKnown);
        for (int32_t i = 0; i < taosArrayGetSize(job->pSubqueryDeps); ++i) {
          int32_t dependency = *static_cast<int32_t*>(taosArrayGet(job->pSubqueryDeps, i));
          ASSERT_GE(dependency, 0);
          ASSERT_LT(dependency, index);
          const auto* producer = reinterpret_cast<const SQueryPlan*>(nodesListGetNode(plan->pChildren, dependency));
          localDependency |= nullptr != findPhysiNodeInPlan(producer, QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN);
          for (int32_t j = 0; j < i; ++j) {
            EXPECT_NE(dependency, *static_cast<int32_t*>(taosArrayGet(job->pSubqueryDeps, j)));
          }
        }
      }
      if (nullptr != strstr(sql, "AVG(c1)")) EXPECT_TRUE(localDependency);
    });
  }
}

TEST_F(PlanSubqeuryTest, decorrelateScalarAggregate) {
  useDb("root", "test");
  runFullPlan("SELECT a.ts, (SELECT AVG(r.c1) FROM st1 r WHERE r.c1=a.c1 AND r.c1>0 "
              "AND r.ts>=1700000000000) FROM t1 a",
              [](const SQueryPlan* plan) {
                EXPECT_EQ(0, LIST_LENGTH(plan->pCorrelationTemplates));
                const auto* join = reinterpret_cast<const SHashJoinPhysiNode*>(
                    findPhysiNodeInPlan(plan, QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN));
                ASSERT_NE(nullptr, join);
                EXPECT_EQ(JOIN_TYPE_LEFT, join->joinType);
                EXPECT_NE(nullptr, findPhysiNodeInPlan(plan, QUERY_NODE_PHYSICAL_PLAN_HASH_AGG));
              });
}

TEST_F(PlanSubqeuryTest, decorrelateRetainsRangeTemplate) {
  useDb("root", "test");
  for (bool mixed : {false, true}) {
    std::string sql = "SELECT (SELECT MAX(r.c1) FROM st1 r WHERE r.c1<a.c1)";
    if (mixed) sql += ", (SELECT AVG(r.c1) FROM st1 r WHERE r.c1=a.c1)";
    runFullPlan(sql + " FROM t1 a", [mixed](const SQueryPlan* plan) {
      EXPECT_EQ(1, LIST_LENGTH(plan->pCorrelationTemplates));
      EXPECT_EQ(mixed, nullptr != findPhysiNodeInPlan(plan, QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN));
    });
  }
}

TEST_F(PlanSubqeuryTest, decorrelateChecksScalarCardinalityAtCall) {
  useDb("root", "test");
  for (bool where : {false, true}) {
    const std::string scalar = "(SELECT r.c1 FROM st1 r WHERE r.c1=a.c1)";
    std::string sql = where ? "SELECT a.c1 FROM t1 a WHERE " + scalar + ">1"
                            : "SELECT " + scalar + " FROM t1 a WHERE a.c1>1";
    runFullPlan(sql, [where](const SQueryPlan* plan) {
      EXPECT_EQ(0, LIST_LENGTH(plan->pCorrelationTemplates));
      const auto* check = findPhysiNodeInPlan(plan, QUERY_NODE_PHYSICAL_PLAN_SCALAR_CHECK);
      ASSERT_NE(nullptr, check);
      EXPECT_EQ(where, check->pConditions != nullptr);
      ASSERT_EQ(1, LIST_LENGTH(check->pChildren));
      EXPECT_EQ(QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN, nodeType(nodesListGetNode(check->pChildren, 0)));
    });
  }
}

TEST_F(PlanSubqeuryTest, decorrelateRespectsCountAndLimitSemantics) {
  useDb("root", "test");
  const std::string count = "(SELECT COUNT(*) FROM st1 r WHERE r.c1=a.c1)";
  for (const std::string predicate : {" > 0", " >= 1", " = 1", " = 0", " IS NULL"}) {
    bool needsTemplate = predicate == " = 0" || predicate == " IS NULL";
    runFullPlan("SELECT a.ts FROM t1 a WHERE " + count + predicate, [needsTemplate](const SQueryPlan* plan) {
      EXPECT_EQ(needsTemplate ? 1 : 0, LIST_LENGTH(plan->pCorrelationTemplates));
    });
  }
  runFullPlan("SELECT " + count + ", (SELECT r.c1 FROM st1 r WHERE r.c1=a.c1) FROM t1 a LIMIT 1",
              [](const SQueryPlan* plan) { EXPECT_EQ(2, LIST_LENGTH(plan->pCorrelationTemplates)); });
}

TEST_F(PlanSubqeuryTest, noDecorrelateHintScope) {
  useDb("root", "test");
  struct HintCase {
    const char* outer;
    const char* inner;
    bool expectJoin;
  };
  const HintCase cases[] = {
      {"", "", true},
      {"/*+ nO_dEcOrReLaTe() */", "", false},
      {"", "/*+ NO_DECORRELATE() */", false},
      {"/*+ NO_DECORRELATE() */", "/*+ NO_DECORRELATE() */", false},
      {"/*+ NO_CONCURRENT_LAST_SCAN() NO_DECORRELATE() */", "", false},
      {"/*+ NO_DECORRELATE */", "", true},
      {"/*+ NO_DECORRELATE(1) */", "", true},
      {"/*+ NO_DECORRELATE(,) */", "", true},
  };
  for (const auto& test : cases) {
    const std::string sql = std::string("SELECT ") + test.outer + " a.ts, (SELECT " + test.inner +
                            " AVG(r.c1) FROM st1 r WHERE r.c1=a.c1) FROM t1 a";
    SCOPED_TRACE(sql);
    runFullPlan(sql, [&](const SQueryPlan* plan) {
      EXPECT_EQ(test.expectJoin ? 0 : 1, LIST_LENGTH(plan->pCorrelationTemplates));
      EXPECT_EQ(test.expectJoin, findPhysiNodeInPlan(plan, QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN) != nullptr);
    });
  }

  for (bool hintOuter : {false, true}) {
    std::string sql = hintOuter ? "SELECT /*+ NO_DECORRELATE() */ " : "SELECT ";
    sql += "(SELECT /*+ NO_DECORRELATE() */ AVG(r.c1) FROM st1 r WHERE r.c1=a.c1), "
           "(SELECT AVG(r.c1) FROM st1 r WHERE r.c1=a.c1) FROM t1 a";
    SCOPED_TRACE(sql);
    runFullPlan(sql, [hintOuter](const SQueryPlan* plan) {
      EXPECT_EQ(hintOuter ? 2 : 1, LIST_LENGTH(plan->pCorrelationTemplates));
      EXPECT_EQ(!hintOuter, findPhysiNodeInPlan(plan, QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN) != nullptr);
    });
  }
}

TEST_F(PlanSubqeuryTest, preprocessQuantifierTypesAndSharing) {
  useDb("root", "test");
  for (const auto& example : std::vector<std::pair<std::string, ESubQueryType>>{
           {"c1 = all (select c1 from t1)", E_SUB_QUERY_COLUMN_NEG},
           {"c1 != some (select c1 from t1)", E_SUB_QUERY_COLUMN_NEG},
           {"c3 != any (select c1 from t1)", E_SUB_QUERY_COLUMN_NEG},
           {"c1 = all (select c2 from t1)", E_SUB_QUERY_COLUMN_DEDUP},
           {"c1 in (select c2 from t1)", E_SUB_QUERY_COLUMN_DEDUP},
           {"cast(c1 as tinyint) in (select cast(c1 as bigint unsigned) from t1)", E_SUB_QUERY_COLUMN},
           {"cast(c1 as bigint unsigned) in (select c1 from t1)", E_SUB_QUERY_COLUMN},
           {"cast(1 as bigint unsigned) = all (select cast(c1 as bigint unsigned) from t1)", E_SUB_QUERY_COLUMN},
           {"c4 in (select c4 from t1)", E_SUB_QUERY_COLUMN},
           {"cast(c1 as float) not in (select cast(c1 as float) from t1)", E_SUB_QUERY_COLUMN},
           {"c4 in (select c1 from t1)", E_SUB_QUERY_COLUMN},
           {"c4 = all (select c4 from t1)", E_SUB_QUERY_COLUMN},
           {"c4 != any (select c2 from t1)", E_SUB_QUERY_COLUMN},
           {"c1 in (select c1 from t1)", E_SUB_QUERY_COLUMN_DEDUP}}) {
    SCOPED_TRACE(example.first);
    runFullPlan("select " + example.first + " from t1", [&](const SQueryPlan* plan) {
      ASSERT_EQ(1, LIST_LENGTH(plan->pChildren));
      EXPECT_EQ(example.second, ((SQueryPlan*)nodesListGetNode(plan->pChildren, 0))->subQType);
    });
  }
  runFullPlan("select c1 in (select c1 from t1), c1 = all (select c1 from t1), "
              "c1 != any (select c1 from t1) from t1", [](const SQueryPlan* plan) {
    ASSERT_EQ(2, LIST_LENGTH(plan->pChildren));
    SNode* child;
    int neg = 0;
    FOREACH(child, plan->pChildren) neg += ((SQueryPlan*)child)->subQType == E_SUB_QUERY_COLUMN_NEG;
    EXPECT_EQ(1, neg);
  });
}

TEST_F(PlanSubqeuryTest, preprocessPositiveWhereConsumerModes) {
  useDb("root", "test");
  const std::string rhs = "(select c1 from t1)";
  for (const auto& item : std::vector<std::pair<std::string, ESubQueryType>>{
           {"(c1 in " + rhs + ") or c1 > 2", E_SUB_QUERY_COLUMN_IN_TRUE_ONLY},
           {"c1 != any " + rhs, E_SUB_QUERY_COLUMN_NEG_ANY_TRUE_ONLY},
           {"c1 = all " + rhs, E_SUB_QUERY_COLUMN_NEG_ALL_TRUE_ONLY},
           {"c1 not in " + rhs + " and c1 > 2", E_SUB_QUERY_COLUMN_NOT_IN_TRUE_ONLY},
           {"not (c1 not in " + rhs + ")", E_SUB_QUERY_COLUMN_DEDUP},
           {"(case when c1 in " + rhs + " then 1 end) is null", E_SUB_QUERY_COLUMN_DEDUP},
           {"(case when c1 in " + rhs + " then true else false end) = false", E_SUB_QUERY_COLUMN_DEDUP},
           {"case when c1 in " + rhs + " then 1 else 0 end = 1", E_SUB_QUERY_COLUMN_DEDUP}}) {
    SCOPED_TRACE(item.first);
    runFullPlan("select c1 from t1 where " + item.first, [&](const SQueryPlan* plan) {
      ASSERT_EQ(1, LIST_LENGTH(plan->pChildren));
      EXPECT_EQ(item.second, ((SQueryPlan*)nodesListGetNode(plan->pChildren, 0))->subQType);
    });
  }
  for (const auto& item : std::vector<std::pair<std::string, int>>{
           {"select c1 in " + rhs + " from t1 where c1 in " + rhs, 2},
           {"select ts from t1 where c1 in " + rhs + " or c1 not in " + rhs, 2},
           {"select ts from t1 where c1 = all " + rhs + " or c1 != any " + rhs, 2},
           {"select ts from t1 where c1 not in " + rhs + " and cast(c1 + 1 as int) not in " + rhs, 1}}) {
    SCOPED_TRACE(item.first);
    runFullPlan(item.first, [&](const SQueryPlan* plan) { EXPECT_EQ(item.second, LIST_LENGTH(plan->pChildren)); });
  }
}

static void inspectSubquerySortLimit(const SPhysiNode* node, bool* sort, int64_t* limit) {
  if (!node) return;
  if (nodeType(node) == QUERY_NODE_PHYSICAL_PLAN_SORT) *sort = true;
  if (node->pLimit) {
    // A distributed TOP-N also has a local limit of limit + offset.
    auto value = ((SLimitNode*)node->pLimit)->limit->datum.i;
    if (*limit < 0 || value < *limit) *limit = value;
  }
  SNode* child;
  FOREACH(child, node->pChildren) inspectSubquerySortLimit((const SPhysiNode*)child, sort, limit);
}

TEST_F(PlanSubqeuryTest, preprocessSortAndLimit) {
  useDb("root", "test");
  struct Example {
    const char* expr;
    bool sort;
    int64_t limit;
  };
  for (const Example& e : {
           Example{"exists (select c1 from t1 order by c1)", false, 1},
           Example{"not exists (select c1 from t1 order by c1 limit 5 offset 2)", true, 1},
           Example{"exists (select c1 from t1 union all select c1 from t1 order by c1 limit 5)", false, 1},
           Example{"exists (select c1 from t1 union all select c1 from t1 order by c1 limit 5 offset 2)", true, 1},
           Example{"c1 in (select c1 from t1 order by c1)", false, -1},
           Example{"c1 != any (select c1 from t1 order by c1)", false, -1},
           Example{"c1 < all (select c1 from t1 order by c1)", false, -1},
           Example{"c4 in (select c4 from t1 order by c1)", true, -1},
           Example{"c4 in (select c1 from t1 order by c1)", true, -1},
           Example{"c4 != any (select c4 from t1 order by c1)", true, -1},
           Example{"c1 in (select cast(c1 + rand(1) * 100 as int) from t1 order by c1 desc)", true, -1},
           Example{"c1 < all (select c1 + rand(1) from t1 order by c1 desc)", true, -1},
           Example{"c1 < all (select c1 from t1 order by c1 limit 2 offset 1)", true, 2},
           Example{"c1 in (select c1 from t1 order by c1 limit 5)", true, 5}}) {
    SCOPED_TRACE(e.expr);
    runFullPlan(std::string("select ") + e.expr + " from t1", [&](const SQueryPlan* plan) {
      ASSERT_EQ(1, LIST_LENGTH(plan->pChildren));
      auto* sub = (const SQueryPlan*)nodesListGetNode(plan->pChildren, 0);
      bool sort = false;
      int64_t limit = -1;
      SNode* level;
      FOREACH(level, sub->pSubplans) {
        SNode* fragment;
        FOREACH(fragment, ((SNodeListNode*)level)->pNodeList) {
          inspectSubquerySortLimit(((SSubplan*)fragment)->pNode, &sort, &limit);
        }
      }
      EXPECT_EQ(e.sort, sort);
      EXPECT_EQ(e.limit, limit);
    });
  }
}

TEST_F(PlanSubqeuryTest, preprocessExistsRetainsRequiredAggregates) {
  useDb("root", "test");
  for (const auto& example : std::vector<std::pair<std::string, bool>>{
           {"select distinct c1 from t1", false},
           {"select distinct c1 + 1 from t1", true},
           {"select distinct c1 from t1 limit 1 offset 1", true},
           {"select count(*) from t1", true}}) {
    SCOPED_TRACE(example.first);
    runFullPlan("select exists (" + example.first + ") from t1", [&](const SQueryPlan* plan) {
      ASSERT_EQ(1, LIST_LENGTH(plan->pChildren));
      auto* sub = (const SQueryPlan*)nodesListGetNode(plan->pChildren, 0);
      EXPECT_EQ(example.second, findPhysiNodeInPlan(sub, QUERY_NODE_PHYSICAL_PLAN_HASH_AGG) != nullptr);
    });
  }
}

TEST_F(PlanSubqeuryTest, preprocessSetMembershipAggregation) {
  useDb("root", "test");
  for (const auto& example : std::vector<std::pair<std::string, bool>>{
           {"c1 in (select distinct c1 from t1)", false},
           {"c1 in (select distinct c1 from st1)", true},
           {"c1 = all (select distinct c1 from st1)", false},
           {"c1 not in (select c1 from t1 group by c1)", false},
           {"c1 = all (select distinct c1 from t1)", false},
           {"c1 != any (select c1 from t1 union select c1 from t1)", false},
           {"exists (select c1 from t1 union select c1 from t1)", false},
           {"c1 in (select c1 from t1 union select c1 from t1 limit 2 offset 1)", true},
           {"c1 in (select distinct c1 from t1 limit 2)", true},
           {"c1 in (select c1 from t1 group by c1 having count(*) > 1)", true},
           {"c4 in (select distinct c4 from t1)", true}}) {
    SCOPED_TRACE(example.first);
    runFullPlan("select " + example.first + " from t1", [&](const SQueryPlan* plan) {
      ASSERT_EQ(1, LIST_LENGTH(plan->pChildren));
      auto* child = (const SQueryPlan*)nodesListGetNode(plan->pChildren, 0);
      EXPECT_EQ(example.second, findPhysiNodeInPlan(child, QUERY_NODE_PHYSICAL_PLAN_HASH_AGG) != nullptr);
    });
  }
}

TEST_F(PlanSubqeuryTest, preprocessFederatedSubqueryLimits) {
#ifndef TD_ENTERPRISE
  GTEST_SKIP() << "External tables require the enterprise SQL parser";
#else
  useDb("root", "test");
  struct FederatedQueryGuard {
    bool previous = tsFederatedQueryEnable;
    ~FederatedQueryGuard() { tsFederatedQueryEnable = previous; }
  } guard;
  tsFederatedQueryEnable = true;
  g_mockCatalogService->createExtSource("limit_remote", EXT_SOURCE_MYSQL, "127.0.0.1", 1, "user", "db");
  g_mockCatalogService->createExtTable("limit_remote", "db", "", "metrics", {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "timestamp"},
      {"v", TSDB_DATA_TYPE_INT, false, true, false, "int"}});
  for (const std::string& suffix : {std::string(), std::string(" LIMIT 5"), std::string(" ORDER BY v DESC")}) {
    std::string sql = "SELECT EXISTS (SELECT v FROM limit_remote.db.metrics WHERE v > 220" + suffix + ") FROM t1";
    SCOPED_TRACE(sql);
    runFullPlan(sql, [](const SQueryPlan* plan) {
      ASSERT_EQ(1, LIST_LENGTH(plan->pChildren));
      auto* producer = (const SQueryPlan*)nodesListGetNode(plan->pChildren, 0);
      auto* scan = (const SFederatedScanPhysiNode*)findPhysiNodeInPlan(producer, QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN);
      ASSERT_NE(nullptr, scan);
      char* sql = nullptr;
      ASSERT_EQ(0, nodesRemotePlanToSQL((const SLogicNode*)scan->pRemotePlan, EXT_SOURCE_MYSQL, nullptr, &sql));
      ASSERT_NE(nullptr, sql);
      std::string statement(sql);
      taosMemoryFree(sql);
      EXPECT_NE(std::string::npos, statement.find(" LIMIT 1")) << statement;
      EXPECT_EQ(std::string::npos, statement.find("ORDER BY")) << statement;
    });
  }
  for (const char* setOp : {"UNION", "UNION ALL"}) {
    std::string sql = std::string("SELECT EXISTS (SELECT v FROM limit_remote.db.metrics ") + setOp +
                      " SELECT v FROM limit_remote.db.metrics ORDER BY v LIMIT 5) FROM t1";
    SCOPED_TRACE(sql);
    runFullPlan(sql, [](const SQueryPlan* plan) {
      ASSERT_EQ(1, LIST_LENGTH(plan->pChildren));
      auto* producer = (const SQueryPlan*)nodesListGetNode(plan->pChildren, 0);
      auto* scan = (const SFederatedScanPhysiNode*)findPhysiNodeInPlan(producer, QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN);
      ASSERT_NE(nullptr, scan);
      char* sql = nullptr;
      ASSERT_EQ(0, nodesRemotePlanToSQL((const SLogicNode*)scan->pRemotePlan, EXT_SOURCE_MYSQL, nullptr, &sql));
      ASSERT_NE(nullptr, sql);
      std::string statement(sql);
      taosMemoryFree(sql);
      EXPECT_NE(std::string::npos, statement.find("UNION ALL")) << statement;
      EXPECT_NE(std::string::npos, statement.find(" LIMIT 1")) << statement;
      EXPECT_EQ(std::string::npos, statement.find("ORDER BY")) << statement;
    });
  }
  struct DialectCase {
    const char* name;
    EExtSourceType type;
    const char* expected;
  };
  for (const auto& item : {DialectCase{"limit_pg", EXT_SOURCE_POSTGRESQL, " LIMIT 1"},
                           DialectCase{"limit_oracle", EXT_SOURCE_ORACLE, " FETCH FIRST 1 ROWS ONLY"},
                           DialectCase{"limit_sqlserver", EXT_SOURCE_SQLSERVER, "TOP (1)"}}) {
    g_mockCatalogService->createExtSource(item.name, item.type, "127.0.0.1", 1, "user", "db", "public");
    g_mockCatalogService->createExtTable(item.name, "", "", "metrics", {
        {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "timestamp"},
        {"v", TSDB_DATA_TYPE_INT, false, true, false, "int"}});
    runFullPlan(std::string("select exists (select v from ") + item.name + ".metrics) from t1",
                [&](const SQueryPlan* plan) {
      ASSERT_EQ(1, LIST_LENGTH(plan->pChildren));
      auto* producer = (const SQueryPlan*)nodesListGetNode(plan->pChildren, 0);
      auto* scan = (const SFederatedScanPhysiNode*)findPhysiNodeInPlan(producer, QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN);
      ASSERT_NE(nullptr, scan);
      char* text = nullptr;
      ASSERT_EQ(0, nodesRemotePlanToSQL((const SLogicNode*)scan->pRemotePlan, item.type, nullptr, &text));
      ASSERT_NE(nullptr, text);
      std::string statement(text);
      taosMemoryFree(text);
      EXPECT_NE(std::string::npos, statement.find(item.expected)) << statement;
    });
  }
  g_mockCatalogService->createExtSource("limit_influx", EXT_SOURCE_INFLUXDB, "127.0.0.1", 1, "user", "db", "",
                                        R"({"version":"1.8"})");
  g_mockCatalogService->createExtTable("limit_influx", "", "", "metrics", {
      {"ts", TSDB_DATA_TYPE_TIMESTAMP, true, false, false, "Timestamp"},
      {"v", TSDB_DATA_TYPE_BIGINT, false, true, false, "Int64"},
      {"region", TSDB_DATA_TYPE_NCHAR, false, true, true, "Utf8"}});
  struct LimitCase {
    const char* subquery;
    EExtSourceType source;
    const char* remoteLimit;
    int64_t localLimit;
  };
  for (const auto& item : {
           LimitCase{"select v from limit_sqlserver.metrics union select v from limit_sqlserver.metrics",
                     EXT_SOURCE_SQLSERVER, "", 1},
           LimitCase{"select v from limit_influx.metrics", EXT_SOURCE_INFLUXDB, "LIMIT 1", -1},
           LimitCase{"select max(v) from limit_influx.metrics group by region", EXT_SOURCE_INFLUXDB, "", 1},
           LimitCase{"select v from limit_remote.db.metrics order by v desc limit 5 offset 2",
                     EXT_SOURCE_MYSQL, "OFFSET 2", -1}}) {
    SCOPED_TRACE(item.subquery);
    runFullPlan(std::string("select exists (") + item.subquery + ") from t1", [&](const SQueryPlan* plan) {
      ASSERT_EQ(1, LIST_LENGTH(plan->pChildren));
      auto* child = (const SQueryPlan*)nodesListGetNode(plan->pChildren, 0);
      auto* scan = (const SFederatedScanPhysiNode*)findPhysiNodeInPlan(child, QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN);
      ASSERT_NE(nullptr, scan);
      char* text = nullptr;
      ASSERT_EQ(0, nodesRemotePlanToSQL((const SLogicNode*)scan->pRemotePlan, item.source, nullptr, &text));
      ASSERT_NE(nullptr, text);
      std::string statement(text);
      taosMemoryFree(text);
      if (*item.remoteLimit) {
        EXPECT_NE(std::string::npos, statement.find(item.remoteLimit)) << statement;
      } else {
        EXPECT_EQ(std::string::npos, statement.find("TOP (1)")) << statement;
        EXPECT_EQ(std::string::npos, statement.find("LIMIT 1")) << statement;
        bool sorted = false;
        int64_t limit = -1;
        SNode* level;
        FOREACH(level, child->pSubplans) {
          SNode* entry;
          FOREACH(entry, ((const SNodeListNode*)level)->pNodeList) {
            inspectSubquerySortLimit(((const SSubplan*)entry)->pNode, &sorted, &limit);
          }
        }
        EXPECT_EQ(item.localLimit, limit);
      }
    });
  }
  struct OverlayGuard {
    SExtCapSessionOverlay overlay = {};
    ~OverlayGuard() { extCapSessionOverlayDestroy(&overlay); }
  } session;
  ASSERT_EQ(0, extCapSessionOverlayInit(&session.overlay));
  SExtCapDemoteSpec demote = {};
  demote.kind = EXT_DEMOTE_KIND_CLAUSE;
  demote.detail.clauseKind = EXT_CLAUSE_LIMIT;
  ASSERT_EQ(0, extCapOverlayDemote(&session.overlay, &demote));
  runFullPlan("select exists (select v from limit_remote.db.metrics) from t1", [](const SQueryPlan* plan) {
    auto* producer = (const SQueryPlan*)nodesListGetNode(plan->pChildren, 0);
    auto* scan = (const SFederatedScanPhysiNode*)findPhysiNodeInPlan(producer, QUERY_NODE_PHYSICAL_PLAN_FEDERATED_SCAN);
    ASSERT_NE(nullptr, scan);
    ASSERT_NE(nullptr, scan->node.pLimit);
    EXPECT_EQ(1, ((const SLimitNode*)scan->node.pLimit)->limit->datum.i);
    ASSERT_NE(nullptr, scan->pRemotePlan);
    EXPECT_EQ(nullptr, ((const SLogicNode*)scan->pRemotePlan)->pLimit);
  }, &session.overlay);
#endif
}

TEST_F(PlanSubqeuryTest, preprocessMarksOnlyTransparentExchangeConsumers) {
  useDb("root", "test");
  // Local reduction is only valid for an unmodified column slot; a computed
  // expression such as c1 + 1 must not be marked.
  for (const auto& entry : std::vector<std::pair<std::string, bool>>{
           {"select c1 from st1", true},
           // A computed slot on either side of the exchange prevents local reduction.
           {"select c1 + 1 from st1", false}, {"select c1 + 1 from t1", false},
           {"select c1 * 1.0 from st1", false},
           {"select -c1 from st1", false},
           {"select cast(c1 as bigint) from st1", false},
           {"select sum(c1) from st1 group by c2", false},
           {"select c1 from st1 order by ts limit 3 offset 1", false}}) {
    SCOPED_TRACE(entry.first);
    runFullPlan("select /*+ SPLIT_SCAN() */ count(*) from t1 where c1 in (" + entry.first + ")",
                [&](const SQueryPlan* plan) {
      ASSERT_EQ(1, LIST_LENGTH(plan->pChildren));
      auto* producer = (const SQueryPlan*)nodesListGetNode(plan->pChildren, 0);
      int localSources = 0;
      int marked = 0;
      SNode* level;
      FOREACH(level, producer->pSubplans) {
        SNode* fragment;
        FOREACH(fragment, ((const SNodeListNode*)level)->pNodeList) {
          auto* subplan = (const SSubplan*)fragment;
          if (subplan->localBlockExchange) {
            ++localSources;
          }
          if (subplan->localPreprocSubQType != E_SUB_QUERY_NOT_SET) {
            EXPECT_TRUE(subplan->localBlockExchange);
            EXPECT_EQ(producer->subQType, subplan->localPreprocSubQType);
            ++marked;
          }
        }
      }
      ASSERT_GT(localSources, 0);
      EXPECT_EQ(entry.second ? localSources : 0, marked);
    });
  }
}

TEST_F(PlanSubqeuryTest, preprocessPreservesLegacyColumnProducerSort) {
  SPlanContext context = {};
  SLogicSubplan subplan = {};
  SSortLogicNode* sort = nullptr;
  ASSERT_EQ(0, nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SORT, (SNode**)&sort));
  subplan.pNode = &sort->node;
  SNode* scan = nullptr;
  ASSERT_EQ(0, nodesMakeNode(QUERY_NODE_LOGIC_PLAN_SCAN, &scan));
  ASSERT_EQ(0, nodesListMakeStrictAppend(&sort->node.pChildren, scan));
  ((SLogicNode*)scan)->pParent = &sort->node;

  EXPECT_EQ(0, planPreprocessSubqueryLogic(&context, &subplan, E_SUB_QUERY_COLUMN));
  EXPECT_EQ(QUERY_NODE_LOGIC_PLAN_SORT, nodeType(subplan.pNode));
  nodesDestroyNode((SNode*)subplan.pNode);
}

TEST_F(PlanSubqeuryTest, preprocessSkipsPushedDownStreamAndZeroLimit) {
  SPlanContext context = {};
  SProjectLogicNode root = {};
  root.node.type = QUERY_NODE_LOGIC_PLAN_PROJECT;
  SLogicSubplan subplan = {};
  subplan.pNode = &root.node;
  subplan.pushedDown = true;
  EXPECT_EQ(0, planPreprocessSubqueryLogic(&context, &subplan, E_SUB_QUERY_ROWNUM));
  EXPECT_EQ(nullptr, root.node.pLimit);
  subplan.pushedDown = false;
  context.streamCxt.isCalc = true;
  EXPECT_EQ(0, planPreprocessSubqueryLogic(&context, &subplan, E_SUB_QUERY_ROWNUM));
  EXPECT_EQ(nullptr, root.node.pLimit);
  context.streamCxt.isCalc = false;
  SValueNode zero = {};
  SLimitNode limit = {};
  limit.type = QUERY_NODE_LIMIT;
  limit.limit = &zero;
  root.node.pLimit = (SNode*)&limit;
  EXPECT_EQ(0, planPreprocessSubqueryLogic(&context, &subplan, E_SUB_QUERY_ROWNUM));
  EXPECT_EQ(0, zero.datum.i);
}

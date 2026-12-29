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

using namespace std;

class PlanPartitionByTest : public PlannerTestBase {
 protected:
  static const SLogicNode* findInUnaryPlan(const SLogicNode* node,
                                           ENodeType type) {
    while (node != nullptr && nodeType(node) != type) {
      if (LIST_LENGTH(node->pChildren) != 1) return nullptr;
      node = (const SLogicNode*)nodesListGetNode(node->pChildren, 0);
    }
    return node;
  }

  static void checkFunctionAboveMerge(SLogicSubplan* root, bool checkFilter) {
    const auto* function =
        findInUnaryPlan(root->pNode, QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC);
    ASSERT_NE(function, nullptr);
    if (checkFilter) {
      EXPECT_NE(function->pConditions, nullptr);
    }
    EXPECT_NE(findInUnaryPlan(function, QUERY_NODE_LOGIC_PLAN_MERGE), nullptr);
    ASSERT_EQ(LIST_LENGTH(root->pChildren), 1);
    const auto* source =
        (const SLogicSubplan*)nodesListGetNode(root->pChildren, 0);
    EXPECT_EQ(nodeType(source->pNode), QUERY_NODE_LOGIC_PLAN_SCAN);
  }

  static void checkFunctionBelowExchange(SLogicSubplan* root) {
    const auto* exchange = findInUnaryPlan(root->pNode,
                                           QUERY_NODE_LOGIC_PLAN_EXCHANGE);
    ASSERT_NE(exchange, nullptr);
    EXPECT_EQ(exchange->resultDataOrder, DATA_ORDER_LEVEL_NONE);
    EXPECT_EQ(exchange->outputTsOrder, TSDB_ORDER_NONE);
    ASSERT_EQ(LIST_LENGTH(root->pChildren), 1);
    const auto* source =
        (const SLogicSubplan*)nodesListGetNode(root->pChildren, 0);
    EXPECT_EQ(source->subplanType, SUBPLAN_TYPE_SCAN);
    EXPECT_EQ(((const SExchangeLogicNode*)exchange)->srcStartGroupId,
              source->id.groupId);
    ASSERT_EQ(nodeType(source->pNode), QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC);
    EXPECT_NE(source->pNode->pConditions, nullptr);
    EXPECT_EQ(source->pNode->requireDataOrder, DATA_ORDER_LEVEL_IN_GROUP);
  }
};

TEST_F(PlanPartitionByTest, basic) {
  useDb("root", "test");

  run("select * from t1 partition by c1");

  run("select ts, c1 + 1 from st1 partition by c1 + 1");

  run("select ts, jtag->'tag1' from st2 partition by jtag->'tag1'");
}

TEST_F(PlanPartitionByTest, withAggFunc) {
  useDb("root", "test");

  run("select count(*) from t1 partition by c1");

  run("select count(*) from st1 partition by c1");

  run("select sample(c1, 2) from st1 partition by c1");

  run("select count(*), c1 from t1 partition by c1");
}

TEST_F(PlanPartitionByTest, withInterval) {
  useDb("root", "test");

  // normal/child table
  run("select count(*) from t1 partition by c1 interval(10s)");

  run("select count(*), c1 from t1 partition by c1 interval(10s)");
  // super table
  run("select count(*) from st1 partition by tag1, tag2 interval(10s)");

  run("select count(*), tag1 from st1 partition by tag1, tag2 interval(10s)");
}

TEST_F(PlanPartitionByTest, withGroupBy) {
  useDb("root", "test");

  run("SELECT COUNT(*) FROM t1 PARTITION BY c1 GROUP BY c2");

  run("SELECT TBNAME, c1 FROM st1 PARTITION BY TBNAME GROUP BY c1");

  run("SELECT COUNT(*) FROM t1 PARTITION BY TBNAME GROUP BY TBNAME");
}

TEST_F(PlanPartitionByTest, withTimeLineFunc) {
  useDb("root", "test");

  run("SELECT TWA(c1) FROM st1 PARTITION BY c1");

  run("SELECT MAVG(c1, 2) FROM st1 PARTITION BY c1");
}

TEST_F(PlanPartitionByTest, tableFunctionsSplitAtUnorderedExchange) {
  useDb("root", "test");
  for (const char* function : {"diff(c1)", "csum(c1)"}) {
    SCOPED_TRACE(function);
    const string sql = string("select count(*), tag1 from (select ts, ") +
        function + " as d, tag1 from st1 partition by tbname) " +
        "where d <> 1 partition by tag1";
    runWithPostSplitHooks(sql, checkFunctionBelowExchange, nullptr);
  }

  runWithPostSplitHooks(
      "select ts, d from (select ts, csum(c1) as d from st1 "
      "partition by tbname) where d <> 1 order by d, ts",
      checkFunctionBelowExchange, nullptr);
}

TEST_F(PlanPartitionByTest, tableFunctionsFeedUnorderedAggregates) {
  useDb("root", "test");
  const string source =
      " from (select ts, lag(c1) as d, tag1 from st1 partition by tbname) "
      "where d <> 1";
  auto check = [](SLogicSubplan* root) {
    ASSERT_NE(findInUnaryPlan(root->pNode, QUERY_NODE_LOGIC_PLAN_AGG), nullptr);
    checkFunctionBelowExchange(root);
  };
  for (const char* select : {"count(*)", "count(d)", "min(d), max(d)",
                             "min(ts), max(ts), count(*)"}) {
    const string sql = string("select ") + select + source;
    SCOPED_TRACE(sql);
    runWithPostSplitHooks(sql, check, nullptr);
  }
  runWithPostSplitHooks(
      "select min(d), max(d), count(*), count(d), tag1" + source +
          " group by tag1",
      check, nullptr);
}

TEST_F(PlanPartitionByTest, tableFunctionsKeepOrderedAggregateInputs) {
  useDb("root", "test");
  const string source =
      " from (select ts, lag(c1) as d from st1 partition by tbname) "
      "where d <> 1";
  auto check = [](SLogicSubplan* root) {
    checkFunctionAboveMerge(root, true);
  };
  runWithPostSplitHooks("select max(d), ts" + source, check, nullptr);
  runWithPostSplitHooks("select first(d), last(d)" + source, check, nullptr);
  runWithPostSplitHooks(
      "select max(d) from (select lag(cast(c1 as double)) as d from st1 "
      "partition by tbname) where d <> 1",
      check, nullptr);
}

TEST_F(PlanPartitionByTest, sharedTagFunctionsStayAboveMerge) {
  useDb("root", "test");
  for (const char* function : {"diff(c1)", "csum(c1)"}) {
    SCOPED_TRACE(function);
    const string sql = string("select count(*), tag1 from (select ts, ") +
        function + " as d, tag1 from st1 partition by tag1) " +
        "where d <> 1 partition by tag1";
    runWithPostSplitHooks(sql, [](SLogicSubplan* root) {
      checkFunctionAboveMerge(root, true);
    }, nullptr);
  }
}

TEST_F(PlanPartitionByTest, tableFunctionGatherBarriers) {
  useDb("root", "test");
  struct Query {
    const char* function;
    const char* limit;
  };
  const Query queries[] = {{"fill_next(c1)", ""}, {"csum(c1 + rand())", ""},
                           {"csum(c1)", " limit 5"}, {"csum(c1)", " slimit 2"}};
  auto check = [](SLogicSubplan* root) {
    checkFunctionAboveMerge(root, false);
  };
  for (const auto& q : queries) {
    const string sql = string("select count(*), tag1 from (select ts, ") +
        q.function + " as d, tag1 from st1 partition by tbname" + q.limit +
        ") where d <> 1 partition by tag1";
    SCOPED_TRACE(sql);
    runWithPostSplitHooks(sql, check, nullptr);
  }

  runWithPostSplitHooks(
      "select ts, d from (select ts, csum(c1) as d from st1 "
      "partition by tbname) where d <> 1 order by d, ts limit 1", check,
      nullptr);
}

TEST_F(PlanPartitionByTest, tableFunctionsCheckConsumersAboveSortAndAggregate) {
  useDb("root", "test");
  const string source =
      "(select ts, lag(c1) as d, tag1 from st1 partition by tbname)";
  const string sorted = "(select ts, d, tag1 from " + source +
                        " where d <> 1 order by d)";
  const string grouped = "(select count(*) n, tag1 from " + source +
                         " where d <> 1 group by tag1)";
  const string queries[] = {
      "select * from " + sorted + " partition by d slimit 1",
      "select first(tag1), last(tag1) from " + sorted,
      "select * from " + grouped + " limit 2 offset 1",
      "select * from " + grouped + " partition by tag1 slimit 2",
      "select csum(tag1) from " + grouped,
  };
  for (const auto& sql : queries) {
    SCOPED_TRACE(sql);
    runWithPostSplitHooks(sql, [](SLogicSubplan* root) {
      checkFunctionAboveMerge(root, false);
    }, nullptr);
  }
}

TEST_F(PlanPartitionByTest, withSlimit) {
  useDb("root", "test");

  run("SELECT CSUM(c1) FROM st1 PARTITION BY TBNAME SLIMIT 1");
}

TEST_F(PlanPartitionByTest, implicitHavingPlanShape) {
  useDb("root", "test");

  run("SELECT c1 FROM t1 HAVING c1 > 0");
  EXPECT_EQ(1, countRawLogicPlanNode("Partition"));
  EXPECT_EQ(0, countRawLogicPlanNode("Agg"));
  EXPECT_TRUE(rawLogicPlanContains(IMPLICIT_PARTITION_KEY_ALIAS));

  run("SELECT COUNT(*) FROM st1 PARTITION BY TBNAME");
  EXPECT_TRUE(rawLogicPlanHasPartTableAgg());

  run("SELECT COUNT(*) FROM t1 HAVING COUNT(*) > 0");
  EXPECT_EQ(1, countRawLogicPlanNode("Partition"));
  EXPECT_EQ(1, countRawLogicPlanNode("Agg"));
  EXPECT_TRUE(rawLogicPlanContains(IMPLICIT_PARTITION_KEY_ALIAS));
  EXPECT_FALSE(rawLogicPlanHasPartTableAgg());
  EXPECT_FALSE(rawLogicPlanHasPartTagAgg());
}

TEST_F(PlanPartitionByTest, implicitHavingLastKeepsNullGroup) {
  useDb("root", "test");

  run("SELECT LAST(c1) FROM t1 WHERE c2 > 0 "
      "HAVING LAST(c1) IS NULL");
  const string isNotNullOp =
      "\"OpType\":\"" + to_string(OP_TYPE_IS_NOT_NULL) + "\"";
  EXPECT_FALSE(planContains(isNotNullOp));
}

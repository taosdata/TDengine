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
#include "tglobal.h"

using namespace std;

class PlanOtherTest : public PlannerTestBase {};

// Counted rather than asserted per subplan: only the one carrying the scan holds these, and how
// a DELETE is split into subplans is not what these tests are pinning down.
static void expectSubplanTagConds(const SQueryPlan* pPlan, bool expectTagIndexCond, bool expectTagCond) {
  int32_t numOfTagIndexConds = 0;
  int32_t numOfTagConds = 0;
  SNode*  pLevel = nullptr;
  FOREACH(pLevel, pPlan->pSubplans) {
    SNode* pSubplan = nullptr;
    FOREACH(pSubplan, ((SNodeListNode*)pLevel)->pNodeList) {
      if (nullptr != ((SSubplan*)pSubplan)->pTagIndexCond) ++numOfTagIndexConds;
      if (nullptr != ((SSubplan*)pSubplan)->pTagCond) ++numOfTagConds;
    }
  }
  EXPECT_EQ(expectTagIndexCond, numOfTagIndexConds > 0);
  EXPECT_EQ(expectTagCond, numOfTagConds > 0);
}

TEST_F(PlanOtherTest, createTopic) {
  useDb("root", "test");

  run("create topic tp as SELECT * FROM st1");
}

// TODO(smj) : disable for stream, reopen it later
//TEST_F(PlanOtherTest, createSmaIndex) {
//  useDb("root", "test");
//
//  run("CREATE SMA INDEX idx1 ON t1 FUNCTION(MAX(c1), MIN(c3 + 10), SUM(c4)) INTERVAL(10s) DELETE_MARK 1000s");
//
//  run("SELECT SUM(c4) FROM t1 INTERVAL(10s)");
//
//  run("SELECT _WSTART, MIN(c3 + 10) FROM t1 "
//      "WHERE ts BETWEEN TIMESTAMP '2022-04-01 00:00:00' AND TIMESTAMP '2022-04-30 23:59:59.999' INTERVAL(10s)");
//
//  run("SELECT SUM(c4), MAX(c3) FROM t1 INTERVAL(10s)");
//
//  tsQuerySmaOptimize = 0;
//  run("SELECT SUM(c4) FROM t1 INTERVAL(10s)");
//}

TEST_F(PlanOtherTest, explain) {
  useDb("root", "test");

  run("explain SELECT * FROM t1");

  run("explain analyze SELECT * FROM t1");

  run("explain analyze verbose true ratio 0.01 SELECT * FROM t1");
}

TEST_F(PlanOtherTest, show) {
  useDb("root", "test");

  run("SHOW DATABASES");

  run("SHOW TABLE DISTRIBUTED t1");

  run("SHOW TABLE DISTRIBUTED st1");

  run("SHOW DNODE 1 VARIABLES");

  run("SHOW DNODE 1 VARIABLES LIKE '%debug%'");

  run("SHOW TAGS FROM st1s1");

  run("SHOW TABLE TAGS FROM st1");
}

TEST_F(PlanOtherTest, delete) {
  useDb("root", "test");

  run("DELETE FROM t1");

  run("DELETE FROM t1 WHERE ts > now - 2d and ts < now - 1d");

  run("DELETE FROM st1");

  run("DELETE FROM st1 WHERE ts > now - 2d and ts < now - 1d AND tag1 = 10");
}

// With an ordinary column filter the plan drops the count/first/last aggregation and lets the
// deleter derive precise ranges from the scanned rows instead.
TEST_F(PlanOtherTest, deleteColumnFilter) {
  useDb("root", "test");

  run("DELETE FROM t1 WHERE c1 > 10");
  ASSERT_EQ(0, countPlanNode("Agg"));
  ASSERT_TRUE(findPlanNode("Delete"));

  run("DELETE FROM t1 WHERE ts > now - 2d and ts < now - 1d AND c1 > 10");
  ASSERT_EQ(0, countPlanNode("Agg"));
  ASSERT_TRUE(findPlanNode("Delete"));

  run("DELETE FROM st1 WHERE tag1 = 10 AND c1 > 10");
  ASSERT_EQ(0, countPlanNode("Agg"));
  ASSERT_TRUE(findPlanNode("Delete"));

  run("DELETE FROM t1 WHERE c1 > 10 OR c1 < 0");
  ASSERT_EQ(0, countPlanNode("Agg"));
  ASSERT_TRUE(findPlanNode("Delete"));
}

// The index condition has to survive all the way onto the subplan: that is the field
// querytask.c hands to createOperator, which forwards it to getTableListImpl as the tag index
// pre-filter. A DELETE used to lose it in the parser, leaving the vnode to walk every child
// table of the super table in the vgroup.
TEST_F(PlanOtherTest, deleteTagIndexCond) {
  useDb("root", "test");

  runFullPlan("DELETE FROM st3 WHERE ts > now - 2d AND ts < now - 1d AND idxtag = 10",
              [](const SQueryPlan* pPlan) { expectSubplanTagConds(pPlan, true, true); });

  // an unindexed tag still produces the exact condition only
  runFullPlan("DELETE FROM st3 WHERE ts > now - 2d AND tag2 = 'foo'",
              [](const SQueryPlan* pPlan) { expectSubplanTagConds(pPlan, false, true); });

  // a mixed AND keeps both outputs: the index pre-filter only contains the indexed conjunct and
  // the exact condition carries every tag predicate
  runFullPlan("DELETE FROM st3 WHERE ts > now - 2d AND idxtag = 10 AND tag2 = 'foo'",
              [](const SQueryPlan* pPlan) { expectSubplanTagConds(pPlan, true, true); });

  // an OR mixing an indexed and an unindexed tag stays classified as index-eligible, so the
  // exact condition must be present for the index layer's NOT_INDEX fallback to stay correct
  runFullPlan("DELETE FROM st3 WHERE ts > now - 2d AND (idxtag = 10 OR tag2 = 'foo')",
              [](const SQueryPlan* pPlan) { expectSubplanTagConds(pPlan, true, true); });

  runFullPlan("DELETE FROM st3 WHERE ts > now - 2d AND ts < now - 1d",
              [](const SQueryPlan* pPlan) { expectSubplanTagConds(pPlan, false, false); });
}

// A DELETE attaches its TAG conditions to the scan while the ordinary column filter is what sits
// on pConditions and goes through the condition push-down rule. A filter with two or more column
// predicates is a top-level AND, and the rule partitions pConditions into tag outputs that used to
// overwrite the scan's pre-attached tag conditions (they become NULL when pConditions has no tag
// condition). The tag index and the exact tag filter must both survive that pass.
TEST_F(PlanOtherTest, deleteTagIndexCondWithColumnFilter) {
  useDb("root", "test");

  // a single column predicate is not an AND, so the partitioner leaves the tag outputs alone
  runFullPlan("DELETE FROM st3 WHERE ts > now - 2d AND ts < now - 1d AND idxtag = 10 AND c1 > 10",
              [](const SQueryPlan* pPlan) { expectSubplanTagConds(pPlan, true, true); });

  // two column predicates form a top-level AND on the scan's pConditions
  runFullPlan("DELETE FROM st3 WHERE ts > now - 2d AND ts < now - 1d AND idxtag = 10 AND c1 > 10 AND c1 < 20",
              [](const SQueryPlan* pPlan) { expectSubplanTagConds(pPlan, true, true); });

  // same shape without a time range
  runFullPlan("DELETE FROM st3 WHERE idxtag = 10 AND c1 > 10 AND c2 = 'a'",
              [](const SQueryPlan* pPlan) { expectSubplanTagConds(pPlan, true, true); });

  // an OR of column predicates is not an AND, and still preserves the tag conditions
  runFullPlan("DELETE FROM st3 WHERE ts > now - 2d AND idxtag = 10 AND (c1 > 10 OR c1 < 0)",
              [](const SQueryPlan* pPlan) { expectSubplanTagConds(pPlan, true, true); });

  // several tag conditions together with a multi-column filter keep both tag outputs
  runFullPlan("DELETE FROM st3 WHERE idxtag = 10 AND tag2 = 'foo' AND c1 > 10 AND c1 < 20",
              [](const SQueryPlan* pPlan) { expectSubplanTagConds(pPlan, true, true); });

  // an unindexed tag still keeps only the exact condition when combined with a multi-column filter
  runFullPlan("DELETE FROM st3 WHERE ts > now - 2d AND tag2 = 'foo' AND c1 > 10 AND c1 < 20",
              [](const SQueryPlan* pPlan) { expectSubplanTagConds(pPlan, false, true); });

  // a multi-column filter with no tag condition at all must not invent tag conditions
  runFullPlan("DELETE FROM st3 WHERE c1 > 10 AND c1 < 20",
              [](const SQueryPlan* pPlan) { expectSubplanTagConds(pPlan, false, false); });

  // the same shape on another super table whose tag carries no index
  runFullPlan("DELETE FROM st1 WHERE tag1 = 10 AND c1 > 10 AND c1 < 20",
              [](const SQueryPlan* pPlan) { expectSubplanTagConds(pPlan, false, true); });
}

TEST_F(PlanOtherTest, insert) {
  useDb("root", "test");

  run("INSERT INTO t1 SELECT * FROM t1");

  run("INSERT INTO t1 (ts, c1, c2) SELECT ts, c1, c2 FROM st1");

  run("INSERT INTO t1 (ts, c1, c2) SELECT ts, c1, c2 FROM st1s1 UNION ALL SELECT ts, c1, c2 FROM st2");
}

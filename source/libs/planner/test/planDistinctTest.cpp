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

class PlanDistinctTest : public PlannerTestBase {};

TEST_F(PlanDistinctTest, basic) {
  useDb("root", "test");

  // distinct single col
  run("select distinct c1 from t1");
  // distinct col list
  run("select distinct c1, c2 from t1");
}

TEST_F(PlanDistinctTest, expr) {
  useDb("root", "test");

  run("select distinct c1, c2 + 10 from t1");
}

TEST_F(PlanDistinctTest, withOrderBy) {
  useDb("root", "test");

  run("select distinct c1 + 10 a from t1 order by a");
}

TEST_F(PlanDistinctTest, withLimit) {
  useDb("root", "test");

  run("SELECT DISTINCT c1 FROM t1 LIMIT 3");
}

namespace {

struct DistinctPlanNodes {
  bool hasAgg = false;
  bool hasSort = false;
  const STableScanPhysiNode* scan = nullptr;
};

void inspectDistinctPlan(const SPhysiNode* node, DistinctPlanNodes& found) {
  if (node == nullptr) {
    return;
  }
  switch (nodeType(node)) {
    case QUERY_NODE_PHYSICAL_PLAN_HASH_AGG:
      found.hasAgg = true;
      break;
    case QUERY_NODE_PHYSICAL_PLAN_SORT:
      found.hasSort = true;
      break;
    case QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN:
      found.scan = reinterpret_cast<const STableScanPhysiNode*>(node);
      break;
    default:
      break;
  }
  SNode* child = nullptr;
  FOREACH(child, node->pChildren) {
    inspectDistinctPlan(reinterpret_cast<const SPhysiNode*>(child), found);
  }
}

}  // namespace

TEST_F(PlanDistinctTest, rowFunctionsAndPrimaryKey) {
  useDb("root", "test");
  const struct {
    const char* sql;
    bool hasAgg;
    bool hasSort;
    bool checkAscendingScan;
  } cases[] = {
      {"select distinct csum(c1), ts from t1 order by ts", false, false, false},
      {"select distinct csum(c1), ts as ref from t1 order by ref", false, false, false},
      {"select distinct csum(c1) + 1, ts from t1 order by ts", false, false, false},
      {"select distinct csum(c1), ts from t1 order by ts desc", false, true, true},
      {"select distinct csum(c1) from t1", true, false, false},
      {"select distinct abs(c1), ts from t1 order by ts", false, false, false},
      {"select distinct diff(c1), ts from t1 order by ts", false, false, false},
      {"select distinct mavg(c1, 2), ts from t1 order by ts", false, false, false},
      {"select distinct csum(c1), ts from st1 order by ts", true, true, false},
      {"select distinct csum(c1), tbname, ts from st1 order by ts", false, false, false},
      {"select distinct tbname, csum(c1), ts from st1 order by ts, tbname", true, true, false},
  };

  for (const auto& test : cases) {
    SCOPED_TRACE(test.sql);
    runFullPlan(test.sql, [&](const SQueryPlan* plan) {
      DistinctPlanNodes found;
      SNode* level = nullptr;
      FOREACH(level, plan->pSubplans) {
        SNode* subplan = nullptr;
        FOREACH(subplan, reinterpret_cast<SNodeListNode*>(level)->pNodeList) {
          inspectDistinctPlan(reinterpret_cast<SSubplan*>(subplan)->pNode, found);
        }
      }
      EXPECT_EQ(test.hasAgg, found.hasAgg);
      EXPECT_EQ(test.hasSort, found.hasSort);
      if (test.checkAscendingScan) {
        ASSERT_NE(nullptr, found.scan);
        EXPECT_EQ(1, found.scan->scanSeq[0]);
        EXPECT_EQ(0, found.scan->scanSeq[1]);
      }
    });
  }
}

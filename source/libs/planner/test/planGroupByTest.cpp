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
#include "functionMgt.h"

using namespace std;

class PlanGroupByTest : public PlannerTestBase {};

TEST_F(PlanGroupByTest, basic) {
  useDb("root", "test");

  run("SELECT COUNT(*) FROM t1");

  run("SELECT c1, MAX(c3), MIN(c3), COUNT(*) FROM t1 GROUP BY c1");

  run("SELECT c1 + c3, c1 + COUNT(*) FROM t1 WHERE c2 = 'abc' GROUP BY c1, c3");

  run("SELECT c1 + c3, SUM(c4 * c5) FROM t1 WHERE CONCAT(c2, 'wwww') = 'abcwww' GROUP BY c1 + c3");

  run("SELECT SUM(CEIL(c1)) FROM t1 GROUP BY CEIL(c1)");

  run("SELECT COUNT(*) FROM st1");

  run("SELECT c1 FROM st1 GROUP BY c1");

  run("SELECT COUNT(*) FROM st1 GROUP BY c1");

  run("SELECT SUM(c1) FROM st1 GROUP BY c2 HAVING SUM(c1) IS NOT NULL");

  run("SELECT AVG(c1) FROM st1");
}

TEST_F(PlanGroupByTest, withPartitionBy) {
  useDb("root", "test");

  run("SELECT LAST(ts), TBNAME FROM st1 PARTITION BY TBNAME");

  run("SELECT COUNT(*) FROM st1 PARTITION BY c2 GROUP BY c1");
}

TEST_F(PlanGroupByTest, withOrderBy) {
  useDb("root", "test");

  // ORDER BY aggfunc
  run("SELECT COUNT(*), SUM(c1) FROM t1 ORDER BY SUM(c1)");
  // ORDER BY alias of aggfunc
   run("SELECT COUNT(*), SUM(c1) a FROM t1 ORDER BY a");
}

TEST_F(PlanGroupByTest, multiResFunc) {
  useDb("root", "test");

  run("SELECT LAST(*), FIRST(*) FROM t1");

  run("SELECT LAST(*), FIRST(*) FROM t1 GROUP BY c1");
}


TEST_F(PlanGroupByTest, selectFunc) {
  useDb("root", "test");

  // select function
  run("SELECT MAX(c1), MIN(c1) FROM t1");
  // select function for GROUP BY clause
  run("SELECT MAX(c1), MIN(c1) FROM t1 GROUP BY c1");
  // select function along with the columns of select row
  run("SELECT MAX(c1), c2 FROM t1");
  run("SELECT MAX(c1), t1.* FROM t1");
  // select function along with the columns of select row, and with GROUP BY clause
  run("SELECT MAX(c1), c2 FROM t1 GROUP BY c3");
  run("SELECT MAX(c1), t1.* FROM t1 GROUP BY c3");
}

TEST_F(PlanGroupByTest, sampleVolatileInputSlots) {
  useDb("root", "test");
  for (const char* suffix : {"", " INTERVAL(1s)"}) {
    runFullPlan(string("SELECT SAMPLE_M4(SYSDATE(), 'm4') AS a, "
                       "SAMPLE_M4(SYSDATE(), 'm4') AS b FROM t1") + suffix,
                [](const SQueryPlan* plan) {
      int checked = 0;
      SNode* level = nullptr;
      FOREACH(level, plan->pSubplans) {
        SNode* sub = nullptr;
        FOREACH(sub, ((SNodeListNode*)level)->pNodeList) {
          SPhysiNode* node = ((SSubplan*)sub)->pNode;
          while (node) {
            SNodeList* exprs = nullptr;
            SNodeList* funcs = nullptr;
            if (nodeType(node) == QUERY_NODE_PHYSICAL_PLAN_HASH_AGG) {
              exprs = ((SAggPhysiNode*)node)->pExprs;
              funcs = ((SAggPhysiNode*)node)->pAggFuncs;
            } else if (nodeType(node) ==
                       QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL ||
                       nodeType(node) ==
                       QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL) {
              exprs = ((SWindowPhysiNode*)node)->pExprs;
              funcs = ((SWindowPhysiNode*)node)->pFuncs;
            }
            if (funcs) {
              int dates = 0;
              int first = -1, last = -1, projected = -1;
              SNode* target = nullptr;
              FOREACH(target, exprs) {
                SNode* expr = ((STargetNode*)target)->pExpr;
                if (nodeType(expr) == QUERY_NODE_FUNCTION &&
                    ((SFunctionNode*)expr)->funcType == FUNCTION_TYPE_SYSDATE) {
                  ++dates;
                }
              }
              FOREACH(target, funcs) {
                auto* fn = (SFunctionNode*)((STargetNode*)target)->pExpr;
                SNodeList* args = fn->pParameterList;
                auto slot = [args](int index) {
                  auto* col = (SColumnNode*)nodesListGetNode(args, index);
                  return col && nodeType(col) == QUERY_NODE_COLUMN ?
                         (int)col->slotId : -1;
                };
                if (fn->funcType == FUNCTION_TYPE_SAMPLE_M4) {
                  first = slot(0);
                  last = slot(3);
                } else if (fn->funcType == FUNCTION_TYPE_SELECT_VALUE) {
                  projected = slot(0);
                }
              }
              EXPECT_EQ(dates, 2);
              EXPECT_GE(first, 0);
              EXPECT_GE(last, 0);
              EXPECT_NE(first, last);
              EXPECT_EQ(projected, last);
              ++checked;
            }
            node = (SPhysiNode*)nodesListGetNode(node->pChildren, 0);
          }
        }
      }
      EXPECT_GT(checked, 0);
    });
  }
}

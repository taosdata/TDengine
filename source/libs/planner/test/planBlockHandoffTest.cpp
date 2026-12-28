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

#include <string>
#include <vector>

#include "planner.h"

using namespace std;

// The planner is the only place a block handoff mode is ever assigned. These tests pin down the
// two properties a finished plan must have: every node carries a decided mode, and only the
// producer root of an in-process split may transfer its block. The handoff is automatic for
// eligible queries; there is no client-side configuration gate.

namespace {

struct HandoffStats {
  int32_t copy = 0;
  int32_t transfer = 0;
  int32_t unset = 0;

  int32_t total() const { return copy + transfer + unset; }
};

void collectHandoff(const SPhysiNode* pNode, HandoffStats* pStats) {
  if (pNode == NULL) {
    return;
  }

  switch (pNode->blockHandoff) {
    case BLOCK_HANDOFF_COPY:
      ++pStats->copy;
      break;
    case BLOCK_HANDOFF_TRANSFER:
      ++pStats->transfer;
      break;
    default:
      ++pStats->unset;
      break;
  }

  const SNode* pChild = NULL;
  FOREACH(pChild, pNode->pChildren) { collectHandoff((const SPhysiNode*)pChild, pStats); }
}

// Walks every subplan of a plan, including child query plans, the same way the plan validator
// does, so the counts below describe exactly what qPlanValidateBlockHandoff() inspects.
void collectPlanHandoff(const SQueryPlan* pPlan, HandoffStats* pStats) {
  if (pPlan == NULL) {
    return;
  }

  const SNode* pLevel = NULL;
  FOREACH(pLevel, pPlan->pSubplans) {
    if (nodeType(pLevel) != QUERY_NODE_NODE_LIST) {
      continue;
    }
    const SNode* pSubplan = NULL;
    FOREACH(pSubplan, ((const SNodeListNode*)pLevel)->pNodeList) {
      if (nodeType(pSubplan) == QUERY_NODE_PHYSICAL_SUBPLAN) {
        collectHandoff(((const SSubplan*)pSubplan)->pNode, pStats);
      }
    }
  }

  const SNode* pChildPlan = NULL;
  FOREACH(pChildPlan, pPlan->pChildren) { collectPlanHandoff((const SQueryPlan*)pChildPlan, pStats); }
}

// The subplans that hand blocks over: the producer halves of an in-process exchange. A split can
// produce more than one (one per group of tables), and each one has its own root.
void collectTransferringSubplans(const SQueryPlan* pPlan, std::vector<const SSubplan*>* pOut) {
  const SNode* pLevel = NULL;
  FOREACH(pLevel, pPlan->pSubplans) {
    if (nodeType(pLevel) != QUERY_NODE_NODE_LIST) {
      continue;
    }
    const SNode* pSubplan = NULL;
    FOREACH(pSubplan, ((const SNodeListNode*)pLevel)->pNodeList) {
      if (nodeType(pSubplan) != QUERY_NODE_PHYSICAL_SUBPLAN) {
        continue;
      }
      const SSubplan* pSub = (const SSubplan*)pSubplan;
      if (pSub->localBlockExchange) {
        pOut->push_back(pSub);
      }
    }
  }
}

// Counts TRANSFER nodes, and separately counts the ones that are not the root of their subplan.
// The second number is the one that must stay zero: a node below a root feeds its parent
// in-process, so transferring from it would hand out a block nobody has to return.
//
// expandedAtRoot additionally multiplies each transferring subplan by its execution-target
// count: the plan text is produced from the export view, where a template subplan is materialized
// once per target, so each target's copy of the root is serialized with its own mode.
struct TransferShape {
  int32_t atRoot = 0;
  int32_t belowRoot = 0;
  int32_t expandedAtRoot = 0;
};

void collectTransferShape(const SQueryPlan* pPlan, TransferShape* pShape) {
  if (pPlan == NULL) {
    return;
  }

  const SNode* pLevel = NULL;
  FOREACH(pLevel, pPlan->pSubplans) {
    if (nodeType(pLevel) != QUERY_NODE_NODE_LIST) {
      continue;
    }
    const SNode* pSubplan = NULL;
    FOREACH(pSubplan, ((const SNodeListNode*)pLevel)->pNodeList) {
      if (nodeType(pSubplan) != QUERY_NODE_PHYSICAL_SUBPLAN) {
        continue;
      }
      const SSubplan* pSub = (const SSubplan*)pSubplan;
      if (pSub->pNode != NULL && pSub->pNode->blockHandoff == BLOCK_HANDOFF_TRANSFER) {
        ++pShape->atRoot;
        pShape->expandedAtRoot += subplanGetTargetCount(pSub);
      }
      const SNode* pChild = NULL;
      FOREACH(pChild, pSub->pNode != NULL ? pSub->pNode->pChildren : NULL) {
        HandoffStats subtree;
        collectHandoff((const SPhysiNode*)pChild, &subtree);
        pShape->belowRoot += subtree.transfer;
      }
    }
  }

  const SNode* pChildPlan = NULL;
  FOREACH(pChildPlan, pPlan->pChildren) { collectTransferShape((const SQueryPlan*)pChildPlan, pShape); }
}

// At least one subplan must be pinned to its child's execution node. That is the consumer half of
// the in-process exchange: it has to run where the producer runs for a transferred block to stay a
// pointer.
bool hasSubplanPinnedToChild(const SQueryPlan* pPlan) {
  const SNode* pLevel = NULL;
  FOREACH(pLevel, pPlan->pSubplans) {
    if (nodeType(pLevel) != QUERY_NODE_NODE_LIST) {
      continue;
    }
    const SNode* pSubplan = NULL;
    FOREACH(pSubplan, ((const SNodeListNode*)pLevel)->pNodeList) {
      if (nodeType(pSubplan) == QUERY_NODE_PHYSICAL_SUBPLAN && ((const SSubplan*)pSubplan)->execOnChildNode) {
        return true;
      }
    }
  }
  return false;
}

int32_t countSubplans(const SQueryPlan* pPlan) {
  int32_t count = 0;
  const SNode* pLevel = NULL;
  FOREACH(pLevel, pPlan->pSubplans) {
    if (nodeType(pLevel) == QUERY_NODE_NODE_LIST) {
      count += LIST_LENGTH(((const SNodeListNode*)pLevel)->pNodeList);
    }
  }
  return count;
}

const char* kSplitScanSql =
    "SELECT /*+ SPLIT_SCAN() */ _WSTART, COUNT(*) FROM st1 "
    "WHERE ts >= '2022-04-01 00:00:00' AND ts < '2022-04-01 01:00:00' PARTITION BY TBNAME INTERVAL(10s)";

}  // namespace

class PlanBlockHandoffTest : public PlannerTestBase {};

TEST_F(PlanBlockHandoffTest, EveryNodeOfAnOrdinaryPlanIsDecided) {
  useDb("root", "test");

  bool checked = false;
  runFullPlan("SELECT * FROM t1", [&](const SQueryPlan* pPlan) {
    HandoffStats stats;
    collectPlanHandoff(pPlan, &stats);
    ASSERT_GT(stats.total(), 0);
    // Undecided is not a default: the validator rejects it, so a plan that reached here must not
    // contain one, and a plain query has no reason to transfer.
    EXPECT_EQ(stats.unset, 0);
    EXPECT_EQ(stats.transfer, 0);
    checked = true;
  });
  EXPECT_TRUE(checked);
}

// runFullPlan() goes through qCreateQueryPlan(), which is where the plan context is built. The
// stage-by-stage run() helper used elsewhere in this suite never sets that context, so it cannot
// exercise the split path at all.
TEST_F(PlanBlockHandoffTest, SplitScanTransfersOnlyAtTheProducerRoot) {
  useDb("root", "test");

  bool checked = false;
  runFullPlan(kSplitScanSql, [&](const SQueryPlan* pPlan) {
    ASSERT_GE(countSubplans(pPlan), 2);

    // Every subplan that owns an in-process exchange must actually transfer, and its task must
    // outlive its consumers so the blocks it handed out can come back.
    std::vector<const SSubplan*> producers;
    collectTransferringSubplans(pPlan, &producers);
    ASSERT_FALSE(producers.empty());
    for (const SSubplan* pSub : producers) {
      ASSERT_NE(pSub->pNode, nullptr);
      EXPECT_EQ(pSub->pNode->blockHandoff, BLOCK_HANDOFF_TRANSFER);
      EXPECT_TRUE(pSub->delayFreeTask);
    }
    // The consumer side of the exchange is pinned to the producer's execution node; without that a
    // transferred block would have to cross a process boundary and could not stay a pointer.
    EXPECT_TRUE(hasSubplanPinnedToChild(pPlan));

    HandoffStats stats;
    collectPlanHandoff(pPlan, &stats);
    EXPECT_EQ(stats.unset, 0);

    // Transfer happens exactly at the roots -- one per producer -- and never anywhere below one.
    TransferShape shape;
    collectTransferShape(pPlan, &shape);
    EXPECT_EQ(shape.belowRoot, 0);
    EXPECT_EQ(shape.atRoot, static_cast<int32_t>(producers.size()));
    EXPECT_EQ(stats.transfer, shape.atRoot);
    EXPECT_EQ(stats.copy, stats.total() - stats.transfer);
    checked = true;
  });
  EXPECT_TRUE(checked);
}

TEST_F(PlanBlockHandoffTest, SplitPlanCarriesTheDecisionInItsJson) {
  useDb("root", "test");

  bool checked = false;
  runFullPlan(kSplitScanSql, [&](const SQueryPlan* pPlan) {
    TransferShape shape;
    collectTransferShape(pPlan, &shape);
    ASSERT_GT(shape.atRoot, 0);
    ASSERT_EQ(shape.belowRoot, 0);

    // The mode travels in the plan text, so a plan shipped to a vnode arrives with the decision
    // already made instead of being re-derived there. 2 is TRANSFER, 1 is COPY.
    char*   pStr = NULL;
    int32_t len = 0;
    ASSERT_EQ(nodesNodeToString((const SNode*)pPlan, false, &pStr, &len), TSDB_CODE_SUCCESS);
    ASSERT_NE(pStr, nullptr);
    std::string json(pStr);
    taosMemoryFree(pStr);

    // The unformatted encoder quotes integers, so accept both spellings of the value.
    auto valueAt = [&json](size_t pos) -> char {
      size_t p = pos + strlen("\"BlockHandoff\":");
      if (p < json.size() && json[p] == '"') {
        ++p;
      }
      return p < json.size() ? json[p] : '\0';
    };

    int32_t transfer = 0;
    int32_t copy = 0;
    for (size_t pos = json.find("\"BlockHandoff\":"); pos != std::string::npos;
         pos = json.find("\"BlockHandoff\":", pos + 1)) {
      const char value = valueAt(pos);
      ASSERT_TRUE(value == '1' || value == '2') << "undecided node in the serialized plan: " << json.substr(pos, 32);
      (value == '2' ? transfer : copy) += 1;
    }

    EXPECT_EQ(transfer, shape.expandedAtRoot);
    EXPECT_GT(copy, 0);
    checked = true;
  });
  EXPECT_TRUE(checked);
}

TEST_F(PlanBlockHandoffTest, StreamCalcNeverTransfers) {
  useDb("root", "stream_streamdb");

  // A real create-stream calc plan, which is the only path that builds one. Stream tasks are torn
  // down and recreated by the stream scheduler, so a block owned by a consumer could outlive the
  // producer task that has to take it back; eligibility must never override that rule.
  bool checked = false;
  runCreateStream(
      "create stream stream_streamdb.s_bh interval(1s) sliding(1s) "
      "from stream_triggerdb.st1 partition by tbname into stream_outdb.stream_out as "
      "select /*+ SPLIT_SCAN() */ _twstart, count(*) from stream_triggerdb.st1 interval(10s)",
      [&](const SQueryPlan& plan, const SArray*) {
        HandoffStats stats;
        collectPlanHandoff(&plan, &stats);
        ASSERT_GT(stats.total(), 0);
        EXPECT_EQ(stats.unset, 0);
        EXPECT_EQ(stats.transfer, 0);
        EXPECT_EQ(stats.copy, stats.total());
        checked = true;
      });
  EXPECT_TRUE(checked);
}

TEST_F(PlanBlockHandoffTest, TopicPlanNeverTransfers) {
  useDb("root", "test");

  bool checked = false;
  runFullPlan("CREATE TOPIC tp AS SELECT * FROM st1", [&](const SQueryPlan* pPlan) {
    HandoffStats stats;
    collectPlanHandoff(pPlan, &stats);
    ASSERT_GT(stats.total(), 0);
    EXPECT_EQ(stats.unset, 0);
    EXPECT_EQ(stats.transfer, 0);
    checked = true;
  });
  EXPECT_TRUE(checked);
}

/*
 * A parallel-output subplan is fed by the sharder sink, and that sink must follow the same handoff
 * decision the dispatcher does.
 *
 * The two sinks share every function-pointer entry, so the only thing that can go wrong here is the
 * decision not reaching the sharder at all -- which is exactly what this pins down. It is a plan
 * property, so it is asserted on the plan rather than through a query: a query would only show that
 * the rows came back, and they come back either way.
 */
TEST_F(PlanBlockHandoffTest, ParallelOutputSubplanGetsASharderThatFollowsTheHandoffDecision) {
  useDb("root", "test");

  const char* kSql =
      "SELECT /*+ SPLIT_SCAN() PARA_CONTROL(true, 2, table, range, true, keep, single, false, '') */ "
      "_WSTART, COUNT(*) FROM st1 "
      "WHERE ts >= '2022-04-01 00:00:00' AND ts < '2022-04-01 01:00:00' PARTITION BY TBNAME INTERVAL(10s)";

  bool checked = false;
  runFullPlan(kSql, [&](const SQueryPlan* pPlan) {
    int32_t sharders = 0;
    int32_t shardersTransferring = 0;
    const SNode* pLevel = NULL;
    FOREACH(pLevel, pPlan->pSubplans) {
      if (nodeType(pLevel) != QUERY_NODE_NODE_LIST) {
        continue;
      }
      const SNode* pSubplan = NULL;
      FOREACH(pSubplan, ((const SNodeListNode*)pLevel)->pNodeList) {
        if (nodeType(pSubplan) != QUERY_NODE_PHYSICAL_SUBPLAN) {
          continue;
        }
        const SSubplan* pSub = (const SSubplan*)pSubplan;
        if (pSub->pDataSink == NULL || nodeType(pSub->pDataSink) != QUERY_NODE_PHYSICAL_PLAN_SHARDER) {
          continue;
        }
        ++sharders;
        const SDataSharderNode* pSharder = (const SDataSharderNode*)pSub->pDataSink;
        // The sink and the subplan carry one decision, never two that disagree.
        EXPECT_EQ(pSub->localBlockExchange, pSharder->localBlockExchange);
        if (pSharder->localBlockExchange) {
          ++shardersTransferring;
          EXPECT_EQ(pSub->pNode->blockHandoff, BLOCK_HANDOFF_TRANSFER);
          EXPECT_TRUE(pSub->delayFreeTask);
        }
      }
    }
    EXPECT_GT(sharders, 0);
    EXPECT_GT(shardersTransferring, 0);
    checked = true;
  });
  EXPECT_TRUE(checked);
}


// Copyright (c) 2026 TAOS Data, Inc.
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// Regression tests for the parallel join rewrites and manual hint paths:
// time-partitioned joins (including LEFT ASOF/WINDOW and manual rules),
// filtered LEFT ASOF count rewriting, self-match proofs, FULL theta expansion,
// theta identity-projection removal and the no-hint analysis contract.

#include <gtest/gtest.h>

#include <functional>
#include <string>
#include <vector>

#include "planTestUtil.h"
#include "planner.h"
#include "tglobal.h"

namespace {

struct JoinStats {
  bool    paraExecution = false;
  int32_t paraEnabledNodes = 0;
  int32_t paraTimeScans = 0;
  int32_t paraTableScans = 0;
  int32_t paraExchangeConsumers = 0;
  int32_t joins = 0;
  int32_t mergeJoins = 0;
  int32_t hashJoins = 0;
  int32_t thetaJoins = 0;
  int32_t projections = 0;
  int32_t dynQueryCtrls = 0;
  int32_t exchanges = 0;
  int32_t dispatches = 0;
  int32_t temporalCarry = 0;
  int32_t temporalWinExpand = 0;
  int32_t durationTimeSplit = 0;
  int32_t windowJoinExpanded = 0;
  int32_t joinInner = 0;
  int32_t joinLeft = 0;
  int32_t joinRight = 0;
  int32_t joinFull = 0;
  int32_t joinAnti = 0;
  int32_t joinSemi = 0;
  int32_t subplans = 0;
  bool    anyKeepResultOrderFalse = false;
  bool    anyKeepResultOrderTrue = false;
  bool    countOnlyJoin = false;
  bool    asofJoin = false;
  bool    windowJoin = false;
  bool    thetaSelfOutput = false;
  bool    shardOrderedJoin = false;
};

void walkPhysi(const SPhysiNode* pNode, JoinStats* stats) {
  if (pNode == nullptr) return;
  ENodeType type = nodeType((const SNode*)pNode);
  const SParaExecDesc* para = &pNode->paraPlan.para;
  if (para->enabled) ++stats->paraEnabledNodes;
  if (type == QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN ||
      type == QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN) {
    const STableScanPhysiNode* scan = (const STableScanPhysiNode*)pNode;
    if (para->enabled) {
      if (para->inputType == PARA_EXEC_TIME_RANGE) ++stats->paraTimeScans;
      if (para->inputType == PARA_EXEC_TABLE) ++stats->paraTableScans;
    }
    if (scan->temporalCarry) ++stats->temporalCarry;
    if (scan->temporalWinExpand) ++stats->temporalWinExpand;
    if (para->durationTimeSplit) ++stats->durationTimeSplit;
  }
  if (type == QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN ||
      type == QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN ||
      type == QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN) {
    ++stats->joins;
    EJoinType joinType;
    EJoinSubType subType;
    bool countOnly;
    if (type == QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN) {
      const auto* join = (const SSortMergeJoinPhysiNode*)pNode;
      ++stats->mergeJoins;
      joinType = join->joinType;
      subType = join->subType;
      countOnly = join->countOnly;
    } else {
      const auto* join = (const SHashJoinPhysiNode*)pNode;
      if (type == QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN) ++stats->thetaJoins;
      else ++stats->hashJoins;
      joinType = join->joinType;
      subType = join->subType;
      countOnly = join->countOnly;
    }
    if (countOnly) stats->countOnlyJoin = true;
    if (subType == JOIN_STYPE_ASOF) stats->asofJoin = true;
    if (subType == JOIN_STYPE_WIN) stats->windowJoin = true;
    if (joinType == JOIN_TYPE_INNER) ++stats->joinInner;
    else if (joinType == JOIN_TYPE_LEFT) ++stats->joinLeft;
    else if (joinType == JOIN_TYPE_RIGHT) ++stats->joinRight;
    else if (joinType == JOIN_TYPE_FULL) ++stats->joinFull;
    if (subType == JOIN_STYPE_ANTI) ++stats->joinAnti;
    if (subType == JOIN_STYPE_SEMI) ++stats->joinSemi;
    if (para->enabled && para->inputType == PARA_EXEC_EXCHANGE) ++stats->paraExchangeConsumers;
    if (para->enabled && para->selfOutputValid && para->selfOutputMode == OUTPUT_SHARD_KEEP_INPUT) {
      stats->thetaSelfOutput = true;
    }
    if (para->shardOrderedOutput) stats->shardOrderedJoin = true;
  }
  if (type == QUERY_NODE_PHYSICAL_PLAN_PROJECT) ++stats->projections;
  if (type == QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL) ++stats->dynQueryCtrls;
  if (type == QUERY_NODE_PHYSICAL_PLAN_EXCHANGE) ++stats->exchanges;
  if (type == QUERY_NODE_PHYSICAL_PLAN_DISPATCH) ++stats->dispatches;
  SNode* pChild = nullptr;
  FOREACH(pChild, pNode->pChildren) walkPhysi((const SPhysiNode*)pChild, stats);
}

JoinStats summarize(const SQueryPlan* pPlan) {
  JoinStats stats;
  stats.paraExecution = pPlan->paraExecution;
  SNode* pLevelNode = nullptr;
  FOREACH(pLevelNode, pPlan->pSubplans) {
    SNode* pSubplanNode = nullptr;
    FOREACH(pSubplanNode, ((const SNodeListNode*)pLevelNode)->pNodeList) {
      const SSubplan* sp = (const SSubplan*)pSubplanNode;
      ++stats.subplans;
      if (sp->para.enabled) ++stats.paraEnabledNodes;
      if (sp->keepResultOrder) stats.anyKeepResultOrderTrue = true;
      else stats.anyKeepResultOrderFalse = true;
      if (nodeType((const SNode*)sp->pDataSink) == QUERY_NODE_PHYSICAL_PLAN_DISPATCH) {
        ++stats.dispatches;
      }
      walkPhysi(sp->pNode, &stats);
    }
  }
  return stats;
}

class PlanParallelRewriteTest : public PlannerTestBase {
 protected:
  struct AutoGuard {
    int8_t saved;
    ~AutoGuard() { tsQueryParaAutoEnable = saved; }
  };

  JoinStats inspect(const std::string& sql, int8_t autoEnable = 0) {
    tsQueryParaAutoEnable = autoEnable;
    JoinStats result;
    bool inspected = false;
    runFullPlan(sql, [&](const SQueryPlan* pPlan) {
      result = summarize(pPlan);
      inspected = true;
    });
    EXPECT_TRUE(inspected) << sql;
    return result;
  }

  static std::string hint(const std::string& rules, int n = 4, const char* dim = "time",
                          const char* method = "range", const char* output = "keep",
                          const char* fetch = "concurrent", bool enabled = true,
                          bool force = false, bool adjust = false,
                          bool forceDownstream = false) {
    std::string control;
    if (forceDownstream) {
      control = "PARA_CONTROL(true, " + std::string(enabled ? "true" : "false") + ", " +
                std::to_string(n) + ", " + dim + ", " + method + ", " +
                (force ? "true" : "false") + ", " + output + ", " + fetch + ", " +
                (adjust ? "true" : "false") + ", \"" + rules + "\")";
    } else {
      control = "PARA_CONTROL(" + std::string(enabled ? "true" : "false") + ", " +
                std::to_string(n) + ", " + dim + ", " + method + ", " +
                (force ? "true" : "false") + ", " + output + ", " + fetch + ", " +
                (adjust ? "true" : "false") + ", \"" + rules + "\")";
    }
    return "SELECT /*+ " + control + " */ ";
  }
};

TEST_F(PlanParallelRewriteTest, manualNoHintKeepsSerialPlanWhenAutoDisabled) {
  AutoGuard guard{tsQueryParaAutoEnable};
  useDb("root", "test");

  // With auto selection off, a no-hint query keeps the legacy serial plan and its ordered fetch
  // contract instead of running the parallel analysis stage.
  JoinStats serial = inspect("SELECT * FROM t1", 0);
  EXPECT_FALSE(serial.paraExecution);
  EXPECT_EQ(0, serial.paraEnabledNodes);
  EXPECT_TRUE(serial.anyKeepResultOrderTrue);
  EXPECT_FALSE(serial.anyKeepResultOrderFalse);

  // An explicit disabled hint also skips the analysis stage and keeps the legacy serial shape.
  JoinStats disabled = inspect("SELECT /*+ PARA_CONTROL(false, 1, table, range, false, none, single, false, \"\") */ * FROM t1", 1);
  EXPECT_FALSE(disabled.paraExecution);
  EXPECT_EQ(0, disabled.paraEnabledNodes);
  EXPECT_TRUE(disabled.anyKeepResultOrderTrue);

  // A serial super-table scan keeps the server-side exchange that merges the vgroup streams.
  JoinStats superScan = inspect("SELECT * FROM st1", 0);
  EXPECT_FALSE(superScan.paraExecution);
  EXPECT_EQ(0, superScan.paraEnabledNodes);
  EXPECT_GE(superScan.exchanges, 1);

  // A serial aggregate keeps the ordinary aggregate implementation instead of a parallel split.
  JoinStats agg = inspect("SELECT COUNT(*) FROM st1 GROUP BY tag1", 0);
  EXPECT_FALSE(agg.paraExecution);
  EXPECT_EQ(0, agg.paraEnabledNodes);
}

TEST_F(PlanParallelRewriteTest, manualTimeRangeJoinTimePartitionsMergeAndHash) {
  AutoGuard guard{tsQueryParaAutoEnable};
  useDb("root", "test");
  const std::string range =
      "a.ts >= 1000 AND a.ts < 5000 AND b.ts >= 1000 AND b.ts < 5000";

  // Normal-table merge join: a manual time rule (not only auto selection) must time-partition
  // both inputs and keep the join co-partitioned on the same time shards.
  std::string sql = hint("join(all, 4, time, range)") +
                    "a.c1, b.c1 FROM t1 a JOIN t1 b ON a.ts = b.ts WHERE " + range;
  JoinStats merge = inspect(sql, 0);
  EXPECT_TRUE(merge.paraExecution);
  EXPECT_EQ(1, merge.mergeJoins);
  EXPECT_EQ(1, merge.paraExchangeConsumers);
  EXPECT_EQ(2, merge.paraTimeScans);
  EXPECT_TRUE(merge.shardOrderedJoin);

  // Supertable hash join: time partition works for a stable self-join under HASH_JOIN. A merge
  // join without a producer stage keeps the historical super-table serial shape.
  sql = "SELECT /*+ HASH_JOIN() PARA_CONTROL(true, 4, time, range, false, keep, concurrent, false, "
        "\"join(all, 4, time, range)\") */ a.c1, b.c1 FROM st1 a JOIN st1 b ON a.ts = b.ts WHERE " +
        range;
  JoinStats hash = inspect(sql, 0);
  EXPECT_TRUE(hash.paraExecution);
  EXPECT_EQ(1, hash.hashJoins);
  EXPECT_EQ(1, hash.paraExchangeConsumers);
  EXPECT_EQ(2, hash.paraTimeScans);

  sql = hint("join(all, 4, time, range)") +
        "a.c1, b.c1 FROM st1 a JOIN st1 b ON a.ts = b.ts WHERE " + range;
  JoinStats superMerge = inspect(sql, 0);
  EXPECT_EQ(0, superMerge.paraEnabledNodes);
  EXPECT_EQ(1, superMerge.mergeJoins);

  // A non-time manual dimension on a merge join stays serial: the time split is the only
  // legal shape for merge/ASOF and an explicit table rule does not manufacture one.
  sql = hint("join(all, 4, table, range)", 4, "table") +
        "a.c1, b.c1 FROM t1 a JOIN t1 b ON a.ts = b.ts WHERE " + range;
  JoinStats tableRule = inspect(sql, 0);
  EXPECT_EQ(0, tableRule.paraEnabledNodes);
}

TEST_F(PlanParallelRewriteTest, manualTimeRangeLeftAsofAndWindowCarryAndExpand) {
  AutoGuard guard{tsQueryParaAutoEnable};
  useDb("root", "test");
  const std::string range =
      "a.ts >= 1000 AND a.ts < 5000 AND b.ts >= 1000 AND b.ts < 5000";

  std::string sql = hint("join(all, 4, time, range)") +
                    "a.c1, b.c1 FROM t1 a LEFT ASOF JOIN t1 b ON a.ts >= b.ts WHERE " + range;
  JoinStats asof = inspect(sql, 0);
  EXPECT_EQ(1, asof.mergeJoins);
  EXPECT_TRUE(asof.asofJoin);
  EXPECT_EQ(1, asof.joinLeft);
  EXPECT_EQ(1, asof.paraExchangeConsumers);
  EXPECT_EQ(2, asof.paraTimeScans);
  EXPECT_EQ(1, asof.temporalCarry);
  EXPECT_EQ(0, asof.temporalWinExpand);
  EXPECT_EQ(0, asof.durationTimeSplit);

  sql = hint("join(all, 4, time, range)") +
        "a.c1, b.c1 FROM t1 a LEFT WINDOW JOIN t1 b WINDOW_OFFSET(-1s, 1s) WHERE " + range;
  JoinStats win = inspect(sql, 0);
  EXPECT_EQ(1, win.mergeJoins);
  EXPECT_TRUE(win.windowJoin);
  EXPECT_EQ(1, win.joinLeft);
  EXPECT_EQ(1, win.paraExchangeConsumers);
  EXPECT_EQ(2, win.paraTimeScans);
  EXPECT_EQ(0, win.temporalCarry);
  EXPECT_EQ(1, win.temporalWinExpand);
  EXPECT_GE(win.durationTimeSplit, 2);

  // The same queries without a hint stay serial under auto=0.
  sql = "SELECT a.c1, b.c1 FROM t1 a LEFT ASOF JOIN t1 b ON a.ts >= b.ts WHERE " + range;
  JoinStats serialAsof = inspect(sql, 0);
  EXPECT_EQ(0, serialAsof.paraEnabledNodes);
  EXPECT_EQ(0, serialAsof.temporalCarry);

  // RIGHT temporal joins need a global pass and must stay serial even with a time rule.
  sql = hint("join(all, 4, time, range)") +
        "a.c1, b.c1 FROM t1 a RIGHT ASOF JOIN t1 b ON a.ts >= b.ts WHERE " + range;
  JoinStats rightAsof = inspect(sql, 0);
  EXPECT_EQ(0, rightAsof.paraEnabledNodes);
  EXPECT_EQ(0, rightAsof.temporalCarry);

  sql = hint("join(all, 4, time, range)") +
        "a.c1, b.c1 FROM t1 a RIGHT WINDOW JOIN t1 b WINDOW_OFFSET(-1s, 1s) WHERE " + range;
  JoinStats rightWin = inspect(sql, 0);
  EXPECT_EQ(0, rightWin.paraEnabledNodes);
  EXPECT_EQ(0, rightWin.temporalWinExpand);

  // Auto selection must produce the same temporal markers as a manual time rule.
  sql = "SELECT a.c1, b.c1 FROM t1 a LEFT ASOF JOIN t1 b ON a.ts >= b.ts WHERE " + range;
  JoinStats autoAsof = inspect(sql, 1);
  EXPECT_EQ(1, autoAsof.temporalCarry);
  sql = "SELECT a.c1, b.c1 FROM t1 a LEFT WINDOW JOIN t1 b WINDOW_OFFSET(-1s, 1s) WHERE " + range;
  JoinStats autoWin = inspect(sql, 1);
  EXPECT_EQ(1, autoWin.temporalWinExpand);
}

TEST_F(PlanParallelRewriteTest, filteredLeftAsofCountRewrites) {
  AutoGuard guard{tsQueryParaAutoEnable};
  useDb("root", "test");

  // Positive: an unfiltered LEFT ASOF emits one row per left row, so COUNT(*) drops the join.
  JoinStats plain = inspect(
      "SELECT COUNT(*) FROM t1 a LEFT ASOF JOIN t1 b ON a.ts >= b.ts "
      "WHERE a.ts >= 1000 AND a.ts < 5000", 0);
  EXPECT_EQ(0, plain.joins);
  EXPECT_EQ(1, plain.subplans);

  // Positive: strict `>` also preserves every left row (the unmatched row is NULL-extended).
  JoinStats strict = inspect(
      "SELECT COUNT(*) FROM t1 a LEFT ASOF JOIN t1 b ON a.ts > b.ts "
      "WHERE a.ts >= 1000 AND a.ts < 5000", 0);
  EXPECT_EQ(0, strict.joins);

  // Positive filtered shapes: right-side primary-ts upper bounds satisfied by the left scan
  // range keep every self-match, so the join is still droppable.
  const char* positiveFilters[] = {
      "b.ts < 5000", "b.ts < 6000", "b.ts <= 5000",
      "b.ts < 6000 AND b.ts <= 9000",
  };
  for (const char* filter : positiveFilters) {
    SCOPED_TRACE(filter);
    std::string sql = std::string("SELECT COUNT(*) FROM t1 a LEFT ASOF JOIN t1 b "
                                  "ON a.ts >= b.ts WHERE a.ts < 5000 AND ") + filter;
    JoinStats stats = inspect(sql, 0);
    EXPECT_EQ(0, stats.joins) << sql;
  }

  // A manual hint on the same shape must still run the proof: the count result is unchanged.
  std::string hintedSql =
      hint("aggregate(all, 4, duration, range)") +
      "COUNT(*) FROM t1 a LEFT ASOF JOIN t1 b ON a.ts >= b.ts "
      "WHERE a.ts < 5000 AND b.ts < 5000";
  JoinStats hinted = inspect(hintedSql, 0);
  EXPECT_EQ(0, hinted.joins);
  EXPECT_GE(hinted.paraEnabledNodes, 1);

  // Negative: intermediate Sort/Project LIMIT or OFFSET truncates the build input even though
  // the underlying scan has the same range as the probe.
  for (const char* suffix : {"ORDER BY c1 DESC LIMIT 1", "ORDER BY c1 DESC LIMIT 1 OFFSET 1"}) {
    SCOPED_TRACE(suffix);
    std::string right =
        std::string("(SELECT ts, c1 FROM t1 WHERE ts < 5000 ") + suffix + ") b";
    JoinStats limited = inspect(
        "SELECT COUNT(*) FROM t1 a LEFT ASOF JOIN " + right +
        " ON a.ts >= b.ts WHERE a.ts < 5000 AND b.ts < 5000", 0);
    EXPECT_EQ(1, limited.joins);
    EXPECT_EQ(1, limited.joinLeft);
  }

  // Negative: a bound below the left scan's end (some probe rows fail the filter) keeps the join.
  JoinStats tight = inspect(
      "SELECT COUNT(*) FROM t1 a LEFT ASOF JOIN t1 b ON a.ts >= b.ts "
      "WHERE a.ts < 5000 AND b.ts < 4000", 0);
  EXPECT_EQ(1, tight.joins);
  EXPECT_TRUE(tight.asofJoin);

  // Negative: OR keeps the predicate shape unsafe.
  JoinStats disjunction = inspect(
      "SELECT COUNT(*) FROM t1 a LEFT ASOF JOIN t1 b ON a.ts >= b.ts "
      "WHERE a.ts < 5000 AND (b.ts < 5000 OR b.c1 = 1)", 0);
  EXPECT_EQ(1, disjunction.joins);

  // Negative: a lower bound or a non-timestamp right filter is not an upper-bound proof.
  JoinStats lower = inspect(
      "SELECT COUNT(*) FROM t1 a LEFT ASOF JOIN t1 b ON a.ts >= b.ts "
      "WHERE a.ts < 5000 AND b.ts > 0", 0);
  EXPECT_EQ(1, lower.joins);
  JoinStats column = inspect(
      "SELECT COUNT(*) FROM t1 a LEFT ASOF JOIN t1 b ON a.ts >= b.ts "
      "WHERE a.ts < 5000 AND b.c1 = 1", 0);
  EXPECT_EQ(1, column.joins);

  // LEFT WINDOW keeps its per-left-row window semantics and must never drop the join.
  JoinStats window = inspect(
      "SELECT COUNT(*) FROM t1 a LEFT WINDOW JOIN t1 b WINDOW_OFFSET(-1s, 1s) "
      "WHERE a.ts >= 1000 AND a.ts < 5000", 0);
  EXPECT_EQ(1, window.joins);
  EXPECT_TRUE(window.windowJoin);
}

TEST_F(PlanParallelRewriteTest, selfMatchJoinRewritesAndNegatives) {
  AutoGuard guard{tsQueryParaAutoEnable};
  useDb("root", "test");

  // FULL/LEFT self-match converts to an inner join (all ON conditions hold for (x, x)).
  JoinStats full = inspect("SELECT COUNT(*) FROM t1 a FULL JOIN t1 b ON a.ts = b.ts", 0);
  EXPECT_EQ(1, full.joinInner);
  EXPECT_EQ(0, full.joinFull);
  EXPECT_TRUE(full.countOnlyJoin);

  JoinStats left = inspect("SELECT COUNT(*) FROM t1 a LEFT JOIN t1 b ON a.ts = b.ts", 0);
  EXPECT_EQ(1, left.joinInner);
  EXPECT_EQ(0, left.joinLeft);

  // Negative: a non-equality ON condition fails the self-match proof.
  JoinStats fullNegative =
      inspect("SELECT COUNT(*) FROM t1 a FULL JOIN t1 b ON a.ts = b.ts AND a.c1 > b.c1", 0);
  EXPECT_EQ(1, fullNegative.joinFull);
  EXPECT_EQ(0, fullNegative.joinInner);
  JoinStats leftNegative =
      inspect("SELECT COUNT(*) FROM t1 a LEFT JOIN t1 b ON a.ts = b.ts AND a.c1 > b.c1", 0);
  EXPECT_EQ(1, leftNegative.joinLeft);

  // Nullable ordinary column equality (`c1` can be NULL) does not hold for (x, x) when
  // c1 IS NULL. The count rewrite keeps exact semantics by splitting the outer shapes into
  // their inner branch plus a NULL-key branch and by counting c1 for the semi shape.
  JoinStats nullableLeft =
      inspect("SELECT COUNT(*) FROM t1 a LEFT JOIN t1 b ON a.ts = b.ts AND a.c1 = b.c1", 0);
  EXPECT_EQ(0, nullableLeft.joinLeft);
  EXPECT_EQ(1, nullableLeft.joinInner);
  JoinStats nullableFull =
      inspect("SELECT COUNT(*) FROM t1 a FULL JOIN t1 b ON a.ts = b.ts AND a.c1 = b.c1", 0);
  EXPECT_EQ(0, nullableFull.joinFull);
  EXPECT_EQ(1, nullableFull.joinInner);
  JoinStats nullableSemi =
      inspect("SELECT COUNT(*) FROM t1 a LEFT SEMI JOIN t1 b ON a.ts = b.ts AND a.c1 = b.c1", 0);
  EXPECT_EQ(0, nullableSemi.joins);

  // LIMIT/SLIMIT on the build scan truncates the rows that can match a probe row, so the
  // self-match proof must not apply.
  for (const char* suffix : {"LIMIT 1", "LIMIT 1 OFFSET 1"}) {
    SCOPED_TRACE(suffix);
    std::string right = std::string("(SELECT ts FROM t1 ") + suffix + ") b";
    JoinStats semiLimited = inspect("SELECT COUNT(*) FROM t1 a LEFT SEMI JOIN " + right +
                                    " ON a.ts = b.ts", 0);
    EXPECT_EQ(1, semiLimited.joins);
    JoinStats antiLimited = inspect("SELECT COUNT(*) FROM t1 a LEFT ANTI JOIN " + right +
                                    " ON a.ts = b.ts", 0);
    EXPECT_EQ(1, antiLimited.joins);
    JoinStats leftLimited = inspect("SELECT COUNT(*) FROM t1 a LEFT JOIN " + right +
                                    " ON a.ts = b.ts", 0);
    EXPECT_EQ(1, leftLimited.joinLeft);
    EXPECT_EQ(0, leftLimited.joinInner);
    JoinStats fullLimited = inspect("SELECT COUNT(*) FROM t1 a FULL JOIN " + right +
                                    " ON a.ts = b.ts", 0);
    EXPECT_EQ(1, fullLimited.joinFull);
    EXPECT_EQ(0, fullLimited.joinInner);
  }

  // A derived table's ordinary ON columns can keep colId 0 after flattening. Different
  // underlying columns must not be treated as the same self-match key.
  JoinStats derivedSame = inspect(
      "SELECT COUNT(*) FROM (SELECT ts, c1 FROM t1) a LEFT SEMI JOIN "
      "(SELECT ts, c1 FROM t1) b ON a.ts = b.ts AND a.c1 = b.c1", 0);
  EXPECT_EQ(0, derivedSame.joins);
  JoinStats derivedDifferent = inspect(
      "SELECT COUNT(*) FROM (SELECT ts, c1, c2 FROM t1) a LEFT SEMI JOIN "
      "(SELECT ts, c1, c2 FROM t1) b ON a.ts = b.ts AND a.c1 = b.c2", 0);
  EXPECT_EQ(1, derivedDifferent.joins);
  JoinStats derivedDifferentAnti = inspect(
      "SELECT COUNT(*) FROM (SELECT ts, c1, c2 FROM t1) a LEFT ANTI JOIN "
      "(SELECT ts, c1, c2 FROM t1) b ON a.ts = b.ts AND a.c1 = b.c2", 0);
  EXPECT_EQ(1, derivedDifferentAnti.joins);

  // SEMI/ANTI under COUNT(*) with the self-match proof drop the join entirely.
  JoinStats semi = inspect(
      "SELECT COUNT(*) FROM t1 a LEFT SEMI JOIN t1 b ON a.ts = b.ts "
      "WHERE a.ts >= 1000 AND a.ts < 5000", 0);
  EXPECT_EQ(0, semi.joins);
  JoinStats anti = inspect(
      "SELECT COUNT(*) FROM t1 a LEFT ANTI JOIN t1 b ON a.ts = b.ts "
      "WHERE a.ts >= 1000 AND a.ts < 5000", 0);
  EXPECT_EQ(0, anti.joins);

  // Negative: the build side does not cover the probe range, so anti/semi cannot be dropped.
  JoinStats semiNarrow = inspect(
      "SELECT COUNT(*) FROM t1 a LEFT SEMI JOIN t1 b ON a.ts = b.ts "
      "WHERE b.ts < 4000", 0);
  EXPECT_EQ(1, semiNarrow.joins);
  JoinStats antiNarrow = inspect(
      "SELECT COUNT(*) FROM t1 a LEFT ANTI JOIN t1 b ON a.ts = b.ts "
      "WHERE b.ts < 4000", 0);
  EXPECT_EQ(1, antiNarrow.joins);

  // Negative: non-self ON condition blocks the semi/anti drop.
  JoinStats semiCond = inspect(
      "SELECT COUNT(*) FROM t1 a LEFT SEMI JOIN t1 b ON a.ts = b.ts AND a.c1 > b.c1", 0);
  EXPECT_EQ(1, semiCond.joins);
}

TEST_F(PlanParallelRewriteTest, fullThetaExpansionAutoAndManualRule) {
  AutoGuard guard{tsQueryParaAutoEnable};
  useDb("root", "test");
  const char* sql = "COUNT(*) FROM t1 a FULL JOIN t1 b ON a.c1 > b.c1";

  // Auto=0 without a rule keeps one FULL theta join.
  JoinStats off = inspect(std::string("SELECT ") + sql, 0);
  EXPECT_EQ(1, off.thetaJoins);
  EXPECT_EQ(1, off.joinFull);
  EXPECT_EQ(0, off.joinAnti);

  // Auto=1 expands into LEFT + LEFT ANTI theta joins under a UNION ALL + SUM.
  JoinStats autoOn = inspect(std::string("SELECT ") + sql, 1);
  EXPECT_EQ(2, autoOn.thetaJoins);
  EXPECT_EQ(2, autoOn.joinLeft);
  EXPECT_EQ(1, autoOn.joinAnti);
  EXPECT_EQ(0, autoOn.joinFull);
  EXPECT_GE(autoOn.paraEnabledNodes, 2);

  // A manual join rule performs the same expansion with auto selection disabled.
  std::string hinted = hint("join(all, 4, table, range)", 4, "table") +
                       "COUNT(*) FROM t1 a FULL JOIN t1 b ON a.c1 > b.c1";
  JoinStats manual = inspect(hinted, 0);
  EXPECT_EQ(2, manual.thetaJoins);
  EXPECT_EQ(2, manual.joinLeft);
  EXPECT_EQ(1, manual.joinAnti);
  EXPECT_EQ(0, manual.joinFull);

  // A manual hint without an operator rule keeps the serial FULL join.
  std::string noRule =
      "SELECT /*+ PARA_CONTROL(true, 4, table, range, false, none, concurrent, false, \"\") */ " +
      std::string(sql);
  JoinStats manualNoRule = inspect(noRule, 0);
  EXPECT_EQ(1, manualNoRule.thetaJoins);
  EXPECT_EQ(1, manualNoRule.joinFull);

  // Non-theta FULL joins are not expanded into the two-branch UNION shape.
  JoinStats equality =
      inspect("SELECT COUNT(*) FROM t1 a FULL JOIN t1 b ON a.ts = b.ts", 0);
  EXPECT_EQ(0, equality.thetaJoins);
  EXPECT_EQ(1, equality.joins);

  // Row-output FULL theta joins are not count-only and keep the single FULL join.
  JoinStats rowOutput =
      inspect(hint("join(all, 4, table, range)", 4, "table") +
                  "a.c1, b.c1 FROM t1 a FULL JOIN t1 b ON a.c1 > b.c1",
              0);
  EXPECT_EQ(1, rowOutput.thetaJoins);
  EXPECT_EQ(1, rowOutput.joinFull);
}

TEST_F(PlanParallelRewriteTest, thetaIdentityProjectionRemovalAndNegatives) {
  AutoGuard guard{tsQueryParaAutoEnable};
  useDb("root", "test");

  // A row-output CROSS/theta join with only a slot-identity projection lets the join be the
  // parallel stage root: the projection is removed and the join publishes KEEP shards itself.
  std::string sql = hint("join(all, 4, table, range)", 4, "table") +
                    "a.c1, b.c1 FROM t1 a CROSS JOIN t1 b";
  JoinStats cross = inspect(sql, 0);
  EXPECT_EQ(1, cross.thetaJoins);
  EXPECT_EQ(0, cross.projections);
  EXPECT_TRUE(cross.thetaSelfOutput);
  EXPECT_EQ(1, cross.paraExchangeConsumers);
  EXPECT_EQ(2, cross.paraTableScans);

  // Projection aliases that still map slot for slot are identity too.
  sql = hint("join(all, 4, table, range)", 4, "table") +
        "a.c1 AS x, b.c1 AS y FROM t1 a CROSS JOIN t1 b";
  JoinStats aliased = inspect(sql, 0);
  EXPECT_EQ(1, aliased.thetaJoins);
  EXPECT_EQ(0, aliased.projections);

  // Negative: an expression projection is not slot-identity; it must stay above the join and
  // own the parallel contract.
  sql = hint("join(all, 4, table, range)", 4, "table") +
        "a.c1 + 1, b.c1 FROM t1 a CROSS JOIN t1 b";
  JoinStats expression = inspect(sql, 0);
  EXPECT_EQ(1, expression.thetaJoins);
  EXPECT_GE(expression.projections, 1);
  EXPECT_FALSE(expression.thetaSelfOutput);
}

TEST_F(PlanParallelRewriteTest, stableJoinTemporalNullRejectingFilterRewritesCount) {
  AutoGuard guard{tsQueryParaAutoEnable};
  useDb("root", "test");

  // A tag-equality LEFT ASOF with a NULL-rejecting right filter converts to INNER ASOF, enters
  // the stable-join flow and runs each table-pair ASOF in count-only mode.
  JoinStats filtered = inspect(
      "SELECT COUNT(*) FROM st1 a LEFT ASOF JOIN st1 b ON a.ts >= b.ts AND a.tag1 = b.tag1 "
      "WHERE b.ts < 5000", 0);
  EXPECT_GE(filtered.dynQueryCtrls, 1);
  EXPECT_TRUE(filtered.countOnlyJoin);
  EXPECT_TRUE(filtered.asofJoin);
  EXPECT_EQ(0, filtered.joinLeft);
  EXPECT_GE(filtered.joinInner, 1);

  // Without the null-rejecting filter the LEFT ASOF keeps its LEFT semantics and no stable-join
  // DQC is built.
  JoinStats left = inspect(
      "SELECT COUNT(*) FROM st1 a LEFT ASOF JOIN st1 b ON a.ts >= b.ts AND a.tag1 = b.tag1", 0);
  EXPECT_EQ(0, left.dynQueryCtrls);
  EXPECT_EQ(1, left.joinLeft);
  EXPECT_TRUE(left.asofJoin);
}

TEST_F(PlanParallelRewriteTest, manualHintParametersControlJoinPlan) {
  AutoGuard guard{tsQueryParaAutoEnable};
  useDb("root", "test");
  const std::string range =
      "a.ts >= 1000 AND a.ts < 5000 AND b.ts >= 1000 AND b.ts < 5000";

  for (int n : {2, 3, 8, 64}) {
    SCOPED_TRACE(n);
    std::string sql = hint("join(all, " + std::to_string(n) + ", time, range)", n) +
                      "a.c1, b.c1 FROM t1 a JOIN t1 b ON a.ts = b.ts WHERE " + range;
    JoinStats stats = inspect(sql, 0);
    EXPECT_EQ(1, stats.paraExchangeConsumers);
    EXPECT_EQ(2, stats.paraTimeScans);
  }

  for (const char* output : {"keep", "none", "static_route", "group_hash"}) {
    SCOPED_TRACE(output);
    std::string sql = hint("join(all, 4, time, range)", 4, "time", "range", output) +
                      "a.c1, b.c1 FROM t1 a JOIN t1 b ON a.ts = b.ts WHERE " + range;
    JoinStats stats = inspect(sql, 0);
    // Every legal output spelling is accepted and the time-partitioned join still runs.
    EXPECT_EQ(1, stats.mergeJoins);
    EXPECT_GE(stats.paraEnabledNodes, 1);
  }

  for (const char* fetch : {"single", "concurrent", "ordered"}) {
    SCOPED_TRACE(fetch);
    std::string sql = hint("join(all, 4, time, range)", 4, "time", "range", "keep", fetch) +
                      "a.c1, b.c1 FROM t1 a JOIN t1 b ON a.ts = b.ts WHERE " + range;
    JoinStats stats = inspect(sql, 0);
    EXPECT_EQ(1, stats.paraExchangeConsumers);
    EXPECT_EQ(2, stats.paraTimeScans);
  }

  for (const char* method : {"range", "hash", "metadata"}) {
    SCOPED_TRACE(method);
    std::string sql = hint("join(all, 4, time, range)", 4, "time", method) +
                      "a.c1, b.c1 FROM t1 a JOIN t1 b ON a.ts = b.ts WHERE " + range;
    JoinStats stats = inspect(sql, 0);
    EXPECT_GE(stats.paraEnabledNodes, 1);
  }

  for (bool adjust : {false, true}) {
    for (bool force : {false, true}) {
      for (bool downstream : {false, true}) {
        SCOPED_TRACE(::testing::Message() << adjust << force << downstream);
        std::string sql = hint("join(all, 4, time, range)", 4, "time", "range", "keep",
                               "concurrent", true, force, adjust, downstream) +
                          "a.c1, b.c1 FROM t1 a JOIN t1 b ON a.ts = b.ts WHERE " + range;
        JoinStats stats = inspect(sql, 0);
        EXPECT_EQ(1, stats.mergeJoins);
      }
    }
  }

  // A disabled hint keeps the join serial and must not publish shards.
  std::string disabled =
      hint("join(all, 4, time, range)", 4, "time", "range", "keep", "concurrent", false) +
      "a.c1, b.c1 FROM t1 a JOIN t1 b ON a.ts = b.ts WHERE " + range;
  JoinStats off = inspect(disabled, 0);
  EXPECT_EQ(0, off.paraEnabledNodes);
}

}  // namespace

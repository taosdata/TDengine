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

class PlanOrderByTest : public PlannerTestBase {};

TEST_F(PlanOrderByTest, basic) {
  useDb("root", "test");

  // ORDER BY key is in the projection list
  run("SELECT c1 FROM t1 ORDER BY c1");
  // ORDER BY key is not in the projection list
  run("SELECT c1 FROM t1 ORDER BY c2");

  run("SELECT c1 AS a FROM t1 ORDER BY a");

  run("SELECT c1 + 10 AS a FROM t1 ORDER BY a");

  run("SELECT 1 FROM t1 ORDER BY c1");
}

TEST_F(PlanOrderByTest, expr) {
  useDb("root", "test");

  run("SELECT * FROM t1 ORDER BY c1 + 10, c2");

  run("SELECT c1 FROM st1 ORDER BY ts, _C0");
}

TEST_F(PlanOrderByTest, nullsOrder) {
  useDb("root", "test");

  run("SELECT * FROM t1 ORDER BY c1 DESC NULLS FIRST");
}

TEST_F(PlanOrderByTest, withGroupBy) {
  useDb("root", "test");

  run("SELECT SUM(c1) AS a FROM t1 GROUP BY c2 ORDER BY a");
}

TEST_F(PlanOrderByTest, withSubquery) {
  useDb("root", "test");

  run("SELECT ts FROM (SELECT * FROM t1 ORDER BY ts DESC) ORDER BY ts DESC");
}

TEST_F(PlanOrderByTest, stable) {
  useDb("root", "test");

  // ORDER BY key is in the projection list
  run("SELECT c1 FROM st1 ORDER BY c1");

  // ORDER BY key is not in the projection list
  run("SELECT c2 FROM st1 ORDER BY c1");

  run("SELECT c2 FROM st1 PARTITION BY c2 ORDER BY c1");

  run("SELECT c1 AS a FROM st1 ORDER BY a");
}

TEST_F(PlanOrderByTest, smallDataScanSortHint) {
  useDb("root", "test");
  // With the hint, a super-table ORDER BY ts must NOT fuse into a Table Merge Scan;
  // it must be a plain Table Scan with a Sort above it.
  run("SELECT /*+ smalldata_scan_sort() */ * FROM st1 ORDER BY ts");
  run("SELECT /*+ smalldata_scan_sort() */ * FROM st1 ORDER BY ts LIMIT 10");
  run("SELECT /*+ smalldata_scan_sort() */ * FROM st1 ORDER BY ts DESC");
}

TEST_F(PlanOrderByTest, smallDataScanSortHintNonTsColumn) {
  useDb("root", "test");
  // Negative case: SMALLDATA_SCAN_SORT only affects timestamp-ordered scans.  On an
  // ORDER BY over a non-timestamp column no table merge scan is involved, so the hint
  // is a no-op; the plan must still build correctly (the hint changes nothing here).
  run("SELECT /*+ smalldata_scan_sort() */ * FROM st1 ORDER BY c1");
  run("SELECT /*+ smalldata_scan_sort() */ * FROM st1 ORDER BY c1 DESC");
}

TEST_F(PlanOrderByTest, paraControlHintMustBeEffectiveForSmallDataScanSort) {
  useDb("root", "test");

  struct SAutoEnableGuard {
    int8_t previous;
    ~SAutoEnableGuard() { tsQueryParaAutoEnable = previous; }
  } guard{tsQueryParaAutoEnable};

  /*
   * A specified PARA_CONTROL hint owns the statement even when it disables or cannot enable
   * parallel execution. Such a hint must not trigger the scan-sort rewrite: the serial ordered
   * plan keeps its per-vnode Table Merge Scan as the order source.
   */
  tsQueryParaAutoEnable = 1;
  run("SELECT /*+ PARA_CONTROL(false, 1, table, range, false, none, single, false, \"\") */ "
      "* FROM st1 ORDER BY ts");
  EXPECT_TRUE(findPlanNode("PhysiTableMergeScan"));

  // An effective hint still asks for the parallel shape: plain scan + Sort.
  run("SELECT /*+ PARA_CONTROL(true, 4, table, range, false, none, single, false, \"\") */ "
      "* FROM st1 ORDER BY ts");
  EXPECT_FALSE(findPlanNode("PhysiTableMergeScan"));
}

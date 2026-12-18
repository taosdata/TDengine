# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL-3.0-or-later"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
# FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import statistics
import time

from new_test_framework.utils import tdLog, tdSql


class TestTagIndexOperatorPerf:
    DB = "idx_ops_perf"
    STB = "pst"
    TOTAL = 10000

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdSql.execute(f"drop database if exists {cls.DB}")
        tdSql.execute(f"create database {cls.DB} vgroups 1")
        tdSql.execute(f"use {cls.DB}")
        tdSql.execute(
            f"create stable {cls.STB} (ts timestamp, v int) tags (a int, b int, c int)"
        )
        tdSql.execute(f"create index idx_perf_c on {cls.STB}(c)")
        for start in range(0, cls.TOTAL, 100):
            tables = " ".join(
                f"p{i} using {cls.STB} tags({i},{i},{i})"
                for i in range(start, min(start + 100, cls.TOTAL))
            )
            tdSql.execute(f"create table {tables}")
        for start in range(0, cls.TOTAL, 100):
            rows = " ".join(
                f"p{i} values(now,{i})"
                for i in range(start, min(start + 100, cls.TOTAL))
            )
            tdSql.execute(f"insert into {rows}")

    def teardown_class(cls):
        try:
            tdSql.execute(f"drop database if exists {cls.DB}")
        except Exception:
            pass

    @staticmethod
    def _assert_tag_index(sql, expected=True, timeout=60.0):
        # Index metadata propagation to the planner is asynchronous after CREATE/DROP INDEX.
        deadline = time.time() + timeout
        while True:
            tdSql.query(f"explain verbose true {sql}")
            plan_text = "\n".join(str(tdSql.getData(i, 0)) for i in range(tdSql.queryRows))
            has_tag_index = "Tag Index Filter" in plan_text
            if has_tag_index == expected:
                return
            if time.time() >= deadline:
                raise AssertionError(
                    f"expected Tag Index Filter={expected} for query: {sql}\nplan:\n{plan_text}"
                )
            time.sleep(0.2)

    def _timed_queries(self, make_cond, expected, samples=12):
        tdSql.execute(f"use {self.DB}")
        # Warm up metadata/cache paths before timing.
        tdSql.query(f"select count(*) from {self.STB} where c = 5")
        tdSql.query(f"select count(*) from {self.STB} where b = 5")

        indexed_ms = []
        raw_ms = []

        def measure(cond, bucket):
            t0 = time.perf_counter()
            tdSql.query(f"select count(*) from {self.STB} where {cond}")
            bucket.append((time.perf_counter() - t0) * 1000.0)
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, expected)

        for j in range(samples):
            value = 1000 + j * 7
            cond_i = make_cond("c", value)
            cond_r = make_cond("b", value)
            # Alternate the order to reduce ordering/cache bias between the two paths.
            if j % 2 == 0:
                measure(cond_i, indexed_ms)
                measure(cond_r, raw_ms)
            else:
                measure(cond_r, raw_ms)
                measure(cond_i, indexed_ms)

        med_i = statistics.median(indexed_ms)
        med_r = statistics.median(raw_ms)
        return med_i, med_r

    def test_operator_latency(self):
        """Tag index operator latency versus full tag scan on a large stable

        1. Compare indexed tag-column (c) vs non-indexed tag-column (b) latency for equality,
           IN, literal-on-left equality, large IN lists, range pairs, partial AND, nested OR
           and IS NULL on 10000 child tables
        2. Verify EXPLAIN shows Tag Index Filter for the indexed column and not for the raw column
        3. Verify all benchmarked queries return the exact row count and log median timings/speedup
           metrics without hard wall-clock pass/fail thresholds

        Catalog:
            - Index

        Since: v3.5.0.0

        Labels: common,ci,integration,functional,performance

        Jira: None

        History:
            - 2026-12-16 Yihao Deng Add performance coverage for tag index operators (6554491996)

        """
        tdSql.execute(f"use {self.DB}")
        self._assert_tag_index(f"select count(*) from {self.STB} where c = 1000")
        self._assert_tag_index(
            f"select count(*) from {self.STB} where b = 1000", expected=False
        )

        cases = [
            ("eq", lambda col, v: f"{col} = {v}", 1),
            ("in3", lambda col, v: f"{col} in ({v},{v + 1},{v + 2})", 3),
            ("literal_left", lambda col, v: f"{v} = {col}", 1),
            (
                "in50",
                lambda col, v: f"{col} in ({','.join(str(v + k) for k in range(50))})",
                50,
            ),
            (
                "range3",
                lambda col, v: f"{col} >= {v} and {col} <= {v + 2}",
                3,
            ),
            (
                "partial_and",
                lambda col, v: f"{col} = {v} and {col} + 0 >= 0",
                1,
            ),
            (
                "nested_or",
                lambda col, v: (
                    f"({col} = {v} and {col} >= 0) or "
                    f"({col} = {v + 1} and {col} + 0 >= 0)"
                ),
                2,
            ),
            ("is_null", lambda col, v: f"{col} is null", 0),
        ]
        for name, make_cond, expected in cases:
            med_i, med_r = self._timed_queries(make_cond, expected)
            speedup = med_r / med_i if med_i > 0 else 0.0
            tdLog.info(
                f"tagindex-perf {name}: indexed={med_i:.2f}ms raw={med_r:.2f}ms speedup={speedup:.2f}x"
            )

# Copyright (c) 2016 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License
# for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

# -*- coding: utf-8 -*-
"""Basic performance benchmark: TIME_ALIGN LINEAR vs plain scalar queries.

Compares the same table/query shape with and without TIME_ALIGN LINEAR for:
- an ordinary child table (physical child of a super table),
- a virtual child table (single virtual table over the source child),
- a virtual super table (multiple virtual children over source children).

The scalar baseline selects the same source columns (ts, v, w) with the same
row count and projection width.  Query results are fully validated before the
timed runs.  Timing alternates scalar/linear order to reduce drift, discards
one warm-up run, and reports the median of REPEATS runs.

This is a manual/basic performance benchmark and is intentionally not
registered in test/ci/cases.task.

Report written to /tmp/perf_time_align_linear_report.txt
"""

import time

from new_test_framework.utils import tdLog, tdSql
from perf_test_framework import PerfReport, apply_perf_flags, median

DB = "perf_ta_linear"
BASE_TS = 1700000000000
STEP_MS = 1000
ROWS_PER_CHILD = 100000
CHILDREN = 2

# Rows 15..19 of every 20-row block are NULL for both linear columns.
NULL_PERIOD = 20
NULL_START = 15

REPEATS = 7
MAX_SLOWDOWN_RATIO = 2.0
REPORT_FILE = "/tmp/perf_time_align_linear_report.txt"

SCENARIOS = [
    ("ordinary child table", "src_c0", [0]),
    ("virtual child table", "vc0", [0]),
    ("virtual super table", "vstb", [0, 1]),
]

rpt = PerfReport(REPORT_FILE)


def _value_base(child):
    return child * 1000000


def _scalar_sql(table):
    return f"SELECT ts, v, w FROM {table}"


def _linear_sql(table):
    return (
        f"SELECT ts, v_lv, w_lw FROM "
        f"TABLE(TIME_ALIGN(TABLE {table}, 'v:LINEAR:_lv;w:LINEAR:_lw'))"
    )


class TestPerfTimeAlignLinear:

    @classmethod
    def setup_class(cls):
        apply_perf_flags()
        rpt.header("TIME_ALIGN LINEAR basic performance")

        tdSql.execute(f"DROP DATABASE IF EXISTS {DB};")
        tdSql.execute(f"CREATE DATABASE {DB} VGROUPS 1;")
        tdSql.execute(f"USE {DB};")
        tdSql.execute(
            "CREATE STABLE src_stb (ts TIMESTAMP, v DOUBLE, w INT) TAGS (site INT);"
        )
        for child in range(CHILDREN):
            tdSql.execute(f"CREATE TABLE src_c{child} USING src_stb TAGS ({child});")
            cls._insert_child(child)

        tdSql.execute(
            "CREATE STABLE vstb (ts TIMESTAMP, v DOUBLE, w INT) "
            "TAGS (site INT) VIRTUAL 1;"
        )
        for child in range(CHILDREN):
            tdSql.execute(
                f"CREATE VTABLE vc{child} (v FROM src_c{child}.v, w FROM src_c{child}.w) "
                f"USING vstb TAGS ({child});"
            )

        tdLog.info(
            f"prepared {CHILDREN} child tables x {ROWS_PER_CHILD} rows "
            f"({CHILDREN * ROWS_PER_CHILD} rows total)"
        )

    @classmethod
    def teardown_class(cls):
        tdSql.execute(f"DROP DATABASE IF EXISTS {DB};")

    @staticmethod
    def _insert_child(child):
        base_ts = BASE_TS + child * ROWS_PER_CHILD * STEP_MS
        value_base = _value_base(child)
        batch = 1000
        for start in range(0, ROWS_PER_CHILD, batch):
            end = min(start + batch, ROWS_PER_CHILD)
            values = []
            for i in range(start, end):
                ts = base_ts + i * STEP_MS
                if i % NULL_PERIOD < NULL_START:
                    values.append(f"({ts}, {value_base + i}.0, {value_base + i * 2})")
                else:
                    values.append(f"({ts}, NULL, NULL)")
            tdSql.execute(f"INSERT INTO src_c{child} VALUES " + ", ".join(values))

    @staticmethod
    def _ts_ms(value):
        if hasattr(value, "timestamp"):
            return int(value.timestamp() * 1000)
        return int(value)

    @classmethod
    def _expected(cls, child, i, aligned):
        value_base = _value_base(child)
        has_raw = i % NULL_PERIOD < NULL_START
        if not aligned:
            if has_raw:
                return (float(value_base + i), value_base + i * 2)
            return (None, None)
        # For an interior NULL row, the nearest non-NULL endpoints are
        # (14, value_base + 14) and (20, value_base + 20) of the same block,
        # so both linear columns evaluate to their own linear value.
        next_row = (i // NULL_PERIOD + 1) * NULL_PERIOD
        if has_raw or next_row < ROWS_PER_CHILD:
            return (float(value_base + i), value_base + i * 2)
        return (None, None)

    @classmethod
    def _validate_query(cls, sql, label, table_children, aligned):
        tdSql.query(sql)
        rows = tdSql.queryResult
        expected_rows = len(table_children) * ROWS_PER_CHILD
        assert len(rows) == expected_rows, (
            f"{label}: expected {expected_rows} rows, got {len(rows)}"
        )
        allowed = set(table_children)
        seen = set()
        for row in rows:
            assert len(row) == 3, f"{label}: expected 3 columns, got {len(row)}"
            ts = cls._ts_ms(row[0])
            rel = ts - BASE_TS
            child = rel // (ROWS_PER_CHILD * STEP_MS)
            offset = rel % (ROWS_PER_CHILD * STEP_MS)
            assert child in allowed, f"{label}: unexpected child {child} in ts {ts}"
            assert offset % STEP_MS == 0, f"{label}: unexpected ts {ts}"
            i = offset // STEP_MS
            key = (child, i)
            assert key not in seen, f"{label}: duplicate row {key}"
            seen.add(key)
            exp_v, exp_w = cls._expected(child, i, aligned)
            got_v, got_w = row[1], row[2]
            if exp_v is None:
                assert got_v is None, f"{label}: ({child},{i}) v={got_v!r}, expected NULL"
            else:
                assert got_v is not None and abs(float(got_v) - exp_v) <= 1e-6, (
                    f"{label}: ({child},{i}) v={got_v!r}, expected {exp_v!r}"
                )
            if exp_w is None:
                assert got_w is None, f"{label}: ({child},{i}) w={got_w!r}, expected NULL"
            else:
                assert got_w == exp_w, (
                    f"{label}: ({child},{i}) w={got_w!r}, expected {exp_w!r}"
                )

    @classmethod
    def _bench_pair(cls, scalar_sql, linear_sql):
        # Warm up both query shapes before measuring.
        tdSql.query(scalar_sql)
        tdSql.query(linear_sql)
        scalar_ms = []
        linear_ms = []
        for repeat in range(REPEATS):
            if repeat % 2 == 0:
                order = (("scalar", scalar_sql), ("linear", linear_sql))
            else:
                order = (("linear", linear_sql), ("scalar", scalar_sql))
            for kind, sql in order:
                start = time.perf_counter()
                tdSql.query(sql)
                elapsed = (time.perf_counter() - start) * 1000.0
                if kind == "scalar":
                    scalar_ms.append(elapsed)
                else:
                    linear_ms.append(elapsed)
        return scalar_ms, linear_ms

    def test_01_result_validation(self):
        """Validate scalar and LINEAR results before timing.

        Runs the scalar and LINEAR queries on all three scenarios and asserts
        every row and column against the expected values before measuring.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, performance, time_align, linear

        Jira: None

        History:
            - 2026-12-17 Created
        """
        for name, table, children in SCENARIOS:
            self._validate_query(_scalar_sql(table), f"{name} scalar", children, False)
            self._validate_query(_linear_sql(table), f"{name} linear", children, True)
            rpt.emit(
                f"validated {name}: {len(children) * ROWS_PER_CHILD} rows "
                f"(scalar and LINEAR match expected values)"
            )

    def test_02_performance_comparison(self):
        """Compare LINEAR interpolation against the scalar query runtime.

        Measures the median elapsed time of LINEAR versus scalar queries,
        checks the slowdown ratio against the threshold, and emits the report
        table with raw samples.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, performance, time_align, linear

        Jira: None

        History:
            - 2026-12-17 Created
        """
        tdSql.execute(f"USE {DB};")
        results = []
        for name, table, children in SCENARIOS:
            scalar_samples, linear_samples = self._bench_pair(
                _scalar_sql(table), _linear_sql(table)
            )
            scalar_med = median(scalar_samples)
            linear_med = median(linear_samples)
            ratio = linear_med / scalar_med if scalar_med > 0 else float("inf")
            passed = ratio <= MAX_SLOWDOWN_RATIO
            results.append(
                {
                    "name": name,
                    "rows": len(children) * ROWS_PER_CHILD,
                    "scalar_samples": scalar_samples,
                    "linear_samples": linear_samples,
                    "scalar_med": scalar_med,
                    "linear_med": linear_med,
                    "ratio": ratio,
                    "passed": passed,
                }
            )

        rpt.emit("\n=== TIME_ALIGN LINEAR vs scalar (median, ms) ===")
        rpt.emit(
            f"  {'Scenario':<22} {'Rows':>8} {'Scalar(ms)':>12} "
            f"{'LINEAR(ms)':>12} {'Ratio':>8} {'Limit':>7} {'Result':>7}"
        )
        rpt.emit("  " + "-" * 84)
        for item in results:
            rpt.emit(
                f"  {item['name']:<22} {item['rows']:>8} "
                f"{item['scalar_med']:>12.3f} {item['linear_med']:>12.3f} "
                f"{item['ratio']:>8.3f}x {MAX_SLOWDOWN_RATIO:>6.1f}x "
                f"{'PASS' if item['passed'] else 'FAIL':>7}"
            )
            rpt.emit(
                f"    scalar samples: "
                f"{', '.join(f'{v:.3f}' for v in item['scalar_samples'])}"
            )
            rpt.emit(
                f"    linear samples: "
                f"{', '.join(f'{v:.3f}' for v in item['linear_samples'])}"
            )

        failures = [
            f"{item['name']}: ratio {item['ratio']:.3f}x exceeds "
            f"{MAX_SLOWDOWN_RATIO:.1f}x"
            for item in results
            if not item["passed"]
        ]
        assert not failures, "; ".join(failures)

    def test_zz_summary(self):
        """Flush the performance report.

        Emits the report footer and writes the accumulated benchmark output to
        the report file.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, performance, time_align, linear

        Jira: None

        History:
            - 2026-12-17 Created
        """
        rpt.footer()
        tdLog.info(f"Report: {REPORT_FILE}")

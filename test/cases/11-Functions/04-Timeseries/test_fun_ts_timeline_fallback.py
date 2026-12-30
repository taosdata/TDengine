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
# FITNESS FOR A PARTICULAR PURPOSE.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

# -*- coding: utf-8 -*-

"""
Test: Timeline Fallback & Primary Key Behavior Matrix

Two Python matrix tests share the same database setup:
  1. test_pk_baseline — original primary key behavior (Section A-G)
  2. test_degraded_timeline — degraded timestamp fallback behavior (Section H-HG)

The Python matrix tests call _init_data(); test_timeline_fallback uses its own .in/.ans script data.

Since:  v3.4.1.0
Labels: function, timeseries, timeline_fallback, subquery
Jira:   TS-5791
"""

import os
from time import perf_counter
from new_test_framework.utils import tdLog, tdSql, tdCom


DB_NAME = "test_pk_matrix"

INIT_SQLS = [
    f"DROP DATABASE IF EXISTS {DB_NAME}",
    f"CREATE DATABASE {DB_NAME}",
    f"USE {DB_NAME}",

    # Base table: val/t2 non-monotonic so ORDER BY val/t2 creates true ts disorder
    "CREATE TABLE t_base (ts TIMESTAMP, t2 TIMESTAMP, val INT, st NCHAR(10))",
    "INSERT INTO t_base VALUES "
    "('2024-01-01 00:00:01', '2024-06-01 00:00:03', 30, 'b') "
    "('2024-01-01 00:00:02', '2024-06-01 00:00:01', 10, 'a') "
    "('2024-01-01 00:00:03', '2024-06-01 00:00:05', 50, 'a') "
    "('2024-01-01 00:00:04', '2024-06-01 00:00:02', 20, 'b') "
    "('2024-01-01 00:00:05', '2024-06-01 00:00:04', 40, 'a')",

    # Table with NULL values for fill_forward test
    "CREATE TABLE t_fill (ts TIMESTAMP, val INT)",
    "INSERT INTO t_fill VALUES "
    "('2024-01-01 00:00:01', 10) ('2024-01-01 00:00:02', NULL) "
    "('2024-01-01 00:00:03', NULL) ('2024-01-01 00:00:04', 40) "
    "('2024-01-01 00:00:05', NULL)",

    # Composite primary key table (duplicate ts with different pk)
    "CREATE TABLE t_dup (ts TIMESTAMP, pk INT PRIMARY KEY, val INT, st NCHAR(10))",
    "INSERT INTO t_dup VALUES "
    "('2024-01-01 00:00:01', 1, 10, 'a') ('2024-01-01 00:00:01', 2, 15, 'a') "
    "('2024-01-01 00:00:02', 1, 20, 'b') ('2024-01-01 00:00:02', 2, 25, 'b') "
    "('2024-01-01 00:00:03', 1, 30, 'a')",

    # Composite PK table with NULLs for fill_forward test
    "CREATE TABLE t_fill_dup (ts TIMESTAMP, pk INT PRIMARY KEY, val INT)",
    "INSERT INTO t_fill_dup VALUES "
    "('2024-01-01 00:00:01', 1, 10) ('2024-01-01 00:00:01', 2, NULL) "
    "('2024-01-01 00:00:02', 1, NULL) ('2024-01-01 00:00:02', 2, 30) "
    "('2024-01-01 00:00:03', 1, 50)",

    # External window boundary table
    "CREATE TABLE t_ext_bounds (ts TIMESTAMP, endtime TIMESTAMP)",
    "INSERT INTO t_ext_bounds VALUES "
    "('2024-01-01 00:00:01', '2024-01-01 00:00:02') "
    "('2024-01-01 00:00:03', '2024-01-01 00:00:05')",

    # --- Degraded timestamp tables ---
    # Ascending event_time
    "CREATE TABLE t_event (ts TIMESTAMP, event_time TIMESTAMP, val INT, st NCHAR(10))",
    "INSERT INTO t_event VALUES "
    "('2024-01-01 00:00:01', '2024-06-01 00:00:01', 30, 'b') "
    "('2024-01-01 00:00:02', '2024-06-01 00:00:02', 10, 'a') "
    "('2024-01-01 00:00:03', '2024-06-01 00:00:03', 50, 'a') "
    "('2024-01-01 00:00:04', '2024-06-01 00:00:04', 20, 'b') "
    "('2024-01-01 00:00:05', '2024-06-01 00:00:05', 40, 'a')",

    # Descending event_time
    "CREATE TABLE t_event_desc (ts TIMESTAMP, event_time TIMESTAMP, val INT, st NCHAR(10))",
    "INSERT INTO t_event_desc VALUES "
    "('2024-01-01 00:00:01', '2024-06-01 00:00:05', 40, 'a') "
    "('2024-01-01 00:00:02', '2024-06-01 00:00:04', 20, 'b') "
    "('2024-01-01 00:00:03', '2024-06-01 00:00:03', 50, 'a') "
    "('2024-01-01 00:00:04', '2024-06-01 00:00:02', 10, 'a') "
    "('2024-01-01 00:00:05', '2024-06-01 00:00:01', 30, 'b')",

    # Random event_time (non-monotonic)
    "CREATE TABLE t_event_rand (ts TIMESTAMP, event_time TIMESTAMP, val INT, st NCHAR(10))",
    "INSERT INTO t_event_rand VALUES "
    "('2024-01-01 00:00:01', '2024-06-01 00:00:03', 50, 'a') "
    "('2024-01-01 00:00:02', '2024-06-01 00:00:01', 30, 'b') "
    "('2024-01-01 00:00:03', '2024-06-01 00:00:05', 40, 'a') "
    "('2024-01-01 00:00:04', '2024-06-01 00:00:02', 10, 'a') "
    "('2024-01-01 00:00:05', '2024-06-01 00:00:04', 20, 'b')",

    # Duplicate event_time
    "CREATE TABLE t_event_dup (ts TIMESTAMP, event_time TIMESTAMP, val INT, st NCHAR(10))",
    "INSERT INTO t_event_dup VALUES "
    "('2024-01-01 00:00:01', '2024-06-01 00:00:01', 30, 'b') "
    "('2024-01-01 00:00:02', '2024-06-01 00:00:02', 10, 'a') "
    "('2024-01-01 00:00:03', '2024-06-01 00:00:02', 50, 'a') "
    "('2024-01-01 00:00:04', '2024-06-01 00:00:03', 20, 'b') "
    "('2024-01-01 00:00:05', '2024-06-01 00:00:04', 40, 'a')",

    # NULL event_time (1 NULL)
    "CREATE TABLE t_event_null (ts TIMESTAMP, event_time TIMESTAMP, val INT, st NCHAR(10))",
    "INSERT INTO t_event_null VALUES "
    "('2024-01-01 00:00:01', NULL, 30, 'b') "
    "('2024-01-01 00:00:02', '2024-06-01 00:00:02', 10, 'a') "
    "('2024-01-01 00:00:03', '2024-06-01 00:00:03', 50, 'a') "
    "('2024-01-01 00:00:04', '2024-06-01 00:00:04', 20, 'b') "
    "('2024-01-01 00:00:05', '2024-06-01 00:00:05', 40, 'a')",

    # Multiple NULL event_time
    "CREATE TABLE t_event_nulls (ts TIMESTAMP, event_time TIMESTAMP, val INT, st NCHAR(10))",
    "INSERT INTO t_event_nulls VALUES "
    "('2024-01-01 00:00:01', NULL, 30, 'b') "
    "('2024-01-01 00:00:02', NULL, 10, 'a') "
    "('2024-01-01 00:00:03', '2024-06-01 00:00:03', 50, 'a') "
    "('2024-01-01 00:00:04', '2024-06-01 00:00:04', 20, 'b') "
    "('2024-01-01 00:00:05', '2024-06-01 00:00:05', 40, 'a')",

    # Duplicate values with NULL event_time for unique() tie-break coverage
    "CREATE TABLE t_event_unique_null_dup (ts TIMESTAMP, event_time TIMESTAMP, val INT, st NCHAR(10))",
    "INSERT INTO t_event_unique_null_dup VALUES "
    "('2024-01-01 00:00:01', NULL, 10, 'null1') "
    "('2024-01-01 00:00:02', '2024-06-01 00:00:02', 10, 'time1') "
    "('2024-01-01 00:00:03', NULL, 20, 'null2a') "
    "('2024-01-01 00:00:04', NULL, 20, 'null2b') "
    "('2024-01-01 00:00:05', '2024-06-01 00:00:05', 30, 'time3') "
    "('2024-01-01 00:00:06', '2024-06-01 00:00:06', 40, 'time4') "
    "('2024-01-01 00:00:07', NULL, 40, 'null4')",

    # NULL fill_forward table
    "CREATE TABLE t_event_fill (ts TIMESTAMP, event_time TIMESTAMP, val INT)",
    "INSERT INTO t_event_fill VALUES "
    "('2024-01-01 00:00:01', '2024-06-01 00:00:01', 10) "
    "('2024-01-01 00:00:02', '2024-06-01 00:00:02', NULL) "
    "('2024-01-01 00:00:03', '2024-06-01 00:00:03', NULL) "
    "('2024-01-01 00:00:04', '2024-06-01 00:00:04', 40) "
    "('2024-01-01 00:00:05', '2024-06-01 00:00:05', NULL)",

    # Full join source for degraded timeline coverage. Projecting the right
    # timestamp produces NULL timeline rows for left-only matches.
    "CREATE TABLE t_join_l (ts TIMESTAMP, val INT)",
    "INSERT INTO t_join_l VALUES "
    "('2024-07-01 00:00:00', 1) "
    "('2024-07-01 00:00:02', 3) "
    "('2024-07-01 00:00:03', 4) "
    "('2024-07-01 00:00:04', 5)",
    "CREATE TABLE t_join_r (ts TIMESTAMP, val INT)",
    "INSERT INTO t_join_r VALUES "
    "('2024-07-01 00:00:00', 2) "
    "('2024-07-01 00:00:01', 3) "
    "('2024-07-01 00:00:03', 5) "
    "('2024-07-01 00:00:05', 7)",
]


def _init_data():
    """Create database and all tables needed by both test cases."""
    for sql in INIT_SQLS:
        tdSql.execute(sql)


class TestTimelineFallback:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_timeline_fallback(self):
        """Timeline fallback: secondary timestamp column used when primary key unavailable.

        When a subquery has no primary key (_rowts), the engine falls back to the first
        available TIMESTAMP column for timeline/window functions (diff, csum, elapsed,
        INTERVAL, SESSION, etc.). Covers selection functions, timeline functions,
        UNION ALL with ORDER BY, window functions, and error cases.

        Catalog:
            - Functions/TimeSeries

        Since: v3.4.1.0

        Labels: common,ci

        Jira: TS-5791

        History:
            - 2026-04-21 Created
        """
        case_dir = os.path.dirname(os.path.abspath(__file__))
        input_file = os.path.join(case_dir, "in", "test_timeline_fallback.in")
        expected_file = os.path.join(case_dir, "ans", "test_timeline_fallback.ans")
        tdCom.compare_testcase_result(
            input_file, expected_file, "test_timeline_fallback", sort_rows=True
        )

    def test_pk_baseline(self):
        """Primary key behavior matrix: original PK behavior under all scenarios.

        Sections A-G: selection functions, elapsed, derivative/twa/irate,
        diff/csum/mavg/statecount/stateduration, lag/lead/fill_forward,
        windows, interp. Scenarios: ascending, descending, duplicate timestamps.

        Catalog:
            - Functions/TimeSeries

        Since: v3.4.1.0

        Labels: common,ci

        Jira: TS-5791

        History:
            - 2026-04-29 Split from combined test; data init moved to Python
        """
        _init_data()
        case_dir = os.path.dirname(os.path.abspath(__file__))
        input_file = os.path.join(case_dir, "in", "test_pk_baseline.in")
        expected_file = os.path.join(case_dir, "ans", "test_pk_baseline.ans")
        tdCom.compare_testcase_result(
            input_file, expected_file, "test_pk_baseline", sort_rows=True
        )

    def test_degraded_timeline(self):
        """Degraded timeline: functions when subquery strips primary key.

        Sections HA-HG: same function coverage as PK baseline, but using
        degraded timestamp (event_time from subquery). Scenarios: ascending,
        descending, random order, duplicate timestamps, NULL(1), NULL(2+).

        Catalog:
            - Functions/TimeSeries

        Since: v3.4.1.0

        Labels: common,ci

        Jira: TS-5791

        History:
            - 2026-04-29 Split from combined test; data init moved to Python
        """
        _init_data()
        case_dir = os.path.dirname(os.path.abspath(__file__))
        input_file = os.path.join(case_dir, "in", "test_degraded_timeline.in")
        expected_file = os.path.join(case_dir, "ans", "test_degraded_timeline.ans")
        tdCom.compare_testcase_result(
            input_file, expected_file, "test_degraded_timeline", sort_rows=True
        )

    def test_unordered_external_window_across_blocks(self):
        """External windows on unordered multi-block input.

        Count rows and sum values in overlapping windows on a nullable secondary timestamp.

        Catalog:
            - Functions/TimeSeries

        Since: v3.4.3.0

        Labels: common,ci

        Jira: TS-5791

        History:
            - 2026-12-07 Added unordered external window regression
        """
        _init_data()
        tdSql.execute("CREATE TABLE bucket_rows (ts TIMESTAMP, event_time TIMESTAMP, v INT)")
        tdSql.execute("CREATE TABLE bucket_bounds (ts TIMESTAMP, lo TIMESTAMP, hi TIMESTAMP)")
        # The middle window is nested. The final window shares an endpoint with the first.
        bounds = [(0, 4), (1, 2), (4, 5)]
        tdSql.execute(
            "INSERT INTO bucket_bounds VALUES "
            "(1700000000000, 0, 4) (1700000000001, 1, 2) (1700000000002, 4, 5)"
        )
        counts = [0] * len(bounds)
        sums = [0] * len(bounds)
        for batch in range(12):
            values = []
            for i in range(1000):
                index = batch * 1000 + i
                stamp = 5 if batch < 6 else (3, 1, None, 5, 2, 4, 0, 8)[i % 8]
                value = index % 19
                values.append(f"({1700000000000 + index}, {stamp if stamp is not None else 'NULL'}, {value})")
                for j, (start, stop) in enumerate(bounds):
                    if stamp is not None and start <= stamp <= stop:
                        counts[j] += 1
                        sums[j] += value
            tdSql.execute("INSERT INTO bucket_rows VALUES " + " ".join(values))

        tdSql.query(
            "SELECT CAST(_wstart AS BIGINT), count(*), sum(v) "
            "FROM (SELECT event_time, v FROM bucket_rows) "
            "EXTERNAL_WINDOW((SELECT lo, hi FROM bucket_bounds) w) ORDER BY _wstart"
        )
        tdSql.checkRows(len(bounds))
        for j, (start, _) in enumerate(bounds):
            tdSql.checkData(j, 0, start)
            tdSql.checkData(j, 1, counts[j])
            tdSql.checkData(j, 2, sums[j])

        # The first row belongs only to the last window. Keep the original order within each window.
        tdSql.query(
            "SELECT CAST(_wstart AS BIGINT), CAST(event_time AS BIGINT) "
            "FROM (SELECT event_time, v FROM bucket_rows "
            "WHERE ts BETWEEN 1700000005999 AND 1700000006007 ORDER BY ts) "
            "EXTERNAL_WINDOW((SELECT lo, hi FROM bucket_bounds) w)"
        )
        stamps = [5, 3, 1, None, 5, 2, 4, 0, 8]
        expected = [(start, ts) for start, stop in bounds for ts in stamps if ts is not None and start <= ts <= stop]
        tdSql.checkRows(len(expected))
        for i, (start, ts) in enumerate(expected):
            tdSql.checkData(i, 0, start)
            tdSql.checkData(i, 1, ts)

    def test_descending_external_window_nested_bounds(self):
        """Descending timestamps with thousands of expired nested windows.

        Compare the same input and two matching windows with and without the expired windows.

        Catalog:
            - Functions/TimeSeries

        Since: v3.4.3.0

        Labels: common,ci
        """
        _init_data()
        tdSql.execute("create table descending_rows (ts timestamp, event_time timestamp)")
        tdSql.execute("create table nested_bounds (ts timestamp, hi timestamp)")
        base = 1704067200000
        num_expired = 4096
        num_rows = 65536
        first_ts = base + num_expired + 2
        last_ts = first_ts + num_rows - 1
        tdSql.execute(f"insert into nested_bounds values ({base}, {last_ts}) ({first_ts}, {first_ts + 2})")
        for start in range(0, num_expired, 512):
            bounds = [f"({base + i + 1}, {base + i + 2})" for i in range(start, start + 512)]
            tdSql.execute("insert into nested_bounds values " + " ".join(bounds))
        for start in range(0, num_rows, 1024):
            rows = [f"({base + i}, {last_ts - i})" for i in range(start, start + 1024)]
            tdSql.execute("insert into descending_rows values " + " ".join(rows))

        def measure(predicate):
            sql = (
                "select cast(_wstart as bigint), count(*) "
                "from (select event_time from descending_rows order by ts) "
                f"external_window((select ts, hi from nested_bounds {predicate} order by ts) w) order by _wstart"
            )
            started = perf_counter()
            tdSql.query(sql)
            elapsed = perf_counter() - started
            tdSql.checkRows(2)
            tdSql.checkData(0, 0, base)
            tdSql.checkData(0, 1, num_rows)
            tdSql.checkData(1, 0, first_ts)
            tdSql.checkData(1, 1, 3)
            return elapsed

        control = min(measure(f"where ts in ({base}, {first_ts})") for _ in range(2))
        nested = min(measure("") for _ in range(2))
        tdLog.info(f"Descending external windows: control={control:.3f}s, nested={nested:.3f}s")
        assert nested < max(1.0, 6 * control), f"Expired windows: {nested:.3f}s, control: {control:.3f}s"

        # The last three input rows hit the inner window. Only the expired window gets a fill value.
        tdSql.query(
            "select cast(_wstart as bigint), count(*) from (select event_time from descending_rows order by ts) "
            f"external_window((select ts, hi from nested_bounds where ts in ({base}, {base + 1}, {first_ts}) "
            "order by ts) w) fill(value, -1) order by _wstart"
        )
        tdSql.checkRows(3)
        for row, (start, count) in enumerate([(base, num_rows), (base + 1, -1), (first_ts, 3)]):
            tdSql.checkData(row, 0, start)
            tdSql.checkData(row, 1, count)

    def test_degraded_timeline_join_subquery_matrix(self):
        """Degraded timeline from JOIN and UNION ALL subqueries.

        Sections HH-HI: behavior matrix coverage for subquery sources that
        project a timestamp column but contain NULL timestamp rows. FULL JOIN
        covers the original regression path; UNION ALL covers the same matrix
        through a non-JOIN temp table branch.

        Catalog:
            - Functions/TimeSeries

        Since: v3.4.2.0

        Labels: common,ci

        Jira: TS-5791

        History:
            - 2026-07-02 Added JOIN and UNION ALL degraded timeline matrix
        """
        _init_data()
        case_dir = os.path.dirname(os.path.abspath(__file__))
        input_file = os.path.join(
            case_dir, "in", "test_degraded_timeline_subquery_matrix.in"
        )
        expected_file = os.path.join(
            case_dir, "ans", "test_degraded_timeline_subquery_matrix.ans"
        )
        tdCom.compare_testcase_result(
            input_file, expected_file, "test_degraded_timeline_subquery_matrix", sort_rows=True
        )

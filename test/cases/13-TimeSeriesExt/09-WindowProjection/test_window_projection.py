# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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

import datetime
import os
from new_test_framework.utils import tdLog, tdSql, tdCom


class TestWindowProjection:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_window_projection(self):
        """Window Projection

        1. Test the window query with projection select list

        Catalog:
            - Timeseries:WindowProjection

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-05-11 Jing Sima Created file

        """
        self.fill_error_case()
        self.agg_mixed_scalar_error()
        self.scalar_agg_mode()
        self.edge_inans()
        self.small_data_inans()
        self.fill_inans()
        self.largedata_inans()
        self.partition_inans()
        self.pseudo_col_nested_expr()

    def test_interval_pseudo_column_boundaries(self):
        """INTERVAL 窗口伪列边界

        1. 验证三种时间精度下聚合、明细和多行函数的结束边界及窗口长度一致。
        2. 覆盖窗口边界数据、滑动窗口、分区及自然月窗口。
        3. 验证其他四种窗口仍使用闭区间终点及原有持续时间。

        Catalog:
            - Timeseries:WindowProjection

        Since: v3.4.4.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-22 wpan 添加 INTERVAL 伪列边界回归测试
        """
        self.do_interval_pseudo_column_boundaries()
        self.do_calendar_interval_pseudo_columns()
        self.do_other_window_pseudo_columns()

    def check_pseudo_column_rows(self, sql, expected):
        tdSql.query(sql)
        tdSql.checkRows(len(expected))
        for row, values in enumerate(expected):
            for col, value in enumerate(values):
                tdSql.checkData(row, col, value)

    def do_interval_pseudo_column_boundaries(self):
        for precision, scale in (("ms", 1000), ("us", 1000000), ("ns", 1000000000)):
            dbname = f"test_wp_pseudo_{precision}"
            tdSql.execute(f"DROP DATABASE IF EXISTS {dbname}")
            tdSql.execute(f"CREATE DATABASE {dbname} PRECISION '{precision}' VGROUPS 2")
            try:
                tdSql.execute(f"USE {dbname}")
                tdSql.execute("CREATE STABLE meters (ts TIMESTAMP, v INT) TAGS (gid INT)")
                base = 1767225600 * scale
                width = 600 * scale
                offsets = (120 * scale, 420 * scale, 540 * scale, width - 1, width, 1440 * scale)
                for table in ("d1", "d2"):
                    tdSql.execute(f"CREATE TABLE {table} USING meters TAGS (1)")
                    values = " ".join(f"({base + offset}, {i + 1})" for i, offset in enumerate(offsets))
                    tdSql.execute(f"INSERT INTO {table} VALUES {values}")

                columns = ("_wstart, _wend, _wduration, CAST(_wstart AS BIGINT), "
                           "CAST(_wend AS BIGINT), _wduration + 0")
                for source in ("d1", "meters PARTITION BY tbname"):
                    copies = 1 if source == "d1" else 2
                    for clause, step in (("INTERVAL(10m)", width), ("INTERVAL(10m) SLIDING(5m)", width // 2)):
                        detail = []
                        counts = {}
                        for i, offset in enumerate(offsets):
                            start = (offset // step) * step
                            while start + width > offset:
                                key = (base + start, base + start + width, width)
                                detail.append((*key, *key, base + offset))
                                counts[key] = counts.get(key, 0) + 1
                                start -= step
                        for mode in ("", "SCALAR "):
                            for value in ("v", "csum(v)"):
                                sql = (f"SELECT {mode}{columns}, ts, {value} "
                                       f"FROM {source} {clause} ORDER BY 1, 7")
                                self.check_pseudo_column_rows(sql, sorted(detail * copies))
                        expected = sorted([(*key, *key, count) for key, count in counts.items()] * copies)
                        for mode in ("", "AGG "):
                            sql = f"SELECT {mode}{columns}, COUNT(*) FROM {source} {clause} ORDER BY 1"
                            self.check_pseudo_column_rows(sql, expected)
            finally:
                tdSql.execute(f"DROP DATABASE IF EXISTS {dbname}")
        print("INTERVAL 各精度及执行模式伪列检查 [ passed ]")

    def do_calendar_interval_pseudo_columns(self):
        tdSql.execute("DROP DATABASE IF EXISTS test_wp_pseudo_month")
        tdSql.execute("CREATE DATABASE test_wp_pseudo_month VGROUPS 1")
        try:
            tdSql.execute("USE test_wp_pseudo_month")
            tdSql.execute("CREATE TABLE t (ts TIMESTAMP, v INT)")
            tdSql.execute("INSERT INTO t VALUES ('2026-01-15 12:00:00', 1) ('2026-02-15 12:00:00', 2)")
            expected = [
                ("2026-01-01 00:00:00.000", "2026-02-01 00:00:00.000", 31 * 86400000),
                ("2026-02-01 00:00:00.000", "2026-03-01 00:00:00.000", 28 * 86400000),
            ]
            for value in ("v", "csum(v)", "count(*)"):
                sql = (f"SELECT _wstart, _wend, _wduration, "
                       f"CAST(_wend AS BIGINT) - CAST(_wstart AS BIGINT), _wduration + 0, "
                       f"{value} FROM t INTERVAL(1n) ORDER BY 1")
                self.check_pseudo_column_rows(sql, [(*row, row[2], row[2]) for row in expected])
        finally:
            tdSql.execute("DROP DATABASE IF EXISTS test_wp_pseudo_month")
        print("自然月 INTERVAL 伪列检查 [ passed ]")

    def do_other_window_pseudo_columns(self):
        tdSql.execute("DROP DATABASE IF EXISTS test_wp_pseudo_other")
        tdSql.execute("CREATE DATABASE test_wp_pseudo_other VGROUPS 1")
        try:
            tdSql.execute("USE test_wp_pseudo_other")
            tdSql.execute("CREATE TABLE t (ts TIMESTAMP, v INT)")
            base = 1767225600000
            tdSql.execute(f"INSERT INTO t VALUES ({base}, 1) ({base + 1000}, 1) ({base + 2000}, 1)")
            columns = ("_wstart, _wend, _wduration, CAST(_wstart AS BIGINT), "
                           "CAST(_wend AS BIGINT), _wduration + 0")
            for clause in ("STATE_WINDOW(v)", "SESSION(ts, 2s)", "COUNT_WINDOW(3)",
                           f"EVENT_WINDOW START WITH v = 1 END WITH ts = {base + 2000}"):
                for value, rows in (("v", 3), ("csum(v)", 3), ("count(*)", 1)):
                    expected = [(base, base + 2000, 2000, base, base + 2000, 2000)] * rows
                    mode = "AGG " if value == "count(*)" else "SCALAR "
                    sql = f"SELECT {mode}{columns}, {value} FROM t {clause} ORDER BY 1"
                    self.check_pseudo_column_rows(sql, expected)
        finally:
            tdSql.execute("DROP DATABASE IF EXISTS test_wp_pseudo_other")
        print("非 INTERVAL 窗口伪列检查 [ passed ]")

    # ==================================================================
    # Data preparation helpers
    # ==================================================================

    def prepare_small_data(self):
        """Create a small dataset for basic correctness tests.

        Database: test_wp_small (vgroups=1)
        Super table: meters(ts timestamp, current float, voltage int, phase float)
                     tags(location nchar(64), groupid int)
        Child tables:
          d1001 (Beijing, 1)   — voltage always 220
          d1002 (Shanghai, 2)  — voltage alternates 220/221
          d1003 (Shenzhen, 1)  — voltage always 221
        Each child: 10 rows at 1s interval with a gap at seconds 5-7
          rows at seconds 0,1,2,3,4  and  8,9,10,11,12
        """
        tdSql.execute("DROP DATABASE IF EXISTS test_wp_small")
        tdSql.execute("CREATE DATABASE test_wp_small VGROUPS 1")
        tdSql.execute("USE test_wp_small")

        tdSql.execute(
            "CREATE TABLE meters "
            "(ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT) "
            "TAGS(location NCHAR(64), groupid INT)"
        )
        tdSql.execute("CREATE TABLE d1001 USING meters TAGS('Beijing', 1)")
        tdSql.execute("CREATE TABLE d1002 USING meters TAGS('Shanghai', 2)")
        tdSql.execute("CREATE TABLE d1003 USING meters TAGS('Shenzhen', 1)")

        base = datetime.datetime(2024, 1, 1)
        secs_present = [0, 1, 2, 3, 4, 8, 9, 10, 11, 12]

        for tbl, volt_fn in [
            ("d1001", lambda _i: 220),
            ("d1002", lambda _i: 220 if _i % 2 == 0 else 221),
            ("d1003", lambda _i: 221),
        ]:
            vals = []
            for idx, s in enumerate(secs_present):
                ts = (base + datetime.timedelta(seconds=s)).strftime("%Y-%m-%d %H:%M:%S.000")
                cur = 1.0 + idx * 0.1
                volt = volt_fn(idx)
                phs = 0.3 + idx * 0.01
                vals.append(f"('{ts}', {cur:.2f}, {volt}, {phs:.3f})")
            tdSql.execute(f"INSERT INTO {tbl} VALUES " + ",".join(vals))

    def prepare_large_data(self):
        """Create a large dataset (>4096 rows per table) for cross-block tests.

        Database: test_wp_large (vgroups=2)
        Super table: meters_large — same schema as meters
        Child tables: d2001-d2005, each with 6000 rows at 1s interval
        Voltage: 220 for first 3000 rows, 221 for next 3000 rows
        """
        tdSql.execute("DROP DATABASE IF EXISTS test_wp_large")
        tdSql.execute("CREATE DATABASE test_wp_large VGROUPS 2")
        tdSql.execute("USE test_wp_large")

        tdSql.execute(
            "CREATE TABLE meters_large "
            "(ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT) "
            "TAGS(location NCHAR(64), groupid INT)"
        )
        locations = ["Beijing", "Shanghai", "Shenzhen", "Guangzhou", "Hangzhou"]
        for i in range(5):
            tbl = f"d200{i + 1}"
            tdSql.execute(
                f"CREATE TABLE {tbl} USING meters_large TAGS('{locations[i]}', {(i % 3) + 1})"
            )
            base = datetime.datetime(2024, 1, 1)
            for batch_start in range(0, 6000, 500):
                vals = []
                for j in range(batch_start, min(batch_start + 500, 6000)):
                    ts = (base + datetime.timedelta(seconds=j)).strftime("%Y-%m-%d %H:%M:%S")
                    cur = 1.0 + (j % 100) * 0.01
                    volt = 220 if j < 3000 else 221
                    phs = 0.3 + (j % 50) * 0.001
                    vals.append(f"('{ts}', {cur:.2f}, {volt}, {phs:.3f})")
                tdSql.execute(f"INSERT INTO {tbl} VALUES " + ",".join(vals))

    def prepare_many_children(self):
        """Create a dataset with many child tables for partition tests.

        Database: test_wp_partition (vgroups=4)
        Super table: meters_part — same schema
        20 child tables: d3001-d3020 with varied tags
        100 rows per child table at 1s interval
        groupid cycles through 1-5
        """
        tdSql.execute("DROP DATABASE IF EXISTS test_wp_partition")
        tdSql.execute("CREATE DATABASE test_wp_partition VGROUPS 4")
        tdSql.execute("USE test_wp_partition")

        tdSql.execute(
            "CREATE TABLE meters_part "
            "(ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT) "
            "TAGS(location NCHAR(64), groupid INT)"
        )
        cities = [
            "Beijing", "Shanghai", "Shenzhen", "Guangzhou", "Hangzhou",
            "Chengdu", "Wuhan", "Nanjing", "Xian", "Suzhou",
            "Tianjin", "Changsha", "Zhengzhou", "Dongguan", "Qingdao",
            "Shenyang", "Ningbo", "Kunming", "Dalian", "Xiamen",
        ]
        base = datetime.datetime(2024, 1, 1)
        for i in range(20):
            tbl = f"d{3001 + i}"
            gid = (i % 5) + 1
            tdSql.execute(
                f"CREATE TABLE {tbl} USING meters_part TAGS('{cities[i]}', {gid})"
            )
            vals = []
            for j in range(100):
                ts = (base + datetime.timedelta(seconds=j)).strftime("%Y-%m-%d %H:%M:%S")
                cur = 1.0 + (j % 50) * 0.02
                volt = 220 if j < 50 else 221
                phs = 0.3 + (j % 30) * 0.005
                vals.append(f"('{ts}', {cur:.2f}, {volt}, {phs:.3f})")
            tdSql.execute(f"INSERT INTO {tbl} VALUES " + ",".join(vals))


    # ==================================================================
    # Negative tests — these must remain as pytest (tdSql.error)
    # ==================================================================

    def fill_error_case(self):
        self.prepare_small_data()

        # Verify FILL(PREV) is rejected in projection-mode window queries that contain raw columns without aggregate functions.
        tdSql.error(
            "SELECT _wstart, ts, current FROM d1001 "
            "WHERE ts >= '2024-01-01 00:00:00' AND ts < '2024-01-01 00:00:15' "
            "INTERVAL(3s) FILL(PREV)"
        )

        # Verify FILL(NEXT) is rejected in projection-mode window queries that contain raw columns without aggregate functions.
        tdSql.error(
            "SELECT _wstart, ts, current FROM d1001 "
            "WHERE ts >= '2024-01-01 00:00:00' AND ts < '2024-01-01 00:00:15' "
            "INTERVAL(3s) FILL(NEXT)"
        )

        # Verify FILL(LINEAR) is rejected in projection-mode window queries that contain raw columns without aggregate functions.
        tdSql.error(
            "SELECT _wstart, ts, current FROM d1001 "
            "WHERE ts >= '2024-01-01 00:00:00' AND ts < '2024-01-01 00:00:15' "
            "INTERVAL(3s) FILL(LINEAR)"
        )

        # Verify FILL(NEAR) is rejected in projection-mode window queries that contain raw columns without aggregate functions.
        tdSql.error(
            "SELECT _wstart, ts, current FROM d1001 "
            "WHERE ts >= '2024-01-01 00:00:00' AND ts < '2024-01-01 00:00:15' "
            "INTERVAL(3s) FILL(NEAR)"
        )

    def agg_mixed_scalar_error(self):
        """Aggregate mixed with raw column/scalar func error

        Verify that mixing raw columns with aggregate functions in a window query is correctly rejected.
        """
        self.prepare_small_data()
        tdSql.error("SELECT _wstart, ts, avg(current) FROM d1001 INTERVAL(3s)")
        tdSql.error("SELECT _wstart, ts, sum(current) FROM d1001 SESSION(ts, 5s)")
        tdSql.error(
            "SELECT _wstart, ts, count(*), voltage FROM d1001 STATE_WINDOW(voltage)"
        )
        tdSql.error(
            "SELECT _wstart, sin(current), avg(current) FROM d1001 INTERVAL(3s)"
        )
        tdSql.error(
            "SELECT _wstart, ts, avg(current) FROM d1001 "
            "INTERVAL(3s) HAVING avg(current) > 1.0"
        )
        tdSql.query(
            "SELECT ts, current FROM d1001 HAVING current > 1.0"
        )
        tdSql.checkRows(9)

    # ==================================================================
    # in/ans validation tests — full output comparison
    # ==================================================================

    def scalar_agg_mode(self):
        """Small-data in/ans validation with scalar/agg mode

        Run 82 queries on 3x10 rows + null table covering 3 window mode,
        basic 5 window types, super table, scalar expressions, pseudo cols,
        FILL, WHERE, HAVING, ORDER BY, LIMIT, subqueries, csum, child table HAVING,
        HAVING col not in SELECT, and regressions.
        """

        self.prepare_small_data()
        tdSql.execute("CREATE TABLE d_null USING meters TAGS('NullCity', 9)")
        tdSql.execute(
            "INSERT INTO d_null VALUES"
            "('2024-01-01 00:00:00', NULL, 220, 0.300),"
            "('2024-01-01 00:00:01', 1.50, NULL, 0.300),"
            "('2024-01-01 00:00:02', NULL, NULL, NULL)"
        )

        sqlFile = os.path.join(
            os.path.dirname(__file__), "in",
            "test_window_projection_mode.in"
        )
        ansFile = os.path.join(
            os.path.dirname(__file__), "ans",
            "test_window_projection_mode.ans"
        )
        tdCom.compare_testcase_result(
            sqlFile, ansFile, "test_window_projection_mode"
        )

    def small_data_inans(self):
        """Small-data in/ans validation

        Run 82 queries on 3x10 rows + null table covering basic 5 window
        types, super table, scalar expressions, pseudo cols, FILL, WHERE,
        HAVING, ORDER BY, LIMIT, subqueries, csum, child table HAVING,
        HAVING col not in SELECT, and regressions.
        """
        self.prepare_small_data()
        tdSql.execute("CREATE TABLE d_null USING meters TAGS('NullCity', 9)")
        tdSql.execute(
            "INSERT INTO d_null VALUES"
            "('2024-01-01 00:00:00', NULL, 220, 0.300),"
            "('2024-01-01 00:00:01', 1.50, NULL, 0.300),"
            "('2024-01-01 00:00:02', NULL, NULL, NULL)"
        )
        sqlFile = os.path.join(
            os.path.dirname(__file__), "in",
            "test_window_projection_small.in"
        )
        ansFile = os.path.join(
            os.path.dirname(__file__), "ans",
            "test_window_projection_small.ans"
        )
        tdCom.compare_testcase_result(
            sqlFile, ansFile, "test_window_projection_small"
        )

    def edge_inans(self):
        """Edge-case in/ans validation

        Run self-contained queries on edge cases including empty tables
        and single-row tables to verify boundary behavior.
        """
        sqlFile = os.path.join(
            os.path.dirname(__file__), "in",
            "test_window_projection_edge.in"
        )
        ansFile = os.path.join(
            os.path.dirname(__file__), "ans",
            "test_window_projection_edge.ans"
        )
        tdCom.compare_testcase_result(
            sqlFile, ansFile, "test_window_projection_edge"
        )

    def fill_inans(self):
        """Fill in projection mode in/ans validation

        Run fill queries (NULL/NULL_F/NONE/VALUE/VALUE_F) on the small
        dataset covering single/multi columns, scalar expressions, pseudo
        cols, partition by, HAVING, ORDER BY, LIMIT, subqueries, csum,
        NULL-data tables, leading/trailing fill, and edge ranges.
        """
        self.prepare_small_data()
        tdSql.execute("USE test_wp_small")
        tdSql.execute("CREATE TABLE IF NOT EXISTS d_null USING meters TAGS('NullCity', 9)")
        tdSql.execute(
            "INSERT INTO d_null VALUES"
            "('2024-01-01 00:00:00', NULL, 220, 0.300),"
            "('2024-01-01 00:00:01', 1.50, NULL, 0.300),"
            "('2024-01-01 00:00:02', NULL, NULL, NULL)"
        )

        sqlFile = os.path.join(
            os.path.dirname(__file__), "in",
            "test_window_projection_fill.in"
        )
        ansFile = os.path.join(
            os.path.dirname(__file__), "ans",
            "test_window_projection_fill.ans"
        )
        tdCom.compare_testcase_result(
            sqlFile, ansFile, "test_window_projection_fill"
        )

    def largedata_inans(self):
        """Large-data cross-block in/ans validation

        Run 7 queries on 5x6000 rows to verify cross-block correctness
        with full data comparison.
        """
        self.prepare_large_data()
        sqlFile = os.path.join(
            os.path.dirname(__file__), "in",
            "test_window_projection_largedata.in"
        )
        ansFile = os.path.join(
            os.path.dirname(__file__), "ans",
            "test_window_projection_largedata.ans"
        )
        tdCom.compare_testcase_result(
            sqlFile, ansFile, "test_window_projection_largedata"
        )

    def partition_inans(self):
        """Multi-partition in/ans validation

        Run 3 queries on 20x100 rows across 4 vgroups to verify
        PARTITION BY tbname/groupid with different window types.
        """
        self.prepare_many_children()
        sqlFile = os.path.join(
            os.path.dirname(__file__), "in",
            "test_window_projection_partition.in"
        )
        ansFile = os.path.join(
            os.path.dirname(__file__), "ans",
            "test_window_projection_partition.ans"
        )
        tdCom.compare_testcase_result(
            sqlFile, ansFile, "test_window_projection_partition"
        )

    def pseudo_col_nested_expr(self):
        """Nested window pseudo columns in scalar expressions

        _wstart/_wend/_wduration used inside scalar expressions (CAST, arithmetic,
        TIMEDIFF) together with raw columns must not crash taosd and must return the
        same window bounds as the top-level pseudo columns. Covers fixed INTERVAL
        windows, dynamic SESSION windows, expressions that only become valid under
        the final dynamic window bounds, and 10000-row single windows (sealed blocks
        plus tail block) for SESSION/COUNT/STATE/EVENT windows.
        """
        tdSql.execute("DROP DATABASE IF EXISTS test_wp_pseudo_nested")
        tdSql.execute("CREATE DATABASE test_wp_pseudo_nested VGROUPS 1")
        tdSql.execute("USE test_wp_pseudo_nested")
        tdSql.execute("CREATE TABLE t_interval (ts TIMESTAMP, power INT)")
        tdSql.execute(
            "CREATE STABLE st_session (ts TIMESTAMP, power INT) TAGS (gid INT)"
        )
        tdSql.execute("CREATE TABLE t_session USING st_session TAGS (1)")
        tdSql.execute("CREATE TABLE t_big (ts TIMESTAMP, v INT)")
        tdSql.execute("CREATE TABLE t_state (ts TIMESTAMP, st INT)")

        base = datetime.datetime(2026, 1, 1, 8, 0, 0)
        vals = []
        for i in range(1200):
            ts = (base + datetime.timedelta(seconds=i)).strftime("%Y-%m-%d %H:%M:%S.000")
            vals.append(f"('{ts}', {i % 100})")
        for start in range(0, len(vals), 500):
            tdSql.execute(
                "INSERT INTO t_interval VALUES " + ",".join(vals[start:start + 500])
            )

        # 600 rows per session window with a gap of 11s after the 600th row.
        vals = []
        t = base
        for i in range(1200):
            if i == 600:
                t += datetime.timedelta(seconds=10)
            ts = t.strftime("%Y-%m-%d %H:%M:%S.000")
            vals.append(f"('{ts}', {i % 100})")
            t += datetime.timedelta(seconds=1)
        for start in range(0, len(vals), 500):
            tdSql.execute(
                "INSERT INTO t_session VALUES " + ",".join(vals[start:start + 500])
            )

        # 10000 rows in one window: exceeds the 4096-row dynamic window output
        # capacity so sealed blocks plus the tail block are exercised.
        big_vals = []
        state_vals = []
        for i in range(10000):
            ts = (base + datetime.timedelta(seconds=i)).strftime("%Y-%m-%d %H:%M:%S.000")
            big_vals.append(f"('{ts}', {i})")
            state_vals.append(f"('{ts}', 0)")
        for start in range(0, len(big_vals), 500):
            tdSql.execute("INSERT INTO t_big VALUES " + ",".join(big_vals[start:start + 500]))
            tdSql.execute("INSERT INTO t_state VALUES " + ",".join(state_vals[start:start + 500]))

        # 1200 rows cover two 10m windows (600 rows each, spanning output blocks).
        tdSql.query(
            "SELECT _wstart, _wend, "
            "CAST(_wend AS BIGINT) - CAST(_wstart AS BIGINT) AS slot_ms, "
            "TIMEDIFF(_wend, _wstart) AS td, _wduration AS wd, "
            "TO_ISO8601(_wstart) AS iso_ws, "
            "TO_ISO8601(CAST(CAST(_wstart AS BIGINT) AS TIMESTAMP)) AS iso_ws_nested, "
            "TO_ISO8601(_wend) AS iso_we, "
            "TO_ISO8601(CAST(CAST(_wend AS BIGINT) AS TIMESTAMP)) AS iso_we_nested, "
            "ts, power "
            "FROM t_interval "
            "WHERE ts >= '2026-01-01 08:00:00' AND ts < '2026-01-01 08:20:00' "
            "INTERVAL(10m)"
        )
        tdSql.checkRows(1200)
        interval_windows = set()
        for row in tdSql.queryResult:
            slot_ms, td, wd = int(row[2]), int(row[3]), int(row[4])
            assert slot_ms == 600000, row
            assert td == 600000, row
            assert wd == 600000, row
            assert row[5] == row[6], row
            assert row[7] == row[8], row
            interval_windows.add((row[5], row[7]))
        assert len(interval_windows) == 2, interval_windows

        # Session windows close only after their final range is known; every row of
        # a window must still report one consistent window range for nested casts.
        tdSql.query(
            "SELECT _wstart, _wend, CAST(_wstart AS BIGINT) AS ws, "
            "CAST(_wend AS BIGINT) AS we, CAST(_wend AS BIGINT) - CAST(_wstart AS BIGINT) AS d, "
            "TIMEDIFF(_wend, _wstart) AS td, _wduration AS wd, "
            "TO_ISO8601(_wstart) AS iso_ws, "
            "TO_ISO8601(CAST(CAST(_wstart AS BIGINT) AS TIMESTAMP)) AS iso_ws_nested, "
            "TO_ISO8601(_wend) AS iso_we, "
            "TO_ISO8601(CAST(CAST(_wend AS BIGINT) AS TIMESTAMP)) AS iso_we_nested, ts "
            "FROM t_session SESSION(ts, 3s)"
        )
        tdSql.checkRows(1200)
        session_counts = {}
        for row in tdSql.queryResult:
            ws, we = int(row[2]), int(row[3])
            d, td, wd = int(row[4]), int(row[5]), int(row[6])
            assert we - ws == d, row
            assert d == td, row
            assert d == wd, row
            assert row[7] == row[8], row
            assert row[9] == row[10], row
            key = (ws, we)
            session_counts[key] = session_counts.get(key, 0) + 1
        assert len(session_counts) == 2, session_counts
        assert sorted(session_counts.values()) == [600, 600], session_counts

        # One 10000-row window across sealed blocks and the tail block for all
        # dynamic window types: every row must report the final range.
        def check_single_window(sql):
            tdSql.query(sql)
            tdSql.checkRows(10000)
            cs_set = set()
            cw_set = set()
            ts_list = []
            for row in tdSql.queryResult:
                cs, cw, wd, ts_ms = int(row[0]), int(row[1]), int(row[2]), int(row[3])
                assert wd == 9999000, row
                assert cw - cs == 9999000, row
                cs_set.add(cs)
                cw_set.add(cw)
                ts_list.append(ts_ms)
            assert len(cs_set) == 1, len(cs_set)
            assert len(cw_set) == 1, len(cw_set)
            assert cs_set.pop() == min(ts_list)
            assert cw_set.pop() == max(ts_list)
            assert max(ts_list) - min(ts_list) == 9999000

        check_single_window(
            "SELECT CAST(_wstart AS BIGINT) AS cs, CAST(_wend AS BIGINT) AS cw, "
            "_wduration AS wd, CAST(ts AS BIGINT) AS ts_ms FROM t_big SESSION(ts, 3s)"
        )
        check_single_window(
            "SELECT CAST(_wstart AS BIGINT) AS cs, CAST(_wend AS BIGINT) AS cw, "
            "_wduration AS wd, CAST(ts AS BIGINT) AS ts_ms FROM t_big COUNT_WINDOW(10000)"
        )
        check_single_window(
            "SELECT CAST(_wstart AS BIGINT) AS cs, CAST(_wend AS BIGINT) AS cw, "
            "_wduration AS wd, CAST(ts AS BIGINT) AS ts_ms FROM t_state STATE_WINDOW(st)"
        )
        check_single_window(
            "SELECT CAST(_wstart AS BIGINT) AS cs, CAST(_wend AS BIGINT) AS cw, "
            "_wduration AS wd, CAST(ts AS BIGINT) AS ts_ms FROM t_big "
            "event_window start with v = 0 end with v = 9999"
        )

        # Expressions whose temporary window value would fail must be evaluated only
        # with the final window bounds (here _wduration is 9999000).
        tdSql.query(
            "SELECT ts, _wduration, "
            "repeat('a', CASE WHEN _wduration < 5000000 THEN 100000 ELSE 1 END) AS r "
            "FROM t_big SESSION(ts, 3s)"
        )
        tdSql.checkRows(10000)
        for row in tdSql.queryResult:
            assert int(row[1]) == 9999000, row
            assert row[2] == "a", row

        tdSql.query(
            "SELECT ts, "
            "mask_partial('abc', CAST(_wduration/1000-5000 AS INT), 0, 'x') AS m "
            "FROM t_big SESSION(ts, 3s)"
        )
        tdSql.checkRows(10000)
        for row in tdSql.queryResult:
            assert row[1] == "xxx", row

        tdSql.execute("DROP DATABASE IF EXISTS test_wp_pseudo_nested")

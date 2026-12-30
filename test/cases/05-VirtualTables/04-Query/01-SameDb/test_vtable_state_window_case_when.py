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
"""state_window aggregates with expression parameters on a multi-origin virtual table.

The VtableWindow optimizer rewrites a state_window query over a virtual normal
table by splitting each aggregate function onto the source scan of its column
parameter.  Aggregates over expressions (sum(case when
... end), sum(attr1 + attr4)) cannot be split that way and used to be silently
dropped from the plan, so their output columns could no longer be resolved and
the query failed with TSDB_CODE_PLAN_SLOT_NOT_FOUND
("Planner slot key not found").

These expression aggregates use the VirtualScan -> StateWindow path and
produce the same result as the aggregate over the merged virtual rows.

Catalog:
    - VirtualTable

Since: v3.4.4.0

Labels: virtual,state_window,ci,functional

Jira: None

Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7177829996

History:
    - 2026-11-23 tdcrew created
"""
from new_test_framework.utils import tdLog, tdSql


DB = "test_vt_state_win_case"
BASE_TS = 1577840401000  # 2020-01-01 01:00:01 UTC


class TestVtableStateWindowCaseWhen:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdSql.execute(f"drop database if exists {DB};")
        tdSql.execute(f"create database {DB} vgroups 2;")
        # motor1: ts 01..04, MillRun = 1,1,2,2
        tdSql.execute(
            f"create table {DB}.origin1 (ts timestamp, MillRun int, attr1 int, attr2 int, attr3 int, current1 int)"
        )
        tdSql.execute(
            f"insert into {DB}.origin1 values "
            f"({BASE_TS + 0}, 1, 10, 100, 1000, NULL) "
            f"({BASE_TS + 1000}, 1, 20, 200, 2000, NULL) "
            f"({BASE_TS + 2000}, 2, 30, 300, 3000, 0) "
            f"({BASE_TS + 3000}, 2, 40, 400, 4000, 0)"
        )
        # motor2: only rows at ts 02 and ts 04, so the merged virtual rows carry
        # NULL for attr4..attr6 at ts 01 and ts 03.
        tdSql.execute(f"create table {DB}.origin2 (ts timestamp, attr4 int, attr5 int, attr6 int)")
        tdSql.execute(
            f"insert into {DB}.origin2 values "
            f"({BASE_TS + 1000}, 50, 500, 5000) "
            f"({BASE_TS + 3000}, 60, 600, 6000)"
        )
        tdSql.execute(
            f"create vtable {DB}.vt_test (ts timestamp, "
            f"MillRun int from {DB}.origin1.MillRun, "
            f"current1 int from {DB}.origin1.current1, "
            f"attr1 int from {DB}.origin1.attr1, "
            f"attr2 int from {DB}.origin1.attr2, "
            f"attr3 int from {DB}.origin1.attr3, "
            f"attr4 int from {DB}.origin2.attr4, "
            f"attr5 int from {DB}.origin2.attr5, "
            f"attr6 int from {DB}.origin2.attr6)"
        )

    @staticmethod
    def _check_windows(sql, expected, split):
        tdSql.query(f"explain verbose true {sql}")
        uses_split = any(
            "Dynamic Query Control for Virtual Table Window" in row[0] for row in tdSql.queryResult
        )
        assert uses_split == split, tdSql.queryResult

        tdSql.query(sql)
        tdSql.checkRows(len(expected))
        for row, (start_ms, *values) in enumerate(expected):
            # Native returns local datetimes and REST returns timezone-aware ones.
            tdSql.checkEqual(round(tdSql.getData(row, 0).timestamp() * 1000), start_ms)
            for col, value in enumerate(values, start=1):
                tdSql.checkData(row, col, value)

    # --- impl ---
    def do_case_when_agg_query(self):
        # The customer query shape: pseudo-column expression, case-when
        # aggregates and extend, over a multi-origin virtual table.
        sql = (
            f"select _wstart + 0s as output_timestamp, "
            f"sum(case when attr1 is null then 0 else attr1 end) as m1_c1, "
            f"sum(case when attr2 is null then 0 else attr2 end) as m1_c2, "
            f"max(case when attr3 is null then 0 else attr3 end) as m1_cmax, "
            f"sum(case when attr4 is null then 0 else attr4 end) as m2_c1, "
            f"sum(case when attr5 is null then 0 else attr5 end) as m2_c2, "
            f"max(case when attr6 is null then 0 else attr6 end) as m2_cmax "
            f"from {DB}.vt_test where ts >= {BASE_TS} "
            f"state_window (MillRun) extend (1)"
        )
        self._check_windows(sql, [
            (BASE_TS, 30, 300, 2000, 50, 500, 5000),
            (BASE_TS + 2000, 70, 700, 4000, 60, 600, 6000),
        ], split=False)

    def do_expression_param_agg_query(self):
        sql = f"select _wstart, sum(attr1 + attr4) from {DB}.vt_test state_window(MillRun)"
        self._check_windows(sql, [(BASE_TS, 70), (BASE_TS + 2000, 100)], split=False)

    def do_two_column_agg_query(self):
        sql = f"select _wstart, corr(attr1, attr2), sum(attr4) from {DB}.vt_test state_window(MillRun)"
        self._check_windows(sql, [(BASE_TS, 1.0, 50), (BASE_TS + 2000, 1.0, 60)], split=False)

    def do_count_star_query(self):
        sql = f"select _wstart, count(*), sum(attr4) from {DB}.vt_test state_window(MillRun)"
        self._check_windows(sql, [(BASE_TS, 2, 50), (BASE_TS + 2000, 2, 60)], split=False)

    def do_plain_column_agg_query(self):
        sql = (
            f"select _wstart, sum(attr1), sum(attr2), max(attr3), sum(attr4), sum(attr5), max(attr6) "
            f"from {DB}.vt_test state_window(MillRun)"
        )
        self._check_windows(sql, [
            (BASE_TS, 30, 300, 2000, 50, 500, 5000),
            (BASE_TS + 2000, 70, 700, 4000, 60, 600, 6000),
        ], split=True)

    def do_start_end_true_for_query(self):
        sql = (
            f"select _wstart, count(*), sum(attr1), sum(attr4) "
            f"from {DB}.vt_test state_window(MillRun) "
            f"true_for(start(count 2), end(count 2)) order by _wstart"
        )
        self._check_windows(sql, [
            (BASE_TS, 2, 30, 50),
            (BASE_TS + 2000, 2, 70, 60),
        ], split=False)

        tdSql.execute(f"create table {DB}.start_source (ts timestamp, s int)")
        tdSql.execute(f"create table {DB}.middle_source (ts timestamp, v int)")
        tdSql.execute(
            f"insert into {DB}.start_source values ({BASE_TS}, 1) ({BASE_TS + 2000}, 1)"
        )
        tdSql.execute(f"insert into {DB}.middle_source values ({BASE_TS + 1000}, 7)")
        tdSql.execute(
            f"create vtable {DB}.vt_start (ts timestamp, "
            f"s int from {DB}.start_source.s, v int from {DB}.middle_source.v)"
        )
        sql = (
            f"select _wstart, avg(v) from {DB}.vt_start "
            f"state_window(s) true_for(start(count 2))"
        )
        self._check_windows(sql, [], split=False)

        tdSql.execute(f"create table {DB}.key_source (ts timestamp, a int, b int)")
        tdSql.execute(f"create table {DB}.metric_source (ts timestamp, v int)")
        tdSql.execute(
            f"insert into {DB}.key_source values "
            f"({BASE_TS}, 1, NULL) ({BASE_TS + 1000}, 2, 2) "
            f"({BASE_TS + 2000}, 1, 1) ({BASE_TS + 3000}, 1, 1)"
        )
        tdSql.execute(
            f"insert into {DB}.metric_source values "
            f"({BASE_TS}, 10) ({BASE_TS + 1000}, 20) "
            f"({BASE_TS + 2000}, 30) ({BASE_TS + 3000}, 40)"
        )
        tdSql.execute(
            f"create vtable {DB}.vt_key (ts timestamp, "
            f"a int from {DB}.key_source.a, b int from {DB}.key_source.b, "
            f"v int from {DB}.metric_source.v)"
        )
        sql = (
            f"select _wstart, _group_key(b), sum(v) from {DB}.vt_key "
            f"state_window(a,b) true_for(end(count 2)) order by _wstart"
        )
        self._check_windows(sql, [(BASE_TS, 1, 100)], split=False)

    def do_zero_or_true_for_query(self):
        sql = (
            f"select _wstart, sum(attr1), sum(attr4) from {DB}.vt_test "
            "state_window(MillRun) true_for(start(0s or count 2)) order by _wstart"
        )
        self._check_windows(sql, [(BASE_TS, 30, 50), (BASE_TS + 2000, 70, 60)], split=True)

    def do_filtered_window_query(self):
        query = (
            f"select _wstart + 0s as output_timestamp, sum(current1) as m1_c1, "
            f"sum(attr2) as m1_c2, max(attr3) as m1_max, "
            f"sum(attr4) as m2_c1, sum(attr5) as m2_c2, max(attr6) as m2_max "
            f"from {DB}.vt_test where ts >= {BASE_TS} state_window(MillRun)"
        )
        first = (BASE_TS, None, 300, 2000, 50, 500, 5000)
        second = (BASE_TS + 2000, 0, 700, 4000, 60, 600, 6000)
        self._check_windows(query, [first, second], split=True)
        for condition, expected in (
            ("m1_c1 is not null", [second]),
            ("m1_c1 is null", [first]),
            ("m1_c1 is not null and m2_c1 < 60", []),
        ):
            self._check_windows(f"select * from ({query}) w where {condition}", expected, split=True)

    def do_filtered_vstable_window_query(self):
        tdSql.execute(f"create stable {DB}.vs (ts timestamp, run_flag int, a int, b int) tags(t int) virtual 1")
        tdSql.execute(
            f"create vtable {DB}.vc (run_flag from {DB}.origin1.MillRun, "
            f"a from {DB}.origin1.current1, b from {DB}.origin2.attr4) using {DB}.vs tags(1)"
        )
        query = f"select _wstart as st, sum(a) as sa, max(b) as mb from {DB}.vs state_window(run_flag)"
        self._check_windows(f"select * from ({query}) w where sa is not null", [(BASE_TS + 2000, 0, 60)],
                            split=True)

    def do_vstable_start_true_for_query(self):
        tdSql.execute(f"create table {DB}.vs_state (ts timestamp, s int)")
        tdSql.execute(f"create table {DB}.vs_metric (ts timestamp, v int)")
        tdSql.execute(
            f"insert into {DB}.vs_state values ({BASE_TS}, 1) ({BASE_TS + 2000}, 1)"
        )
        tdSql.execute(f"insert into {DB}.vs_metric values ({BASE_TS + 1000}, 7)")
        tdSql.execute(f"create stable {DB}.vs_true (ts timestamp, s int, v int) tags(t int) virtual 1")
        tdSql.execute(
            f"create vtable {DB}.vs_child (s from {DB}.vs_state.s, "
            f"v from {DB}.vs_metric.v) using {DB}.vs_true tags(1)"
        )
        sql = f"select _wstart, sum(v) from {DB}.vs_true state_window(s) true_for(start(count 2))"
        self._check_windows(sql, [], split=False)

    def do_filtered_window_batches(self):
        # Only the last window matches, after several batches with no qualifying rows.
        tdSql.execute(f"create table {DB}.batch_source (ts timestamp, run_flag int, v int)")
        num_windows = 12290
        for start in range(0, num_windows, 500):
            rows = " ".join(
                f"({BASE_TS + i}, {i % 2}, {7 if i == num_windows - 1 else 'NULL'})"
                for i in range(start, min(start + 500, num_windows))
            )
            tdSql.execute(f"insert into {DB}.batch_source values {rows}")
        tdSql.execute(
            f"create vtable {DB}.batch_vt (ts timestamp, run_flag int from {DB}.batch_source.run_flag, "
            f"v int from {DB}.batch_source.v, other_metric int from {DB}.origin2.attr4)"
        )
        query = f"select _wstart, sum(v) as sv, max(other_metric) from {DB}.batch_vt state_window(run_flag)"
        self._check_windows(f"select * from ({query}) w where sv is not null",
                            [(BASE_TS + num_windows - 1, 7, None)], split=True)

    def do_percentile_agg_query(self):
        window = f"from {DB}.vt_test state_window(MillRun)"
        approx = f"select _wstart, sum(attr1), apercentile(attr4, 95) {window}"
        self._check_windows(approx, [(BASE_TS, 30, 50), (BASE_TS + 2000, 70, 60)], split=True)

        # Exact percentiles require both scan phases, including in a mixed window.
        exact = f"select _wstart, percentile(attr1, 50), apercentile(attr4, 95) {window}"
        self._check_windows(exact, [(BASE_TS, 15, 50), (BASE_TS + 2000, 35, 60)], split=False)

    # --- main ---
    def test_state_window_case_when(self):
        """Case-when aggregates over a virtual table state_window query

        1. customer query shape: _wstart + 0s, sum/max(case when ... end),
           extend(1) over a multi-origin virtual normal table
        2. cross-origin expression and two-column aggregate arguments keep the original window
        3. count(*) alongside a cross-origin aggregate
        4. plain single-column aggregates still follow the optimized path
        5. approximate percentiles can be split; exact percentiles retain both scan phases
        6. outer filters on virtual tables and virtual supertables distinguish NULL from zero
        7. entirely filtered batches do not hide subsequent matching windows

        Catalog:
            - VirtualTable

        Since: v3.4.4.0

        Labels: virtual,state_window,ci,functional

        Jira: None

        History:
            - 2026-11-23 tdcrew created
            - 2026-11-23 Joey Sima added outer window filter coverage
        """
        self.do_case_when_agg_query()
        self.do_expression_param_agg_query()
        self.do_two_column_agg_query()
        self.do_count_star_query()
        self.do_plain_column_agg_query()
        self.do_percentile_agg_query()
        self.do_filtered_window_query()
        self.do_filtered_vstable_window_query()
        self.do_filtered_window_batches()

    def test_state_window_start_end_true_for(self):
        """Effective START and END thresholds retain the virtual table timeline

        1. Aggregate columns from two physical origins in each state window.
        2. An intervening row from another origin interrupts START evidence.
        3. END confirmation projects the representative key after a partial-key glitch.
        4. A virtual stable keeps intervening rows when checking START evidence.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual,state_window,ci,functional

        Jira: None

        History:
            - 2026-11-28 Codex added START/END split guard regression
        """
        self.do_start_end_true_for_query()
        self.do_zero_or_true_for_query()
        self.do_vstable_start_true_for_query()

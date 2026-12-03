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

import time

import pytest

from new_test_framework.utils import tdLog, tdSql, tdStream


class TestStateWindowStartEndTrueFor:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def prepare(self):
        tdSql.execute("drop database if exists state_win_start_end_tf")
        tdSql.execute("create database state_win_start_end_tf vgroups 1")
        tdSql.execute("use state_win_start_end_tf")

    def insert_states(self, table, states, base):
        tdSql.execute(f"create table {table} (ts timestamp, v int)")
        values = " ".join(
            f"({base + index * 1000}, {'null' if value is None else value})"
            for index, value in enumerate(states)
        )
        tdSql.execute(f"insert into {table} values {values}")

    def check_windows(self, table, suffix, expected):
        tdSql.query(
            "select cast(_wstart as bigint), cast(_wend as bigint), count(*) "
            f"from {table} state_window(v) {suffix}"
        )
        assert tdSql.queryRows == len(expected), (table, suffix, tdSql.queryResult)
        tdSql.checkRows(len(expected))
        for row, (start, end, count) in enumerate(expected):
            tdSql.checkData(row, 0, start)
            tdSql.checkData(row, 1, end)
            tdSql.checkData(row, 2, count)

    def test_stable_prefix_incremental_aggregation(self):
        """A stable qualified prefix aggregates across blocks before END settles

        1. Keep a qualified state open across several scan blocks.
        2. Verify the open-window result before a state change.
        3. Confirm a second long-lived window aggregates and then settles correctly.
        4. Keep an earlier NULL key from blocking a later complete-key window.
        5. Verify forward extension and safe prefixes with pending block-tail candidates.

        Catalog:
            - Query:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        self.prepare()
        tdSql.execute("create table stable_prefix (ts timestamp, s int, v int)")
        base = 1767196800000
        stable_rows = 6000
        for offset in range(0, stable_rows, 500):
            values = " ".join(
                f"({base + row},1,2)" for row in range(offset, offset + 500)
            )
            tdSql.execute(f"insert into stable_prefix values {values}")

        suffix = "state_window(s) extend(0) true_for(start(count 2), end(count 2))"
        tdSql.query(
            "select cast(_wstart as bigint), cast(_wend as bigint), "
            f"count(*), sum(v) from stable_prefix {suffix}"
        )
        tdSql.checkRows(1)
        for column, expected in enumerate((base, base + stable_rows - 1, stable_rows, stable_rows * 2)):
            tdSql.checkData(0, column, expected)

        second_start = base + stable_rows + 100
        for offset in range(0, stable_rows, 500):
            values = " ".join(
                f"({second_start + row},2,3)" for row in range(offset, offset + 500)
            )
            tdSql.execute(f"insert into stable_prefix values {values}")
        tdSql.query(
            "select cast(_wstart as bigint), cast(_wend as bigint), "
            f"count(*), sum(v) from stable_prefix {suffix} order by _wstart"
        )
        tdSql.checkRows(2)
        for column, expected in enumerate((base, base + stable_rows - 1, stable_rows, stable_rows * 2)):
            tdSql.checkData(0, column, expected)
        for column, expected in enumerate((second_start, second_start + stable_rows - 1, stable_rows, stable_rows * 3)):
            tdSql.checkData(1, column, expected)

        third_start = second_start + stable_rows + 100
        tdSql.execute(
            f"insert into stable_prefix values ({third_start},3,4) "
            f"({third_start + 1},3,4)"
        )
        tdSql.query(
            "select cast(_wstart as bigint), cast(_wend as bigint), "
            f"count(*), sum(v) from stable_prefix {suffix} order by _wstart"
        )
        tdSql.checkRows(3)
        for column, expected in enumerate((second_start, second_start + stable_rows - 1, stable_rows, stable_rows * 3)):
            tdSql.checkData(1, column, expected)
        for column, expected in enumerate((third_start, third_start + 1, 2, 8)):
            tdSql.checkData(2, column, expected)

        tdSql.query(
            "select cast(_wstart as bigint), avg(v), min(v), max(v), first(v), last(v) "
            f"from stable_prefix {suffix} order by _wstart"
        )
        tdSql.checkRows(3)
        for row, (start, value) in enumerate(((base, 2), (second_start, 3), (third_start, 4))):
            tdSql.checkData(row, 0, start)
            for column in range(1, 6):
                tdSql.checkData(row, column, value)

        tdSql.query(
            "select cast(_wstart as bigint), count(*), sum(v) from stable_prefix "
            "state_window(s) extend(0) "
            "true_for(count 100, start(count 2), end(count 2)) order by _wstart"
        )
        tdSql.checkRows(2)
        for row, (start, value) in enumerate(((base, 2), (second_start, 3))):
            tdSql.checkData(row, 0, start)
            tdSql.checkData(row, 1, stable_rows)
            tdSql.checkData(row, 2, stable_rows * value)

        tdSql.query(
            "select cast(_wstart as bigint), cast(_wend as bigint), count(*) "
            "from stable_prefix state_window(s) extend(1) "
            "true_for(start(count 2), end(count 2)) order by _wstart"
        )
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, base)
        tdSql.checkData(0, 1, base + stable_rows + 99)
        tdSql.checkData(0, 2, stable_rows)
        tdSql.checkData(1, 0, second_start)
        tdSql.checkData(1, 1, third_start - 1)
        tdSql.checkData(1, 2, stable_rows)

        tdSql.execute("create table null_before_prefix (ts timestamp, s int, v int)")
        tdSql.execute(f"insert into null_before_prefix values ({base - 1},NULL,0)")
        for offset in range(0, 2000, 500):
            values = " ".join(
                f"({base + row},1,2)" for row in range(offset, offset + 500)
            )
            tdSql.execute(f"insert into null_before_prefix values {values}")
        tdSql.query(
            "select cast(_wstart as bigint), count(*), sum(v) "
            f"from null_before_prefix {suffix}"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, base)
        tdSql.checkData(0, 1, 2000)
        tdSql.checkData(0, 2, 4000)
        tdSql.query(
            "select cast(_wstart as bigint), count(*), sum(v) from null_before_prefix "
            "state_window(s) extend(2) true_for(start(count 2), end(count 2))"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, base - 1)
        tdSql.checkData(0, 1, 2001)
        tdSql.checkData(0, 2, 4000)

        for extend in (0, 2):
            tdSql.query(
                "select cast(_wstart as bigint), count(*), sum(v) from stable_prefix "
                f"state_window(s) extend({extend}) true_for(end(count 2)) order by _wstart"
            )
            tdSql.checkRows(3)
            for row, value in enumerate((2, 3, 4)):
                expected_count = stable_rows if row < 2 else 2
                tdSql.checkData(row, 1, expected_count)
                tdSql.checkData(row, 2, expected_count * value)
        self.do_prefix_with_pending_tail()

    def do_prefix_with_pending_tail(self):
        tdSql.execute("create table pending_tail (ts timestamp, s int, v int)")
        base = 1767196900000
        rows = 3 * 4096
        for offset in range(0, rows, 512):
            values = " ".join(
                f"({base + row},{2 if row % 4096 == 4095 else 1},1)"
                for row in range(offset, offset + 512)
            )
            tdSql.execute(f"insert into pending_tail values {values}")
        tdSql.execute(f"insert into pending_tail values ({base + rows},1,1) "
                      f"({base + rows + 1},3,2) ({base + rows + 2},3,2)")
        for extend in (0, 2):
            tdSql.query(
                "select count(*), sum(v) from pending_tail "
                f"state_window(s) extend({extend}) true_for(end(count 2)) order by _wstart"
            )
            tdSql.checkRows(2)
            tdSql.checkData(0, 0, rows + 1)
            tdSql.checkData(0, 1, rows + 1)
            tdSql.checkData(1, 0, 2)
            tdSql.checkData(1, 1, 4)
        print("stable prefixes aggregate with pending block tails ........ [ passed ]")
        for row in range(4095, rows, 4096):
            tdSql.execute(f"insert into pending_tail values ({base + row},null,1)")
        for extend in (0, 2):
            tdSql.query(
                "select count(*), sum(v) from pending_tail "
                f"state_window(s) extend({extend}) true_for(end(count 2)) order by _wstart"
            )
            tdSql.checkRows(2)
            tdSql.checkData(0, 0, rows + 1)
            tdSql.checkData(0, 1, rows + 1)
            tdSql.checkData(1, 0, 2)
            tdSql.checkData(1, 1, 4)

    def do_zeroth_projection(self):
        tdSql.execute("create table zero_projection (ts timestamp, s int, v int)")
        base = 1767196800000
        tdSql.execute(f"insert into zero_projection values ({base},0,10) ({base + 1},1,20) "
                      f"({base + 2},0,30) ({base + 3},1,40) ({base + 4},1,50) "
                      f"({base + 5},0,60) ({base + 6},1,70)")
        suffix = "from zero_projection state_window(s) extend(0) zeroth_state(0) true_for(end(count 2))"
        tdSql.query(f"select _wstart, s, v {suffix}")
        tdSql.checkRows(4)
        for row, (state, value) in enumerate(((1, 40), (1, 50), (0, 60), (1, 70))):
            tdSql.checkData(row, 1, state)
            tdSql.checkData(row, 2, value)
        tdSql.query(f"select _wstart, s, v {suffix} having s=0")
        tdSql.checkRows(1)
        tdSql.checkData(0, 2, 60)
        tdSql.query(f"select cast(_wstart as bigint), count(*), sum(v) {suffix}")
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, 4)
        tdSql.checkData(0, 2, 220)
        print("zero-state projection preserves window membership ........ [ passed ]")


    def test_partial_state_is_not_zero_state(self):
        """An unresolved partial key does not equal the configured zero state

        1. Leave one state column undefined through end of input.
        2. Require an END count while excluding the complete zero state.
        3. Verify the partial state's window remains visible.
        4. Filter zero-state windows before row projection while preserving explicit HAVING.

        Catalog:
            - Query:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        self.prepare()
        tdSql.execute("create table partial_zero (ts timestamp, a int, b int)")
        base = 1767196800000
        tdSql.execute(f"insert into partial_zero values ({base},1,null) ({base + 1000},1,null)")
        tdSql.query(
            "select cast(_wstart as bigint), cast(_wend as bigint), count(*) "
            "from partial_zero state_window(a,b) extend(0) "
            "zeroth_state(1,1) true_for(end(count 2))"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, base)
        tdSql.checkData(0, 1, base + 1000)
        tdSql.checkData(0, 2, 2)
        self.do_zeroth_projection()

    def test_legacy_zeroth_state_keeps_null_filter(self):
        """Legacy zero-state filtering retains SQL NULL semantics

        1. Insert partial keys that differ from the complete zero state.
        2. Verify the old syntax excludes rows whose comparison is UNKNOWN.

        Catalog:
            - Query:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        self.prepare()
        tdSql.execute("create table legacy_zero (ts timestamp, a int, b int)")
        base = 1767196800000
        tdSql.execute(f"insert into legacy_zero values ({base},null,2) ({base + 1000},1,null)")
        tdSql.query(
            "select cast(_wstart as bigint), count(*) from legacy_zero "
            "state_window(a,b) extend(0) zeroth_state(1,2)"
        )
        tdSql.checkRows(0)
        for limit in ("start(count 0)", "end(count 0)",
                      "start(count 0), end(count 0)",
                      "start(0s or count 2)"):
            tdSql.query(
                "select cast(_wstart as bigint), count(*) from legacy_zero "
                f"state_window(a,b) extend(0) zeroth_state(1,2) true_for({limit})"
            )
            tdSql.checkRows(0)

    def test_percentile_prescan_does_not_count_start_twice(self):
        """A percentile prescan does not provide extra TRUE_FOR evidence

        1. Insert one state row and request a percentile aggregation.
        2. Require two rows to qualify START and the whole window.
        3. Verify the prescan does not count as another original row.

        Catalog:
            - Query:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        self.prepare()
        tdSql.execute("create table percentile_start (ts timestamp, s int, v int)")
        tdSql.execute("insert into percentile_start values (1767196800000,1,10)")
        tdSql.query(
            "select percentile(v,50) from percentile_start "
            "state_window(s) true_for(start(count 2))"
        )
        tdSql.checkRows(0)
        tdSql.query(
            "select percentile(v,50) from percentile_start "
            "state_window(s) true_for(count 2, end(count 2))"
        )
        tdSql.checkRows(0)
        tdSql.execute("insert into percentile_start values (1767196801000,1,20)")
        tdSql.query(
            "select percentile(v,50) from percentile_start "
            "state_window(s) true_for(start(count 2))"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 15)
        tdSql.query(
            "select percentile(v,50) from percentile_start "
            "state_window(s) true_for(count 2, end(count 2))"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 15)

    def test_csum_respects_whole_window_limit(self):
        """Row-wise output waits for the whole-window TRUE_FOR threshold

        1. Qualify START with two A rows while the whole-window limit is three.
        2. Close that window with two B rows and inspect CSUM output.
        3. Verify the short A window produces no rows.

        Catalog:
            - Query:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        tdSql.execute("create database if not exists state_win_se_csum_limit")
        tdSql.execute("use state_win_se_csum_limit")
        tdSql.execute("drop table if exists csum_limit")
        tdSql.execute("create table csum_limit (ts timestamp, s int, v int)")
        base = 1767196800000
        tdSql.execute(f"insert into csum_limit values ({base},1,10) ({base + 1000},1,20) "
                      f"({base + 2000},2,30) ({base + 3000},2,40)")
        tdSql.query(
            "select cast(_wstart as bigint), csum(v) from csum_limit "
            "state_window(s) true_for(count 3, start(count 2))"
        )
        tdSql.checkRows(0)
        tdSql.execute(f"insert into csum_limit values ({base + 4000},3,50) "
                      f"({base + 5000},3,60) ({base + 6000},3,70)")
        tdSql.query(
            "select cast(_wstart as bigint), csum(v) from csum_limit "
            "state_window(s) true_for(count 3, start(count 2))"
        )
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, base + 4000)
        tdSql.checkData(2, 1, 180)

    def test_split_successor_requalifies_start(self):
        """A moved successor start loses evidence from rows before the split

        1. Qualify B before an interrupted departure from A is resolved.
        2. Return to B after a NULL row, then start a qualified C window.
        3. Verify the shortened B is omitted and C is still emitted.

        Catalog:
            - Query:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        self.prepare()
        base = 1767196800000
        self.insert_states("split_successor", [1, 1, 2, 2, None, 2, 3, 3], base)
        self.check_windows("split_successor", "extend(0) true_for(start(count 2), end(count 3))",
                           [(base, base + 3000, 4), (base + 6000, base + 7000, 2)])

    def do_state_candidates(self):
        base = 1767196800000
        limit = "true_for(start(count 2), end(count 3))"
        self.insert_states("successors", [1, 1, 2, 2, 3], base)
        self.check_windows("successors", limit, [(base, base + 1000, 2),
                                                   (base + 2000, base + 3000, 2)])
        self.check_windows("successors", limit, [(base, base + 1000, 2),
                                                   (base + 2000, base + 3000, 2)])

        self.insert_states("skip_short", [1, 1, 2, 3, 3], base + 10000)
        self.check_windows("skip_short", limit, [(base + 10000, base + 11000, 2),
                                                  (base + 13000, base + 14000, 2)])

        self.insert_states("skip_first", [1, 2, 2], base + 20000)
        self.check_windows("skip_first", limit, [(base + 21000, base + 22000, 2)])

        self.insert_states("new_run", [1, 2, 1, 1], base + 30000)
        self.check_windows("new_run", limit, [(base + 32000, base + 33000, 2)])

        self.insert_states("return_old", [1, 1, 2, 1, 1], base + 40000)
        self.check_windows("return_old", limit, [(base + 40000, base + 44000, 5)])
        tdSql.query(f"select sum(v) from return_old state_window(v) {limit}")
        tdSql.checkData(0, 0, 6)
        print("state candidates and returned noise ........ [ passed ]")

    def do_boundaries_and_nulls(self):
        base = 1767196800000
        limit = "true_for(start(count 2), end(count 3))"
        self.check_windows("successors", "extend(1) " + limit,
                           [(base, base + 1999, 2), (base + 2000, base + 3000, 2)])
        self.check_windows("successors", "extend(2) " + limit,
                           [(base, base + 1000, 2), (base + 1001, base + 3000, 2)])
        self.check_windows("skip_first", "extend(2) " + limit,
                           [(base + 20001, base + 22000, 2)])
        self.check_windows("successors", "true_for(count 3, start(count 2), end(count 3))", [])
        self.check_windows("successors", "true_for(start(count 2))",
                           [(base, base + 1000, 2), (base + 2000, base + 3000, 2)])
        self.check_windows("successors", "true_for(end(count 3))",
                           [(base, base + 1000, 2), (base + 2000, base + 3000, 2)])
        self.check_windows("successors", "true_for(start(count 0), end(count 0))",
                           [(base, base + 1000, 2), (base + 2000, base + 3000, 2),
                            (base + 4000, base + 4000, 1)])
        self.check_windows("successors", "true_for(start(1s), end(2s and count 3))",
                           [(base, base + 1000, 2), (base + 2000, base + 3000, 2)])
        self.check_windows("successors", "true_for(start(1s or count 3), end(2s or count 3))",
                           [(base, base + 1000, 2), (base + 2000, base + 3000, 2)])
        tdSql.query(
            "select cast(_wstart as bigint), cast(_wend as bigint), v "
            f"from successors state_window(v) {limit}"
        )
        assert tdSql.queryResult == [(base, base + 1000, 1),
                                     (base + 2000, base + 3000, 2)], tdSql.queryResult

        self.insert_states("null_break", [1, 1, 2, None, 2, 2], base + 50000)
        self.check_windows("null_break", limit, [(base + 50000, base + 51000, 2)])
        self.insert_states("null_between", [1, 1, None, 2, 2], base + 60000)
        self.check_windows("null_between", "true_for(start(count 2), end(count 2))",
                           [(base + 60000, base + 61000, 2),
                            (base + 63000, base + 64000, 2)])
        self.check_windows("null_between", "extend(1) true_for(start(count 2), end(count 2))",
                           [(base + 60000, base + 62999, 3),
                            (base + 63000, base + 64000, 2)])
        self.check_windows("null_between", "extend(2) true_for(start(count 2), end(count 2))",
                           [(base + 60000, base + 61000, 2),
                            (base + 61001, base + 64000, 3)])

        tdSql.execute("create table partial_key (ts timestamp, a int, b int)")
        values = [(1, None), (1, 1), (1, 1), (2, None), (2, 2), (2, 2)]
        rows = " ".join(
            f"({base + 70000 + index * 1000}, {a}, {'null' if b is None else b})"
            for index, (a, b) in enumerate(values)
        )
        tdSql.execute(f"insert into partial_key values {rows}")
        tdSql.query(
            "select cast(_wstart as bigint), cast(_wend as bigint), count(*), count(b) "
            "from partial_key state_window(a,b) true_for(start(count 2), end(count 2))"
        )
        tdSql.checkRows(2)
        for row, start in enumerate((base + 70000, base + 73000)):
            tdSql.checkData(row, 0, start)
            tdSql.checkData(row, 1, start + 2000)
            tdSql.checkData(row, 2, 3)
            tdSql.checkData(row, 3, 2)
        tdSql.query(
            "select cast(_wstart as bigint), cast(_wend as bigint), count(*) "
            "from partial_key state_window(a,b) true_for(end(count 2))"
        )
        assert tdSql.queryResult == [(base + 70000, base + 72000, 3),
                                     (base + 73000, base + 75000, 3)], tdSql.queryResult
        tdSql.execute("create table partial_successor (ts timestamp, a int, b int)")
        tdSql.execute(f"insert into partial_successor values ({base},1,1) ({base + 1000},2,2) "
                      f"({base + 2000},2,null)")
        for end in ("count 2", "1s"):
            tdSql.query(
                "select cast(_wstart as bigint), cast(_wend as bigint), count(*) "
                f"from partial_successor state_window(a,b) true_for(end({end}))"
            )
            assert tdSql.queryResult == [(base, base, 1),
                                         (base + 1000, base + 2000, 2)], tdSql.queryResult
        tdSql.execute("create table complementary_key (ts timestamp, a int, b int)")
        tdSql.execute(f"insert into complementary_key values ({base},1,null) ({base + 1000},null,2) "
                      f"({base + 2000},1,3) ({base + 3000},1,3)")
        tdSql.query(
            "select cast(_wstart as bigint), cast(_wend as bigint), count(*), sum(a), sum(b) "
            "from complementary_key state_window(a,b) extend(0) true_for(end(count 2))"
        )
        assert tdSql.queryResult == [(base, base + 1000, 2, 1, 2),
                                     (base + 2000, base + 3000, 2, 2, 6)], tdSql.queryResult
        tdSql.execute("create table partial_return (ts timestamp, a int, b int)")
        tdSql.execute(f"insert into partial_return values ({base},1,null) ({base + 1000},2,2) "
                      f"({base + 2000},1,1) ({base + 3000},1,1)")
        for end in ("count 2", "1s"):
            tdSql.query(
                "select cast(_wstart as bigint), cast(_wend as bigint), count(*), sum(a), sum(b) "
                f"from partial_return state_window(a,b) extend(0) true_for(end({end}))"
            )
            assert tdSql.queryResult == [(base, base + 3000, 4, 5, 4)], tdSql.queryResult
            tdSql.query(f"select a,b,sum(a),sum(b) from partial_return "
                        f"state_window(a,b) extend(0) true_for(end({end}))")
            assert tdSql.queryResult == [(1, 1, 5, 4)], tdSql.queryResult
            tdSql.query(f"select a,b,count(*) from partial_return "
                        f"state_window(a,b) extend(0) zeroth_state(1,1) true_for(end({end}))")
            tdSql.checkRows(0)
        self.insert_states("null_tail", [1, None], base)
        self.insert_states("null_before_candidate", [1, None, 2], base)
        for table in ("null_tail", "null_before_candidate"):
            for extend in (0, 1, 2):
                expected = [(base, base + 1000, 2)] if extend == 1 else [(base, base, 1)]
                self.check_windows(table, f"extend({extend}) true_for(end(count 2))", expected)
        tdSql.execute("create table zero_partial (ts timestamp, a int, b int)")
        tdSql.execute(f"insert into zero_partial values ({base},1,null)")
        for limit in ("0s", "count 0", "0s and count 0", "0s or count 2", "1s or count 0"):
            for other in ("", ", end(count 2)"):
                tdSql.query(
                    "select cast(_wstart as bigint), cast(_wend as bigint), count(*) "
                    f"from zero_partial state_window(a,b) true_for(start({limit}){other})"
                )
                assert tdSql.queryResult == [(base, base, 1)], (limit, other, tdSql.queryResult)
        for limit in ("0s and count 2", "1s and count 0", "1s or count 2"):
            tdSql.query(f"select count(*) from zero_partial state_window(a,b) true_for(start({limit}))")
            tdSql.checkRows(0)
        tdSql.execute("create table nullable_ts (ts timestamp, timeline timestamp, v int)")
        tdSql.execute(f"insert into nullable_ts values ({base},null,9) ({base+1000},{base},1) "
                      f"({base+2000},{base+1000},1) ({base+3000},{base+2000},2)")
        tdSql.query("select count(*) from (select timeline as ts,v from nullable_ts order by timeline) "
                    "state_window(v) true_for(start(count 2),end(count 2))")
        assert tdSql.queryResult == [(2,)], tdSql.queryResult
        self.insert_states("interrupted_end", [1,1,2,None,2,2,2], base)
        for extend, expected in ((0, [(base,base+2000,3),(base+4000,base+6000,3)]),
                                 (1, [(base,base+3999,4),(base+4000,base+6000,3)]),
                                 (2, [(base,base+2000,3),(base+2001,base+6000,4)])):
            self.check_windows("interrupted_end", f"extend({extend}) true_for(start(count 2),end(count 3))", expected)
        tdSql.execute("create table dual_side_extend (ts timestamp, a int, b int)")
        tdSql.execute(f"insert into dual_side_extend values ({base},1,null) ({base+1000},null,10) "
                      f"({base+2000},2,null) ({base+3000},2,null)")
        tdSql.query("select cast(_wstart as bigint), cast(_wend as bigint), count(*) "
                    "from dual_side_extend state_window(a,b) extend(2) true_for(end(count 1)) "
                    "order by _wstart")
        assert tdSql.queryResult == [(base, base, 1), (base+1, base+3000, 3)], tdSql.queryResult
        print("window boundaries and NULL evidence ........ [ passed ]")

    def do_same_timestamp(self):
        base = 1767196800000
        tdSql.execute("create stable same_ts (ts timestamp, v int) tags (id int)")
        tdSql.execute("create table same_ts_a using same_ts tags (1)")
        tdSql.execute("create table same_ts_b using same_ts tags (2)")
        tdSql.execute(
            f"insert into same_ts_a values ({base}, 1) ({base + 1000}, 1) "
            f"same_ts_b values ({base + 1000}, 2) ({base + 2000}, 2)"
        )
        for extend in ("", "extend(1)", "extend(2)"):
            query = (
                "select cast(_wstart as bigint), cast(_wend as bigint), count(*) "
                f"from same_ts state_window(v) {extend}"
            )
            tdSql.query(query)
            expected = tdSql.queryResult
            tdSql.query(query + " true_for(start(count 1), end(count 1))")
            assert tdSql.queryResult == expected, (extend, expected, tdSql.queryResult)
        tdSql.execute("create table same_ts_pk (ts timestamp, pk varchar(10) primary key, v int)")
        tdSql.execute(f"insert into same_ts_pk values ({base},'a',1) ({base},'b',2) ({base},'c',2)")
        same_pk_query = ("select cast(_wstart as bigint), cast(_wend as bigint), v, count(*) "
                         "from same_ts_pk state_window(v)")
        tdSql.query(same_pk_query + " order by v")
        expected = tdSql.queryResult
        assert expected == [(base, base, 1, 3)], expected
        tdSql.query(same_pk_query + " true_for(end(count 2)) order by v")
        assert tdSql.queryResult == expected, tdSql.queryResult
        tdSql.query(same_pk_query + " true_for(count 3, end(count 2)) order by v")
        assert tdSql.queryResult == expected, tdSql.queryResult
        tdSql.execute("create table same_ts_pk_later (ts timestamp, pk varchar(10) primary key, v int)")
        tdSql.execute(
            f"insert into same_ts_pk_later values ({base},'a',1) "
            f"({base + 1000},'b',2) ({base + 1000},'c',2)"
        )
        tdSql.query(
            "select cast(_wstart as bigint), cast(_wend as bigint), v, count(*) "
            "from same_ts_pk_later state_window(v) true_for(end(count 2)) order by _wstart"
        )
        assert tdSql.queryResult == [(base, base, 1, 1),
                                     (base + 1000, base + 1000, 2, 2)], tdSql.queryResult
        print("same-timestamp state transition ............ [ passed ]")

    def do_cross_block(self):
        base = 1767197000000
        tdSql.execute("create table cross_block (ts timestamp, v int)")
        for batch_start in range(0, 7500, 1000):
            rows = " ".join(
                f"({base + index * 1000}, {1 if index < 2500 else 2 if index < 5000 else 3})"
                for index in range(batch_start, min(batch_start + 1000, 7500))
            )
            tdSql.execute(f"insert into cross_block values {rows}")
        self.check_windows(
            "cross_block", "true_for(start(count 2), end(count 2000))",
            [(base, base + 2499000, 2500),
             (base + 2500000, base + 4999000, 2500),
             (base + 5000000, base + 7499000, 2500)],
        )
        print("cross-block candidate replay ............... [ passed ]")

    def do_multi_vgroup(self):
        base = 1767196800000
        tdSql.execute("drop database if exists state_win_start_end_tf_mv")
        tdSql.execute("create database state_win_start_end_tf_mv vgroups 3")
        tdSql.execute("create stable state_win_start_end_tf_mv.s (ts timestamp, v int) tags (id int)")
        for index in range(12):
            table = f"state_win_start_end_tf_mv.t{index}"
            table_base = base + index * 10000
            tdSql.execute(f"create table {table} using state_win_start_end_tf_mv.s tags ({index})")
            tdSql.execute(
                f"insert into {table} values ({table_base}, 1) ({table_base + 1000}, 1) "
                f"({table_base + 2000}, 2) ({table_base + 3000}, 2)"
            )
        tdSql.query(
            "select tbname, cast(_wstart as bigint), cast(_wend as bigint), count(*) "
            "from state_win_start_end_tf_mv.s partition by tbname state_window(v) "
            "true_for(start(count 2), end(count 2))"
        )
        actual = {}
        for table, start, end, count in tdSql.queryResult:
            actual.setdefault(table, []).append((start, end, count))
        expected = {
            f"t{index}": [(base + index * 10000, base + index * 10000 + 1000, 2),
                          (base + index * 10000 + 2000, base + index * 10000 + 3000, 2)]
            for index in range(12)
        }
        assert actual == expected, actual
        print("multi-vgroup state isolation ............... [ passed ]")

    def test_state_window_start_end_true_for(self):
        """State window START and END evidence in ordinary queries

        1. Verify candidate qualification, skipped states, and returned noise.
        2. Verify W, EXTEND, EOF, and NULL evidence boundaries.
        3. Verify duplicate timestamps, candidate replay, and multi-vgroup isolation.

        Catalog:
            - Timeseries:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-27 Codex Added START and END query regression
        """
        self.prepare()
        self.do_state_candidates()
        self.do_boundaries_and_nulls()
        self.do_same_timestamp()
        self.do_cross_block()
        self.do_multi_vgroup()

    @pytest.mark.parametrize("history", [False, True])
    @pytest.mark.parametrize("virtual", [False, True])
    def test_state_window_stream_recovery(self, history, virtual):
        """State window START and END candidates survive stream restart

        1. Deploy START and END roles for physical and virtual tables, with and without history.
        2. Restart with a pending state change, then return to the open state.
        3. Confirm the returned original rows and unchanged first result.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-27 Codex Added state START and END stream recovery regression
        """
        self.do_stream_recovery(history, virtual, False)

    @pytest.mark.parametrize("virtual", [False, True])
    def test_state_window_history_max_delay(self, virtual):
        """State window MAX_DELAY includes historical rows after restart

        1. Keep a historical successor open with pending END evidence.
        2. Restart the stream and return to that state without closing it.
        3. Check that MAX_DELAY includes the historical prefix and returned noise.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-27 Codex Added historical MAX_DELAY calculation regression
        """
        self.do_stream_recovery(True, virtual, True)

    def test_history_tag_snapshot_after_change(self):
        """First-close recalculation applies the current Tag filter

        1. Fill an open state window while the child Tag passes PRE_FILTER.
        2. Change the Tag after history completes and close the window with live rows.
        3. Close a subsequent accepted window and verify that filtered historical rows produce no result.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        self.do_history_tag_snapshot_after_change()

    def test_realtime_tag_snapshot_after_change(self):
        """Realtime state rows retain their accepted Tag filter result

        1. Accept an open state window while its child Tag passes PRE_FILTER.
        2. Accept the first end-state row, then change the Tag before the second.
        3. Verify calculation includes the originally accepted rows.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        self.do_realtime_tag_snapshot_after_change()

    def do_realtime_tag_snapshot_after_change(self):
        tdStream.ensureSnode()
        tdSql.execute("drop stream if exists state_win_se_live_tag.s")
        tdSql.execute("drop database if exists state_win_se_live_tag force")
        tdSql.execute("create database state_win_se_live_tag vgroups 1")
        tdSql.execute("use state_win_se_live_tag")
        tdSql.execute("create stable src (ts timestamp, s int, v int) tags (enabled int)")
        tdSql.execute("create table ct using src tags (1)")
        base = 1767196800000
        tdSql.execute(
            "create stream s state_window(s) extend(0) true_for(end(count 2)) "
            "from src partition by tbname stream_options(max_delay(3s) | pre_filter(enabled=1 or s=2)) "
            "into out_s as select _twstart ws, _twend we, count(*) cnt, sum(v) total from %%trows"
        )
        try:
            tdStream.checkStreamStatus("s")
            tdSql.execute(f"insert into ct values ({base},1,10) ({base + 1000},1,20)")
            tdSql.checkResultsByArray(
                sql="select cast(ws as bigint), cast(we as bigint), cnt, total from out_s order by ws",
                exp_result=[(base, base + 1000, 2, 30)], retry=60,
            )
            tdSql.execute(f"insert into ct values ({base + 2000},2,30)")
            tdSql.execute("alter table ct set tag enabled=0")
            tdSql.execute(f"insert into ct values ({base + 3000},2,40)")
            tdSql.checkResultsByArray(
                sql="select cast(ws as bigint), cast(we as bigint), cnt, total from out_s order by ws",
                exp_result=[(base, base + 1000, 2, 30),
                            (base + 2000, base + 3000, 2, 70)], retry=60,
            )
        finally:
            tdSql.execute("drop stream if exists state_win_se_live_tag.s")

    def do_history_tag_snapshot_after_change(self):
        tdStream.ensureSnode()
        tdSql.execute("drop stream if exists state_win_se_tag.s")
        tdSql.execute("drop database if exists state_win_se_tag force")
        tdSql.execute("create database state_win_se_tag vgroups 1")
        tdSql.execute("use state_win_se_tag")
        tdSql.execute("create stable src (ts timestamp, s int, v int) tags (enabled int)")
        tdSql.execute("create table ct using src tags (1)")
        base = 1767196800000
        tdSql.execute(f"insert into ct values ({base},1,10) ({base + 1000},1,20)")
        tdSql.execute(
            "create stream s state_window(s) extend(0) true_for(end(count 2)) "
            "from src partition by tbname "
            "stream_options(fill_history | pre_filter(enabled=1 or s in (2,3))) "
            "into out_s as select _twstart ws, _twend we, count(*) cnt, sum(v) total from %%trows"
        )
        tdStream.checkStreamStatus("s")
        tdSql.checkResultsByArray(
            sql="select history_progress_pct from information_schema.ins_streams "
                "where db_name='state_win_se_tag' and stream_name='s'",
            exp_result=[(100,)], retry=60,
        )
        tdSql.execute("alter table ct set tag enabled=0")
        tdSql.execute(f"insert into ct values ({base + 2000},2,30) ({base + 3000},2,40) "
                      f"({base + 4000},3,50) ({base + 5000},3,60)")
        tdSql.checkResultsByArray(
            sql="select cast(ws as bigint), cast(we as bigint), cnt, total from out_s order by ws",
            exp_result=[(base + 2000, base + 3000, 2, 70)], retry=60,
        )
        tdSql.execute("drop stream s")

    @pytest.mark.parametrize("virtual", [False, True])
    @pytest.mark.parametrize("return_to_partial", [False, True])
    def test_complementary_partial_stream(self, virtual, return_to_partial):
        """Complementary partial state keys retain defined columns after recovery

        1. Read complementary partial keys or a partial key followed by a conflicting key as history.
        2. Restart the stream, optionally restore the partial state, then confirm departure.
        3. Verify exact boundaries, row ownership and NULL-aware aggregates.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        tdStream.ensureSnode()
        tdSql.execute("drop stream if exists state_win_se_partial.s")
        tdSql.execute("drop database if exists state_win_se_partial force")
        tdSql.execute("create database state_win_se_partial vgroups 1")
        tdSql.execute("use state_win_se_partial")
        tdSql.execute("create table src (ts timestamp, a int, b int)")
        base = 1767196800000
        second_a = "2" if return_to_partial else "null"
        tdSql.execute(f"insert into src values ({base},1,null) ({base + 1000},{second_a},2)")
        source = "src"
        if virtual:
            tdSql.execute("create vtable vt (ts timestamp, a int from src.a, b int from src.b)")
            source = "vt"
        tdSql.execute(
            "create stream s state_window(a,b) extend(0) true_for(end(count 2)) "
            f"from {source} stream_options(fill_history) into out_s "
            "as select _twstart ws, _twend we, count(*) cnt, sum(a) sa, sum(b) sb from %%trows"
        )
        tdStream.checkStreamStatus("s")
        tdSql.checkResultsByArray(
            sql="select history_progress_pct from information_schema.ins_streams "
                "where db_name='state_win_se_partial' and stream_name='s'",
            exp_result=[(100,)], retry=60,
        )
        tdSql.execute("stop stream s")
        tdSql.execute("start stream s")
        tdStream.checkStreamStatus("s")
        if return_to_partial:
            tdSql.execute(f"insert into src values ({base + 2000},1,1) ({base + 3000},1,1) "
                          f"({base + 4000},3,3) ({base + 5000},3,3)")
            expected = [(base, base + 3000, 4, 5, 4)]
        else:
            tdSql.execute(f"insert into src values ({base + 2000},1,3) ({base + 3000},1,3)")
            expected = [(base, base + 1000, 2, 1, 2)]
        tdSql.checkResultsByArray(
            sql="select cast(ws as bigint), cast(we as bigint), cnt, sa, sb from out_s order by ws",
            exp_result=expected, retry=60,
        )
        tdSql.execute("drop stream s")

    @pytest.mark.parametrize("end", ["0s or count 2", "count 2"])
    def test_zero_role_stream(self, end):
        """Zero OR roles preserve partial state windows

        1. Start history with a partial state key and an unconstrained START role.
        2. Use either an unconstrained END role or an effective COUNT threshold.
        3. Append conflicting rows and verify the partial window is published.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        tdStream.ensureSnode()
        tdSql.execute("drop stream if exists state_win_se_zero.s")
        tdSql.execute("drop database if exists state_win_se_zero force")
        tdSql.execute("create database state_win_se_zero vgroups 1")
        tdSql.execute("use state_win_se_zero")
        tdSql.execute("create table src (ts timestamp, a int, b int)")
        base = 1767196800000
        tdSql.execute(f"insert into src values ({base},1,null)")
        tdSql.execute(
            f"create stream s state_window(a,b) extend(0) true_for(start(0s or count 2), end({end})) "
            "from src stream_options(fill_history) into out_s "
            "as select _twstart ws, _twend we, count(*) cnt from %%trows"
        )
        tdStream.checkStreamStatus("s")
        tdSql.checkResultsByArray(
            sql="select history_progress_pct from information_schema.ins_streams "
                "where db_name='state_win_se_zero' and stream_name='s'",
            exp_result=[(100,)], retry=60,
        )
        tdSql.execute(f"insert into src values ({base + 1000},2,2) ({base + 2000},2,2)")
        tdSql.checkResultsByArray(
            sql=f"select cast(ws as bigint), cast(we as bigint), cnt from out_s where ws={base}",
            exp_result=[(base, base, 1)], retry=60,
        )
        tdSql.execute("drop stream s")

    def test_history_zero_state_releases_internal_window(self):
        """History can open a new window after a partial window becomes zero state

        1. Fill the first history page with a partial key, then complete it as zero state on the next page.
        2. Confirm departure into the next state, then close that state.
        3. Verify the zero state is suppressed and the next window remains available.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        tdStream.ensureSnode()
        tdSql.execute("drop stream if exists state_win_se_zero_history.s")
        tdSql.execute("drop database if exists state_win_se_zero_history force")
        tdSql.execute("create database state_win_se_zero_history vgroups 1")
        tdSql.execute("use state_win_se_zero_history")
        tdSql.execute("create table src (ts timestamp, a int, b int)")
        base = 1767196800000
        page_rows = 4096  # STREAM_RETURN_ROWS_NUM
        for start in range(0, page_rows, 128):
            values = " ".join(
                f"({base + row * 1000},1,null)"
                for row in range(start, min(start + 128, page_rows))
            )
            tdSql.execute(f"insert into src values {values}")
        for offset, (a, b) in enumerate(((1, 1), (2, 2), (2, 2), (3, 3), (3, 3))):
            row = page_rows + offset
            value_b = "null" if b is None else str(b)
            tdSql.execute(f"insert into src values ({base + row * 1000},{a},{value_b})")
        tdSql.execute(
            "create stream s state_window(a,b) extend(0) zeroth_state(1,1) true_for(end(count 2)) "
            "from src stream_options(fill_history) into out_s "
            "as select _twstart ws, _twend we, count(*) cnt from %%trows"
        )
        tdStream.checkStreamStatus("s")
        tdSql.checkResultsByArray(
            sql="select history_progress_pct from information_schema.ins_streams "
                "where db_name='state_win_se_zero_history' and stream_name='s'",
            exp_result=[(100,)], retry=60,
        )
        tdSql.checkResultsByArray(
            sql="select cast(ws as bigint), cast(we as bigint), cnt from out_s order by ws",
            exp_result=[(base + (page_rows + 1) * 1000, base + (page_rows + 2) * 1000, 2)], retry=60,
        )
        tdSql.execute("drop stream s")

    def test_realtime_zero_state_releases_partial_window(self):
        """Realtime state completion removes a zero-state open window

        1. Open a partial state window with the first write batch.
        2. Complete it as the configured zero state in a later batch.
        3. Close the next state and verify only its result is published.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        tdStream.ensureSnode()
        tdSql.execute("drop stream if exists state_win_se_zero_realtime.s")
        tdSql.execute("drop database if exists state_win_se_zero_realtime force")
        tdSql.execute("create database state_win_se_zero_realtime vgroups 1")
        tdSql.execute("use state_win_se_zero_realtime")
        tdSql.execute("create table src (ts timestamp, a int, b int)")
        tdSql.execute(
            "create stream s state_window(a,b) extend(0) zeroth_state(1,1) true_for(end(count 2)) "
            "from src into out_s "
            "as select _twstart ws, _twend we, count(*) cnt from %%trows"
        )
        tdStream.checkStreamStatus("s")
        base = 1767196800000
        tdSql.execute(f"insert into src values ({base},1,null)")
        time.sleep(3)
        tdSql.execute(f"insert into src values ({base + 1000},1,1) "
                      f"({base + 2000},2,2) ({base + 3000},2,2) "
                      f"({base + 4000},3,3) ({base + 5000},3,3)")
        tdSql.checkResultsByArray(
            sql="select cast(ws as bigint), cast(we as bigint), cnt from out_s order by ws",
            exp_result=[(base + 2000, base + 3000, 2)], retry=60,
        )
        tdSql.execute("drop stream s")

    def test_blob_zero_state_compares_full_value(self):
        """Equal-length BLOB states are compared beyond their length headers

        1. Exclude the BLOB value aa as the zero state.
        2. Close a bb window with two cc rows.
        3. Verify the distinct bb window is published.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        tdStream.ensureSnode()
        tdSql.execute("drop stream if exists state_win_se_blob.s")
        tdSql.execute("drop database if exists state_win_se_blob force")
        tdSql.execute("create database state_win_se_blob vgroups 1")
        tdSql.execute("use state_win_se_blob")
        tdSql.execute("create table src (ts timestamp, v blob)")
        base = 1767196800000
        tdSql.execute(
            f"insert into src values ({base},'aa') ({base + 1000},'aa') "
            f"({base + 2000},'bb') ({base + 3000},'bb') "
            f"({base + 4000},'cc') ({base + 5000},'cc')"
        )
        tdSql.execute(
            "create stream s state_window(v) extend(0) zeroth_state('aa') "
            "true_for(end(count 2)) from src stream_options(fill_history) into out_s "
            "as select _twstart ws, _twend we, count(*) cnt from %%trows"
        )
        tdStream.checkStreamStatus("s")
        tdSql.checkResultsByArray(
            sql="select history_progress_pct from information_schema.ins_streams "
                "where db_name='state_win_se_blob' and stream_name='s'",
            exp_result=[(100,)], retry=60,
        )
        tdSql.checkResultsByArray(
            sql="select cast(ws as bigint), cast(we as bigint), cnt from out_s order by ws",
            exp_result=[(base + 2000, base + 3000, 2)], retry=60,
        )
        tdSql.execute("drop stream s")

    def test_history_partial_state_becomes_zero_after_handoff(self):
        """A pending history window is withdrawn when realtime completes its zero state

        1. Finish history with an unresolved (1, NULL) state.
        2. Complete that state as the configured zero state in realtime.
        3. Verify a later nonzero window still publishes normally.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        tdStream.ensureSnode()
        tdSql.execute("drop stream if exists state_win_se_handoff.s")
        tdSql.execute("drop database if exists state_win_se_handoff force")
        tdSql.execute("create database state_win_se_handoff vgroups 1")
        tdSql.execute("use state_win_se_handoff")
        tdSql.execute("create table src (ts timestamp, a int, b int)")
        base = 1767196800000
        tdSql.execute(f"insert into src values ({base},1,null)")
        tdSql.execute(
            "create stream s state_window(a,b) extend(0) zeroth_state(1,1) "
            "true_for(end(count 2)) from src stream_options(fill_history) into out_s "
            "as select _twstart ws, _twend we, count(*) cnt from %%trows"
        )
        tdStream.checkStreamStatus("s")
        tdSql.checkResultsByArray(
            sql="select history_progress_pct from information_schema.ins_streams "
                "where db_name='state_win_se_handoff' and stream_name='s'",
            exp_result=[(100,)], retry=60,
        )
        tdSql.execute(
            f"insert into src values ({base + 1000},1,1) "
            f"({base + 2000},2,2) ({base + 3000},2,2) "
            f"({base + 4000},3,3) ({base + 5000},3,3)"
        )
        tdSql.checkResultsByArray(
            sql="select cast(ws as bigint), cast(we as bigint), cnt from out_s order by ws",
            exp_result=[(base + 2000, base + 3000, 2)], retry=60,
        )
        tdSql.execute("drop stream s")

    def test_realtime_start_keeps_first_batch_for_calc(self):
        """A delayed START keeps the first batch available to %%trows

        1. Send the first A row while START(COUNT 2) is still pending.
        2. Send the second A and two B rows in a later batch.
        3. Verify the closed A window calculates from both batches.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        tdStream.ensureSnode()
        tdSql.execute("drop stream if exists state_win_se_start_realtime.s")
        tdSql.execute("drop database if exists state_win_se_start_realtime force")
        tdSql.execute("create database state_win_se_start_realtime vgroups 1")
        tdSql.execute("use state_win_se_start_realtime")
        tdSql.execute("create table src (ts timestamp, s int, v int)")
        tdSql.execute(
            "create stream s state_window(s) extend(0) "
            "true_for(start(count 2), end(count 2)) "
            "from src into out_s "
            "as select _twstart ws, _twend we, count(*) cnt, sum(v) total from %%trows"
        )
        tdStream.checkStreamStatus("s")
        base = 1767196800000
        tdSql.execute(f"insert into src values ({base},1,10)")
        time.sleep(3)
        tdSql.execute(f"insert into src values ({base + 1000},1,20) "
                      f"({base + 2000},2,30) ({base + 3000},2,40)")
        tdSql.checkResultsByArray(
            sql="select cast(ws as bigint), cast(we as bigint), cnt, total from out_s order by ws",
            exp_result=[(base, base + 1000, 2, 30)], retry=60,
        )
        tdSql.execute("drop stream s")

    def test_forward_extend_keeps_initial_null_wal_data(self):
        """Forward EXTEND retains initial NULL rows for later window calculation.

        The first accepted state can extend back across a NULL prefix, so the
        stream must retain that prefix's WAL metadata until the window is calculated.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        tdStream.ensureSnode()
        tdSql.execute("drop stream if exists state_win_se_initial_null.s")
        tdSql.execute("drop database if exists state_win_se_initial_null force")
        tdSql.execute("create database state_win_se_initial_null vgroups 1")
        tdSql.execute("use state_win_se_initial_null")
        tdSql.execute("create table src (ts timestamp, s int, v int)")
        tdSql.execute(
            "create stream s state_window(s) extend(2) true_for(end(count 2)) "
            "from src into out_s as select _twstart ws, _twend we, "
            "count(*) cnt, sum(v) total from %%trows"
        )
        tdStream.checkStreamStatus("s")
        base = 1767196800000
        tdSql.execute(f"insert into src values ({base},null,10) ({base + 1000},null,20)")
        time.sleep(3)
        tdSql.execute(
            f"insert into src values ({base + 2000},1,30) ({base + 3000},1,40) "
            f"({base + 4000},2,50) ({base + 5000},2,60)"
        )
        tdSql.checkResultsByArray(
            sql="select cast(ws as bigint), cast(we as bigint), cnt, total from out_s",
            exp_result=[(base, base + 3000, 4, 100)], retry=60,
        )
        tdSql.execute("drop stream s")

    @pytest.mark.parametrize("history", [False, True])
    @pytest.mark.parametrize("pending_candidate", [False, True])
    def test_null_tail_max_delay(self, history, pending_candidate):
        """MAX_DELAY includes the NULL tail owned by EXTEND(1)

        1. Feed an established state followed by NULL, optionally with a pending new state.
        2. Exercise live input or history handoff with MAX_DELAY enabled.
        3. Verify the interim aggregate includes NULL and excludes unconfirmed state rows.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        tdStream.ensureSnode()
        tdSql.execute("drop stream if exists state_win_se_null.s")
        tdSql.execute("drop database if exists state_win_se_null force")
        tdSql.execute("create database state_win_se_null vgroups 1")
        tdSql.execute("use state_win_se_null")
        tdSql.execute("create table src (ts timestamp, a int, v int)")
        base = 1767196800000
        rows = f"insert into src values ({base},1,10) ({base + 1000},null,20)"
        if pending_candidate:
            rows += f" ({base + 2000},2,100)"
        if history:
            tdSql.execute(rows)
        options = "max_delay(3s) | fill_history" if history else "max_delay(3s)"
        tdSql.execute(
            "create stream s state_window(a) extend(1) true_for(end(count 2)) "
            f"from src stream_options({options}) into out_s "
            "as select _twstart ws, _twend we, count(*) cnt, sum(v) total from %%trows"
        )
        tdStream.checkStreamStatus("s")
        if history:
            tdSql.checkResultsByArray(
                sql="select history_progress_pct from information_schema.ins_streams "
                    "where db_name='state_win_se_null' and stream_name='s'",
                exp_result=[(100,)], retry=60,
            )
        else:
            tdSql.execute(rows)
        tdSql.checkResultsByArray(
            sql="select cast(ws as bigint), cast(we as bigint), cnt, total from out_s order by ws",
            exp_result=[(base, base + 1000, 2, 30)], retry=60,
        )
        tdSql.execute("drop stream s")

    def do_stream_recovery(self, history, virtual, max_delay):
        tdStream.ensureSnode()
        tdSql.execute("drop stream if exists state_win_se_stream.s")
        tdSql.execute("drop database if exists state_win_se_stream force")
        tdSql.execute("create database state_win_se_stream vgroups 1")
        tdSql.execute("use state_win_se_stream")
        tdSql.execute("create table src (ts timestamp, v int, current int)")
        source = "src"
        if virtual:
            tdSql.execute("create vtable vt (ts timestamp, v int from src.v, current int from src.current)")
            source = "vt"
        base = 1767196800000
        prefix = "insert into src values " + " ".join(
            f"({base + index * 1000}, {value}, {value * 10})"
            for index, value in enumerate([1, 1, 2, 2, 3])
        )
        if history:
            tdSql.execute(prefix)
        options = []
        if history:
            options.append("fill_history")
        if max_delay:
            options.append("max_delay(3s)")
        options = f"stream_options({' | '.join(options)}) " if options else ""
        tdSql.execute(
            "create stream s STATE_WINDOW(v) extend(0) "
            f"true_for(start(count 2), end(count 3)) from {source} {options}into out_s "
            "as select _twstart ws, _twend we, count(*) cnt, sum(v) total, "
            "sum(current) current_total from %%trows"
        )
        try:
            tdStream.checkStreamStatus("s")
            if not history:
                tdSql.execute(prefix)
            query = ("select cast(ws as bigint), cast(we as bigint), cnt, total, current_total from out_s "
                     f"where ws < {base + 6000} order by ws")
            first = [(base, base + 1000, 2, 2, 20)]
            initial = first + [(base + 2000, base + 3000, 2, 4, 40)] if max_delay else first
            tdSql.checkResultsByArray(sql=query, exp_result=initial, retry=60)
            if history:
                tdSql.checkResultsByArray(
                    sql="select history_progress_pct from information_schema.ins_streams "
                        "where db_name='state_win_se_stream' and stream_name='s'",
                    exp_result=[(100,)], retry=60,
                )
            tdSql.execute("stop stream s")
            tdSql.execute("start stream s")
            tdStream.checkStreamStatus("s")
            if max_delay:
                tdSql.execute(f"insert into src values ({base + 5000}, 2, 20)")
                tdSql.checkResultsByArray(
                    sql=query, exp_result=first + [(base + 2000, base + 5000, 4, 9, 90)], retry=60,
                )
                return
            tdSql.execute("insert into src values " + " ".join(
                f"({base + index * 1000}, {value}, {value * 10})"
                for index, value in enumerate([2, 4, 4, 4], 5)
            ))
            tdSql.checkResultsByArray(
                sql=query, exp_result=first + [(base + 2000, base + 5000, 4, 9, 90)], retry=60,
            )
        finally:
            tdSql.execute("drop stream if exists state_win_se_stream.s")

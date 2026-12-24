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

from new_test_framework.utils import tdSql, tdStream


class TestStreamSelectWithoutFrom:
    def test_idle_timestamp_precision(self):
        """Stream output: keep raw IDLE timestamps in a microsecond database

        Check elapsed times in microseconds and the stored trigger timestamp
        in nanoseconds against the raw IDLE endpoints.

        Catalog:
            - Streams:02-Stream

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7186364295

        History:
            - 2026-12-02 Add IDLE timestamp precision coverage

        """
        tdStream.ensureSnode()
        tdSql.prepare(dbname="stream_nofrom_idle", precision="us", vgroups=1)
        tdSql.execute("create stable src(ts timestamp, v int) tags(gid int)")
        tdSql.execute("create table input1 using src tags(1)")
        tdSql.execute(
            "create stream s_idle sliding(1s) from src partition by tbname "
            "stream_options(idle_timeout(2s) | event_type(idle)) into out_idle "
            "as select now() as ts, cast(_tidlestart as bigint) as start_ns, cast(_tidleend as bigint) as end_ns, "
            "timediff(_tidleend, _tidlestart) as elapsed_us, timediff(_tlocaltime, _tidlestart) as trigger_elapsed_us, "
            "_tlocaltime as trigger_ts"
        )
        tdStream.checkStreamStatus("s_idle")
        tdSql.execute("insert into input1 values(now, 1)")
        tdSql.checkResultsByArray("select count(*) from out_idle", [(1,)])
        rows = tdSql.getResult(
            "select start_ns, end_ns, elapsed_us, trigger_elapsed_us, "
            "cast(trigger_ts as bigint) from out_idle"
        )
        (start_ns, end_ns, elapsed_us, trigger_elapsed_us, trigger_ns), = rows
        expected_us = (end_ns - start_ns) // 1000
        assert expected_us > 0
        assert elapsed_us == expected_us
        assert trigger_elapsed_us == expected_us
        assert trigger_ns == end_ns

    def test_stream_select_without_from(self):
        """Stream output: evaluate SELECT without FROM at each closed window

        Check window timestamp precision, the calculation clock, output types,
        window-dependent predicates, and empty history results.

        Catalog:
            - Streams:02-Stream

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7186364295

        History:
            - 2026-12-02 Add source-less stream calculation coverage

        """
        tdStream.ensureSnode()
        tdSql.prepare(dbname="stream_nofrom", precision="us", vgroups=1)
        tdSql.execute("create table src(ts timestamp, phase int)")
        a, b = 1735689600000123, 1735689601000456
        cases = (
            ("arithmetic", "_twstart + 0s", "", [(a, 1), (b, 1)]),
            ("direct", "_twstart", "", [(a, 1), (b, 1)]),
            ("maximum", "max(_twstart)", "", [(a, 1), (b, 1)]),
            ("filtered", "_twstart + 0s", f" where _twstart > {a} and now() = now(6)", [(b, 1)]),
        )
        for name, expression, condition, _ in cases:
            tdSql.execute(
                f"create stream s_{name} state_window(phase) from src "
                f"stream_options(event_type(window_close)) into out_{name} "
                f"as select {expression} as output_timestamp, cast(1 as int) as `属性238`{condition}"
            )
            tdStream.checkStreamStatus(f"s_{name}")

        tdSql.checkResultsByArray("select to_unixtimestamp(now()) = cast(now() as bigint)", [(True,)], retry=1)
        tdSql.execute(
            "create stream s_clock state_window(phase) from src stream_options(event_type(window_close)) "
            "into out_clock as select now() as ts, _twstart as win, timediff(_twend, _twstart) as elapsed, "
            "to_unixtimestamp(now()) as same_clock, now(3) as millis, today() as day_start"
        )
        tdStream.checkStreamStatus("s_clock")
        tdSql.execute(f"insert into src values ({a},1) ({b},2)")
        tdSql.checkResultsByArray(f"select count(*) from out_clock where win = {a}", [(1,)])
        tdSql.execute(f"insert into src values ({b + 100},2) ({b + 1000},3)")
        tdSql.checkResultsByArray(f"select count(*) from out_clock where win = {b}", [(1,)])
        rows = tdSql.getResult(
            "select cast(win as bigint), elapsed, cast(ts as bigint), same_clock, cast(millis as bigint), "
            "ts, day_start from out_clock order by win"
        )
        assert [(row[0], row[1]) for row in rows] == [(a, 0), (b, 100)]
        assert rows[0][2] < rows[1][2]
        for _, _, ts, same_clock, millis, timestamp, day_start in rows:
            assert same_clock == ts
            assert millis == ts - ts % 1000
            assert day_start == timestamp.replace(hour=0, minute=0, second=0, microsecond=0)
        for name, _, _, expected in cases:
            tdSql.checkResultsByArray(
                f"select cast(output_timestamp as bigint), `属性238` from out_{name} order by output_timestamp",
                expected,
            )
            description = tdSql.getResult(f"describe out_{name}")
            assert [(r[0], r[1]) for r in description[:2]] == [("output_timestamp", "TIMESTAMP"), ("属性238", "INT")]

        tdSql.execute("create table out_empty(output_timestamp timestamp, `属性238` int)")
        tdSql.execute(
            f"create stream s_empty state_window(phase) from src stream_options(fill_history({a})) "
            "into out_empty as select _twstart + 0s as output_timestamp, cast(1 as int) as `属性238` where 1 = 0"
        )
        tdStream.checkStreamStatus("s_empty")
        tdSql.checkResultsByArray(
            "select history_progress_pct from information_schema.ins_streams "
            "where db_name='stream_nofrom' and stream_name='s_empty'",
            [(100,)],
        )
        tdSql.checkResultsByArray("select count(*) from out_empty", [(0,)])

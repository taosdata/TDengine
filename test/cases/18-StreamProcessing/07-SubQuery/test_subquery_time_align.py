# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
# SPDX-License-Identifier: AGPL-3.0-or-later

import json
import re
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest

from new_test_framework.utils import tdDnodes, tdLog, tdSql, tdStream
from new_test_framework.utils.log_reader import LogReader


class TestSubqueryTimeAlign:
    @classmethod
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdStream.ensureSnode(1)

    def setup_method(self):
        self.streams = []

    def teardown_method(self):
        for stream in reversed(self.streams):
            tdSql.execute(f"drop stream if exists {stream}")

    def _prepare(self, db, precision="ms"):
        tdSql.prepare(dbname=db, drop=True, vgroups=1, precision=precision)
        tdSql.execute("create table temperatures (ts timestamp, v int)")
        tdSql.execute("create table pulses (ts timestamp, v int)")
        tdSql.execute(
            "create vtable sensor (ts timestamp, temperature int from temperatures.v, "
            "heartbeat int from pulses.v)"
        )
        second = {"ms": 1000, "us": 1_000_000, "ns": 1_000_000_000}[precision]
        self.base = (int(time.time()) // 60 - 2) * 60 * second
        tdSql.execute(
            f"insert into temperatures values ({self.base + 8 * second}, 80)"
        )
        return second

    def _start(self, stream, source, expr, options="", trigger="sensor"):
        tdSql.execute(
            f"create stream {stream} interval(10s) from {trigger} partition by tbname "
            f"{options} into {stream}_out (ws, n, n_temp, avg_temp) as "
            f"select _twstart, count(heartbeat), count({expr}), avg({expr}) from {source} "
            "where ts >= _twstart and ts <= _twend"
        )
        self.streams.append(stream)
        tdStream.checkStreamStatus(stream)

    def _pulses(self):
        tdSql.execute(
            f"insert into pulses values ({self.base + 12000}, 1) "
            f"({self.base + 16000}, 2) ({self.base + 21000}, 3)"
        )

    def _check(self, stream, avg_temp):
        ws = self.base + 10000
        tdSql.checkResultsByFunc(
            sql=f"select cast(ws as bigint), n, n_temp, avg_temp from {stream}_out where ws = {ws}",
            func=lambda: list(tdSql.queryResult) == [(ws, 2, 0 if avg_temp is None else 2, avg_temp)],
            retry=60,
        )

    def _check_missing_source(self, reader, column, source, source_kind="table"):
        diagnostic = f"Stream TIME_ALIGN virtual column {column} references missing source {source_kind} {source}"
        deadline = time.monotonic() + 45
        while diagnostic not in reader.read():
            assert time.monotonic() < deadline, f"missing runtime diagnostic: {diagnostic}"
            time.sleep(0.2)

    @pytest.mark.parametrize("missing_pressure", [False, True], ids=["unused", "calculation"])
    @pytest.mark.parametrize("drop_database", [False, True], ids=["table", "database"])
    def test_recreate_with_missing_source(self, missing_pressure, drop_database):
        """Recreate a pressure stream after dropping a virtual column's source table.

        Check the calculated difference when only the old result disappears. When the
        drive pressure disappears, the calculation must identify the failed mapping.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7196454532

        History:
            - 2026-12-04 OpenAI Created
        """
        tdSql.prepare(dbname="align_recreate", drop=True, vgroups=1, precision="ms")
        tdSql.prepare(dbname="align_recreate_inputs", drop=True, vgroups=1, precision="ms")
        tdSql.execute("create table drive_pressure (ts timestamp, reading double)")
        tdSql.prepare(dbname="align_recreate_old", drop=True, vgroups=1, precision="ms")
        tdSql.execute("use align_recreate")
        tdSql.execute("create table raw (ts timestamp, upflag int, os double)")
        tdSql.execute("create table align_recreate_old.old_result (ts timestamp, diff double)")
        tdSql.execute("create stable mills (ts timestamp, upflag int, ds double, os double, old_diff double) "
                      "tags(site int) virtual 1")
        tdSql.execute("create vtable mill1 (upflag from raw.upflag, ds from align_recreate_inputs.drive_pressure.reading, "
                      "os from raw.os, old_diff from align_recreate_old.old_result.diff) using mills tags(1)")
        history_start = int(time.time() * 1000) - 60_000
        create = ("create stream analysis count_window(1, upflag) from mills partition by tbname "
                  f"stream_options(ignore_disorder | pre_filter(upflag=1) | fill_history({history_start})) "
                  "into pressure nodelay_create_subtable output_subtable(concat('out_', tbname)) "
                  "as select _twstart+0s as output_timestamp, abs(ds-os) as diff "
                  "from table(time_align(table %%tbname, 'ds:PREV:;os:PREV:')) "
                  "where ts >= _twstart and ts <= _twend and _c0 >= _twstart and _c0 <= _twend")
        tdSql.execute(create)
        self.streams.append("analysis")
        tdSql.execute("drop stream analysis")
        if missing_pressure:
            tdSql.execute("drop database align_recreate_inputs" if drop_database else
                          "drop table align_recreate_inputs.drive_pressure")
            reader = LogReader([str(Path(tdDnodes.getDnodeDir(1)) / "log" / "taosdlog.[0-9]*")])
        else:
            tdSql.execute("drop database align_recreate_old" if drop_database else
                          "drop table align_recreate_old.old_result")
        tdSql.execute(create)
        if not missing_pressure:
            tdStream.checkStreamStatus("analysis")
        ts = int(time.time() * 1000)
        if not missing_pressure:
            tdSql.execute(f"insert into align_recreate_inputs.drive_pressure values ({ts}, 11.5)")
        tdSql.execute(f"insert into raw values ({ts}, 1, 3.0)")
        if missing_pressure:
            self._check_missing_source(reader, "ds", "align_recreate_inputs.drive_pressure")
            return
        tdSql.checkResultsByArray(
            "select cast(output_timestamp as bigint), diff from pressure",
            [(ts, 8.5)],
            retry=45,
        )

    def _create_tag_window(self, expr):
        history_start = int(time.time() * 1000) - 60_000
        tdSql.execute("create stream tag_calc count_window(1) from ticks "
                      f"stream_options(fill_history({history_start})) into tag_result (ts, result) "
                      f"as select ts, {expr} as result from table(time_align(table mills, true, 'reading:PREV:_p')) "
                      "where ts >= _twstart and ts <= _twend")
        self.streams.append("tag_calc")

    def _trigger_tag_window(self):
        ts = int(time.time() * 1000)
        tdSql.execute(f"insert into readings values ({ts}, 13)")
        tdSql.execute(f"insert into ticks values ({ts}, 1)")
        return ts

    @pytest.mark.parametrize("use_tag", [False, True], ids=["unused", "calculation"])
    def test_calculation_with_missing_tag_source(self, use_tag):
        """Calculate a reading after the physical source of a virtual tag is dropped.

        An independent tick triggers the same window in both cases. The reading
        remains available. Adding the site tag to it must identify the missing table.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7196454532

        History:
            - 2026-12-04 OpenAI Created
        """
        tdSql.prepare(dbname="align_missing_tag", drop=True, vgroups=1, precision="ms")
        tdSql.execute("create table ticks (ts timestamp, flag int)")
        tdSql.execute("create table readings (ts timestamp, v int)")
        tdSql.execute("create stable labels (ts timestamp, v int) tags(line_code int)")
        tdSql.execute("create table mill_labels using labels tags(7)")
        tdSql.execute("create stable mills (ts timestamp, reading int) tags(site int) virtual 1")
        tdSql.execute("create vtable mill1 (reading from readings.v) using mills "
                      "tags(from align_missing_tag.mill_labels.line_code)")
        tdSql.execute("drop table mill_labels")
        expr = "reading_p + site" if use_tag else "reading_p"
        if use_tag:
            reader = LogReader([str(Path(tdDnodes.getDnodeDir(1)) / "log" / "taosdlog.[0-9]*")])
        self._create_tag_window(expr)
        ts = self._trigger_tag_window()
        if use_tag:
            self._check_missing_source(reader, "site", "align_missing_tag.mill_labels")
        else:
            tdSql.checkResultsByArray("select cast(ts as bigint), result from tag_result", [(ts, 13)], retry=45)

    @pytest.mark.parametrize("scenario", ["middle_column", "physical_column", "local_value", "local_null"])
    def test_calculation_with_chained_tag_source(self, scenario):
        """Resolve an aligned calculation's tag through an intermediate virtual child.

        A dropped tag on either hop must identify the root tag and the missing
        column. A local tag on the intermediate table may contain a value or NULL.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7196454532

        History:
            - 2026-12-04 OpenAI Created
        """
        tdSql.prepare(dbname="align_tag_chain", drop=True, vgroups=1, precision="ms")
        tdSql.execute("create table ticks (ts timestamp, flag int)")
        tdSql.execute("create table readings (ts timestamp, v int)")
        tdSql.execute("create stable labels (ts timestamp, v int) tags(keep_tag int, line_code int)")
        tdSql.execute("create table mill_labels using labels tags(1, 7)")
        tdSql.execute("create stable zones (ts timestamp, v int) tags(keep_tag int, zone int) virtual 1")
        zone = {"local_value": "7", "local_null": "NULL"}.get(scenario, "from align_tag_chain.mill_labels.line_code")
        tdSql.execute(f"create vtable mill_zone (v from readings.v) using zones tags(1, {zone})")
        tdSql.execute("create stable mills (ts timestamp, reading int) tags(site int) virtual 1")
        tdSql.execute("create vtable mill1 (reading from readings.v) using mills tags(from align_tag_chain.mill_zone.zone)")
        self._create_tag_window("reading_p + site")
        reader = LogReader([str(Path(tdDnodes.getDnodeDir(1)) / "log" / "taosdlog.[0-9]*")])
        missing = None
        if scenario == "middle_column":
            tdSql.execute("alter stable zones drop tag zone")
            missing = "align_tag_chain.mill_zone.zone"
        elif scenario == "physical_column":
            tdSql.execute("alter stable labels drop tag line_code")
            missing = "align_tag_chain.mill_labels.line_code"
        ts = self._trigger_tag_window()
        if missing:
            self._check_missing_source(reader, "site", missing, "column")
        else:
            expected = 20 if scenario == "local_value" else None
            tdSql.checkResultsByArray("select cast(ts as bigint), result from tag_result", [(ts, expected)], retry=45)

    def test_named_trigger_with_unused_missing_string(self):
        """Trigger from a named virtual table with an unused string source missing.

        Align the live flag and check the emitted window's timestamp. The dropped
        table previously supplied a VARCHAR wider than the virtual declaration.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7196454532

        History:
            - 2026-12-04 OpenAI Created
        """
        tdSql.prepare(dbname="align_missing_string", drop=True, vgroups=1, precision="ms")
        tdSql.execute("create table labels (ts timestamp, val varchar(128))")
        tdSql.execute("create table flags (ts timestamp, val int)")
        tdSql.execute("create vtable sensor (ts timestamp, flag int from flags.val, label varchar(8) from labels.val)")
        tdSql.execute("drop table labels")
        tdSql.execute("create stream flag_window count_window(1) "
                      "from table(time_align(table sensor, false, 'flag:PREV:_p')) "
                      "stream_options(pre_filter(flag_p=1)) into flags_out as "
                      "select _twstart as ws, count(*) as n from flags where ts >= _twstart and ts <= _twend")
        self.streams.append("flag_window")
        tdStream.checkStreamStatus("flag_window")
        ts = int(time.time() * 1000)
        tdSql.execute(f"insert into flags values ({ts}, 1)")
        tdSql.checkResultsByArray("select cast(ws as bigint), n from flags_out", [(ts, 1)], retry=45)

    def test_trigger_with_dropped_source_database(self):
        """Report the trigger column when its source database no longer exists.

        Drop the source database before creating the stream so the first Reader
        lookup has no cached route. The calculation reads a separate live table.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7196454532

        History:
            - 2026-12-04 OpenAI Created
        """
        tdSql.prepare(dbname="align_trigger_inputs", drop=True, vgroups=1)
        tdSql.execute("create table flags (ts timestamp, val int)")
        tdSql.prepare(dbname="align_trigger_route", drop=True, vgroups=1)
        tdSql.execute("create table probe (ts timestamp, v int)")
        tdSql.execute("create stable sensors (ts timestamp, flag int) tags(site int) virtual 1")
        tdSql.execute("create vtable sensor (flag from align_trigger_inputs.flags.val) using sensors tags(1)")
        tdSql.execute("drop database align_trigger_inputs")

        reader = LogReader([str(Path(tdDnodes.getDnodeDir(1)) / "log" / "taosdlog.[0-9]*")])
        tdSql.execute("create stream flag_window count_window(1) "
                      "from table(time_align(table sensors, false, 'flag:PREV:_p')) partition by tbname "
                      "stream_options(pre_filter(flag_p=1)) into flags_out as "
                      "select _twstart as ws, count(*) as n from probe")
        self.streams.append("flag_window")
        diagnostic = (r"TIME_ALIGN virtual table sensor .* column=flag .* "
                      r"source=align_trigger_inputs\.flags\.val: Database does not exist")
        deadline = time.monotonic() + 45
        while not re.search(diagnostic, reader.read()):
            assert time.monotonic() < deadline, "missing Reader diagnostic for the dropped trigger source database"
            time.sleep(0.2)

    def test_window_external_predecessor(self):
        """Read a temperature preceding the calculation window from a named source.

        A temperature of 80 at second 8 supplies the two heartbeat rows in the
        window from second 10 to second 20. A third heartbeat closes that window.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-19 OpenAI Created
        """
        self._prepare("align_named_calc")
        self._start("named_calc", "table(time_align(table sensor, true, 'temperature:PREV:_p;heartbeat:PREV:_p'))", "temperature_p")
        self._pulses()
        self._check("named_calc", 80)

    def test_raw_last_row_keeps_heartbeat_source(self):
        """Keep a heartbeat from a second source when an aggregate consumes only raw values.

        The final virtual row has a timestamp and a NULL temperature. An unused
        PREV output still leaves this row in the input to both last_row calls.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7186632264

        History:
            - 2026-12-02 OpenAI Created
        """
        self._prepare("align_raw_last_row")
        tdSql.execute("create stable meters (ts timestamp, temp int, beat int) tags (site int) virtual 1")
        tdSql.execute("create vtable meter (temp from temperatures.v, beat from pulses.v) using meters tags(1)")
        tdSql.execute("create table ticks (ts timestamp, v int)")
        last = self.base + 16000
        tdSql.execute(f"insert into pulses values ({last}, 1)")
        cases = (("raw_last", ""), ("window_last", " interval(1m)"))
        for name, window in cases:
            tdSql.execute(
                f"create stream {name} interval(10s) from ticks into {name}_out as "
                "select last_row(ts) as sample_ts, last_row(temp) as raw_temp "
                f"from table(time_align(table meters, true, 'temp:PREV:_p;beat:PREV:_raw_beat')){window}"
            )
            self.streams.append(name)
            tdStream.checkStreamStatus(name)
        tdSql.execute(f"insert into ticks values ({self.base + 11000}, 1) ({self.base + 21000}, 2)")
        for name, _ in cases:
            tdSql.checkResultsByFunc(
                sql=f"select cast(sample_ts as bigint), raw_temp from {name}_out",
                func=lambda: list(tdSql.queryResult) == [(last, None)],
                retry=30,
            )

    def test_calc_projection_preserves_timestamp_sources(self):
        """Keep timestamps from unprojected rules in aligned calculations.

        A source with explicit NULL rows contributes two timestamps only when
        included in the row set. Both projected columns retain their own values.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7186632264

        History:
            - 2026-12-02 OpenAI Created
        """
        self._prepare("align_calc_rowset")
        tdSql.execute("create table pressure (ts timestamp, v int)")
        tdSql.execute("create vtable readings (ts timestamp, temp int from temperatures.v, "
                      "press int from pressure.v, pulse int from pulses.v)")
        tdSql.execute(f"insert into pressure values ({self.base + 9000}, 50)")
        cases = [
            ("only_values", "false", "", 1),
            ("extra_rule", "false", ";pulse:PREV:_p", 3),
            ("all_raw", "true", "", 1),
        ]
        for name, raw, extra, _ in cases:
            tdSql.execute(
                f"create stream {name} interval(10s) from pulses into {name}_out as "
                "select _twstart as ws, count(*) as n, sum(temp_p) as t, sum(press_p) as p "
                f"from table(time_align(table readings, {raw}, 'temp:PREV:_p;press:PREV:_p{extra}')) "
                "where ts >= _twstart and ts <= _twend"
            )
            self.streams.append(name)
            tdStream.checkStreamStatus(name)
        tdSql.execute(f"insert into temperatures values ({self.base + 15000}, null)")
        tdSql.execute(f"insert into pulses values ({self.base + 12000}, null) "
                      f"({self.base + 16000}, null) ({self.base + 21000}, 1)")
        for name, _, _, n in cases:
            tdSql.checkResultsByFunc(
                sql=f"select n, t, p from {name}_out where ws = {self.base + 10000}",
                func=lambda n=n: list(tdSql.queryResult) == [(n, 80 * n, 50 * n)],
                retry=60,
            )

    def test_constant_align_scan_range(self):
        """Apply each predecessor rule at its own inclusive expiry on a fixed range.

        Compare every timestamp, including the first millisecond after expiry,
        with the expected values from different predecessor rows.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7186632264

        History:
            - 2026-12-02 OpenAI Created
        """
        self._prepare("align_calc_constant")
        tdSql.execute("create table pressure (ts timestamp, v int, empty int)")
        tdSql.execute("create vtable readings (ts timestamp, temp int from temperatures.v, "
                      "press int from pressure.v, missing int from pressure.empty, pulse int from pulses.v)")
        tdSql.execute(f"insert into pressure values ({self.base + 7000}, 50, null)")
        for name, temp_rule in (("bounded", "PREV(5s)"), ("mixed", "PREV")):
            tdSql.execute(
                f"create stream {name} interval(10s) from pulses into {name}_out as "
                "select ts, temp_p, press_p, missing_p "
                f"from table(time_align(table readings, true, 'temp:{temp_rule}:_p;press:PREV(6s):_p;missing:PREV(2s):_p;pulse:PREV:_raw_pulse')) "
                f"where ts >= {self.base + 10000} and ts <= {self.base + 19999} "
                "and (temp_p > 0 or temp_p is null)"
            )
            self.streams.append(name)
            tdStream.checkStreamStatus(name)
        # January 31 noon UTC plus one calendar month in the leap year 2024.
        january = 1706702400000
        february = january + 29 * 86400000
        tdSql.execute(f"insert into temperatures values ({january}, 31)")
        tdSql.execute(f"insert into pressure values ({february}, 6, null) ({february + 1}, 7, null)")
        tdSql.execute(
            "create stream calendar_prev interval(10s) from pulses into calendar_out as "
            "select ts, temp_p from table(time_align(table readings, true, 'temp:PREV(1n):_p;press:PREV:_raw_press')) "
            f"where ts >= {february} and ts <= {february + 1}"
        )
        self.streams.append("calendar_prev")
        tdStream.checkStreamStatus("calendar_prev")
        offsets = (12000, 13000, 13001, 16000)
        tdSql.execute("insert into pulses values " + " ".join(
            f"({self.base + offset}, 1)" for offset in (*offsets, 21000)
        ))
        for name in ("bounded", "mixed"):
            expected = [
                (self.base + t, 80 if name == "mixed" or t <= 13000 else None,
                 50 if t <= 13000 else None, None)
                for t in offsets
            ]
            tdSql.checkResultsByFunc(
                sql=f"select cast(ts as bigint), temp_p, press_p, missing_p from {name}_out order by ts",
                func=lambda expected=expected: list(tdSql.queryResult) == expected,
                retry=60,
            )

        tdSql.checkResultsByFunc(
            sql="select cast(ts as bigint), temp_p from calendar_out order by ts",
            func=lambda: list(tdSql.queryResult) == [(february, 31), (february + 1, None)],
            retry=60,
        )

    @pytest.mark.parametrize("inherited, runtime", [(False, True), (True, True), (True, False)],
                             ids=["direct", "inherited", "inherited-fixed"])
    def test_static_or_with_runtime_align_range(self, request, inherited, runtime):
        """Intersect a disjoint timestamp filter with each calculation window.

        The 15-second value supplies PREV at 20 seconds, while the row at
        15 seconds stays out of the count. A runtime lower bound excludes
        the 30-second window. A fixed-only inherited scan reuses both rows.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7186632264

        History:
            - 2026-12-02 OpenAI Created
        """
        self._prepare("align_static_or_range")
        source, expr, lookback = "sensor", "temperature_p", 5000
        if inherited:
            tdSql.execute("create stable parent_or (ts timestamp, temperature int, heartbeat int) tags(site int) virtual 1")
            tdSql.execute("create stable leaf_or (ts timestamp, extra int) tags(zone int) "
                          "base on align_static_or_range.parent_or virtual 1")
            tdSql.execute("create vtable child_or (temperature from temperatures.v, heartbeat from pulses.v) "
                          "using leaf_or tags(1, 2)")
            source, expr, lookback = "parent_or", "heartbeat", 0
        tdSql.execute("create table ticks (ts timestamp, v int)")
        first, second, empty = (self.base + offset for offset in (10000, 20000, 30000))
        tdSql.execute(f"insert into temperatures values ({second - 5000}, 95) ({empty}, 300)")
        tdSql.execute(f"insert into pulses values ({first}, 1) ({second}, 2)")
        lower = "ts >= _twstart and " if runtime else ""
        tdSql.execute(
            "create stream bounded_or interval(10s) from ticks into bounded_or_out as "
            f"select _twstart as ws, count(*) as n, sum({expr}) as total "
            f"from table(time_align(table {source}, true, 'temperature:PREV(5s):_p;heartbeat:PREV:_raw_heartbeat')) "
            f"where {lower}(ts = {first} or ts = {second})"
        )
        self.streams.append("bounded_or")
        tdStream.checkStreamStatus("bounded_or")
        tdSql.query("select stream_id from information_schema.ins_streams "
                    "where db_name = 'align_static_or_range' and stream_name = 'bounded_or'")
        stream_id = f"{int(str(tdSql.queryResult[0][0]), 16):x}"
        tdSql.query("show dnode 1 variables like 'tsdbDebugFlag'")
        previous_flag = int(tdSql.queryResult[0][2])
        tdSql.execute("alter dnode 1 'tsdbDebugFlag' '135'")
        request.addfinalizer(lambda: tdSql.execute(f"alter dnode 1 'tsdbDebugFlag' '{previous_flag}'"))
        tdSql.execute("insert into ticks values " + " ".join(
            f"({start + 1}, 1)" for start in (first, second, empty, empty + 10000)
        ))
        expected = [(first, 2, 3 if inherited else 175), (second, 1, 2 if inherited else 95), (empty, 0, None)]
        if not runtime:
            expected = [(start, 2, 3) for start in (first, second, empty)]
        tdSql.checkResultsByFunc(
            sql="select cast(ws as bigint), n, total from bounded_or_out order by ws",
            func=lambda: list(tdSql.queryResult) == expected,
            retry=60,
        )

        # Each nonempty range opens its two sources. An empty intersection opens neither.
        tdSql.execute("drop stream bounded_or")
        self.streams.remove("bounded_or")
        directory = Path(tdDnodes.getDnodeDir(1)) / "log"
        offsets, windows = {}, []
        undeployed = False
        deadline = time.monotonic() + 60
        while not undeployed and time.monotonic() < deadline:
            for path in directory.glob("taosdlog.[0-9]*"):
                with path.open(errors="replace") as log:
                    stat = path.stat()
                    offset = offsets.get(stat.st_ino, 0)
                    log.seek(offset if offset <= stat.st_size else 0)
                    for line in log:
                        if f"STREAM:{stream_id}," in line and "task undeploy succeed" in line:
                            undeployed = True
                        if f"QID:0x{stream_id}" in line:
                            match = re.search(r"total numOfTable:1, window:(-?\d+) - (-?\d+),", line)
                            if match:
                                windows.append(tuple(map(int, match.groups())))
                    offsets[stat.st_ino] = log.tell()
            if not undeployed:
                time.sleep(0.2)
        assert undeployed, f"missing undeploy record for {stream_id}"
        expected_windows = [(first - lookback, second), (second - lookback, second)] if runtime else [(first, second)] * 3
        assert sorted(windows) == sorted(expected_windows * 2), windows

    def test_consecutive_runtime_align_ranges(self):
        """Read each window through the last microsecond before its end.

        Compare the two calculations with independent queries and known values. A new
        temperature arrives only in the second window and the pressure expires in the first.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7186632264

        History:
            - 2026-12-02 OpenAI Created
        """
        sec = self._prepare("align_dynamic_calc", precision="ns")
        tdSql.execute("drop database if exists align_dynamic_fine")
        tdSql.execute("create database align_dynamic_fine vgroups 1 precision 'us'")
        tdSql.execute("create table align_dynamic_fine.edges (ts timestamp, p int)")
        tdSql.execute("create vtable readings (ts timestamp, temp int from temperatures.v, "
                      "press int from align_dynamic_fine.edges.p, pulse int from pulses.v)")
        tdSql.execute("create table ticks (ts timestamp, v int)")
        first, second = self.base + 10 * sec, self.base + 20 * sec
        tdSql.execute(
            f"insert into align_dynamic_fine.edges values "
            f"({(first - 3 * sec) // 1000}, 50) "
            f"({second // 1000 - 1}, null) "
            f"({(second + 10 * sec) // 1000 - 1}, 90)"
        )
        tdSql.execute(
            f"insert into temperatures values ({second + 4 * sec}, 100)"
        )
        tdSql.execute(
            f"insert into pulses values ({first + 2 * sec}, 1) "
            f"({second + sec}, 2)"
        )
        cases = (("dynamic_mixed", "PREV", True), ("dynamic_finite", "PREV(5s)", True), ("dynamic_all", "PREV", False))
        for name, rule, bounded in cases:
            source = f"table(time_align(table readings, true, 'temp:{rule}:_p;press:PREV(5s):_p;pulse:PREV:_raw_pulse'))"
            predicate = "where ts >= _twstart and ts < _twstart + 10s" if bounded else ""
            tdSql.execute(f"create stream {name} interval(10s) from ticks into {name}_out as "
                          f"select _twstart as ws, count(*) as n, sum(temp_p) as t, sum(press_p) as p from {source} {predicate}")
            self.streams.append(name)
            tdStream.checkStreamStatus(name)
        tdSql.execute(
            f"insert into ticks values ({first + sec}, 1) "
            f"({second + sec}, 2) ({second + 11 * sec}, 3)"
        )
        for name, rule, bounded in cases:
            source = f"table(time_align(table readings, true, 'temp:{rule}:_p;press:PREV(5s):_p;pulse:PREV:_raw_pulse'))"
            expected = []
            for start in (first, second):
                upper = start + 10 * sec
                predicate = (
                    f"where ts >= {start} and ts < {upper}" if bounded else ""
                )
                tdSql.query(f"select count(*), sum(temp_p), sum(press_p) from {source} {predicate}")
                expected.append((start, *tdSql.queryResult[0]))
            if name == "dynamic_mixed":
                assert expected == [(first, 2, 160, 50), (second, 3, 280, 90)], expected
            tdSql.checkResultsByFunc(
                sql=f"select cast(ws as bigint), n, t, p from {name}_out where ws in ({first}, {second}) order by ws",
                func=lambda expected=expected: list(tdSql.queryResult) == expected,
                retry=60,
            )

    def test_finite_prev_pages_within_final_virtual_tick(self):
        """Read all source pages that contribute to the final millisecond.

        The only non-NULL sample is on the last page. All 513 microseconds
        remain distinct in the nanosecond virtual table.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7186632264

        History:
            - 2026-12-02 OpenAI Created
        """
        sec = self._prepare("align_page_calc", precision="ns")
        tdSql.execute("drop database if exists align_page_fine")
        tdSql.execute(
            "create database align_page_fine vgroups 1 precision 'us' "
            "minrows 100 maxrows 200"
        )
        tdSql.execute("create table align_page_fine.samples (ts timestamp, v int)")
        tdSql.execute("create vtable readings (ts timestamp, v int from align_page_fine.samples.v)")
        start = self.base + 10 * sec
        end = start + 10 * sec
        last_us = end // 1000 - 1
        tdSql.execute("insert into align_page_fine.samples values " + " ".join(
            f"({last_us - 512 + i}, {'90' if i == 512 else 'null'})"
            for i in range(513)
        ))
        tdSql.execute(
            "create stream page_calc interval(10s) from pulses into page_out as "
            "select _twstart as ws, count(*) as n, max(v_p) as v "
            "from table(time_align(table readings, true, 'v:PREV(5s):_p')) "
            "where ts >= _twstart and ts < _twstart + 10s"
        )
        self.streams.append("page_calc")
        tdStream.checkStreamStatus("page_calc")
        tdSql.execute(f"insert into pulses values ({start}, 1) ({end}, 2)")
        tdSql.checkResultsByFunc(
            sql=f"select n, v from page_out where ws = {start}",
            func=lambda: list(tdSql.queryResult) == [(513, 90)],
            retry=10,
        )

    def test_nonleaf_virtual_calculation(self):
        """Calculate aligned temperatures through an inherited virtual super table.

        Start from an ordinary local trigger and point the calculation at the
        parent. Its leaf supplies the temperature preceding the first heartbeat.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-22 OpenAI Created
        """
        self._prepare("align_nonleaf_calc")
        tdSql.execute("create stable parent_vst (ts timestamp, temperature int, heartbeat int) tags(site int) virtual 1")
        tdSql.execute("create stable leaf_vst (ts timestamp, auxiliary int) tags(zone int) "
                      "base on align_nonleaf_calc.parent_vst virtual 1")
        tdSql.execute("create vtable leaf_input (temperature from temperatures.v, heartbeat from pulses.v) "
                      "using leaf_vst tags(1, 2)")
        source = "table(time_align(table parent_vst, true, 'temperature:PREV:_p;heartbeat:PREV:_raw_heartbeat'))"
        self._start("nonleaf_calc", source, "temperature_p")
        tdSql.execute("create stable empty_leaf (ts timestamp, other int) tags(zone int) "
                      "base on align_nonleaf_calc.parent_vst virtual 1")
        self._start("multi_leaf_calc", source, "temperature_p")
        tdSql.execute("create view calc_view as select ts, temperature, heartbeat from sensor")
        tdSql.error("create stream view_calc interval(10s) from sensor into view_out as "
                    "select _twstart as ws, avg(temperature_p) as t "
                    "from table(time_align(table calc_view, true, 'temperature:PREV:_p'))",
                    expectedErrno=0x410E)
        self._pulses()
        self._check("nonleaf_calc", 80)
        self._check("multi_leaf_calc", 80)

    def test_inherited_prev_follows_union_input_order(self):
        """Keep predecessor state across the generated union of two leaf scans.

        Both children have a row in the window contributed by a NULL
        heartbeat column. Their only non-NULL reading occurs after the window.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7186632264

        History:
            - 2026-12-02 OpenAI Created
        """
        self._prepare("align_inherited_order")
        tdSql.execute("create stable parent_vst (ts timestamp, reading int, unused int) tags(site int) virtual 1")
        for name in ("east", "west"):
            tdSql.execute(f"create table {name}_reading (ts timestamp, v int)")
            tdSql.execute(f"create table {name}_ticks (ts timestamp, v int)")
            tdSql.execute(f"create stable leaf_{name} (ts timestamp, extra int) tags(zone int) "
                          "base on align_inherited_order.parent_vst virtual 1")
            tdSql.execute(f"create vtable input_{name} (reading from {name}_reading.v, unused from {name}_ticks.v) "
                          f"using leaf_{name} tags(1, 2)")
            tdSql.execute(f"insert into {name}_ticks values ({self.base + 12000}, null)")
            tdSql.execute(f"insert into {name}_reading values ({self.base + 25000}, 90)")
        source = "table(time_align(table parent_vst, true, 'reading:PREV(1s):_p;unused:PREV:_raw_unused'))"
        window = self.base + 10000
        tdSql.query(f"select count(*), count(reading_p), sum(reading_p), count(unused) from {source} "
                    f"where ts >= {window} and ts < {window + 10000}")
        expected = [(2, 1, 90, 0)]
        assert list(tdSql.queryResult) == expected
        tdSql.execute("create stream inherited_order interval(10s) from pulses into inherited_out as "
                      f"select _twstart as ws, count(*) as n, count(reading_p) as fills, sum(reading_p) as v, count(unused) as ticks "
                      f"from {source} where ts >= _twstart and ts <= _twend")
        self.streams.append("inherited_order")
        tdStream.checkStreamStatus("inherited_order")
        self._pulses()
        tdSql.checkResultsByFunc(
            sql=f"select n, fills, v, ticks from inherited_out where ws = {window}",
            func=lambda: list(tdSql.queryResult) == expected,
            retry=60,
        )

    def test_inherited_timestamp_only_sources(self):
        """Preserve the row set produced by single and multiple inherited leaf projections.

        A NULL heartbeat at second 12 shares a window with a reading at second
        15. The referenced unused column contributes that heartbeat timestamp,
        so each leaf emits two rows; the two-leaf streams include both leaves.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7186632264

        History:
            - 2026-12-02 OpenAI Created
        """
        self._prepare("align_inherited_rowset")
        tdSql.execute("create stable parent_vst (ts timestamp, reading int, unused int) tags(site int) virtual 1")
        for leaf in ("first", "second"):
            tdSql.execute(f"create stable leaf_{leaf} (ts timestamp, aux int) tags(zone int) "
                          "base on align_inherited_rowset.parent_vst virtual 1")
            tdSql.execute(f"create table {leaf}_reading (ts timestamp, v int)")
            tdSql.execute(f"create table {leaf}_ticks (ts timestamp, v int)")
            tdSql.execute(f"create vtable input_{leaf} (reading from {leaf}_reading.v, unused from {leaf}_ticks.v) "
                          f"using leaf_{leaf} tags(1, 2)")
            tdSql.execute(f"insert into {leaf}_reading values ({self.base + 8000}, 20) ({self.base + 15000}, 40)")
            tdSql.execute(f"insert into {leaf}_ticks values ({self.base + 12000}, null)")
            for calc, value in (("filled", "reading_p"), ("raw", "reading")):
                stream = f"{leaf}_{calc}"
                tdSql.execute(f"create stream {stream} interval(10s) from pulses into out_{stream} as "
                              f"select _twstart as ws, count(*) as n, sum({value}) as total "
                              "from table(time_align(table parent_vst, true, 'reading:PREV:_p;unused:PREV:_raw_unused')) "
                              "where ts >= _twstart and ts <= _twend")
                self.streams.append(stream)
                tdStream.checkStreamStatus(stream)
        self._pulses()
        for stream, expected in (("first_filled", (2, 60)), ("first_raw", (2, 40)),
                                 ("second_filled", (4, 120)), ("second_raw", (4, 80))):
            tdSql.checkResultsByFunc(
                sql=f"select n, total from out_{stream} where ws = {self.base + 10000}",
                func=lambda expected=expected: list(tdSql.queryResult) == [expected],
                retry=60,
            )

    @pytest.mark.parametrize("column", ["site", "ts"])
    def test_inherited_tag_or_timestamp_rule_keeps_rows(self, column):
        """Keep physical timestamps when a parent PREV rule consumes a tag or the primary key.

        Two separate sources each contribute one row to the same calculation.
        Both rows have a value for the aligned tag or timestamp.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7196454532

        History:
            - 2026-12-04 OpenAI Created
        """
        db = "align_inherited_metadata"
        self._prepare(db)
        tdSql.execute("create stable parent_vst (ts timestamp, reading int, beat int) tags(site int) virtual 1")
        tdSql.execute(f"create stable leaf_vst (ts timestamp, aux int) tags(zone int) base on {db}.parent_vst virtual 1")
        tdSql.execute("create vtable leaf_input (reading from temperatures.v, beat from pulses.v) "
                      "using leaf_vst tags(7, 2)")
        tdSql.execute("create table ticks (ts timestamp, v int)")
        tdSql.execute(f"insert into pulses values ({self.base + 12000}, 1)")
        tdSql.execute("create stream metadata_calc interval(10s) from ticks into metadata_out as "
                      f"select _twstart as ws, count(*) as n, count({column}_p) as filled "
                      f"from table(time_align(table parent_vst, false, '{column}:PREV:_p'))")
        self.streams.append("metadata_calc")
        tdStream.checkStreamStatus("metadata_calc")
        tdSql.execute(f"insert into ticks values ({self.base + 11000}, 1) ({self.base + 21000}, 2)")
        tdSql.checkResultsByArray(f"select n, filled from metadata_out where ws = {self.base + 10000}",
                                  [(2, 2)], retry=30)

    def _log_scan_plans(self, request):
        tdSql.query("show dnode 1 variables like 'stDebugFlag'")
        previous_flag = int(tdSql.queryResult[0][2])
        tdSql.execute("alter dnode 1 'stDebugFlag' '135'")
        request.addfinalizer(lambda: tdSql.execute(f"alter dnode 1 'stDebugFlag' '{previous_flag}'"))

    def _calc_plans(self, db, field):
        tdSql.query("select stream_name, stream_id from information_schema.ins_streams "
                    f"where db_name = '{db}'")
        stream_names = {f"{int(str(uid), 16):x}": name for name, uid in tdSql.queryResult}
        pattern = re.compile(r" ([0-9a-f]+) create_info: " + field + r":\[(.*)\]$")
        for path in (Path(tdDnodes.getDnodeDir(1)) / "log").glob("taosdlog.[0-9]*"):
            with path.open(errors="replace") as log:
                for line in log:
                    if " create_info: calc" in line:
                        match = pattern.search(line)
                        if match and match[1] in stream_names:
                            yield stream_names[match[1]], json.loads(match[2])

    def _check_leaf_scan_columns(self, db, expected_columns):
        checked_streams = set()
        for name, plan in self._calc_plans(db, r"calcScanPlan\[\d+\] .*? scanPlan"):
            scan = plan["PhysiSubplan"]["RootNode"].get("PhysiTableScan", {})
            if scan.get("TableName", {}).get("TableName") == "leaf_vst":
                columns = [target["Target"]["Expr"]["Column"]["ColName"] for target in scan["ScanCols"]]
                assert sorted(columns) == sorted(expected_columns[name]), name
                checked_streams.add(name)
        assert checked_streams == expected_columns.keys()

    def test_inherited_align_output_shadows_raw_column(self, request):
        """Read the source of a PREV output that shares a hidden column's name.

        隐藏列提供两个独立时间点。输出名与该列同名时，不应引入这些时间点；
        只有 column_list 明确引用它，才使用它的值和时间点。

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7186632264

        History:
            - 2026-12-02 OpenAI Created
        """
        db = "align_shadowed_column"
        self._prepare(db)
        tdSql.execute("create stable parent_vst (ts timestamp, reading int, reading_p int) tags(site int) virtual 1")
        tdSql.execute(f"create stable leaf_vst (ts timestamp, aux int) tags(zone int) base on {db}.parent_vst virtual 1")
        tdSql.execute("create vtable leaf_input (reading from temperatures.v, reading_p from pulses.v) "
                      "using leaf_vst tags(1, 2)")
        tdSql.execute("create table ticks (ts timestamp, v int)")
        tdSql.execute(f"insert into temperatures values ({self.base + 15000}, 20)")
        tdSql.execute(f"insert into pulses values ({self.base + 12000}, 901) ({self.base + 13000}, 907)")
        self._log_scan_plans(request)
        cases = (("aligned", "false", "reading:PREV:_p", "", (2, 50)),
                 ("aligned_raw", "true", "reading:PREV:_p", "", (2, 50)),
                 ("other_rule", "false", "reading:PREV:_p;reading_p:PREV:_f", " where v.reading_p_f > 905", (2, 50)),
                 ("direct_raw", "true", "reading:PREV:_f;reading_p:PREV:_raw_p", " where v.reading_f > 25", (3, 904)))
        tdSql.execute("create stream count_only interval(10s) from ticks into count_only_out as "
                      "select _twstart as ws, count(*) as n "
                      "from table(time_align(table parent_vst, false, 'reading:PREV:_p')) v")
        self.streams.append("count_only")
        tdStream.checkStreamStatus("count_only")
        for name, raw, rules, condition, _ in cases:
            tdSql.execute(f"create stream {name} interval(10s) from ticks into {name}_out as "
                          "select _twstart as ws, count(*) as n, avg(v.reading_p) as val "
                          f"from table(time_align(table parent_vst, {raw}, '{rules}')) v{condition}")
            self.streams.append(name)
            tdStream.checkStreamStatus(name)
        tdSql.execute(f"insert into ticks values ({self.base + 11000}, 1) ({self.base + 21000}, 2)")
        for name, _, _, _, expected in cases:
            tdSql.checkResultsByFunc(
                sql=f"select n, val from {name}_out where ws = {self.base + 10000}",
                func=lambda expected=expected: list(tdSql.queryResult) == [expected],
                retry=30,
            )
        tdSql.checkResultsByArray(f"select n from count_only_out where ws = {self.base + 10000}", [(2,)], retry=30)
        self._check_leaf_scan_columns(db, {"count_only": {"ts"}, "aligned": {"ts", "reading"},
                                           "aligned_raw": {"ts", "reading"},
                                           "other_rule": {"ts", "reading", "reading_p"},
                                           "direct_raw": {"ts", "reading", "reading_p"}})

    def test_inherited_align_join_inputs(self, request):
        """Preserve heartbeat rows and the columns consumed by each side of a join.

        Timestamp matching includes both heartbeat-only rows. Adding a value
        comparison requires the left heartbeat only if the join references it.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7186632264

        History:
            - 2026-12-02 OpenAI Created
        """
        self._prepare("align_inherited_join")
        tdSql.execute("create stable parent_vst (ts timestamp, reading int, heartbeat int) tags(site int) virtual 1")
        tdSql.execute("create stable leaf_vst (ts timestamp, extra int) tags(zone int) "
                      "base on align_inherited_join.parent_vst virtual 1")
        tdSql.execute("create vtable sensor_leaf (reading from temperatures.v, heartbeat from pulses.v) "
                      "using leaf_vst tags(1, 2)")
        tdSql.execute("create table ticks (ts timestamp, heartbeat int)")
        tdSql.execute("create table trigger_ticks (ts timestamp, v int)")
        first, middle, last = (self.base + offset for offset in (12000, 15000, 16000))
        tdSql.execute(f"insert into temperatures values ({middle}, 100)")
        tdSql.execute(f"insert into pulses values ({first}, 1) ({last}, 2)")
        tdSql.execute(f"insert into ticks values ({first}, 1) ({middle}, 9) ({last}, 9)")
        cases = (("ts_join", "", [(first, 80), (middle, 100), (last, 100)]),
                 ("value_join", " and v.heartbeat=t.heartbeat", [(first, 80)]),
                 ("rhs_join", " and t.heartbeat=9", [(middle, 100), (last, 100)]))
        self._log_scan_plans(request)
        for name, condition, _ in cases:
            tdSql.execute(f"create stream {name} interval(10s) from trigger_ticks into {name}_out as "
                          "select v.ts as sample_ts, v.reading_p "
                          "from table(time_align(table parent_vst, true, 'reading:PREV:_p;heartbeat:PREV:_raw_heartbeat')) v "
                          f"join ticks t on v.ts=t.ts{condition}")
            self.streams.append(name)
            tdStream.checkStreamStatus(name)
        tdSql.execute(f"insert into trigger_ticks values ({first}, 1) ({first + 10000}, 2)")
        for name, _, expected in cases:
            tdSql.checkResultsByFunc(
                sql=f"select cast(sample_ts as bigint), reading_p from {name}_out order by sample_ts",
                func=lambda expected=expected: list(tdSql.queryResult) == expected,
                retry=30,
            )

        expected_columns = {"ts_join": {"ts", "reading"}, "value_join": {"ts", "reading", "heartbeat"},
                            "rhs_join": {"ts", "reading"}}
        self._check_leaf_scan_columns("align_inherited_join", expected_columns)

    def test_inherited_window_join_time_keys(self, request):
        """Read the timestamp selected by each level of a window join.

        The default key matches seconds 1 and 2. An explicit event time matches
        seconds 5 and 6, including when an outer join inherits that key.
        未引用源列独立提供的第三个时间点不会进入 TIME_ALIGN 行集。

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7186632264

        History:
            - 2026-12-02 OpenAI Created
        """
        self._prepare("align_window_keys")
        tdSql.execute("create table measures (ts timestamp, reading int, event_ts timestamp)")
        tdSql.execute("create table ticks (ts timestamp, spare_ts timestamp)")
        tdSql.execute("create table matches (ts timestamp, val int)")
        tdSql.execute("create table anchors (ts timestamp, val int)")
        tdSql.execute("create stable parent_vst (ts timestamp, reading int, event_ts timestamp, spare_ts timestamp) "
                      "tags(site int) virtual 1")
        tdSql.execute("create stable leaf_vst (ts timestamp, extra int) tags(zone int) "
                      "base on align_window_keys.parent_vst virtual 1")
        tdSql.execute("create vtable sensor_leaf (reading from measures.reading, event_ts from measures.event_ts, "
                      "spare_ts from ticks.spare_ts) using leaf_vst tags(1, 2)")
        first, second, tick, early, late = (self.base + i * 1000 for i in (1, 2, 3, 5, 6))
        tdSql.execute(f"insert into measures values ({first}, 11, {early}) ({second}, 22, {late})")
        tdSql.execute(f"insert into ticks values ({tick}, null)")
        tdSql.execute(f"insert into matches values ({first}, 1) ({second}, 2) ({early}, 5) ({late}, 6)")
        tdSql.execute(f"insert into anchors values ({first}, 1) ({second}, 2) ({tick}, 3)")

        aligned = "table(time_align(table parent_vst, true, 'reading:PREV:_p;event_ts:PREV:_p')) v"
        anchored = f"({aligned} join anchors a on v.ts=a.ts)"
        explicit = "window_time(v.event_ts,r.ts)"
        driven = f"({aligned} left window join matches m window_time(v.event_ts,m.ts) window_offset(0s,0s))"
        cases = (("nested_default", anchored, "", (1, 2)), ("nested_explicit", anchored, explicit, (5, 6)),
                 ("inherited_explicit", driven, "", (5, 6)))
        self._log_scan_plans(request)
        for name, source, key, _ in cases:
            tdSql.execute(f"create stream {name} interval(10s) from pulses into out_{name} as "
                          f"select v.ts as sample_ts, v.reading_p, r.val as hit from {source} "
                          f"left window join matches r {key} window_offset(0s,0s)")
            self.streams.append(name)
        for name, _, _, _ in cases:
            tdStream.checkStreamStatus(name)
        tdSql.execute(f"insert into pulses values ({first}, 1) ({first + 10000}, 2)")
        for name, _, _, hits in cases:
            expected = [(first, 11, hits[0]), (second, 22, hits[1])]
            tdSql.checkResultsByFunc(
                sql=f"select cast(sample_ts as bigint), reading_p, hit from out_{name} where hit is not null order by sample_ts",
                func=lambda expected=expected: list(tdSql.queryResult) == expected,
                retry=30,
            )
        tdSql.query(f"select reading_p, hit from out_nested_default where sample_ts={tick}")
        assert list(tdSql.queryResult) == []

        expected_columns = {"nested_default": ["ts", "reading"], "nested_explicit": ["ts", "reading", "event_ts"],
                            "inherited_explicit": ["ts", "reading", "event_ts"]}
        self._check_leaf_scan_columns("align_window_keys", expected_columns)
        checked_streams = set()
        for name, plan in self._calc_plans("align_window_keys", "calcPlan"):
            pending = [plan]
            while pending:
                node = pending.pop()
                if isinstance(node, list):
                    pending.extend(node)
                elif isinstance(node, dict):
                    scan = node.get("PhysiDynamicQueryCtrl", {})
                    if scan.get("StbName") == "leaf_vst":
                        columns = [col["Column"]["ColName"] for col in scan["ScanCols"]]
                        count = int(scan["NumValueCols"])
                        assert columns[:count] == expected_columns[name], name
                        assert "spare_ts" not in columns[count:], name
                        checked_streams.add(name)
                    pending.extend(node.values())
        assert checked_streams == expected_columns.keys()

    def test_nonleaf_partition_calculation(self):
        """Create an aligned parent placeholder and check child binding on the leaf trigger.

        The parent stream must reach Running. Two children of the leaf receive the
        same heartbeat and produce distinct temperatures through the same calculation.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-23 OpenAI Created
        """
        self._prepare("align_nonleaf_partition")
        tdSql.execute("create stable parent_vst (ts timestamp, temperature int, heartbeat int) tags(site int) virtual 1")
        tdSql.execute("create table cold_values (ts timestamp, v int)")
        tdSql.execute(f"insert into cold_values values ({self.base + 8000}, 30)")
        tdSql.execute("create stable leaf_vst (ts timestamp, auxiliary int) tags(zone int) "
                      "base on align_nonleaf_partition.parent_vst virtual 1")
        for child, source in (("warm", "temperatures"), ("cold", "cold_values")):
            tdSql.execute(f"create vtable {child} (temperature from {source}.v, heartbeat from pulses.v) "
                          "using leaf_vst tags(1, 2)")
        for trigger in ("parent_vst", "leaf_vst"):
            stream = f"{trigger}_calc"
            tdSql.execute(
                f"create stream {stream} interval(10s) from {trigger} partition by tbname "
                f"into {stream}_out (ws, n, avg_temp) tags(origin_name varchar(64) as tbname) as "
                "select _twstart, count(heartbeat), avg(temperature_p) "
                "from table(time_align(table %%tbname, true, 'temperature:PREV:_p;heartbeat:PREV:_raw_heartbeat')) "
                "where ts >= _twstart and ts <= _twend"
            )
            self.streams.append(stream)
            tdStream.checkStreamStatus(stream)
        self._pulses()
        tdSql.checkResultsByFunc(
            sql=f"select origin_name, n, avg_temp from leaf_vst_calc_out "
                f"where ws = {self.base + 10000} order by origin_name",
            func=lambda: list(tdSql.queryResult) == [("cold", 2, 30), ("warm", 2, 80)],
            retry=60,
        )

    def test_tbname_does_not_inherit_alignment(self):
        """Compare the raw and explicitly aligned partitions over the same window.

        Both triggers admit the two heartbeats using the aligned temperature.
        The raw calculation sees two missing temperatures. An explicit PREV
        on the same partition sees the preceding 80 at both timestamps.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-19 OpenAI Created
        """
        self._prepare("align_partition_calc")
        trigger = "table(time_align(table sensor, true, 'temperature:PREV:_p;heartbeat:PREV:_raw_heartbeat'))"
        options = "stream_options(pre_filter(temperature_p = 80))"
        self._start("raw_partition", "%%tbname", "temperature", options, trigger)
        self._start(
            "aligned_partition", "table(time_align(table %%tbname, true, 'temperature:PREV:_p;heartbeat:PREV:_raw_heartbeat'))",
            "temperature_p", options, trigger,
        )
        self._pulses()
        self._check("raw_partition", None)
        self._check("aligned_partition", 80)

    def test_trigger_filter_is_not_calc_where(self):
        """Calculate both input rows when the trigger accepts one row in the window.

        Heartbeats at seconds 12 and 16 have values 1 and 2. The trigger accepts
        only the latter. The explicit calculation counts both and averages 80.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-19 OpenAI Created
        """
        self._prepare("align_filtered_calc")
        self._start(
            "filtered_calc",
            "table(time_align(table sensor, true, 'temperature:PREV:_p;heartbeat:PREV:_p'))",
            "temperature_p",
            "stream_options(pre_filter(heartbeat >= 2))",
        )
        self._pulses()
        self._check("filtered_calc", 80)

    def test_runner_snapshot_during_rebind(self):
        """Rebind a virtual column while the Runner evaluates an aligned window.

        1. Pause evaluation when the Runner has read the first window's temperature.
        2. Change the reference and let that window finish on its original source.
        3. Close a second window and verify it reads the replacement temperature.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-19 OpenAI Created
        """
        self._prepare("align_runner_snapshot")
        tdSql.execute("create table replacement (ts timestamp, v int)")
        tdSql.execute(f"insert into replacement values ({self.base + 8000}, 30)")
        with TemporaryDirectory(prefix="align_snapshot_") as directory:
            gate = Path(directory)
            function = gate.name
            script = gate / "gate.py"
            script.write_text(f"""from pathlib import Path
import time

def init():
    pass

def process(block):
    gate = Path({str(gate)!r})
    rows, _ = block.shape()
    if any(block.data(i, 1) == 1 for i in range(rows)):
        (gate / "entered").touch()
        limit = time.monotonic() + 60
        while not (gate / "release").exists():
            if time.monotonic() >= limit:
                raise RuntimeError("timed out waiting for virtual column rebind")
            time.sleep(0.05)
    return [block.data(i, 0) for i in range(rows)]

def destroy():
    pass
""", encoding="utf-8")
            tdSql.execute(f"create function {function} as '{script}' outputtype int language 'python'")
            try:
                self._start("snap_calc", "table(time_align(table %%tbname, true, 'temperature:PREV:_p;heartbeat:PREV:_raw_heartbeat'))",
                            f"{function}(temperature_p, heartbeat)")
                self._pulses()
                limit = time.monotonic() + 60
                while not (gate / "entered").exists():
                    assert time.monotonic() < limit, "Runner did not reach the aligned window"
                    time.sleep(0.05)
                tdSql.execute("alter vtable sensor alter column temperature set replacement.v")
                (gate / "release").touch()
                self._check("snap_calc", 80)
                tdSql.execute(f"insert into pulses values ({self.base + 26000}, 4) ({self.base + 31000}, 5)")
                ws = self.base + 20000
                tdSql.checkResultsByFunc(
                    sql=f"select cast(ws as bigint), n, n_temp, avg_temp from snap_calc_out where ws={ws}",
                    func=lambda: list(tdSql.queryResult) == [(ws, 2, 2, 30)],
                    retry=60,
                )
            finally:
                (gate / "release").touch()
                tdSql.execute("drop stream if exists snap_calc")
                if "snap_calc" in self.streams:
                    self.streams.remove("snap_calc")
                tdSql.execute(f"drop function {function}")

    def test_inherited_raw_selected_sources(self):
        """Keep the same selected-source timeline with and without raw output.

        An inherited virtual table contributes one temperature row and two
        heartbeat rows in the window. Only the temperature is referenced by
        the column list, so both modes count one row and retain the primary ts.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.5.0.0

        Labels: common,ci,integration,functional
        """
        self._prepare("align_inherited_raw")
        tdSql.execute("create stable parent_raw (ts timestamp, temperature int, heartbeat int) tags(site int) virtual 1")
        tdSql.execute("create stable leaf_raw (ts timestamp, auxiliary int) tags(zone int) "
                      "base on align_inherited_raw.parent_raw virtual 1")
        tdSql.execute("create vtable input_raw (temperature from temperatures.v, heartbeat from pulses.v) "
                      "using leaf_raw tags(1, 2)")
        tdSql.execute("create table ticks (ts timestamp, v int)")
        tdSql.execute(f"insert into temperatures values ({self.base + 15000}, 100)")
        tdSql.execute(f"insert into pulses values ({self.base + 12000}, 1) ({self.base + 16000}, 2)")
        for name, raw in (("aligned_only", "false"), ("selected_raw", "true")):
            tdSql.execute(
                f"create stream {name} interval(10s) from ticks into {name}_out as "
                "select _twstart as ws, count(*) as n, sum(temperature_p) as total "
                f"from table(time_align(table parent_raw, {raw}, 'temperature:PREV:_p')) "
                "where ts >= _twstart and ts < _twstart + 10s")
            self.streams.append(name)
            tdStream.checkStreamStatus(name)
            star_name = name + "_star"
            tdSql.execute(
                f"create stream {star_name} interval(10s) from ticks into {star_name}_out as "
                f"select * from table(time_align(table parent_raw, {raw}, 'temperature:PREV:_p')) "
                "where ts >= _twstart and ts < _twstart + 10s")
            self.streams.append(star_name)
            tdStream.checkStreamStatus(star_name)
        tdSql.execute(f"insert into ticks values ({self.base + 11000}, 1) ({self.base + 21000}, 2)")
        for name in ("aligned_only", "selected_raw"):
            tdSql.checkResultsByFunc(
                sql=f"select n, total from {name}_out where ws = {self.base + 10000}",
                func=lambda: list(tdSql.queryResult) == [(1, 100)],
                retry=30,
            )
        for name, expected_cols in (("aligned_only_star", 2), ("selected_raw_star", 4)):
            tdSql.checkResultsByFunc(
                sql=f"select cast(ts as bigint), temperature_p from {name}_out order by ts",
                func=lambda: list(tdSql.queryResult) == [(self.base + 15000, 100)],
                retry=30,
            )
            tdSql.query(f"select * from {name}_out")
            assert tdSql.queryCols == expected_cols
            tdSql.checkData(0, 0, self.base + 15000)
            if name == "aligned_only_star":
                tdSql.checkData(0, 1, 100)
            else:
                names = [column[0].lower() for column in tdSql.cursor.description]
                assert names == ["ts", "temperature", "temperature_p", "site"]
                tdSql.checkData(0, 1, 100)
                tdSql.checkData(0, 2, 100)
                tdSql.checkData(0, 3, 1)

    @pytest.mark.parametrize("leaf_count", [1, 2])
    def test_inherited_output_names_reject_reserved_columns(self, leaf_count):
        """Reject aligned outputs that shadow the inherited primary timestamp or tag.

        The expanded parent virtual table keeps its own primary timestamp and
        tag names reserved, matching the direct leaf table rules for both
        output_raw modes and both single and multiple leaves.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.5.0.0

        Labels: common,ci,integration,functional
        """
        self._prepare("align_inherited_names")
        tdSql.execute("create table data (ts timestamp, v int)")
        tdSql.execute("create stable parent (ts timestamp, t int, spare int) tags(t_p int) virtual 1")
        tdSql.execute("create stable leaf (ts timestamp, extra int) tags(zone int) "
                      "base on align_inherited_names.parent virtual 1")
        tdSql.execute("create vtable input_v (t from data.v, spare from data.v) using leaf tags(7, 8)")
        if leaf_count > 1:
            tdSql.execute("create stable leaf2 (ts timestamp, extra int) tags(zone int) "
                          "base on align_inherited_names.parent virtual 1")
            tdSql.execute("create vtable input_v2 (t from data.v, spare from data.v) using leaf2 tags(9, 10)")
        tdSql.execute(f"insert into data values ({self.base + 15000}, 100)")
        tdSql.checkResultsByFunc(
            sql="select count(*) from table(time_align(table parent, true, 't:PREV:_a'))",
            func=lambda: list(tdSql.queryResult) == [(leaf_count,)],
            retry=60,
        )
        for raw in ("false", "true"):
            tdSql.error(f"select * from table(time_align(table parent, {raw}, 't:PREV:s'))",
                        expectedErrno=0x263C)
            tdSql.error(f"select * from table(time_align(table parent, {raw}, 't:PREV:_p'))",
                        expectedErrno=0x263C)
            tdSql.error(f"select * from table(time_align(table parent, {raw}, 't:PREV:_a;t:PREV:_a'))",
                        expectedErrno=0x263C)

    @pytest.mark.parametrize("leaf_count", [1, 2])
    def test_inherited_plain_select_prunes_unreferenced_sources(self, leaf_count):
        """Keep only the referenced source timestamps in a direct SELECT.

        A virtual table contributes temperature and heartbeat rows; only the
        temperature is named by the column list, so heartbeat rows must not
        extend the timeline in either output_raw mode.  Covers single and
        multiple leaves, detail rows and aggregates.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.5.0.0

        Labels: common,ci,integration,functional
        """
        self._prepare("align_inherited_select")
        tdSql.execute("create table temp_a (ts timestamp, v int)")
        tdSql.execute("create table pulse_a (ts timestamp, v int)")
        tdSql.execute("create stable parent_raw (ts timestamp, temperature int, heartbeat int) "
                      "tags(site int) virtual 1")
        tdSql.execute("create stable leaf_raw (ts timestamp, auxiliary int) tags(zone int) "
                      "base on align_inherited_select.parent_raw virtual 1")
        tdSql.execute("create vtable input_raw (temperature from temp_a.v, heartbeat from pulse_a.v) "
                      "using leaf_raw tags(1, 2)")
        tdSql.execute(f"insert into temp_a values ({self.base + 15000}, 100)")
        tdSql.execute(f"insert into pulse_a values ({self.base + 12000}, 1) ({self.base + 16000}, 2)")
        if leaf_count > 1:
            tdSql.execute("create table temp_b (ts timestamp, v int)")
            tdSql.execute("create table pulse_b (ts timestamp, v int)")
            tdSql.execute("create stable leaf_raw2 (ts timestamp, auxiliary int) tags(zone int) "
                          "base on align_inherited_select.parent_raw virtual 1")
            tdSql.execute("create vtable input_raw2 (temperature from temp_b.v, heartbeat from pulse_b.v) "
                          "using leaf_raw2 tags(9, 10)")
            tdSql.execute(f"insert into temp_b values ({self.base + 14000}, 200)")
            tdSql.execute(f"insert into pulse_b values ({self.base + 12000}, 3) ({self.base + 16000}, 4)")
        expected_detail = [(self.base + 15000, 100)]
        expected_agg = [(1, 100)]
        if leaf_count > 1:
            expected_detail = [(self.base + 14000, 200), (self.base + 15000, 100)]
            expected_agg = [(2, 300)]
        for raw in ("false", "true"):
            source = f"table(time_align(table parent_raw, {raw}, 'temperature:PREV:_p'))"
            tdSql.checkResultsByFunc(
                sql=f"select cast(ts as bigint) as sample_ts, temperature_p from {source} "
                    "order by sample_ts, temperature_p",
                func=lambda expected=expected_detail: list(tdSql.queryResult) == expected,
                retry=60,
            )
            tdSql.checkResultsByFunc(
                sql=f"select count(*), sum(temperature_p) from {source}",
                func=lambda expected=expected_agg: list(tdSql.queryResult) == expected,
                retry=60,
            )

    @pytest.mark.parametrize("leaf_count", [1, 2])
    def test_inherited_select_star_keeps_parent_tag(self, leaf_count):
        """Keep the inherited parent tag in SELECT * for single and multiple leaves.

        The expanded parent virtual table exposes the same schema with its
        primary timestamp and parent tag regardless of how many leaf tables
        are currently visible, and the tag remains selectable and filterable.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.5.0.0

        Labels: common,ci,integration,functional
        """
        self._prepare("align_inherited_star")
        tdSql.execute("create table data (ts timestamp, v int)")
        tdSql.execute("create stable parent (ts timestamp, t int, spare int) tags(t_p int) virtual 1")
        tdSql.execute("create stable leaf (ts timestamp, extra int) tags(zone int) "
                      "base on align_inherited_star.parent virtual 1")
        tdSql.execute("create vtable input_v (t from data.v, spare from data.v) using leaf tags(7, 8)")
        if leaf_count > 1:
            tdSql.execute("create stable leaf2 (ts timestamp, extra int) tags(zone int) "
                          "base on align_inherited_star.parent virtual 1")
            tdSql.execute("create vtable input_v2 (t from data.v, spare from data.v) using leaf2 tags(9, 10)")
        tdSql.execute(f"insert into data values ({self.base + 15000}, 100)")
        tdSql.checkResultsByFunc(
            sql="select count(*) from table(time_align(table parent, true, 't:PREV:_a'))",
            func=lambda: list(tdSql.queryResult) == [(leaf_count,)],
            retry=60,
        )
        tdSql.query("select * from table(time_align(table parent, true, 't:PREV:_a')) order by t_p")
        names = [column[0].lower() for column in tdSql.cursor.description]
        assert names == ["ts", "t", "t_a", "t_p"], names
        expected_tags = [7] if leaf_count == 1 else [7, 9]
        assert tdSql.queryRows == len(expected_tags)
        for row, tag in enumerate(expected_tags):
            tdSql.checkData(row, 0, self.base + 15000)
            tdSql.checkData(row, 1, 100)
            tdSql.checkData(row, 2, 100)
            tdSql.checkData(row, 3, tag)
        target_tag = expected_tags[-1]
        tdSql.checkResultsByFunc(
            sql="select cast(ts as bigint), t_a, t_p from "
                f"table(time_align(table parent, true, 't:PREV:_a')) where t_p = {target_tag} order by ts",
            func=lambda expected=target_tag: list(tdSql.queryResult) == [(self.base + 15000, 100, expected)],
            retry=60,
        )

    @pytest.mark.parametrize("leaf_count", [1, 2])
    def test_inherited_default_star_rules_cover_data_columns(self, leaf_count):
        """Expand default and star TIME_ALIGN rules over the parent data columns.

        Omitting the column list, passing FALSE explicitly and passing an
        explicit '*:PREV:' must all succeed for an expanded parent virtual
        table.  Its primary timestamp and tags stay out of the implicit rule
        expansion while a non-empty suffix keeps the normal output order.

        Catalog:
            - Streams:Subquery:TimeAlign

        Since: v3.5.0.0

        Labels: common,ci,integration,functional
        """
        self._prepare("align_inherited_default_star")
        tdSql.execute("create table data_a (ts timestamp, v int)")
        tdSql.execute("insert into data_a values (" + str(self.base + 15000) + ", 100)")
        tdSql.execute("create stable parent_star (ts timestamp, reading int) tags(site int) virtual 1")
        tdSql.execute("create stable leaf_star_a (ts timestamp, extra int) tags(zone int) "
                      "base on align_inherited_default_star.parent_star virtual 1")
        tdSql.execute("create vtable input_a (reading from data_a.v) using leaf_star_a tags(1, 0)")
        if leaf_count > 1:
            tdSql.execute("create table data_b (ts timestamp, v int)")
            tdSql.execute("insert into data_b values (" + str(self.base + 14000) + ", 200)")
            tdSql.execute("create stable leaf_star_b (ts timestamp, extra int) tags(zone int) "
                          "base on align_inherited_default_star.parent_star virtual 1")
            tdSql.execute("create vtable input_b (reading from data_b.v) using leaf_star_b tags(9, 0)")
        expected_rows = [(self.base + 15000, 100)]
        if leaf_count > 1:
            expected_rows = [(self.base + 14000, 200), (self.base + 15000, 100)]
        forms = (
            "table(time_align(table parent_star))",
            "table(time_align(table parent_star, false))",
            "table(time_align(table parent_star, false, '*:PREV:'))",
        )
        for source in forms:
            tdSql.checkResultsByFunc(
                sql=f"select count(*) from {source}",
                func=lambda: list(tdSql.queryResult) == [(leaf_count,)],
                retry=60,
            )
            tdSql.checkResultsByFunc(
                sql=f"select cast(ts as bigint) as sample_ts, reading from {source} order by sample_ts",
                func=lambda expected=expected_rows: list(tdSql.queryResult) == expected,
                retry=60,
            )
        tdSql.query(f"select * from {forms[2]} order by ts")
        names = [column[0].lower() for column in tdSql.cursor.description]
        assert names == ["ts", "reading"], names
        assert tdSql.queryRows == leaf_count
        suffixed = "table(time_align(table parent_star, true, '*:PREV:_a'))"
        tdSql.query(f"select * from {suffixed} order by ts")
        names = [column[0].lower() for column in tdSql.cursor.description]
        assert names == ["ts", "reading", "reading_a", "site"], names
        assert tdSql.queryRows == leaf_count
        site_by_row = [1] if leaf_count == 1 else [9, 1]
        for row, (sample_ts, value) in enumerate(expected_rows):
            tdSql.checkData(row, 0, sample_ts)
            tdSql.checkData(row, 1, value)
            tdSql.checkData(row, 2, value)
            tdSql.checkData(row, 3, site_by_row[row])

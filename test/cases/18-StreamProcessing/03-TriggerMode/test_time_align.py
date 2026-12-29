# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
# SPDX-License-Identifier: AGPL-3.0-or-later

import glob
import gzip
import json
import os
import re
import runpy
import time

import pytest

from new_test_framework.utils import clusterComCheck, sc, tdDnodes, tdLog, tdSql, tdStream
from new_test_framework.utils.log_reader import LogReader


class TestTimeAlign:
    @classmethod
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdStream.ensureSnode(1)

    def setup_method(self):
        self.streams = []

    def teardown_method(self):
        for name in reversed(self.streams):
            tdSql.execute(f"drop stream if exists {name}")

    def _prepare(self, name, precision="ms", **db_options):
        self.db = f"ta_stream_{name}"
        ticks_per_second = {"ms": 1000, "us": 1000000, "ns": 1000000000}[precision]
        self.base = (int(time.time() // 60) - 1) * 60 * ticks_per_second
        tdSql.prepare(dbname=self.db, drop=True, vgroups=4, precision=precision, **db_options)
        tdSql.execute(f"use {self.db}")
        sources = {}
        for index in range(32):
            table = f"source_{index}"
            tdSql.execute(f"create table {table} (ts timestamp, v int)")
            tdSql.query(
                "select vgroup_id from information_schema.ins_tables "
                f"where db_name='{self.db}' and table_name='{table}'"
            )
            sources.setdefault(tdSql.queryResult[0][0], table)
            if len(sources) == 3:
                break
        assert len(sources) == 3, "need three distinct source vgroups"
        self.a, self.b, self.c = list(sources.values())
        tdSql.execute(
            "create vtable vt (ts timestamp, "
            f"a int from {self.a}.v, b int from {self.b}.v, c int from {self.c}.v)"
        )
        tdSql.execute("create table probe (ts timestamp, v int)")
        tdSql.execute(f"insert into probe values ({self.base}, 1)")
        return ticks_per_second

    def _create(self, name, rules, raw=False, predicate=None, source="vt", partition="", window="count_window(1)"):
        options = f"stream_options(pre_filter({predicate}))" if predicate else ""
        tdSql.execute(
            f"create stream {name} {window} "
            f"from table(time_align(table {source}, {str(raw).lower()}, '{rules}')) "
            f"{partition} {options} into {name}_out as "
            "select _twstart as ws, _twend as we, _twrownum as nr from probe"
        )
        self.streams.append(name)
        tdStream.checkStreamStatus(name)

    def _expect_windows(self, name, offsets):
        expected = [(self.base + offset, self.base + offset, 1) for offset in offsets]
        tdSql.checkResultsByFunc(
            sql=f"select cast(ws as bigint), cast(we as bigint), nr from {name}_out order by ws",
            func=lambda: list(tdSql.queryResult) == expected,
            retry=60,
        )

    def _align_batch_request_metrics(
            self, reader, stream_name, windows_per_group, require_full_request=False):
        tdSql.query(
            "select stream_id from information_schema.ins_streams "
            f"where db_name='{self.db}' and stream_name='{stream_name}'"
        )
        assert len(tdSql.queryResult) == 1
        stream_id = format(int(str(tdSql.queryResult[0][0]), 16), "x")
        field_pattern = re.compile(r"([a-zA-Z_][a-zA-Z0-9_]*)=([^\s]+)")
        requests = 0
        segments = 0
        selected = 0
        plan_fallbacks = 0
        span_fallbacks = 0
        window_counts = {}
        full_request_gids = set()
        deadline = time.monotonic() + 60
        while True:
            for line in reader.read().splitlines():
                if (f"STREAM:{stream_id}," not in line or
                        "record=time_align_request" not in line):
                    continue
                fields = dict(field_pattern.findall(line))
                if int(fields.get("code", "-1")) != 0:
                    continue
                requests += 1
                segments += int(fields.get("batch_segment_count", "0"))
                selected += int(fields.get("batch_selected_window_count", "0"))
                plan_fallbacks += int(fields.get("batch_fallback_plan", "0"))
                span_fallbacks += int(fields.get("batch_fallback_span", "0"))
                gid = int(fields["gid"])
                window_count = int(fields["window_count"])
                window_counts[gid] = window_counts.get(gid, 0) + window_count
                if (window_count == windows_per_group and
                        int(fields.get("batch_selected_window_count", "0")) == windows_per_group and
                        int(fields.get("batch_segment_count", "0")) == 1):
                    full_request_gids.add(gid)
            if (len(window_counts) == 2 and
                    all(count >= windows_per_group for count in window_counts.values()) and
                    (not require_full_request or len(full_request_gids) == 2)):
                break
            assert time.monotonic() < deadline, (
                f"{stream_name} request logs did not cover two groups with "
                f"{windows_per_group} windows each: {window_counts}; "
                f"full-request groups: {full_request_gids}"
            )
            time.sleep(0.2)
        return requests, segments, selected, plan_fallbacks, span_fallbacks

    def _calc_batch_reuse_sparse_gap(self):
        tdSql.execute("alter dnode 1 'streamTimeAlignCalcMaxWindows 64'")
        tdSql.execute("create table sparse_gap_ticks (ts timestamp, v int)")
        tdSql.execute("create table sparse_gap_dense (ts timestamp, v int)")
        tdSql.execute(
            "create vtable sparse_gap_vt (ts timestamp, "
            "tick int from sparse_gap_ticks.v, v int from sparse_gap_dense.v)"
        )
        start = self.base + 200000
        dense_offsets = [0, 60000, 61000, 62000] + list(range(62001, 121003))
        dense_count = len(dense_offsets)
        for batch_start in range(0, dense_count, 1000):
            tdSql.execute(
                "insert into sparse_gap_dense values " + " ".join(
                    f"({start + dense_offsets[index]}, 1)"
                    for index in range(batch_start, min(batch_start + 1000, dense_count))
                )
            )
        trigger_offsets = (0, 60000, 61000, 62000, 62001, 121001, 121002)
        tdSql.execute(
            "insert into sparse_gap_ticks values " + " ".join(
                f"({start + offset}, 1)" for offset in trigger_offsets
            )
        )
        reader = LogReader([
            os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.[0-9]*")
        ])
        name = "calc_batch_sparse_gap"
        tdSql.execute(
            f"create stream {name} count_window(1) "
            "from table(time_align(table sparse_gap_vt, false, 'tick:PREV:_p')) "
            "partition by tbname stream_options(fill_history|pre_filter(tick_p=1)) "
            f"into {name}_out (ws, v) as "
            "select _twstart as ws, sum(v_p) as v "
            "from table(time_align(table %%tbname, false, 'tick:PREV:_p;v:PREV:_p')) "
            "where ts >= _twstart and ts <= _twend"
        )
        self.streams.append(name)
        tdStream.checkStreamStatus(name)
        expected = [(start + offset, 1) for offset in trigger_offsets]
        tdSql.checkResultsByFunc(
            sql=f"select cast(ws as bigint), v from {name}_out order by ws",
            func=lambda: list(tdSql.queryResult) == expected,
            retry=60,
        )
        tdSql.query(
            "select stream_id from information_schema.ins_streams "
            f"where db_name='{self.db}' and stream_name='{name}'"
        )
        stream_id = format(int(str(tdSql.queryResult[0][0]), 16), "x")
        field_pattern = re.compile(r"([a-zA-Z_][a-zA-Z0-9_]*)=([^\s]+)")
        request = None
        deadline = time.monotonic() + 60
        while request is None:
            for line in reader.read().splitlines():
                if (f"STREAM:{stream_id}," not in line or
                        "record=time_align_request" not in line):
                    continue
                fields = dict(field_pattern.findall(line))
                if int(fields.get("code", "-1")) == 0 and int(fields["window_count"]) == 7:
                    request = fields
                    break
            if request is not None:
                break
            assert time.monotonic() < deadline, "sparse-gap request log did not arrive"
            time.sleep(0.2)
        assert int(request["batch_fallback_span"]) == 2, request
        assert int(request["batch_selected_window_count"]) == 7, request
        assert int(request["batch_segment_count"]) == 3, request
        # Point reads may include boundary PREV seeds in addition to the seven
        # trigger rows, but must not return the dense interval.
        assert int(request["source_rows"]) <= 30, (
            f"seven sparse point windows returned {request['source_rows']} rows "
            f"from {dense_count} dense calculation rows"
        )
        print("sparse triggers with dense calculation inputs ... [ passed ]")

    def _calc_batch_reuse_virtual_supertable(self):
        tdSql.execute("alter dnode 1 'streamTimeAlignCalcMaxWindows 64'")
        tdSql.execute("create table vstb_batch_left_a (ts timestamp, v int)")
        tdSql.execute("create table vstb_batch_left_b (ts timestamp, v int)")
        tdSql.execute("create table vstb_batch_right_a (ts timestamp, v int)")
        tdSql.execute("create table vstb_batch_right_b (ts timestamp, v int)")
        tdSql.execute(
            "insert into vstb_batch_left_a values "
            f"({self.base}, 7) ({self.base + 45000}, 7) ({self.base + 60000}, 7)"
        )
        tdSql.execute(
            "insert into vstb_batch_left_b values "
            f"({self.base}, 5) ({self.base + 15000}, 8) ({self.base + 30000}, 8) "
            f"({self.base + 75000}, 10)"
        )
        tdSql.execute(
            "insert into vstb_batch_right_a values "
            f"({self.base}, 70) ({self.base + 45000}, 70) ({self.base + 60000}, 70)"
        )
        tdSql.execute(
            "insert into vstb_batch_right_b values "
            f"({self.base}, 50) ({self.base + 15000}, 80) ({self.base + 30000}, 80) "
            f"({self.base + 75000}, 100)"
        )
        tdSql.execute(
            "create stable vstb_batch_children (ts timestamp, a int, b int) tags(g int) virtual 1"
        )
        tdSql.execute(
            "create vtable vstb_batch_child_l "
            "(vstb_batch_left_a.v, vstb_batch_left_b.v) using vstb_batch_children tags(1)"
        )
        tdSql.execute(
            "create vtable vstb_batch_child_r "
            "(vstb_batch_right_a.v, vstb_batch_right_b.v) using vstb_batch_children tags(1)"
        )
        expected = sorted(
            [("vstb_batch_child_l", self.base + offset, 15)
             for offset in (15000, 30000, 45000, 60000)] +
            [("vstb_batch_child_l", self.base, 12)] +
            [("vstb_batch_child_l", self.base + 75000, 17)] +
            [("vstb_batch_child_r", self.base + offset, 150)
             for offset in (15000, 30000, 45000, 60000)] +
            [("vstb_batch_child_r", self.base, 120)] +
            [("vstb_batch_child_r", self.base + 75000, 170)]
        )
        for enabled, suffix in ((0, "legacy"), (1, "batch")):
            tdSql.execute(f"alter dnode 1 'streamTimeAlignBatchExec {enabled}'")
            name = f"calc_batch_vstb_{suffix}"
            reader = LogReader([
                os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.[0-9]*")
            ])
            tdSql.execute(
                f"create stream {name} count_window(1) "
                "from table(time_align(table vstb_batch_children, false, 'a:PREV(70s):_a;b:PREV:_b')) "
                "partition by tbname stream_options(fill_history) "
                f"into {name}_out (ws, v) tags(origin_name varchar(64) as tbname) as "
                "select _twstart as ws, sum(a_a + b_b) as v "
                "from table(time_align(table %%tbname, false, 'a:PREV(70s):_a;b:PREV:_b')) "
                "where ts >= _twstart and ts <= _twend"
            )
            self.streams.append(name)
            tdStream.checkStreamStatus(name)
            tdSql.checkResultsByFunc(
                sql=f"select origin_name, cast(ws as bigint), v from {name}_out "
                    "order by origin_name, ws",
                func=lambda: list(tdSql.queryResult) == expected,
                retry=60,
            )
            if enabled:
                requests, segments, selected, plan_fallbacks, span_fallbacks = (
                    self._align_batch_request_metrics(
                        reader, name, len(expected) // 2, require_full_request=True
                    )
                )
                assert requests >= 2, f"expected two fixed-child requests, got {requests}"
                assert segments >= 2, (
                    "fixed tbname virtual supertable did not enter both batch segments"
                )
                assert selected == len(expected), (
                    f"fixed tbname virtual supertable selected {selected}, expected {len(expected)}"
                )
                assert plan_fallbacks == 0, (
                    f"fixed tbname virtual supertable fell back by plan {plan_fallbacks} times"
                )
                assert span_fallbacks == 0, (
                    "monotonic request split at the former 60-second boundary "
                    f"{span_fallbacks} times"
                )
        tdSql.execute("alter dnode 1 'streamTimeAlignBatchExec 1'")
        print("virtual supertable fixed-tbname calc batch reuse ... [ passed ]")

    def test_seed_without_history(self):
        """Seed the first trigger row from fixed-time historical predecessors.

        1. Use physical sources in distinct vgroups and insert history before creation.
        2. Trigger at the inclusive PREV duration boundary and one millisecond after it.
        3. Observe windows through a separate one-row probe table.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-17 OpenAI Created
        """
        self._prepare("seed")
        tdSql.execute(f"insert into {self.a} values ({self.base + 10000}, 7)")
        self._create("seed", "a:PREV(8s):_a;b:PREV:_a", predicate="a_a=7")
        tdSql.execute(f"insert into {self.b} values ({self.base + 18000}, 1) ({self.base + 18001}, 2)")
        self._expect_windows("seed", [18000])

    def test_flat_wide_string_seed(self):
        """Use the physical string width for a flat virtual trigger.

        Seed a 1200-byte value before stream creation. Select the first
        heartbeat using the full value and check the virtual super-table limit.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-22 OpenAI Created
        """
        self._prepare("wide_seed")
        tdSql.execute("create table strings (ts timestamp, v varchar(2048))")
        tdSql.execute(f"create vtable wide_sensor (ts timestamp, v varchar(4) from strings.v, b int from {self.b}.v)")
        tdSql.execute("create stable wide_parent (ts timestamp, v varchar(4)) tags(site int) virtual 1")
        tdSql.execute("create vtable narrow_child (v from strings.v) using wide_parent tags(1)")
        tdSql.execute(f"insert into strings values ({self.base + 1000}, '{'x' * 1200}')")
        tdSql.error("select v_p from table(time_align(table wide_parent, 'v:PREV:_p'))", 0x8000070B)
        self._create("wide_seed", "v:PREV:_p;b:PREV:_p", raw=True, source="wide_sensor",
                     predicate="length(v_p)=1200 and b is not null")
        tdSql.execute(f"insert into {self.b} values ({self.base + 2000}, 1)")
        self._expect_windows("wide_seed", [2000])

    def test_nanosecond_calendar_seed(self):
        """Retain a predecessor when its calendar expiry exceeds the nanosecond timestamp range.

        1. Store a value one day before the first trigger in a nanosecond database.
        2. Filter the trigger using that value with a 300-year calendar span.
        3. Check that a timestamp from another source emits exactly one window.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-22 OpenAI Created
        """
        second = self._prepare("calendar_seed", "ns")
        tdSql.execute(f"insert into {self.a} values ({self.base - 86400 * second}, 7)")
        self._create("calendar_seed", "a:PREV(300y):_a;b:PREV:_b", predicate="a_a=7")
        tdSql.execute(f"insert into {self.b} values ({self.base}, 1)")
        self._expect_windows("calendar_seed", [0])

    @pytest.mark.parametrize("cold", [True, False], ids=["seed", "live"])
    def test_long_fixed_nanosecond_range(self, cold):
        """Apply a fixed duration longer than the signed nanosecond tick range.

        1. Store the predecessor before or after creating the stream.
        2. Send heartbeats in 2200, at expiry and one tick after it.
        3. Check that the eligible rows and the final control row are emitted.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-22 OpenAI Created
        """
        name = "long_fixed_seed" if cold else "long_fixed_live"
        self._prepare(name, "ns", keep=100000)
        first = -2208988800000000000  # 1900-01-01 UTC
        heartbeat = 7258118400000000000  # 2200-01-01 UTC
        expiry = first + 110000 * 86400 * 10**9
        sample = f"insert into {self.a} values ({first}, 7)"
        if cold:
            tdSql.execute(sample)
        self._create(name, "a:PREV(110000d):_p;b:PREV:_p", raw=True,
                     predicate="a=7 or (a_p=7 and b=1) or b=2")
        query = f"select cast(ws as bigint) from {name}_out order by ws"
        expected = []
        if not cold:
            tdSql.execute(sample)
            expected.append((first,))
            tdSql.checkResultsByFunc(sql=query, func=lambda: list(tdSql.queryResult) == expected, retry=60)
        tdSql.execute(f"insert into {self.b} values ({heartbeat}, 1) ({expiry}, 1) ({expiry + 1}, 1) ({expiry + 2}, 2)")
        expected.extend([(heartbeat,), (expiry,), (expiry + 2,)])
        tdSql.checkResultsByFunc(sql=query, func=lambda: list(tdSql.queryResult) == expected, retry=60)

    def test_before_epoch_calendar_filter(self):
        """Expire a February 1969 predecessor at the inclusive March boundary in UTC.

        1. Store the last millisecond of February as the predecessor.
        2. Send heartbeats at the expiry, one millisecond later and at a control timestamp.
        3. Verify that only the boundary and the control pass the filter.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-22 OpenAI Created
        """
        self._prepare("before_epoch", keep=36500)
        first = -26438400001  # 1969-02-28 23:59:59.999 UTC
        expiry = -24019200001  # 1969-03-28 23:59:59.999 UTC
        tdSql.execute(f"insert into {self.a} values ({first}, 7)")
        name = "epoch_filter"
        tdSql.execute(
            f"create stream {name} count_window(1) "
            "from table(time_align(table vt, false, 'a:PREV(1n):_p;b:PREV:_p')) "
            "stream_options(config(timezone='UTC')|pre_filter((a_p=7 and b_p=1) or b_p=2)) "
            f"into {name}_out as select _twstart as ws, _twrownum as nr from probe"
        )
        self.streams.append(name)
        tdStream.checkStreamStatus(name)
        tdSql.execute(f"insert into {self.b} values ({expiry}, 1) ({expiry + 1}, 1) ({expiry + 2}, 2)")
        tdSql.checkResultsByFunc(
            sql=f"select cast(ws as bigint), nr from {name}_out order by ws",
            func=lambda: list(tdSql.queryResult) == [(expiry, 1), (expiry + 2, 1)],
            retry=60,
        )

    def test_calendar_dst_gap(self):
        """Keep a predecessor through a monthly expiry inside New York's spring gap.

        1. Store a February predecessor at 02:30:00.123 local time.
        2. Send heartbeats the next day and around the normalized March expiry.
        3. Check the inclusive boundary and a final control row.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-22 OpenAI Created
        """
        self._prepare("dst_gap", keep=3650)
        first = 1707550200123  # 2024-02-10 02:30:00.123 EST
        next_day = first + 86400000
        expiry = 1710055800123  # 2024-03-10 03:30:00.123 EDT
        tdSql.execute(f"insert into {self.a} values ({first}, 7)")
        tdSql.execute(
            "create stream dst_gap count_window(1) "
            "from table(time_align(table vt, false, 'a:PREV(1n):_p;b:PREV:_p')) "
            "stream_options(config(timezone='America/New_York')|pre_filter((a_p=7 and b_p=1) or b_p=2)) "
            "into dst_gap_out as select _twstart as ws, _twrownum as nr from probe"
        )
        self.streams.append("dst_gap")
        tdStream.checkStreamStatus("dst_gap")
        tdSql.execute(
            f"insert into {self.b} values ({next_day}, 1) ({expiry}, 1) ({expiry + 1}, 1) ({expiry + 2}, 2)"
        )
        tdSql.checkResultsByFunc(
            sql="select cast(ws as bigint), nr from dst_gap_out order by ws",
            func=lambda: list(tdSql.queryResult) == [(next_day, 1), (expiry, 1), (expiry + 2, 1)],
            retry=60,
        )

    def test_history_aliases_share_file_value(self):
        """Read two virtual columns bound to the same stored column during history replay.

        1. Bind two virtual columns to one physical value column.
        2. Flush a value before creating a stream with historical input.
        3. Require both column values in the filter and verify the output window.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-22 OpenAI Created
        """
        self._prepare("file_alias")
        tdSql.execute(
            f"create vtable alias_vt (ts timestamp, left_v int from {self.a}.v, right_v int from {self.a}.v)"
        )
        tdSql.execute(f"insert into {self.a} values ({self.base}, 42)")
        tdSql.execute(f"flush database {self.db}")
        name = "history_alias"
        tdSql.execute(
            f"create stream {name} count_window(1) "
            "from table(time_align(table alias_vt, false, 'left_v:PREV:_p;right_v:PREV:_p')) "
            f"stream_options(fill_history({self.base})|pre_filter(left_v_p=42 and right_v_p=42)) "
            f"into {name}_out as select _twstart as ws, _twend as we, _twrownum as nr from probe"
        )
        self.streams.append(name)
        tdStream.checkStreamStatus(name)
        self._expect_windows(name, [0])

    def test_alignment_filter_and_rowset(self):
        """Retain candidate updates before filtering and preserve the declared row set.

        1. A filtered raw row supplies PREV to a later row from another vgroup.
        2. Unconsumed alignment definitions still contribute timestamps.
        3. Raw output does not include timestamps from unselected columns.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-17 OpenAI Created
        """
        self._prepare("rowset")
        self._create("filtered", "a:PREV:_a;b:PREV:_b", raw=True, predicate="a_a=7 and b is not null")
        self._create("selected", "a:PREV:_a;b:PREV:_a")
        self._create("all_raw", "a:PREV:_a;b:PREV:_a", raw=True)
        tdSql.execute(f"insert into {self.a} values ({self.base + 10000}, 7)")
        tdSql.execute(f"insert into {self.b} values ({self.base + 15000}, 1)")
        tdSql.execute(f"insert into {self.c} values ({self.base + 16000}, 1)")
        self._expect_windows("filtered", [15000])
        self._expect_windows("selected", [10000, 15000])
        self._expect_windows("all_raw", [10000, 15000])

    @pytest.mark.parametrize("precision", ["ms", "us", "ns"])
    def test_duration_boundary_matrix(self, precision):
        """Evaluate duplicate PREV durations at the inclusive boundary and the next tick.

        1. Create short, long, and unbounded rules for the same temperature.
        2. Send timestamp-only rows at the boundary and one database tick beyond.
        3. Check exactly which rows retain only the longer rules.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-19 OpenAI Created
        """
        second = self._prepare(f"duration_{precision}", precision)
        rules = "a:PREV(2s):_short;a:PREV(4s):_long;a:PREV:_always;b:PREV:_tick"
        self._create("short_span", rules, predicate="a_short=100 and a_long=100")
        self._create("long_span", rules, predicate="a_short is null and a_long=100")
        self._create("unbounded_span", rules, predicate="a_long is null and a_always=100")
        tdSql.execute(f"insert into {self.a} values ({self.base}, 100)")
        times = [second, 2 * second, 2 * second + 1, 4 * second, 4 * second + 1]
        rows = " ".join(f"({self.base + t}, null)" for t in times)
        tdSql.execute(f"insert into {self.b} values {rows}")
        self._expect_windows("short_span", [0, second, 2 * second])
        self._expect_windows("long_span", [2 * second + 1, 4 * second])
        self._expect_windows("unbounded_span", [4 * second + 1])

    def test_trigger_type_matrix(self):
        """Check window boundaries over an aligned input containing a NULL heartbeat.

        1. Share an input among count, session, state, event, interval and sliding triggers.
        2. Send gaps on both sides of the session limit and data on an interval boundary.
        3. Compare closed windows and clock ticks with fixed expected timestamps.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-19 OpenAI Created
        """
        self._prepare("matrix")
        rules = "a:PREV:_aligned"
        for name, window in [
            ("matrix_count", "count_window(3)"),
            ("matrix_session", "session(ts, 1s)"),
            ("matrix_state", "state_window(a_aligned)"),
            ("matrix_event", "event_window(start with a_aligned=100 end with a_aligned=0)"),
            ("matrix_interval", "interval(10s)"),
        ]:
            self._create(name, rules, window=window)
        tdSql.execute(
            f"create stream matrix_sliding sliding(10s) from table(time_align(table vt, false, '{rules}')) "
            "into matrix_sliding_out as select _tcurrent_ts as tick, v from probe"
        )
        self.streams.append("matrix_sliding")
        tdStream.checkStreamStatus("matrix_sliding")
        data = [(0, 100), (1000, "null"), (2000, 100), (7000, 0), (9000, 0), (20000, 100), (21500, 0)]
        rows = " ".join(f"({self.base+t}, {val})" for t, val in data)
        tdSql.execute(f"insert into {self.a} values {rows}")
        # Inspect the closed windows starting in the first ten seconds. Later open windows
        # are deliberately left to the engine until another row supplies their closing boundary.
        for name, windows in [
            ("matrix_count", [(0, 2000, 3), (7000, 20000, 3)]),
            ("matrix_session", [(0, 2000, 3), (7000, 7000, 1), (9000, 9000, 1)]),
            ("matrix_state", [(0, 2000, 3), (7000, 9000, 2)]),
            ("matrix_event", [(0, 7000, 4)]),
            ("matrix_interval", [(0, 10000, 5)]),
        ]:
            expected = [(self.base + start, self.base + end, n) for start, end, n in windows]
            tdSql.checkResultsByFunc(
                sql=(f"select cast(ws as bigint), cast(we as bigint), nr from {name}_out "
                     f"where ws >= {self.base} and ws < {self.base + 10000} order by ws"),
                func=lambda: list(tdSql.queryResult) == expected,
                retry=60,
            )
        tdSql.checkResultsByFunc(
            sql=(f"select cast(tick as bigint) from matrix_sliding_out "
                 f"where tick between {self.base+10000} and {self.base+20000} order by tick"),
            func=lambda: list(tdSql.queryResult) == [(self.base + 10000,), (self.base + 20000,)],
            retry=60,
        )

    def test_independent_virtual_children(self):
        """Keep PREV candidates separate for children in the same trigger group.

        1. Two virtual children have historical values 7 and 70.
        2. Both children receive a timestamp from a shared source and share a tag.
        3. Only the child aligned to 7 passes the filter and emits a window.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-17 OpenAI Created
        """
        self._prepare("children")
        tdSql.execute("create stable children (ts timestamp, a int, b int) tags(g int) virtual 1")
        tdSql.execute(f"create vtable child1 ({self.a}.v, {self.b}.v) using children tags(1)")
        tdSql.execute(f"create vtable child2 ({self.c}.v, {self.b}.v) using children tags(1)")
        tdSql.execute(f"insert into {self.a} values ({self.base + 10000}, 7)")
        tdSql.execute(f"insert into {self.c} values ({self.base + 10000}, 70)")
        self._create("children", "a:PREV:_a;b:PREV:_a", predicate="a_a=7",
                     source="children", partition="partition by g", window="session(ts, 1s)")
        tdSql.execute(f"insert into {self.b} values ({self.base + 18000}, 1) ({self.base + 20000}, 2)")
        self._expect_windows("children", [18000])

    def test_pending_shared_source_after_child_rebind(self):
        """Keep pending source rows for the sibling that still uses the old binding.

        Two children share a session group, a value source and a heartbeat.
        East accepts a raw value of 17 while west switches to a source holding
        30. Later heartbeats exercise both bindings on the original task.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-19 OpenAI Created
        """
        self._prepare("pending_shared_rebind")
        tdSql.execute("create table east_marker (ts timestamp, v int)")
        tdSql.execute(f"insert into east_marker values ({self.base}, 2)")
        tdSql.execute("create stable meters (ts timestamp, a int, pulse int, marker int) tags(g int) virtual 1")
        tdSql.execute(f"create vtable west ({self.a}.v, {self.b}.v, {self.c}.v) using meters tags(1)")
        tdSql.execute(f"create vtable east ({self.a}.v, {self.b}.v, east_marker.v) using meters tags(1)")
        tdSql.execute(f"insert into {self.a} values ({self.base}, 10)")
        tdSql.execute(f"insert into {self.c} values ({self.base}, 30)")
        self._create(
            "sibling_input", "a:PREV:_p;marker:PREV:_p;pulse:PREV:_p", raw=True,
            predicate="(a=17 and marker_p=2) or (pulse is not null and pulse=a_p)",
            source="meters", partition="partition by g", window="session(ts, 1s)",
        )
        task_query = (
            "select task_id from information_schema.ins_stream_tasks "
            "where stream_name='sibling_input' and type='Trigger' and status='Running'"
        )
        tdSql.query(task_query)
        initial = list(tdSql.queryResult)
        assert len(initial) == 1
        tdSql.execute(f"insert into {self.a} values ({self.base + 1000}, 17)")
        tdSql.execute(f"insert into {self.b} values ({self.base + 2000}, -1)")
        tdSql.execute(f"alter vtable west alter column a set {self.c}.v")
        tdSql.execute(
            f"insert into {self.b} values ({self.base + 21000}, 17) ({self.base + 24000}, 30) "
            f"({self.base + 27000}, 99) ({self.base + 31000}, 17) ({self.base + 41000}, 30)"
        )
        self._expect_windows("sibling_input", [1000, 21000, 24000, 31000])
        tdSql.query(task_query)
        assert list(tdSql.queryResult) == initial

    def test_explicit_calc_alignment(self):
        """Use independent TIME_ALIGN rules in the trigger and calculation query.

        1. Trigger with PREV 8s at a row nine seconds after the historical value.
        2. Calculate through %%tbname with an explicit PREV 20s rule.
        3. Verify the calculation reads 7 under its own alignment duration.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-17 OpenAI Created
        """
        self._prepare("calc")
        tdSql.execute(f"insert into {self.a} values ({self.base + 10000}, 7)")
        tdSql.execute(
            "create stream explicit_calc count_window(1) "
            "from table(time_align(table vt, false, 'a:PREV(8s):_a;b:PREV:_a')) "
            "partition by tbname into calc_out (ws, v) as "
            "select ts as ws, a_a as v "
            "from table(time_align(table %%tbname, false, 'a:PREV(20s):_a;b:PREV:_a')) "
            "where ts=_twstart"
        )
        self.streams.append("explicit_calc")
        tdStream.checkStreamStatus("explicit_calc")
        tdSql.execute(f"insert into {self.b} values ({self.base + 19000}, 1)")
        tdSql.checkResultsByFunc(
            sql="select cast(ws as bigint), v from calc_out",
            func=lambda: list(tdSql.queryResult) == [(self.base + 19000, 7)],
            retry=60,
        )

    def _create_period(self, name, raw=False, ignore=True, source="vt"):
        options = "stream_options(ignore_nodata_trigger)" if ignore else ""
        tdSql.execute(
            f"create stream {name} period(5s) "
            f"from table(time_align(table {source}, {str(raw).lower()}, 'a:PREV:_a')) "
            f"{options} into {name}_out nodelay_create_subtable as "
            "select cast(_tlocaltime / 1000000 as timestamp) ts, 1 as n from probe"
        )
        self.streams.append(name)
        tdStream.checkStreamStatus(name)

    def _period_count(self, name):
        tdSql.query(f"select count(*) from {name}_out")
        return tdSql.queryResult[0][0]

    def _wait_period_ticks(self):
        # Observe actual scheduler output beyond two boundaries; elapsed time alone
        # does not establish that input collection and dispatch have run.
        target = (int(time.time()) // 5 + 3) * 5000
        tdSql.checkResultsByFunc(
            sql="select max(cast(ts as bigint)) from ticks_out",
            func=lambda: bool(tdSql.queryResult) and tdSql.queryResult[0][0] is not None
                         and tdSql.queryResult[0][0] >= target,
            retry=40,
        )

    def _period_patch_counts(self):
        tdSql.query(
            "select stream_id from information_schema.ins_streams "
            f"where db_name='{self.db}' and stream_name in ('selected_p','raw_p')"
        )
        ids = {str(row[0]).lower().removeprefix("0x").lstrip("0") for row in tdSql.queryResult}
        counts = dict.fromkeys(ids, 0)
        for path in glob.glob(os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.*")):
            with open(path, encoding="utf-8", errors="replace") as log_file:
                for line in log_file:
                    if "finished virtual table patch" in line:
                        match = re.search(r"STREAM:([0-9a-f]+)", line)
                        if match and match.group(1).lstrip("0") in counts:
                            counts[match.group(1).lstrip("0")] += 1
        return counts

    def test_period_selected_sources(self):
        """PERIOD uses participating source rows without computing PREV values.

        1. Exclude unrelated sources regardless of raw output.
        2. Count a NULL aligned column and a sibling-column write on the same table.
        3. Preserve empty scheduling, reject PRE_FILTER, and switch source bindings.
        4. Restart without replaying historical rows into new PERIOD input flags.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-17 OpenAI Created
        """
        self._prepare("period")
        tdSql.execute("create table pair (ts timestamp, a int, b int)")
        tdSql.execute("create vtable pair_vt (ts timestamp, a int from pair.a, b int from pair.b)")
        tdSql.execute("create table clock_input (ts timestamp, v int)")
        tdSql.execute("create vtable clock_vt (ts timestamp, a int from clock_input.v)")
        self._create_period("selected_p")
        self._create_period("raw_p", raw=True)
        self._create_period("ticks", ignore=False, source="clock_vt")
        self._create_period("pair_p", source="pair_vt")
        tdSql.execute("insert into clock_input values (now, 1)")
        for predicate in ("1=1", "a_a=7", "ts>0"):
            tdSql.error(
                "create stream rejected period(5s) "
                "from table(time_align(table vt, 'a:PREV:_a')) "
                f"stream_options(pre_filter({predicate})) into rejected_out as "
                "select cast(_tlocaltime / 1000000 as timestamp) ts from probe"
            )

        tdSql.execute(f"insert into {self.c} values ({self.base + 10000}, 1)")
        self._wait_period_ticks()
        assert self._period_count("selected_p") == 0
        assert self._period_count("raw_p") == 0
        assert self._period_count("pair_p") == 0

        tdSql.execute(f"insert into {self.a} values ({self.base + 11000}, NULL)")
        tdSql.execute(f"insert into pair(ts,b) values ({self.base + 12000}, 1)")
        self._wait_period_ticks()
        assert self._period_count("selected_p") == 1
        assert self._period_count("raw_p") == 1
        assert self._period_count("pair_p") == 1

        before = self._period_patch_counts()
        assert len(before) == 2
        tdSql.execute(f"alter vtable vt alter column a set {self.c}.v")
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            after = self._period_patch_counts()
            if all(after.get(key, 0) > count for key, count in before.items()):
                break
            time.sleep(0.2)
        else:
            raise AssertionError("PERIOD source binding patch did not finish")
        tdSql.execute(f"insert into {self.a} values ({self.base + 13000}, 7)")
        self._wait_period_ticks()
        assert self._period_count("selected_p") == 1
        tdSql.execute(f"insert into {self.c} values ({self.base + 14000}, 70)")
        self._wait_period_ticks()
        assert self._period_count("selected_p") == 2

        before_restart = {name: self._period_count(name) for name in ("selected_p", "raw_p", "pair_p")}
        sc.dnodeStop(1)
        sc.dnodeStart(1)
        clusterComCheck.checkDnodes(1)
        for name in self.streams:
            tdStream.checkStreamStatus(name)
        tdSql.execute("insert into clock_input values (now, 2)")
        self._wait_period_ticks()
        for name, count in before_restart.items():
            assert self._period_count(name) == count, f"{name} replayed historical input after restart"

    def test_nested_realtime_seed(self):
        """Use a historical predecessor when the first nested count window opens.

        1. Insert a predecessor before starting an interval with a count-window leaf.
        2. Insert two rows from another source without supplying a new predecessor.
        3. Read the leaf bounds and row count from the result table.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-19 OpenAI Created
        """
        self._prepare("nested_seed")
        tdSql.execute(f"insert into {self.a} values ({self.base + 1000}, 7)")
        window = "window (interval(1m) sliding(1m) as outer_win, count_window(2,2))"
        self._create("nested_seed", "a:PREV:_a;b:PREV:_b", predicate="a_a=7", window=window)
        self._create("nested_control", "b:PREV:_b", window=window)
        tdSql.execute(f"insert into {self.b} values ({self.base + 10000}, 10) ({self.base + 20000}, 20)")
        # Both streams see the same heartbeat beyond the parent window boundary.
        tdSql.execute(f"insert into {self.b} values ({self.base + 61000}, 30)")
        expected = [(self.base + 10000, self.base + 20000, 2)]
        for stream in ("nested_control", "nested_seed"):
            tdSql.checkResultsByFunc(
                sql=(f"select cast(ws as bigint), cast(we as bigint), nr from {stream}_out "
                     f"where ws < {self.base + 60000} order by ws"),
                func=lambda: list(tdSql.queryResult) == expected,
                retry=30,
            )

    def test_delete_without_recalc_keeps_open_count(self):
        """Preserve consumed rows in an open count window when delete recalculation is off.

        1. Feed three samples to plain and aligned streams sharing the same virtual table.
        2. Wait for both overlapping count windows to emit their first result.
        3. Delete one counted sample and verify the next input closes both windows.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-19 OpenAI Created
        """
        self._prepare("count_delete_off")
        tdSql.execute(
            "create stream plain_count count_window(3, 1) from vt "
            "stream_options(pre_filter(a>0)) into plain_count_out as "
            "select _twstart as ws, _twend as we, _twrownum as nr from probe"
        )
        self.streams.append("plain_count")
        tdStream.checkStreamStatus("plain_count")
        self._create("aligned_count", "a:PREV:_a", predicate="a_a>0", window="count_window(3, 1)")
        tdSql.execute(f"insert into {self.a} values ({self.base}, 1) "
                      f"({self.base + 1000}, 2) ({self.base + 2000}, 3)")

        def check_windows(expected):
            for name in ("plain_count", "aligned_count"):
                tdSql.checkResultsByFunc(
                    sql=f"select cast(ws as bigint), cast(we as bigint), nr from {name}_out order by ws",
                    func=lambda: list(tdSql.queryResult) == expected,
                    retry=30,
                )

        first = (self.base, self.base + 2000, 3)
        check_windows([first])
        tdSql.execute(f"delete from {self.a} where ts={self.base + 2000}")
        tdSql.query(f"select count(*) from {self.a}")
        tdSql.checkData(0, 0, 2)
        tdSql.execute(f"insert into {self.a} values ({self.base + 3000}, 4)")
        check_windows([first, (self.base + 1000, self.base + 3000, 3)])

    def test_history_seed_before_start(self):
        """Use an earlier temperature to evaluate heartbeats inside the history range.

        1. Insert a temperature before the start and two heartbeats after it.
        2. Run each history scheduling mode over the same input and filter.
        3. Check that only the heartbeat inside the PREV duration qualifies.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-19 OpenAI Created
        """
        self._prepare("history_seed")
        tdSql.execute(f"insert into {self.a} values ({self.base}, 7)")
        tdSql.execute(f"insert into {self.b} values ({self.base + 8000}, 1) ({self.base + 8001}, 2)")
        for name, option in (("history_seed", "fill_history"), ("history_first_seed", "fill_history_first")):
            tdSql.execute(
                f"create stream {name} count_window(1) from "
                "table(time_align(table vt, false, 'a:PREV(8s):_p;b:PREV:_p')) "
                f"stream_options({option}({self.base + 1000})|pre_filter(a_p=7)) "
                f"into {name}_out as select _twstart as ws, _twend as we, _twrownum as nr from probe"
            )
            self.streams.append(name)
            tdStream.checkStreamStatus(name)
            self._expect_windows(name, [8000])

    def test_history_after_source_overwrite(self):
        """Read corrected heartbeats through ordinary and aligned streams.

        1. Flush an old predecessor and heartbeat, then overwrite both timestamps.
        2. Backfill the physical table, its virtual table, and its aligned virtual table from the same start.
        3. Change the temperature between heartbeats and check the carried value.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-22 OpenAI Created
        """
        self._prepare("history_overwrite")
        tdSql.execute(f"insert into {self.a} values ({self.base}, 70)")
        tdSql.execute(f"insert into {self.b} values ({self.base + 1000}, 10)")
        tdSql.execute(f"flush database {self.db}")
        tdSql.execute(f"insert into {self.a} values ({self.base}, 7) ({self.base + 2000}, 9)")
        tdSql.execute(f"insert into {self.b} values ({self.base + 1000}, 1) ({self.base + 3000}, 2)")

        for name, source, predicate in (
            ("ordinary_history", self.b, "v=1 or v=2"),
            ("virtual_history", "vt", "b in (1, 2)"),
            ("aligned_history", "table(time_align(table vt, true, 'a:PREV:_p;b:PREV:_raw_b'))",
             "(b=1 and a_p=7) or (b=2 and a_p=9)"),
        ):
            tdSql.execute(
                f"create stream {name} count_window(1) from {source} "
                f"stream_options(fill_history_first({self.base + 1})|pre_filter({predicate})) "
                f"into {name}_out as select _twstart as ws, _twend as we, _twrownum as nr from probe"
            )
            self.streams.append(name)
            tdStream.checkStreamStatus(name)
            self._expect_windows(name, [1000, 3000])

    def test_direct_child_default_rules(self):
        """Carry a VARCHAR value on a directly selected virtual child with default rules.

        1. Two children have distinct labels and share a heartbeat source.
        2. Keep the selected child's full variable-length label across two input batches.
        3. Replace its label with an empty string and check the earlier value stops matching.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-19 OpenAI Created
        """
        self._prepare("direct_child")
        tdSql.execute("create table labels (ts timestamp, v varchar(120))")
        tdSql.execute("create table other_labels (ts timestamp, v varchar(120))")
        tdSql.execute("create stable meters (ts timestamp, label varchar(120), beat int) tags(g int) virtual 1")
        tdSql.execute(f"create vtable selected_meter (labels.v, {self.a}.v) using meters tags(1)")
        tdSql.execute(f"create vtable other_meter (other_labels.v, {self.a}.v) using meters tags(1)")
        label = "temperature-reading-" * 5
        tdSql.execute(f"insert into labels values ({self.base}, '{label}')")
        tdSql.execute(f"insert into other_labels values ({self.base}, 'other')")
        for name, predicate in (("full_label", f"label='{label}'"), ("empty_label", "label=''")):
            tdSql.execute(
                f"create stream {name} count_window(1) from table(time_align(table selected_meter)) "
                f"stream_options(pre_filter({predicate})) into {name}_out as "
                "select _twstart as ws, _twend as we, _twrownum as nr from probe"
            )
            self.streams.append(name)
            tdStream.checkStreamStatus(name)
        tdSql.execute(f"insert into {self.a} values ({self.base + 1000}, 1)")
        self._expect_windows("full_label", [1000])
        tdSql.execute(f"insert into other_labels values ({self.base + 2000}, '{label}')")
        tdSql.execute(f"insert into {self.a} values ({self.base + 3000}, 2)")
        self._expect_windows("full_label", [1000, 3000])
        tdSql.execute(f"insert into labels values ({self.base + 4000}, '')")
        self._expect_windows("empty_label", [4000])
        tdSql.execute(f"insert into {self.a} values ({self.base + 5000}, 3)")
        self._expect_windows("empty_label", [4000, 5000])
        self._expect_windows("full_label", [1000, 3000])

    def test_decimal_candidates_across_heartbeats(self):
        """Carry both decimal widths across NULL inputs and expire only the short rule.

        1. Start with an empty source and read a heartbeat before and after an all-NULL row.
        2. Carry one negative decimal and a 128-bit decimal to the inclusive duration boundary.
        3. Expire the short rule, then replace only the narrow decimal and check the wide value.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-19 OpenAI Created
        """
        self._prepare("decimal_candidates")
        tdSql.execute("create table amounts (ts timestamp, price decimal(12,2), total decimal(38,4))")
        tdSql.execute(
            "create vtable balances (ts timestamp, price decimal(12,2) from amounts.price, "
            f"total decimal(38,4) from amounts.total, beat int from {self.b}.v)"
        )
        wide = "cast('1234567890123456789012345678.1234' as decimal(38,4))"
        negative = "cast('-1234.56' as decimal(12,2))"
        replacement = "cast('87.65' as decimal(12,2))"
        rules = "price:PREV(2s):_short;price:PREV:_carry;total:PREV:_carry;beat:PREV:_p"
        predicate = (
            "(beat in (1,2) and price_short is null and price_carry is null and total_carry is null) or "
            f"(beat=3 and price_short={negative} and price_carry={negative} and total_carry={wide}) or "
            f"(beat=4 and price_short is null and price_carry={negative} and total_carry={wide}) or "
            f"(beat=5 and price_short={replacement} and price_carry={replacement} and total_carry={wide})"
        )
        self._create("decimal_candidates", rules, raw=True, source="balances", predicate=predicate)
        offsets = []

        def heartbeat(offset):
            tdSql.execute(f"insert into {self.b} values ({self.base + offset}, {len(offsets) + 1})")
            offsets.append(offset)
            self._expect_windows("decimal_candidates", offsets)

        heartbeat(0)
        tdSql.execute(f"insert into amounts values ({self.base + 1000}, NULL, NULL)")
        heartbeat(2000)
        tdSql.execute(f"insert into amounts values ({self.base + 3000}, -1234.56, 1234567890123456789012345678.1234)")
        heartbeat(5000)
        heartbeat(5001)
        tdSql.execute(f"insert into amounts values ({self.base + 6000}, 87.65, NULL)")
        heartbeat(7000)

    @pytest.mark.parametrize("kind", [
        "normal", "random", "random_tbname", "random_json", "random_nested", "random_nested_tbname",
        "sysdate", "sysdate_rand", "sleep",
    ])
    def test_registered_partition_inputs(self, kind):
        """Keep the registered key while its physical tag inputs are unchanged.

        Read a referenced tag on a normal virtual table, or group a virtual
        child by a random expression of a NULL tag. Check repeated outputs.
        With a table-name key, change the sign of a sibling input to ABS and
        check the random key again. Repeat with RAND and ABS in a single sum,
        then change the magnitude of the ABS input. Also check two RAND calls in
        one table-name partition and a seed change. For JSON, change a sibling
        member while the seed stays absent, then set the seed and check the trigger.
        Check that a clock in the same partition item keeps its registered value
        when only the sign of the ABS input changes, both alone and with RAND.
        Repeat the sign and magnitude changes with SLEEP over a NULL tag.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7196454532

        History:
            - 2026-12-05 OpenAI Created
        """
        self._prepare(f"registered_{kind}")
        if kind == "random_json":
            source_schema, source_values = "j json", """'{"other":1}'"""
        else:
            source_schema = "code int, peer int"
            source_values = "100, -1" if kind == "normal" else "NULL, -1"
        tdSql.execute(f"create stable sources (ts timestamp, val int) tags({source_schema})")
        tdSql.execute(f"create table src0 using sources tags({source_values})")
        tdSql.execute(f"insert into src0 values ({self.base}, 1)")
        if kind == "normal":
            tdSql.execute("create vtable v_ref (ts timestamp, val int from src0.val) "
                          "tags(rcode int from src0.code)")
            table, partition, datatype, key_slot = "v_ref", "rcode", "int", 1
        else:
            if kind == "random_json":
                schema, refs = "j json", "j from src0.j"
                partition = "rand(cast(j->'seed' as int))"
            else:
                schema, refs = "seed_tag int, peer int", "seed_tag from src0.code, peer from src0.peer"
                partition = "rand(seed_tag)"
            tdSql.execute(f"create stable meters (ts timestamp, val int) tags({schema}) virtual 1")
            tdSql.execute(f"create vtable v_ref (val from src0.val) using meters tags({refs})")
            table, datatype, key_slot = "meters", "double", 1
            if kind == "random_tbname":
                partition, key_slot = "tbname, rand(seed_tag), abs(peer)", 2
            elif kind == "random_nested":
                partition = "rand(seed_tag) + abs(peer)"
            elif kind == "random_nested_tbname":
                partition = "tbname, 2 * rand(seed_tag) + abs(peer) + rand(cast(seed_tag as bigint))"
                key_slot = 2
            elif kind == "sysdate":
                partition = "cast(sysdate(3) as bigint) + abs(peer)"
            elif kind == "sleep":
                partition = "sleep(seed_tag) + abs(peer)"
            elif kind == "sysdate_rand":
                partition, key_slot = "tbname, rand(seed_tag) + cast(sysdate(3) as bigint) + abs(peer)", 2
        logs = LogReader([os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.[0-9]*")])
        tdSql.execute(
            f"create stream registered period(2s) from table(time_align(table {table}, true, 'val:PREV:_p')) "
            f"partition by {partition} into registered_out tags(group_key {datatype} as %%{key_slot}) "
            "as select cast(_tlocaltime / 1000000 as timestamp) as ts, v from probe"
        )
        self.streams.append("registered")
        tdStream.checkStreamStatus("registered")
        tdSql.execute(f"insert into src0 values ({self.base + 1000}, 2)")
        tdSql.query("select stream_id from information_schema.ins_streams "
                    f"where db_name='{self.db}' and stream_name='registered'")
        stream_id = tdSql.queryResult[0][0]
        tdSql.checkResultsByFunc(
            sql="select group_key, count(*) from registered_out partition by group_key",
            func=lambda: len(tdSql.queryResult) == 1 and tdSql.queryResult[0][1] >= 2, retry=35,
        )
        group = tdSql.queryResult[0][0]
        if kind == "normal":
            assert group == 100
        elif kind == "sleep":
            assert group == 1
        elif kind in ("sysdate", "sysdate_rand"):
            assert group is not None and self.base <= group <= int(time.time() * 1000) + 2
        elif kind == "random_nested":
            assert group is not None and 1 <= group < 2
        elif kind == "random_nested_tbname":
            assert group is not None and 1 <= group < 4
        else:
            assert group is not None and 0 <= group < 1

        changed = rf"TYPE: Trigger, .*STREAM:{stream_id}, .*Stream vtable partition tag changed"
        assert not re.search(changed, logs.read()), "unchanged tag inputs invalidated the registered group"
        if kind in (
            "random_tbname", "random_json", "random_nested", "random_nested_tbname", "sysdate", "sysdate_rand", "sleep"
        ):
            if kind == "random_json":
                tdSql.execute("""alter table src0 set tag j = '{"other":2}'""")
                tdSql.query("select cast(j->'seed' as int) from src0 limit 1")
                assert len(tdSql.queryResult) == 1 and tdSql.queryResult[0][0] is None
            else:
                tdSql.execute("alter table src0 set tag peer = 1")
            before = int(time.time() * 1000)
            tdSql.checkResultsByFunc(
                sql=f"select group_key, count(*) from registered_out where ts > {before} partition by group_key",
                func=lambda: len(tdSql.queryResult) == 1 and tdSql.queryResult[0][0] == group
                and tdSql.queryResult[0][1] >= 2, retry=20,
            )
            assert not re.search(changed, logs.read()), "an unchanged partition key invalidated the group"
        if kind == "random_json":
            tdSql.execute("""alter table src0 set tag j = '{"other":2,"seed":200}'""")
            tdSql.query("select cast(j->'seed' as int) from src0 limit 1")
            assert len(tdSql.queryResult) == 1 and tdSql.queryResult[0][0] is not None
        elif kind in ("random_nested", "sysdate", "sysdate_rand", "sleep"):
            tdSql.execute("alter table src0 set tag peer = 2")
        else:
            tdSql.execute("alter table src0 set tag code = 200")
        tdSql.execute(f"insert into src0 values ({self.base + 2000}, 3)")
        deadline = time.monotonic() + 45
        while not re.search(changed, logs.read()):
            assert time.monotonic() < deadline, f"stream did not report the changed input to {partition}"
            time.sleep(0.2)

    @pytest.mark.parametrize("kind", [
        "rollup", "rollup_null", "rollup_all_null", "rollup_wal_null", "json", "json_tbname",
    ])
    def test_referenced_grouping_tags(self, kind):
        """Group an aligned trigger by referenced, literal and NULL tags.

        Check that a NULL path skips a child even when its reading source is gone,
        and changing its path to a valid value reaches the trigger. Repeat for
        a child created after startup, once the same Reader reaches a later CREATE on its WAL.
        For JSON keys, verify consecutive periods after an unrelated member changes.
        Change the grouping key and check the trigger error. For previously valid
        keys, also check stale output and the diagnostic after dropping the source.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7196454532

        History:
            - 2026-12-04 OpenAI Created
        """
        # Ignore the first character when routing the two late children to the same WAL.
        self._prepare(f"group_{kind}", table_prefix=1 if kind == "rollup_wal_null" else 0)
        rollup = kind.startswith("rollup")
        if rollup:
            column, datatype = "path", "varchar(32)"
            tags = ["'north.east'", "'south'", "NULL", "'west'"]
            grouping = "rollup by path"
            expected = {"north", "north.east", "south", "west"}
            stale_key = "north.east"
            if kind == "rollup_all_null":
                tags = ["NULL"]
                expected = set()
        else:
            column, datatype = "j", "json"
            tags = ["'{\"k\":\"east\"}'", "'{\"k\":\"north\"}'", "NULL", "'{\"k\":\"west\"}'"]
            key_expr = "cast(j->'k' as varchar(20))"
            if kind == "json_tbname":
                key_expr = f"cast(case when tbname = 'meter_0' then {key_expr} else tbname end as varchar(32))"
            grouping = f"partition by {key_expr}"

        tdSql.execute(f"create stable locations (ts timestamp, v int) tags({column} {datatype})")
        tdSql.execute(f"create stable meters (ts timestamp, reading int) tags({column} {datatype}) virtual 1")
        for i, tag in enumerate(tags):
            tdSql.execute(f"create table location_{i} using locations tags({tag})")
            binding = f"{column} from {self.db}.location_{i}.{column}" if i < 3 else tag
            reading = self.a
            if kind == "rollup_null" and i == 2:
                reading = "excluded_readings"
                tdSql.execute(f"create table {reading} (ts timestamp, v int)")
            tdSql.execute(f"create vtable meter_{i} (reading from {reading}.v) using meters tags({binding})")
        if kind == "rollup_null":
            tdSql.execute("drop table excluded_readings")

        if not rollup:
            oracle = key_expr.replace("tbname", "replace(src, 'location_', 'meter_')")
            tdSql.query(f"select src, {oracle} from (select distinct tbname as src, j from locations) t")
            by_table = dict(tdSql.queryResult)
            stale_key = by_table["location_0"]
            expected = set(by_table.values())
            assert len(expected) == 4 and (kind != "json" or None in expected)

        create = (
            "create stream grouped period(2s) from table(time_align(table meters, true, 'reading:PREV:_p')) "
            f"{grouping} into grouped_out tags(group_key varchar(32) as %%1) "
            "as select cast(_tlocaltime / 1000000 as timestamp) as ts, v from probe"
        )
        tdSql.execute(create)
        self.streams.append("grouped")
        tdStream.checkStreamStatus("grouped")
        tdSql.execute(f"insert into {self.a} values ({self.base}, 1)")
        keys = "select distinct group_key from grouped_out where ts is not null"
        if expected:
            tdSql.checkResultsByFunc(
                sql=keys, func=lambda: {row[0] for row in tdSql.queryResult} == expected, retry=45,
            )
        else:
            tdSql.query(keys)
            tdSql.checkRows(0)

        tdSql.query(
            "select stream_id from information_schema.ins_streams "
            f"where db_name='{self.db}' and stream_name='grouped'"
        )
        stream_id = tdSql.queryResult[0][0]
        group_changed = rf"STREAM:{stream_id}, .*Stream vtable partition tag changed"
        log_pattern = os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.[0-9]*")
        if kind == "rollup_wal_null":
            reader = LogReader([log_pattern])
            tdSql.execute("create table wal_location using locations tags(NULL)")
            tdSql.execute(f"create vtable a_late_meter (reading from {self.a}.v) using meters "
                          f"tags(path from {self.db}.wal_location.path)")
            tdSql.execute(f"create vtable b_late_meter (reading from {self.a}.v) using meters tags('north.east')")
            tdSql.query("select vgroup_id from information_schema.ins_tables "
                        f"where db_name='{self.db}' and table_name in ('a_late_meter', 'b_late_meter')")
            tdSql.checkRows(2)
            assert tdSql.queryResult[0][0] == tdSql.queryResult[1][0], "late children must share one WAL"
            # Once this Reader processes the second CREATE, registration of the first child is complete.
            deadline = time.monotonic() + 45
            while True:
                lines = reader.read()
                assert not re.search(group_changed, lines), "late registration changed an existing group"
                if re.search(rf"TYPE: Reader, .*STREAM:{stream_id}, .*stream reader scan create table b_late_meter", lines):
                    break
                assert time.monotonic() < deadline, "Reader did not reach the second CREATE on the same WAL"
                time.sleep(0.2)
            tdSql.query(keys)
            assert {row[0] for row in tdSql.queryResult} == expected

        if not rollup:
            target = f"group_key = '{stale_key}'"
            tdSql.query(f"select cast(last(ts) as bigint) from grouped_out where {target}")
            before = tdSql.queryResult[0][0]
            reader = LogReader([log_pattern])
            tdSql.execute("""alter table location_0 set tag j = '{"k":"east","other":"updated"}'""")
            tdSql.execute(f"insert into {self.a} values ({self.base + 1000}, 2)")
            end = int(time.time() * 1000) + 4000
            windows = list(range(before + 2000, end + 1, 2000))
            tdSql.checkResultsByFunc(
                sql=f"select cast(ts as bigint) from grouped_out where {target} "
                    f"and ts > {before} and ts <= {end} order by ts",
                func=lambda: [row[0] for row in tdSql.queryResult] == windows, retry=30,
            )
            assert not re.search(group_changed, reader.read()), "unrelated JSON member changed the group"

        reader = LogReader([log_pattern])
        null_source = {"rollup_null": "location_2", "rollup_all_null": "location_0", "rollup_wal_null": "wal_location"}
        if kind in null_source:
            source = null_source[kind]
            updated = "'south.line'"
        else:
            source = "location_0"
            updated = "'south'" if rollup else """'{"k":"west","other":"updated"}'"""
        tdSql.execute(f"alter table {source} set tag {column} = {updated}")
        tdSql.execute(f"insert into {self.a} values ({self.base + 2000}, 3)")
        deadline = time.monotonic() + 45
        while not re.search(rf"TYPE: Trigger, .*{group_changed}", reader.read()):
            assert time.monotonic() < deadline, f"trigger continued after {source}.{column} changed to {updated}"
            time.sleep(0.2)

        if kind in null_source:
            return  # No previous key existed for this child.

        # The manager may redeploy after the trigger aborts. Across two subsequent
        # periods, no new results may be written for the invalidated key.
        cutoff = int(time.time() * 1000)
        tdSql.execute(f"insert into {self.a} values ({self.base + 3000}, 4)")
        time.sleep(4)
        tdSql.query(f"select count(*) from grouped_out where ts > {cutoff} and group_key = '{stale_key}'")
        assert tdSql.queryResult[0][0] == 0

        tdSql.execute("drop stream grouped")
        tdSql.execute("drop stable grouped_out")
        tdSql.execute("drop table location_0")
        reader = LogReader([log_pattern])
        tdSql.execute(create)
        diagnostic = rf"TIME_ALIGN virtual table meter_0 .* column={column} .* source={self.db}\.location_0\.{column}:"
        deadline = time.monotonic() + 45
        while not re.search(diagnostic, reader.read()):
            assert time.monotonic() < deadline, f"missing referenced tag diagnostic for {column}"
            time.sleep(0.2)

    def test_shared_table_different_physical_columns(self):
        """Keep seed and live values distinct when two children share one logical slot.

        Bind each child to a different column on the same table. Check the selected
        child on the first heartbeat and again after replacing the source values.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-22 OpenAI Created
        """
        self._prepare("physical_slots")
        tdSql.execute("create table raw_values (ts timestamp, x int, y int)")
        tdSql.execute("create stable meters (ts timestamp, v int, beat int) tags(site int) virtual 1")
        tdSql.execute(f"create vtable mx (v from raw_values.x, beat from {self.b}.v) using meters tags(1)")
        tdSql.execute(f"create vtable my (v from raw_values.y, beat from {self.b}.v) using meters tags(2)")
        tdSql.execute(f"insert into raw_values values ({self.base}, 7, 9)")
        name = "physical_slots"
        tdSql.execute(
            f"create stream {name} count_window(1) from table(time_align(table meters, true, 'v:PREV:_p;beat:PREV:_p')) "
            f"partition by tbname, site stream_options(pre_filter(beat is not null and v_p=7)) into {name}_out "
            "tags(source_site int as site) as select _twstart as ws, _twrownum as n from probe"
        )
        self.streams.append(name)
        tdStream.checkStreamStatus(name)
        expected = []
        for offset, site in ((1000, 1), (3000, 2)):
            if site == 2:
                tdSql.execute(f"insert into raw_values values ({self.base + 2000}, 9, 7)")
            tdSql.execute(f"insert into {self.b} values ({self.base + offset}, 1)")
            expected.append((self.base + offset, site))
            tdSql.checkResultsByFunc(
                sql=f"select cast(ws as bigint), source_site from {name}_out order by ws, source_site",
                func=lambda: list(tdSql.queryResult) == expected, retry=45,
            )

    def test_nanosecond_source_millisecond_seed(self):
        """Seed a millisecond heartbeat from the preceding nanosecond.

        Use a nanosecond virtual table so the predecessor remains distinct
        from the heartbeat. Match its value and full timestamp on each beat.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-22 OpenAI Created
        """
        second = self._prepare("mixed_clock", precision="ns")
        source = "ta_stream_mixed_clock_source"
        tdSql.execute(f"drop database if exists {source}")
        tdSql.execute(f"create database {source} precision 'ms'")
        tdSql.execute(f"create table {source}.beats (ts timestamp, v int)")
        tdSql.execute(
            "create table voltage (ts timestamp, v int, sampled timestamp)"
        )
        tdSql.execute(
            "create vtable mixed (ts timestamp, voltage int from voltage.v, "
            "sampled timestamp from voltage.sampled, "
            f"beat int from {source}.beats.v)"
        )
        base_ms = self.base // 1_000_000
        first_sample = self.base + 123_000_456
        next_sample = self.base + second + 123_000_789
        tdSql.execute(
            f"insert into voltage values ({self.base}, 3, {self.base}) "
            f"({self.base + second - 1}, 7, {first_sample})"
        )
        predicate = (
            f"(beat=1 and voltage_p=7 and sampled_p=cast({first_sample} "
            f"as timestamp)) or (beat=2 and voltage_p=9 and sampled_p="
            f"cast({next_sample} as timestamp))"
        )
        self._create("mixed_clock", "voltage:PREV:_p;sampled:PREV:_p;beat:PREV:_p",
                     raw=True, source="mixed", predicate=predicate)
        tdSql.execute(f"insert into {source}.beats values ({base_ms+1000}, 1)")
        self._expect_windows("mixed_clock", [second])
        tdSql.execute(
            f"insert into voltage values "
            f"({self.base + second + second // 2}, 9, {next_sample})"
        )
        tdSql.execute(f"insert into {source}.beats values ({base_ms+2000}, 2)")
        self._expect_windows("mixed_clock", [second, 2 * second])

    def test_shared_source_changes_virtual_column_by_child(self):
        """Bind one physical column to different aligned columns in two child tables.

        1. Map the shared value to the left column of one child and the right column of the other.
        2. Seed each child's other operand independently before creating the stream.
        3. Change only the shared source and check which tagged group accepts each heartbeat.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-19 OpenAI Created
        """
        self._prepare("shared_binding")
        tdSql.execute("create table ticks (ts timestamp, v int)")
        tdSql.execute("create stable meters (ts timestamp, lhs int, rhs int, beat int) tags(site int) virtual 1")
        tdSql.execute(f"create vtable west ({self.a}.v, {self.b}.v, ticks.v) using meters tags(1)")
        tdSql.execute(f"create vtable east ({self.c}.v, {self.a}.v, ticks.v) using meters tags(2)")
        for table, value in ((self.a, 7), (self.b, 9), (self.c, 7)):
            tdSql.execute(f"insert into {table} values ({self.base}, {value})")
        name = "shared_binding"
        tdSql.execute(
            f"create stream {name} count_window(1) "
            "from table(time_align(table meters, true, 'lhs:PREV:_p;rhs:PREV:_p;beat:PREV:_p')) partition by tbname, site "
            f"stream_options(pre_filter(beat is not null and lhs_p=7 and rhs_p=9)) into {name}_out "
            "tags(source_site int as site) as select _twstart as ws, _twrownum as n from probe"
        )
        self.streams.append(name)
        tdStream.checkStreamStatus(name)
        expected = []
        for offset, shared, site in ((1000, None, 1), (3000, 9, 2), (5000, 7, 1)):
            if shared is not None:
                tdSql.execute(f"insert into {self.a} values ({self.base + offset - 500}, {shared})")
            tdSql.execute(f"insert into ticks values ({self.base + offset}, 1)")
            expected.append((self.base + offset, site, 1))
            tdSql.checkResultsByFunc(
                sql=f"select cast(ws as bigint), source_site, n from {name}_out order by ws, source_site",
                func=lambda: list(tdSql.queryResult) == expected,
                retry=45,
            )

    def test_nested_read_segments_per_vnode(self):
        """Read one ancestor range for two physical inputs on the same vnode.

        1. Populate temperature and heartbeat tables before creating a partitioned stream.
        2. Check both closed history windows and their parent session.
        3. Insert a separate live session and check the same fields and output tag.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.4.3.1

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7163362578

        History:
            - 2026-11-21 OpenAI Created
        """
        tdSql.prepare(dbname="ta_nested_reader", drop=True, vgroups=1)
        base = (int(time.time()) // 120 - 4) * 120000
        tdSql.execute("create table therm (ts timestamp, v int)")
        tdSql.execute("create table beat (ts timestamp, v int)")
        tdSql.execute("create table probe (ts timestamp, v int)")
        tdSql.execute(f"insert into probe values ({base}, 1)")
        tdSql.execute("create stable meters (ts timestamp, temp int, pulse int) tags(site int) virtual 1")
        tdSql.execute("create vtable meter (therm.v, beat.v) using meters tags(7)")

        def insert_session(t):
            tdSql.execute(f"insert into therm values ({t},100) ({t + 10000},0) ({t + 20000},100) "
                          f"beat values ({t},1) ({t + 5000},1) ({t + 15000},1)")

        def expect_closed(t):
            tdSql.checkResultsByFunc(
                sql=(f"select cast(ws as bigint), cast(we as bigint), n, cast(parent_ws as bigint), source_site "
                     f"from nested_reader_out where ws in ({t},{t + 10000}) order by ws"),
                func=lambda: list(tdSql.queryResult) == [
                    (t, t + 5000, 2, t, 7), (t + 10000, t + 15000, 2, t, 7)
                ], retry=45,
            )

        insert_session(base)
        tdSql.execute(
            "create stream nested_reader window(session(ts,120s) as parent_win, state_window(temp_p) as leaf_win) "
            "from table(time_align(table meters,true,'temp:PREV:_p;pulse:PREV:_p')) partition by tbname, site "
            "stream_options(fill_history_first|low_latency_calc|pre_filter(pulse_p=1)) "
            "into nested_reader_out tags(source_site int as site) "
            "as select leaf_win._twstart as ws, leaf_win._twend as we, leaf_win._twrownum as n, "
            "parent_win._twstart as parent_ws from probe"
        )
        self.streams.append("nested_reader")
        tdStream.checkStreamStatus("nested_reader")
        expect_closed(base)
        insert_session(base + 200000)
        expect_closed(base + 200000)

    def test_calc_batch_reuse(self, tmp_path):
        """Reuse one calculation scan across eligible point windows.

        1. Replay fixed multi-source history through an explicit calculation TIME_ALIGN.
        2. Verify points across the former 60-second segment and confirm reuse from request metrics.
        3. Verify sparse triggers split large gaps without scanning dense calculation inputs.
        4. Rebind a calculation column between requests and verify recovery uses the replacement.
        5. Verify fixed-tbname virtual supertables enter reuse while direct scans fall back.

        Catalog:
            - Streams:Trigger:TimeAlign

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-20 Codex Add calculation-side reuse coverage
            - 2026-12-23 Codex Verify single-envelope fetches and paged responses
            - 2026-12-23 Codex Cover monotonic scans across internal segment limits
            - 2026-12-23 Codex Cover sparse gaps and require full cross-segment requests
        """
        self._prepare("calc_batch")
        tdSql.execute(f"insert into {self.a} values ({self.base + 10000}, 7)")
        tdSql.execute(
            f"insert into {self.b} values ({self.base + 19000}, 1) ({self.base + 20000}, 2) "
            f"({self.base + 21000}, 3)"
        )
        original_config = {}
        config_names = (
            "streamTimeAlignBatchExec", "streamPerfLogEnabled", "stDebugFlag",
            "streamTimeAlignCalcMaxWindows",
        )
        for config_name in config_names:
            tdSql.query(f"show dnode 1 variables like '{config_name}'")
            assert len(tdSql.queryResult) == 1
            original_config[config_name] = tdSql.queryResult[0][2]
        name = "calc_batch_reuse"
        notify_server = None
        try:
            tdSql.execute("alter dnode 1 'streamTimeAlignBatchExec 1'")
            tdSql.execute("alter dnode 1 'streamPerfLogEnabled 1'")
            tdSql.execute("alter dnode 1 'stDebugFlag 138'")
            tdSql.execute(
                f"create stream {name} count_window(1) "
                "from table(time_align(table vt, false, 'a:PREV(8s):_a;b:PREV:_a')) "
                "partition by tbname stream_options(fill_history) into calc_batch_out (ws, v) as "
                "select ts as ws, a_a as v "
                "from table(time_align(table %%tbname, false, 'a:PREV:_a;b:PREV:_a')) "
                "where ts >= _twstart and ts <= _twend"
            )
            self.streams.append(name)
            tdStream.checkStreamStatus(name)
            expected = [(self.base + offset, 7) for offset in (10000, 19000, 20000, 21000)]
            tdSql.checkResultsByFunc(
                sql="select cast(ws as bigint), v from calc_batch_out order by ws",
                func=lambda: list(tdSql.queryResult) == expected,
                retry=60,
            )

            tdSql.query(
                "select stream_id from information_schema.ins_streams "
                f"where db_name='{self.db}' and stream_name='{name}'"
            )
            stream_id = format(int(str(tdSql.queryResult[0][0]), 16), "x")
            selected = 0
            source_resets = 0
            reader_ranges = []
            reader_reset_count = 0
            selected_pattern = re.compile(r"batch_selected_window_count=(\d+)")
            reset_pattern = re.compile(r"source_reset_count=(\d+)")
            field_pattern = re.compile(r"([a-zA-Z_][a-zA-Z0-9_]*)=([^\s]+)")
            metrics_deadline = time.monotonic() + 60
            while selected < len(expected):
                selected = 0
                source_resets = 0
                reader_ranges = []
                reader_reset_count = 0
                for path in glob.glob(os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.*")):
                    opener = gzip.open if path.endswith(".gz") else open
                    with opener(path, "rt", encoding="utf-8", errors="replace") as log:
                        for line in log:
                            if f"STREAM:{stream_id}," not in line:
                                continue
                            if "record=time_align_request" in line:
                                match = selected_pattern.search(line)
                                if match:
                                    selected += int(match.group(1))
                                match = reset_pattern.search(line)
                                if match:
                                    source_resets += int(match.group(1))
                            elif "record=time_align_reader_fetch " in line:
                                fields = dict(field_pattern.findall(line))
                                window_count = int(fields["window_count"])
                                range_skey = int(fields["range_skey"])
                                range_ekey = int(fields["range_ekey"])
                                if (window_count == 1 and int(fields["reset"]) == 1 and
                                        int(fields["window_index"]) == 0 and
                                        range_skey < range_ekey):
                                    reader_reset_count += 1
                                    reader_ranges.append((range_skey, range_ekey))
                if selected >= len(expected):
                    break
                assert time.monotonic() < metrics_deadline, (
                    f"calculation request metrics did not arrive: {selected}"
                )
                time.sleep(0.2)
            assert selected == len(expected), f"calculation reuse did not cover every window: {selected}"
            expected_range = (self.base + 10000, self.base + 21000)
            assert reader_ranges == [expected_range] * 2, (
                f"Readers did not receive the expected calculation envelopes: {reader_ranges}"
            )
            assert source_resets == reader_reset_count, (
                f"Runner reset count {source_resets} != Reader reset count {reader_reset_count}"
            )

            # A calculation query that directly names a virtual super-table must
            # retain the legacy table-boundary semantics on both switch settings.
            tdSql.execute("create table batch_left (ts timestamp, v int)")
            tdSql.execute("create table batch_right (ts timestamp, v int)")
            for source, value in (("batch_left", 7), ("batch_right", 70)):
                tdSql.execute(
                    f"insert into {source} values ({self.base + 10000}, {value}) "
                    f"({self.base + 19000}, {value})"
                )
            tdSql.execute(
                "create stable batch_children (ts timestamp, v int) tags(g int) virtual 1"
            )
            tdSql.execute("create vtable batch_child1 (batch_left.v) using batch_children tags(1)")
            tdSql.execute("create vtable batch_child2 (batch_right.v) using batch_children tags(1)")
            # Both trigger partitions write the same normal output table, so
            # each timestamp has one independently calculated sum per child.
            child_expected = [
                (self.base + offset, 77)
                for offset in (10000, 10000, 19000, 19000)
            ]
            for enabled, suffix in ((0, "legacy"), (1, "batch")):
                tdSql.execute(f"alter dnode 1 'streamTimeAlignBatchExec {enabled}'")
                child_name = f"calc_batch_children_{suffix}"
                reader = LogReader([
                    os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.[0-9]*")
                ])
                tdSql.execute(
                    f"create stream {child_name} count_window(1) "
                    "from table(time_align(table batch_children, false, 'v:PREV:_v')) "
                    f"partition by tbname, g stream_options(fill_history) into {child_name}_out (ws, v) as "
                    "select _twstart as ws, sum(v_v) as v "
                    "from table(time_align(table batch_children, false, 'v:PREV:_v')) "
                    "where ts >= _twstart and ts <= _twend"
                )
                self.streams.append(child_name)
                tdStream.checkStreamStatus(child_name)
                tdSql.checkResultsByFunc(
                    sql=f"select cast(ws as bigint), v from {child_name}_out order by ws",
                    func=lambda: list(tdSql.queryResult) == child_expected,
                    retry=60,
                )
                if enabled:
                    requests, segments, selected, plan_fallbacks, span_fallbacks = (
                        self._align_batch_request_metrics(
                            reader, child_name, len(child_expected) // 2
                        )
                    )
                    assert requests > 0, "direct virtual supertable produced no completed request"
                    assert segments == 0, (
                        "direct virtual supertable unexpectedly entered a batch segment"
                    )
                    assert selected == 0, (
                        "direct virtual supertable unexpectedly selected reusable windows"
                    )
                    assert plan_fallbacks > 0, (
                        "direct virtual supertable did not record plan fallback"
                    )
                    assert span_fallbacks == 0

            self._calc_batch_reuse_virtual_supertable()
            self._calc_batch_reuse_sparse_gap()
            tdSql.execute("alter dnode 1 'streamTimeAlignBatchExec 1'")
            tdSql.execute(
                "create stream calc_batch_count2 count_window(2) "
                "from table(time_align(table vt, false, 'a:PREV:_a;b:PREV:_a')) "
                "partition by tbname stream_options(fill_history|event_type(window_open)) "
                "into calc_batch_count2_out (ws, v) as select ts as ws, a_a as v "
                "from table(time_align(table %%tbname, false, 'a:PREV:_a;b:PREV:_a')) "
                "where ts >= _twstart and ts <= _twend"
            )
            self.streams.append("calc_batch_count2")
            tdStream.checkStreamStatus("calc_batch_count2")
            tdSql.checkResultsByFunc(
                sql="select count(*) from calc_batch_count2_out",
                func=lambda: list(tdSql.queryResult) == [(2,)],
                retry=60,
            )
            tdSql.query(
                "select stream_id from information_schema.ins_streams "
                f"where db_name='{self.db}' and stream_name='calc_batch_count2'"
            )
            count2_stream_id = format(int(str(tdSql.queryResult[0][0]), 16), "x")
            count2_selected = 0
            count2_requests = 0
            count2_fallbacks = 0
            for path in glob.glob(os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.*")):
                opener = gzip.open if path.endswith(".gz") else open
                with opener(path, "rt", encoding="utf-8", errors="replace") as log:
                    for line in log:
                        if (f"STREAM:{count2_stream_id}," in line and
                                "record=time_align_request" in line):
                            match = selected_pattern.search(line)
                            if match:
                                selected_in_request = int(match.group(1))
                                count2_selected += selected_in_request
                                fields = dict(field_pattern.findall(line))
                                fallback = re.search(r"batch_fallback_request=(\d+)", line)
                                if (int(fields["code"]) == 0 and int(fields["window_count"]) >= 2 and
                                        fallback and selected_in_request == 0):
                                    count2_requests += 1
                                    count2_fallbacks += int(fallback.group(1))
            assert count2_requests > 0, "COUNT_WINDOW(2) produced no completed multi-window request"
            assert count2_fallbacks > 0, "COUNT_WINDOW(2) did not record its request-level fallback"
            assert count2_selected == 0, f"COUNT_WINDOW(2) unexpectedly entered reuse: {count2_selected}"

            # Only the trigger selects a at the first point. The calculation
            # selects b alone, leaving an empty first window and a cached row
            # for the next one; enabling reuse must not aggregate that row twice.
            notify_server = runpy.run_path(
                os.path.join(os.path.dirname(__file__), "..", "05-Notify", "stream_notify_server.py")
            )
            notify_server["start_notify_server_background"](port=12345, log_path=str(tmp_path))
            empty_expected = [
                (self.base + 19000, 1),
                (self.base + 20000, 2),
                (self.base + 21000, 3),
            ]
            for enabled, suffix in ((0, "legacy"), (1, "batch")):
                tdSql.execute(f"alter dnode 1 'streamTimeAlignBatchExec {enabled}'")
                empty_name = f"calc_batch_empty_{suffix}"
                tdSql.execute(
                    f"create stream {empty_name} count_window(1) "
                    "from table(time_align(table vt, false, 'a:PREV(8s):_a;b:PREV:_a')) "
                    "partition by tbname stream_options(fill_history) "
                    "notify('ws://localhost:12345/calc_batch') on(window_close) "
                    f"notify_options(notify_history) into {empty_name}_out (ws, v) as "
                    "select _twstart as ws, sum(b_a) as v "
                    "from table(time_align(table %%tbname, false, 'b:PREV:_a')) "
                    "where ts >= _twstart and ts <= _twend"
                )
                self.streams.append(empty_name)
                tdStream.checkStreamStatus(empty_name)
                tdSql.checkResultsByFunc(
                    sql=f"select cast(ws as bigint), v from {empty_name}_out order by ws",
                    func=lambda: list(tdSql.queryResult) == empty_expected,
                    retry=60,
                )

            notification_file = tmp_path / "calc_batch.log"
            legacy_notify_name = f"{self.db}.calc_batch_empty_legacy"
            batch_notify_name = f"{self.db}.calc_batch_empty_batch"
            notifications = {legacy_notify_name: [], batch_notify_name: []}
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if notification_file.exists():
                    messages = [
                        json.loads(line)
                        for line in notification_file.read_text(encoding="utf-8").splitlines()
                        if line.strip()
                    ]
                    for message in messages:
                        for stream in message.get("streams", []):
                            if stream.get("streamName") not in notifications:
                                continue
                            notifications[stream["streamName"]].extend(stream.get("events", []))
                if all(len(events) == 4 for events in notifications.values()):
                    break
                notifications = {legacy_notify_name: [], batch_notify_name: []}
                time.sleep(0.2)
            legacy_notifications = notifications[legacy_notify_name]
            batch_notifications = notifications[batch_notify_name]
            assert len(legacy_notifications) == 4
            assert len(batch_notifications) == 4
            for legacy_event, batch_event in zip(legacy_notifications, batch_notifications):
                assert legacy_event["eventType"] == batch_event["eventType"] == "WINDOW_CLOSE"
                assert legacy_event["triggerId"] == batch_event["triggerId"]
                assert legacy_event["triggerTableName"] == batch_event["triggerTableName"]
                assert legacy_event["groupId"] == batch_event["groupId"]
                assert legacy_event["windowStart"] == batch_event["windowStart"]
                assert legacy_event["windowEnd"] == batch_event["windowEnd"]
                assert legacy_event["result"] == batch_event["result"]
            for suffix, expected_selected in (("legacy", 0), ("batch", 4)):
                empty_name = f"calc_batch_empty_{suffix}"
                tdSql.query(
                    "select stream_id from information_schema.ins_streams "
                    f"where db_name='{self.db}' and stream_name='{empty_name}'"
                )
                empty_stream_id = format(int(str(tdSql.queryResult[0][0]), 16), "x")
                empty_selected = 0
                for path in glob.glob(os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.*")):
                    opener = gzip.open if path.endswith(".gz") else open
                    with opener(path, "rt", encoding="utf-8", errors="replace") as log:
                        for line in log:
                            if (f"STREAM:{empty_stream_id}," in line and
                                    "record=time_align_request" in line):
                                match = selected_pattern.search(line)
                                if match:
                                    empty_selected += int(match.group(1))
                assert empty_selected == expected_selected, (
                    f"notification flow {empty_name} selected {empty_selected}, expected {expected_selected}"
                )
            notify_server["stop_notify_server_background"]()

            tdSql.execute("alter dnode 1 'streamTimeAlignCalcMaxWindows 5000'")
            tdSql.execute("create table paged_source (ts timestamp, v int)")
            tdSql.execute("create vtable paged_vt (ts timestamp, v int from paged_source.v)")
            tdSql.execute(
                "insert into paged_source values " + " ".join(
                    f"({self.base + 30000 + index}, 1)" for index in range(5000)
                )
            )
            tdSql.execute(
                "create stream calc_batch_paged count_window(1) "
                "from table(time_align(table paged_vt, false, 'v:PREV:_v')) "
                "partition by tbname stream_options(fill_history) into calc_batch_paged_out (ws, v) as "
                "select _twstart as ws, sum(v_v) as v "
                "from table(time_align(table %%tbname, false, 'v:PREV:_v')) "
                "where ts >= _twstart and ts <= _twend"
            )
            self.streams.append("calc_batch_paged")
            tdStream.checkStreamStatus("calc_batch_paged")
            tdSql.checkResultsByFunc(
                sql="select count(*), sum(v) from calc_batch_paged_out",
                func=lambda: list(tdSql.queryResult) == [(5000, 5000)],
                retry=60,
            )
            tdSql.query(
                "select stream_id from information_schema.ins_streams "
                f"where db_name='{self.db}' and stream_name='calc_batch_paged'"
            )
            paged_stream_id = format(int(str(tdSql.queryResult[0][0]), 16), "x")
            paged_reader = None
            paged_initial = 0
            paged_continuations = 0
            paged_data_continuations = 0
            paged_full_range = (self.base + 30000, self.base + 34999)
            paged_fetches = []
            paged_results = []
            for path in glob.glob(os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.*")):
                opener = gzip.open if path.endswith(".gz") else open
                with opener(path, "rt", encoding="utf-8", errors="replace") as log:
                    for line in log:
                        if f"STREAM:{paged_stream_id}," not in line:
                            continue
                        fields = dict(field_pattern.findall(line))
                        if "record=time_align_reader_fetch_result" in line:
                            paged_results.append(fields)
                        elif "record=time_align_reader_fetch " in line:
                            paged_fetches.append(fields)
            for fields in paged_fetches:
                reader = int(fields["reader_task_id"], 16)
                range_value = (int(fields["range_skey"]), int(fields["range_ekey"]))
                if int(fields["reset"]) == 1 and range_value == paged_full_range:
                    assert int(fields["window_count"]) == 1
                    assert int(fields["window_index"]) == 0
                    paged_initial += 1
                    paged_reader = reader
            assert paged_initial == 1, f"paged Reader sent {paged_initial} initial envelopes"
            for fields in paged_results:
                if (int(fields["reader_task_id"], 16) == paged_reader and
                        int(fields["reset"]) == 0):
                    paged_continuations += 1
                    if int(fields["response_rows"]) > 0:
                        paged_data_continuations += 1
            assert paged_continuations > 0, "paged request never exercised a Reader continuation"
            assert paged_data_continuations > 0, "Reader continuations returned no data"

            # Complete a small history request before rebinding the independent
            # calculation table. The next request must recover on the new source.
            point_count = 4
            point_base = self.base + 40000
            tdSql.execute("create table rebind_ticks (ts timestamp, v int)")
            tdSql.execute(
                "create vtable rebind_trigger_vt "
                "(ts timestamp, tick int from rebind_ticks.v)"
            )
            tdSql.execute(
                "create vtable rebind_calc_vt (ts timestamp, "
                f"tick int from rebind_ticks.v, v int from {self.a}.v)"
            )
            tdSql.execute(f"insert into {self.a} values ({point_base - 1}, 7)")
            tdSql.execute(f"insert into {self.c} values ({point_base - 1}, 70)")
            tdSql.execute(
                "insert into rebind_ticks values " + " ".join(
                    f"({point_base + index}, 1)" for index in range(point_count)
                )
            )
            tdSql.execute(
                "create stream calc_batch_rebind count_window(1) "
                "from table(time_align(table rebind_trigger_vt, false, 'tick:PREV:_p')) "
                "partition by tbname stream_options(fill_history) "
                "into calc_batch_rebind_out (ws, v) as "
                "select _twstart as ws, sum(v_p) as v "
                "from table(time_align(table rebind_calc_vt, false, "
                "'tick:PREV:_p;v:PREV:_p')) "
                "where ts >= _twstart and ts <= _twend"
            )
            self.streams.append("calc_batch_rebind")
            tdStream.checkStreamStatus("calc_batch_rebind")
            before = [(point_base + index, 7) for index in range(point_count)]
            tdSql.checkResultsByFunc(
                sql="select cast(ws as bigint), v from calc_batch_rebind_out order by ws",
                func=lambda: list(tdSql.queryResult) == before,
                retry=60,
            )
            tdSql.execute(
                f"alter vtable rebind_calc_vt alter column v set {self.c}.v"
            )
            tdSql.execute(
                "insert into rebind_ticks values "
                f"({point_base + point_count}, 1) ({point_base + point_count + 1}, 1)"
            )
            later = [(point_base + point_count, 70), (point_base + point_count + 1, 70)]
            tdSql.checkResultsByFunc(
                sql="select cast(ws as bigint), v from calc_batch_rebind_out order by ws",
                func=lambda: list(tdSql.queryResult) == before + later,
                retry=60,
            )
            tdStream.checkStreamStatus("calc_batch_rebind")
            tdSql.query(
                "select stream_id from information_schema.ins_streams "
                f"where db_name='{self.db}' and stream_name='calc_batch_rebind'"
            )
            rebind_stream_id = format(int(str(tdSql.queryResult[0][0]), 16), "x")
            rebind_full_segment = False
            for path in glob.glob(os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.*")):
                opener = gzip.open if path.endswith(".gz") else open
                with opener(path, "rt", encoding="utf-8", errors="replace") as log:
                    for line in log:
                        if (f"STREAM:{rebind_stream_id}," in line and
                                "record=time_align_request" in line):
                            match = selected_pattern.search(line)
                            if match:
                                fields = dict(field_pattern.findall(line))
                                if (int(fields["code"]) == 0 and
                                        int(fields["window_count"]) == point_count and
                                        int(match.group(1)) == point_count and
                                        int(fields["batch_segment_count"]) == 1):
                                    rebind_full_segment = True
            assert rebind_full_segment, "rebind history did not complete as one calculation segment"

            # Delete a PREV seed after results exist. The automatic repair uses
            # a history context without the ordinary-backfill marker and must
            # remain on the per-window path after real request decoding.
            tdSql.execute(
                "create stream calc_batch_delete count_window(1) "
                "from table(time_align(table rebind_calc_vt, false, "
                "'tick:PREV:_p;v:PREV:_p')) partition by tbname "
                "stream_options(fill_history|delete_recalc|pre_filter(tick_p=1)) "
                "into calc_batch_delete_out (ws, v) as "
                "select _twstart as ws, sum(v_p) as v "
                "from table(time_align(table rebind_calc_vt, false, "
                "'tick:PREV:_p;v:PREV:_p')) "
                "where ts >= _twstart and ts <= _twend"
            )
            self.streams.append("calc_batch_delete")
            tdStream.checkStreamStatus("calc_batch_delete")
            tdSql.checkResultsByFunc(
                sql="select count(*), sum(v) from calc_batch_delete_out",
                func=lambda: list(tdSql.queryResult) == [(point_count + 2, (point_count + 2) * 70)],
                retry=60,
            )
            tdSql.query(
                "select stream_id from information_schema.ins_streams "
                f"where db_name='{self.db}' and stream_name='calc_batch_delete'"
            )
            delete_stream_id = format(int(str(tdSql.queryResult[0][0]), 16), "x")
            repair_reader = LogReader(
                [os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.[0-9]*")]
            )
            tdSql.execute(f"delete from {self.c} where ts={point_base - 1}")
            tdSql.checkResultsByFunc(
                sql="select count(*), sum(case when v is not null then 1 else 0 end) "
                    "from calc_batch_delete_out",
                func=lambda: list(tdSql.queryResult) == [(point_count + 2, 0)],
                retry=60,
            )
            repair_requests = 0
            repair_deadline = time.monotonic() + 30
            while repair_requests == 0:
                for line in repair_reader.read().splitlines():
                    if (f"STREAM:{delete_stream_id}," not in line or
                            "record=time_align_request" not in line):
                        continue
                    fields = dict(field_pattern.findall(line))
                    if int(fields["code"]) == 0 and int(fields["window_count"]) > 0:
                        repair_requests += 1
                        assert int(fields["batch_selected_window_count"]) == 0, line
                if repair_requests > 0:
                    break
                assert time.monotonic() < repair_deadline, (
                    "seed deletion produced no completed repair request"
                )
                time.sleep(0.2)
            assert repair_requests > 0, "seed deletion produced no completed repair request"
        finally:
            restore_errors = []
            for config_name, value in original_config.items():
                try:
                    tdSql.execute(f"alter dnode 1 '{config_name} {value}'")
                except Exception as error:
                    restore_errors.append(f"{config_name}: {error}")
            if notify_server is not None:
                notify_server["stop_notify_server_background"]()
            assert not restore_errors, f"failed to restore DNode configuration: {restore_errors}"

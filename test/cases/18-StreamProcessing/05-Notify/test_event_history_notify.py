# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later

import os
import time

import pytest

from new_test_framework.utils import tdLog, tdSql, tdStream
from notify_check import NotifyLog
from stream_notify_server import (
    start_notify_server_background,
    stop_notify_server_background,
)


class TestEventHistoryNotify:
    @classmethod
    def setup_class(cls):
        tdStream.createSnode()

    @pytest.mark.parametrize(
        "virtual,closed,true_for,notify_history,calculate,expected",
        [
            (False, False, "", True, False, ["WINDOW_OPEN", "WINDOW_CLOSE"]),
            (True, False, "", True, False, ["WINDOW_OPEN", "WINDOW_CLOSE"]),
            (False, True, "", True, False, ["WINDOW_OPEN", "WINDOW_CLOSE"]),
            (True, True, "", True, False, ["WINDOW_OPEN", "WINDOW_CLOSE"]),
            (False, False, "true_for(10s)", True, False, ["WINDOW_OPEN", "WINDOW_CLOSE"]),
            (True, False, "true_for(10s)", True, False, ["WINDOW_OPEN", "WINDOW_CLOSE"]),
            (False, True, "true_for(10s)", True, False, ["WINDOW_OPEN", "WINDOW_CLOSE"]),
            (True, True, "true_for(10s)", True, False, ["WINDOW_OPEN", "WINDOW_CLOSE"]),
            (True, False, "true_for(30m)", True, False, []),
            (True, True, "true_for(31m)", True, False, []),
            (True, False, "true_for(10s)", False, False, []),
            (True, False, "true_for(10s)", True, True, ["WINDOW_OPEN", "WINDOW_CLOSE"]),
        ],
    )
    def test_history_open_does_not_wait_for_close(
        self, virtual, closed, true_for, notify_history, calculate, expected, tmp_path
    ):
        """History sends qualified EVENT opens without waiting for a closing row.

        Cover physical and virtual sources, closed and unclosed history windows,
        TRUE_FOR filtering, NOTIFY_HISTORY, calculation and realtime continuation.

        Catalog:
            - Streams:05-Notify:EventWindow

        Since: v3.4.3.0

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7139860088

        History:
            - 2026-10-19 OpenAI Added history TRUE_FOR notification regression
        """
        tdStream.dropAllStreamsAndDbs()
        start_notify_server_background(port=12345, log_path=str(tmp_path))
        try:
            tdSql.execute("create database history_notify_src vgroups 1")
            tdSql.execute("create database history_notify_vt vgroups 1")
            tdSql.execute("create table history_notify_src.src (ts timestamp, `熔体温度` double)")
            tdSql.execute(
                "create stable history_notify_vt.vst "
                "(ts timestamp, dummy tinyint, `熔体温度` double, unused double) "
                "tags (element varchar(64)) virtual 1"
            )
            tdSql.execute(
                "create vtable history_notify_vt.`vt_1号感应熔炼炉 MF-01_b7rp82` "
                "(`熔体温度` from history_notify_src.src.`熔体温度`) "
                "using history_notify_vt.vst tags ('MF-01')"
            )
            values = [
                1081.556194, 1081.139438, 1082.30543, 1080.042004,
                1077.958645, 1079.274158, 1080.963619, 1079.25861,
                1080.069717, 1077.263606, 1079.901744, 1081.612622,
                1078.809739, 1077.821641, 1079.859374, 1081.395971,
                1078.799792, 1077.821641, 1076.762894, 1206.595273,
                1202.385873, 1200.015669, 1201.467049, 1203.759287,
                1210.390441, 1209.653732, 1203.722475, 1203.599468,
                1203.635689, 1206.422754,
            ]
            if closed:
                values.append(800)
            tdSql.execute(
                "insert into history_notify_src.src values " + " ".join(
                    f"('2026-09-12 15:{6 + i:02d}:00.000', {value})"
                    for i, value in enumerate(values)
                )
            )
            source = (
                "history_notify_vt.`vt_1号感应熔炼炉 MF-01_b7rp82`"
                if virtual else "history_notify_src.src"
            )
            tdSql.query(f"select ts, `熔体温度` from {source} order by ts")
            tdSql.checkRows(len(values))
            calc_event = "window_open" if calculate else "window_close"
            notify_options = "notify_options(notify_history)" if notify_history else ""
            query = (
                "into history_notify_vt.result as select _twstart ts, count(*) cnt "
                f"from {source} where ts = _twstart"
                if calculate else ""
            )
            tdSql.execute(
                "create stream history_notify_vt.s "
                "event_window(start with `熔体温度` > 1000 end with `熔体温度` < 900) "
                f"{true_for} from {source} "
                "stream_options(config(timezone='Asia/Shanghai', firstDayOfWeek=0)|"
                f"event_type({calc_event})|ignore_disorder|fill_history) "
                "notify('ws://localhost:12345/history') on(window_open|window_close) "
                f"{notify_options} {query}"
            )
            tdStream.checkStreamStatus("s")
            path = os.path.join(tmp_path, "history.log")
            if not expected:
                deadline = time.monotonic() + 60
                while time.monotonic() < deadline:
                    tdSql.query(
                        "select history_progress_pct from information_schema.ins_streams "
                        "where stream_name='s'"
                    )
                    if tdSql.getData(0, 0) == 100:
                        break
                    time.sleep(0.2)
                tdSql.checkData(0, 0, 100)
            events = self._wait_events(path, expected, open_calc=calculate)
            tdLog.info(f"virtual={virtual}, closed={closed}, true_for={true_for}: {[e.raw for e in events]}")
            assert [e.eventType for e in events] == expected
            assert all(e.windowStart == 1789196760000 for e in events)
            if expected:
                assert events[0].raw["triggerCondition"]["fieldValues"]["熔体温度"] == values[0]
                assert events[1].windowEnd == (1789198560000 if closed else 1789198500000)
                assert events[0].triggerId == events[1].triggerId
            if calculate:
                tdSql.query("select cast(ts as bigint), cnt from history_notify_vt.result")
                tdSql.checkRows(1)
                tdSql.checkData(0, 0, 1789196760000)
                tdSql.checkData(0, 1, 1)
            if not closed and expected and not calculate:
                tdSql.execute(
                    "insert into history_notify_src.src values "
                    "('2026-09-12 15:36:00.000',1100) ('2026-09-12 15:37:00.000',800)"
                )
                # Recalculation reopens the historical window. Its notifications can
                # interleave with the realtime window, but each window closes after OPEN.
                history, tail_close, reopened, full_close, live_open, live_close = self._wait_events(
                    path, ["WINDOW_OPEN", "WINDOW_CLOSE"] * 3,
                    by_window=True,
                )
                assert history.windowStart == reopened.windowStart == full_close.windowStart == 1789196760000
                assert live_open.windowStart == live_close.windowStart == 1789198560000
                assert full_close.windowEnd == live_close.windowEnd == 1789198620000
                assert history.triggerId and live_open.triggerId
                assert history.triggerId == tail_close.triggerId == reopened.triggerId == full_close.triggerId
                assert live_open.triggerId == live_close.triggerId != history.triggerId
        finally:
            tdStream.dropAllStreamsAndDbs()
            stop_notify_server_background()

    @pytest.mark.parametrize("history", [False, True], ids=["live", "history"])
    @pytest.mark.parametrize(
        "start,limits,upper_op,end_offset,offsets",
        [
            pytest.param("temp < 45", "1m, start(10s), end(10s)", "<", 60, [0, 10], id="duration"),
            pytest.param("temp < 45 true_for(10s)", "1m, end(10s)", "<", 60, [0, 10], id="single-leaf"),
            pytest.param("temp < 45", "start(10s), end(10s)", "<=", 0, [0], id="start-only"),
            pytest.param("temp < 45", "count 3, start(10s), end(10s)", "<=", 0, [0], id="count"),
            pytest.param("temp < 45", "1m and count 3, start(10s), end(10s)", "<=", 0, [0], id="and"),
            pytest.param("temp < 45", "1m or count 3, start(10s), end(10s)", "<=", 0, [0], id="or"),
        ],
    )
    def test_event_open_calculation_end(self, history, start, limits, upper_op, end_offset, offsets, tmp_path):
        """Use the whole-window duration for an event OPEN calculation.

        Verify the projected bound and actual rows in both the notification and the output table.
        The first qualifying sample arrives seven seconds after the one-minute boundary.

        Catalog:
            - Streams:05-Notify:EventWindow

        Since: v3.4.4.0

        Labels: common,ci

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7172451368

        History:
            - 2026-11-22 Created
        """
        tdStream.dropAllStreamsAndDbs()
        start_notify_server_background(port=12345, log_path=str(tmp_path))
        try:
            tdStream.ensureSnode()
            tdSql.prepare(dbname="open_end", vgroups=1)
            tdSql.execute("create table src (ts timestamp, temp int)")
            tdSql.execute("create vtable vt (ts timestamp, temp int from src.temp)")
            base = 1795055327000
            samples = [(0, 42), (10, 43), (67, 44), (80, 42), (90, 50), (101, 50)]
            values = " ".join(f"({base + sec * 1000}, {temp})" for sec, temp in samples)
            if history:
                tdSql.execute(f"insert into src values {values}")
            options = "fill_history | " if history else ""
            notify_options = "notify_options(notify_history)" if history else ""
            tdSql.execute(
                f"create stream s event_window(start with {start} end with temp >= 45) "
                f"true_for({limits}) from vt "
                f"stream_options({options}event_type(window_open) | ignore_disorder) "
                f"notify('ws://localhost:12345/bounds') on(window_open) {notify_options} "
                "into result as select ts, cast(_twend as bigint) bound from vt "
                f"where ts >= _twstart and ts {upper_op} _twend"
            )
            tdStream.checkStreamStatus("s")
            if not history:
                tdSql.execute(f"insert into src values {values}")
            opened, = self._wait_events(os.path.join(tmp_path, "bounds.log"), ["WINDOW_OPEN"])
            expected = [[base + sec * 1000, base + end_offset * 1000] for sec in offsets]
            assert opened.windowStart == base
            assert sorted([row["ts"], row["bound"]] for row in opened.resultData) == expected
            tdSql.checkResultsByArray("select cast(ts as bigint), bound from result order by ts", expected, retry=15)
        finally:
            tdStream.dropAllStreamsAndDbs()
            stop_notify_server_background()

    @pytest.mark.parametrize("history", [False, True], ids=["live", "history"])
    def test_event_open_duration_aggregate(self, history):
        """Count records through the duration boundary in a distributed OPEN query.

        The inclusive upper bound includes the sample exactly one minute after OPEN.

        Catalog:
            - Streams:05-Notify:EventWindow

        Since: v3.4.4.0

        Labels: common,ci

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7172451368

        History:
            - 2026-11-22 Created
        """
        tdStream.dropAllStreamsAndDbs()
        tdStream.ensureSnode()
        tdSql.prepare(dbname="open_end_agg", vgroups=2)
        tdSql.execute("create table src (ts timestamp, temp int)")
        tdSql.execute("create stable meters (ts timestamp, v int) tags (n int)")
        base = 1795055327000
        values = " ".join(f"({base + t * 1000}, 1)" for t in (0, 10, 60, 67, 90))
        for i in range(8):
            tdSql.execute(f"create table m{i} using meters tags ({i})")
            tdSql.execute(f"insert into m{i} values {values}")
        trigger_rows = f"insert into src values ({base}, 42) ({base + 67000}, 43) ({base + 90000}, 50)"
        if history:
            tdSql.execute(trigger_rows)
        options = "fill_history | " if history else ""
        tdSql.execute(
            "create stream s event_window(start with temp < 45 end with temp >= 45) true_for(1m) "
            f"from src stream_options({options}event_type(window_open)) into result "
            "as select _twend ts, count(*) cnt from meters where ts >= _twstart and ts <= _twend"
        )
        tdStream.checkStreamStatus("s")
        if not history:
            tdSql.execute(trigger_rows)
        tdSql.checkResultsByArray(
            "select cast(ts as bigint), cnt from result", [[base + 60000, 24]], retry=30,
        )

    @pytest.mark.parametrize(
        "start_condition,subscribe_open,calculate",
        [
            pytest.param("value = 1", False, False, id="close-flat"),
            pytest.param("value = 1 true_for(count 1)", False, False, id="close-tree"),
            pytest.param("value = 1", True, False, id="open-close-flat"),
            pytest.param("value = 1 true_for(count 1)", True, False, id="open-close-tree"),
            pytest.param("value = 1 true_for(count 1)", True, True, id="calculated-open-tree"),
        ],
    )
    def test_manual_recalc_event_notifications_respect_range(
        self, tmp_path, start_condition, subscribe_open, calculate
    ):
        """Send event notifications only in the requested recalculation range.

        Cover flat and tree triggers, including opens accompanied by query results.

        Catalog:
            - Streams:05-Notify:EventWindow

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7209777940

        History:
            - 2026-12-15 Added manual recalculation range coverage
        """
        db = "manual_event_notify"
        stream = "s_manual_event_notify"
        base = 1764576000000
        early_open, early_close = base + 10 * 60000, base + 11 * 60000
        target_open, target_close = base + 121 * 60000, base + 122 * 60000
        subscription = "window_open | window_close" if subscribe_open else "window_close"
        expected = ["WINDOW_OPEN", "WINDOW_CLOSE"] if subscribe_open else ["WINDOW_CLOSE"]
        options = f"fill_history({base})" + (" | event_type(window_open)" if calculate else "")
        output = (
            f"into {db}.result as select _twstart ts, count(*) cnt "
            f"from {db}.events where ts = _twstart"
            if calculate else ""
        )
        tdSql.execute(f"create database {db} vgroups 1")
        try:
            start_notify_server_background(port=12345, log_path=str(tmp_path))
            tdSql.execute(f"create table {db}.events (ts timestamp, value int)")
            tdSql.execute(
                f"insert into {db}.events values ({early_open}, 1) ({early_close}, 0) "
                f"({target_open}, 1) ({target_close}, 0)"
            )
            tdSql.execute(
                f"create stream {db}.{stream} event_window(start with {start_condition} end with value = 0) "
                f"from {db}.events stream_options({options}) "
                f"notify('ws://localhost:12345/manual_recalc') on({subscription}) {output}"
            )
            tdStream.checkStreamStatus(stream)
            tdSql.checkResultsByArray(
                "select history_progress_pct from information_schema.ins_streams "
                f"where stream_name = '{stream}'",
                [[100]],
                retry=60,
            )
            path = tmp_path / "manual_recalc.log"
            live_open, live_close = base + 130 * 60000, base + 131 * 60000
            tdSql.execute(f"insert into {db}.events values ({live_open}, 1) ({live_close}, 0)")
            events = self._wait_events(path, expected, open_calc=calculate)
            assert (events[-1].windowStart, events[-1].windowEnd) == (live_open, live_close)
            if calculate:
                tdSql.execute(f"delete from {db}.result where ts = {live_open}")
            tdSql.execute(
                f"recalculate stream {db}.{stream} from {base + 120 * 60000} to {base + 125 * 60000} "
                "notify_options(notify_history)"
            )
            tdSql.checkResultsByArray(
                "select status from information_schema.ins_stream_recalculates "
                f"where stream_name = '{stream}'",
                [["Finished"]],
                retry=60,
            )
            events = self._wait_events(path, expected * 2, by_window=calculate, open_calc=calculate)
            if calculate:
                events.sort(key=lambda event: (event.windowStart != live_open, event.eventType != "WINDOW_OPEN"))
            replayed = events[len(expected):]
            assert [event.windowStart for event in replayed] == [target_open] * len(expected)
            assert replayed[-1].windowEnd == target_close
            if subscribe_open:
                assert replayed[0].triggerId and replayed[0].triggerId == replayed[1].triggerId
            if calculate:
                assert replayed[0].resultData
                tdSql.checkResultsByArray(f"select cnt from {db}.result where ts = {live_open}", [[1]], retry=30)
        finally:
            try:
                tdSql.execute(f"drop database {db}")
            finally:
                stop_notify_server_background()

    @pytest.mark.parametrize(
        "trigger,subscribe_open,expected_start,expected_end",
        [
            pytest.param("interval(1m)", True, 121 * 60000, 122 * 60000 - 1, id="interval"),
            pytest.param("count_window(1)", False, 121 * 60000 + 10000, 121 * 60000 + 10000, id="count"),
            pytest.param("state_window(value)", False, 121 * 60000 + 10000, 121 * 60000 + 10000, id="state"),
            pytest.param("session(ts, 20s)", False, 121 * 60000 + 10000, 121 * 60000 + 10000, id="session"),
        ],
    )
    def test_manual_recalc_non_event_notifications_respect_range(
        self, tmp_path, trigger, subscribe_open, expected_start, expected_end
    ):
        """Send only notifications for windows overlapping the requested range.

        Include independent windows before and after the requested range.

        Catalog:
            - Streams:05-Notify:History

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7209777940

        History:
            - 2026-12-16 Added manual replay coverage for non-event windows
        """
        db = "manual_window_notify"
        stream = "s_manual_window_notify"
        base = 1764576000000
        subscription = "window_open | window_close" if subscribe_open else "window_close"
        expected = ["WINDOW_OPEN", "WINDOW_CLOSE"] if subscribe_open else ["WINDOW_CLOSE"]
        options = f"fill_history({base})"
        if trigger.startswith("interval("):
            options += " | ignore_nodata_trigger"
        tdSql.execute(f"create database {db} vgroups 1")
        try:
            start_notify_server_background(port=12345, log_path=str(tmp_path))
            tdSql.execute(f"create table {db}.events (ts timestamp, value int)")
            rows = " ".join(
                f"({base + minutes * 60000 + 10000}, {value})"
                for minutes, value in [(10, 1), (11, 2), (121, 3), (130, 4), (132, 5)]
            )
            tdSql.execute(f"insert into {db}.events values {rows}")
            tdSql.execute(
                f"create stream {db}.{stream} {trigger} from {db}.events "
                f"stream_options({options}) "
                f"notify('ws://localhost:12345/manual_recalc') on({subscription})"
            )
            tdStream.checkStreamStatus(stream)
            tdSql.checkResultsByArray(
                "select history_progress_pct from information_schema.ins_streams "
                f"where stream_name = '{stream}'",
                [[100]],
                retry=60,
            )
            path = tmp_path / "manual_recalc.log"
            live_boundary = base + 140 * 60000
            live_start = live_boundary if subscribe_open else live_boundary + 10000
            tdSql.execute(
                f"insert into {db}.events values ({live_boundary + 10000}, 6) ({live_boundary + 130000}, 7)"
            )
            self._wait_events(path, expected, event_filter=lambda event: event.windowStart == live_start)
            before_live = lambda event: event.windowStart < live_boundary
            assert not any(before_live(event) for event in NotifyLog(path).events())
            tdSql.execute(
                f"recalculate stream {db}.{stream} from {base + 120 * 60000} to {base + 125 * 60000} "
                "notify_options(notify_history)"
            )
            tdSql.checkResultsByArray(
                "select status from information_schema.ins_stream_recalculates "
                f"where stream_name = '{stream}'",
                [["Finished"]],
                retry=60,
            )
            events = self._wait_events(path, expected, event_filter=before_live)
            assert [event.windowStart for event in events] == [base + expected_start] * len(expected)
            assert events[-1].windowEnd == base + expected_end
            if subscribe_open:
                assert events[0].triggerId and events[0].triggerId == events[1].triggerId
        finally:
            try:
                tdSql.execute(f"drop database {db}")
            finally:
                stop_notify_server_background()

    @pytest.mark.parametrize(
        "nested",
        [
            pytest.param(True, id="nested-explicit-to"),
            pytest.param(False, id="flat-without-to"),
        ],
    )
    def test_manual_recalc_close_respects_replay_end(self, tmp_path, nested):
        """Limit manual replay to the requested end or captured stream progress.

        Cover a nested successor and windows not yet closed at the watermark.

        Catalog:
            - Streams:05-Notify:EventWindow

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7209777940

        History:
            - 2026-12-16 Added nested and open-ended manual replay coverage
        """
        db = "manual_replay_end"
        stream = "s_manual_replay_end"
        base = 1764576000000 + 120 * 60000
        event = "event_window(start with marker = 1 end with marker = 0)"
        trigger = f"window(interval(1h) sliding(1h) as w_outer, {event})" if nested else event
        endpoint = "nested_replay_end" if nested else "watermark_replay_end"
        watermark = "" if nested else "stream_options(watermark(5m))"
        live_closes = 2 if nested else 1
        offsets = [(1, 1), (2, 0), (10, 1), (11, 0), (20, 0)] if nested else [
            (1, 1), (2, 0), (4, 1), (6, 0), (8, 1), (9, 0), (10, 0)
        ]
        tdSql.execute(f"create database {db} vgroups 1")
        try:
            start_notify_server_background(port=12345, log_path=str(tmp_path))
            tdSql.execute(f"create table {db}.events (ts timestamp, marker int)")
            tdSql.execute(
                f"create stream {db}.{stream} {trigger} from {db}.events {watermark} "
                f"notify('ws://localhost:12345/{endpoint}') on(window_close)"
            )
            tdStream.checkStreamStatus(stream)
            rows = " ".join(f"({base + offset * 60000}, {marker})" for offset, marker in offsets)
            tdSql.execute(f"insert into {db}.events values {rows}")
            path = tmp_path / f"{endpoint}.log"
            live = self._wait_events(path, ["WINDOW_CLOSE"] * live_closes)
            assert live[0].windowEnd == base + 2 * 60000

            end = f" to {base + 5 * 60000}" if nested else ""
            tdSql.execute(f"recalculate stream {db}.{stream} from {base}{end} notify_options(notify_history)")
            tdSql.checkResultsByArray(
                "select status from information_schema.ins_stream_recalculates "
                f"where stream_name = '{stream}'",
                [["Finished"]],
                retry=60,
            )
            events = self._wait_events(path, ["WINDOW_CLOSE"] * (live_closes + 1))
            replayed = events[live_closes]
            assert (replayed.windowStart, replayed.windowEnd) == (base + 60000, base + 2 * 60000)
            assert replayed.triggerId and replayed.triggerId == live[0].triggerId
        finally:
            try:
                tdSql.execute(f"drop database {db}")
            finally:
                stop_notify_server_background()

    @pytest.mark.parametrize("event_type", ["window_close", "window_open", "outer_close"])
    def test_manual_recalc_respects_event_confirmation_progress(self, tmp_path, event_type):
        """Replay confirmed events through the captured progress.

        Check TRUE_FOR confirmation rows and intervals flushed by an outer window.

        Catalog:
            - Streams:05-Notify:EventWindow

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7209777940

        History:
            - 2026-12-16 Added confirmation progress coverage
        """
        db = "manual_confirmation"
        stream = "s_manual_confirmation"
        base = 1764583200000
        endpoint = f"confirm_{event_type}"
        event_window = "event_window(start with marker = 1 end with marker = 0)"
        outer_close = event_type == "outer_close"
        if outer_close:
            trigger = "window(state_window(marker) extend(1) as parent, interval(10s) sliding(10s) as leaf)"
            options = "flush_on_outer_close"
            subscription = "window_close"
            rows = [(0, 1), (1, 1), (2, 2), (3, 1), (4, 1), (5, 3)]
            unit = 1000
        else:
            condition = "end" if event_type == "window_close" else "start"
            trigger = f"{event_window} true_for({condition}(count 2))"
            options = "watermark(5m)"
            subscription = event_type
            rows = [(-4, 1), (-3, 0), (-2, 0), (1, 1), (4, 0), (6, 0), (10, 0)] if condition == "end" else [
                (-4, 1), (-3, 1), (-2, 0), (4, 1), (6, 1), (10, 0)
            ]
            unit = 60000
        expected = [subscription.upper()] * (3 if outer_close else 1)
        tdSql.execute(f"create database {db} vgroups 1")
        try:
            start_notify_server_background(port=12345, log_path=str(tmp_path))
            tdSql.execute(f"create table {db}.events (ts timestamp, marker int)")
            tdSql.execute(
                f"create stream {db}.{stream} {trigger} from {db}.events stream_options({options}) "
                f"notify('ws://localhost:12345/{endpoint}') on({subscription})"
            )
            tdStream.checkStreamStatus(stream)
            values = " ".join(f"({base + offset * unit}, {marker})" for offset, marker in rows)
            tdSql.execute(f"insert into {db}.events values {values}")
            path = tmp_path / f"{endpoint}.log"
            live = self._wait_events(path, expected)
            if outer_close:
                assert len({event.triggerId for event in live}) == 3

            sql = f"recalculate stream {db}.{stream} from {base} notify_options(notify_history)"
            finished = ("select count(*) from information_schema.ins_stream_recalculates "
                        f"where stream_name = '{stream}' and status = 'Finished'")
            tdSql.execute(sql)
            tdSql.checkResultsByArray(finished, [[1]], retry=60)
            if outer_close:
                events = self._wait_events(path, expected * 2)
                assert {event.triggerId for event in events[3:]} == {event.triggerId for event in live}
                assert all(event.windowEnd == base + 9999 for event in events)
            else:
                self._wait_events(path, expected)
                tdSql.execute(f"insert into {db}.events values ({base + 11 * unit}, 0)")
                self._wait_events(path, expected * 2)
                tdSql.execute(sql)
                tdSql.checkResultsByArray(finished, [[2]], retry=60)
                events = self._wait_events(path, expected * 3)
                boundary = events[-1].windowEnd if event_type == "window_close" else events[-1].windowStart
                assert boundary == base + 4 * unit
        finally:
            try:
                tdSql.execute(f"drop database {db}")
            finally:
                stop_notify_server_background()

    @pytest.mark.parametrize("case", ["parent", "first_child", "state", "count_without_to", "count_with_to"])
    def test_manual_recalc_respects_group_progress(self, tmp_path, case):
        """Respect the group frontier when replaying data-driven windows.

        Replay data-driven windows for the selected case and verify that manual
        recalculation emits history notifications only within the expected group
        progress.

        Catalog:
            - Streams:05-Notify:History

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7209777940

        History:
            - 2026-12-16 Added group progress replay coverage
        """
        db = "replay_progress"
        stream = "s_replay_progress"
        base = 1764583200000
        event_type = "WINDOW_CLOSE"
        end = ""
        if case in ("parent", "first_child"):
            trigger = "event_window(start with (c0 = 1, c1 = 1))"
            rows = [(1, 1, 0), (2 if case == "parent" else 6, 0, 1), (7, 0, 0), (10, 0, 0)]
            event_type = "WINDOW_OPEN"
            starts = [1, 1, 2] if case == "parent" else [1]
            live_count = len(starts)
        elif case == "state":
            trigger = "state_window(c0) extend(0)"
            rows = [(-2, 0, 0), (1, 1, 0), (4, 1, 0), (6, 2, 0), (10, 2, 0)]
            starts = []
            live_count = 1
        else:
            trigger = "count_window(1)"
            rows = [(minute, 1, 0) for minute in (1, 4, 6, 10)]
            starts = [1, 4] if case == "count_with_to" else []
            live_count = 2
            if case == "count_with_to":
                end = f" to {base + 8 * 60000}"
        tdSql.execute(f"create database {db} vgroups 1")
        try:
            start_notify_server_background(port=12345, log_path=str(tmp_path))
            tdSql.execute(f"create table {db}.events (ts timestamp, c0 int, c1 int)")
            tdSql.execute(
                f"create stream {db}.{stream} {trigger} from {db}.events stream_options(watermark(5m)) "
                f"notify('ws://localhost:12345/{case}') on({event_type})"
            )
            tdStream.checkStreamStatus(stream)
            values = " ".join(f"({base + minute * 60000}, {c0}, {c1})" for minute, c0, c1 in rows)
            tdSql.execute(f"insert into {db}.events values {values}")
            path = tmp_path / f"{case}.log"
            live = self._wait_events(path, [event_type] * live_count)
            sql = f"recalculate stream {db}.{stream} from {base}{end} notify_options(notify_history)"
            finished = ("select count(*) from information_schema.ins_stream_recalculates "
                        f"where stream_name = '{stream}' and status = 'Finished'")
            tdSql.execute(sql)
            tdSql.checkResultsByArray(finished, [[1]], retry=60)
            events = self._wait_events(path, [event_type] * (live_count + len(starts)))[live_count:]
            assert sorted(event.windowStart for event in events) == [base + minute * 60000 for minute in starts]
            if case in ("parent", "first_child"):
                by_path = {event.raw["triggerCondition"]["conditionPath"]: event for event in events}
                assert set(by_path) == ({"", "0", "1"} if case == "parent" else {""})
                assert {event.triggerId for event in events} == {event.triggerId for event in live}
                for child in (event for path, event in by_path.items() if path):
                    assert child.raw["parentTriggerId"] == [by_path[""].triggerId]
            if case == "state":
                tdSql.execute(f"insert into {db}.events values ({base + 11 * 60000}, 2, 0)")
                self._wait_events(path, [event_type] * 2)
                tdSql.execute(sql)
                tdSql.checkResultsByArray(finished, [[2]], retry=60)
                replay = self._wait_events(path, [event_type] * 3)[-1]
                assert (replay.windowStart, replay.windowEnd) == (base + 60000, base + 4 * 60000)
        finally:
            try:
                tdSql.execute(f"drop database {db}")
            finally:
                stop_notify_server_background()

    @pytest.mark.parametrize(
        "case",
        ["second_child", "parent_duration_switch", "parent_calculated_open"],
    )
    def test_manual_recalc_event_progress_boundaries(self, tmp_path, case):
        """Keep event opens confirmed inside the recalculation progress.

        Cover a second multi-condition child, a parent duration switch row and
        a calculated parent open.

        Catalog:
            - Streams:05-Notify:EventWindow

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7209777940

        History:
            - 2026-12-24 Added progress boundary regressions
        """
        db = "recalc_event_boundary"
        stream = "s_recalc_event_boundary"
        base = 1764583200000
        trigger = "event_window(start with (c0 = 1, c1 = 1))"
        extra_option = ""
        output = ""
        if case == "second_child":
            trigger += " true_for(count 2)"
            rows = [(1, 1, 0), (2, 1, 0), (3, 0, 1), (4, 0, 1), (6, 0, 0), (10, 0, 0)]
        elif case == "parent_duration_switch":
            trigger += " true_for(2m)"
            rows = [(1, 1, 0), (4, 0, 1), (6, 0, 0), (10, 0, 0)]
        else:
            rows = [(1, 1, 0), (6, 0, 0), (10, 0, 0)]
            extra_option = "|event_type(window_open)"
            output = (
                f"into {db}.result as select _twstart ts, count(*) cnt "
                f"from {db}.events where ts = _twstart"
            )
        tdSql.execute(f"create database {db} vgroups 1")
        try:
            start_notify_server_background(port=12345, log_path=str(tmp_path))
            tdSql.execute(f"create table {db}.events (ts timestamp, c0 int, c1 int)")
            values = " ".join(f"({base + minute * 60000}, {c0}, {c1})" for minute, c0, c1 in rows)
            tdSql.execute(f"insert into {db}.events values {values}")
            tdSql.execute(
                f"create stream {db}.{stream} {trigger} from {db}.events "
                f"stream_options(fill_history|watermark(5m){extra_option}) "
                f"notify('ws://localhost:12345/{case}') on(window_open) {output}"
            )
            tdStream.checkStreamStatus(stream)
            tdSql.checkResultsByArray(
                "select history_progress_pct from information_schema.ins_streams "
                f"where stream_name = '{stream}'",
                [[100]],
                retry=60,
            )
            path = tmp_path / f"{case}.log"
            self._wait_events(path, [])
            tdSql.execute(
                f"recalculate stream {db}.{stream} from {base} notify_options(notify_history)"
            )
            tdSql.checkResultsByArray(
                "select count(*) from information_schema.ins_stream_recalculates "
                f"where stream_name = '{stream}' and status = 'Finished'",
                [[1]],
                retry=60,
            )
            if case == "second_child":
                expected = ["WINDOW_OPEN"] * 3
            elif case == "parent_duration_switch":
                expected = ["WINDOW_OPEN"] * 2
            else:
                expected = ["WINDOW_OPEN"]
            events = self._wait_events(path, expected)
            if case == "second_child":
                by_path = {event.raw["triggerCondition"]["conditionPath"]: event for event in events}
                assert set(by_path) == {"", "0", "1"}
                assert sorted(event.windowStart for event in events) == [
                    base + 60000, base + 60000, base + 3 * 60000
                ]
                parent = by_path[""]
                assert parent.triggerId
                assert by_path["0"].raw["parentTriggerId"] == [parent.triggerId]
                assert by_path["1"].raw["parentTriggerId"] == [parent.triggerId]
            elif case == "parent_duration_switch":
                by_path = {event.raw["triggerCondition"]["conditionPath"]: event for event in events}
                assert set(by_path) == {"", "1"}
                assert by_path[""].windowStart == base + 60000
                assert by_path["1"].windowStart == base + 4 * 60000
                assert by_path[""].triggerId
                assert by_path["1"].raw["parentTriggerId"] == [by_path[""].triggerId]
            else:
                assert events[0].windowStart == base + 60000
                if case == "parent_calculated_open":
                    assert events[0].resultData
                    assert any(int(row.get("cnt", -1)) == 1 for row in events[0].resultData)
        finally:
            try:
                tdSql.execute(f"drop database {db}")
            finally:
                stop_notify_server_background()

    @pytest.mark.parametrize("case", ["whole_window", "start_count_after_progress", "zeroth_state"])
    def test_manual_recalc_state_progress_boundaries(self, tmp_path, case):
        """Publish state windows only from evidence inside the recalculation progress.

        Cover whole-window TRUE_FOR state opens, START(COUNT) delayed confirmation
        and zero-state open suppression.

        Catalog:
            - Streams:05-Notify:StateWindow

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7209777940

        History:
            - 2026-12-24 Added state progress boundary regressions
        """
        db = "recalc_state_boundary"
        stream = "s_recalc_state_boundary"
        base = 1764583200000
        if case == "whole_window":
            trigger = "state_window(c0) extend(0) true_for(count 2)"
            rows = [(1, 1), (4, 1), (6, 2), (10, 2)]
        elif case == "start_count_after_progress":
            trigger = "state_window(c0) extend(0) true_for(start(count 2))"
            rows = [(4, 1), (6, 1), (10, 1)]
        else:
            trigger = "state_window(c0) extend(0) zeroth_state(0)"
            rows = [(1, 0), (2, 1), (3, 2), (10, 2)]
        tdSql.execute(f"create database {db} vgroups 1")
        try:
            start_notify_server_background(port=12345, log_path=str(tmp_path))
            tdSql.execute(f"create table {db}.events (ts timestamp, c0 int)")
            values = " ".join(f"({base + minute * 60000}, {c0})" for minute, c0 in rows)
            tdSql.execute(f"insert into {db}.events values {values}")
            subscription = "window_open|window_close" if case == "zeroth_state" else "window_open"
            tdSql.execute(
                f"create stream {db}.{stream} {trigger} from {db}.events "
                "stream_options(fill_history|watermark(5m)) "
                f"notify('ws://localhost:12345/{case}') on({subscription})"
            )
            tdStream.checkStreamStatus(stream)
            tdSql.checkResultsByArray(
                "select history_progress_pct from information_schema.ins_streams "
                f"where stream_name = '{stream}'",
                [[100]],
                retry=60,
            )
            path = tmp_path / f"{case}.log"
            self._wait_events(path, [])
            finished = (
                "select count(*) from information_schema.ins_stream_recalculates "
                f"where stream_name = '{stream}' and status = 'Finished'"
            )
            end = f" to {base + 5 * 60000}" if case == "zeroth_state" else ""
            sql = f"recalculate stream {db}.{stream} from {base}{end} notify_options(notify_history)"
            tdSql.execute(sql)
            tdSql.checkResultsByArray(finished, [[1]], retry=60)
            if case == "whole_window":
                events = self._wait_events(path, ["WINDOW_OPEN"])
                assert events[0].windowStart == base + 60000
            elif case == "start_count_after_progress":
                events = self._wait_events(path, ["WINDOW_OPEN"])
                assert events[0].windowStart == base + 4 * 60000
                tdSql.execute(f"insert into {db}.events values ({base + 11 * 60000}, 2) ({base + 12 * 60000}, 2)")
                tdSql.execute(sql)
                tdSql.checkResultsByArray(finished, [[2]], retry=60)
                events = self._wait_events(path, ["WINDOW_OPEN", "WINDOW_OPEN"])
                assert events[1].windowStart == base + 4 * 60000
            else:
                events = self._wait_events_settled(path)
                assert events
                assert all(
                    event.raw.get("curState") != [0]
                    and event.raw.get("prevState") != [0]
                    and event.raw.get("nextState") != [0]
                    for event in events
                )
        finally:
            try:
                tdSql.execute(f"drop database {db}")
            finally:
                stop_notify_server_background()

    def _wait_events_settled(self, path, timeout=60):
        deadline = time.monotonic() + timeout
        events = []
        last_change = time.monotonic()
        while time.monotonic() < deadline:
            current = list(NotifyLog(path).events()) if os.path.exists(path) else []
            if len(current) != len(events):
                events = current
                last_change = time.monotonic()
            elif events and time.monotonic() - last_change >= 2:
                return events
            time.sleep(0.2)
        return events

    def _wait_events(self, path, expected, *, by_window=False, open_calc=False, event_filter=None):
        deadline = time.monotonic() + 60
        stable_since = None
        events = []
        while time.monotonic() < deadline:
            events = list(NotifyLog(path).events()) if os.path.exists(path) else []
            if event_filter is not None:
                events = [event for event in events if event_filter(event)]
            if open_calc:
                # The runner sends the calculated OPEN independently of the trigger's EOF CLOSE.
                events.sort(key=lambda event: event.eventType != "WINDOW_OPEN")
            if by_window:
                events.sort(key=lambda event: event.windowStart)
            observed = [event.eventType for event in events]
            assert len(observed) <= len(expected), observed
            if observed == expected:
                if stable_since is None:
                    stable_since = time.monotonic()
                if time.monotonic() - stable_since >= 2:
                    return events
            else:
                stable_since = None
            time.sleep(0.2)
        assert [event.eventType for event in events] == expected
        return events

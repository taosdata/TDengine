# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later

import os
import time

import pytest

from new_test_framework.utils import tdLog, tdSql, tdStream
from notify_check import NotifyLog
from stream_notify_server import start_notify_server_background, stop_notify_server_background


class TestEventHistoryFirstTail:
    updatecfgDict = {"streamTriggerMaxPendingParams": 2}

    @classmethod
    def setup_class(cls):
        tdStream.ensureSnode()

    @pytest.mark.parametrize("completed_state, expected_open", [(5, True), (0, False)])
    def test_partial_state_history_open_after_two_live_batches(
        self, completed_state, expected_open, tmp_path
    ):
        """A historical partial state emits OPEN only after live rows disambiguate it.

        1. Finish history with a partial key and send another partial key live.
        2. Complete the key as either nonzero or zero in a later batch.
        3. Verify the OPEN count and confirmed state in the notification.

        Catalog:
            - Streams:05-Notify:StateWindow

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None
        """
        tdStream.dropAllStreamsAndDbs()
        start_notify_server_background(port=12345, log_path=str(tmp_path))
        base = 1767196800000
        path = os.path.join(tmp_path, "partial.log")
        try:
            tdSql.prepare(dbname="history_partial_state", vgroups=1)
            tdSql.execute("create table src (ts timestamp, a int, b int)")
            tdSql.execute(f"insert into src values ({base},1,null)")
            tdSql.execute(
                "create stream s state_window(a,b) extend(0) zeroth_state(1,0) "
                "true_for(end(count 2)) "
                "from src stream_options(fill_history_first) "
                "notify('ws://localhost:12345/partial') on(window_open) "
                "notify_options(notify_history)"
            )
            tdStream.checkStreamStatus("s")
            self._wait_query(
                "select history_progress_pct from information_schema.ins_streams "
                "where db_name='history_partial_state' and stream_name='s'", [(100,)]
            )
            self._wait_events(path, [], count=0)
            tdSql.execute(f"insert into src values ({base + 1000},1,null)")
            self._wait_events(path, [], count=0)
            tdSql.execute(f"insert into src values ({base + 2000},1,{completed_state})")
            events = self._wait_events(path, ["WINDOW_OPEN"] if expected_open else [])
            if expected_open:
                assert events[0].windowStart == base
                assert events[0].raw["curState"] == [1, completed_state]
            else:
                # A later OPEN proves the live reader consumed the zero-state input.
                tdSql.execute(f"insert into src values ({base + 3000},1,5) ({base + 4000},1,5)")
                events = self._wait_events(path, ["WINDOW_OPEN"])
                assert events[0].windowStart == base + 3000
                assert events[0].raw["curState"] == [1, 5]
        finally:
            tdStream.dropAllStreamsAndDbs()
            stop_notify_server_background()

    @pytest.mark.parametrize(
        "virtual,qualified,notify,calculate,natural_close",
        [
            pytest.param(False, True, True, True, False, id="physical"),
            pytest.param(True, True, True, True, False, id="virtual"),
            pytest.param(True, False, True, True, False, id="short"),
            pytest.param(True, True, False, True, False, id="muted"),
            pytest.param(True, True, True, False, False, id="notify_only"),
            pytest.param(True, True, True, True, True, id="natural_close"),
        ],
    )
    def test_history_tail_closes_before_realtime(
        self, virtual, qualified, notify, calculate, natural_close, tmp_path
    ):
        """FILL_HISTORY_FIRST closes eligible EVENT tails without realtime input.

        Check historical boundaries, TRUE_FOR, notification subscriptions,
        calculation results and independent realtime and recalculation windows.

        Catalog:
            - Streams:05-Notify:EventWindow

        Since: v3.4.3.0

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7169527842

        History:
            - 2026-11-16 OpenAI Added historical EVENT tail regression
        """
        tdStream.dropAllStreamsAndDbs()
        start_notify_server_background(port=12345, log_path=str(tmp_path))
        base = 1735689600000
        rt = base + 3600000
        end = base + (660000 if natural_close else 600000)
        path = os.path.join(tmp_path, "tail.log")
        try:
            tdSql.prepare(dbname="history_tail", vgroups=1)
            tdSql.execute("create table src (ts timestamp, v int)")
            source = "src"
            if virtual:
                tdSql.execute("create vtable vt (ts timestamp, v int from src.v)")
                source = "vt"
            tdSql.execute(f"insert into src values ({base},1) ({base+20000},1) ({base+600000},1)")
            if natural_close:
                tdSql.execute(f"insert into src values ({base+660000},0) ({base+680000},0)")
            duration = "10m" if qualified else "11m"
            notify_options = "notify_options(notify_history)" if notify else ""
            query = (
                "into result as select _twstart ts, _twend wend, _twrownum wrows, count(*) cnt "
                f"from {source} where ts>=_twstart and ts<_twend"
                if calculate else ""
            )
            tdSql.execute(
                "create stream s event_window(start with v>0 end with v<=0) "
                f"true_for({duration},start(20s),end(20s)) from {source} "
                "stream_options(fill_history_first|event_type(window_close)|ignore_disorder) "
                "notify('ws://localhost:12345/tail') on(window_open|window_close) "
                f"{notify_options} {query}"
            )
            tdStream.checkStreamStatus("s")
            self._wait_query(
                "select history_progress_pct from information_schema.ins_streams "
                "where db_name='history_tail' and stream_name='s'", [(100,)]
            )
            expected = ["WINDOW_OPEN", "WINDOW_CLOSE"] if qualified and notify else []
            events = self._wait_events(path, expected)
            if expected:
                assert events[0].windowStart == events[1].windowStart == base
                assert events[1].windowEnd == end
                assert events[0].triggerId == events[1].triggerId
                if not natural_close:
                    assert events[1].raw["triggerCondition"]["fieldValues"] == {}
            if calculate and qualified:
                rows = [(base, end, 4 if natural_close else 3, 3 if natural_close else 2)]
                self._wait_query("select cast(ts as bigint), cast(wend as bigint), wrows, cnt from result", rows)
            elif calculate:
                self._wait_query(
                    "select table_name from information_schema.ins_tables "
                    "where db_name='history_tail' and table_name='result'", []
                )

            if virtual and qualified and notify and calculate and not natural_close:
                # A bounded recalculation with no END row must remain open.
                tdSql.execute(f"recalculate stream history_tail.s from {base} to {base+600000}")
                self._wait_query(
                    "select status, progress from information_schema.ins_stream_recalculates "
                    "where stream_name='s'", [("Finished", "100%")]
                )
                expected += ["WINDOW_OPEN"]
                self._wait_events(path, expected)
                tdSql.execute(f"insert into src values ({rt},1) ({rt+20000},1) ({rt+600000},1)")
                expected += ["WINDOW_OPEN"]
                self._wait_events(path, expected)
                tdSql.execute(f"insert into src values ({rt+660000},0) ({rt+680000},0)")
                expected += ["WINDOW_CLOSE"]
                events = self._wait_events(path, expected)
                assert events[-2].triggerId == events[-1].triggerId != events[0].triggerId
                assert events[-1].windowStart == rt
                assert events[-1].windowEnd == rt + 660000
                self._wait_query(
                    "select cast(ts as bigint), cast(wend as bigint), wrows, cnt from result order by ts",
                    [(base, end, 3, 2), (rt, rt+660000, 4, 3)],
                )
        finally:
            tdStream.dropAllStreamsAndDbs()
            stop_notify_server_background()

    @pytest.mark.parametrize(
        "nested,switch_at_tail,calculate",
        [
            pytest.param(False, False, False, id="flat"),
            pytest.param(True, False, False, id="tree"),
            pytest.param(False, True, False, id="flat_tail_switch_notify"),
            pytest.param(False, True, True, id="flat_tail_switch_calc"),
        ],
    )
    @pytest.mark.parametrize("fill", ["fill_history", "fill_history_first"])
    def test_history_tail_closes_condition_tree(self, nested, switch_at_tail, calculate, fill, tmp_path):
        """Close historical EVENT parent and leaf tails with matching identities.

        Switch START conditions before the tail, then verify every OPEN has one
        CLOSE with the same condition path and parent identity. A switch on the
        final row must advance both the parent notification and calculation end.

        Catalog:
            - Streams:05-Notify:EventWindow

        Since: v3.4.3.0

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7169527842

        History:
            - 2026-11-16 OpenAI Added condition tree tail regression
        """
        tdStream.dropAllStreamsAndDbs()
        start_notify_server_background(port=12345, log_path=str(tmp_path))
        base = 1735689600000
        end = base + (20000 if switch_at_tail else 600000)
        path = os.path.join(tmp_path, "tail.log")
        try:
            tdSql.prepare(dbname="history_tail_tree", vgroups=1)
            tdSql.execute("create table src (ts timestamp, v int)")
            tdSql.execute(f"insert into src values ({base},1) ({base+20000},2)")
            if not switch_at_tail:
                tdSql.execute(f"insert into src values ({base+600000},2)")
            conditions = "(v=1,(v=2,v=3))" if nested else "(v=1,v=2)"
            # Row count distinguishes the parent and first child at the same start.
            # Avoid _event_condition_path, which would select the tree engine.
            query = (
                "into result (ts, wrows primary key, wend, cnt) "
                "as select _twstart, _twrownum, _twend, count(*) "
                "from src where ts>=_twstart and ts<=_twend"
                if calculate else ""
            )
            tdSql.execute(
                f"create stream s event_window(start with {conditions} end with v=0) from src "
                f"stream_options({fill}|event_type(window_close)|ignore_disorder) "
                "notify('ws://localhost:12345/tail') on(window_open|window_close) "
                f"notify_options(notify_history) {query}"
            )
            tdStream.checkStreamStatus("s")
            self._wait_query(
                "select history_progress_pct from information_schema.ins_streams "
                "where db_name='history_tail_tree' and stream_name='s'", [(100,)]
            )
            window_count = 4 if nested else 3
            events = self._wait_events(path, None, count=window_count * 2)
            opens = {e.triggerId: e for e in events if e.eventType == "WINDOW_OPEN"}
            closes = {e.triggerId: e for e in events if e.eventType == "WINDOW_CLOSE"}
            assert len(opens) == len(closes) == window_count
            assert opens.keys() == closes.keys()
            bounds = sorted((e.windowStart, e.windowEnd) for e in closes.values())
            expected_bounds = [(base, base), (base, end), (base+20000, end)]
            if nested:
                expected_bounds.append((base+20000, end))
            assert bounds == expected_bounds
            for trigger_id, close in closes.items():
                opening = opens[trigger_id]
                assert opening.raw["triggerCondition"]["conditionPath"] == close.raw["triggerCondition"]["conditionPath"]
                assert opening.raw["parentTriggerId"] == close.raw["parentTriggerId"]
            if calculate:
                self._wait_query(
                    "select cast(ts as bigint), wrows, cast(wend as bigint), cnt from result order by ts, wrows",
                    [(base, 1, base, 1), (base, 2, end, 2), (end, 1, end, 1)],
                )
        finally:
            tdStream.dropAllStreamsAndDbs()
            stop_notify_server_background()

    @pytest.mark.parametrize(
        "trigger,windows",
        [
            pytest.param("event_window(start with v=1 end with v=0)", [(500, 700, 3)], id="event"),
            pytest.param("state_window(v, label) true_for(count 3)", [(500, 700, 3)], id="state"),
            pytest.param("session(ts,5s)", [(500, 700, 3)], id="session"),
            pytest.param("interval(10s)", [(-10000, 0, 1), (0, 10000, 3)], id="interval"),
            pytest.param("interval(2s) sliding(1s)",
                         [(-1000, 1000, 3), (0, 2000, 3)],
                         id="overlapping_intervals"),
        ],
    )
    @pytest.mark.parametrize("calculate", [True, False], ids=["result", "notify_only"])
    def test_fill_history_closes_last_window(self, trigger, windows, calculate, tmp_path):
        """Close the last eligible history window before any realtime input.

        Check the output row and the CLOSE notification for the same window.

        Catalog:
            - Streams:05-Notify:History

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        History:
            - 2026-11-30 Added ordinary backfill tail coverage
        """
        base = 1735689600000
        is_state = trigger.startswith("state_window")
        notify_events = "window_open|window_close" if is_state else "window_close"
        output = "into result as select _twstart ts, _twend wend, count(*) cnt from %%trows" if calculate else ""
        start_notify_server_background(port=12345, log_path=str(tmp_path))
        try:
            tdSql.prepare(dbname="fill_tail", vgroups=1)
            tdSql.execute("create table src (ts timestamp, v int, label varchar(16))")
            if trigger == "interval(10s)":
                tdSql.execute(f"insert into src values ({base-9500},1,'on')")
            tdSql.execute(f"insert into src values ({base+500},1,'on') ({base+600},1,'on') ({base+700},1,'on')")
            tdSql.execute(
                f"create stream s {trigger} from src stream_options(fill_history|event_type(window_close)) "
                f"notify('ws://localhost:12345/tail') on({notify_events}) notify_options(notify_history) {output}"
            )
            self._wait_query(
                "select history_progress_pct from information_schema.ins_streams "
                "where db_name='fill_tail' and stream_name='s'", [(100,)]
            )
            expected = (["WINDOW_OPEN"] if is_state else []) + ["WINDOW_CLOSE"] * len(windows)
            events = self._wait_events(os.path.join(tmp_path, "tail.log"), expected)
            closes = [event for event in events if event.eventType == "WINDOW_CLOSE"]
            # Direct interval notifications use the last included tick of the window.
            end_offset = -1 if trigger.startswith("interval(") and not calculate else 0
            assert sorted((e.windowStart, e.windowEnd) for e in closes) == [
                (base+s, base+e+end_offset) for s, e, _ in windows
            ]
            if is_state:
                close, = closes
                assert close.triggerId == events[0].triggerId
                assert close.raw["curState"] == [1, "on"]
                assert close.raw["nextState"] == [None, None]
            if calculate:
                self._wait_query(
                    "select cast(ts as bigint), cast(wend as bigint), cnt from result order by ts",
                    [(base+s, base+e, count) for s, e, count in windows],
                )
        finally:
            tdStream.dropAllStreamsAndDbs()
            stop_notify_server_background()

    @pytest.mark.parametrize("interval", [True, False], ids=["interval", "event"])
    def test_grouped_tail_close(self, interval, tmp_path):
        """Close historical windows across groups with different last timestamps.

        Check empty interval filtering, natural and forced interval ends, and
        completion of EVENT groups above the pending-parameter watermark.

        Catalog:
            - Streams:05-Notify:History

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        History:
            - 2026-12-01 Added grouped tail regression
        """
        base = 1735689600000
        start_notify_server_background(port=12345, log_path=str(tmp_path))
        try:
            tdSql.prepare(dbname="grouped_tail", vgroups=1)
            tdSql.execute("create stable src (ts timestamp, v int) tags (id int)")
            for i in range(6):
                tdSql.execute(f"create table t{i} using src tags({i})")
                tdSql.execute(f"insert into t{i} values ({base+i},1)")
            tdSql.execute(f"insert into t0 values ({base+1500},1)")
            trigger = "interval(1s)" if interval else "event_window(start with v=1 end with v=0)"
            options = "fill_history|ignore_nodata_trigger" if interval else "fill_history"
            output = "" if interval else "into result as select _twstart ts, count(*) n from %%trows"
            tdSql.execute(
                f"create stream s {trigger} from src partition by tbname "
                f"stream_options({options}|event_type(window_close)) "
                f"notify('ws://localhost:12345/tail') on(window_close) notify_options(notify_history) {output}"
            )
            bounds = ([(base, base+999)] * 6 + [(base+1000, base+1999)] if interval else
                      [(base, base+1500)] + [(base+i, base+i) for i in range(1, 6)])
            events = self._wait_events(os.path.join(tmp_path, "tail.log"), ["WINDOW_CLOSE"] * len(bounds))
            assert sorted((e.windowStart, e.windowEnd) for e in events) == sorted(bounds)
            assert len({e.raw["groupId"] for e in events}) == 6
            if not interval:
                self._wait_query("select n from result order by ts", [(2,)] + [(1,)] * 5)
        finally:
            tdStream.dropAllStreamsAndDbs()
            stop_notify_server_background()

    @pytest.mark.parametrize("start", ["v=1", "v=1 true_for(count 1)"], ids=["scalar", "condition_tree"])
    @pytest.mark.parametrize("same_batch", [False, True], ids=["split", "same_batch"])
    def test_fill_history_first_live_close(self, start, same_batch, tmp_path):
        """Recalculate the first live EVENT window and keep its realtime CLOSE.

        Check the realtime, historical and next window bounds in the result
        table and in CLOSE notifications after subscriber deduplication.

        Catalog:
            - Streams:05-Notify:EventWindow

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7180498301

        History:
            - 2026-11-26 Added first live CLOSE regression
        """
        base = 1735689600000
        path = os.path.join(tmp_path, "live.log")
        start_notify_server_background(port=12345, log_path=str(tmp_path))
        try:
            tdSql.prepare(dbname="first_live_close", vgroups=1)
            tdSql.execute("create table src (ts timestamp, v int)")
            tdSql.execute(f"insert into src values ({base},1) ({base+1000},1)")
            tdSql.execute(
                f"create stream s event_window(start with {start} end with v=0) from src "
                "stream_options(fill_history|ignore_disorder|event_type(window_close)) "
                "notify('ws://localhost:12345/live') on(window_close) notify_options(notify_history) "
                "into result as select _twstart ts, _twend wend, count(*) cnt "
                "from src where ts>=_twstart and ts<=_twend"
            )
            tdStream.checkStreamStatus("s")
            self._wait_query(
                "select history_progress_pct from information_schema.ins_streams "
                "where db_name='first_live_close' and stream_name='s'", [(100,)]
            )
            rows = "select cast(ts as bigint), cast(wend as bigint), cnt from result order by ts"
            first_values = f"({base+3000},1) ({base+4000},1) ({base+5000},0)"
            next_values = f"({base+6000},1) ({base+7000},0)"
            first = [(base, base+5000, 5), (base+3000, base+5000, 3)]
            if same_batch:
                tdSql.execute(f"insert into src values {first_values} {next_values}")
            else:
                tdSql.execute(f"insert into src values {first_values}")
                self._wait_query(rows, first)
                tdSql.execute(f"insert into src values {next_values}")
            expected = first + [(base+6000, base+7000, 2)]
            self._wait_query(rows, expected)
            closes = self._wait_events(path, ["WINDOW_CLOSE"] * (len(expected) + 1), deduplicate=True)
            expected_bounds = [(base, base + 1000)] + [(s, e) for s, e, _ in expected]
            assert sorted((e.windowStart, e.windowEnd) for e in closes) == expected_bounds
            assert len({e.triggerId for e in closes if e.windowStart == base}) == 1
        finally:
            tdStream.dropAllStreamsAndDbs()
            stop_notify_server_background()

    def _wait_query(self, sql, expected):
        for _ in range(300):
            tdSql.query(sql)
            if tdSql.queryRows == len(expected) and all(
                tdSql.checkData(row, col, value, exit=False)
                for row, values in enumerate(expected) for col, value in enumerate(values)
            ):
                return
            time.sleep(0.2)
        tdSql.checkRows(len(expected))
        for row, values in enumerate(expected):
            for col, value in enumerate(values):
                tdSql.checkData(row, col, value)

    def _wait_events(self, path, expected, count=None, *, deduplicate=False):
        count = len(expected) if count is None else count
        deadline = time.monotonic() + 60
        stable_since = None
        events = []
        while time.monotonic() < deadline:
            events = list(NotifyLog(path).events()) if os.path.exists(path) else []
            if deduplicate:
                starts = {}
                by_id = {}
                for event in events:
                    assert event.triggerId
                    assert starts.setdefault(event.triggerId, event.windowStart) == event.windowStart
                    by_id.setdefault((event.eventType, event.triggerId, event.windowEnd), event)
                events = list(by_id.values())
            observed = [e.eventType for e in events]
            assert len(events) <= count, [e.raw for e in events]
            if len(events) == count and (expected is None or observed == expected):
                if stable_since is None:
                    stable_since = time.monotonic()
                if time.monotonic() - stable_since >= 2:
                    tdLog.info(f"history tail notifications: {[e.raw for e in events]}")
                    return events
            else:
                stable_since = None
            time.sleep(0.2)
        assert len(events) == count, [e.raw for e in events]
        assert expected is None or [e.eventType for e in events] == expected
        return events

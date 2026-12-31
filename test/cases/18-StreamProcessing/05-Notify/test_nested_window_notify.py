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

import json
import os
import re
import shutil
import time

from new_test_framework.utils import tdLog, tdSql, tdStream
from notify_check import NotifyLog, expect_event
from stream_notify_server import (
    start_notify_server_background,
    stop_notify_server_background,
)


CALLER_DIR = os.path.dirname(os.path.realpath(__file__))
NOTIFY_RESULT_DIR = os.path.join(CALLER_DIR, "notify_result_tmp")
NOTIFY_PORT = 12345


class TestNestedWindowNotify:
    RETRY_SECONDS = 60
    STABLE_SECONDS = 3

    @classmethod
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdStream.createSnode()

    def test_same_leaf_range_in_different_lineage_has_distinct_trigger_id(self):
        """Nested notifications distinguish equal leaf ranges by lineage.

        Validate same leaf range in different lineage has distinct trigger id behavior.

        Catalog:
            - Streams:05-Notify:NestedWindow

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-08-16 GPT-5 Added P0 nested lineage notification coverage
        """
        self._run_isolated("nw_notify_lineage", self._check_distinct_lineage_ids)

    def test_same_leaf_open_close_reuses_trigger_id(self):
        """Nested leaf OPEN and CLOSE reuse one trigger identifier.

        Validate same leaf open close reuses trigger id behavior.

        Catalog:
            - Streams:05-Notify:NestedWindow

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-08-16 GPT-5 Added P0 nested OPEN/CLOSE identity coverage
        """
        self._run_isolated("nw_notify_pair", self._check_open_close_id)

    def test_nested_multi_start_event_preserves_parent_child_ids(self):
        """Nested multi-start EVENT notifications preserve child parent IDs.

        Validate nested multi start event preserves parent child ids behavior.

        Catalog:
            - Streams:05-Notify:NestedWindow

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-08-16 GPT-5 Added P0 nested multi-start EVENT coverage
        """
        self._run_isolated("nw_notify_event", self._check_multi_start_event_ids)

    def test_nested_event_history_result_batches(self):
        """Deliver every matching row of a nested event window across result blocks.

        Check window identity, filtered offsets and the final batch before moving
        from a large historical window with a filtered tail to a small window.

        Catalog:
            - Streams:05-Notify:NestedWindow

        Since: v3.4.5.0

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7266524258

        History:
            - 2026-12-29 Added multi-block history notification coverage
        """
        self._run_isolated("nw_batches", self._check_event_batches)

    def test_result_batches_across_trigger_types(self):
        """Keep batch offsets and completion flags independent of the trigger.

        Check filtered gaps, a filtered tail and the next window for both
        single-window and external-window execution.

        Catalog:
            - Streams:05-Notify:NestedWindow

        Since: v3.4.5.0

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7266524258

        History:
            - 2026-12-30 Added cross-trigger notification coverage
        """
        self._run_isolated("result_batches", self._check_trigger_batches)

    def test_overlapping_window_batches(self):
        """Keep all rows and independent batch offsets for overlapping intervals.

        Verify both windows when a result block contains the later window
        followed by the earlier one, and when their blocks alternate.

        Catalog:
            - Streams:05-Notify:NestedWindow

        Since: v3.4.5.0

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7266524258

        History:
            - 2026-12-30 Added overlapping interval notification coverage
        """
        self._run_isolated("overlap", self._check_overlapping_batches)

    def test_nested_event_persisted_batch_gap(self):
        """Expose a missing batch in the offsets of a persisted nested event.

        Only the first and last batches fit in the notification table. The
        next window must still start at offset zero.

        Catalog:
            - Streams:05-Notify:NestedWindow

        Since: v3.4.5.0

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7266524258

        History:
            - 2026-12-29 Added coverage for oversized persist-only batches
        """
        tdStream.dropAllStreamsAndDbs()
        try:
            tdSql.execute("create database nw_notices vgroups 1 precision 'us'")
            first, second = self._create_event_batches(
                "notify() on(window_close) where seq_no = 4 or (seq_no >= 4096 and seq_no <= 8192) "
                "notify_options(notify_history) notify_persist('nw_notices')"
            )

            def persisted_events():
                return [event for (msg,) in tdSql.queryResult for event in json.loads(msg)["events"]]

            tdSql.checkResultsByFunc(
                "select msg from nw_notices.stream_notifications order by ts",
                lambda: len(persisted_events()) >= 3,
                retry=self.RETRY_SECONDS,
            )
            events = persisted_events()
            assert [e["windowStart"] for e in events] == [first, first, second]
            assert events[0]["triggerId"] == events[1]["triggerId"] != events[2]["triggerId"]
            results = [e["result"] for e in events]
            assert [[row["seq_no"] for row in r["data"]] for r in results] == [[4], [8192], [4]]
            assert [(r["curOffset"], r["curSize"], r["finish"]) for r in results] == [
                (0, 1, False),
                (4097, 1, True),
                (0, 1, True),
            ]
        finally:
            tdStream.dropAllStreamsAndDbs()

    def test_calc_notify_only_does_not_write_result(self):
        """Nested CALC_NOTIFY_ONLY notifies without writing a result table.

        Validate calc notify only does not write result behavior.

        Catalog:
            - Streams:05-Notify:NestedWindow

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-08-16 GPT-5 Added P0 nested notify-only coverage
        """
        self._run_isolated("nw_notify_only", self._check_calc_notify_only)

    def _run_isolated(self, log_name, scenario):
        tdStream.dropAllStreamsAndDbs()
        self._reset_notify_dir()
        start_notify_server_background(port=NOTIFY_PORT, log_path=NOTIFY_RESULT_DIR)
        time.sleep(1)
        log_path = os.path.join(NOTIFY_RESULT_DIR, f"{log_name}.log")
        try:
            scenario(log_path)
        finally:
            stop_notify_server_background()
            tdStream.dropAllStreamsAndDbs()

    def _check_distinct_lineage_ids(self, log_path):
        tdSql.executes(
            [
                "create database nw_notify_lineage vgroups 1",
                "create table nw_notify_lineage.src "
                "(ts timestamp,parent varchar(8),v int)",
                "create stream nw_notify_lineage.s_lineage window ("
                "state_window(parent) extend(1) as w_parent,"
                "interval(10s) sliding(10s) as w_leaf) "
                "from nw_notify_lineage.src stream_options("
                "event_type(window_close)|flush_on_outer_close) "
                f"notify('ws://localhost:{NOTIFY_PORT}/nw_notify_lineage') "
                "on(window_close) into nw_notify_lineage.r_lineage "
                "(leaf_start,parent_key primary key,leaf_end,parent_start,"
                "members,total) as "
                "select w_leaf._twstart,cast(w_parent._twstart as bigint),"
                "w_leaf._twend,w_parent._twstart,count(*),sum(v) "
                "from %%trows",
            ]
        )
        tdStream.checkStreamStatus("s_lineage")
        tdSql.execute(
            "insert into nw_notify_lineage.src values "
            "('2025-08-16 00:20:00','A',10) "
            "('2025-08-16 00:20:01','A',20) "
            "('2025-08-16 00:20:02','B',100) "
            "('2025-08-16 00:20:03','A',1000) "
            "('2025-08-16 00:20:04','A',2000) "
            "('2025-08-16 00:20:05','C',10000)"
        )

        self._wait_stable_exact_rows(
            "select leaf_start,leaf_end,parent_start,members,total "
            "from nw_notify_lineage.r_lineage order by parent_start",
            [
                (
                    "2025-08-16 00:20:00",
                    "2025-08-16 00:20:09.999000",
                    "2025-08-16 00:20:00",
                    2,
                    30,
                ),
                (
                    "2025-08-16 00:20:00",
                    "2025-08-16 00:20:09.999000",
                    "2025-08-16 00:20:02",
                    1,
                    100,
                ),
                (
                    "2025-08-16 00:20:00",
                    "2025-08-16 00:20:09.999000",
                    "2025-08-16 00:20:03",
                    2,
                    3000,
                ),
            ],
        )
        events = self._wait_stable_event_count(log_path, 3)
        expected_start = 1755274800000
        expected_end = 1755274809999
        assert all(event.get("eventType") == "WINDOW_CLOSE" for event in events), events
        assert all(event.get("triggerType") == "Interval" for event in events), events
        assert all(event.get("windowStart") == expected_start for event in events), events
        assert all(event.get("windowEnd") == expected_end for event in events), events
        assert all(event.get("tableName") == "r_lineage" for event in events), events

        payload_rows = []
        for event in events:
            rows = (event.get("result") or {}).get("data") or []
            assert len(rows) == 1, event
            row = rows[0]
            payload_rows.append(
                (
                    row.get("leaf_start"),
                    row.get("leaf_end"),
                    row.get("parent_start"),
                    row.get("members"),
                    row.get("total"),
                )
            )
        assert sorted(payload_rows, key=lambda row: row[2]) == [
            (expected_start, expected_end, 1755274800000, 2, 30),
            (expected_start, expected_end, 1755274802000, 1, 100),
            (expected_start, expected_end, 1755274803000, 2, 3000),
        ], events
        trigger_ids = [event.get("triggerId") for event in events]
        self._assert_canonical_trigger_ids(trigger_ids)
        assert len(set(trigger_ids)) == 3, events

    def _check_open_close_id(self, log_path):
        tdSql.executes(
            [
                "create database nw_notify_pair vgroups 1",
                "create table nw_notify_pair.src "
                "(ts timestamp,parent varchar(8),v int)",
                "create stream nw_notify_pair.s_pair window ("
                "state_window(parent) extend(1) as w_parent,"
                "count_window(2,2) as w_leaf) from nw_notify_pair.src "
                "stream_options(event_type(window_open|window_close)) "
                f"notify('ws://localhost:{NOTIFY_PORT}/nw_notify_pair') "
                "on(window_open|window_close) into nw_notify_pair.r_pair "
                "(leaf_start,parent_start,members,total) as "
                "select w_leaf._twstart,w_parent._twstart,count(*),sum(v) "
                "from nw_notify_pair.src where ts>=_twstart and ts<=_twend",
            ]
        )
        tdStream.checkStreamStatus("s_pair")
        tdSql.execute(
            "insert into nw_notify_pair.src values "
            "('2025-08-16 00:30:00','A',10) "
            "('2025-08-16 00:30:01','A',20)"
        )

        events = self._wait_stable_event_count(log_path, 2)
        assert [event.get("eventType") for event in events] == [
            "WINDOW_OPEN",
            "WINDOW_CLOSE",
        ], events
        assert all(event.get("triggerType") == "Count" for event in events), events
        assert all(event.get("windowStart") == 1755275400000 for event in events), events
        trigger_ids = [event.get("triggerId") for event in events]
        self._assert_canonical_trigger_ids(trigger_ids)
        assert trigger_ids[0] == trigger_ids[1], events

    def _check_multi_start_event_ids(self, log_path):
        tdSql.executes(
            [
                "create database nw_notify_event vgroups 1",
                "create table nw_notify_event.src "
                "(ts timestamp,scope varchar(8),start_a int,start_b int)",
                "create stream nw_notify_event.s_event window ("
                "state_window(scope) extend(1) as w_parent,"
                "event_window(start with (start_a=1,start_b=1)) as w_leaf) "
                "from nw_notify_event.src stream_options("
                "event_type(window_open|window_close)) "
                f"notify('ws://localhost:{NOTIFY_PORT}/nw_notify_event') "
                "on(window_open|window_close) into nw_notify_event.r_event "
                "(leaf_start,parent_start,members) as "
                "select w_leaf._twstart,w_parent._twstart,count(*) "
                "from nw_notify_event.src where ts>=_twstart and ts<=_twend",
            ]
        )
        tdStream.checkStreamStatus("s_event")
        tdSql.execute(
            "insert into nw_notify_event.src values "
            "('2025-08-16 00:40:00','A',1,0)"
        )
        self._wait_event_count(log_path, 1)
        tdSql.execute(
            "insert into nw_notify_event.src values "
            "('2025-08-16 00:40:01','A',0,1)"
        )

        events = self._wait_stable_event_count(log_path, 4)
        actual = [self._subevent_key(event) for event in events]
        expected = [
            ("WINDOW_OPEN", -1, "", 1755276000000),
            ("WINDOW_OPEN", 0, "0", 1755276000000),
            ("WINDOW_CLOSE", 0, "0", 1755276000000),
            ("WINDOW_OPEN", 1, "1", 1755276001000),
        ]
        assert actual == expected, events
        assert all(event.get("triggerType") == "Event" for event in events), events

        parent_id = events[0].get("triggerId")
        first_child_id = events[1].get("triggerId")
        second_child_id = events[3].get("triggerId")
        self._assert_canonical_trigger_ids(
            [parent_id, first_child_id, events[2].get("triggerId"), second_child_id]
        )
        assert first_child_id != parent_id, events
        assert second_child_id not in (parent_id, first_child_id), events
        assert events[2].get("triggerId") == first_child_id, events
        assert all(
            event.get("parentTriggerId") == parent_id for event in events[1:]
        ), events

    def _create_event_batches(self, notify_clause):
        tdSql.prepare(dbname="nw_batches", vgroups=1)
        tdSql.executes(
            [
                "create table lots (ts timestamp, lot int)",
                "create table readings (ts timestamp, temp int, seq_no int)",
                "create stable meters (ts timestamp, lot int, temp int, seq_no int) tags(site int) virtual 1",
                "create vtable meter (lots.lot, readings.temp, readings.seq_no) using meters tags(1)",
            ]
        )
        first = 1796140800000
        second = first + 9100000
        tdSql.execute(f"insert into lots values ({first},1) ({second},2) ({second + 30000},3)")
        for start, count in [(first, 9000), (second, 16)]:
            values = " ".join(f"({start + i * 1000},220,{i})" for i in range(count))
            tdSql.execute(f"insert into readings values {values} ({start + count * 1000},140,-1)")
        tdSql.execute(f"insert into readings values ({second + 30000},140,-1) ({second + 90000},140,-1)")
        rules = "lot:PREV(30d):;temp:PREV(30d):;seq_no:PREV(30d):"
        tdSql.execute(
            "create stream s_batches window(state_window(lot) extend(1) as outer_win, "
            "event_window(start with temp >= 200 end with temp < 200) true_for(start(10s)) as leaf) "
            f"from table(time_align(table meters, '{rules}')) partition by tbname "
            "stream_options(fill_history|flush_on_outer_close|calc_notify_only|event_type(window_close)) "
            f"{notify_clause} "
            f"as select _c0 as sample_ts, seq_no from table(time_align(table %%tbname, '{rules}')) "
            "where _c0 >= _twstart and _c0 < _twend and temp >= 200"
        )
        tdSql.checkResultsByFunc(
            "select status, history_progress_pct from information_schema.ins_streams where stream_name='s_batches'",
            lambda: tdSql.getData(0, 0) == "Failed"
            or (tdSql.getData(0, 0) == "Running" and tdSql.getData(0, 1) == 100),
            retry=self.RETRY_SECONDS,
        )
        tdSql.checkData(0, 0, "Running")
        return first, second

    def _check_event_batches(self, log_path):
        first, second = self._create_event_batches(
            f"notify('ws://localhost:{NOTIFY_PORT}/nw_batches') on(window_close) "
            "where seq_no >= 4 and seq_no < 8000 notify_options(notify_history)"
        )
        expect_event(log_path, eventType="WINDOW_CLOSE", windowStart=second, retries=self.RETRY_SECONDS)
        events = self._load_events(log_path)
        assert all(e["windowIndex"] == -1 for e in events)
        trigger_ids = self._assert_result_batches(events, first, second, list(range(4, 8000)), list(range(4, 16)))
        self._assert_canonical_trigger_ids(trigger_ids)

    def _check_trigger_batches(self, log_path):
        tdSql.prepare(dbname="result_batches", vgroups=1)
        first = 1796140800000
        second = first + 60000
        tdSql.executes(
            [
                "create table tick (ts timestamp, lot int, hot int)",
                "create table samples (ts timestamp, seq_no int)",
                f"insert into tick values ({first},1,1) ({first + 25000},1,0) "
                f"({second},2,1) ({second + 20},2,0) ({second + 60000},3,1) ({second + 85000},3,0)",
            ]
        )
        for start, count in [(first, 25000), (second, 20)]:
            for pos in range(0, count, 2500):
                values = " ".join(f"({start + i},{i})" for i in range(pos, min(pos + 2500, count)))
                tdSql.execute(f"insert into samples values {values}")
        tdSql.execute("flush database result_batches")

        # ORDER BY also exercises execution without the external window operator.
        triggers = [
            ("single_event", "event_window(start with hot=1 end with hot=0)", " order by ts"),
            ("single_count", "count_window(2)", ""),
            ("single_state", "state_window(hot) extend(1)", ""),
            ("single_interval", "interval(60s)", ""),
            ("nested_count", "window(state_window(lot) extend(1) as outer_win, count_window(2) as leaf)", " order by ts"),
            ("nested_state", "window(state_window(lot) extend(1) as outer_win, state_window(hot) extend(1) as leaf)", ""),
        ]
        for name, trigger, order in triggers:
            tdSql.execute(
                f"create stream {name} {trigger} from tick "
                "stream_options(fill_history|calc_notify_only|event_type(window_close)) "
                f"notify('ws://localhost:{NOTIFY_PORT}/result_batches') on(window_close) "
                "where (seq_no >= 4 and seq_no < 18) or (seq_no >= 16120 and seq_no < 19654) "
                "notify_options(notify_history) "
                f"as select ts, seq_no from samples where ts >= _twstart and ts < _twend{order}"
            )

        for name, _, _ in triggers:
            stream = f"result_batches.{name}"
            expect_event(log_path, streamName=stream, windowStart=second, retries=self.RETRY_SECONDS)
            events = [e.raw for e in NotifyLog(log_path).find(streamName=stream)]
            short = list(range(4, 18))
            self._assert_result_batches(events, first, second, short + list(range(16120, 19654)), short)

    def _check_overlapping_batches(self, log_path):
        tdSql.prepare(dbname="nw_overlap", vgroups=1)
        first = 1796140800000
        second = first + 60000
        tdSql.execute("create table tick (ts timestamp, v int)")
        tdSql.execute(f"insert into tick values ({second},1) ({first + 179999},2) ({first + 180000},3)")
        # Put a prefix in the first interval only and all remaining rows in both.
        cases = [("mixed", 4896, 1096), ("alternating", 8192, 0)]
        for name, count, prefix in cases:
            tdSql.execute(f"create table samples_{name} (ts timestamp, seq_no int)")
            for pos in range(0, count, 2000):
                values = " ".join(f"({second - prefix + i},{i})" for i in range(pos, min(pos + 2000, count)))
                tdSql.execute(f"insert into samples_{name} values {values}")
        tdSql.execute("flush database nw_overlap")

        for name, _, _ in cases:
            tdSql.execute(
                f"create stream s_{name} interval(120s) sliding(60s) from tick "
                "stream_options(fill_history|calc_notify_only|event_type(window_close)) "
                f"notify('ws://localhost:{NOTIFY_PORT}/overlap') on(window_close) notify_options(notify_history) "
                f"as select ts, seq_no from samples_{name} where ts >= _twstart and ts < _twend"
            )
        self._wait_stable_event_count(log_path, 8)
        for name, count, prefix in cases:
            events = [e.raw for e in NotifyLog(log_path).find(streamName=f"nw_overlap.s_{name}")]
            self._assert_result_batches(
                events, first, second, list(range(count)), list(range(prefix, count)), split_second=True
            )

    @staticmethod
    def _assert_result_batches(events, first, second, first_rows, second_rows, split_second=False):
        assert {e["windowStart"] for e in events} == {first, second}
        trigger_ids = []
        for start, expected in [(first, first_rows), (second, second_rows)]:
            batches = [e for e in events if e["windowStart"] == start]
            if start == first or split_second:
                assert len(batches) > 1
            else:
                assert len(batches) == 1
            trigger_ids.append(batches[0]["triggerId"])
            samples = []
            for i, event in enumerate(batches):
                assert event["eventType"] == "WINDOW_CLOSE"
                assert event["triggerId"] == trigger_ids[-1]
                result = event["result"]
                assert result["curOffset"] == len(samples)
                assert result["curSize"] == len(result["data"]) > 0
                assert result["finish"] is (i == len(batches) - 1)
                samples.extend(row["seq_no"] for row in result["data"])
            assert samples == expected
        assert trigger_ids[0] != trigger_ids[1]
        return trigger_ids

    def _check_calc_notify_only(self, log_path):
        tdSql.executes(
            [
                "create database nw_notify_only vgroups 1",
                "create table nw_notify_only.src "
                "(ts timestamp,scope varchar(8),v int)",
                "create stream nw_notify_only.s_notify_only window ("
                "state_window(scope) extend(1) as w_parent,"
                "count_window(1,1) as w_leaf) from nw_notify_only.src "
                "stream_options(calc_notify_only|event_type(window_close)) "
                f"notify('ws://localhost:{NOTIFY_PORT}/nw_notify_only') "
                "on(window_close) into nw_notify_only.r_notify_only "
                "(leaf_start,total) as select w_leaf._twstart,sum(v) from %%trows",
            ]
        )
        tdStream.checkStreamStatus("s_notify_only")
        tdSql.execute(
            "insert into nw_notify_only.src values "
            "('2025-08-16 00:50:00','A',42)"
        )

        events = self._wait_stable_event_count(log_path, 1)
        event = events[0]
        assert event.get("eventType") == "WINDOW_CLOSE", events
        assert event.get("triggerType") == "Count", events
        assert event.get("tableName") == "r_notify_only", events
        rows = (event.get("result") or {}).get("data") or []
        assert len(rows) == 1 and rows[0].get("total") == 42, events
        self._wait_stable_absent_or_empty_table("nw_notify_only", "r_notify_only")

    @staticmethod
    def _reset_notify_dir():
        if os.path.isdir(NOTIFY_RESULT_DIR):
            for name in os.listdir(NOTIFY_RESULT_DIR):
                path = os.path.join(NOTIFY_RESULT_DIR, name)
                if os.path.isdir(path):
                    shutil.rmtree(path)
                else:
                    os.remove(path)
        else:
            os.makedirs(NOTIFY_RESULT_DIR, exist_ok=True)

    @staticmethod
    def _load_events(log_path):
        return [event.raw for event in NotifyLog(log_path).events()]

    def _wait_event_count(self, log_path, expected_count):
        deadline = time.monotonic() + self.RETRY_SECONDS
        last_events = []
        while time.monotonic() < deadline:
            try:
                last_events = self._load_events(log_path)
            except (FileNotFoundError, ValueError):
                last_events = []
            if len(last_events) > expected_count:
                raise AssertionError(
                    f"expected at most {expected_count} events, got {last_events!r}"
                )
            if len(last_events) == expected_count:
                return last_events
            time.sleep(0.5)
        raise AssertionError(
            f"expected {expected_count} events, got {last_events!r}"
        )

    def _wait_stable_event_count(self, log_path, expected_count):
        events = self._wait_event_count(log_path, expected_count)
        deadline = time.monotonic() + self.STABLE_SECONDS
        while time.monotonic() < deadline:
            time.sleep(0.5)
            try:
                events = self._load_events(log_path)
            except (FileNotFoundError, ValueError):
                events = []
            if len(events) != expected_count:
                raise AssertionError(
                    f"event count changed from {expected_count}: {events!r}"
                )
        return events

    def _wait_stable_exact_rows(self, sql, expected):
        deadline = time.monotonic() + self.RETRY_SECONDS
        actual = []
        while time.monotonic() < deadline:
            try:
                actual = self._query_rows(sql)
            except Exception:
                actual = []
            if self._rows_equal(actual, expected):
                stable_deadline = time.monotonic() + self.STABLE_SECONDS
                while time.monotonic() < stable_deadline:
                    time.sleep(0.5)
                    try:
                        actual = self._query_rows(sql)
                    except Exception:
                        actual = []
                    if not self._rows_equal(actual, expected):
                        break
                else:
                    return
            time.sleep(0.5)
        raise AssertionError(f"unexpected rows for {sql!r}: {actual!r}")

    def _wait_stable_absent_or_empty_table(self, db_name, table_name):
        deadline = time.monotonic() + self.STABLE_SECONDS
        observations = []
        tdSql.execute(f"use {db_name}")
        while time.monotonic() < deadline:
            tdSql.query(f"show tables like '{table_name}'", queryTimes=1)
            table_count = tdSql.getRows()
            if table_count == 0:
                observations.append("absent")
            elif table_count == 1:
                tdSql.query(f"select count(*) from {table_name}", queryTimes=1)
                row_count = tdSql.getData(0, 0)
                observations.append(("present", row_count))
                if row_count != 0:
                    raise AssertionError(
                        f"CALC_NOTIFY_ONLY wrote {row_count} rows to {table_name}"
                    )
            else:
                raise AssertionError(
                    f"unexpected table count for {table_name}: {table_count}"
                )
            time.sleep(0.5)
        tdLog.info(f"CALC_NOTIFY_ONLY result observations: {observations!r}")

    @staticmethod
    def _query_rows(sql):
        tdSql.query(sql, queryTimes=1)
        return [
            tuple(tdSql.getData(row, col) for col in range(tdSql.getCols()))
            for row in range(tdSql.getRows())
        ]

    @staticmethod
    def _rows_equal(actual, expected):
        try:
            return tdSql.checkEqual(actual, expected)
        except Exception:
            return False

    @staticmethod
    def _subevent_key(event):
        condition = event.get("triggerCondition") or {}
        return (
            event.get("eventType"),
            event.get("windowIndex"),
            condition.get("conditionPath"),
            event.get("windowStart"),
        )

    @staticmethod
    def _assert_canonical_trigger_ids(trigger_ids):
        assert all(
            isinstance(trigger_id, str)
            and re.fullmatch(r"[0-9a-f]{32}", trigger_id)
            for trigger_id in trigger_ids
        ), trigger_ids

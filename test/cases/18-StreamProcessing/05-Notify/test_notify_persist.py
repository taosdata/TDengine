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
import time
from collections import Counter

import pytest

from new_test_framework.utils import tdLog, tdSql, tdStream
from notify_check import NotifyLog
from stream_notify_server import (
    start_notify_server_background,
    stop_notify_server_background,
)


NOTIFY_PORT = 12346
NOTIFY_RESULT_DIR = os.path.join(os.path.dirname(os.path.realpath(__file__)), "notify_result_persist_tmp")
PERSIST_TABLE = "stream_notifications"


class TestNotifyPersist:
    """Notification persistence end to end against a real cluster.

    The feature is only observable through the notify database: every notification the
    stream calculates is written to its own child table there, whether or not a URL is
    configured.
    """

    @classmethod
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdStream.createSnode()

    def setup_method(self):
        tdStream.dropAllStreamsAndDbs()

    def teardown_method(self):
        tdStream.dropAllStreamsAndDbs()

    def _prepare(self, src_db="np_src", notify_db="np_db", notify_precision="us"):
        tdSql.execute(f"create database {src_db} vgroups 1")
        tdSql.execute(f"create table {src_db}.src (ts timestamp, v int)")
        tdSql.execute(f"create database {notify_db} vgroups 1 precision '{notify_precision}'")

    def _notify_rows(self, notify_db="np_db"):
        tdSql.query(f"select `messageId`, msg, stream_name from {notify_db}.{PERSIST_TABLE} order by ts")
        return [tuple(row) for row in tdSql.queryResult]

    def _events_from_rows(self, rows):
        """Flatten persisted rows into (messageId, stream_name, event) tuples.

        A row's `msg` is `{"streamName": "...", "events": [...]}` and, because rows are
        batched by bytes, one row can carry several events.
        """
        events = []
        for message_id, msg, stream_name in rows:
            try:
                payload = json.loads(msg)
            except Exception:
                continue
            for ev in payload.get("events") or []:
                events.append((message_id, stream_name, ev))
        return events

    def _wait_notify_events(self, expected, notify_db="np_db", timeout=60):
        deadline = time.time() + timeout
        events = []
        while time.time() < deadline:
            try:
                rows = self._notify_rows(notify_db)
            except Exception:  # the super table appears with the stream's transaction
                rows = []
            events = self._events_from_rows(rows)
            if len(events) >= expected:
                time.sleep(1)
                events = self._events_from_rows(self._notify_rows(notify_db))
                if len(events) >= expected:
                    return events
            time.sleep(1)
        raise AssertionError(f"expected at least {expected} persisted events, got {len(events)}: {rows}")

    def _insert(self, rows, src_db="np_src"):
        values = " ".join(f"('{ts}',{v})" for ts, v in rows)
        tdSql.execute(f"insert into {src_db}.src values {values}")

    def _notify_child(self, notify_db="np_db"):
        tdSql.query(f"show {notify_db}.tables")
        children = [row[0] for row in tdSql.queryResult]
        assert len(children) == 1, children
        return children[0]

    def _page_notify_keys(self, notify_db="np_db", limit=2):
        """Page the notify child table by (ts, messageId) exactly as FS §4.5.3 specifies.

        Returns the list of (ts_us, messageId) tuples in `ORDER BY ts, messageId` order.
        """
        child = self._notify_child(notify_db)
        start = "1970-01-01 00:00:00.000000"
        end = "2100-01-01 00:00:00.000000"
        keys = []
        last_ts_us = None
        last_id = ""
        while True:
            where = f"ts >= '{start}' and ts < '{end}'"
            if last_ts_us is not None:
                where += (
                    f" and (cast(ts as bigint) > {last_ts_us} "
                    f"or (cast(ts as bigint) = {last_ts_us} and `messageId` > '{last_id}'))"
                )
            sql = (
                f"select cast(ts as bigint) as ts_us, `messageId` from {notify_db}.{child} "
                f"where {where} order by ts asc, `messageId` asc limit {limit}"
            )
            tdSql.query(sql)
            rows = [tuple(row) for row in tdSql.queryResult]
            if not rows:
                break
            keys.extend(rows)
            if len(rows) < limit:
                break
            last_ts_us, last_id = rows[-1]
        return keys

    @pytest.mark.parametrize("notify_precision", ["ms", "us", "ns"])
    def test_persist_only_stream_stores_notifications(self, notify_precision):
        """A stream with no URL still writes every notification to its notify database.

        Verify notification timestamps in a millisecond, microsecond or nanosecond target database.

        Catalog:
            - Streams:05-Notify:Persist

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-12-01 Copilot Added notification persistence coverage
        """
        self._prepare(notify_precision=notify_precision)
        tdSql.execute(
            "create stream np_src.s_persist count_window(2) from np_src.src "
            "stream_options(low_latency_calc) "
            "notify () on(window_close) notify_persist('np_db') "
            "into np_src.res as select _twstart as ts, count(*) as cnt from np_src.src "
            "where ts >= _twstart and ts <= _twend"
        )
        tdStream.checkStreamStatus("s_persist")

        self._insert(
            [
                ("2025-12-01 00:00:00", 1),
                ("2025-12-01 00:00:01", 2),
                ("2025-12-01 00:00:02", 3),
                ("2025-12-01 00:00:03", 4),
            ]
        )

        events = self._wait_notify_events(2)
        assert len(events) == 2, events
        window_starts = set()
        for message_id, stream_name, ev in events:
            assert stream_name.endswith("s_persist"), stream_name
            assert len(message_id) == 36, message_id
            assert ev.get("eventType") == "WINDOW_CLOSE", ev
            assert (ev.get("result") or {}).get("data"), ev
            window_starts.add(ev.get("windowStart"))
        # One notification per window; batching may pack them into one row, so the
        # identity is per-row and cannot be assumed to repeat per window.
        assert len(window_starts) == 2, window_starts

        tdSql.query(f"select min(cast(ts as bigint)), max(cast(ts as bigint)) from np_db.{PERSIST_TABLE}")
        ticks_per_second = {"ms": 1_000, "us": 1_000_000, "ns": 1_000_000_000}[notify_precision]
        now = int(time.time()) * ticks_per_second
        assert now - 300 * ticks_per_second <= tdSql.getData(0, 0)
        assert tdSql.getData(0, 1) <= now + 60 * ticks_per_second

        # The result table keeps being written independently of the notification.
        tdSql.checkResultsByFunc(
            sql="select count(*) from np_src.res",
            func=lambda: tdSql.getData(0, 0) == 2,
        )

    def test_running_stream_reads_new_notification_child(self):
        """Read rows from a notification child created after the downstream stream starts.

        Group by table name so the downstream reader must discover the new table.

        Catalog:
            - Streams:05-Notify:Persist

        Since: v3.5.0.0

        Labels: common,ci,integration,functional
        """
        self._prepare()
        producer = (
            "create stream np_src.{name} count_window(2) from np_src.src "
            "notify () on(window_close) notify_persist('np_db') "
            "into np_src.{result} as select _twstart as ts, count(*) as cnt from np_src.src "
            "where ts >= _twstart and ts <= _twend"
        )
        tdSql.execute(producer.format(name="s_first", result="res_first"))
        tdStream.checkStreamStatus("s_first")
        tdSql.execute(
            "create stream np_db.s_downstream count_window(1) from np_db.stream_notifications "
            "partition by tbname into np_db.res_downstream "
            "tags (source_table varchar(192) as tbname) "
            "as select _twstart as ts, count(*) as cnt from %%trows"
        )
        tdStream.checkStreamStatus("s_downstream")
        tdSql.execute(producer.format(name="s_second", result="res_second"))
        tdStream.checkStreamStatus("s_second")
        self._insert(
            [
                ("2025-12-01 00:00:00", 1),
                ("2025-12-01 00:00:01", 2),
                ("2025-12-01 00:00:02", 3),
                ("2025-12-01 00:00:03", 4),
            ]
        )

        self._wait_notify_events(4)
        tdSql.query("select distinct tbname from np_db.stream_notifications where stream_name like '%s_second'")
        tdSql.checkRows(1)
        child = tdSql.getData(0, 0)
        tdSql.checkResultsByFunc(
            sql=f"select count(*) from np_db.res_downstream where source_table = '{child}'",
            func=lambda: tdSql.getData(0, 0) > 0,
        )

    def do_reuse_notification_stable_with_recv_time(self):
        self._prepare()
        tdLog.debug("Precreating the notification super table with RECORD_RECV_TIME enabled")
        tdSql.execute(
            f"create stable np_db.{PERSIST_TABLE} "
            "(ts timestamp, `messageId` varchar(36) primary key, msg binary(32768)) "
            "tags (stream_name varchar(257), stream_id bigint) record_recv_time 1"
        )
        tdSql.query(f"describe np_db.{PERSIST_TABLE}")
        tdSql.checkRows(5)
        tdSql.execute(
            "create stream np_src.s_recv_time count_window(2) from np_src.src "
            "notify () on(window_close) notify_persist('np_db') "
            "into np_src.res as select _twstart as ts, count(*) as cnt from np_src.src "
            "where ts >= _twstart and ts <= _twend"
        )
        tdStream.checkStreamStatus("s_recv_time")
        self._insert([("2025-12-01 00:00:00", 1), ("2025-12-01 00:00:01", 2)])
        events = self._wait_notify_events(1)
        assert len(events) == 1, events
        assert events[0][1].endswith("s_recv_time"), events
        assert events[0][2].get("eventType") == "WINDOW_CLOSE", events
        message_id = events[0][0]
        tdSql.query(f"select _recv_time from np_db.{PERSIST_TABLE} where `messageId` = '{message_id}'")
        tdSql.checkRows(1)
        assert tdSql.getData(0, 0) is not None, f"Missing receive time for notification {message_id}"
        tdLog.info("Verified the receive time of the persisted stream notification")

    def test_reuses_notification_stable_with_recv_time(self):
        """Reuse a notification super table created with RECORD_RECV_TIME enabled.

        The hidden receive-time column is absent from DESCRIBE and the stream
        persists notifications with a non-null receive time.

        Catalog:
            - Streams:05-Notify:Persist

        Since: v3.5.0.0

        Labels: common,ci,integration,functional
        """
        self.do_reuse_notification_stable_with_recv_time()

    def test_push_and_persist_store_the_same_message(self):
        """With a URL configured both sinks carry the same notification events.

        Compare the full event payload and occurrence count independently of message IDs.

        Catalog:
            - Streams:05-Notify:Persist

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-12-01 Copilot Added push plus persist coverage
        """
        self.do_compare_push_and_persist_events()

    def do_compare_push_and_persist_events(self):
        self._prepare()
        os.makedirs(NOTIFY_RESULT_DIR, exist_ok=True)
        for name in os.listdir(NOTIFY_RESULT_DIR):
            os.remove(os.path.join(NOTIFY_RESULT_DIR, name))
        log_path = os.path.join(NOTIFY_RESULT_DIR, "np_push.log")
        start_notify_server_background(port=NOTIFY_PORT, log_path=NOTIFY_RESULT_DIR)
        try:
            time.sleep(1)
            tdSql.execute(
                "create stream np_src.s_push count_window(2) from np_src.src "
                f"notify('ws://localhost:{NOTIFY_PORT}/np_push') on(window_close) notify_persist('np_db') "
                "into np_src.res as select _twstart as ts, count(*) as cnt from np_src.src "
                "where ts >= _twstart and ts <= _twend"
            )
            tdStream.checkStreamStatus("s_push")

            self._insert(
                [
                    ("2025-12-01 00:01:00", 1),
                    ("2025-12-01 00:01:01", 2),
                    ("2025-12-01 00:01:02", 3),
                    ("2025-12-01 00:01:03", 4),
                ]
            )

            events = self._wait_notify_events(2)
            assert len(events) == 2, events
            assert all(event["eventType"] == "WINDOW_CLOSE" for _, _, event in events), events
            assert len({event["windowStart"] for _, _, event in events}) == 2, events
            persisted = Counter(
                (stream_name, json.dumps(event, sort_keys=True)) for _, stream_name, event in events
            )

            deadline = time.time() + 60
            pushed_events = []
            while time.time() < deadline:
                try:
                    pushed_events = NotifyLog(log_path).events()
                except (FileNotFoundError, ValueError):
                    pushed_events = []
                if len(pushed_events) >= len(events):
                    break
                time.sleep(1)
            pushed = Counter(
                (event.streamName, json.dumps(event.raw, sort_keys=True)) for event in pushed_events
            )
            tdLog.debug(f"Notification parity: persisted={len(events)}, pushed={len(pushed_events)}")
            assert pushed == persisted, (pushed - persisted, persisted - pushed)
        finally:
            stop_notify_server_background()

    def test_notify_persist_requires_a_database(self):
        """The keyword alone is a syntax error, and the feature needs a notify database.

        Validate notify persist requires a database behavior.

        Catalog:
            - Streams:05-Notify:Persist

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-12-01 Copilot Added notify persist syntax coverage
        """
        self._prepare()
        with pytest.raises(Exception) as no_db:
            tdSql.execute(
                "create stream np_src.s_bad count_window(2) from np_src.src "
                "notify () on(window_close) notify_persist "
                "into np_src.res as select _twstart as ts, count(*) as cnt from np_src.src"
            )
        assert "NOTIFY_PERSIST" in str(no_db.value), no_db.value

        # The clause belongs to NOTIFY, so it cannot stand on its own.
        with pytest.raises(Exception):
            tdSql.execute(
                "create stream np_src.s_bad count_window(2) from np_src.src "
                "notify_persist('np_db') "
                "into np_src.res as select _twstart as ts, count(*) as cnt from np_src.src"
            )

        tdSql.query("show np_src.streams")
        assert tdSql.queryRows == 0, tdSql.queryResult

    def test_calc_notify_only_persists_without_result_table(self):
        """CALC_NOTIFY_ONLY still persists, and writes nothing to the result table.

        Validate calc notify only persists without result table behavior.

        Catalog:
            - Streams:05-Notify:Persist

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-12-01 Copilot Added notify only persistence coverage
        """
        self._prepare()
        tdSql.execute(
            "create stream np_src.s_only count_window(2) from np_src.src "
            "stream_options(calc_notify_only) notify () on(window_close) notify_persist('np_db') "
            "into np_src.res as select _twstart as ts, count(*) as cnt from np_src.src "
            "where ts >= _twstart and ts <= _twend"
        )
        tdStream.checkStreamStatus("s_only")

        self._insert(
            [
                ("2025-12-01 00:02:00", 1),
                ("2025-12-01 00:02:01", 2),
            ]
        )

        events = self._wait_notify_events(1)
        assert len(events) == 1, events
        message_id, stream_name, ev = events[0]
        assert stream_name.endswith("s_only"), stream_name
        assert len(message_id) == 36, message_id
        assert ev.get("eventType") == "WINDOW_CLOSE", ev
        tdSql.query("show np_src.tables")
        assert "res" not in str(tdSql.queryResult), tdSql.queryResult

    def test_multi_url_collects_each_event_once(self):
        """Multiple notify URLs still collect and persist each event exactly once.

        Validate multi url dedup behavior.

        Catalog:
            - Streams:05-Notify:Persist

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-12-01 Copilot Added multi URL single collection coverage
        """
        self._prepare()
        os.makedirs(NOTIFY_RESULT_DIR, exist_ok=True)
        for name in os.listdir(NOTIFY_RESULT_DIR):
            os.remove(os.path.join(NOTIFY_RESULT_DIR, name))
        start_notify_server_background(port=NOTIFY_PORT, log_path=NOTIFY_RESULT_DIR)
        try:
            time.sleep(1)
            tdSql.execute(
                "create stream np_src.s_multi count_window(2) from np_src.src "
                f"notify('ws://localhost:{NOTIFY_PORT}/multi_a','ws://localhost:{NOTIFY_PORT}/multi_b') "
                "on(window_close) notify_persist('np_db') "
                "into np_src.res as select _twstart as ts, count(*) as cnt from np_src.src "
                "where ts >= _twstart and ts <= _twend"
            )
            tdStream.checkStreamStatus("s_multi")

            self._insert(
                [
                    ("2025-12-01 00:03:00", 1),
                    ("2025-12-01 00:03:01", 2),
                    ("2025-12-01 00:03:02", 3),
                    ("2025-12-01 00:03:03", 4),
                ]
            )

            # Collected once per window, not once per URL.
            events = self._wait_notify_events(2)
            assert len(events) == 2, events
            window_starts = {ev.get("windowStart") for _, _, ev in events}
            assert len(window_starts) == 2, window_starts

            # Each sink receives both windows.
            for path in (
                os.path.join(NOTIFY_RESULT_DIR, "multi_a.log"),
                os.path.join(NOTIFY_RESULT_DIR, "multi_b.log"),
            ):
                deadline = time.time() + 60
                pushed = set()
                while time.time() < deadline:
                    try:
                        pushed = {
                            ev.windowStart
                            for ev in NotifyLog(path).events()
                            if ev.eventType == "WINDOW_CLOSE"
                        }
                    except (FileNotFoundError, ValueError):
                        pushed = set()
                    if len(pushed) >= 2:
                        break
                    time.sleep(1)
                assert pushed == window_starts, (path, pushed, window_starts)
        finally:
            stop_notify_server_background()

    def test_where_filters_persisted_notifications(self):
        """NOTIFY WHERE keeps only matching windows in the notify database.

        Validate where filter behavior.

        Catalog:
            - Streams:05-Notify:Persist

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-12-01 Copilot Added WHERE filtering coverage
        """
        self._prepare()
        tdSql.execute(
            "create stream np_src.s_where count_window(2) from np_src.src "
            "notify () on(window_close) where total > 10 notify_persist('np_db') "
            "into np_src.res as select _twstart as ts, count(*) as cnt, sum(v) as total from np_src.src "
            "where ts >= _twstart and ts <= _twend"
        )
        tdStream.checkStreamStatus("s_where")

        # Window 1 sums to 3, window 2 to 20: only the latter qualifies.
        self._insert(
            [
                ("2025-12-01 00:04:00", 1),
                ("2025-12-01 00:04:01", 2),
                ("2025-12-01 00:04:02", 10),
                ("2025-12-01 00:04:03", 10),
            ]
        )

        events = self._wait_notify_events(1)
        assert len(events) == 1, events
        _, _, ev = events[0]
        data = (ev.get("result") or {}).get("data") or []
        assert data and data[0].get("total") == 20, ev

        # The result table is unaffected by the notification filter.
        tdSql.checkResultsByFunc(
            sql="select count(*) from np_src.res",
            func=lambda: tdSql.getData(0, 0) == 2,
        )

    def test_history_persists_historical_notifications(self):
        """NOTIFY_OPTIONS(NOTIFY_HISTORY) persists windows computed from history.

        Validate history persistence behavior.

        Catalog:
            - Streams:05-Notify:Persist

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-12-01 Copilot Added history persistence coverage
        """
        self._prepare()
        self._insert(
            [
                ("2025-12-01 00:05:00", 1),
                ("2025-12-01 00:05:01", 2),
                ("2025-12-01 00:05:02", 3),
                ("2025-12-01 00:05:03", 4),
            ]
        )
        tdSql.execute(
            "create stream np_src.s_hist count_window(2) from np_src.src "
            "stream_options(fill_history) "
            "notify () on(window_close) notify_options(notify_history) notify_persist('np_db') "
            "into np_src.res as select _twstart as ts, count(*) as cnt from np_src.src "
            "where ts >= _twstart and ts <= _twend"
        )
        tdStream.checkStreamStatus("s_hist")

        events = self._wait_notify_events(2)
        assert len(events) == 2, events
        window_starts = {ev.get("windowStart") for _, _, ev in events}
        assert len(window_starts) == 2, window_starts

    def test_same_stream_keeps_distinct_message_id(self):
        """One stream persists every notification with a distinct messageId.

        Validate same child table message identity behavior.

        Catalog:
            - Streams:05-Notify:Persist

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-12-01 Copilot Added same child table message identity coverage
        """
        self._prepare()
        name = "s_same"
        tdSql.execute(
            f"create stream np_src.{name} count_window(2) from np_src.src "
            "notify () on(window_close) notify_persist('np_db') "
            f"into np_src.res_{name} as select _twstart as ts, count(*) as cnt from np_src.src "
            "where ts >= _twstart and ts <= _twend"
        )
        tdStream.checkStreamStatus(name)

        self._insert(
            [
                ("2025-12-01 00:06:00", 1),
                ("2025-12-01 00:06:01", 2),
                ("2025-12-01 00:06:02", 3),
                ("2025-12-01 00:06:03", 4),
            ]
        )

        events = self._wait_notify_events(2)
        assert len(events) == 2, events
        stream_names = {stream_name for _, stream_name, _ in events}
        assert stream_names == {"np_src.s_same"}, stream_names

        tdSql.query(f"select tbname, `messageId` from np_db.{PERSIST_TABLE}")
        table_names = {row[0] for row in tdSql.queryResult}
        assert len(table_names) == 1, table_names
        ids = [row[1] for row in tdSql.queryResult]
        assert len(ids) == len(set(ids)), ids
        assert ids, ids

    def test_dropping_notify_child_table_is_not_recreated(self):
        """Dropping the notify child table does not make the running stream recreate it.

        Validate object replacement not reused behavior.

        Catalog:
            - Streams:05-Notify:Persist

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-12-01 Copilot Added external child table drop coverage
        """
        self._prepare()
        tdSql.execute(
            "create stream np_src.s_rep count_window(2) from np_src.src "
            "notify () on(window_close) notify_persist('np_db') "
            "into np_src.res as select _twstart as ts, count(*) as cnt from np_src.src "
            "where ts >= _twstart and ts <= _twend"
        )
        tdStream.checkStreamStatus("s_rep")

        self._insert(
            [
                ("2025-12-01 00:07:00", 1),
                ("2025-12-01 00:07:01", 2),
            ]
        )
        self._wait_notify_events(1)

        tdSql.query("show np_db.tables")
        tables = [row[0] for row in tdSql.queryResult]
        children = [t for t in tables if t != PERSIST_TABLE]
        assert len(children) == 1, tables
        child = children[0]
        tdSql.execute(f"drop table np_db.{child}")

        # New data cannot resurrect the dropped child table; the super table survives.
        self._insert(
            [
                ("2025-12-01 00:07:02", 3),
                ("2025-12-01 00:07:03", 4),
            ]
        )
        time.sleep(5)
        tdSql.query("show np_db.tables")
        tables = [row[0] for row in tdSql.queryResult]
        assert child not in tables, tables
        tdSql.query("show np_db.stables")
        stables = [row[0] for row in tdSql.queryResult]
        assert PERSIST_TABLE in stables, stables

    def test_rescan_recovers_late_rows_and_dedups_by_identity(self):
        """Re-scanning the range by (ts, messageId) recovers late rows and never duplicates one.

        Validate late arrival and pagination behavior.

        Catalog:
            - Streams:05-Notify:Persist

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-12-02 Copilot Added late-arrival re-scan and identity dedup coverage
        """
        self._prepare()
        tdSql.execute(
            "create stream np_src.s_late count_window(2) from np_src.src "
            "notify () on(window_close) notify_persist('np_db') "
            "into np_src.res as select _twstart as ts, count(*) as cnt from np_src.src "
            "where ts >= _twstart and ts <= _twend"
        )
        tdStream.checkStreamStatus("s_late")

        # One window close materializes the per-stream child table; its auto-written row
        # is cleared so the seeded keys below are fully deterministic.
        self._insert([("2025-12-01 00:08:00", 1), ("2025-12-01 00:08:01", 2)])
        self._wait_notify_events(1)
        child = self._notify_child()
        tdSql.execute(f"delete from np_db.{child} where ts >= '1970-01-01 00:00:00.000000'")

        # Seed three rows with known identities; two share the same ts so the page
        # cursor must cross a same-ts boundary without dropping a row.
        ts_early = "2025-01-01 00:00:00.000000"
        ts_a = "2025-01-01 00:00:00.000001"
        ts_b = "2025-01-01 00:00:00.000002"
        id_a = "11111111-1111-1111-1111-111111111111"
        id_b = "22222222-2222-2222-2222-222222222222"
        id_c = "33333333-3333-3333-3333-333333333333"
        for ts, mid in ((ts_a, id_a), (ts_a, id_b), (ts_b, id_c)):
            tdSql.execute(
                f"insert into np_db.{child} values "
                f"('{ts}', '{mid}', '{{\"streamName\":\"np_src.s_late\",\"events\":[]}}')"
            )

        # Page one row at a time so the second page crosses the same-ts boundary.
        keys1 = self._page_notify_keys(limit=1)
        assert len(keys1) == 3, keys1
        assert len(set(keys1)) == 3, keys1
        assert [mid for _, mid in keys1] == [id_a, id_b, id_c], keys1

        # A key smaller than every already-passed key commits late. A single scan is
        # allowed to miss it; the next full re-scan from the range start must find it.
        late_id = "00000000-0000-0000-0000-000000000001"
        tdSql.execute(
            f"insert into np_db.{child} values "
            f"('{ts_early}', '{late_id}', '{{\"streamName\":\"np_src.s_late\",\"events\":[]}}')"
        )

        keys2 = self._page_notify_keys(limit=1)
        assert len(set(keys2)) == len(keys2), keys2  # identity dedup: no duplicate rows
        assert set(keys1) <= set(keys2), (keys1, keys2)  # re-scan keeps the original rows
        ids2 = [mid for _, mid in keys2]
        assert late_id in ids2, keys2  # the late smaller key is now found
        real_ts_us = [ts_us for ts_us, mid in keys2 if mid != late_id]
        late_ts_us = [ts_us for ts_us, mid in keys2 if mid == late_id][0]
        assert late_ts_us < min(real_ts_us), (late_ts_us, real_ts_us)

    def test_explicit_transaction_rollback_leaves_no_notify_object(self):
        """Explicit transaction rollback leaves no stream and no notify object behind.

        Roll back the first stream in an empty notification database and verify that
        its stream record, notification child table and notification super table are gone.

        Catalog:
            - Streams:05-Notify:Persist

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-12-01 Copilot Added explicit transaction rollback coverage
        """
        self.do_rollback_first_notification_stream()

    def do_rollback_first_notification_stream(self):
        self._prepare()
        tdSql.query("show np_db.stables")
        tdSql.checkRows(0)
        try:
            tdSql.execute("BEGIN")
        except Exception as e:
            if "not supported in community edition" in str(e):
                pytest.skip("explicit transactions (BEGIN/COMMIT/ROLLBACK) require enterprise edition")
            raise
        tdSql.execute(
            "create stream np_src.s_txn count_window(2) from np_src.src "
            "notify () on(window_close) notify_persist('np_db') "
            "into np_src.res as select _twstart as ts, count(*) as cnt from np_src.src "
            "where ts >= _twstart and ts <= _twend"
        )
        tdSql.execute("ROLLBACK")

        tdSql.query("show np_src.streams")
        tdSql.checkRows(0)
        tdSql.query("show np_db.tables")
        tdSql.checkRows(0)
        tdSql.query("show np_db.stables")
        tdSql.checkRows(0)

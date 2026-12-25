# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later

import json
import os
import re
import time

from new_test_framework.utils import clusterComCheck, tdDnodes, tdLog, tdSql, tdStream
from new_test_framework.utils.log_reader import LogReader


class _StreamRestartReplayTestBase:
    # Keep one config for all classes in this file: dataDir persists the local
    # config across class-level taosd restarts, so a later class with a
    # different startup value would still observe the first class's setting.
    LOOKBACK_SECONDS = 30
    updatecfgDict = {"streamRestartReplaySeconds": LOOKBACK_SECONDS}

    @classmethod
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdStream.ensureSnode(1)
        tdSql.query("show dnode 1 variables like 'streamRestartReplaySeconds'")
        tdSql.checkRows(1)
        tdSql.checkData(0, 2, str(cls.LOOKBACK_SECONDS))

    def _check_restart_replay_config(self, expected, restart_required):
        name = "streamRestartReplaySeconds"
        tdSql.query(f"show dnode 1 variables like '{name}'")
        tdSql.checkRows(1)
        tdSql.checkData(0, 2, str(expected))
        tdSql.checkData(0, 6, str(restart_required).lower())

        data_dir = tdDnodes.dnodes[0].dataDir[0].split(" ", 1)[0]
        config_path = os.path.join(data_dir, "dnode", "config", "local.json")
        with open(config_path, "r") as config_file:
            persisted = json.load(config_file)
        assert persisted["configs"][name] == expected

    def _prepare_db(self, db):
        tdStream.dropAllStreamsAndDbs()
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(
            f"create database {db} vgroups 1 precision 'ms' keep 36500 wal_retention_period 3600"
        )
        tdSql.execute(f"use {db}")

    def _wait_history_complete(self, db, stream, timeout=120):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            tdSql.query(
                "select history_progress_pct from information_schema.ins_streams "
                f"where db_name='{db}' and stream_name='{stream}'"
            )
            if tdSql.queryRows == 1 and tdSql.getData(0, 0) == 100:
                return
            time.sleep(0.5)
        raise AssertionError(f"stream {db}.{stream} history did not complete")

    def _stream_identity(self, db, stream):
        tdSql.query(
            "select stream_id from information_schema.ins_streams "
            f"where db_name='{db}' and stream_name='{stream}'"
        )
        tdSql.checkRows(1)
        query_id = str(tdSql.getData(0, 0))
        log_id = re.sub(r"^0x", "", query_id, flags=re.IGNORECASE).lower()
        return query_id, log_id

    def _wait_replay_log(self, logs, stream_id, timeout=60, min_saved_ver=0):
        pattern = re.compile(
            rf"stream restart replay, streamId:{re.escape(stream_id)}, vgId:\d+, "
            r"startVer:(\d+), savedVer:(\d+), replayStartVer:(\d+), "
            r"lookbackSeconds:(\d+), fastRestartReplay:(\d+)"
        )
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            matches = []
            for line in logs.read().splitlines():
                match = pattern.search(line)
                if match:
                    values = tuple(int(value) for value in match.groups())
                    if values[1] >= min_saved_ver:
                        matches.append(values)
            if matches:
                return matches
            time.sleep(0.2)
        raise AssertionError(f"no restart replay log found for stream {stream_id}")

    def _restart_and_check_replay(self, db, stream, require_skip, settle_seconds=None):
        query_id, stream_id = self._stream_identity(db, stream)
        log_dir = os.path.join(tdDnodes.getDnodeDir(1), "log")
        logs = LogReader([os.path.join(log_dir, "taosdlog.*")])

        # Let earlier test data age beyond the configured lookback while also
        # giving the trigger time to persist a checkpoint before STOP STREAM.
        if settle_seconds is None:
            settle_seconds = self.LOOKBACK_SECONDS + 1
        time.sleep(settle_seconds)
        tdSql.execute(f"stop stream {db}.{stream}")
        tdStream.waitStreamStatus(db, stream, "Stopped")
        # Wait for Reader/Trigger undeploy before taking taosd down.
        tdSql.checkResultsByFunc(
            sql="select count(*) from information_schema.ins_stream_tasks "
            f"where stream_id='{query_id}' and type in ('Reader', 'Trigger')",
            func=lambda: tdSql.queryResult == [(0,)],
            retry=60,
        )
        tdDnodes.stop(1)
        tdDnodes.start(1)
        clusterComCheck.checkDnodes(1)
        tdSql.connect()
        tdSql.execute(f"use {db}")
        tdSql.execute(f"start stream {db}.{stream}")
        tdStream.waitStreamStatus(db, stream, "Running")

        matches = self._wait_replay_log(logs, stream_id)
        has_skipped_history = False
        for start_ver, saved_ver, replay_start, lookback, fast_restart in matches:
            assert lookback == self.LOOKBACK_SECONDS, matches
            assert fast_restart == int(replay_start > start_ver), matches
            assert start_ver <= replay_start <= saved_ver, matches
            if replay_start > start_ver:
                has_skipped_history = True
        if require_skip:
            assert has_skipped_history, f"expected restart replay to skip old WAL: {matches}"
        return matches

    def _wait_output(self, sql, expected, retry=60):
        tdSql.checkResultsByFunc(
            sql=sql,
            func=lambda: list(tdSql.queryResult) == expected,
            retry=retry,
        )

    @staticmethod
    def _interval_batch(base, indexes, seed):
        rows = []
        expected = []
        for offset, index in enumerate(indexes):
            first = seed + offset * 10
            start = base + index * 1000
            rows.append(f"({start}, {first})")
            rows.append(f"({start + 500}, {first + 1})")
            expected.append((start, 2, first * 2 + 1))
        sentinel = base + (indexes[-1] + 1) * 1000
        rows.append(f"({sentinel}, 0)")
        return " ".join(rows), expected, sentinel

    def do_fast_restart_interval(self):
        db = "stream_replay_interval"
        stream = "s_interval"
        out = "out_interval"
        base = 1750000000000
        self._prepare_db(db)
        tdSql.execute("create table src(ts timestamp, v int)")
        tdSql.execute(
            f"create stream {stream} interval(1s) sliding(1s) from src "
            f"into {out} (ts, cnt, total) as "
            "select _twstart, count(*), sum(v) from %%trows"
        )
        tdStream.checkStreamStatus(stream)

        # Separate statements create WAL writes; restart waits past the configured lookback.
        for index in range(12):
            tdSql.execute(f"insert into src values({base + index * 1000}, {index + 1})")
        expected = [(base + index * 1000, 1, index + 1) for index in range(11)]
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} order by ts",
            expected,
        )

        self._restart_and_check_replay(db, stream, require_skip=True)

        values, expected, _ = self._interval_batch(base, range(20, 24), 100)
        tdSql.execute(f"insert into src values {values}")
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} where ts >= {base + 20000} and ts < {base + 24000} order by ts",
            expected,
        )

        values, continued, sentinel = self._interval_batch(base, range(25, 29), 200)
        tdSql.execute(f"insert into src values {values}")
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} where ts >= {base + 25000} and ts < {base + 29000} order by ts",
            continued,
        )
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} where ts >= {base + 20000} and ts < {sentinel} order by ts",
            expected + [(base + 24000, 1, 0)] + continued,
        )
        print("fast restart interval stream ......... [ passed ]")

    def do_fast_restart_fill_history(self):
        db = "stream_replay_fill_history"
        stream = "s_fill_history"
        out = "out_fill_history"
        base = 1750000000000
        self._prepare_db(db)
        tdSql.execute("create table src(ts timestamp, v int)")
        history_rows = " ".join(
            f"({base + index * 1000}, {index + 1})" for index in range(8)
        )
        tdSql.execute(f"insert into src values {history_rows}")
        tdSql.execute(
            f"create stream {stream} interval(1s) sliding(1s) from src "
            f"stream_options(fill_history) into {out} (ts, cnt, total) as "
            "select _twstart, count(*), sum(v) from %%trows"
        )
        tdStream.checkStreamStatus(stream)
        self._wait_history_complete(db, stream)

        # Advance realtime WAL after history completion so a restart checkpoint
        # exercises time-bounded replay on a completed FILL_HISTORY stream.
        for index in range(8, 18):
            tdSql.execute(f"insert into src values({base + index * 1000}, {index + 1})")
        self._wait_output(
            f"select cast(cnt as bigint), cast(total as bigint) from {out} "
            f"where ts={base + 8000}",
            [(1, 9)],
        )

        self._restart_and_check_replay(db, stream, require_skip=True)

        values, expected, _ = self._interval_batch(base, range(30, 34), 300)
        tdSql.execute(f"insert into src values {values}")
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} where ts >= {base + 30000} and ts < {base + 34000} order by ts",
            expected,
        )

        values, continued, sentinel = self._interval_batch(base, range(35, 39), 400)
        tdSql.execute(f"insert into src values {values}")
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} where ts >= {base + 35000} and ts < {base + 39000} order by ts",
            continued,
        )
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} where ts >= {base + 30000} and ts < {sentinel} order by ts",
            expected + [(base + 34000, 1, 0)] + continued,
        )
        print("fast restart completed fill_history ......... [ passed ]")

    def do_fast_restart_true_for_history(self):
        db = "stream_replay_true_for"
        stream = "s_true_for"
        out = "out_true_for"
        base = 1750000000000
        self._prepare_db(db)
        tdSql.execute("create table src(ts timestamp, state_value int, v int)")
        history_values = [
            (base + index * 1000, 1, index + 1) for index in range(7)
        ] + [
            (base + index * 1000, 2, index + 1) for index in range(7, 10)
        ]
        tdSql.execute(
            "insert into src values "
            + " ".join(f"({ts}, {state}, {value})" for ts, state, value in history_values)
        )
        tdSql.execute(
            f"create stream {stream} state_window(state_value) extend(0) true_for(5s) "
            f"from src stream_options(fill_history) into {out} (ts, cnt) as "
            "select _twstart, count(*) from %%trows"
        )
        tdStream.checkStreamStatus(stream)
        self._wait_history_complete(db, stream)

        for index in range(10, 17):
            tdSql.execute(
                f"insert into src values({base + index * 1000}, 2, {index + 1})"
            )
        tdSql.execute(f"insert into src values({base + 17000}, 3, 18)")
        tdSql.checkResultsByFunc(
            sql=f"select count(*) from {out}",
            func=lambda: tdSql.queryResult[0][0] > 0,
            retry=60,
        )

        self._restart_and_check_replay(db, stream, require_skip=False)
        tdSql.checkResultsByFunc(
            sql="select history_progress_pct from information_schema.ins_streams "
                f"where db_name='{db}' and stream_name='{stream}'",
            func=lambda: tdSql.queryResult == [(100,)],
            retry=60,
        )

        for index in range(30, 37):
            tdSql.execute(
                f"insert into src values({base + index * 1000}, 4, {index + 1})"
            )
        for index in range(37, 44):
            tdSql.execute(
                f"insert into src values({base + index * 1000}, 5, {index + 1})"
            )
        tdSql.execute(f"insert into src values({base + 44000}, 6, 45)")
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint) from {out} "
            f"where ts >= {base + 30000} order by ts",
            [
                (base + 30000, 7),
                (base + 37000, 7),
            ],
        )
        tdSql.checkResultsByFunc(
            sql="select history_progress_pct from information_schema.ins_streams "
                f"where db_name='{db}' and stream_name='{stream}'",
            func=lambda: tdSql.queryResult == [(100,)],
            retry=60,
        )
        print("fast restart TRUE_FOR history ......... [ passed ]")

    def do_fast_restart_delete_recalc(self):
        db = "stream_replay_delete_recalc"
        stream = "s_delete_recalc"
        out = "out_delete_recalc"
        base = 1750000000000
        self._prepare_db(db)
        tdSql.execute("create table src(ts timestamp, v int)")
        history_rows = " ".join(
            f"({base + index * 1000}, {index + 1})" for index in range(8)
        )
        tdSql.execute(f"insert into src values {history_rows}")
        tdSql.execute(
            f"create stream {stream} interval(1s) sliding(1s) from src "
            f"stream_options(fill_history|delete_recalc|ignore_nodata_trigger) "
            f"into {out} (ts, cnt, total) as "
            "select _twstart, count(*), sum(v) from %%trows"
        )
        tdStream.checkStreamStatus(stream)
        self._wait_history_complete(db, stream)

        for index in range(8, 18):
            tdSql.execute(f"insert into src values({base + index * 1000}, {index + 1})")
        self._wait_output(
            f"select cast(cnt as bigint), cast(total as bigint) from {out} "
            f"where ts={base + 8000}",
            [(1, 9)],
        )

        self._restart_and_check_replay(db, stream, require_skip=True)

        values, expected, sentinel = self._interval_batch(base, range(30, 34), 500)
        tdSql.execute(f"insert into src values {values}")
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} where ts >= {base + 30000} and ts < {base + 34000} order by ts",
            expected,
        )

        removed_start = base + 32000
        removed_first = 520
        tdSql.execute(f"delete from src where ts={removed_start + 500}")
        expected[2] = (removed_start, 1, removed_first)
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} where ts >= {base + 30000} and ts < {base + 34000} order by ts",
            expected,
        )

        values, continued, _ = self._interval_batch(base, range(35, 38), 600)
        tdSql.execute(f"insert into src values {values}")
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} where ts >= {base + 35000} and ts < {base + 38000} order by ts",
            continued,
        )
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} where ts >= {base + 30000} and ts < {base + 38000} order by ts",
            expected + [(sentinel, 1, 0)] + continued,
        )
        print("fast restart delete_recalc ......... [ passed ]")

    def do_fast_restart_true_for_end_count(self):
        db = "stream_replay_true_for_end_count"
        stream = "s_true_for_end_count"
        out = "out_true_for_end_count"
        base = 1750000000000
        self._prepare_db(db)
        tdSql.execute("create table src(ts timestamp, state_value int, v int)")
        history_values = [
            (base + index * 1000, 1, index + 1) for index in range(7)
        ] + [
            (base + index * 1000, 2, index + 1) for index in range(7, 9)
        ]
        tdSql.execute(
            "insert into src values "
            + " ".join(f"({ts}, {state}, {value})" for ts, state, value in history_values)
        )
        tdSql.execute(
            f"create stream {stream} state_window(state_value) extend(0) "
            f"true_for(END(COUNT 2)) from src stream_options(fill_history) "
            f"into {out} (ts, cnt) as select _twstart, count(*) from %%trows"
        )
        tdStream.checkStreamStatus(stream)
        self._wait_history_complete(db, stream)

        for index in range(9, 12):
            tdSql.execute(
                f"insert into src values({base + index * 1000}, 2, {index + 1})"
            )
        for index in range(12, 14):
            tdSql.execute(
                f"insert into src values({base + index * 1000}, 3, {index + 1})"
            )
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint) from {out} order by ts",
            [
                (base, 7),
                (base + 7000, 5),
            ],
        )

        self._restart_and_check_replay(db, stream, require_skip=False)
        tdSql.checkResultsByFunc(
            sql="select history_progress_pct from information_schema.ins_streams "
                f"where db_name='{db}' and stream_name='{stream}'",
            func=lambda: tdSql.queryResult == [(100,)],
            retry=60,
        )

        values = " ".join(
            f"({base + index * 1000}, 4, {index + 1})" for index in range(30, 37)
        )
        tdSql.execute(f"insert into src values {values}")
        values = " ".join(
            f"({base + index * 1000}, 5, {index + 1})" for index in range(37, 39)
        )
        tdSql.execute(f"insert into src values {values}")
        values = " ".join(
            f"({base + index * 1000}, 6, {index + 1})" for index in range(40, 42)
        )
        tdSql.execute(f"insert into src values {values}")
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint) from {out} "
            f"where ts >= {base + 30000} order by ts",
            [
                (base + 30000, 7),
                (base + 37000, 2),
            ],
        )
        print("fast restart TRUE_FOR END(COUNT 2) ......... [ passed ]")

    def do_fast_restart_nested(self):
        db = "stream_replay_nested"
        stream = "s_nested"
        out = "out_nested"
        base = 1750000000000
        self._prepare_db(db)
        tdSql.execute("create table src(ts timestamp, scope int, v int)")
        tdSql.execute(
            f"create stream {stream} window ("
            "state_window(scope) extend(1) as w_scope, count_window(2,2)) "
            f"from src into {out} (ts, leaf_rows, scope_start, scope_rows) as "
            "select _twstart, count(*), w_scope._twstart, w_scope._twrownum from %%trows"
        )
        tdStream.checkStreamStatus(stream)

        before = []
        for index in range(13):
            scope = index // 4 + 1
            tdSql.execute(
                f"insert into src values({base + index * 1000}, {scope}, {index + 1})"
            )
            if index % 4 in (1, 3):
                before.append((base + (index - 1) * 1000, 2, base + (index // 4) * 4000))
        self._wait_output(
            f"select cast(ts as bigint), cast(leaf_rows as bigint), "
            f"cast(scope_start as bigint) "
            f"from {out} order by ts",
            before,
        )

        self._restart_and_check_replay(db, stream, require_skip=True)

        after_rows = []
        for index in range(100, 109):
            scope = (index - 100) // 4 + 10
            after_rows.append(f"({base + index * 1000}, {scope}, {index + 1})")
        tdSql.execute(f"insert into src values {' '.join(after_rows)}")
        after_expected = [
            (base + 100000, 2, base + 100000),
            (base + 102000, 2, base + 100000),
            (base + 104000, 2, base + 104000),
            (base + 106000, 2, base + 104000),
        ]
        self._wait_output(
            f"select cast(ts as bigint), cast(leaf_rows as bigint), "
            f"cast(scope_start as bigint) "
            f"from {out} where ts >= {base + 100000} order by ts",
            after_expected,
        )
        print("fast restart nested window ......... [ passed ]")

    def do_fast_restart_time_align(self):
        db = "stream_replay_time_align"
        stream = "s_time_align"
        out = "out_time_align"
        base = (int(time.time()) // 60 - 2) * 60000
        self._prepare_db(db)
        tdSql.execute("create table temperatures(ts timestamp, v int)")
        tdSql.execute("create table heartbeats(ts timestamp, beat int)")
        tdSql.execute("create table probe(ts timestamp, v int)")
        tdSql.execute(f"insert into probe values({base}, 1)")
        tdSql.execute(f"insert into temperatures values({base - 1000}, 10) ({base}, 10)")
        tdSql.execute(
            "create vtable meter (ts timestamp, "
            "temp int from temperatures.v, beat int from heartbeats.beat)"
        )
        tdSql.execute(
            f"create stream {stream} count_window(1) "
            "from table(time_align(table meter, true, 'temp:PREV:_p;beat:PREV:_p')) "
            "stream_options(pre_filter(beat_p > 0)) "
            f"into {out} as select _twstart as ws, _twrownum as n from probe"
        )
        tdStream.checkStreamStatus(stream)

        for second in range(1, 9):
            tdSql.execute(f"insert into heartbeats values({base + second * 1000}, 1)")
        self._wait_output(
            f"select cast(ws as bigint), cast(n as bigint) from {out} "
            f"where ws >= {base + 1000} and ws < {base + 9000} order by ws",
            [(base + second * 1000, 1) for second in range(1, 9)],
        )

        self._restart_and_check_replay(db, stream, require_skip=True)

        for second in range(20, 28):
            tdSql.execute(f"insert into heartbeats values({base + second * 1000}, 1)")
        self._wait_output(
            f"select cast(ws as bigint), cast(n as bigint) from {out} "
            f"where ws >= {base + 20000} and ws < {base + 28000} order by ws",
            [(base + second * 1000, 1) for second in range(20, 28)],
        )
        print("fast restart time_align ......... [ passed ]")

    def do_fast_restart_count_window_delete_recalc(self):
        db = "stream_replay_count_delete"
        stream = "s_count_delete"
        out = "out_count_delete"
        base = 1750000000000
        self._prepare_db(db)
        tdSql.execute("create table src(ts timestamp, v int)")
        history_rows = " ".join(
            f"({base + index * 1000}, {index + 1})" for index in range(8)
        )
        tdSql.execute(f"insert into src values {history_rows}")
        tdSql.execute(
            f"create stream {stream} count_window(3,1) from src "
            f"stream_options(fill_history|delete_recalc) into {out} (ts, wend, cnt) as "
            "select _twstart, _twend, count(*) from %%trows"
        )
        tdStream.checkStreamStatus(stream)
        self._wait_history_complete(db, stream)

        for index in range(8, 13):
            tdSql.execute(f"insert into src values({base + index * 1000}, {index + 1})")
        self._wait_output(
            f"select cast(ts as bigint), cast(wend as bigint), cast(cnt as bigint) "
            f"from {out} where ts={base + 8000}",
            [(base + 8000, base + 10000, 3)],
        )

        self._restart_and_check_replay(db, stream, require_skip=True)

        post_rows = " ".join(
            f"({base + index * 1000}, {index + 1})" for index in range(30, 36)
        )
        tdSql.execute(f"insert into src values {post_rows}")
        self._wait_output(
            f"select cast(ts as bigint), cast(wend as bigint), cast(cnt as bigint) "
            f"from {out} where ts={base + 30000}",
            [(base + 30000, base + 32000, 3)],
        )

        tdSql.execute(f"delete from src where ts={base + 31000}")
        self._wait_output(
            f"select cast(ts as bigint), cast(wend as bigint), cast(cnt as bigint) "
            f"from {out} where ts={base + 30000}",
            [(base + 30000, base + 33000, 3)],
        )
        print("fast restart count_window delete_recalc ......... [ passed ]")

    def do_fast_restart_time_align_delete_empty(self):
        db = "stream_replay_time_align_delete"
        stream = "s_time_align_delete"
        out = "out_time_align_delete"
        base = (int(time.time()) // 60 - 2) * 60000
        self._prepare_db(db)
        tdSql.execute("create table readings(ts timestamp, temp int, beat int)")
        tdSql.execute(
            "create vtable meter (ts timestamp, temp int from readings.temp, "
            "beat int from readings.beat)"
        )
        tdSql.execute("create table probe(ts timestamp, v int)")
        tdSql.execute(f"insert into probe values({base}, 1)")

        history_rows = " ".join(
            f"({base - 60000 + index * 1000}, 0, 1)" for index in range(8)
        )
        tdSql.execute(f"insert into readings values {history_rows}")
        tdSql.execute(
            f"create stream {stream} interval(10s) from "
            "table(time_align(table meter, true, 'temp:PREV:_p')) "
            f"stream_options(fill_history({base - 60000})|delete_recalc|pre_filter(temp_p>50)) "
            f"into {out} (ts, cnt) as select _twstart, _twrownum from probe"
        )
        tdStream.checkStreamStatus(stream)
        self._wait_history_complete(db, stream)

        for index in range(8, 16):
            tdSql.execute(
                f"insert into readings values({base - 60000 + index * 1000}, 0, 1)"
            )

        tdSql.execute(f"insert into readings values({base - 20000}, 100, 1)")
        tdSql.execute(f"insert into readings values({base - 10000}, 100, 1)")
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint) from {out} "
            f"where ts={base - 20000}",
            [(base - 20000, 1)],
        )

        self._restart_and_check_replay(db, stream, require_skip=True)

        for second in (1, 25, 41, 61):
            tdSql.execute(
                f"insert into readings values({base + second * 1000}, 100, 1)"
            )
        select_sql = (
            f"select cast(ts as bigint), cast(cnt as bigint) from {out} "
            f"where ts >= {base} and ts < {base + 60000} order by ts"
        )
        self._wait_output(
            select_sql,
            [
                (base, 1),
                (base + 10000, 0),
                (base + 20000, 1),
                (base + 30000, 0),
                (base + 40000, 1),
                (base + 50000, 0),
            ],
        )

        tdSql.execute(f"delete from readings where ts={base + 25000}")
        self._wait_output(
            select_sql,
            [
                (base, 1),
                (base + 10000, 0),
                (base + 20000, 0),
                (base + 30000, 0),
                (base + 40000, 1),
                (base + 50000, 0),
            ],
        )
        print("fast restart time_align delete empty window ......... [ passed ]")

    def do_fast_restart_new_group_fill_start(self):
        db = "stream_replay_new_group"
        stream = "s_new_group"
        out = "out_new_group"
        fill_start = 1750000000000
        self._prepare_db(db)
        tdSql.execute("create stable src(ts timestamp, v int) tags(grp int)")
        tdSql.execute("create table src_a using src tags(1)")
        tdSql.execute("create table src_b using src tags(2)")
        history_rows = " ".join(
            f"({fill_start + index * 1000}, {index + 1})" for index in range(6)
        )
        tdSql.execute(f"insert into src_a values {history_rows}")
        tdSql.execute(
            f"create stream {stream} interval(1s) sliding(1s) from src partition by tbname "
            f"stream_options(fill_history({fill_start})|ignore_disorder|ignore_nodata_trigger) "
            f"into {out} (ts, cnt) tags(source varchar(64) as tbname) as "
            "select _twstart, count(*) from %%trows"
        )
        tdStream.checkStreamStatus(stream)
        self._wait_history_complete(db, stream)

        for index in range(10, 18):
            tdSql.execute(
                f"insert into src_a values({fill_start + index * 1000}, {index + 1})"
            )
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint) from {out} "
            f"where source='src_a' and ts={fill_start + 10000}",
            [(fill_start + 10000, 1)],
        )

        self._restart_and_check_replay(db, stream, require_skip=True)

        tdSql.execute(f"insert into src_b values({fill_start - 1500}, 1)")
        tdSql.execute(f"insert into src_b values({fill_start + 1100}, 2)")
        tdSql.execute(f"insert into src_b values({fill_start + 2100}, 3)")
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint) from {out} "
            "where source='src_b' order by ts",
            [(fill_start + 1000, 1)],
        )
        print("fast restart new group fill_history start ......... [ passed ]")

    def do_dynamic_config_uses_activation_snapshot(self):
        db = "stream_replay_dynamic_config"
        stream = "s_dynamic_config"
        out = "out_dynamic_config"
        base = 1750000000000
        old_lookback = self.LOOKBACK_SECONDS
        new_lookback = old_lookback + 60
        name = "streamRestartReplaySeconds"
        config_altered = False

        try:
            self._prepare_db(db)
            tdSql.execute("create table src(ts timestamp, v int)")
            tdSql.execute(
                f"create stream {stream} interval(1s) sliding(1s) from src "
                f"into {out} (ts, cnt) as select _twstart, count(*) from %%trows"
            )
            tdStream.checkStreamStatus(stream)
            tdSql.execute(f"insert into src values({base}, 1)({base + 1000}, 2)")
            self._wait_output(
                f"select cast(ts as bigint), cast(cnt as bigint) from {out}",
                [(base, 1)],
            )

            query_id, stream_id = self._stream_identity(db, stream)
            tdSql.execute(f"stop stream {db}.{stream}")
            tdStream.waitStreamStatus(db, stream, "Stopped")
            tdSql.checkResultsByFunc(
                sql="select count(*) from information_schema.ins_stream_tasks "
                f"where stream_id='{query_id}' and type in ('Reader', 'Trigger')",
                func=lambda: tdSql.queryResult == [(0,)],
                retry=60,
            )

            tdSql.execute(f"alter dnode 1 '{name}' '{new_lookback}'")
            config_altered = True
            self._check_restart_replay_config(new_lookback, False)

            log_dir = os.path.join(tdDnodes.getDnodeDir(1), "log")
            logs = LogReader([os.path.join(log_dir, "taosdlog.*")])
            tdSql.execute(f"start stream {db}.{stream}")
            tdStream.waitStreamStatus(db, stream, "Running")
            matches = self._wait_replay_log(logs, stream_id)
            assert all(match[3] == new_lookback for match in matches), matches

            tdSql.execute(f"stop stream {db}.{stream}")
            tdStream.waitStreamStatus(db, stream, "Stopped")
            logs = LogReader([os.path.join(log_dir, "taosdlog.*")])
            tdDnodes.stop(1)
            tdDnodes.start(1)
            clusterComCheck.checkDnodes(1)
            tdSql.connect()
            self._check_restart_replay_config(new_lookback, False)

            tdSql.execute(f"start stream {db}.{stream}")
            tdStream.waitStreamStatus(db, stream, "Running")
            matches = self._wait_replay_log(logs, stream_id)
            assert all(match[3] == new_lookback for match in matches), matches
        finally:
            if config_altered:
                tdSql.execute(f"alter dnode 1 '{name}' '{old_lookback}'")
                self._check_restart_replay_config(old_lookback, False)

        tdSql.execute(f"drop stream {db}.{stream}")
        tdSql.execute(f"drop database {db}")
        print("dynamic restart replay config uses activation snapshot ... [ passed ]")


class TestStreamRestartReplaySeconds(_StreamRestartReplayTestBase):
    def test_stream_restart_replay_interval(self):
        """Restart an interval stream with time-bounded replay enabled.

        1. Enable streamRestartReplaySeconds and advance WAL over several seconds.
        2. Restart taosd, verify the time-bounded replay log, and check post-restart windows by value.

        Catalog:
            - Streams:Options

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-22 Codex Added fast restart integration coverage
            - 2026-12-22 Codex Added steady-state multi-window exact data checks
        """
        self.do_fast_restart_interval()

    def test_stream_restart_replay_fill_history(self):
        """Restart a completed FILL_HISTORY stream with bounded replay enabled.

        1. Complete historical backfill, then advance realtime WAL writes.
        2. Restart taosd and verify bounded replay and multiple exact post-restart windows.

        Catalog:
            - Streams:Options

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-22 Codex Added completed history fill restart coverage
            - 2026-12-22 Codex Added steady-state multi-window exact data checks
        """
        self.do_fast_restart_fill_history()

    def test_stream_restart_replay_true_for_history(self):
        """Restart a completed TRUE_FOR plus FILL_HISTORY stream with bounded replay.

        1. Complete a TRUE_FOR historical state window and advance realtime WAL writes.
        2. Restart taosd and confirm reopened TRUE_FOR state windows close with exact counts.

        Catalog:
            - Streams:Options

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-22 Codex Added TRUE_FOR history restart coverage
            - 2026-12-22 Codex Added exact post-restart state window checks
        """
        self.do_fast_restart_true_for_history()

    def test_stream_restart_replay_delete_recalc(self):
        """Recalculate a completed history window after bounded replay restart.

        1. Complete FILL_HISTORY on an INTERVAL stream with DELETE_RECALC enabled.
        2. Restart taosd with bounded replay and verify multiple exact post-restart windows.
        3. Delete one row in a closed window and verify exact recalculated and later window values.

        Catalog:
            - Streams:Options

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-22 Codex Added fast restart DELETE_RECALC coverage
        """
        self.do_fast_restart_delete_recalc()

    def test_stream_restart_replay_true_for_end_count(self):
        """Recover TRUE_FOR END(COUNT 2) state windows after bounded replay restart.

        1. Complete FILL_HISTORY and close an END(COUNT 2) state window before restart.
        2. Restart taosd with bounded replay and verify exact post-restart state windows.

        Catalog:
            - Streams:Options

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-22 Codex Added END(COUNT 2) fast restart coverage
        """
        self.do_fast_restart_true_for_end_count()

    def test_stream_restart_replay_nested(self):
        """Continue nested window processing after bounded replay restart.

        1. Advance WAL writes on a nested state and count window stream.
        2. Restart taosd with bounded replay and verify exact post-restart leaf windows.

        Catalog:
            - Streams:Options

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-22 Codex Added fast restart nested window coverage
        """
        self.do_fast_restart_nested()

    def test_stream_restart_replay_time_align(self):
        """Continue TIME_ALIGN processing after bounded replay restart.

        1. Advance WAL writes through a TIME_ALIGN count stream.
        2. Restart taosd with bounded replay and verify exact post-restart aligned windows.

        Catalog:
            - Streams:Options

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-22 Codex Added fast restart TIME_ALIGN coverage
        """
        self.do_fast_restart_time_align()

    def test_stream_restart_replay_count_window_delete_recalc(self):
        """Recalculate a count window after bounded replay restart.

        1. Complete FILL_HISTORY and advance realtime WAL on COUNT_WINDOW(3,1).
        2. Restart taosd and delete a row from a closed window.
        3. Verify the window beginning before the deleted row is rebuilt by value.

        Catalog:
            - Streams:Options

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-22 Codex Added count-window delete repair restart coverage
        """
        self.do_fast_restart_count_window_delete_recalc()

    def test_stream_restart_replay_time_align_delete_empty(self):
        """Empty a TIME_ALIGN interval when the preceding interval is also empty.

        1. Complete history and restart with bounded replay enabled.
        2. Establish TIME_ALIGN intervals with sparse qualifying rows.
        3. Delete the only row in one interval and verify its count becomes zero.

        Catalog:
            - Streams:Options

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-22 Codex Added TIME_ALIGN empty predecessor delete coverage
        """
        self.do_fast_restart_time_align_delete_empty()

    def test_stream_restart_replay_new_group_fill_start(self):
        """Keep an explicit FILL_HISTORY start for a group first seen after restart.

        1. Complete FILL_HISTORY and restart with bounded replay enabled.
        2. Send rows before and after the configured start for a previously unseen group.
        3. Verify rows before the configured start do not create output windows.

        Catalog:
            - Streams:Options

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-22 Codex Added explicit fill-history start new-group coverage
        """
        self.do_fast_restart_new_group_fill_start()

    def test_stream_restart_replay_dynamic_config(self):
        """Snapshot a dynamic replay configuration for each stream activation.

        1. Alter the configuration and verify local.json without a reboot marker.
        2. Restart only the stream and verify recovery uses the new value.
        3. Restart taosd, verify persistence, and restore the original value.

        Catalog:
            - Streams:Options

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-25 Codex Added lazy dynamic configuration coverage
            - 2026-12-25 Codex Added per-activation configuration snapshot coverage
        """
        self.do_dynamic_config_uses_activation_snapshot()


class TestStreamRestartReplayRecentTail(_StreamRestartReplayTestBase):
    def test_stream_restart_replay_recent_tail(self):
        """Verify a bounded recent WAL suffix is retained and still applies to task restarts.

        1. Write old rows, age them beyond the configured lookback, then write
           recent rows whose WAL ingest time remains inside the window.
        2. Restart taosd and verify the same Reader resolves
           ``startVer < replayStartVer < savedVer``.
        3. Close the rebuilt window, restart only the stream task, and verify the
           configured lookback is applied again and the open window is rebuilt
           from WAL before consuming post-checkpoint data.

        Catalog:
            - Streams:Options

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-23 Codex Added non-empty suffix and task-restart coverage
        """
        db = "stream_replay_recent_tail"
        stream = "s_recent_tail"
        out = "out_recent_tail"
        base = 1750000000000
        self._prepare_db(db)
        tdSql.execute("create table src(ts timestamp, v int)")
        tdSql.execute(
            f"create stream {stream} interval(10s) sliding(10s) from src "
            f"into {out} (ts, cnt, total) as "
            "select _twstart, count(*), sum(v) from %%trows"
        )
        tdStream.checkStreamStatus(stream)

        # Seed WAL before the configured lookback and close its first window.
        for ts, value in ((base, 1), (base + 500, 2), (base + 10000, 3)):
            tdSql.execute(f"insert into src values({ts}, {value})")
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} where ts={base}",
            [(base, 2, 3)],
        )
        time.sleep(self.LOOKBACK_SECONDS + 3)

        # These rows close the first window and advance the checkpoint.
        tdSql.execute(f"insert into src values({base + 100000}, 10)")
        tdSql.execute(f"insert into src values({base + 100500}, 20)")
        tdSql.execute(f"insert into src values({base + 102000}, 30)")
        tdSql.execute(f"insert into src values({base + 110000}, 40)")
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} where ts={base + 100000}",
            [(base + 100000, 3, 60)],
        )

        matches = self._restart_and_check_replay(db, stream, require_skip=True, settle_seconds=3)
        assert matches, "expected a restart replay log after taosd restart"
        for start_ver, saved_ver, replay_start, lookback, fast_restart in matches:
            assert lookback == self.LOOKBACK_SECONDS, matches
            assert fast_restart == 1, matches
            assert start_ver < replay_start < saved_ver, matches
        first_saved_ver = max(match[1] for match in matches)

        # The recent window survived the restart and remains queryable.
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} where ts={base + 100000}",
            [(base + 100000, 3, 60)],
        )

        # Row 110000 was open before the first restart. Closing it after the
        # restart must retain that row together with new input.
        tdSql.execute(f"insert into src values({base + 111000}, 50)")
        tdSql.execute(f"insert into src values({base + 120000}, 60)")
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} where ts={base + 110000}",
            [(base + 110000, 2, 90)],
        )

        # Restart only the stream task (without restarting taosd) after the new
        # checkpoint. The stream-scoped configuration must still cap this replay.
        query_id, stream_id = self._stream_identity(db, stream)
        log_dir = os.path.join(tdDnodes.getDnodeDir(1), "log")
        logs = LogReader([os.path.join(log_dir, "taosdlog.*")])
        time.sleep(1)
        tdSql.execute(f"stop stream {db}.{stream}")
        tdStream.waitStreamStatus(db, stream, "Stopped")
        tdSql.checkResultsByFunc(
            sql="select count(*) from information_schema.ins_stream_tasks "
            f"where stream_id='{query_id}' and type in ('Reader', 'Trigger')",
            func=lambda: tdSql.queryResult == [(0,)],
            retry=60,
        )
        tdSql.execute(f"start stream {db}.{stream}")
        tdStream.waitStreamStatus(db, stream, "Running")

        task_matches = self._wait_replay_log(
            logs, stream_id, min_saved_ver=first_saved_ver + 1
        )
        assert task_matches, "expected a restart replay log after stream task restart"
        for start_ver, saved_ver, replay_start, lookback, fast_restart in task_matches:
            assert lookback == self.LOOKBACK_SECONDS, task_matches
            assert fast_restart == 1, task_matches
            assert start_ver < replay_start < saved_ver, task_matches

        # Row 120000 was open before the stream-only restart. Replaying the
        # retained suffix must preserve it when row 121000 is appended and row
        # 130000 closes the window.
        tdSql.execute(f"insert into src values({base + 121000}, 70)")
        tdSql.execute(f"insert into src values({base + 130000}, 80)")
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} where ts={base + 120000}",
            [(base + 120000, 2, 130)],
        )

        # Continue consuming input after the rebuilt window.
        tdSql.execute(f"insert into src values({base + 140000}, 90)")
        self._wait_output(
            f"select cast(ts as bigint), cast(cnt as bigint), cast(total as bigint) "
            f"from {out} where ts={base + 130000}",
            [(base + 130000, 1, 80)],
        )
        print("fast restart recent WAL suffix and task restart ......... [ passed ]")

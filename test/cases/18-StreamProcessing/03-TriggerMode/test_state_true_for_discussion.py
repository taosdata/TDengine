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

from new_test_framework.utils import clusterComCheck, tdDnodes, tdLog, tdSql, etool
from new_test_framework.utils import tdStream
from new_test_framework.utils.log_reader import LogReader
import glob
import json
import os
import re
import runpy
import struct
import pytest
import time


class TestStateTrueForDiscussion:
    # Scenario M uses the literal states from the requirements discussion.
    base_ts = 1795485600000  # 2026-11-24 10:00:00 Asia/Shanghai; compare epoch offsets.
    scenario_m = [
        (0, "运行"), (40, "运行"), (50, "停机"), (55, "运行"),
        (90, "运行"), (100, "停机"), (110, "停机"), (130, "停机"),
        (140, "检修"), (150, "检修"), (170, "检修"),
        (180, "运行"), (210, "运行"),
    ]
    # Expected tuples: start/end in ms, count(*), sum of unique row bits.
    state_m = [
        (0, 40000, 2, 3), (50000, 50000, 1, 4),
        (55000, 90000, 2, 24), (100000, 130000, 3, 224),
        (140000, 170000, 3, 1792), (180000, 210000, 2, 6144),
    ]
    event_m = {
        "run": [(0, 100000, 6, 63)],
        "halt": [(50000, 55000, 2, 12), (100000, 140000, 4, 480)],
        "service": [(140000, 180000, 4, 3840)],
    }

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    # --- util ---
    def prepare(self, name):
        self.db = f"tf_discussion_{name}"
        tdSql.execute(f"drop database if exists {self.db}")
        tdSql.execute(f"create database {self.db} vgroups 1 precision 'ms' keep 36500")
        tdSql.execute(f"use {self.db}")
        tdSql.execute("create table src (ts timestamp, state_value nchar(16), mode_value nchar(16), rid bigint)")

    def insert_rows(self, rows, first_id=0):
        values = []
        for index, row in enumerate(rows, first_id):
            seconds, state = row[:2]
            mode = row[2] if len(row) > 2 else None
            state_sql = "NULL" if state is None else f"'{state}'"
            mode_sql = "NULL" if mode is None else f"'{mode}'"
            values.append(f"({self.base_ts + seconds * 1000}, {state_sql}, {mode_sql}, {1 << index})")
        tdSql.execute("insert into src values " + " ".join(values))

    def query_windows(self, clause, expected, where=""):
        tdSql.query(
            f"select cast(_wstart as bigint)-{self.base_ts}, "
            f"cast(_wend as bigint)-{self.base_ts}, count(*), sum(rid) "
            f"from src {where} {clause} order by _wstart"
        )
        if tdSql.queryRows != len(expected):
            tdLog.info(f"window result: {tdSql.queryResult}")
        tdSql.checkRows(len(expected))
        for row, values in enumerate(expected):
            for col, value in enumerate(values):
                tdSql.checkData(row, col, value)

    def event_clause(self, state, limit="END(30s)", stream=False):
        conditions = f"START WITH state_value = '{state}' END WITH state_value <> '{state}'"
        window = f"EVENT_WINDOW({conditions})" if stream else f"EVENT_WINDOW {conditions}"
        return f"{window} TRUE_FOR({limit})"

    def create_stream(self, name, clause):
        tdSql.execute(
            f"create stream {name} {clause} from src "
            f"into out_{name} as select _twstart ws, _twend we, "
            "count(*) cnt, sum(rid) row_bits from %%trows"
        )

    def check_stream(self, name, expected, retry=60):
        tdSql.checkResultsByArray(
            sql=f"select cast(ws as bigint)-{self.base_ts}, "
                f"cast(we as bigint)-{self.base_ts}, cnt, row_bits "
                f"from out_{name} order by ws",
            exp_result=expected, retry=retry,
        )

    def wait_streams_running(self, names):
        for name in names:
            for _ in range(60):
                tdSql.query(
                    "select stream_id from information_schema.ins_streams "
                    f"where db_name='{self.db}' and stream_name='{name}'"
                )
                if tdSql.queryRows == 1:
                    stream_id = tdSql.getData(0, 0)
                    tdSql.query(
                        "select status from information_schema.ins_stream_tasks "
                        f"where stream_id='{stream_id}' and type='Trigger'"
                    )
                    if tdSql.queryRows > 0 and all(
                        row[0] == "Running" for row in tdSql.queryResult
                    ):
                        break
                time.sleep(1)
            else:
                raise AssertionError(f"stream {self.db}.{name} did not become ready")

    # --- impl ---
    def do_state_whole_window(self):
        self.prepare("state")
        self.insert_rows(self.scenario_m)
        self.query_windows("state_window(state_value) extend(0)", self.state_m)
        without_glitch = [self.state_m[i] for i in (0, 2, 3, 4, 5)]
        for limit, expected in [
            ("30s", without_glitch),
            ("COUNT 2", without_glitch),
            ("30s AND COUNT 3", self.state_m[3:5]),
            ("40s OR COUNT 3", [self.state_m[0], *self.state_m[3:5]]),
            ("30001a", [self.state_m[0], self.state_m[2]]),
        ]:
            self.query_windows(f"state_window(state_value) extend(0) true_for({limit})", expected)
        # ZEROTH_STATE filters complete windows; WHERE removes source records first.
        self.query_windows(
            "state_window(state_value) extend(0) zeroth_state('停机')",
            [self.state_m[i] for i in (0, 2, 4, 5)],
        )
        self.query_windows(
            "state_window(state_value) extend(0)",
            [(0, 90000, 4, 27), self.state_m[4], self.state_m[5]],
            "where state_value <> '停机'",
        )
        print("M: W and zero-state preserve cuts ................ [ passed ]")

    def do_extend(self, extend):
        self.prepare(f"extend_{extend}")
        self.insert_rows(self.scenario_m)
        boundaries = {
            0: [(0, 40000), (50000, 50000), (55000, 90000), (100000, 130000), (140000, 170000), (180000, 210000)],
            1: [(0, 49999), (50000, 54999), (55000, 99999), (100000, 139999), (140000, 179999), (180000, 210000)],
            2: [(0, 40000), (40001, 50000), (50001, 90000), (90001, 130000), (130001, 170000), (170001, 210000)],
        }
        expected = [(*boundary, *row[2:]) for boundary, row in zip(boundaries[extend], self.state_m)]
        self.query_windows(f"state_window(state_value) extend({extend})", expected)
        # T: one record per state; query EOF must not extend the final window.
        self.prepare(f"changes_{extend}")
        self.insert_rows([(0, "运行"), (600, "停机"), (900, "运行")])
        changes = {
            0: [(0, 0, 1, 1), (600000, 600000, 1, 2), (900000, 900000, 1, 4)],
            1: [(0, 599999, 1, 1), (600000, 899999, 1, 2), (900000, 900000, 1, 4)],
            2: [(0, 0, 1, 1), (1, 600000, 1, 2), (600001, 900000, 1, 4)],
        }
        self.query_windows(f"state_window(state_value) extend({extend})", changes[extend])
        self.query_windows(f"state_window(state_value) extend({extend}) true_for(30s)",
                           [row for row in changes[extend] if row[1] - row[0] >= 30000])
        print(f"M/T: EXTEND({extend}) boundaries ................ [ passed ]")

    def do_event_queries(self):
        self.prepare("events")
        self.insert_rows(self.scenario_m)
        for name, state in [("run", "运行"), ("halt", "停机"), ("service", "检修")]:
            self.query_windows(self.event_clause(state), self.event_m[name])
        self.query_windows(self.event_clause("运行", "START(10s), END(30s)"),
                           [(0, 100000, 6, 63)])
        print("M: independent event definitions ................ [ passed ]")

    def do_event_evidence(self):
        # T: the returning row is false for END, even after a long timestamp gap.
        self.prepare("evidence_t")
        self.insert_rows([(0, "运行"), (600, "停机"), (900, "运行")])
        for limit in ("END(30s)", "END(300s)", "END(COUNT 2)"):
            self.query_windows(self.event_clause("运行", limit), [])
        # D2: two different non-running states satisfy the same END predicate.
        self.prepare("evidence_d2")
        self.insert_rows([(0, "运行"), (10, "停机"), (30, "检修"), (40, "检修"), (60, "检修")])
        for limit in ("END(30s)", "END(COUNT 3)", "END(30s AND COUNT 3)"):
            self.query_windows(self.event_clause("运行", limit), [(0, 10000, 2, 3)])
        # Q branches are independent; a query EOF does not establish an END streak.
        prefix = [(0, "运行"), (20, "运行"), (21, "停机"), (40, "停机")]
        for name, rows, expected in [
            ("prefix", prefix, []),
            ("return", prefix + [(45, "运行")], []),
            ("confirm", prefix + [(51, "停机")], [(0, 21000, 3, 7)]),
        ]:
            self.prepare(f"tail_{name}")
            self.insert_rows(rows)
            self.query_windows(self.event_clause("运行"), expected)
        print("T/D2/Q: actual END evidence and query tails ...... [ passed ]")

    def do_partial_null(self, extend):
        # D6, third input: the partial-key rows are compatible only with the next window.
        self.prepare(f"null_{extend}")
        self.insert_rows([
            (0, "运行", "自动"), (10, "运行", "自动"),
            (20, None, "手动"), (30, None, "手动"),
            (50, "停机", "手动"), (60, "停机", "手动"),
        ])
        expected = {
            0: [(0, 10000, 2, 3), (20000, 60000, 4, 60)],
            1: [(0, 19999, 2, 3), (20000, 60000, 4, 60)],
            2: [(0, 10000, 2, 3), (10001, 60000, 4, 60)],
        }
        self.query_windows(f"state_window(state_value, mode_value) extend({extend})", expected[extend])
        print(f"D6: partial NULL EXTEND({extend}) ................ [ passed ]")

    def do_streams(self, write_mode):
        self.prepare(f"stream_{write_mode}")
        tdStream.ensureSnode()
        self.create_stream("plain", "state_window(state_value) extend(0)")
        self.create_stream("whole", "state_window(state_value) extend(0) true_for(30s)")
        for name, state in [("run", "运行"), ("halt", "停机"), ("service", "检修")]:
            self.create_stream(name, self.event_clause(state, stream=True))
        self.wait_streams_running(("plain", "whole", "run", "halt", "service"))
        if write_mode == "batch":
            self.insert_rows(self.scenario_m)
        else:
            # End the first batch just before the 30-second END threshold.
            self.insert_rows(self.scenario_m[:7])
            self.insert_rows(self.scenario_m[7:8], first_id=7)
            self.check_stream("run", self.event_m["run"])
            self.insert_rows(self.scenario_m[8:11], first_id=8)
            self.check_stream("halt", self.event_m["halt"])
            self.insert_rows(self.scenario_m[11:], first_id=11)
        self.check_stream("plain", self.state_m[:-1])
        self.check_stream("whole", [self.state_m[i] for i in (0, 2, 3, 4)])
        for name in self.event_m:
            self.check_stream(name, self.event_m[name])
        # The final running window is intentionally open and has no close result.
        for name in ("plain", "whole", "run", "halt", "service"):
            tdSql.execute(f"drop stream {name}")
        print(f"M: {write_mode} stream results .................. [ passed ]")

    def do_target_query(self, scenario, extend):
        cases = {
            "m": (self.scenario_m, [
                (0, 90000, 5, 31), (100000, 130000, 3, 224),
                (140000, 170000, 3, 1792), (180000, 210000, 2, 6144),
            ], "END(30s)"),
            "t_actual_evidence": (
                [(0, "运行"), (600, "停机"), (900, "运行")],
                [(0, 900000, 3, 7)], "END(30s)"),
            "f_bidirectional": (
                [(0, "运行"), (90, "运行"), (100, "停机"), (130, "停机"),
                 (140, "运行"), (150, "停机"), (180, "停机")],
                [(0, 90000, 2, 3), (100000, 180000, 5, 124)],
                "END(30s)"),
            "g_start_qualification": (
                [(0, "运行"), (90, "运行"), (100, "停机"), (130, "停机"),
                 (140, "运行"), (200, "运行")],
                [(0, 90000, 2, 3), (140000, 200000, 2, 48)],
                "START(60s), END(30s)"),
            "h_recovery": (
                [(0, "运行"), (90, "运行"), (100, "停机"), (110, "停机"),
                 (120, "检修"), (125, "运行")],
                [(0, 125000, 6, 63)], "START(10s), END(30s)"),
        }
        rows, expected, limit = cases[scenario]
        self.prepare(f"target_{scenario}_{extend}")
        self.insert_rows(rows)
        if scenario == "m":
            boundaries = {
                0: [(0, 90000), (100000, 130000), (140000, 170000), (180000, 210000)],
                1: [(0, 99999), (100000, 139999), (140000, 179999), (180000, 210000)],
                2: [(0, 90000), (90001, 130000), (130001, 170000), (170001, 210000)],
            }
            expected = [(*boundary, *row[2:]) for boundary, row in zip(boundaries[extend], expected)]
        self.query_windows(f"state_window(state_value) extend({extend}) true_for({limit})", expected)
        print(f"target {scenario}, EXTEND({extend}) .............. [ passed ]")

    def do_target_stream_confirmation(self):
        self.prepare("target_stream")
        tdStream.ensureSnode()
        self.create_stream("target", "state_window(state_value) extend(0) true_for(END(30s))")
        self.wait_streams_running(("target",))
        self.insert_rows(self.scenario_m[:8])
        self.check_stream("target", [(0, 90000, 5, 31)], retry=10)
        self.insert_rows(self.scenario_m[8:11], first_id=8)
        self.check_stream("target", [(0, 90000, 5, 31), (100000, 130000, 3, 224)])
        self.insert_rows(self.scenario_m[11:], first_id=11)
        self.check_stream("target", [
            (0, 90000, 5, 31), (100000, 130000, 3, 224),
            (140000, 170000, 3, 1792),
        ])
        tdSql.execute("drop stream target")
        print("target M: staged END confirmations .............. [ passed ]")

    def do_target_candidate_timing(self, scenario):
        self.prepare(f"target_timing_{scenario}")
        tdStream.ensureSnode()
        limit = "END(30s)" if scenario == "d2" else "START(10s), END(30s)"
        self.create_stream("target", f"state_window(state_value) extend(0) true_for({limit})")
        self.wait_streams_running(("target",))
        if scenario == "d2":
            # At 40s the old state has enough END evidence; the 10s state does not.
            self.insert_rows([(0, "运行"), (10, "停机"), (30, "检修"), (40, "检修")])
            expected = [(0, 0, 1, 1)]
        else:
            # At 130s the 100s candidate qualified for START, but its END waits until 150s.
            self.insert_rows([(0, "运行"), (90, "运行"), (100, "停机"),
                              (110, "停机"), (120, "检修"), (130, "检修")])
            expected = [(0, 90000, 2, 3)]
        self.check_stream("target", expected, retry=10)
        tdSql.execute("drop stream target")
        print(f"target {scenario}: candidate timing ............. [ passed ]")

    def wal_versions(self, wal_path, deadline=None):
        if deadline is None:
            deadline = time.monotonic() + 10
        paths = []
        last_error = None
        while time.monotonic() < deadline:
            # Rotation can unlink a listed file before open; enumerate again on retry.
            try:
                with os.scandir(wal_path) as entries:
                    paths = [
                        os.path.join(wal_path, entry.name)
                        for entry in entries
                        if re.fullmatch(r"meta-ver[0-9]+", entry.name)
                    ]
            except FileNotFoundError as error:
                last_error = f"{wal_path}: {type(error).__name__}: {error}"
                paths = []
            for path in sorted(paths, key=lambda path: int(os.path.basename(path).removeprefix("meta-ver")), reverse=True):
                try:
                    with open(path, encoding="utf-8") as metadata_file:
                        metadata = json.load(metadata_file)["meta"]
                    return int(metadata["firstVer"]), int(metadata["lastVer"])
                except (FileNotFoundError, json.JSONDecodeError) as error:
                    last_error = f"{path}: {type(error).__name__}: {error}"
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(0.1, remaining))
        raise AssertionError(
            f"WAL metadata is unavailable before deadline: wal_path={wal_path}, "
            f"paths={paths}, last_error={last_error}"
        )

    def do_wal_metadata_retry(self, tmp_path, scenario):
        from unittest.mock import Mock, patch

        old = tmp_path / "meta-ver9"
        new = tmp_path / "meta-ver10"
        metadata = '{"meta": {"firstVer": "12", "lastVer": "34"}}'
        clock = [0.0]

        def advance(seconds):
            clock[0] += seconds
            if scenario not in ("timeout", "timeout_invalid", "temporary_only"):
                new.write_text(metadata, encoding="utf-8")

        real_scandir = os.scandir

        class ScandirEntries(list):
            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc_value, traceback):
                return False

        def enumerate_paths(path):
            entries = ScandirEntries(real_scandir(path))
            if scenario == "disappeared" and old.exists():
                old.unlink()
                new.write_text(metadata, encoding="utf-8")
            return entries

        if scenario in ("newest", "temporary_only"):
            for name in ("meta-ver.tmp", "meta-ver.tmp.tmp.195.131", "meta-ver11.tmp",
                         "meta-ver11.tmp.195.131", "meta-ver", "meta-ver11.json",
                         "meta-ver-1", "meta-ver1e2", "meta-ver\u00b2", "meta-ver\u0661"):
                (tmp_path / name).write_text("{", encoding="utf-8")
        if scenario in ("disappeared", "invalid", "timeout_invalid", "permission", "newest"):
            old.write_text("{" if scenario in ("invalid", "timeout_invalid") else metadata, encoding="utf-8")
        if scenario == "newest":
            old.write_text('{"meta": {"firstVer": "1", "lastVer": "2"}}', encoding="utf-8")
            new.write_text(metadata, encoding="utf-8")

        fake_time = Mock(monotonic=lambda: clock[0], sleep=advance)
        with patch(f"{__name__}.time", fake_time), patch.object(os, "scandir", side_effect=enumerate_paths):
            if scenario in ("timeout", "timeout_invalid", "temporary_only"):
                with pytest.raises(AssertionError) as error:
                    self.wal_versions(str(tmp_path), deadline=0.25)
                assert str(tmp_path) in str(error.value)
                if scenario in ("timeout", "temporary_only"):
                    assert "paths=[]" in str(error.value)
                    assert "last_error=None" in str(error.value)
                else:
                    assert str(old) in str(error.value)
                    assert "JSONDecodeError" in str(error.value)
                assert clock[0] == 0.25
            elif scenario == "permission":
                with patch.object(os, "scandir", side_effect=PermissionError("denied")):
                    with pytest.raises(PermissionError):
                        self.wal_versions(str(tmp_path), deadline=0.25)
                assert clock[0] == 0
            else:
                assert self.wal_versions(str(tmp_path), deadline=0.25) == (12, 34)
                assert clock[0] == (0.1 if scenario in ("empty", "disappeared", "invalid") else 0)
        print(f"WAL metadata {scenario} ....................... [ passed ]")

    def do_checkpoint_after_wal_rotation(self, stage, tmp_path):
        for scenario in ("empty", "disappeared", "invalid", "timeout", "timeout_invalid", "permission", "newest", "temporary_only"):
            scenario_path = tmp_path / scenario
            scenario_path.mkdir()
            self.do_wal_metadata_retry(scenario_path, scenario)

        database = "tf_discussion_wal_recovery"
        self.db = database
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(
            f"create database {database} vgroups 1 precision 'ms' keep 36500 "
            "wal_retention_period 1 wal_retention_size 0 wal_roll_period 1"
        )
        tdSql.execute(f"use {database}")
        super_history = stage == "history_super"
        if super_history:
            tdSql.execute("create stable source (ts timestamp, state_value nchar(16), rid bigint) tags (tag_value int)")
            tdSql.execute("create table src using source tags (1)")
        else:
            tdSql.execute("create table src (ts timestamp, state_value nchar(16), rid bigint)")
        tdSql.execute("create table noise (ts timestamp, value int)")
        initial_rows = (
            f"insert into src values ({self.base_ts}, '运行', 1) "
            f"({self.base_ts + 1000}, '运行', 2) "
            f"({self.base_ts + 2000}, '停机', 4) "
            f"({self.base_ts + 3000}, '停机', 8)"
        )
        history = stage in ("history", "history_super")
        if history:
            tdSql.execute(initial_rows + f" ({self.base_ts + 4000}, '检修', 16)")
        options = "stream_options(fill_history) " if history else ""
        source = "source partition by tbname" if super_history else "src"
        tdSql.execute(
            "create stream target state_window(state_value) extend(0) "
            f"zeroth_state('停机') true_for(END(COUNT 2)) from {source} "
            f"{options}into out_target as "
            "select _twstart ws, _twend we, count(*) cnt, sum(rid) row_bits from %%trows"
        )
        self.wait_streams_running(("target",))
        tdSql.query(f"show {database}.vgroups")
        vgroup_id = tdSql.getData(0, 0)
        wal_path = os.path.join(tdDnodes.getDnodeDir(1), "data", "vnode", f"vnode{vgroup_id}", "wal")

        tdSql.execute(f"flush database {database}")
        _, deployment_last_version = self.wal_versions(wal_path)

        if not history:
            tdSql.execute(initial_rows)
        self.check_stream("target", [(0, 1000, 2, 3)], retry=20)
        tdSql.execute(f"flush database {database}")
        _, pending_wal_floor = self.wal_versions(wal_path)
        pending_wal_floor += 1
        tdSql.execute(f"alter vgroup {vgroup_id} set keep {pending_wal_floor}")
        if not history:
            tdSql.execute(f"insert into src values ({self.base_ts + 4000}, '检修', 16)")
        if stage != "open" and not history:
            tdSql.execute(f"insert into src values ({self.base_ts + 5000}, '检修', 32) "
                          f"({self.base_ts + 6000}, '运行', 64)")
        if stage == "closed":
            tdSql.execute(f"insert into src values ({self.base_ts + 7000}, '运行', 128)")
            self.check_stream("target", [(0, 1000, 2, 3), (4000, 5000, 2, 48)], retry=20)
        values = " ".join(f"({self.base_ts + noise_id}, {noise_id})" for noise_id in range(20))
        tdSql.execute(f"insert into noise values {values}")
        time.sleep(10)
        tdSql.query(
            "select stream_id from information_schema.ins_streams "
            f"where db_name='{database}' and stream_name='target'"
        )
        stream_id = tdSql.getData(0, 0)
        checkpoint_path = os.path.join(
            tdDnodes.getDnodeDir(1), "data", "snode", "checkpoint", f"{stream_id}.ck"
        )
        tdSql.execute("stop stream target")
        deadline = time.monotonic() + 30
        checkpoint_start = 0
        checkpoint_format = 0
        while time.monotonic() < deadline:
            try:
                with open(checkpoint_path, "rb") as checkpoint_file:
                    checkpoint = checkpoint_file.read(49)
                if len(checkpoint) == 49:
                    checkpoint_format = struct.unpack_from("<i", checkpoint, 24)[0]
                    checkpoint_start = struct.unpack_from("<q", checkpoint, 37)[0]
                    if checkpoint_start > pending_wal_floor:
                        break
            except FileNotFoundError:
                pass
            time.sleep(0.2)
        assert checkpoint_start > pending_wal_floor, "stream stop did not persist the processed WAL cursor"
        assert checkpoint_format == 20, checkpoint_format
        assert deployment_last_version < pending_wal_floor < checkpoint_start
        tdSql.execute(f"alter vgroup {vgroup_id} set keep {pending_wal_floor}")
        tdSql.execute(f"flush database {database}")
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            first_version, _ = self.wal_versions(wal_path, deadline=deadline)
            if first_version > deployment_last_version:
                assert first_version <= pending_wal_floor, "WAL rotation removed pending input"
                break
            tdSql.execute("insert into noise values (now, 1)")
            tdSql.execute(f"flush database {database}")
            time.sleep(0.5)
        else:
            raise AssertionError("old state-window WAL did not rotate before the recovery test")

        tdSql.execute("start stream target")
        self.wait_streams_running(("target",))
        if stage == "open" or history:
            tdSql.execute(f"insert into src values ({self.base_ts + 5000}, '检修', 32) "
                          f"({self.base_ts + 6000}, '运行', 64)")
        if stage != "closed":
            tdSql.execute(f"insert into src values ({self.base_ts + 7000}, '运行', 128)")
        tdSql.execute(f"insert into src values ({self.base_ts + 8000}, '停机', 256) "
                      f"({self.base_ts + 9000}, '停机', 512)")
        self.check_stream("target", [(0, 1000, 2, 3), (4000, 5000, 2, 48), (6000, 7000, 2, 192)], retry=30)
        tdSql.execute("drop stream target")
        print("state WAL rotation checkpoint recovery ........ [ passed ]")

    def do_history_tag_batch(self, restart):
        self.db = "tf_discussion_history_tags"
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {self.db}")
        tdSql.execute(f"create database {self.db} vgroups 1 precision 'ms' keep 36500")
        tdSql.execute(f"use {self.db}")
        tdSql.execute("create stable src (ts timestamp, state_value int, value int, rid bigint) "
                      "tags (gid int, threshold int)")
        count = 129
        with etool.data_write_log():
            for group in range(2):
                for table in range(count):
                    tdSql.execute(f"create table c{group}_{table} using src tags ({group}, 20)")
                inserts = " ".join(
                    f"c{group}_{table} values ({self.base_ts + table * 10}, 0, 10, {table + 1}) "
                    f"({self.base_ts + table * 10 + 1}, 0, 10, {table + 1}) "
                    f"({self.base_ts + 10000 + table * 10}, 1, 10, {10 * (table + 1)}) "
                    f"({self.base_ts + 10001 + table * 10}, 1, 10, {10 * (table + 1)})"
                    for table in range(count)
                )
                tdSql.execute(f"insert into {inserts}")
        tdSql.execute(f"flush database {self.db}")
        tdSql.execute(
            "create stream history_tags state_window(state_value) true_for(end(count 2)) "
            "from src partition by tbname, gid stream_options(fill_history | pre_filter(value < threshold)) "
            "into out_history_tags tags(source_table varchar(64) as tbname, group_id int as gid) as "
            "select _twstart ws, _twend we, count(*) cnt, sum(rid) total from %%trows"
        )
        try:
            self.wait_streams_running(("history_tags",))
            query = (f"select group_id, source_table, cast(ws as bigint)-{self.base_ts}, "
                     f"cast(we as bigint)-{self.base_ts}, cnt, total "
                     "from out_history_tags order by group_id, source_table, ws")
            initial = sorted((group, f"c{group}_{table}", table * 10, table * 10 + 1, 2, 2 * (table + 1))
                             for group in range(2) for table in range(count))
            tdSql.checkResultsByArray(sql=query, exp_result=initial, retry=60)
            for group in range(2):
                for table in range(count):
                    tdSql.execute(f"alter table c{group}_{table} set tag threshold=5")
            if restart != "live":
                tdSql.execute("stop stream history_tags")
                if restart == "process":
                    dnode = tdDnodes.dnodes[0]
                    original_path = dnode.binPath
                    if os.path.isfile(self.taos_bin_path):
                        dnode.binPath = self.taos_bin_path
                    try:
                        tdDnodes.stop(1)
                        tdDnodes.start(1)
                    finally:
                        dnode.binPath = original_path
                    tdSql.execute(f"use {self.db}")
                tdSql.execute("start stream history_tags")
                self.wait_streams_running(("history_tags",))
            for group in range(2):
                inserts = " ".join(
                    f"c{group}_{table} values ({self.base_ts + 15000 + table * 10}, 99, 10, 999999) "
                    f"({self.base_ts + 15001 + table * 10}, 99, 10, 999999) "
                    f"({self.base_ts + 20000 + table * 10}, 2, 1, 100000) "
                    f"({self.base_ts + 20001 + table * 10}, 2, 1, 200000) "
                    f"({self.base_ts + 30000 + table * 10}, 3, 1, 300000) "
                    f"({self.base_ts + 30001 + table * 10}, 3, 1, 400000)"
                    for table in range(count)
                )
                tdSql.execute(f"insert into {inserts}")
            expected = list(initial)
            for group in range(2):
                for table in range(count):
                    expected.append((group, f"c{group}_{table}", 20000 + table * 10,
                                     20001 + table * 10, 2, 300000))
            tdSql.checkResultsByArray(sql=query, exp_result=sorted(expected), retry=60)
        finally:
            tdSql.execute("drop stream if exists history_tags")
        print("state historical batch tags ................... [ passed ]")

    def do_wal_tag_change_backlog(self, initial_enabled):
        self.db = "tf_wal_tag_backlog"
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {self.db}")
        tdSql.execute(f"create database {self.db} vgroups 1 precision 'ms' keep 36500")
        tdSql.execute(f"use {self.db}")
        tdSql.execute("create stable events (ts timestamp, state_value int, value int) tags (enabled int)")
        tdSql.execute(f"create table src using events tags ({initial_enabled})")
        tdSql.execute(
            "create stream wal_tags state_window(state_value) extend(0) true_for(end(count 2)) "
            "from events partition by tbname "
            "stream_options(pre_filter(enabled=1 or state_value=2 or state_value>=90)) "
            "into out_wal_tags as select _twstart ws, _twend we, _twrownum accepted, "
            "count(*) cnt, sum(value) total from %%trows"
        )
        try:
            self.wait_streams_running(("wal_tags",))
            query = (f"select cast(ws as bigint)-{self.base_ts}, cast(we as bigint)-{self.base_ts}, "
                     "accepted, cnt, total from out_wal_tags order by ws")
            tdSql.execute(f"insert into src values ({self.base_ts - 40}, 90, 1) ({self.base_ts - 39}, 90, 2) "
                          f"({self.base_ts - 30}, 91, 3) ({self.base_ts - 29}, 91, 4)")
            prefix = [(-40, -39, 2, 2, 3), (-30, -29, 2, 2, 7)]
            tdSql.checkResultsByArray(sql=query, exp_result=prefix[:1], retry=60)
            time.sleep(10)
            tdSql.query("select stream_id from information_schema.ins_streams "
                        f"where db_name='{self.db}' and stream_name='wal_tags'")
            checkpoint_path = os.path.join(tdDnodes.getDnodeDir(1), "data", "snode", "checkpoint",
                                           f"{tdSql.getData(0, 0)}.ck")
            previous_mtime = os.stat(checkpoint_path).st_mtime_ns if os.path.exists(checkpoint_path) else 0
            tdSql.execute("stop stream wal_tags")
            tdStream.waitStreamStatus(self.db, "wal_tags", "Stopped")
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if os.path.exists(checkpoint_path) and os.stat(checkpoint_path).st_mtime_ns > previous_mtime:
                    break
                time.sleep(0.2)
            else:
                raise AssertionError("STOP did not persist a new checkpoint before queuing WAL changes")
            tdSql.execute(f"insert into src values ({self.base_ts}, 1, 11) ({self.base_ts + 1}, 1, 12)")
            tdSql.execute(f"alter table src set tag enabled={1 - initial_enabled}")
            tdSql.execute(f"insert into src values ({self.base_ts + 10}, 2, 21) ({self.base_ts + 11}, 2, 22) "
                          f"({self.base_ts + 20}, 3, 31) ({self.base_ts + 21}, 3, 32)")
            tdSql.execute("start stream wal_tags")
            self.wait_streams_running(("wal_tags",))
            expected = prefix + ([(0, 1, 2, 2, 23)] if initial_enabled else [(10, 11, 2, 2, 43)])
            tdSql.checkResultsByArray(
                sql=query,
                exp_result=expected, retry=60,
            )
        finally:
            tdSql.execute("drop stream if exists wal_tags")
        print("WAL tag change backlog ....................... [ passed ]")

    def do_history_first_close_recalc(self, source_type, restart, row_count=8193):
        self.db = f"tf_calc_pages_{source_type}_{int(restart)}"
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {self.db}")
        tdSql.execute(f"create database {self.db} vgroups 1 precision 'ms' keep 36500")
        tdSql.execute(f"use {self.db}")
        width = 4096
        schema = "(ts timestamp, state_value int, value bigint, payload varchar(4096))"
        if source_type == "super":
            tdSql.execute(f"create stable events {schema} tags (grp int)")
            for table in range(2):
                tdSql.execute(f"create table src{table} using events tags (1)")
            source = "events partition by tbname"
            tables = 2
        else:
            tdSql.execute(f"create table src0 {schema}")
            source = "src0"
            tables = 1
        payload = "x" * width
        with etool.data_write_log():
            for table in range(tables):
                for first in range(0, row_count, 128):
                    values = " ".join(
                        f"({self.base_ts + row * tables + table}, 1, {row + 1}, '{payload}')"
                        for row in range(first, min(first + 128, row_count))
                    )
                    tdSql.execute(f"insert into src{table} values {values}")
        tdSql.execute(f"flush database {self.db}")
        tdSql.execute(
            "create stream calc_pages state_window(state_value) extend(0) true_for(end(count 2)) "
            f"from {source} stream_options(fill_history) into result_pages "
            "as select _twstart ws, _twend we, _twrownum accepted, count(*) cnt, sum(value) total, "
            "sum(length(payload)) payload_bytes from %%trows"
        )
        try:
            self.wait_history_complete(self.db, "calc_pages")
            if restart:
                tdSql.execute("stop stream calc_pages")
                tdStream.waitStreamStatus(self.db, "calc_pages", "Stopped")
                tdSql.execute("start stream calc_pages")
                self.wait_streams_running(("calc_pages",))
            for table in range(tables):
                tdSql.execute(f"insert into src{table} values "
                              f"({self.base_ts + row_count * tables + table}, 1, {row_count + 1}, '{payload}')")
            close_ts = (row_count + 1) * tables
            for table in range(tables):
                tdSql.execute(f"insert into src{table} values ({self.base_ts + close_ts}, 2, 0, '') "
                              f"({self.base_ts + close_ts + 1}, 2, 0, '')")
            count = row_count + 1
            total = (row_count + 1) * (row_count + 2) // 2
            tdSql.checkResultsByArray(
                sql=f"select cast(ws as bigint)-{self.base_ts}, cast(we as bigint)-{self.base_ts}, "
                    "accepted, cnt, total, payload_bytes from result_pages order by ws",
                exp_result=[(table, row_count * tables + table, count, count, total, count * width)
                            for table in range(tables)], retry=90,
            )
        finally:
            tdSql.execute("drop stream if exists calc_pages")
        print("historical first-close recalculation .......... [ passed ]")

    # --- main ---
    @pytest.mark.parametrize("source_type,restart", [("normal", False), ("super", False), ("normal", True)])
    def test_history_calc_pages(self, source_type, restart):
        """Repair a history boundary window through existing recalculation

        1. Flush 8193 wide historical rows per table, spanning storage blocks.
        2. Complete open windows with WAL rows, including two independent child-table partitions.
        3. Verify exact boundaries, accepted rows, COUNT, SUM and variable-length byte totals.
        4. Repeat the normal-table scenario after STOP/START recovery.

        Catalog:
            - Stream

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-30 Codex Add bounded historical calculation paging regression
            - 2026-12-01 Codex Reuse first-close recalculation and existing historical reads
        """
        self.do_history_first_close_recalc(source_type, restart)

    def test_history_calc_large_window(self):
        """Recalculate a boundary window larger than one RPC packet

        1. Flush 131073 rows with 4096-byte values, exceeding 512 MiB before protocol overhead.
        2. Close the historical window with realtime data and verify complete aggregate values.
        3. Use existing historical calculation batches without the added WAL history paging protocol.

        Catalog:
            - Stream

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-30 Codex Add original RPC-limit regression
        """
        self.do_history_first_close_recalc("normal", False, row_count=131073)

    @pytest.mark.parametrize("initial_enabled", [0, 1])
    def test_wal_tag_change_backlog(self, initial_enabled):
        """Use submission tags consistently across a queued WAL tag change

        1. Establish an open window, stop the stream and queue data, SET TAG and closing rows.
        2. Resume with both directions of the tag filter change and no FILL_HISTORY.
        3. Verify original membership, window boundaries, accepted count, COUNT and SUM.

        Catalog:
            - Stream

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-30 Codex Add WAL tag change backlog regression
        """
        self.do_wal_tag_change_backlog(initial_enabled)

    @pytest.mark.parametrize("restart", ["live", "checkpoint", "process"])
    def test_history_tag_batch(self, restart):
        """First-close recalculation applies updated tags across historical partitions

        1. Fill history from 258 child-table partitions and observe the first closed windows.
        2. Update filter tags after deployment, then close the remaining historical windows with realtime rows.
        3. Verify exact boundaries, counts and sums with and without STOP/START checkpoint recovery.
        4. Preserve completed results and exclude filtered historical rows from first-close recalculation.
        5. Rebuild the Reader cache after a taosd restart with the original database and checkpoint.

        Catalog:
            - Stream

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-30 Codex Add batch historical tag regression
        """
        self.do_history_tag_batch(restart)

    def test_history_tag_replay_continuation(self):
        """Recalculate batched historical input with current filter tags after restart.

        1. Read 8193 historical rows, spanning multiple Reader response pages.
        2. Change the filter tag and restore the completed-history checkpoint.
        3. Close historical and live windows and verify that only currently accepted rows contribute.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-30 Codex Add historical tag replay continuation regression
        """
        self.db = "tf_history_tag_pages"
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {self.db}")
        tdSql.execute(f"create database {self.db} vgroups 1 precision 'ms' keep 36500")
        tdSql.execute(f"use {self.db}")
        tdSql.execute("create stable events (ts timestamp, state_value int, value int) tags (threshold int)")
        tdSql.execute("create table src using events tags (20)")
        rows = 8193
        with etool.data_write_log():
            for first in range(0, rows, 512):
                values = " ".join(f"({self.base_ts + row}, 1, 10)" for row in range(first, min(first + 512, rows)))
                tdSql.execute("insert into src values " + values)
        tdSql.execute(f"flush database {self.db}")
        tdSql.execute(
            "create stream history_tags state_window(state_value) extend(0) true_for(end(count 2)) "
            "from events partition by tbname stream_options(fill_history | pre_filter(value < threshold)) "
            "into result as select _twstart ws, _twend we, count(*) cnt, sum(value) total from %%trows"
        )
        try:
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline:
                tdSql.query("select history_progress_pct from information_schema.ins_streams "
                            f"where db_name='{self.db}' and stream_name='history_tags'")
                if tdSql.queryRows == 1 and tdSql.getData(0, 0) == 100:
                    break
                time.sleep(0.5)
            else:
                raise AssertionError("paged history did not complete")
            tdSql.execute("stop stream history_tags")
            tdSql.execute("alter table src set tag threshold=5")
            tdSql.execute("start stream history_tags")
            tdSql.execute(f"insert into src values ({self.base_ts + rows}, 2, 1) "
                          f"({self.base_ts + rows + 1}, 2, 1) "
                          f"({self.base_ts + rows + 2}, 3, 1) ({self.base_ts + rows + 3}, 3, 1)")
            tdSql.checkResultsByArray(
                sql=f"select cast(ws as bigint)-{self.base_ts}, cast(we as bigint)-{self.base_ts}, "
                    "cnt, total from result order by ws",
                exp_result=[(rows, rows + 1, 2, 2)],
                retry=60,
            )
        finally:
            tdSql.execute("drop stream if exists history_tags")

    def do_committed_prefix_pseudocolumns(self, count):
        self.prepare(f"prefix_cells_{count}")
        tdSql.execute("create table blocks (ts timestamp, state_value int, value int)")
        for first in range(0, count, 512):
            values = " ".join(f"({self.base_ts + row * 10}, 1, 1)" for row in range(first, min(first + 512, count)))
            tdSql.execute("insert into blocks values " + values, show=False)
        tdSql.execute(f"flush database {self.db}")
        next_ts = self.base_ts + count * 10
        tdSql.execute(f"insert into blocks values ({next_ts}, 2, 2) ({next_ts + 10}, 2, 4)")
        expected = [(self.base_ts, next_ts - 1, count * 10 - 1, count, count),
                    (next_ts, next_ts + 10, 10, 2, 6)]
        for whole_window in ["", "15a, "]:
            tdSql.query(
                "select cast(_wstart as bigint), cast(_wend as bigint), _wduration, count(*), sum(value) "
                f"from blocks state_window(state_value) extend(1) true_for({whole_window}end(count 2)) order by _wstart"
            )
            assert list(tdSql.queryResult) == (expected if not whole_window else expected[:1])

    @pytest.mark.parametrize("count", [2, 4096])
    def test_committed_prefix_pseudocolumns(self, count):
        """Refresh EXTEND boundaries after a committed prefix closes across scan blocks.

        1. Flush a complete A prefix before inserting the B confirmation rows.
        2. Check window start, end, duration, count and sum with small and full scan blocks.
        3. Verify whole-window filtering uses the same final boundary as the output cells.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-30 Add committed-prefix boundary regression
        """
        self.do_committed_prefix_pseudocolumns(count)

    def test_state_whole_window(self):
        """Discussion M: whole-window filtering preserves state cuts.

        Verify duration, COUNT, AND/OR and zero-state filtering using exact row membership.

        Catalog:
            - Streams:StateWindow

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-25 Codex Add discussion scenario baselines
        """
        self.do_state_whole_window()

    @pytest.mark.parametrize("extend", [0, 1, 2])
    def test_extend(self, extend):
        """Discussion M/T: state boundaries and change-only reporting.

        Verify all EXTEND modes, one-millisecond boundaries, tail and W interaction.

        Catalog:
            - Streams:StateWindow

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-25 Codex Add discussion scenario baselines
        """
        self.do_extend(extend)

    def test_event_queries(self):
        """Discussion M: three independent events overlap.

        Verify END backtracking, retained glitches, inclusive end rows and START/END.

        Catalog:
            - Streams:EventWindow

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-25 Codex Add discussion scenario baselines
        """
        self.do_event_queries()

    def test_event_evidence(self):
        """Discussion T/D2/Q: END evidence and finite query tails.

        Verify sparse reporting, changing non-running states and independent tail branches.

        Catalog:
            - Streams:EventWindow

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-25 Codex Add discussion scenario baselines
        """
        self.do_event_evidence()

    @pytest.mark.parametrize("extend", [0, 1, 2])
    def test_partial_null(self, extend):
        """Discussion D6: preserve partial-NULL source rows.

        Verify compatible partial rows stay with the next state for every EXTEND mode.

        Catalog:
            - Streams:StateWindow

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-25 Codex Add discussion scenario baselines
        """
        self.do_partial_null(extend)

    @pytest.mark.parametrize("write_mode", ["batch", "split"])
    def test_streams(self, write_mode):
        """Discussion M: current state and event stream close results.

        Compare exact boundaries and row membership with batch and staged writes.

        Catalog:
            - Streams:StateWindow

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-25 Codex Add discussion scenario baselines
        """
        self.do_streams(write_mode)

    @pytest.mark.parametrize("scenario,extend", [
        ("m", 0), ("m", 1), ("m", 2), ("t_actual_evidence", 0),
        ("f_bidirectional", 0), ("g_start_qualification", 0), ("h_recovery", 0),
    ])
    def test_target_state_roles(self, scenario, extend):
        """Target state START/END rules and row ownership.

        Exercise proposed state-role SQL against exact boundaries and source-row bits.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-11-25 Codex Add executable target scenarios
        """
        self.do_target_query(scenario, extend)

    def test_target_stream_confirmation(self):
        """Target state END confirms each window after sufficient records.

        Check staged writes at 130, 170 and 210 seconds without publishing the open tail.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-11-25 Codex Add staged target confirmation case
        """
        self.do_target_stream_confirmation()

    @pytest.mark.parametrize("stage", ["open", "end_pending", "closed", "history", "history_super"])
    def test_checkpoint_after_wal_rotation(self, stage, tmp_path):
        """Verify snapshot recovery after deployment WAL rotation, including history.

        Verify that a checkpoint can resume from retained recent input after the
        deployment WAL has rotated, without repeating a confirmed output. Cover
        both normal tables and supertable history grouped by child table.
        Before recovery, verify bounded metadata read retries, numeric version
        order, exclusion of temporary and malformed filenames, and access errors.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-11-29 Codex Add old-WAL checkpoint recovery regression
            - 2026-12-03 hrchen-ci Retry metadata reads across WAL rotation
            - 2026-12-08 hrchen Include all eight metadata read regression scenarios
        """
        self.do_checkpoint_after_wal_rotation(stage, tmp_path)

    @pytest.mark.parametrize("scenario", ["d2", "h_ordered_candidates"])
    def test_target_candidate_timing(self, scenario):
        """Target state candidates publish only after independent END confirmation.

        Check D2 cross-state evidence and H qualified-candidate ordering during staged writes.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-11-25 Codex Distinguish final rows from confirmation timing
        """
        self.do_target_candidate_timing(scenario)

    def do_history_restart_completion(self, delete_child=False, recreate_child=False, source_type="super"):
        db = "tf_history_deleted_id8" if delete_child else "tf_history_restart_id8"
        base_ts = 1795485600000
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} vgroups 1 precision 'ms' keep 36500")
        tdSql.execute(f"use {db}")
        if source_type == "normal":
            tdSql.execute("create table src (ts timestamp, state_value int, value int)")
            source_clause = "from src"
        else:
            tdSql.execute("create stable events (ts timestamp, state_value int, value int) tags (grp int)")
            tdSql.execute("create table src using events tags (1)")
            source_clause = "from events partition by tbname"
        tdSql.execute(f"insert into src values ({base_ts}, 1, 10) ({base_ts + 1000}, 1, 20)")
        tdStream.ensureSnode()
        tdSql.execute(
            "create stream s state_window(state_value) extend(0) true_for(END(COUNT 2)) "
            f"{source_clause} stream_options(fill_history) into result "
            "as select _twstart ws, _twend we, count(*) cnt, sum(value) total from %%trows"
        )
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            tdSql.query(
                "select history_progress_pct from information_schema.ins_streams "
                f"where db_name='{db}' and stream_name='s'"
            )
            if tdSql.queryRows == 1 and tdSql.getData(0, 0) == 100:
                break
            time.sleep(0.5)
        else:
            raise AssertionError("history did not complete")
        tdSql.execute("stop stream s")
        tdSql.execute(f"insert into src values ({base_ts + 2000}, 2, 0) ({base_ts + 3000}, 2, 0)")
        if delete_child:
            tdSql.execute("drop table src")
            if recreate_child:
                tdSql.execute("create table src using events tags (1)")
                tdSql.execute(
                    f"insert into src values ({base_ts}, 1, 100) ({base_ts + 1000}, 1, 200) "
                    f"({base_ts + 2000}, 2, 0) ({base_ts + 3000}, 2, 0)"
                )
        tdSql.execute("start stream s")
        if delete_child:
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                tdSql.query(
                    "select status, message from information_schema.ins_streams "
                    f"where db_name='{db}' and stream_name='s'"
                )
                if tdSql.queryRows == 1 and tdSql.getData(0, 0) == "Failed":
                    assert "WAL log does not exist" in tdSql.getData(0, 1), tdSql.queryResult
                    tdSql.query("select * from result")
                    tdSql.checkRows(0)
                    tdSql.execute("drop stream s")
                    return
                time.sleep(0.5)
            raise AssertionError(f"stream after deleting historical child: {tdSql.queryResult}")
        tdSql.checkResultsByArray(
            sql=f"select cast(ws as bigint)-{base_ts}, cast(we as bigint)-{base_ts}, "
                "cnt, total from result order by ws",
            exp_result=[(0, 1000, 2, 30)],
            retry=60,
        )
        tdSql.execute("drop stream s")
        print("history restart completion ....................... [ passed ]")

    @pytest.mark.parametrize("source_type", ["super", "normal"])
    def test_history_restart_completion(self, source_type):
        """Complete an open historical state window after stream restart.

        Stop after history reaches 100%, immediately write closing rows, then
        restart and verify that the historical aggregate survives.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-11-30 Codex Add historical restart regression
        """
        self.do_history_restart_completion(source_type=source_type)

    def do_history_early_stop_recovery(self, source_type, mutation):
        database = "tf_history_early_stop_acceptance"
        row_count = 400000
        self.db = database
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} vgroups 1 precision 'ms' keep 36500")
        tdSql.execute(f"use {database}")
        if source_type == "normal":
            tdSql.execute("create table src (ts timestamp, state_value int, value int)")
            source_clause = "from src"
        else:
            tdSql.execute("create stable events (ts timestamp, state_value int, value int) tags (grp int)")
            tdSql.execute("create table src using events tags (1)")
            source_clause = "from events partition by tbname"
        with etool.data_write_log():
            for first in range(0, row_count, 512):
                values = " ".join(
                    f"({self.base_ts + row}, 1, {row + 1})"
                    for row in range(first, min(first + 512, row_count))
                )
                tdSql.execute("insert into src values " + values, show=False)
        tdSql.execute(f"flush database {database}")
        tdSql.query("show dnode 1 variables like 'stDebugFlag'")
        original_debug = int(tdSql.getData(0, 2))
        tdSql.execute("alter dnode 1 'stDebugFlag' '143'")
        try:
            log_reader = LogReader([os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.*")])
            tdSql.execute(
                "create stream s state_window(repeat(cast(state_value as varchar(1)), 8192)) "
                "extend(0) true_for(END(COUNT 2)) "
                f"{source_clause} stream_options(fill_history) into result as "
                "select _twstart ws, _twend we, count(*) cnt, sum(value) total from %%trows"
            )
            tdSql.query("select stream_id from information_schema.ins_streams "
                        f"where db_name='{database}' and stream_name='s'")
            tdSql.checkRows(1)
            stream_id = tdSql.getData(0, 0)
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                lines = log_reader.read().splitlines()
                if any(f"STREAM:{stream_id}," in line and "receive pull response of type 7 " in line
                       for line in lines):
                    break
                time.sleep(0.01)
            else:
                raise AssertionError("historical continuation response was not observed")
            tdSql.execute("stop stream s")
            checkpoint_path = os.path.join(tdDnodes.getDnodeDir(1), "data", "snode", "checkpoint",
                                           f"{stream_id}.ck")
            deadline = time.monotonic() + 30
            while not os.path.exists(checkpoint_path) and time.monotonic() < deadline:
                time.sleep(0.05)
            with open(checkpoint_path, "rb") as checkpoint_file:
                checkpoint = checkpoint_file.read()
            checkpoint_format = struct.unpack_from("<i", checkpoint, 24)[0]
            assert checkpoint_format == 19, f"history already handed off: format={checkpoint_format}"
            wal_readers = struct.unpack_from("<i", checkpoint, 29)[0]
            assert wal_readers == 1, wal_readers
            cutoff_offset = 33 + wal_readers * 20
            cutoff_count = struct.unpack_from("<i", checkpoint, cutoff_offset)[0]
            history_offset = cutoff_offset + 4 + cutoff_count * 16
            assert checkpoint[history_offset] == 0, "STOP happened after history completed"
            external_readers, external_bindings, predecessors = struct.unpack_from(
                "<iii", checkpoint, history_offset + 1
            )
            assert (external_readers, external_bindings, predecessors) == (0, 0, 1)
            predecessor_offset = history_offset + 1 + struct.calcsize("<iii")
            prefix_offset = predecessor_offset + struct.calcsize("<qb4q")
            prefix_rows, _, first_ts, last_ts = struct.unpack_from("<QQqq", checkpoint, prefix_offset)
            assert 0 < prefix_rows < row_count, f"not a partial accepted prefix: {prefix_rows}"
            assert (first_ts, last_ts) == (self.base_ts, self.base_ts + prefix_rows - 1)
            tdLog.info(f"mid-history checkpoint preserves {prefix_rows}/{row_count} accepted rows")
            if mutation != "keep":
                tdSql.execute("drop table src")
                if mutation == "recreate":
                    tdSql.execute("create table src using events tags (1)")
                    tdSql.execute(f"insert into src values ({self.base_ts}, 1, -1)")
            if mutation != "drop":
                tdSql.execute(
                    f"insert into src values ({self.base_ts + row_count}, 2, 0) "
                    f"({self.base_ts + row_count + 1}, 2, 0)"
                )
            tdSql.execute("start stream s")
            if mutation == "keep":
                tdSql.checkResultsByArray(
                    sql=f"select cast(ws as bigint)-{self.base_ts}, cast(we as bigint)-{self.base_ts}, "
                        "cnt, total from result order by ws",
                    exp_result=[(0, row_count - 1, row_count, row_count * (row_count + 1) // 2)],
                    retry=600,
                )
            else:
                deadline = time.monotonic() + 90
                while time.monotonic() < deadline:
                    tdSql.query("select status, message from information_schema.ins_streams "
                                f"where db_name='{database}' and stream_name='s'")
                    if tdSql.queryRows == 1 and tdSql.getData(0, 0) == "Failed":
                        assert "WAL log does not exist" in tdSql.getData(0, 1), tdSql.queryResult
                        break
                    time.sleep(0.2)
                else:
                    raise AssertionError(f"missing accepted history did not fail: {tdSql.queryResult}")
                if self.output_exists(database, "result"):
                    tdSql.query("select * from result")
                    tdSql.checkRows(0)
        finally:
            try:
                tdSql.execute("drop stream if exists s")
                tdSql.execute(f"drop database if exists {database}")
            finally:
                tdSql.execute(f"alter dnode 1 'stDebugFlag' '{original_debug}'")
        print(f"history early STOP {source_type}/{mutation}, prefix {prefix_rows}/{row_count} ........ [ passed ]")

    @pytest.mark.parametrize("source_type,mutation", [
        ("normal", "keep"), ("super", "keep"), ("super", "drop"), ("super", "recreate"),
    ])
    def test_history_early_stop_recovery(self, source_type, mutation):
        """Preserve a partially scanned historical prefix across STOP and START.

        Stop after a historical continuation response and verify that the persisted
        checkpoint contains a nonzero partial prefix with history still unfinished.
        For normal and grouped child tables require exact boundaries, count and sum.
        Allow history replay and the subsequent close-window recalculation to finish
        under sanitizer builds; this checks recovery correctness, not performance.
        Removing or replacing the accepted child must fail without partial output.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-01 Codex Add real mid-history STOP recovery regression
        """
        self.do_history_early_stop_recovery(source_type, mutation)

    @pytest.mark.parametrize("recreate_child", [False, True])
    def test_history_deleted_child(self, recreate_child):
        """Fail visibly if an accepted historical child's data is unavailable.

        Stop at history 100%, immediately remove the child, and verify recovery fails.
        A replacement with the same name and different values must not be used.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-11-30 Codex Cover deleted historical child
        """
        self.do_history_restart_completion(delete_child=True, recreate_child=recreate_child)

    def wait_history_complete(self, database, stream="s"):
        tdSql.checkResultsByArray(
            sql="select history_progress_pct from information_schema.ins_streams "
                f"where db_name='{database}' and stream_name='{stream}'",
            exp_result=[(100,)], retry=90,
        )

    def output_exists(self, database, table):
        tdSql.query(f"show {database}.tables like '{table}'")
        if tdSql.queryRows:
            return True
        tdSql.query(f"show {database}.stables like '{table}'")
        return tdSql.queryRows > 0

    def do_history_update_after_flush(self, restart):
        database = "tf_history_update_acceptance"
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} vgroups 1 keep 36500")
        tdSql.execute(f"use {database}")
        tdSql.execute("create table src (ts timestamp, state_value int, value int)")
        tdSql.execute(f"insert into src values ({self.base_ts},1,10) ({self.base_ts + 1000},1,20)")
        tdSql.execute(f"flush database {database}")
        tdSql.execute(
            "create stream s state_window(state_value) extend(0) true_for(END(COUNT 2)) "
            "from src stream_options(fill_history) into result as "
            "select _twstart ws, _twend we, count(*) cnt, sum(value) total from %%trows"
        )
        try:
            self.wait_history_complete(database)
            if restart:
                tdSql.execute("stop stream s")
            tdSql.execute(f"insert into src values ({self.base_ts},1,100) ({self.base_ts + 1000},1,200)")
            tdSql.execute(f"flush database {database}")
            tdSql.query("select count(*), sum(value) from src")
            tdSql.checkData(0, 0, 2)
            tdSql.checkData(0, 1, 300)
            if restart:
                tdSql.execute("start stream s")
            tdSql.execute(f"insert into src values ({self.base_ts + 2000},2,0) ({self.base_ts + 3000},2,0)")
            tdSql.checkResultsByArray(
                sql="select cast(ws as bigint), cast(we as bigint), cnt, total from result order by ws",
                exp_result=[(self.base_ts, self.base_ts + 1000, 2, 300)], retry=90,
            )
            print("first-close recalculation uses updated values ........ [ passed ]")
        finally:
            tdSql.execute("drop stream if exists s")

    @pytest.mark.parametrize("restart", [False, True])
    def test_history_update_after_flush(self, restart):
        """Recalculate the first closed window with updated historical values.

        Replace both accepted values, flush the replacement and close the window,
        optionally across STOP/START. Require the recalculated aggregate 300
        from the updated values 100 and 200.

        Since: v3.5.0.0

        Labels: common,ci
        """
        self.do_history_update_after_flush(restart)

    def do_history_preview_current_values(self):
        database = "tf_history_preview_current"
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} vgroups 1 keep 36500")
        tdSql.execute(f"use {database}")
        tdSql.execute("create table src (ts timestamp, state_value int, value int)")
        tdSql.execute(f"insert into src values ({self.base_ts},0,7) ({self.base_ts + 1000},0,8) "
                      f"({self.base_ts + 2000},1,10) ({self.base_ts + 3000},1,20)")
        tdSql.execute(f"flush database {database}")
        tdSql.execute(
            "create stream s state_window(state_value) extend(0) true_for(END(COUNT 2)) "
            "from src stream_options(fill_history | ignore_disorder | max_delay(3s)) into result as "
            "select _twstart ws, _twend we, _twrownum visible_rows, count(*) cnt, sum(value) total from %%trows"
        )
        result_sql = "select cast(ws as bigint), cast(we as bigint), visible_rows, cnt, total from result order by ws"
        historical = (self.base_ts, self.base_ts + 1000, 2, 2, 15)
        try:
            self.wait_history_complete(database)
            tdSql.execute(f"insert into src values ({self.base_ts + 4000},1,0)")
            tdSql.checkResultsByArray(
                sql=result_sql, exp_result=[historical, (self.base_ts + 2000, self.base_ts + 4000, 3, 3, 30)],
                retry=90,
            )
            tdSql.execute(f"insert into src values ({self.base_ts},0,70) ({self.base_ts + 1000},0,80) "
                          f"({self.base_ts + 2000},1,100) ({self.base_ts + 3000},1,200)")
            tdSql.execute(f"flush database {database}")
            tdSql.execute(f"insert into src values ({self.base_ts + 5000},2,999)")
            expected = [historical, (self.base_ts + 2000, self.base_ts + 4000, 3, 3, 300)]
            tdSql.checkResultsByArray(sql=result_sql, exp_result=expected, retry=90)
            tdSql.execute(f"insert into src values ({self.base_ts + 2000},1,1000) ({self.base_ts + 3000},1,2000)")
            tdSql.execute(f"flush database {database}")
            expected[1] = (self.base_ts + 2000, self.base_ts + 4000, 3, 3, 3000)
            tdSql.checkResultsByArray(sql=result_sql, exp_result=expected, retry=90)
            tdSql.execute(f"insert into src values ({self.base_ts + 2000},1,4000) "
                          f"({self.base_ts + 3000},1,5000) ({self.base_ts + 6000},2,999)")
            expected[1] = (self.base_ts + 2000, self.base_ts + 4000, 3, 3, 9000)
            tdSql.checkResultsByArray(
                sql=result_sql + f" limit 2", exp_result=expected, retry=90,
            )
            print("history preview and first close use current values ........ [ passed ]")
        finally:
            tdSql.execute("drop stream if exists s")

    def do_preview_before_whole_window_limit(self, virtual, history):
        database = f"tf_preview_limit_{int(virtual)}_{int(history)}"
        self.db = database
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} vgroups 1 keep 36500")
        tdSql.execute(f"use {database}")
        tdSql.execute("create table src (ts timestamp, state_value int, value int)")
        source = "src"
        if virtual:
            tdSql.execute("create vtable virt (ts timestamp, state_value int from src.state_value, "
                          "value int from src.value)")
            source = "virt"
        first_rows = f"({self.base_ts},1,10) ({self.base_ts + 1000},1,20)"
        if history:
            tdSql.execute(f"insert into src values {first_rows}")
            tdSql.execute(f"flush database {database}")
        options = "fill_history | " if history else ""
        tdSql.execute(
            "create stream s state_window(state_value) extend(0) true_for(1h, END(COUNT 2)) "
            f"from {source} stream_options({options}max_delay(3s)) into result as "
            "select _twstart ws, count(*) cnt, sum(value) total from %%trows"
        )
        try:
            if history:
                self.wait_history_complete(database)
            else:
                self.wait_streams_running(("s",))
                tdSql.execute(f"insert into src values {first_rows}")
            tdSql.execute(f"insert into src values ({self.base_ts + 2000},1,30)")
            tdSql.checkResultsByArray(
                sql="select cnt,total from result", exp_result=[(3, 60)], retry=45,
            )
            print("MAX_DELAY previews before W on both input paths ........ [ passed ]")
        finally:
            tdSql.execute("drop stream if exists s")

    def test_history_preview_current_values(self):
        """Preview current values while preserving completed historical output.

        Update historical aggregate values twice while an END candidate remains pending.
        MAX_DELAY must use the confirmed prefix and current values, and the final close
        must preserve the previously completed historical window.
        Compare previews before the whole-window limit on physical and virtual tables,
        with both realtime-only input and history handoff.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-01 Codex Cover current-value preview and isolated first-close output
        """
        self.do_history_preview_current_values()
        for virtual in (False, True):
            for history in (False, True):
                self.do_preview_before_whole_window_limit(virtual, history)

    def do_history_partial_tag_filter(self, extend):
        database = f"tf_history_partial_tag_{extend}"
        self.db = database
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} vgroups 1 keep 36500")
        tdSql.execute(f"use {database}")
        tdSql.execute("create stable events (ts timestamp, state_value int, value int) tags (threshold int)")
        tdSql.execute("create table src using events tags (20)")
        tdSql.execute(f"insert into src values ({self.base_ts},0,1) ({self.base_ts + 1000},0,10) "
                      f"({self.base_ts + 2000},1,10) ({self.base_ts + 3000},1,1) "
                      f"({self.base_ts + 4000},1,10)")
        tdSql.execute(f"flush database {database}")
        tdSql.execute(
            f"create stream s state_window(state_value) extend({extend}) true_for(END(COUNT 2)) "
            "from events partition by tbname stream_options(fill_history | pre_filter(value < threshold)) "
            "into result as select _twstart ws, _twend we, count(*) cnt, sum(value) total from %%trows"
        )
        result_sql = (f"select cast(ws as bigint)-{self.base_ts}, cast(we as bigint)-{self.base_ts}, "
                      "cnt, total from result order by ws")
        historical = (0, 1999 if extend == 1 else 1000, 2, 11)
        try:
            self.wait_history_complete(database)
            tdSql.checkResultsByArray(sql=result_sql, exp_result=[historical], retry=90)
            tdSql.execute("alter table src set tag threshold=5")
            tdSql.execute(f"insert into src values ({self.base_ts + 5000},2,1) "
                          f"({self.base_ts + 6000},2,1)")
            repaired = (1 if extend == 2 else 3000, 4999 if extend == 1 else 3000, 1, 1)
            tdSql.checkResultsByArray(sql=result_sql, exp_result=[historical, repaired], retry=45)
            print("partial tag filtering preserves first-close output ........ [ passed ]")
        finally:
            tdSql.execute("drop stream if exists s")

    def do_history_open_after_tag_filter(self):
        database = "tf_history_open_tag_filter"
        self.db = database
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} vgroups 1 keep 36500")
        tdSql.execute(f"use {database}")
        tdSql.execute("create stable events (ts timestamp, state_value int, value int) tags (threshold int)")
        tdSql.execute("create table src using events tags (20)")
        tdSql.execute(f"insert into src values ({self.base_ts},1,10) ({self.base_ts + 1000},1,1)")
        tdSql.execute(f"flush database {database}")
        tdSql.execute(
            "create stream s state_window(state_value) extend(0) true_for(START(COUNT 3)) "
            "from events partition by tbname "
            "stream_options(fill_history | event_type(window_open) | pre_filter(value < threshold)) "
            "into result as select _twstart ws, count(*) cnt from src where ts=_twstart"
        )
        try:
            self.wait_history_complete(database)
            tdSql.execute("alter table src set tag threshold=5")
            tdSql.execute(f"insert into src values ({self.base_ts + 2000},1,1) ({self.base_ts + 3000},1,1)")
            tdSql.checkResultsByArray(
                sql=f"select cast(ws as bigint)-{self.base_ts} from result", exp_result=[(1000,)], retry=45,
            )
            print("filtered history still produces its qualified OPEN ........ [ passed ]")
        finally:
            tdSql.execute("drop stream if exists s")

    def do_history_split_close(self):
        database = "tf_history_split_close"
        self.db = database
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} vgroups 1 keep 36500")
        tdSql.execute(f"use {database}")
        tdSql.execute("create table src (ts timestamp, state_value int, value int)")
        rows = " ".join(f"({self.base_ts + index * 1000},1,{index + 1})" for index in range(6))
        tdSql.execute(f"insert into src values {rows}")
        tdSql.execute(f"flush database {database}")
        tdSql.execute(
            "create stream s state_window(state_value) extend(0) true_for(END(COUNT 2)) "
            "from src stream_options(fill_history | ignore_disorder | event_type(window_close)) "
            "into result as select _twstart ws, count(*) cnt, sum(value) total from %%trows"
        )
        try:
            self.wait_history_complete(database)
            tdSql.execute(f"insert into src values ({self.base_ts + 2000},2,3) ({self.base_ts + 3000},2,4)")
            tdSql.execute(f"insert into src values ({self.base_ts + 6000},3,7) ({self.base_ts + 7000},3,8)")
            tdSql.checkResultsByArray(
                sql=f"select cast(ws as bigint)-{self.base_ts},cnt,total from result",
                exp_result=[(4000, 2, 11)], retry=45,
            )
            print("history splits retain one first-close calculation ........ [ passed ]")
        finally:
            tdSql.execute("drop stream if exists s")

    def do_history_open_across_blocks(self):
        database = "tf_history_open_blocks"
        self.db = database
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} vgroups 1 keep 36500")
        tdSql.execute(f"use {database}")
        tdSql.execute("create stable events (ts timestamp, state_value int, value int) tags (threshold int)")
        tdSql.execute("create table src using events tags (5)")
        for offset in range(0, 8192, 512):
            rows = " ".join(
                f"({self.base_ts + index}, {1 if index < 4096 else 2}, {1 if index == 0 else 10})"
                for index in range(offset, offset + 512)
            )
            tdSql.execute(f"insert into src values {rows}")
        tdSql.execute(f"insert into src values ({self.base_ts + 8192},1,10)")
        tdSql.execute(f"flush database {database}")
        tdSql.execute(
            "create stream s state_window(state_value) extend(0) true_for(START(COUNT 2)) "
            "from events partition by tbname "
            "stream_options(fill_history | event_type(window_open) | pre_filter(value < threshold)) "
            "into result as select _twstart ws, count(*) cnt from src where ts=_twstart"
        )
        try:
            self.wait_history_complete(database)
            tdSql.execute("alter table src set tag threshold=20")
            tdSql.execute(f"insert into src values ({self.base_ts + 8193},1,1)")
            tdSql.checkResultsByArray(
                sql=f"select cast(ws as bigint)-{self.base_ts} from result", exp_result=[(8192,)], retry=45,
            )
        finally:
            tdSql.execute("drop stream if exists s")

    def do_history_signed_and_primary_key_boundaries(self):
        for scenario in ("same_ts", "two_closes", "negative", "negative_close"):
            negative = scenario in ("negative", "negative_close")
            open_only = scenario == "negative"
            database = "tf_history_boundary"
            self.db = database
            tdStream.ensureSnode()
            tdSql.execute(f"drop database if exists {database}")
            tdSql.execute(f"create database {database} vgroups 1 keep 36500")
            tdSql.execute(f"use {database}")
            tdSql.execute("create table src (ts timestamp, pk int primary key, state_value int)")
            start = -3000 if negative else self.base_ts
            end = -1000 if negative else self.base_ts + 1000
            tdSql.execute(f"insert into src values ({start},1,1)")
            tdSql.execute(f"flush database {database}")
            condition = "START(COUNT 2)" if open_only else "END(COUNT 2)"
            event = "window_open" if open_only else "window_close"
            tdSql.execute(
                f"create stream s state_window(state_value) extend(0) true_for({condition}) "
                f"from src stream_options(fill_history | event_type({event})) "
                "into result as select _twstart ws, _twend we, count(*) cnt from src where ts=_twstart"
            )
            try:
                self.wait_history_complete(database)
                rows = f"({end},1,1)"
                if scenario == "two_closes":
                    rows += f" ({end},2,2) ({end},3,2) ({end},4,3) ({end + 1000},1,3)"
                elif scenario == "negative_close":
                    rows += " (1000,1,2) (2000,1,2)"
                elif not negative:
                    rows += f" ({end},2,2) ({end + 1000},1,2)"
                tdSql.execute(f"insert into src values {rows}")
                expected = [(start, start if open_only else end)]
                if scenario == "two_closes":
                    expected.append((end, end))
                tdSql.checkResultsByArray(
                    sql="select cast(ws as bigint),cast(we as bigint) from result order by ws",
                    exp_result=expected, retry=45,
                )
                if open_only:
                    tdSql.execute("insert into src values (-500,1,1)")
                    tdSql.execute("insert into src values (1000,1,2) (2000,1,2)")
                    tdSql.checkResultsByArray(
                        sql="select cast(ws as bigint),cast(we as bigint) from result order by ws",
                        exp_result=[(start, start), (1000, 1000)], retry=45,
                    )
            finally:
                tdSql.execute("drop stream if exists s")

    def do_history_close_selection(self):
        for scenario, first_key in (("whole", 1), ("extended", 1), ("extended", 9)):
            database = "tf_history_close_selection"
            self.db = database
            tdStream.ensureSnode()
            tdSql.execute(f"drop database if exists {database}")
            tdSql.execute(f"create database {database} vgroups 1 keep 36500")
            tdSql.execute(f"use {database}")
            tdSql.execute("create stable events (ts timestamp, pk int primary key, state_value int, value int) "
                          "tags (threshold int)")
            tdSql.execute("create table src using events tags (5)")
            rows = f"({self.base_ts + 100},{first_key},1,1)"
            if scenario == "whole":
                rows += f" ({self.base_ts + 105},1,1,10) ({self.base_ts + 110},1,1,1)"
            else:
                rows += f" ({self.base_ts + 119},2,3,10) ({self.base_ts + 119},3,3,10)"
            tdSql.execute(f"insert into src values {rows}")
            tdSql.execute(f"flush database {database}")
            extend = 0 if scenario == "whole" else 1
            condition = "COUNT 3, END(COUNT 2)" if scenario == "whole" else "END(COUNT 2)"
            tdSql.execute(
                f"create stream s state_window(state_value) extend({extend}) true_for({condition}) "
                "from events partition by tbname "
                "stream_options(fill_history | event_type(window_close) | pre_filter(value < threshold)) "
                "into result as select _twstart ws, _twend we, count(*) cnt from src where ts=_twstart"
            )
            try:
                self.wait_history_complete(database)
                tdSql.execute("alter table src set tag threshold=20")
                tdSql.execute(f"insert into src values ({self.base_ts + 120},1,2,1) "
                              f"({self.base_ts + 130},1,2,1)")
                tdSql.checkResultsByArray(
                    sql=f"select cast(ws as bigint)-{self.base_ts},cast(we as bigint)-{self.base_ts} from result",
                    exp_result=[(100, 110)] if scenario == "whole" else [(119, 119)], retry=45,
                )
            finally:
                tdSql.execute("drop stream if exists s")

    def do_history_forward_shared_timestamp(self, filter_predecessor=False):
        database = "tf_history_forward_shared_ts"
        self.db = database
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} vgroups 1 keep 36500")
        tdSql.execute(f"use {database}")
        tdSql.execute("create stable events (ts timestamp, pk int primary key, state_value int, value int) "
                      "tags (threshold int)")
        tdSql.execute("create table src using events tags (20)")
        tdSql.execute(f"insert into src values ({self.base_ts},1,1,1) ({self.base_ts + 100},1,1,10) "
                      f"({self.base_ts + 100},2,2,1) ({self.base_ts + 200},1,2,1)")
        tdSql.execute(f"flush database {database}")
        tdSql.execute(
            "create stream s state_window(state_value) extend(2) true_for(END(COUNT 2)) "
            "from src stream_options(fill_history | event_type(window_close) | pre_filter(value < threshold)) "
            "into result as select _twstart ws, _twend we, count(*) cnt from %%trows"
        )
        result_sql = (f"select cast(ws as bigint)-{self.base_ts},cast(we as bigint)-{self.base_ts} "
                      "from result order by ws")
        try:
            self.wait_history_complete(database)
            tdSql.checkResultsByArray(sql=result_sql, exp_result=[(0, 100)], retry=45)
            if filter_predecessor:
                tdSql.execute("alter table src set tag threshold=5")
            tdSql.execute(f"insert into src values ({self.base_ts + 300},1,3,1) ({self.base_ts + 400},1,3,1)")
            tdSql.checkResultsByArray(sql=result_sql,
                                      exp_result=[(0, 100), (1 if filter_predecessor else 101, 200)], retry=45)
            print("forward extension keeps a shared-timestamp first close ........ [ passed ]")
        finally:
            tdSql.execute("drop stream if exists s")

    @pytest.mark.parametrize("grouped", [False, True])
    def test_history_shared_timestamp_open_predecessor(self, grouped):
        """Refresh MAX_DELAY's predecessor after a shared-timestamp OPEN repair.

        1. Fill physical-table or tbname-grouped history with EXTEND(2) states sharing a timestamp.
        2. Filter the predecessor's last row and confirm the successor with a live row.
        3. Wait for the repaired OPEN, then verify a live preview uses the current predecessor.

        Catalog:
            - StreamProcessing:TriggerMode

        Since: v3.5.0.0

        Labels: common, ci

        Jira: None

        History:
            - 2026-12-02: Created for shared-timestamp OPEN repair.
        """
        database = "tf_history_shared_open_prev"
        self.db = database
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} vgroups 1 keep 36500")
        tdSql.execute(f"use {database}")
        tdSql.execute("create stable events (ts timestamp, pk int primary key, state_value int, value int) "
                      "tags (threshold int)")
        tdSql.execute("create table src using events tags (20)")
        tdSql.execute(f"insert into src values ({self.base_ts},1,1,1) ({self.base_ts + 100},1,1,10) "
                      f"({self.base_ts + 100},2,2,1) ({self.base_ts + 105},1,2,1)")
        tdSql.execute(f"flush database {database}")
        source = "events partition by tbname" if grouped else "src"
        tdSql.execute(
            "create stream s state_window(state_value) extend(2) true_for(END(COUNT 3)) "
            f"from {source} "
            "stream_options(fill_history | max_delay(3s) | event_type(window_open | window_close) | "
            "pre_filter(value < threshold)) into result as "
            "select _twstart ws, _tpre_wend previous_end, count(*) cnt from src "
            "where ts >= _twstart and ts <= _twend"
        )
        try:
            self.wait_history_complete(database)
            tdSql.execute("alter table src set tag threshold=5")
            tdSql.execute(f"insert into src values ({self.base_ts + 110},1,2,1)")
            tdSql.checkResultsByArray(
                sql=f"select cast(previous_end as bigint)-{self.base_ts} from result "
                    f"where ws={self.base_ts + 1}", exp_result=[(0,)], retry=45,
            )
            tdSql.execute(f"insert into src values ({self.base_ts + 120},1,2,1)")
            tdSql.checkResultsByArray(
                sql=f"select cast(previous_end as bigint)-{self.base_ts} from result "
                    f"where ws={self.base_ts + 101}", exp_result=[(0,)], retry=45,
            )
        finally:
            tdSql.execute("drop stream if exists s")

    @pytest.mark.parametrize("scenario", ["reversed_preview", "split_open", "split_close", "split_close_threshold",
                                          "split_open_threshold", "split_open_rescan_threshold",
                                          "split_open_tag_threshold", "split_open_tag", "split_open_tag_idle",
                                          "split_open_tag_idle_ts", "split_open_notify",
                                          "split_open_notify_no_history", "split_open_inflight",
                                          "split_open_inflight_close", "multi_group"])
    def test_history_open_preview_boundaries(self, scenario, tmp_path, request):
        """Preserve history preview bounds, predecessors, and grouped aggregate reads.

        1. Retain an open historical window with an END count threshold.
        2. Keep a shared-timestamp reversed window idle, or reveal multiple segments using a Tag change.
        3. Verify MAX_DELAY preserves predecessors with OPEN or CLOSE subscriptions before the whole-window threshold.
        4. Verify a same-supertable multi-group calculation returns the complete SUM.

        Catalog:
            - StreamProcessing:TriggerMode

        Since: v3.5.0.0

        Labels: common, ci

        Jira: None

        History:
            - 2026-12-02 Codex Cover historical previews and grouped aggregate reads.
        """
        database = "tf_history_open_preview"
        primary_key = "" if scenario == "split_open_tag_idle_ts" else "pk int primary key, "
        primary_value = "" if scenario == "split_open_tag_idle_ts" else "1,"
        self.db = database
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} vgroups 1 keep 36500")
        tdSql.execute(f"use {database}")
        tdSql.execute(f"create stable events (ts timestamp, {primary_key}state_value int, value int) "
                      "tags (threshold int)")
        tdSql.execute("create table src using events tags (5)")
        if scenario == "reversed_preview":
            history = [(90, 1, 1, 1), (100, 1, 1, 1), (100, 2, 2, 1), (100, 3, 2, 1), (200, 1, 3, 1)]
            extend = 2
            event_types = "window_close"
        elif scenario == "multi_group":
            history = [(0, 1, 1, 10), (10, 1, 1, 20)]
            extend = 0
            event_types = "window_close"
            tdSql.execute("alter table src set tag threshold=100")
        else:
            history = [(0, 1, 1, 1), (10, 1, 1, 1), (100, 1, 2, 1), (101, 1, 2, 10),
                       (110, 1, 3, 10), (111, 1, 3, 10), (120, 1, 2, 10), (121, 1, 2, 10)]
            extend = 0
            event_types = "window_open | window_close" if scenario.startswith("split_open") else "window_close"
            if scenario == "split_open_rescan_threshold" or scenario.startswith("split_open_inflight"):
                history = [(0, 1, 1, 1), (10, 1, 1, 1), (100, 1, 2, 1), (101, 1, 2, 1),
                           (102, 1, 2, 1), (103, 1, 2, 1), (110, 1, 3, 10), (111, 1, 3, 10),
                           (120, 1, 2, 10), (121, 1, 2, 10)]
        values = " ".join(f"({self.base_ts + ts}," + (f"{pk}," if primary_key else "") +
                          f"{state},{value})" for ts, pk, state, value in history)
        tdSql.execute(f"insert into src values {values}")
        tdSql.execute(f"flush database {database}")
        calculation = (
            "select _twstart ws, _twend we, sum(value) total from events "
            "where ts >= _twstart and ts <= _twend"
            if scenario == "multi_group" else
            "select _twstart ws, _twend we, _tpre_wend previous_end, count(*) cnt from src where ts = _twstart"
        )
        whole_window = "COUNT 10, " if scenario.endswith("_threshold") else ""
        if scenario == "split_open_rescan_threshold" or scenario.startswith("split_open_inflight"):
            whole_window = "COUNT 5, "
        if scenario.startswith("split_open_inflight"):
            event_types = "window_open"
        notify_clause = ""
        if scenario.startswith("split_open_notify"):
            notify_server = runpy.run_path(os.path.join(os.path.dirname(__file__), "..", "05-Notify",
                                                      "stream_notify_server.py"))
            request.addfinalizer(notify_server["stop_notify_server_background"])
            notify_server["start_notify_server_background"](port=12345, log_path=str(tmp_path))
            notify_clause = "notify('ws://localhost:12345/state_repair') on(window_open) "
            if scenario == "split_open_notify":
                notify_clause += "notify_options(notify_history) "
        tdSql.execute(
            f"create stream s state_window(state_value) extend({extend}) true_for({whole_window}END(COUNT 2)) "
            "from events partition by tbname "
            f"stream_options(fill_history | max_delay(3s) | event_type({event_types}) | "
            f"pre_filter(value < threshold)) {notify_clause}into result as "
            f"{calculation}"
        )
        try:
            self.wait_history_complete(database)
            if scenario == "reversed_preview":
                tdSql.checkResultsByArray(
                    sql=f"select cast(we as bigint)-{self.base_ts} from result where ws={self.base_ts + 101}",
                    exp_result=[(100,)], retry=45,
                )
            elif scenario == "multi_group":
                tdSql.execute(f"insert into src values ({self.base_ts + 20},1,1,30)")
                tdSql.checkResultsByArray(
                    sql=f"select total from result where ws={self.base_ts} and we={self.base_ts + 20}",
                    exp_result=[(60,)], retry=45,
                )
            else:
                tdSql.execute("alter table src set tag threshold=20")
                tdSql.execute(f"insert into src values ({self.base_ts + 130},{primary_value}2,1)")
                if scenario.startswith("split_open_inflight"):
                    values = f"({self.base_ts + 140},1,2,1) ({self.base_ts + 150},1,2,1)"
                    if scenario.endswith("_close"):
                        values += f" ({self.base_ts + 160},1,4,1) ({self.base_ts + 170},1,4,1)"
                    tdSql.execute(f"insert into src values {values}")
                    tdSql.checkResultsByArray(
                        sql=f"select cast(previous_end as bigint)-{self.base_ts} from result "
                            f"where ws={self.base_ts + 120}", exp_result=[(111,)], retry=45,
                    )
                    return
                early_open = scenario == "split_open" or (scenario.startswith("split_open_tag") and
                                                          not scenario.endswith("_threshold"))
                if early_open or scenario.startswith("split_open_notify"):
                    tdSql.checkResultsByArray(
                        sql=f"select cast(previous_end as bigint)-{self.base_ts} from result "
                            f"where ws={self.base_ts + 120}", exp_result=[(111,)], retry=45,
                    )
                tdSql.execute(f"insert into src values ({self.base_ts + 140},{primary_value}2,1)")
                tdSql.checkResultsByArray(
                    sql=f"select cast(previous_end as bigint)-{self.base_ts} from result "
                        f"where ws={self.base_ts + 100} and we={self.base_ts + 140}",
                    exp_result=[(111,)], retry=45,
                )
                if not early_open and not scenario.startswith("split_open_notify"):
                    tdSql.query(f"select * from result where ws={self.base_ts + 120}")
                    tdSql.checkRows(0)
                if scenario == "split_open_rescan_threshold":
                    tdSql.execute(f"insert into src values ({self.base_ts + 150},1,2,1)")
                    tdSql.checkResultsByArray(
                        sql=f"select cast(previous_end as bigint)-{self.base_ts} from result "
                            f"where ws={self.base_ts + 120}", exp_result=[(111,)], retry=45,
                    )
                if scenario.startswith("split_open_tag"):
                    tdSql.execute("alter table src set tag threshold=5")
                    preview_end = 140 if "_idle" in scenario else 150
                    if preview_end == 150:
                        tdSql.execute(f"insert into src values ({self.base_ts + 150},1,2,1)")
                    if "_idle" in scenario:
                        deadline = time.monotonic() + 15
                        refreshed = False
                        threshold = 5
                        while time.monotonic() < deadline:
                            threshold = 11 - threshold
                            tdSql.execute(f"alter table src set tag threshold={threshold}")
                            time.sleep(1)
                            tdSql.query(f"select cast(previous_end as bigint)-{self.base_ts} from result "
                                        f"where ws={self.base_ts + 100} and we={self.base_ts + preview_end}")
                            if tdSql.queryResult == [(10,)]:
                                refreshed = True
                                break
                        assert refreshed, "Tag refreshes must not consume every due MAX_DELAY preview"
                    tdSql.checkResultsByArray(
                        sql=f"select cast(previous_end as bigint)-{self.base_ts} from result "
                            f"where ws={self.base_ts + 100} and we={self.base_ts + preview_end}",
                        exp_result=[(10,)], retry=45,
                    )
                if scenario.startswith("split_open_notify"):
                    notification_file = tmp_path / "state_repair.log"
                    events = []
                    deadline = time.monotonic() + 30
                    while time.monotonic() < deadline:
                        if notification_file.exists():
                            messages = [json.loads(line) for line in notification_file.read_text().splitlines()
                                        if line.strip()]
                            events = [event for message in messages for stream in message.get("streams", [])
                                      for event in stream.get("events", [])
                                      if event.get("eventType") == "WINDOW_OPEN"
                                      and event.get("windowStart") == self.base_ts + 120]
                        if events:
                            break
                        time.sleep(0.2)
                    assert len(events) == 1, events
                    assert events[0]["prevState"] == [3], events
                    assert events[0]["curState"] == [2], events
        finally:
            tdSql.execute("drop stream if exists s")

    def test_history_open_start_retry(self):
        """Retry a historical OPEN that has not yet passed START.

        1. Retain three historical rows, then exclude them with a Tag change.
        2. Append one valid row and leave time for an OPEN repair below START.
        3. Append three more rows and verify the output at the first valid row.

        Catalog:
            - StreamProcessing:TriggerMode

        Since: v3.5.0.0

        Labels: common, ci

        Jira: None

        History:
            - 2026-12-02 Codex Cover OPEN retries before START qualification.
        """
        database = "tf_history_start_retry"
        self.db = database
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} vgroups 1 keep 36500")
        tdSql.execute(f"use {database}")
        tdSql.execute("create stable events (ts timestamp, state_value int, value int) tags (threshold int)")
        tdSql.execute("create table src using events tags (20)")
        tdSql.execute("insert into src values " + " ".join(
            f"({self.base_ts + offset},1,10)" for offset in (0, 10, 20)))
        tdSql.execute(f"flush database {database}")
        tdSql.execute(
            "create stream s state_window(state_value) true_for(COUNT 4, START(COUNT 3), END(COUNT 2)) "
            "from events partition by tbname stream_options(fill_history | event_type(window_open) | "
            "pre_filter(value < threshold)) into result as select _twstart ws, count(*) cnt "
            "from src where ts = _twstart"
        )
        try:
            self.wait_history_complete(database)
            tdSql.execute("alter table src set tag threshold=5")
            tdSql.execute(f"insert into src values ({self.base_ts + 30},1,1)")
            time.sleep(3)
            tdSql.execute("insert into src values " + " ".join(
                f"({self.base_ts + offset},1,1)" for offset in (40, 50, 60)))
            tdSql.checkResultsByArray(
                sql=f"select cast(ws as bigint)-{self.base_ts}, cnt from result",
                exp_result=[(30, 1)], retry=45,
            )
        finally:
            tdSql.execute("drop stream if exists s")

    @pytest.mark.parametrize("scenario", ["earlier_visible", "cutoff", "backward_shared", "derived_equal"])
    def test_history_repair_input_and_output_boundaries(self, scenario):
        """Preserve historical CLOSE across extended output and real input boundaries.

        1. Retain a historical state window with EXTEND and an END count threshold.
        2. Change tag visibility or confirm a successor sharing the last timestamp.
        3. Verify one CLOSE with the recalculated EXTEND bounds, including an inverted output range.
        4. Include later primary keys when the EXTEND(1) derived end equals the real last timestamp.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-02 xsren Cover input and output bounds during historical CLOSE repair
        """
        database = "tf_history_repair_bounds"
        self.db = database
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} vgroups 1 keep 36500")
        tdSql.execute(f"use {database}")
        tdSql.execute("create stable events (ts timestamp, pk int primary key, state_value int, value int) "
                      "tags (threshold int)")
        relax_filter = scenario in ("earlier_visible", "derived_equal")
        tdSql.execute(f"create table src using events tags ({5 if relax_filter else 20})")
        if scenario == "earlier_visible":
            history = [(0, 1, 1, 1), (10, 1, 1, 1), (50, 1, 2, 10), (100, 1, 2, 1), (200, 1, 2, 1)]
            live = [(300, 1, 3, 1), (400, 1, 3, 1)]
            expected = [(0, 10), (11, 200)]
        elif scenario == "cutoff":
            history = [(0, 1, 1, 1), (100, 1, 1, 10), (100, 2, 2, 1)]
            live = [(110, 1, 2, 1), (120, 1, 3, 1), (130, 1, 3, 1)]
            expected = [(0, 0), (1, 110)]
        elif scenario == "derived_equal":
            history = [(100, 1, 1, 1), (119, 1, 1, 1), (119, 2, 3, 10), (119, 3, 3, 10)]
            live = [(120, 1, 2, 1), (130, 1, 2, 1)]
            expected = [(119, 119)]
        else:
            history = [(100, 1, 1, 1), (100, 2, 2, 1)]
            live = [(110, 1, 2, 1)]
            expected = [(100, 99)]
        values = " ".join(f"({self.base_ts + ts},{pk},{state},{value})" for ts, pk, state, value in history)
        tdSql.execute(f"insert into src values {values}")
        tdSql.execute(f"flush database {database}")
        extend = 1 if scenario in ("backward_shared", "derived_equal") else 2
        tdSql.execute(
            f"create stream s state_window(state_value) extend({extend}) true_for(END(COUNT 2)) "
            "from src stream_options(fill_history | event_type(window_close) | pre_filter(value < threshold)) "
            "into result as select _twstart ws, _twend we, count(*) cnt from src where ts=_twstart"
        )
        try:
            self.wait_history_complete(database)
            if scenario != "backward_shared":
                tdSql.execute(f"alter table src set tag threshold={20 if relax_filter else 5}")
            values = " ".join(f"({self.base_ts + ts},{pk},{state},{value})" for ts, pk, state, value in live)
            tdSql.execute(f"insert into src values {values}")
            tdSql.checkResultsByArray(
                sql=f"select cast(ws as bigint)-{self.base_ts},cast(we as bigint)-{self.base_ts} "
                    "from result order by ws",
                exp_result=expected, retry=45,
            )
        finally:
            tdSql.execute("drop stream if exists s")

    def do_history_same_batch_whole_qualification(self):
        database = "tf_history_same_batch_whole"
        self.db = database
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} vgroups 1 keep 36500")
        tdSql.execute(f"use {database}")
        tdSql.execute("create stable events (ts timestamp, state_value int, value int) tags (threshold int)")
        tdSql.execute("create table src using events tags (5)")
        tdSql.execute(f"insert into src values ({self.base_ts},1,1) ({self.base_ts + 100},1,10) "
                      f"({self.base_ts + 200},1,1) ({self.base_ts + 300},2,1)")
        tdSql.execute(f"flush database {database}")
        tdSql.execute(
            "create stream s state_window(state_value) true_for(COUNT 3, END(COUNT 2)) "
            "from src stream_options(fill_history | event_type(window_close) | pre_filter(value < threshold)) "
            "into result as select _twstart ws, _twend we, count(*) cnt from %%trows"
        )
        try:
            self.wait_history_complete(database)
            tdSql.execute("alter table src set tag threshold=20")
            tdSql.execute(f"insert into src values ({self.base_ts + 400},2,1) ({self.base_ts + 500},2,1) "
                          f"({self.base_ts + 600},3,1) ({self.base_ts + 700},3,1)")
            tdSql.checkResultsByArray(
                sql=f"select cast(ws as bigint)-{self.base_ts},cast(we as bigint)-{self.base_ts},cnt "
                    "from result order by ws",
                exp_result=[(0, 200, 3), (300, 500, 3)], retry=45,
            )
        finally:
            tdSql.execute("drop stream if exists s")

    @pytest.mark.parametrize("extend", [0, 1, 2])
    def test_history_partial_tag_filter(self, extend):
        """Recalculate a nonempty historical window after partial tag filtering.

        1. Complete a predecessor and retain an open historical state window.
        2. Change the tag so only an interior row of the open window remains.
        3. Verify the current result and EXTEND boundaries without rewriting the predecessor.
        4. For EXTEND(0), retain OPEN after a filtered start and one CLOSE after history splits.
        5. Cover multi-block OPEN selection, negative timestamps and equal-timestamp primary keys.
        6. Recheck whole-window qualification and EXTEND(1) boundaries after tag changes.
        7. Retain EXTEND(2) first close when adjacent states share a timestamp with different primary keys.
        8. Re-evaluate whole-window qualification before a same-batch successor consumes first-close repair.
        9. Retain the real start boundary when filtering the predecessor moves EXTEND(2) output left.

        Catalog:
            - Streams:StateWindow

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-01 xsren Cover partial tag filtering at first close
            - 2026-12-02 xsren Cover forward extension across equal-timestamp states
        """
        self.do_history_partial_tag_filter(extend)
        if extend == 0:
            self.do_history_open_after_tag_filter()
            self.do_history_split_close()
            self.do_history_open_across_blocks()
            self.do_history_signed_and_primary_key_boundaries()
            self.do_history_close_selection()
            self.do_history_same_batch_whole_qualification()
        if extend == 2:
            self.do_history_forward_shared_timestamp()
            self.do_history_forward_shared_timestamp(filter_predecessor=True)

    def do_long_start_spill_recovery(self):
        database = "tf_long_start_acceptance"
        self.db = database
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} vgroups 1 keep 36500")
        tdSql.execute(f"use {database}")
        tdSql.execute("create table src (ts timestamp, state_value varchar(2048), rid bigint)")
        row_count = 40000
        state = "a" * 2048
        suffix = f"state_window(state_value) extend(0) true_for(START(COUNT {row_count + 2}), END(COUNT 2))"
        tdSql.execute(
            f"create stream target {suffix} from src into out_target as "
            "select _twstart ws, _twend we, count(*) cnt, sum(rid) row_bits from %%trows"
        )
        try:
            self.wait_streams_running(("target",))
            with etool.data_write_log():
                for offset in range(0, row_count, 100):
                    values = " ".join(f"({self.base_ts + row},'{state}',{row + 1})"
                                      for row in range(offset, offset + 100))
                    tdSql.execute(f"insert into src values {values}")
            if os.path.isdir("/proc"):
                deadline = time.monotonic() + 120
                while time.monotonic() < deadline:
                    spill_bytes = 0
                    for process in glob.glob("/proc/[0-9]*"):
                        try:
                            with open(os.path.join(process, "cmdline"), "rb") as command_file:
                                command = command_file.read()
                            if b"taosd" not in command or os.fsencode(tdDnodes.getDnodeDir(1)) not in command:
                                continue
                            for descriptor in glob.glob(os.path.join(process, "fd", "*")):
                                try:
                                    if "state-window-rows" in os.readlink(descriptor):
                                        spill_bytes += os.stat(descriptor).st_size
                                except FileNotFoundError:
                                    continue
                        except (FileNotFoundError, PermissionError, ProcessLookupError):
                            continue
                    if spill_bytes > 0:
                        print(f"state input spill observed: {spill_bytes} bytes")
                        break
                    time.sleep(0.5)
                else:
                    raise AssertionError("long START candidate did not spill at the default memory limit")
            if self.output_exists(database, "out_target"):
                tdSql.query("select * from out_target")
                tdSql.checkRows(0)
            tdSql.execute("stop stream target")
            tdSql.execute("start stream target")
            self.wait_streams_running(("target",))
            tdSql.execute(
                f"insert into src values ({self.base_ts + row_count},'{state}',{row_count + 1}) "
                f"({self.base_ts + row_count + 1},'{state}',{row_count + 2}) "
                f"({self.base_ts + row_count + 2},'b',0) ({self.base_ts + row_count + 3},'b',0)"
            )
            expected_rows = row_count + 2
            expected_sum = expected_rows * (expected_rows + 1) // 2
            self.check_stream("target", [(0, row_count + 1, expected_rows, expected_sum)], retry=120)
            tdSql.query(f"select cast(_wstart as bigint), cast(_wend as bigint), count(*), sum(rid) "
                        f"from src {suffix}")
            tdSql.checkRows(1)
            for column, expected in enumerate((self.base_ts, self.base_ts + row_count + 1,
                                               expected_rows, expected_sum)):
                tdSql.checkData(0, column, expected)
            print("long START input query and stream recovery ........ [ passed ]")
        finally:
            tdSql.execute("drop stream if exists target")

    def test_long_start_spill_recovery(self):
        """Recover a long START candidate after exceeding the default input budget.

        Write more than 64 MiB of state values before START qualifies. On Linux,
        observe a nonempty spill file, then STOP/START and qualify the candidate.
        Compare exact boundaries, count and sum with the ordinary SQL query.

        Since: v3.5.0.0

        Labels: common,ci
        """
        self.do_long_start_spill_recovery()

    def do_time_align_process_restart(self):
        database = "tf_time_align_restart_acceptance"
        self.db = database
        tdStream.ensureSnode()
        tdSql.execute(f"drop database if exists {database}")
        tdSql.execute(f"create database {database} vgroups 1 keep 36500")
        tdSql.execute(f"use {database}")
        tdSql.execute("create table src (ts timestamp, state_value int, rid int)")
        tdSql.execute("create vtable aligned (ts timestamp, state_value int from src.state_value, "
                      "rid int from src.rid)")
        tdSql.execute(
            "create stream target state_window(state_value_p) extend(0) "
            "true_for(START(COUNT 3), END(COUNT 2)) "
            "from table(time_align(table aligned, true, 'state_value:PREV:_p;rid:PREV:_p')) "
            "into out_target as select _twstart ws, _twend we, _twrownum cnt, sum(rid) row_bits "
            "from src where ts >= _twstart and ts <= _twend"
        )
        try:
            self.wait_streams_running(("target",))
            tdSql.execute(f"insert into src values ({self.base_ts},1,10) ({self.base_ts + 1000},1,20)")
            tdSql.execute("stop stream target")
            dnode = tdDnodes.dnodes[0]
            original_path = dnode.binPath
            if os.path.isfile(self.taos_bin_path):
                dnode.binPath = self.taos_bin_path
            try:
                tdDnodes.stop(1)
                tdDnodes.start(1)
            finally:
                dnode.binPath = original_path
            clusterComCheck.checkDnodes(1)
            tdSql.execute(f"use {database}")
            tdSql.execute("start stream target")
            self.wait_streams_running(("target",))
            tdSql.execute(f"insert into src values ({self.base_ts + 2000},1,30) "
                          f"({self.base_ts + 3000},2,0) ({self.base_ts + 4000},2,0)")
            self.check_stream("target", [(0, 2000, 3, 60)], retry=90)
            print("TIME_ALIGN process restart preserves START input ........ [ passed ]")
        finally:
            tdSql.execute("drop stream if exists target")

    def test_time_align_process_restart(self):
        """Recover TIME_ALIGN START input across a checkpoint and process restart.

        Write two of three START rows, stop the stream and restart its node.
        Append the third row and END evidence, then verify exact aggregation.
        This covers whole-process recovery, not isolated Reader replacement.

        Since: v3.5.0.0

        Labels: common,ci
        """
        self.do_time_align_process_restart()

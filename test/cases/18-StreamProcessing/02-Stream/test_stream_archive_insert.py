# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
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

from new_test_framework.utils import tdDnodes, tdLog, tdSql, tdStream


class TestStreamArchiveInsert:
    DB = "archive_stream"
    BASE_TS = 1700000000000
    SKIP_ROWS = 280
    SKIP_PAYLOAD = 16384

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdStream.createSnode()

    def _wait_stream_ready(self, name, timeout=60):
        deadline = time.time() + timeout
        while time.time() < deadline:
            tdSql.query(
                "select * from information_schema.ins_stream_tasks "
                f"where type = 'Trigger' and status = 'Running' and stream_name = '{name}'"
            )
            if tdSql.getRows() >= 1:
                return
            time.sleep(0.2)
        tdLog.exit(f"stream {name} not ready in {timeout}s")

    def _create_count_stream(self, name, options, source):
        if "max_delay" not in options and "watermark" not in options:
            options = f"{options}|max_delay(3s)"
        tdSql.execute(
            f"create stream {name} interval(1s) sliding(1s) from {source} "
            f"stream_options({options}) into {name}_out as "
            f"select _twstart as ts, count(*) as cnt from {source} "
            "where ts >= _twstart and ts < _twend"
        )

    def _wait_rows(self, sql, expected, retry=60):
        tdSql.checkResultsByFunc(
            sql=sql,
            func=lambda: tdSql.getRows() == expected,
            retry=retry,
        )

    def _prepare_pair(self, suffix):
        dst = f"dst_{suffix}"
        src = f"src_{suffix}"
        tdSql.execute(f"create table {dst} using meters tags (1)")
        tdSql.execute(f"create table {src} using meters tags (2)")
        hist = " ".join(f"({self.BASE_TS - (i + 1) * 60000}, {i})" for i in range(8))
        tdSql.execute(f"insert into {src} values {hist}")
        return dst, src

    def _load_skip_budget_source(self):
        tdSql.execute(f"create stable bigs (ts timestamp, v varchar({self.SKIP_PAYLOAD})) tags (gid int)")
        tdSql.execute("create table src_big using bigs tags (1)")
        tdSql.execute("create table dst_big using bigs tags (2)")
        batch = []
        pad = "x" * (self.SKIP_PAYLOAD - 8)
        for i in range(self.SKIP_ROWS):
            payload = f"{i:08d}{pad}"
            batch.append(f"({self.BASE_TS - (i + 1) * 1000}, '{payload}')")
            if len(batch) == 40:
                tdSql.execute(f"insert into src_big values {' '.join(batch)}")
                batch = []
        if batch:
            tdSql.execute(f"insert into src_big values {' '.join(batch)}")

    def _setup_all(self):
        tdStream.dropAllStreamsAndDbs()
        tdSql.execute(f"create database {self.DB} vgroups 1")
        tdSql.execute(f"use {self.DB}")
        tdSql.execute("create stable meters (ts timestamp, v int) tags (gid int)")
        for suffix in ("arch", "win", "wm", "ctl", "rp", "ta"):
            self._prepare_pair(suffix)

        tdSql.execute("create table src_b (ts timestamp, v int)")
        tdSql.execute(f"insert into src_b values ({self.BASE_TS}, 1)")
        tdSql.execute("create table probe (ts timestamp, v int)")
        tdSql.execute(f"insert into probe values ({self.BASE_TS}, 1)")
        tdSql.execute("create vtable vt_arch (ts timestamp, a int from dst_ta.v, b int from src_b.v)")
        self._load_skip_budget_source()

        self._create_count_stream("s_arch", "ignore_disorder", "dst_arch")
        self._create_count_stream("s_win", "ignore_disorder", "dst_win")
        self._create_count_stream("s_wm", "watermark(1s)|ignore_disorder", "dst_wm")
        self._create_count_stream("s_m1", "ignore_disorder", "dst_wm")
        self._create_count_stream("s_m2", "ignore_disorder", "dst_wm")
        self._create_count_stream("s_ctl", "ignore_disorder", "dst_ctl")
        self._create_count_stream("s_rp", "ignore_disorder", "dst_rp")
        tdSql.execute(
            "create stream s_ta count_window(1) "
            "from table(time_align(table vt_arch, false, 'a:PREV:_a;b:PREV:_a')) "
            "into s_ta_out as select _twstart as ts, _twrownum as nr from probe"
        )
        self._create_count_stream("s_big", "ignore_disorder", "dst_big")

        for name in ("s_arch", "s_win", "s_wm", "s_m1", "s_m2", "s_ctl", "s_rp", "s_ta", "s_big"):
            self._wait_stream_ready(name)

    def do_realtime_skip(self):
        tdSql.execute(f"insert into dst_arch values ({self.BASE_TS}, 1)")
        self._wait_rows(f"select * from s_arch_out where ts = {self.BASE_TS}", 1)

        tdSql.execute("insert into dst_arch archive select * from src_arch")
        tdSql.query("select count(*) from dst_arch")
        tdSql.checkData(0, 0, 9)

        tdSql.execute(f"insert into dst_arch values ({self.BASE_TS + 2000}, 2)")
        self._wait_rows(f"select * from s_arch_out where ts = {self.BASE_TS + 2000}", 1)
        tdSql.query(f"select count(*) from s_arch_out where ts < {self.BASE_TS}")
        tdSql.checkData(0, 0, 0)
        tdSql.query(f"select cnt from s_arch_out where ts = {self.BASE_TS}")
        tdSql.checkData(0, 0, 1)
        tdSql.query(f"select cnt from s_arch_out where ts = {self.BASE_TS + 2000}")
        tdSql.checkData(0, 0, 1)
        print("realtime skip ......................... [ passed ]")

    def do_open_window_and_continue(self):
        tdSql.execute(f"insert into dst_win values ({self.BASE_TS}, 1)")
        self._wait_rows(f"select * from s_win_out where ts = {self.BASE_TS}", 1)
        tdSql.query(f"select cnt from s_win_out where ts = {self.BASE_TS}")
        tdSql.checkData(0, 0, 1)

        tdSql.execute(f"insert into src_win values ({self.BASE_TS + 100}, 9)")
        tdSql.execute(f"insert into dst_win archive select * from src_win where ts = {self.BASE_TS + 100}")
        tdSql.query(f"select count(*) from dst_win where ts >= {self.BASE_TS} and ts < {self.BASE_TS + 1000}")
        tdSql.checkData(0, 0, 2)
        # Archive skip must not retrigger the already emitted window immediately.
        tdSql.query(f"select cnt from s_win_out where ts = {self.BASE_TS}")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)

        tdSql.execute(f"insert into dst_win values ({self.BASE_TS + 3000}, 3)")
        self._wait_rows(f"select * from s_win_out where ts = {self.BASE_TS + 3000}", 1)
        tdSql.query(f"select cnt from s_win_out where ts = {self.BASE_TS + 3000}")
        tdSql.checkData(0, 0, 1)
        print("open window and continue .............. [ passed ]")

    def do_watermark_and_multi_stream(self):
        tdSql.execute(f"insert into dst_wm values ({self.BASE_TS}, 1)")
        self._wait_rows(f"select * from s_m1_out where ts = {self.BASE_TS}", 1)
        self._wait_rows(f"select * from s_m2_out where ts = {self.BASE_TS}", 1)

        tdSql.execute("insert into dst_wm archive select * from src_wm")
        tdSql.execute(f"insert into dst_wm values ({self.BASE_TS + 2000}, 2)")
        tdSql.execute(f"insert into dst_wm values ({self.BASE_TS + 4000}, 3)")
        self._wait_rows(f"select * from s_wm_out where ts = {self.BASE_TS}", 1)
        self._wait_rows(f"select * from s_wm_out where ts = {self.BASE_TS + 2000}", 1)
        self._wait_rows(f"select * from s_m1_out where ts = {self.BASE_TS + 2000}", 1)
        self._wait_rows(f"select * from s_m2_out where ts = {self.BASE_TS + 2000}", 1)
        tdSql.query(f"select count(*) from s_wm_out where ts < {self.BASE_TS}")
        tdSql.checkData(0, 0, 0)
        print("watermark and multi stream ............ [ passed ]")

    def do_control_ordinary_insert_select(self):
        tdSql.execute(f"insert into dst_ctl values ({self.BASE_TS}, 1)")
        self._wait_rows(f"select * from s_ctl_out where ts = {self.BASE_TS}", 1)
        tdSql.execute("insert into dst_ctl select * from src_ctl")
        tdSql.query("select count(*) from dst_ctl")
        tdSql.checkData(0, 0, 9)
        print("control ordinary insert select ........ [ passed ]")

    def do_vnode_replay(self):
        tdSql.execute(f"insert into dst_rp values ({self.BASE_TS}, 1)")
        self._wait_rows(f"select * from s_rp_out where ts = {self.BASE_TS}", 1)
        tdSql.execute("insert into dst_rp archive select * from src_rp")
        tdSql.query("select count(*) from dst_rp")
        tdSql.checkData(0, 0, 9)

        tdDnodes.stoptaosd(1)
        tdDnodes.starttaosd(1)
        tdSql.query("select count(*) from archive_stream.dst_rp")
        tdSql.checkData(0, 0, 9)
        tdSql.execute(f"use {self.DB}")
        self._wait_stream_ready("s_rp")
        tdSql.execute(f"insert into dst_rp values ({self.BASE_TS + 4000}, 4)")
        self._wait_rows(f"select * from s_rp_out where ts = {self.BASE_TS + 4000}", 1)
        tdSql.query(f"select count(*) from s_rp_out where ts < {self.BASE_TS}")
        tdSql.checkData(0, 0, 0)
        print("vnode replay .......................... [ passed ]")

    def do_time_align(self):
        tdSql.execute(f"insert into dst_ta values ({self.BASE_TS}, 1)")
        tdSql.execute("insert into dst_ta archive select * from src_ta")
        tdSql.query("select count(*) from dst_ta")
        tdSql.checkData(0, 0, 9)
        tdSql.execute(f"insert into src_b values ({self.BASE_TS + 1000}, 2)")
        self._wait_rows(f"select * from s_ta_out where ts = {self.BASE_TS + 1000}", 1)
        print("time align ............................ [ passed ]")

    def do_skip_budget(self):
        tdSql.execute(f"insert into dst_big values ({self.BASE_TS}, 'rt0')")
        self._wait_rows(f"select * from s_big_out where ts = {self.BASE_TS}", 1)

        tdSql.execute("insert into dst_big archive select * from src_big")
        tdSql.query("select count(*) from dst_big")
        tdSql.checkData(0, 0, self.SKIP_ROWS + 1)

        started = time.time()
        tdSql.execute(f"insert into dst_big values ({self.BASE_TS + 5000}, 'rt')")
        self._wait_rows(f"select * from s_big_out where ts = {self.BASE_TS + 5000}", 1)
        elapsed = time.time() - started
        tdSql.checkEqual(elapsed < 8, True)
        tdSql.query(f"select count(*) from s_big_out where ts < {self.BASE_TS}")
        tdSql.checkData(0, 0, 0)
        print("skip budget ........................... [ passed ]")

    def do_period_skip_budget(self):
        tdSql.execute("create table dst_per using meters tags (3)")
        tdSql.execute(
            "create stream s_period period(2s) from dst_per into s_period_out as "
            "select cast(_tlocaltime/1000000 as timestamp) as ts, count(*) as cnt from %%trows"
        )
        self._wait_stream_ready("s_period")
        tdSql.execute(f"insert into dst_per values ({self.BASE_TS}, 1)")
        # PERIOD emits an empty-cycle row every tick (cnt=0); wait for the row carrying the insert.
        self._wait_rows("select * from s_period_out where cnt > 0", 1)

        tdSql.execute("insert into dst_big archive select * from src_big")
        tdSql.execute(f"insert into dst_per values ({self.BASE_TS + 1000}, 2)")
        deadline = time.time() + 5
        total = 0
        while time.time() < deadline:
            tdSql.query("select sum(cnt) from s_period_out")
            total = tdSql.queryResult[0][0] if tdSql.queryResult and tdSql.queryResult[0][0] is not None else 0
            if total == 2:
                break
            time.sleep(0.2)
        tdSql.checkEqual(total, 2)
        print("period skip budget .................... [ passed ]")

    def do_count_window_during_archive_skip(self):
        tdSql.execute("create table dst_cnt using meters tags (4)")
        tdSql.execute(
            "create stream s_cnt count_window(1) from dst_cnt "
            "stream_options(watermark(1s)|ignore_disorder) into s_cnt_out as "
            "select _twstart as ts, count(*) as cnt from dst_cnt "
            "where ts >= _twstart and ts <= _twend"
        )
        self._wait_stream_ready("s_cnt")

        first_ts = self.BASE_TS + 8000
        tdSql.execute(f"insert into dst_cnt values ({first_ts}, 1)")
        tdSql.execute(f"insert into dst_cnt values ({first_ts + 2000}, 2)")

        started = time.time()
        appeared = False
        while time.time() - started < 8:
            tdSql.execute("insert into dst_big archive select * from src_big")
            tdSql.query(f"select * from s_cnt_out where ts = {first_ts}")
            if tdSql.getRows() >= 1:
                appeared = True
                break
            time.sleep(0.1)
        tdSql.checkEqual(appeared, True)
        tdSql.query(f"select cnt from s_cnt_out where ts = {first_ts}")
        tdSql.checkData(0, 0, 1)
        tdSql.query(f"select count(*) from s_cnt_out where ts < {self.BASE_TS}")
        tdSql.checkData(0, 0, 0)
        print("count window during archive skip ...... [ passed ]")

    def test_stream_archive_insert(self):
        """Realtime streams ignore ARCHIVE INSERT INTO SELECT writes

        1. Archive backfill does not appear in realtime stream results
        2. Later ordinary writes still trigger the stream
        3. Watermark and multiple streams ignore the same archive write
        4. vnode replay keeps archive rows queryable without retriggering history
        5. TIME_ALIGN and skip-budget paths still advance after archive writes
        6. PERIOD streams keep ordinary writes in the current cycle after archive skip budget
        7. COUNT_WINDOW streams still emit ready ordinary windows during consecutive archive skip pages

        Catalog:
            - Streams

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-18 Simon Guan Created
            - 2026-12-19 Simon Guan Cover ready windows during consecutive archive skip pages

        """
        self._setup_all()
        self.do_realtime_skip()
        self.do_open_window_and_continue()
        self.do_watermark_and_multi_stream()
        self.do_control_ordinary_insert_select()
        self.do_vnode_replay()
        self.do_time_align()
        self.do_skip_budget()
        self.do_period_skip_budget()
        self.do_count_window_during_archive_skip()

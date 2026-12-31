# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL-3.0-or-later"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU Affero General Public License, version 3, for more details.
#
# You should have received a copy of the GNU Affero General Public License,
# version 3, along with this program.  If not, see <http://www.gnu.org/licenses/>.

import time

from new_test_framework.utils import clusterComCheck, tdDnodes, tdLog, tdSql, tdStream

PERIOD_MS = 5000


def _align_floor(ts_ms, period=PERIOD_MS):
    return (ts_ms // period) * period


class TestPeriodResumeBackfill:
    """D1 regression: PERIOD ticks missed while a stream is stopped are backfilled."""

    DB = "period_resume_backfill"
    # Keep the restart case robust on hosts with little free disk space.
    updatecfgDict = {"minimalDataDirGB": "0.5"}

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdStream.dropAllStreamsAndDbs()
        tdStream.createSnode()
        tdSql.prepare(dbname=cls.DB, drop=True, vgroups=1)

    def _query_index(self):
        return (
            f"select cast(_tlocaltime/1000000 as timestamp) as tick_ts, count(*) as cnt, sum(v) as total "
            f"from {self.DB}.src "
            f"where _c0 >= cast(_tlocaltime/1000000 as timestamp) - 5s "
            f"and _c0 < cast(_tlocaltime/1000000 as timestamp)"
        )

    def _rows(self, table, lo_ms, hi_ms):
        # Cast to bigint so the pause-window comparison below stays in epoch milliseconds.
        tdSql.query(f"select cast(tick_ts as bigint) as tick_ts, cnt, total from {self.DB}.{table} "
                    f"where tick_ts >= {lo_ms} and tick_ts <= {hi_ms} order by tick_ts")
        return [tuple(row) for row in tdSql.queryResult]

    def test_period_resume_backfill(self):
        """Period stream backfills ticks missed during STOP/START.

        A control stream and a paused stream read the same source; the paused one is
        stopped across several period boundaries and started again. After the resume
        the paused output must equal the control output tick by tick, including the
        ticks whose scheduled time fell inside the pause.

        Catalog:
            - Streams:Options

        Since: v3.4.5.0

        Labels: common,ci,integration,functional

        Jira: 7239160130

        History:
            - 2026-12-29 yhdeng Created for defect 7239160130
        """
        tdSql.execute(f"use {self.DB}")
        tdSql.execute("create table src (ts timestamp, v int)")
        query_sql = self._query_index()
        tdSql.execute(
            f"create stream s_ctrl period(5s) from src into ctrl_out (tick_ts, cnt, total) as {query_sql}"
        )
        tdSql.execute(
            f"create stream s_paused period(5s) from src into paused_out (tick_ts, cnt, total) as {query_sql}"
        )
        tdStream.checkStreamStatus("s_ctrl")
        tdStream.checkStreamStatus("s_paused")
        time.sleep(PERIOD_MS / 1000 + 1)

        value = 1
        data_start = int(time.time() * 1000)
        for _ in range(8):
            tdSql.execute(f"insert into {self.DB}.src values({int(time.time() * 1000)}, {value})")
            value += 1
            time.sleep(1)

        stop_time = int(time.time() * 1000)
        tdSql.execute("stop stream s_paused")
        for _ in range(13):
            tdSql.execute(f"insert into {self.DB}.src values({int(time.time() * 1000)}, {value})")
            value += 1
            time.sleep(1)

        start_time = int(time.time() * 1000)
        tdSql.execute("start stream s_paused")
        tdStream.checkStreamStatus("s_paused")
        for _ in range(8):
            tdSql.execute(f"insert into {self.DB}.src values({int(time.time() * 1000)}, {value})")
            value += 1
            time.sleep(1)
        data_end = int(time.time() * 1000)
        time.sleep(PERIOD_MS / 1000 + 3)

        lo_ms = _align_floor(data_start) + PERIOD_MS
        hi_ms = _align_floor(data_end) + PERIOD_MS
        control_rows = self._rows("ctrl_out", lo_ms, hi_ms)
        paused_rows = self._rows("paused_out", lo_ms, hi_ms)
        assert control_rows, "control stream produced no ticks"
        assert paused_rows == control_rows, f"control={control_rows} paused={paused_rows}"
        missed = [row for row in paused_rows if stop_time < row[0] <= start_time]
        assert len(missed) >= 2, f"expected backfilled ticks inside pause, got {missed} from {paused_rows}"

    def test_period_resume_after_taosd_restart(self):
        """Period stream backfills ticks missed across a taosd restart.

        Same control/paused pair as the STOP/START case, but the paused stream stays
        stopped while taosd is restarted so the v21 checkpoint is restored from disk
        by a fresh daemon. After start the paused output must still match the control
        output tick by tick, including the ticks missed during the pause.

        Catalog:
            - Streams:Options

        Since: v3.4.5.0

        Labels: common,ci,integration,functional

        Jira: 7239160130

        History:
            - 2026-12-31 yhdeng Added taosd restart resume regression
        """
        db = "period_resume_restart"
        tdStream.dropAllStreamsAndDbs()
        tdStream.ensureSnode()
        tdSql.prepare(dbname=db, drop=True, vgroups=1)

        def query_index():
            return (
                f"select cast(_tlocaltime/1000000 as timestamp) as tick_ts, count(*) as cnt, sum(v) as total "
                f"from {db}.src "
                f"where _c0 >= cast(_tlocaltime/1000000 as timestamp) - 5s "
                f"and _c0 < cast(_tlocaltime/1000000 as timestamp)"
            )

        def rows(table, lo_ms, hi_ms):
            tdSql.query(
                f"select cast(tick_ts as bigint) as tick_ts, cnt, total from {db}.{table} "
                f"where tick_ts >= {lo_ms} and tick_ts <= {hi_ms} order by tick_ts"
            )
            return [tuple(row) for row in tdSql.queryResult]

        tdSql.execute(f"use {db}")
        tdSql.execute("create table src (ts timestamp, v int)")
        query_sql = query_index()
        tdSql.execute(
            f"create stream s_ctrl period(5s) from src into ctrl_out (tick_ts, cnt, total) as {query_sql}"
        )
        tdSql.execute(
            f"create stream s_paused period(5s) from src into paused_out (tick_ts, cnt, total) as {query_sql}"
        )
        tdStream.checkStreamStatus("s_ctrl")
        tdStream.checkStreamStatus("s_paused")
        time.sleep(PERIOD_MS / 1000 + 1)

        value = 1
        data_start = int(time.time() * 1000)
        for _ in range(6):
            tdSql.execute(f"insert into {db}.src values({int(time.time() * 1000)}, {value})")
            value += 1
            time.sleep(1)

        stop_time = int(time.time() * 1000)
        tdSql.execute("stop stream s_paused")
        tdStream.waitStreamStatus(db, "s_paused", "Stopped")
        tdSql.checkResultsByFunc(
            sql="select count(*) from information_schema.ins_stream_tasks "
            f"where stream_name='s_paused' and type in ('Reader', 'Trigger')",
            func=lambda: tdSql.queryResult == [(0,)],
            retry=60,
        )
        for _ in range(4):
            tdSql.execute(f"insert into {db}.src values({int(time.time() * 1000)}, {value})")
            value += 1
            time.sleep(1)

        tdDnodes.stop(1)
        tdDnodes.start(1)
        clusterComCheck.checkDnodes(1)
        tdSql.connect()
        tdSql.execute(f"use {db}")
        for _ in range(4):
            tdSql.execute(f"insert into {db}.src values({int(time.time() * 1000)}, {value})")
            value += 1
            time.sleep(1)

        start_time = int(time.time() * 1000)
        tdSql.execute("start stream s_paused")
        tdStream.checkStreamStatus("s_paused")
        for _ in range(6):
            tdSql.execute(f"insert into {db}.src values({int(time.time() * 1000)}, {value})")
            value += 1
            time.sleep(1)
        data_end = int(time.time() * 1000)
        time.sleep(PERIOD_MS / 1000 + 3)

        lo_ms = _align_floor(data_start) + PERIOD_MS
        hi_ms = _align_floor(data_end) + PERIOD_MS
        control_rows = rows("ctrl_out", lo_ms, hi_ms)
        paused_rows = rows("paused_out", lo_ms, hi_ms)
        assert control_rows, "control stream produced no ticks"
        assert paused_rows == control_rows, f"control={control_rows} paused={paused_rows}"
        missed = [row for row in paused_rows if stop_time < row[0] <= start_time]
        assert len(missed) >= 2, f"expected backfilled ticks across the restart, got {missed} from {paused_rows}"

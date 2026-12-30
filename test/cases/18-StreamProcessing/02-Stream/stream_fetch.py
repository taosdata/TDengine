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
import math
import random
from new_test_framework.utils import etool, tdLog, tdSql, tdStream, streamUtil,StreamTableType, StreamTable, cluster
from random import randint
import os
import subprocess

class TestStreamFetch:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_stream_fetch(self):
        """Stream fetch data from runner
        
        1. Wait for interval and count streams to become Running within a deadline.
        2. Wait for output tables and complete row counts, then check detail values.


        Since: v3.3.8.11

        Labels: common,ci

        Jira: None

        History:
            - 2026-01-06 Stephen Jin Created
            - 2026-12-03 hrchen-ci Bound readiness waits and tolerate missing output tables

        """


        self.prepareData()
        # create the interval stream
        self.createIntervalStream()
        # check the interval stream result
        self.checkIntervalResult()
        self.prepareCountData()
        self.createCountStream()
        self.checkCountResult()

    def prepareData(self):
        tdLog.info(f"prepare data")

        sqls = [
            "create snode on dnode 1;",
            "create database db vgroups 4;",
            "create table db.meters (ts timestamp, current int) tags(`groupid` int);"
        ]

        ts = 1767196800000 # int(time.time())*1000
        for t in range(0, 4):
            sqls.append(f"create table db.d{t} using db.meters tags({t})")
            # Reach the boundary of all 4000 three-second windows in each partition.
            for i in range(0, 12000000 + 1, 1000):
                sqls.append(f"insert into db.d{t} values({ts+i},{i})")

        tdSql.execute("alter dnode 1 'debugflag 135';")
        with etool.data_write_log():
            tdSql.executes(sqls)
        tdLog.info(f"create successfully.")

    def createIntervalStream(self):
        tdLog.info(f"create stream:")
        sql = (
        f"create stream db.meters_stream_interval_3 interval(3s) sliding(3s) from db.meters     partition by tbname ,groupid stream_options (fill_history ('2026-01-01 00:00:00') |event_type (window_close) |force_output |pre_filter (tbname in ('d0','d1','d2'))) into db.stream_meters_interval output_subtable (concat('run_s_3#', tbname)) tags (point_name varchar(128) as '全椒2#窑运行状态', point_id varchar(128) as 'run_state_2#') as select _twend as ts, last(case when tbname = 'd0' then current end) as kilnrun, last(case when tbname = 'd1' then current end) as flowfeedback, last(case when tbname = 'd2' then current end) as fanrun, cast(case when last(case when tbname = 'd0' then current end) = 1.0 and last(case when tbname = 'd1' then current end) > 120.0 and last(case when tbname = 'd2' then current end) = 1.0 then 1 else 0 end as int) as run_state from db.meters where tbname in ('d0','d1','d2') and ts >= _twstart and ts < _twend;"
        )

        tdLog.info(f"create stream:{sql}")

        try:
            tdSql.execute(sql)
        except Exception as e:
            if "No stream available snode now" not in str(e):
                raise Exception(f" user cant  create stream no snode ,but create success")

        self.waitStreamRunning("meters_stream_interval_3")

    def checkIntervalResult(self):
        tdLog.info(f"checkIntervalResult start")

        self.waitOutputRows("run_s_3#d0", 4000, "meters_stream_interval_3")

        tdSql.query(f"select * from db.`run_s_3#d0` order by ts limit 3065,10")
        tdSql.checkData(7, 1, 9218000)

        tdLog.info(f"check stream result successfully.")

    def prepareCountData(self):
        tdLog.info(f"prepare count data")

        sqls = [
            "drop database db",
            "create database db vgroups 4;",
            "create table db.meters (ts timestamp, current int) tags(`groupid` int);"
        ]

        ts = 1767196800000 # int(time.time())*1000
        for t in range(0, 4):
            sqls.append(f"create table db.d{t} using db.meters tags({t})")
            for i in range(0, 4000000, 1000):
                sqls.append(f"insert into db.d{t} values({ts+i},{i})")

        tdSql.execute("alter dnode 1 'debugflag 135';")
        with etool.data_write_log():
            tdSql.executes(sqls)
        tdLog.info(f"create tables successfully.")

    def createCountStream(self):
        tdLog.info(f"create stream:")
        sql = (
        f"create stream db.meters_stream_count count_window(2,1) from db.meters     partition by tbname ,groupid stream_options (fill_history ('2026-01-01 00:00:00') |low_latency_calc|watermark(10s)) into db.stream_meters_count output_subtable (concat('run_c_3#', tbname)) tags (groupid int as groupid) as select _twstart as ts, last(current) as now_batch, first(current) as previous_batch, _twstart as starttime, _twend as endtime from %%tbname where ts >= _twstart and ts<=_twend "
        )

        tdLog.info(f"create stream:{sql}")

        try:
            tdSql.execute(sql)
        except Exception as e:
            if "No stream available snode now" not in str(e):
                raise Exception(f" user cant  create stream no snode ,but create success")

        self.waitStreamRunning("meters_stream_count")

    def checkCountResult(self):
        tdLog.info(f"checkCountResult start")

        self.waitOutputRows("run_c_3#d0", 3999, "meters_stream_count")

        tdSql.query(f"select * from db.`run_c_3#d0` order by ts limit 3065,10")
        tdSql.checkData(7, 1, 3073000)

        tdLog.info(f"check stream result successfully.")

    def waitStreamRunning(self, stream_name, timeout=60):
        deadline = time.monotonic() + timeout
        status = None
        while time.monotonic() < deadline:
            tdSql.query(
                "select status from information_schema.ins_streams "
                f"where db_name='db' and stream_name='{stream_name}'",
                queryTimes=1,
            )
            status = tdSql.getData(0, 0) if tdSql.queryRows else None
            if status == "Running":
                tdLog.info(f"Stream {stream_name} is running!")
                return
            time.sleep(min(1, max(0, deadline - time.monotonic())))
        raise AssertionError(
            f"Stream {stream_name} did not become Running within {timeout}s; status={status}"
        )

    def waitOutputRows(self, table_name, expected, stream_name, timeout=180):
        deadline = time.monotonic() + timeout
        rows = None
        last_error = None
        while time.monotonic() < deadline:
            try:
                # Let this deadline own retries, including asynchronous table creation.
                tdSql.query(f"select count(*) from db.`{table_name}`", queryTimes=1)
            except Exception as exc:
                errno = getattr(exc, "errno", None)
                if errno is None or (errno & 0xFFFF) != 0x2603:
                    raise
                rows = None
                last_error = str(exc)
            else:
                rows = tdSql.getData(0, 0)
                last_error = None
                if rows == expected:
                    tdSql.checkData(0, 0, expected)
                    tdLog.info(f"get {rows} rows from db.`{table_name}`")
                    return
            tdLog.debug(f"db.`{table_name}`: rows={rows}, last_error={last_error}")
            time.sleep(min(1, max(0, deadline - time.monotonic())))

        try:
            tdSql.query(
                "select status from information_schema.ins_streams "
                f"where db_name='db' and stream_name='{stream_name}'",
                queryTimes=1,
            )
            status = tdSql.getData(0, 0) if tdSql.queryRows else None
        except Exception as exc:
            status = f"unavailable: {exc}"
        raise AssertionError(
            f"Stream {stream_name}: db.`{table_name}` did not reach {expected} rows "
            f"within {timeout}s; status={status}, rows={rows}, last_error={last_error}"
        )

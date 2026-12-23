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

from new_test_framework.utils import tdLog, tdSql, tdStream


class TestStreamReload:
    db = "test_stream_reload"

    def wait_batch(self):
        tdSql.checkResultsByFunc(
            "select count(*) from information_schema.ins_transactions "
            f"where oper='reload-streams' and db='{self.db}'",
            lambda: tdSql.queryResult == [(0,)],
            retry=120,
        )

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def do_prepare(self):
        tdStream.ensureSnode(1)
        tdSql.execute(f"drop database if exists {self.db}")
        tdSql.execute(f"create database {self.db} vgroups 1 wal_retention_period 3600")
        tdSql.error("reload streams")
        tdSql.error("reload stream missing_db_42.s")
        tdSql.execute(f"reload streams in {self.db}")
        tdSql.execute(f"use {self.db}")
        tdSql.error("reload stream s")
        tdSql.execute("create table input_t (ts timestamp, v int)")
        tdSql.execute("create table out_t (ts timestamp, v int)")
        self.base = int(time.time() - 120) * 1000
        tdSql.execute(f"insert into input_t values({self.base},1)({self.base + 2000},2)")
        padding = " " * (50 * 1024)
        tdSql.execute(
            f"create stream {self.db}.b_stopped interval(1s) sliding(1s) from input_t "
            f"stream_options(fill_history) into out_t as select _twstart as ts,{padding}last(v) as v from %%trows"
        )
        tdSql.execute(
            f"create stream {self.db}.a_running interval(1s) sliding(1s) from input_t "
            "into out_running as select _twstart as ts,last(v) as v from %%trows"
        )
        print("reload scope and empty batch [passed]")

    def do_reload(self):
        info = f"from information_schema.ins_streams where db_name='{self.db}'"
        stopped = f"{info} and stream_name='b_stopped'"
        running = f"{info} and stream_name='a_running'"
        tdSql.checkResultsByFunc(f"select status {running}", lambda: tdSql.queryResult == [("Running",)], retry=60)
        tdSql.execute(f"insert into input_t values({self.base + 2100},21)({self.base + 3200},32)")
        tdSql.checkResultsByFunc(
            f"select v from out_running where ts={self.base + 2000}", lambda: tdSql.queryResult == [(21,)], retry=60
        )
        tdSql.query(f"select stream_id {running}")
        running_id = tdSql.getData(0, 0)
        running_trigger = ("select task_id from information_schema.ins_stream_tasks "
                           f"where stream_id='{running_id}' and type='Trigger'")
        tdSql.query(running_trigger)
        previous_trigger = tdSql.getData(0, 0)
        tdSql.execute(f"reload stream {self.db}.a_running")
        tdSql.query(f"select status,stream_id {running}")
        assert tdSql.queryResult == [("Running", running_id)]
        tdSql.query(running_trigger)
        assert tdSql.getRows() == 1 and tdSql.getData(0, 0) != previous_trigger
        tdSql.checkResultsByFunc(f"select v from out_t where ts={self.base}", lambda: tdSql.queryResult == [(1,)], retry=60)
        tdSql.query(f"select stream_id,sql {stopped}")
        stream_id, displayed = tdSql.queryResult[0]
        assert "last(v)" not in displayed.lower()
        task_filter = (f"from information_schema.ins_stream_tasks where stream_id='{stream_id}' "
                       "and type in ('Reader','Trigger')")
        tasks = f"select type,node_type,node_id,task_id,deploy_id {task_filter} order by type,node_id,task_id"
        tdSql.checkResultsByFunc(tasks, lambda: {r[0] for r in tdSql.queryResult} == {"Reader", "Trigger"}, retry=60)
        before_stop = list(tdSql.queryResult)
        # An incompatible output must fail before disturbing the live tasks.
        tdSql.execute("alter table out_t rename column v changed_v")
        tdSql.error(f"reload stream {self.db}.b_stopped", expectErrInfo="name mismatch: v", fullMatched=False)
        tdSql.query(tasks)
        assert tdSql.queryResult == before_stop
        tdSql.execute("alter table out_t rename column changed_v v")
        tdSql.execute(f"stop stream {self.db}.b_stopped")
        tdSql.checkResultsByFunc(f"select count(*) {task_filter}", lambda: tdSql.queryResult == [(0,)], retry=120)
        tdSql.execute(f"reload streams in {self.db}")
        self.wait_batch()
        # Task rows disappear at STOP. The mnode may still own the deployment until its next health check.
        deadline = time.monotonic() + 120
        while True:
            try:
                tdSql.execute(f"reload stream {self.db}.b_stopped", queryTimes=1)
                break
            except Exception as exc:
                if "waiting for the previous stream deployment to stop" not in str(exc) or time.monotonic() >= deadline:
                    raise
                time.sleep(1)
        tdSql.query(f"select status,stream_id {stopped}")
        assert tdSql.queryResult == [("Stopped", stream_id)]
        tdSql.query(tasks)
        tdSql.checkRows(0)
        tdSql.execute("alter table out_t rename column v changed_v")
        tdSql.error(f"reload stream {self.db}.b_stopped", expectErrInfo="name mismatch: v", fullMatched=False)
        tdSql.query(f"select status,stream_id,message {stopped}")
        assert tdSql.queryResult[0][:2] == ("Stopped", stream_id)
        assert "old plan retained" in tdSql.getData(0, 2)
        tdSql.execute("alter table out_t rename column changed_v v")
        tdSql.execute("alter table out_t add column extra_v int")
        tdSql.error(f"reload stream {self.db}.b_stopped", expectErrInfo="column count differs", fullMatched=False)
        tdSql.execute("alter table out_t drop column extra_v")
        tdSql.execute(
            f"create stream {self.db}.c_downstream interval(1s) sliding(1s) from out_t "
            "into out_downstream as select _twstart as ts,last(v) as v from %%trows"
        )
        tdSql.checkResultsByFunc(
            f"select status {info} and stream_name='c_downstream'",
            lambda: tdSql.queryResult == [("Running",)], retry=60,
        )
        tdSql.execute(f"insert into out_t values({self.base + 2100},21)({self.base + 3200},32)")
        tdSql.checkResultsByFunc(
            f"select v from out_downstream where ts={self.base + 2000}", lambda: tdSql.queryResult == [(21,)], retry=60
        )
        tdSql.execute("alter table out_running add column extra_v int")
        tdSql.execute(f"reload streams in {self.db}")
        self.wait_batch()
        tdSql.query(f"select message {running}")
        assert "old plan retained" in tdSql.getData(0, 0)
        tdSql.execute("alter table out_running drop column extra_v")
        tdSql.execute(f"insert into out_t values({self.base},-1)")
        tdSql.execute(f"insert into input_t values({self.base + 4000},4)({self.base + 6000},6)({self.base + 8000},8)")
        tdSql.checkResultsByFunc(f"select v from out_running where ts={self.base + 4000}", lambda: tdSql.queryResult == [(4,)], retry=60)
        tdSql.execute(f"start stream {self.db}.b_stopped")
        tdSql.checkResultsByFunc(f"select v from out_t where ts={self.base + 4000}", lambda: tdSql.queryResult == [(4,)], retry=60)
        tdSql.query(f"select v from out_t where ts={self.base}")
        assert tdSql.queryResult == [(-1,)]
        tdSql.checkResultsByFunc(
            f"select v from out_downstream where ts={self.base + 4000}",
            lambda: tdSql.queryResult == [(4,)], retry=60,
        )
        tdSql.query(tasks)
        assert {r[:3] for r in tdSql.queryResult} == {r[:3] for r in before_stop}
        print("full SQL, schema checks, batch failures and connected stream recovery [passed]")

    def do_reload_partial_output(self):
        tdSql.execute("create stable input_sites (ts timestamp, v int) tags (site varchar(8))")
        tdSql.execute("create table input_east using input_sites tags ('east')")
        tdSql.execute("create table input_west using input_sites tags ('west')")
        tdSql.execute("create stable out_sites (ts timestamp, padding int, v int) tags (site varchar(32))")
        tdSql.execute(
            f"create stream {self.db}.site_stream interval(1s) sliding(1s) from input_sites "
            "partition by tbname, site into out_sites tags (site varchar(8) as site) "
            "as select _twstart as ts, last(v) as v from %%trows"
        )
        tdSql.checkResultsByFunc(
            f"select status from information_schema.ins_streams where db_name='{self.db}' and stream_name='site_stream'",
            lambda: tdSql.queryResult == [("Running",)], retry=60,
        )

        def check_window(site, ts, value):
            tdSql.execute(f"insert into input_{site} values({ts},{value})({ts + 1000},{value + 1})")
            tdSql.checkResultsByFunc(
                f"select padding, v, site from out_sites where ts={ts}",
                lambda: tdSql.queryResult == [(None, value, site)], retry=60,
            )

        check_window("east", self.base + 10000, 31)
        tdSql.execute(f"reload stream {self.db}.site_stream")
        check_window("west", self.base + 20000, 47)
        print("partial output columns and wider target tags survive reload [passed]")

    def test_stream_reload(self):
        """Reload running and stopped stream plans

        1. Check qualified syntax, an empty database and online handoff of a running trigger.
        2. Recompile a definition longer than the system table display column.
        3. Verify mixed batch results and resume without replaying completed history.
        4. Reject a renamed output column and verify that a running downstream stream consumes new upstream output.
        5. Check task identity after a rejected candidate, stopped reload and START on the same topology.
        6. Verify a partial column projection and a wider destination tag when a new output group is written after reload.

        Catalog:
            - Stream

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-17 Codex Created
            - 2026-12-18 Codex Cover online handoff and continued output
            - 2026-12-18 Codex Cover partial projections and wider output tags across reload
        """
        self.do_prepare()
        self.do_reload()
        self.do_reload_partial_output()

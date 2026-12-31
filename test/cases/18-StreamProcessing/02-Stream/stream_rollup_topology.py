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

import time
from pathlib import Path

import pytest

from new_test_framework.utils import etool, tdLog, tdSql, tdStream
from new_test_framework.utils.srvCtl import sc

class TestStreamRollupTopology:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdStream.ensureSnode()

    def setup_method(self):
        tdStream.dropAllStreamsAndDbs()
        tdStream.ensureSnode()

    def prepare_topology_data(self):
        tdSql.executes(
            [
                "drop database if exists db_rollup_topology force",
                "create database db_rollup_topology vgroups 1",
                "use db_rollup_topology",
                "create stable meters (ts timestamp, current float) tags (location nchar(64))",
                "create table t1 using meters tags ('A.B.C')",
            ]
        )

    def create_topology_stream(self, name="s_topo", out="rs_topo"):
        tdSql.execute(
            f"create stream {name} interval(1h) sliding(1h) from meters "
            f"rollup by location stream_options(max_delay(3s)) into {out} "
            "tags (loc nchar(256) as %%1) "
            "as select _twstart as ts, count(*) as cnt from %%trows"
        )
        self.wait_stream_running(name, "db_rollup_topology")

    def wait_stream_running(self, stream_name, db_name, timeout=60):
        status = None
        for _ in range(timeout):
            tdSql.query(
                "select status from information_schema.ins_streams "
                f"where db_name='{db_name}' and stream_name='{stream_name}'"
            )
            if tdSql.queryRows > 0:
                status = tdSql.getData(0, 0)
                if status == "Running":
                    tdStream.checkStreamStatus(stream_name)
                    return
            time.sleep(1)
        raise AssertionError(f"{stream_name} did not become Running, status={status}")

    def wait_stream_error(self, stream_name, db_name, timeout=30):
        status = None
        message = ""
        for _ in range(timeout):
            tdSql.query(
                "select status, message from information_schema.ins_streams "
                f"where db_name='{db_name}' and stream_name='{stream_name}'"
            )
            if tdSql.queryRows > 0:
                status = tdSql.getData(0, 0)
                message = tdSql.getData(0, 1)
                if str(status).lower() == "failed":
                    return str(message)
            time.sleep(1)
        raise AssertionError(f"{stream_name} did not fail, status={status}, message={message}")

    def distinct_locs(self, stb):
        tdSql.query(f"select distinct loc from {stb}")
        return sorted(tdSql.getData(i, 0) for i in range(tdSql.queryRows))

    def wait_locs(self, stb, expected, timeout=30):
        last = []
        for _ in range(timeout):
            last = self.distinct_locs(stb)
            if last == expected:
                return
            time.sleep(1)
        raise AssertionError(f"{stb} did not reach locs {expected}, last={last}")

    def test_rollup_topology_add(self):
        """Rollup topology adds groups for new child table paths.

        Catalog:
            - Streams:Rollup

        Since: v3.4.2.0
        Labels: common,ci
        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/6979200215
        History:
            - 2026-05-19 Created
        """

        self.prepare_topology_data()
        self.create_topology_stream()
        tdSql.execute("insert into t1 values (1700000000000, 1.0)")
        self.wait_locs("rs_topo", ["A", "A.B", "A.B.C"])

        tdSql.execute("create table t2 using meters tags ('A.B.D')")
        tdSql.execute("insert into t2 values (1700003600000, 2.0)")
        self.wait_locs("rs_topo", ["A", "A.B", "A.B.C", "A.B.D"])

    def test_rollup_topology_drop_orphan(self):
        """Rollup topology keeps historical orphan output after dropping a child table.

        Catalog:
            - Streams:Rollup

        Since: v3.4.2.0
        Labels: common,ci
        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/6979200215
        History:
            - 2026-05-19 Created
        """

        self.prepare_topology_data()
        self.create_topology_stream()
        tdSql.execute("insert into t1 values (1700000000000, 1.0)")
        self.wait_locs("rs_topo", ["A", "A.B", "A.B.C"])
        tdSql.execute("drop table t1")

        tdSql.execute("create table t3 using meters tags ('A.B.D')")
        tdSql.execute("insert into t3 values (1700003600000, 1.0)")
        self.wait_locs("rs_topo", ["A", "A.B", "A.B.C", "A.B.D"])
        self.wait_scalar("select count(*) from rs_topo where loc='A.B.C' and ts=1700003600000", 0)

    def test_rollup_topology_drop_shared_ancestor(self):
        """Rollup topology recalculates shared ancestors after dropping a child table.

        Catalog:
            - Streams:Rollup

        Since: v3.4.2.0
        Labels: common,ci
        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/6979200215
        History:
            - 2026-05-19 Created
        """

        self.prepare_topology_data()
        tdSql.execute("create table t2 using meters tags ('A.B.D')")
        self.create_topology_stream()
        tdSql.execute("insert into t1 values (1700000000000, 1.0)")
        tdSql.execute("insert into t2 values (1700000000000, 2.0)")
        self.wait_locs("rs_topo", ["A", "A.B", "A.B.C", "A.B.D"])

        tdSql.execute("drop table t1")
        tdSql.execute("insert into t2 values (1700003600000, 3.0)")
        self.wait_scalar("select cnt from rs_topo where loc='A' order by ts desc limit 1", 1)
        self.wait_scalar("select cnt from rs_topo where loc='A.B' order by ts desc limit 1", 1)

    def test_rollup_topology_add_illegal_path(self):
        """Rollup topology reports failure when a new child table has an illegal path.

        Catalog:
            - Streams:Rollup

        Since: v3.4.2.0
        Labels: common,ci
        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/6979200215
        History:
            - 2026-05-19 Created
        """

        self.prepare_topology_data()
        self.create_topology_stream()
        tdSql.execute("create table t_bad using meters tags ('A..B')")
        tdSql.execute("insert into t_bad values (1700000000000, 1.0)")
        message = self.wait_stream_error("s_topo", "db_rollup_topology")
        assert "rollup" in message.lower()
        assert "path" in message.lower()


    def prepare_vstb_topology_data(self, db_options="", value_type="int"):
        tdSql.executes(
            [
                "drop database if exists db_rollup_vstb_topology force",
                f"create database db_rollup_vstb_topology vgroups 1 {db_options}",
                "use db_rollup_vstb_topology",
                f"create table src1 (ts timestamp, c1 {value_type})",
                f"create table src2 (ts timestamp, c1 {value_type})",
                f"create stable vstb (ts timestamp, c1 {value_type}) "
                "tags(path varchar(64), region varchar(20)) virtual 1",
                "create vtable vctb1 (src1.c1) using vstb tags('A.B.C', 'north')",
            ]
        )

    def create_vstb_topology_stream(self):
        tdSql.execute(
            "create stream s_vtopo interval(1h) sliding(1h) from vstb "
            "rollup by path stream_options(max_delay(3s)) into rs_vtopo "
            "tags (gid varchar(256) as %%1) "
            "as select _twstart as ts, count(*) as cnt from %%trows"
        )
        self.wait_stream_ready("s_vtopo", "db_rollup_vstb_topology")

    def wait_stream_ready(self, stream_name, db_name, timeout=90):
        status = None
        message = ""
        for _ in range(timeout):
            tdSql.query(
                "select status, message from information_schema.ins_streams "
                f"where db_name='{db_name}' and stream_name='{stream_name}'"
            )
            if tdSql.queryRows > 0:
                status = tdSql.getData(0, 0)
                message = tdSql.getData(0, 1)
                if status in ("Running", "Ready"):
                    tdStream.checkStreamStatus(stream_name)
                    return
                if str(status).lower() == "failed":
                    raise AssertionError(f"{stream_name} failed: {message}")
            time.sleep(1)
        raise AssertionError(f"{stream_name} did not become ready, status={status}, message={message}")

    def query_gids(self):
        tdSql.query("select distinct gid from rs_vtopo")
        return sorted(tdSql.getData(i, 0) for i in range(tdSql.queryRows))

    def wait_gids(self, expected, timeout=60):
        last = []
        for _ in range(timeout):
            last = self.query_gids()
            if last == expected:
                return
            time.sleep(1)
        raise AssertionError(f"rs_vtopo did not reach gids {expected}, last={last}")

    def wait_latest_count(self, gid, expected, timeout=60):
        last = None
        for _ in range(timeout):
            tdSql.query(f"select cnt from rs_vtopo where gid='{gid}' order by ts desc limit 1")
            if tdSql.queryRows > 0:
                last = tdSql.getData(0, 0)
                if last == expected:
                    return
            time.sleep(1)
        raise AssertionError(f"latest count for gid={gid} did not reach {expected}, last={last}")

    def test_rollup_vstb_initial_expand(self):
        """Initial virtual stable rollup expands into all path groups.

        Catalog:
            - Streams:Rollup

        Since: v3.4.2.0
        Labels: common,ci
        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/6979200215
        History:
            - 2026-05-19 Created
        """
        self.prepare_vstb_topology_data()
        self.create_vstb_topology_stream()
        tdSql.execute("insert into src1 values (1700000000000, 1)")
        self.wait_gids(["A", "A.B", "A.B.C"])
        self.wait_latest_count("A", 1)
        self.wait_latest_count("A.B", 1)
        self.wait_latest_count("A.B.C", 1)

    def test_rollup_vstb_add_triggers_restart(self):
        """Adding a vtable redeploys virtual stable rollup and adds groups.

        Catalog:
            - Streams:Rollup

        Since: v3.4.2.0
        Labels: common,ci
        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/6979200215
        History:
            - 2026-05-19 Created
        """
        self.prepare_vstb_topology_data()
        self.create_vstb_topology_stream()
        tdSql.execute("insert into src1 values (1700000000000, 1)")
        self.wait_gids(["A", "A.B", "A.B.C"])
        tdSql.execute("create vtable vctb2 (src2.c1) using vstb tags('A.B.D', 'north')")
        self.wait_stream_ready("s_vtopo", "db_rollup_vstb_topology")
        tdSql.execute("insert into src2 values (1700003600000, 2)")
        self.wait_gids(["A", "A.B", "A.B.C", "A.B.D"])
        self.wait_latest_count("A", 1)
        self.wait_latest_count("A.B", 1)
        self.wait_latest_count("A.B.D", 1)

    def test_rollup_vstb_retire_triggers_restart(self):
        """Dropping a vtable redeploys virtual stable rollup and keeps historical output.

        Catalog:
            - Streams:Rollup

        Since: v3.4.2.0
        Labels: common,ci
        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/6979200215
        History:
            - 2026-05-19 Created
        """
        self.prepare_vstb_topology_data()
        tdSql.execute("create vtable vctb2 (src2.c1) using vstb tags('A.B.D', 'north')")
        self.create_vstb_topology_stream()
        tdSql.execute("insert into src1 values (1700000000000, 1)")
        tdSql.execute("insert into src2 values (1700000000000, 2)")
        self.wait_gids(["A", "A.B", "A.B.C", "A.B.D"])
        tdSql.execute("drop table vctb2")
        self.wait_stream_ready("s_vtopo", "db_rollup_vstb_topology")
        assert "A.B.D" in self.query_gids()
        tdSql.execute("insert into src1 values (1700007200000, 3)")
        self.wait_latest_count("A", 1)
        self.wait_latest_count("A.B", 1)
        self.wait_latest_count("A.B.C", 1)

    def test_rollup_vstb_tbgids_multi(self):
        """A virtual table row contributes to parent and leaf rollup groups.

        Catalog:
            - Streams:Rollup

        Since: v3.4.2.0
        Labels: common,ci
        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/6979200215
        History:
            - 2026-05-19 Created
        """
        self.prepare_vstb_topology_data()
        self.create_vstb_topology_stream()
        for i in range(3):
            tdSql.execute(f"insert into src1 values ({1700000000000 + i * 100}, 1)")
        self.wait_latest_count("A", 3)
        self.wait_latest_count("A.B", 3)
        self.wait_latest_count("A.B.C", 3)


    def prepare_subquery_data(self):
        tdSql.executes(
            [
                "drop database if exists db_rollup_subquery force",
                "create database db_rollup_subquery vgroups 1",
                "use db_rollup_subquery",
                "create stable meters (ts timestamp, current float) tags (location nchar(64))",
                "create table t1 using meters tags ('A.B.C')",
                "create table t2 using meters tags ('A.B.D')",
                "create stable other_stb (ts timestamp, val int) tags (location nchar(64))",
                "create table o1 using other_stb tags ('A.B.C')",
                "create table o2 using other_stb tags ('A.B.D')",
            ]
        )

    def wait_scalar(self, sql, expected, timeout=60):
        last = None
        for _ in range(timeout):
            tdSql.query(sql)
            if tdSql.queryRows > 0:
                last = tdSql.getData(0, 0)
                if last == expected:
                    return
            time.sleep(1)
        raise AssertionError(f"{sql} did not return {expected}, last={last}")

    def wait_distinct_locs(self, table, expected, timeout=60):
        last = []
        for _ in range(timeout):
            tdSql.query(f"select distinct loc from {table}")
            last = sorted(tdSql.getData(i, 0) for i in range(tdSql.queryRows))
            if last == expected:
                return
            time.sleep(1)
        raise AssertionError(f"{table} did not reach locs {expected}, last={last}")

    def create_external_subquery_stream(self):
        tdSql.execute(
            "create stream s_sub interval(1h) sliding(1h) from meters "
            "rollup by location stream_options(max_delay(3s)) into rs_sub "
            "tags (loc nchar(256) as %%1) "
            "as select _twstart as ts, sum(val) as total from other_stb "
            "where (location = %%1 or (location >= concat(%%1, '.') and location < concat(%%1, '/'))) "
            "and _c0 >= _twstart and _c0 < _twend"
        )
        self.wait_stream_ready("s_sub", "db_rollup_subquery")

    def write_external_rows(self):
        tdSql.execute("insert into o1 values (1700000000500, 10)")
        tdSql.execute("insert into o2 values (1700000000500, 20)")

    def trigger_both_paths(self):
        tdSql.execute("insert into t1 values (1700000000000, 1.0)")
        tdSql.execute("insert into t2 values (1700000000000, 2.0)")

    def test_rollup_subquery_external_stb(self):
        """Rollup stream query can aggregate an external stable by rollup path.

        Catalog:
            - Streams:Rollup

        Since: v3.4.2.0
        Labels: common,ci
        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/6979200215
        History:
            - 2026-05-19 Created
        """
        self.prepare_subquery_data()
        self.create_external_subquery_stream()
        self.write_external_rows()
        self.trigger_both_paths()

        self.wait_distinct_locs("rs_sub", ["A", "A.B", "A.B.C", "A.B.D"])
        self.wait_scalar("select total from rs_sub where loc='A'", 30)
        self.wait_scalar("select total from rs_sub where loc='A.B'", 30)
        self.wait_scalar("select total from rs_sub where loc='A.B.C'", 10)
        self.wait_scalar("select total from rs_sub where loc='A.B.D'", 20)

    def test_rollup_vstb_fill_history(self):
        """Rollup history aggregates virtual child tables by their runtime paths.

        1. Flush enough rows to create DATA blocks before creating the virtual stable stream
        2. Filter by a fixed region and a runtime rollup path
        3. Check the historical aggregates for parent groups and matching leaves in both windows
        4. Verify scan reuse while unrelated data remains in the same vnode's memory
        5. Overwrite a source row, flush it, and check a fresh history run

        Catalog:
            - Streams:Rollup

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-18 WangMingming Add Rollup history placeholder regression coverage
        """
        self.prepare_vstb_topology_data("duration 1d minrows 10 stt_trigger 1")
        tdSql.query("show dnode 1 variables like 'tsdbDebugFlag'")
        previous_flag = tdSql.getData(0, 2)
        tdSql.execute("alter dnode 1 'tsdbDebugFlag' '143'")
        try:
            self.do_rollup_vstb_fill_history()
        finally:
            tdSql.execute(f"alter dnode 1 'tsdbDebugFlag' '{previous_flag}'")

    def do_rollup_vstb_fill_history(self):
        start = 1777590000000
        end = start + 3600000
        next_end = end + 3600000
        output = "rs_vhistory"
        rows_per_table = 16
        north_first = " ".join(f"({start + 1000 + i}, 10)" for i in range(rows_per_table))
        north_second = " ".join(f"({start + 1000 + i}, 20)" for i in range(rows_per_table))
        tdSql.executes(
            [
                "create table unrelated (ts timestamp, c1 int)",
                "create vtable vctb2 (src2.c1) using vstb tags('A.B.D', 'north')",
                "create table src3 (ts timestamp, c1 int)",
                "create vtable vctb3 (src3.c1) using vstb tags('A.B.E', 'south')",
                f"insert into src1 values {north_first} ({end + 1000}, 1) ({next_end + 1000}, 1) "
                f"src2 values {north_second} ({end + 1000}, 2) ({next_end + 1000}, 2) "
                f"src3 values ({start + 1000}, 100) ({end + 1000}, 3) ({next_end + 1000}, 3)",
                "flush database db_rollup_vstb_topology",
                f"insert into unrelated values ({start + 1000}, 999)",
            ]
        )
        create_stream = (
            "create stream s_vhistory interval(1h) sliding(1h) from vstb rollup by path "
            f"stream_options(config(timezone = 'Etc/UTC') | fill_history({start})) "
            f"into {output} nodelay_create_subtable tags (loc varchar(64) as %%1) "
            "as select _twend as ts, sum(c1) as total, avg(c1) as mean, count(c1) as n from vstb "
            "where region = 'north' "
            "and (path = %%1 or (path >= concat(%%1, '.') and path < concat(%%1, '/'))) "
            "and _c0 >= _twstart and _c0 <= _twend"
        )
        tdSql.execute(create_stream)
        self.wait_scalar(f"select count(*) from {output} where ts={end}", 5, timeout=30)
        tdSql.query(f"select loc, total, mean, n from {output} where ts={end} order by loc")
        tdSql.checkRows(5)
        for i, (path, total, mean, rows) in enumerate(
            [("A", 480, 15, 32), ("A.B", 480, 15, 32), ("A.B.C", 160, 10, 16), ("A.B.D", 320, 20, 16),
             ("A.B.E", None, None, 0)]
        ):
            tdSql.checkData(i, 0, path)
            tdSql.checkData(i, 1, total)
            tdSql.checkData(i, 2, mean)
            tdSql.checkData(i, 3, rows)

        self.wait_scalar(f"select count(*) from {output} where ts={next_end}", 5, timeout=30)
        warm_output = "rs_vhistory_warm"
        tdSql.execute(create_stream.replace("s_vhistory ", "s_vhistory_warm ", 1)
                      .replace(f"into {output} ", f"into {warm_output} ", 1))
        tdSql.checkResultsByFunc(
            f"select total from {warm_output} where ts={end} and loc='A'",
            lambda: tdSql.queryResult == [(480,)],
            retry=30,
        )
        tdSql.query("select stream_id from information_schema.ins_streams "
                    "where db_name='db_rollup_vstb_topology' and stream_name='s_vhistory_warm'")
        query_id = f"QID:0x{int(str(tdSql.getData(0, 0)), 16):x}"
        log_dir = Path(sc.dnodeLogPath(1))
        messages = (
            "replayed complete source scan",
            "reused reader file snapshot",
            "skipped file scan initialization on source scan replay",
        )
        seen = {
            message
            for log_path in log_dir.glob("taosdlog.[01]")
            for line in self.iter_log_lines(log_path)
            if query_id in line
            for message in messages
            if message in line
        }
        assert seen == set(messages), f"Missing {set(messages) - seen} for {query_id}"
        assert any(
            query_id in line and "replayed complete source scan" in line
            and int(line.split("blocks:", 1)[1].split(",", 1)[0]) > 1
            for log_path in log_dir.glob("taosdlog.[01]")
            for line in self.iter_log_lines(log_path)
        ), f"Missing multi-block source scan replay for {query_id}"
        tdSql.execute("drop stream s_vhistory_warm")

        tdSql.executes(
            [
                "drop stream s_vhistory",
                f"drop table {output}",
                f"insert into src1 values ({start + 1000}, 30)",
                "flush database db_rollup_vstb_topology",
                create_stream,
            ]
        )
        self.wait_scalar(f"select count(*) from {output} where ts={end}", 5, timeout=30)
        tdSql.query(f"select loc, total, mean, n from {output} where ts={end} order by loc")
        for i, (path, total, mean, rows) in enumerate(
            [("A", 500, 15.625, 32), ("A.B", 500, 15.625, 32), ("A.B.C", 180, 11.25, 16), ("A.B.D", 320, 20, 16),
             ("A.B.E", None, None, 0)]
        ):
            tdSql.checkData(i, 0, path)
            tdSql.checkData(i, 1, total)
            tdSql.checkData(i, 2, mean)
            tdSql.checkData(i, 3, rows)

        self.wait_scalar(f"select count(*) from {output} where ts={next_end}", 5, timeout=30)
        tdSql.query(f"select loc, total, mean, n from {output} where ts={next_end} order by loc")
        for i, (path, total, mean, rows) in enumerate(
            [("A", 3, 1.5, 2), ("A.B", 3, 1.5, 2), ("A.B.C", 1, 1, 1), ("A.B.D", 2, 2, 1),
             ("A.B.E", None, None, 0)]
        ):
            tdSql.checkData(i, 0, path)
            tdSql.checkData(i, 1, total)
            tdSql.checkData(i, 2, mean)
            tdSql.checkData(i, 3, rows)

    @staticmethod
    def iter_log_lines(log_path):
        with log_path.open(encoding="utf-8", errors="replace") as log:
            yield from log

    def test_rollup_vstb_sum_parent_and_children(self):
        """Check parent aggregates with direct and descendant virtual tables.

        Catalog:
            - Streams:Rollup

        Since: v3.4.4.0
        Labels: common,ci
        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7198123973
        History:
            - 2026-12-18 WangMingming Cover parent sum and closed window boundaries
        """
        self.prepare_vstb_topology_data(value_type="double")
        start = 1777593600000
        boundary = start + 86400000
        end = boundary + 86400000
        tdSql.executes(
            [
                "create vtable vctb_direct (src2.c1) using vstb tags('A.B', 'north')",
                "create vtable vctb_alias (src1.c1) using vstb tags('A.B.D', 'north')",
                "create table src3 (ts timestamp, c1 double)",
                "create vtable vctb_null (src3.c1) using vstb tags('A.B.E', 'north')",
                "create table src4 (ts timestamp, c1 double)",
                "create vtable vctb_second (src4.c1) using vstb tags('A.B.E', 'north')",
                f"insert into src1 values ({start + 1}, 10.25) ({boundary}, 20.5) ({end}, 30.75) "
                f"src2 values ({start + 1}, 5.125) ({boundary}, 7.25) ({end}, 11.5) "
                f"src3 values ({start + 1}, NULL) ({boundary}, NULL) ({end}, NULL)",
                f"insert into src4 values ({start + 1}, 2) ({boundary}, 3) ({end}, 4)",
                "create stream s_vsum interval(1d) sliding(1d) from vstb rollup by path "
                f"stream_options(config(timezone = 'Etc/UTC') | fill_history({start}) | pre_filter(path like 'A%')) "
                "into rs_vsum nodelay_create_subtable tags (loc varchar(64) as %%1) "
                "as select _twend as ts, sum(c1) as total, _trollup_tbcount as tb_count, "
                "count(c1) as n, avg(c1) as mean, min(c1) as low, max(c1) as high, spread(c1) as spread_value from vstb "
                "where (path = %%1 or (path >= concat(%%1, '.') and path < concat(%%1, '/'))) "
                "and _c0 >= _twstart and _c0 <= _twend",
            ]
        )
        for ts, leaf_low, leaf_high, direct_low, direct_high, second_low, second_high in [
            (boundary, 10.25, 20.5, 5.125, 7.25, 2, 3),
            (end, 20.5, 30.75, 7.25, 11.5, 3, 4),
        ]:
            leaf = leaf_low + leaf_high
            second = second_low + second_high
            total = 2 * leaf + direct_low + direct_high + second
            self.wait_scalar(f"select count(*) from rs_vsum where ts={ts}", 5, timeout=45)
            tdSql.query(f"select loc, total, tb_count, n, mean, low, high, spread_value from rs_vsum where ts={ts} order by loc")
            tdSql.checkRows(5)
            parent = (total, 5, 8, total / 8, second_low, leaf_high, leaf_high - second_low)
            child = (leaf, 1, 2, leaf / 2, leaf_low, leaf_high, leaf_high - leaf_low)
            for row, result in enumerate(
                [("A", *parent), ("A.B", *parent), ("A.B.C", *child), ("A.B.D", *child),
                 ("A.B.E", second, 2, 2, second / 2, second_low, second_high, second_high - second_low)]
            ):
                for col, value in enumerate(result):
                    tdSql.checkData(row, col, value)
        tdSql.query("select stream_id from information_schema.ins_streams where stream_name='s_vsum'")
        query_id = f"QID:0x{int(str(tdSql.getData(0, 0)), 16):x}"
        assert any(
            query_id in line and "rollup aggregate batch groups:5, merged groups:4, skipped virtual table reads:9" in line
            for log_path in Path(sc.dnodeLogPath(1)).glob("taosdlog.[01]")
            for line in self.iter_log_lines(log_path)
        ), f"Missing parent sum reuse for {query_id}"
        assert any(
            query_id in line and "rollup source batch" in line and "sources:2," in line
            for log_path in Path(sc.dnodeLogPath(1)).glob("taosdlog.[01]")
            for line in self.iter_log_lines(log_path)
        ), f"Missing multi-table read for {query_id}"

    @pytest.mark.parametrize("interval_days", [1, 2])
    def test_rollup_history_slices_keep_all_groups(self, interval_days):
        """Keep all Rollup groups together when history spans multiple batches.

        Verify bounded batches and rollup results for both tumbling and overlapping windows.

        Catalog:
            - Streams:Rollup

        Since: v3.4.4.0

        Labels: common,ci

        History:
            - 2026-12-19 WangMingming Cover window-first batching with a wide Rollup tree
        """
        self.do_rollup_history_slices_keep_all_groups(interval_days)

    def do_rollup_history_slices_keep_all_groups(self, interval_days):
        self.prepare_vstb_topology_data(value_type="double")
        leaves = 510
        groups = leaves + 2
        windows_per_batch = 8
        window_count = 2 * windows_per_batch + interval_days - 1
        day = 86400000
        start = 1777593600000
        with etool.data_write_log():
            for leaf in range(leaves - 1):
                tdSql.execute(f"create vtable v{leaf} (src1.c1) using vstb tags('A.B.L{leaf}', 'north')")
            rows = " ".join(f"({start + index * day + 1}, {index + 1})" for index in range(window_count + 1))
            tdSql.execute(f"insert into src1 values {rows}")
        tdSql.execute(
            f"create stream s_vslice interval({interval_days}d) sliding(1d) from vstb rollup by path "
            f"stream_options(config(timezone = 'Etc/UTC') | fill_history({start}) | pre_filter(path like 'A%')) "
            "into rs_vslice nodelay_create_subtable tags (loc varchar(64) as %%1) "
            "as select _twend as ts, sum(c1) as total from vstb "
            "where (path = %%1 or (path >= concat(%%1, '.') and path < concat(%%1, '/'))) "
            "and _c0 >= _twstart and _c0 <= _twend"
        )
        for index in range(interval_days, window_count + 1):
            end = start + index * day
            expected = sum(range(index - interval_days + 1, index + 1))
            self.wait_scalar(f"select count(*) from rs_vslice where ts={end}", groups, timeout=120)
            tdSql.query(f"select loc, total from rs_vslice where ts={end} and loc in ('A', 'A.B', 'A.B.C') order by loc")
            tdSql.checkRows(3)
            tdSql.checkData(0, 1, leaves * expected)
            tdSql.checkData(1, 1, leaves * expected)
            tdSql.checkData(2, 1, expected)

        tdSql.query("select stream_id from information_schema.ins_streams where stream_name='s_vslice'")
        stream_id = f"{int(str(tdSql.getData(0, 0)), 16):x}"
        dispatch = f"dispatch rollup history slice, groups:{groups}, params:{groups * windows_per_batch},"
        merge = f"rollup aggregate batch groups:{groups}, merged groups:{groups - 1},"
        prefetch = "received prefetched history metadata,"
        selection_hit = "reused stream literal tag selection,"
        source_hit = "reused stream vtable source binding,"
        messages = [
            line
            for log_path in Path(sc.dnodeLogPath(1)).glob("taosdlog.[01]")
            for line in self.iter_log_lines(log_path)
            if (f"STREAM:{stream_id}," in line and (dispatch in line or prefetch in line))
            or (f"QID:0x{stream_id} " in line and any(
                marker in line for marker in (merge, selection_hit, source_hit)
            ))
        ]
        assert sum(dispatch in line for line in messages) >= 2, f"Missing complete day batches for {stream_id}"
        assert sum(merge in line for line in messages) >= 2, f"Missing descendant aggregate reuse for {stream_id}"
        assert any(prefetch in line for line in messages), f"Missing history metadata prefetch for {stream_id}"
        assert any(selection_hit in line for line in messages), f"Missing virtual UID reuse for {stream_id}"
        assert any(source_hit in line for line in messages), f"Missing physical source mapping reuse for {stream_id}"
        print("rollup day batches with all groups [passed]")

    def test_rollup_subquery_like_path_index(self):
        """Rollup path range predicates use tag index filtering.

        Catalog:
            - Streams:Rollup

        Since: v3.4.2.0
        Labels: common,ci
        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/6979200215
        History:
            - 2026-05-19 Created
        """
        self.prepare_subquery_data()
        tdSql.query(
            "explain verbose true select sum(val) from other_stb "
            "where location = 'A.B' or (location >= concat('A.B', '.') and location < concat('A.B', '/'))"
        )
        plan_text = "\n".join(str(tdSql.getData(i, 0)) for i in range(tdSql.queryRows))
        assert "Tag Index Filter" in plan_text

    def test_rollup_subquery_no_trows(self):
        """Rollup stream works when query does not read %%trows directly.

        Catalog:
            - Streams:Rollup

        Since: v3.4.2.0
        Labels: common,ci
        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/6979200215
        History:
            - 2026-05-19 Created
        """
        self.prepare_subquery_data()
        tdSql.execute(
            "create stream s_sub2 interval(1h) sliding(1h) from meters "
            "rollup by location stream_options(max_delay(3s)) into rs_sub2 "
            "tags (loc nchar(256) as %%1) "
            "as select _twstart as ts, %%1 as path, count(*) as cnt from meters "
            "where (location = %%1 or (location >= concat(%%1, '.') and location < concat(%%1, '/'))) "
            "and _c0 >= _twstart and _c0 < _twend"
        )
        self.wait_stream_ready("s_sub2", "db_rollup_subquery")
        self.trigger_both_paths()
        self.wait_distinct_locs("rs_sub2", ["A", "A.B", "A.B.C", "A.B.D"])
        self.wait_scalar("select cnt from rs_sub2 where loc='A'", 2)
        self.wait_scalar("select cnt from rs_sub2 where loc='A.B'", 2)
        self.wait_scalar("select cnt from rs_sub2 where loc='A.B.C'", 1)
        self.wait_scalar("select cnt from rs_sub2 where loc='A.B.D'", 1)

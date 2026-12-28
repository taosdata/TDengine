import os

from new_test_framework.utils import tdSql

os.environ["TSDB_TRACE_TASK_TIME"] = "1"


class TestQExecTaskOpt:
    def test_q_exec_task_opt(self):
        """Run executor task rounds for scan and split-scan handoff

        Load a multi-vgroup super table with more than one fetch batch, then
        query raw rows, split_scan, interval, partition, insert-select, and an
        empty table so qExecTaskOpt copies, transfers, and refills blocks.

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists cov_qeto")
        tdSql.execute("create database cov_qeto vgroups 4 keep 36500")
        tdSql.execute(
            "create stable cov_qeto.stb (ts timestamp, v int) tags (gid int)"
        )
        tdSql.execute("create table cov_qeto.dst (ts timestamp, v int)")
        tdSql.execute("create table cov_qeto.dst2 (ts timestamp, v int)")
        tdSql.execute("create table cov_qeto.empty (ts timestamp, v int)")

        tdSql.query("show qnodes")
        if tdSql.queryRows == 0:
            tdSql.execute("create qnode on dnode 1")

        tdSql.execute("alter dnode 1 'queryResultMergeBytes' '2097152'")

        ntables = 8
        nrows = 600
        for i in range(ntables):
            tdSql.execute(
                "create table cov_qeto.t%d using cov_qeto.stb tags(%d)"
                % (i, i % 4)
            )
            rows = []
            for j in range(nrows):
                rows.append(
                    "('2024-01-01 00:%02d:%02d.000', %d)"
                    % (j // 60, j % 60, i * nrows + j)
                )
            tdSql.execute(
                "insert into cov_qeto.t%d values %s" % (i, " ".join(rows))
            )

        total = ntables * nrows

        tdSql.query("select v from cov_qeto.stb order by v")
        tdSql.checkRows(total)
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(total - 1, 0, total - 1)

        tdSql.query("select count(*) from cov_qeto.stb")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, total)

        tdSql.query("select v from cov_qeto.t0 order by v")
        tdSql.checkRows(nrows)
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(nrows - 1, 0, nrows - 1)

        tdSql.query("select /*+ split_scan() */ v from cov_qeto.stb order by v")
        tdSql.checkRows(total)
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(total - 1, 0, total - 1)

        tdSql.query("select /*+ split_scan() */ count(*) from cov_qeto.stb")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, total)

        tdSql.query(
            "select /*+ split_scan() */ v from cov_qeto.stb "
            "partition by tbname order by v"
        )
        tdSql.checkRows(total)
        tdSql.checkData(0, 0, 0)

        tdSql.query(
            "select /*+ split_scan() */ _wstart, count(*) "
            "from cov_qeto.stb interval(1m)"
        )
        tdSql.checkRows(10)
        tdSql.checkData(0, 1, 480)

        tdSql.query(
            "select _wstart, count(*) from cov_qeto.stb interval(1m)"
        )
        tdSql.checkRows(10)
        tdSql.checkData(0, 1, 480)

        tdSql.query(
            "select gid, count(*) from cov_qeto.stb partition by gid order by gid"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(0, 1, 1200)
        tdSql.checkData(3, 0, 3)
        tdSql.checkData(3, 1, 1200)

        tdSql.query(
            "select /*+ split_scan() */ gid, count(*) from cov_qeto.stb "
            "partition by gid order by gid"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 1, 1200)
        tdSql.checkData(3, 1, 1200)

        tdSql.query(
            "select a.v, b.v from cov_qeto.t0 a join cov_qeto.t1 b "
            "on a.ts = b.ts order by a.v"
        )
        tdSql.checkRows(nrows)
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(0, 1, nrows)
        tdSql.checkData(nrows - 1, 0, nrows - 1)
        tdSql.checkData(nrows - 1, 1, nrows * 2 - 1)

        tdSql.execute(
            "insert into cov_qeto.dst select ts, v from cov_qeto.t0"
        )
        tdSql.query("select count(*) from cov_qeto.dst")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, nrows)

        tdSql.execute(
            "insert into cov_qeto.dst2 "
            "select /*+ split_scan() */ ts, v from cov_qeto.t0"
        )
        tdSql.query("select count(*) from cov_qeto.dst2")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, nrows)

        tdSql.query("select v from cov_qeto.empty order by v")
        tdSql.checkRows(0)

        tdSql.query(
            "select /*+ split_scan() */ v from cov_qeto.empty order by v"
        )
        tdSql.checkRows(0)

        tdSql.query("select v from cov_qeto.stb order by v")
        tdSql.checkRows(total)
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(total - 1, 0, total - 1)

        tdSql.execute("alter dnode 1 'queryResultMergeBytes' '0'")
        tdSql.execute("drop database cov_qeto")

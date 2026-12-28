from new_test_framework.utils import tdSql


class TestAddHintNodeToList:
    def test_add_hint_node_to_list(self):
        """Parse optimizer hints through addHintNodeToList

        Exercise PARA_CONTROL boolean parse failures, SMALLDATA_TS_SORT,
        MERGE_JOIN with parameters, invalid JOIN_ALGO names, and window
        optimize hints, including duplicate hint entries, then check rows.

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists cov_ahnt")
        tdSql.execute("create database cov_ahnt vgroups 1 keep 36500")
        tdSql.execute("create table cov_ahnt.t1 (ts timestamp, v int)")
        tdSql.execute("create table cov_ahnt.t2 (ts timestamp, v int)")
        tdSql.execute(
            "insert into cov_ahnt.t1 values "
            "('2024-01-01 00:00:00.000', 1) "
            "('2024-01-01 00:00:01.000', 2)"
        )
        tdSql.execute(
            "insert into cov_ahnt.t2 values "
            "('2024-01-01 00:00:00.000', 11) "
            "('2024-01-01 00:00:01.000', 12)"
        )

        tdSql.query(
            "select /*+ PARA_CONTROL(foo, true, 4, table, range, false, keep, "
            "concurrent, false, 'none') */ v from cov_ahnt.t1 order by v"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(1, 0, 2)

        tdSql.query(
            "select /*+ PARA_CONTROL(foo, 4, table, range, false, keep, "
            "concurrent, false, 'none') */ v from cov_ahnt.t1 order by v"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(1, 0, 2)

        tdSql.query(
            "select /*+ PARA_CONTROL(true, foo, 4, table, range, false, keep, "
            "concurrent, false, 'none') */ v from cov_ahnt.t1 order by v"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(1, 0, 2)

        tdSql.query(
            "select /*+ SMALLDATA_TS_SORT() */ v from cov_ahnt.t1 order by v"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(1, 0, 2)

        tdSql.query(
            "select /*+ SMALLDATA_TS_SORT() SMALLDATA_TS_SORT() */ v "
            "from cov_ahnt.t1 order by v"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(1, 0, 2)

        tdSql.query(
            "select /*+ MERGE_JOIN(1) */ a.v, b.v from cov_ahnt.t1 a "
            "join cov_ahnt.t2 b on a.ts = b.ts order by a.v, b.v"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 11)
        tdSql.checkData(1, 0, 2)
        tdSql.checkData(1, 1, 12)

        tdSql.query(
            "select /*+ JOIN_ALGO(FOO) */ a.v, b.v from cov_ahnt.t1 a "
            "join cov_ahnt.t2 b on a.ts = b.ts order by a.v, b.v"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 11)
        tdSql.checkData(1, 0, 2)
        tdSql.checkData(1, 1, 12)

        tdSql.query(
            "select /*+ WIN_OPTIMIZE_BATCH() */ v from cov_ahnt.t1 order by v"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(1, 0, 2)

        tdSql.query(
            "select /*+ WIN_OPTIMIZE_BATCH() WIN_OPTIMIZE_BATCH() */ v "
            "from cov_ahnt.t1 order by v"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(1, 0, 2)

        tdSql.query(
            "select /*+ WIN_OPTIMIZE_SINGLE() */ v from cov_ahnt.t1 order by v"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(1, 0, 2)

        tdSql.query(
            "select /*+ WIN_OPTIMIZE_SINGLE() WIN_OPTIMIZE_SINGLE() */ v "
            "from cov_ahnt.t1 order by v"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(1, 0, 2)

        tdSql.query(
            "select /*+ SMALLDATA_TS_SORT(), WIN_OPTIMIZE_BATCH(), "
            "WIN_OPTIMIZE_SINGLE() */ v from cov_ahnt.t1 order by v"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(1, 0, 2)

        tdSql.execute("drop database cov_ahnt")

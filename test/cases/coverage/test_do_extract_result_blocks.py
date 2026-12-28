from new_test_framework.utils import tdSql

class TestDoExtractResultBlocks:
    updatecfgDict = {
        "compressMsgSize": "1",
        "fqdn": "localhost",
        "clientCfg": {
            "fqdn": "127.0.0.1",
        },
    }

    def _col0(self):
        return [tdSql.getData(i, 0) for i in range(tdSql.queryRows)]

    def test_do_extract_result_blocks(self):
        """Extract query result blocks across scan and virtual-table paths

        Run large multi-vgroup scans with split_scan and fast_interval, then
        switch to client query policy and query a virtual super table.

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists db_extract_rb")
        tdSql.execute("create database db_extract_rb vgroups 2")
        tdSql.execute("use db_extract_rb")
        tdSql.query("show qnodes")
        if tdSql.queryRows == 0:
            tdSql.execute("create qnode on dnode 1")
        tdSql.execute('alter local "queryPolicy" "3"')
        tdSql.execute("create stable st (ts timestamp, v int, s varchar(128)) tags (gid int)")
        payload = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        expected = []
        for gid in range(8):
            tdSql.execute("create table ct%d using st tags (%d)" % (gid, gid))
            values = []
            for i in range(40):
                v = gid * 40 + i + 1
                expected.append(v)
                values.append("('2024-01-01 00:%02d:%02d.000', %d, '%s')" % (i // 60, i % 60, v, payload))
            tdSql.execute("insert into ct%d values %s" % (gid, " ".join(values)))
        extra = []
        for i in range(40, 240):
            v = 10000 + i
            expected.append(v)
            extra.append("('2024-01-01 01:%02d:%02d.000', %d, '%s')" % ((i // 60) % 60, i % 60, v, payload))
            if len(extra) == 50:
                tdSql.execute("insert into ct0 values %s" % " ".join(extra))
                extra = []
        if extra:
            tdSql.execute("insert into ct0 values %s" % " ".join(extra))
        expected = sorted(expected)
        n = len(expected)

        tdSql.query("select v from st")
        tdSql.checkRows(n)
        assert sorted(self._col0()) == expected

        tdSql.query("select v, s from st")
        tdSql.checkRows(n)
        assert sorted(self._col0()) == expected
        for i in range(tdSql.queryRows):
            assert tdSql.getData(i, 1) == payload

        tdSql.query("select count(*) from st")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, n)

        tdSql.query("select /*+ split_scan() */ v, s from st")
        tdSql.checkRows(n)
        assert sorted(self._col0()) == expected
        for i in range(tdSql.queryRows):
            assert tdSql.getData(i, 1) == payload

        tdSql.query("select /*+ split_scan() */ count(*) from st")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, n)

        tdSql.query("select /*+ fast_interval() */ count(*) from st interval(1h)")
        assert tdSql.queryRows >= 1
        total = 0
        for i in range(tdSql.queryRows):
            total += int(tdSql.getData(i, 0))
        assert total == n

        tdSql.execute('alter local "queryPolicy" "4"')
        tdSql.query("select v, s from st")
        tdSql.checkRows(n)
        assert sorted(self._col0()) == expected
        for i in range(tdSql.queryRows):
            assert tdSql.getData(i, 1) == payload

        tdSql.query("select v from st")
        tdSql.checkRows(n)
        assert sorted(self._col0()) == expected

        tdSql.execute('alter local "queryPolicy" "3"')
        tdSql.execute("create table src (ts timestamp, v int)")
        tdSql.execute("insert into src values ('2024-01-01 00:00:00.000', 9) ('2024-01-01 00:00:01.000', 10)")
        tdSql.execute("create stable vstb (ts timestamp, v int) tags (g int) virtual 1")
        tdSql.execute("create vtable vct (v from src.v) using vstb tags (1)")
        tdSql.query("select v from vstb")
        tdSql.checkRows(2)
        assert sorted(self._col0()) == [9, 10]

        tdSql.execute('alter local "queryPolicy" "1"')
        tdSql.execute("drop database if exists db_extract_rb")

from new_test_framework.utils import tdSql


class TestMAsofBackwardDumpGrpCache:
    def insert_rows(self, table, count, hour, base):
        values = []
        for i in range(count):
            ts = "2024-01-01 %02d:%02d:%02d.000" % (hour, i // 60, i % 60)
            values.append("('%s', %d, 'x')" % (ts, base + i))
        tdSql.execute("insert into %s values %s" % (table, " ".join(values)))

    def check_cart(self, probe_base, probe_n, build_base, build_n):
        tdSql.checkRows(probe_n * build_n)
        probe_cnt = {}
        build_cnt = {}
        for i in range(tdSql.queryRows):
            pv = tdSql.getData(i, 0)
            bv = tdSql.getData(i, 1)
            probe_cnt[pv] = probe_cnt.get(pv, 0) + 1
            build_cnt[bv] = build_cnt.get(bv, 0) + 1
        for i in range(probe_n):
            assert probe_cnt.get(probe_base + i, 0) == build_n
        for i in range(build_n):
            assert build_cnt.get(build_base + i, 0) == probe_n

    def test_m_asof_backward_dump_grp_cache(self):
        """Dump asof-join group cache on backward matches

        Insert wide probe and build rows, then run left asof joins with
        >= and > timestamp predicates and jlimit.

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists db_asof_dump")
        tdSql.execute("create database db_asof_dump vgroups 1")
        tdSql.execute("use db_asof_dump")
        tdSql.execute(
            "create table tp (ts timestamp, vp int, pad binary(4000))"
        )
        tdSql.execute(
            "create table tb (ts timestamp, vb int, pad binary(4000))"
        )
        tdSql.execute(
            "create table tp_small (ts timestamp, vp int, pad binary(4000))"
        )
        tdSql.execute(
            "create table tb_small (ts timestamp, vb int, pad binary(4000))"
        )

        self.insert_rows("tb", 200, 0, 1000)
        self.insert_rows("tp", 50, 1, 0)
        self.insert_rows("tb_small", 5, 0, 700)
        self.insert_rows("tp_small", 3, 1, 600)

        tdSql.query(
            "select p.vp, b.vb, p.pad, b.pad from tp p left asof join tb b "
            "on p.ts >= b.ts jlimit 200"
        )
        self.check_cart(0, 50, 1000, 200)

        tdSql.query(
            "select p.vp, b.vb, p.pad, b.pad from tp p left asof join tb b "
            "on p.ts > b.ts jlimit 200"
        )
        self.check_cart(0, 50, 1000, 200)

        tdSql.query(
            "select p.vp, b.vb, p.pad, b.pad from tp_small p left asof join tb_small b "
            "on p.ts >= b.ts jlimit 10"
        )
        self.check_cart(600, 3, 700, 5)

        tdSql.execute("drop database if exists db_asof_dump")

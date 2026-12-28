from new_test_framework.utils import tdSql


class TestMWinJoinTryAddWinEndBlk:
    def ts_at(self, sec):
        return "2024-01-01 %02d:%02d:%02d.000" % (
            sec // 3600,
            (sec % 3600) // 60,
            sec % 60,
        )

    def insert_seq(self, table, start, count, base):
        values = []
        for i in range(count):
            values.append("('%s', %d)" % (self.ts_at(start + i), base + i))
            if len(values) == 200:
                tdSql.execute("insert into %s values %s" % (table, " ".join(values)))
                values = []
        if values:
            tdSql.execute("insert into %s values %s" % (table, " ".join(values)))

    def check_window(self, probes, builds, begin_off, end_off, jlimit):
        expect = {}
        total = 0
        for pts, vp in probes:
            matched = [
                vb
                for bts, vb in builds
                if pts + begin_off <= bts <= pts + end_off
            ]
            matched.sort()
            if jlimit is not None:
                matched = matched[:jlimit]
            if not matched:
                matched = [None]
            expect[vp] = matched
            total += len(matched)
        tdSql.checkRows(total)
        got = {}
        for i in range(tdSql.queryRows):
            vp = tdSql.getData(i, 0)
            vb = tdSql.getData(i, 1)
            got.setdefault(vp, []).append(vb)
        for vp, matched in expect.items():
            rows = got.get(vp, [])
            if matched == [None]:
                assert rows == [None]
            else:
                assert sorted(rows) == matched

    def check_window_count(self, probes, builds, begin_off, end_off, jlimit):
        total = 0
        for pts, vp in probes:
            n = 0
            for bts, vb in builds:
                if pts + begin_off <= bts <= pts + end_off:
                    n += 1
            if n == 0:
                total += 1
            elif jlimit is not None:
                total += min(n, jlimit)
            else:
                total += n
        tdSql.checkRows(total)

    def test_m_win_join_try_add_win_end_blk(self):
        """Add window-join end blocks across offsets and reverse scans

        Insert a long build sequence and sparse probes, then run left
        window joins with several offsets, jlimit values, and descending
        subqueries.

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists db_win_end")
        tdSql.execute("create database db_win_end vgroups 1")
        tdSql.execute("use db_win_end")
        tdSql.execute("create table tp (ts timestamp, vp int)")
        tdSql.execute("create table tb (ts timestamp, vb int)")

        build_n = 9000
        self.insert_seq("tb", 0, build_n, 0)
        probe_secs = [
            10,
            100,
            400,
            900,
            2000,
            4050,
            4080,
            4090,
            4100,
            4500,
            4900,
            4910,
            5000,
            8180,
            8200,
            8400,
            8480,
            8980,
        ]
        probes = []
        values = []
        for i, sec in enumerate(probe_secs):
            vp = 10000 + i
            probes.append((sec, vp))
            values.append("('%s', %d)" % (self.ts_at(sec), vp))
        tdSql.execute("insert into tp values %s" % " ".join(values))
        tdSql.execute("flush database db_win_end")
        builds = [(i, i) for i in range(build_n)]

        tdSql.query(
            "select p.vp, b.vb from tp p left window join tb b "
            "window_offset(-10s, 10s)"
        )
        self.check_window(probes, builds, -10, 10, None)

        tdSql.query(
            "select p.vp, b.vb from tp p left window join tb b "
            "window_offset(-500s, 500s) jlimit 200"
        )
        self.check_window(probes, builds, -500, 500, 200)

        tdSql.query(
            "select p.vp, b.vb from tp p left window join tb b "
            "window_offset(-500s, 500s)"
        )
        self.check_window(probes, builds, -500, 500, None)

        tdSql.query(
            "select p.vp, b.vb from tp p left window join tb b "
            "window_offset(10s, 20s)"
        )
        self.check_window(probes, builds, 10, 20, None)

        tdSql.query(
            "select p.vp, b.vb from tp p left window join tb b "
            "window_offset(-10s, 5000s)"
        )
        self.check_window(probes, builds, -10, 5000, None)

        tdSql.query(
            "select p.vp, b.vb from tp p left window join tb b "
            "window_offset(-10s, 5000s) jlimit 200"
        )
        self.check_window(probes, builds, -10, 5000, 200)

        tdSql.query(
            "select p.vp, b.vb from "
            "(select ts, vp from tp order by ts desc) p "
            "left window join (select ts, vb from tb order by ts desc) b "
            "window_offset(-10s, 10s)"
        )
        self.check_window(probes, builds, -10, 10, None)

        tdSql.query(
            "select p.vp, b.vb from "
            "(select ts, vp from tp order by ts desc) p "
            "left window join (select ts, vb from tb order by ts desc) b "
            "window_offset(-500s, 500s) jlimit 200"
        )
        self.check_window_count(probes, builds, -500, 500, 200)

        tdSql.query(
            "select p.vp, b.vb from "
            "(select ts, vp from tp order by ts desc) p "
            "left window join (select ts, vb from tb order by ts desc) b "
            "window_offset(-200s, 200s)"
        )
        self.check_window(probes, builds, -200, 200, None)

        tdSql.query(
            "select p.vp, b.vb from "
            "(select ts, vp from tp order by ts desc) p "
            "left window join (select ts, vb from tb order by ts desc) b "
            "window_offset(-10s, 10s) jlimit 5"
        )
        self.check_window_count(probes, builds, -10, 10, 5)

        tdSql.query(
            "select p.vp, b.vb from "
            "(select ts, vp from tp order by ts desc) p "
            "left window join (select ts, vb from tb order by ts desc) b "
            "window_offset(-5000s, 10s)"
        )
        self.check_window(probes, builds, -5000, 10, None)

        tdSql.query(
            "select p.vp, b.vb from "
            "(select ts, vp from tp order by ts desc) p "
            "left window join (select ts, vb from tb order by ts desc) b "
            "window_offset(-5000s, 10s) jlimit 200"
        )
        self.check_window_count(probes, builds, -5000, 10, 200)

        tdSql.query(
            "select p.vp, b.vb from "
            "(select ts, vp from tp order by ts desc) p "
            "left window join (select ts, vb from tb order by ts desc) b "
            "window_offset(10s, 20s) jlimit 3"
        )
        self.check_window_count(probes, builds, 10, 20, 3)

        tdSql.execute("drop database if exists db_win_end")

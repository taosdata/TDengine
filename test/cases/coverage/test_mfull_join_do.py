from new_test_framework.utils import tdSql

class TestMfullJoinDo:
    def _insert_many(self, table, ts, start_pk, nrows, vbase):
        buf = []
        for i in range(nrows):
            pk = start_pk + i
            buf.append("('%s', %d, %d)" % (ts, pk, vbase + i))
            if len(buf) == 200:
                tdSql.execute("insert into %s values %s" % (table, " ".join(buf)))
                buf = []
        if buf:
            tdSql.execute("insert into %s values %s" % (table, " ".join(buf)))

    def _check_full(self, left, right, left_only, right_only, matched):
        tdSql.query(
            "select count(*) from %s full outer join %s on %s.ts = %s.ts"
            % (left, right, left, right)
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, left_only + right_only + matched)
        tdSql.query(
            "select count(*) from %s full outer join %s on %s.ts = %s.ts where %s.v is null"
            % (left, right, left, right, left)
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, right_only)
        tdSql.query(
            "select count(*) from %s full outer join %s on %s.ts = %s.ts where %s.v is null"
            % (left, right, left, right, right)
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, left_only)
        tdSql.query(
            "select %s.v, %s.v from %s full outer join %s on %s.ts = %s.ts where %s.v is null order by %s.v"
            % (left, right, left, right, left, right, left, right)
        )
        tdSql.checkRows(right_only)
        tdSql.query(
            "select %s.v, %s.v from %s full outer join %s on %s.ts = %s.ts where %s.v is null order by %s.v"
            % (left, right, left, right, left, right, right, left)
        )
        tdSql.checkRows(left_only)

    def test_mfull_join_do(self):
        """Run merge full outer joins across unmatched and matched rows

        Insert composite-key probe and build rows, then check full outer
        join counts and unmatched left and right values.

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists db_mfull_join")
        tdSql.execute("create database db_mfull_join precision 'ms' vgroups 1")
        tdSql.execute("use db_mfull_join")

        tdSql.execute("create table p (ts timestamp, pk int primary key, v int)")
        tdSql.execute("create table b (ts timestamp, pk int primary key, v int)")
        tdSql.execute(
            "insert into p values ('2024-01-01 00:00:01.000', 1, 101) ('2024-01-01 00:00:06.000', 1, 106)"
        )
        tdSql.execute(
            "insert into b values ('2024-01-01 00:00:02.000', 1, 202) ('2024-01-01 00:00:04.000', 1, 204) ('2024-01-01 00:00:08.000', 1, 208)"
        )
        self._insert_many("p", "2024-01-01 00:00:03.000", 1, 4200, 1000)
        tdSql.execute(
            "insert into b values ('2024-01-01 00:00:03.000', 1, 301) ('2024-01-01 00:00:03.000', 2, 302)"
        )
        self._check_full("p", "b", 2, 3, 8400)
        tdSql.query(
            "select b.v from p full outer join b on p.ts = b.ts where p.v is null order by b.v"
        )
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, 202)
        tdSql.checkData(1, 0, 204)
        tdSql.checkData(2, 0, 208)
        tdSql.query(
            "select p.v from p full outer join b on p.ts = b.ts where b.v is null order by p.v"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 101)
        tdSql.checkData(1, 0, 106)

        tdSql.execute("create table p2 (ts timestamp, pk int primary key, v int)")
        tdSql.execute("create table b2 (ts timestamp, pk int primary key, v int)")
        tdSql.execute(
            "insert into p2 values ('2024-01-01 00:00:01.000', 1, 11) ('2024-01-01 00:00:05.000', 1, 15) ('2024-01-01 00:00:09.000', 1, 19)"
        )
        tdSql.execute(
            "insert into b2 values ('2024-01-01 00:00:02.000', 1, 22) ('2024-01-01 00:00:04.000', 1, 24)"
        )
        self._insert_many("p2", "2024-01-01 00:00:03.000", 1, 100, 300)
        self._insert_many("b2", "2024-01-01 00:00:03.000", 1, 30, 400)
        tdSql.execute(
            "insert into b2 values ('2024-01-01 00:00:07.000', 1, 27)"
        )
        self._check_full("p2", "b2", 3, 3, 3000)
        tdSql.query(
            "select p2.v from p2 full outer join b2 on p2.ts = b2.ts where b2.v is null order by p2.v"
        )
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, 11)
        tdSql.checkData(1, 0, 15)
        tdSql.checkData(2, 0, 19)
        tdSql.query(
            "select count(*) from b2 full outer join p2 on b2.ts = p2.ts where b2.v is null"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 3)

        tdSql.execute("drop database if exists db_mfull_join")

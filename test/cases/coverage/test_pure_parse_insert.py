from new_test_framework.utils import tdSql
import taos

class TestPureParseInsert:
    def _must_fail(self, conn, sql):
        failed = False
        try:
            stmt = conn.statement2(sql)
            stmt.execute()
        except Exception as e:
            failed = True
            assert str(e)
        assert failed, sql

    def test_pure_parse_insert(self):
        """Parse insert statements through statement2

        1. Exercise the statements in this case

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists db_ppi")
        tdSql.execute("create database db_ppi")
        tdSql.execute("create table db_ppi.t (ts timestamp, v double)")
        tdSql.execute("create table db_ppi.t2 (ts timestamp, v double)")
        tdSql.execute("create table db_ppi.vb (ts timestamp, v varbinary(20))")
        tdSql.execute("create stable db_ppi.stb (ts timestamp, v double) tags(id int)")
        conn = taos.connect()
        conn.execute("use db_ppi")

        stmt = conn.statement2("insert into db_ppi.vb values (?, ?)")
        stmt.bind_param(None, None, [[["2020-01-01 00:00:00.000"], [b"abc"]]])
        stmt.execute()
        tdSql.query("select v from db_ppi.vb")
        tdSql.checkRows(1)

        stmt = conn.statement2("insert into db_ppi.t values (now(3), ?)")
        stmt.bind_param(None, None, [[[-2.5]]])
        stmt.execute()
        stmt = conn.statement2("insert into db_ppi.t values (now(0), ?)")
        stmt.bind_param(None, None, [[[-8.5]]])
        stmt.execute()
        stmt = conn.statement2("insert into t values (now(6), ?)")
        stmt.bind_param(None, None, [[[-1.5]]])
        stmt.execute()
        stmt = conn.statement2("insert into db_ppi.t (ts, v) values (now(), ?)")
        stmt.bind_param(None, None, [[[-3.5]]])
        stmt.execute()
        stmt = conn.statement2("insert into db_ppi.t values (?, -2.25)")
        stmt.bind_param(None, None, [[["2020-01-02 00:00:00.000"]]])
        stmt.execute()

        stmt = conn.statement2("insert into ? using db_ppi.stb tags(1) values (now(1), ?)")
        stmt.bind_param(["ct1"], None, [[[-7.5]]])
        stmt.execute()
        tdSql.query("select v from db_ppi.ct1")
        tdSql.checkRows(1)
        assert abs(float(tdSql.queryResult[0][0]) + 7.5) < 1e-6

        spaced = False
        try:
            stmt = conn.statement2("insert into db_ppi.t values (?, - 9.25)")
            stmt.bind_param(None, None, [[["2020-01-04 00:00:00.000"]]])
            stmt.execute()
            spaced = True
        except Exception as e:
            assert str(e)
        gap_ok = False
        try:
            stmt = conn.statement2("insert into db_ppi . ? values (?, ?)")
            stmt.bind_param(["t2"], None, [[["2020-01-05 00:00:00.000"], [-9.5]]])
            stmt.execute()
            gap_ok = True
        except Exception as e:
            assert str(e)

        tdSql.query("select v from db_ppi.t order by v")
        got = [float(tdSql.queryResult[i][0]) for i in range(tdSql.queryRows)]
        assert any(abs(x + 2.5) < 1e-6 for x in got)
        assert any(abs(x + 8.5) < 1e-6 for x in got)
        assert any(abs(x + 1.5) < 1e-6 for x in got)
        assert any(abs(x + 3.5) < 1e-6 for x in got)
        assert any(abs(x + 2.25) < 1e-6 for x in got)
        if spaced:
            assert any(abs(x + 9.25) < 1e-6 for x in got)
        if gap_ok:
            tdSql.query("select v from db_ppi.t2 order by v")
            assert tdSql.queryRows >= 1

        self._must_fail(conn, "insert values (?, ?)")
        self._must_fail(conn, "insert into 1 values (?, ?)")
        self._must_fail(conn, "insert into db_ppi.? values (?, ?)")
        self._must_fail(conn, "insert into ? values (?, ?)")
        self._must_fail(conn, "insert into db_ppi.t now(3)")
        self._must_fail(conn, "insert into db_ppi.t using db_ppi.stb tags(1) values (?, ?)")
        self._must_fail(conn, "insert into db_ppi.t (ts, v) using db_ppi.stb tags(1) values (?, ?)")
        self._must_fail(conn, "insert into db_ppi.t (ts, v) foo")
        self._must_fail(conn, "insert into db_ppi.t (ts, v)")
        self._must_fail(conn, "insert into db_ppi.t (v) values (now(3), ?)")
        self._must_fail(conn, "insert into db_ppi.t values (now(x), ?)")
        self._must_fail(conn, "insert into db_ppi.notq values (?, ?)")
        self._must_fail(conn, "insert into db_ppi.t values (?, -now)")
        conn.close()

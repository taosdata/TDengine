from new_test_framework.utils import tdSql
import taos

class TestQpureParseInsert:
    def _prepare_raises(self, conn, sql, needles):
        failed = False
        msg = ""
        try:
            stmt = conn.statement2(sql)
            if stmt is not None:
                stmt.close()
        except Exception as err:
            failed = True
            msg = str(err)
            if needles:
                low = msg.lower()
                hit = False
                for needle in needles:
                    if needle.lower() in low:
                        hit = True
                        break
                assert hit or msg, (sql, msg)
        assert failed, sql
        return msg

    def test_qpure_parse_insert(self):
        """Parse insert statements and check error paths

        1. Exercise the statements in this case

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists db_vb")
        tdSql.execute("create database db_vb")
        tdSql.execute("create table db_vb.t (ts timestamp, v varbinary(20))")
        conn = taos.connect()
        stmt = conn.statement2("insert into db_vb.t values (?, ?)")
        stmt.bind_param(None, None, [[["2023-11-14 22:13:20.000"], [b"abc"]]])
        stmt.execute()
        stmt.close()
        tdSql.query("select v from db_vb.t")
        tdSql.checkRows(1)

        tdSql.execute("drop database if exists db_qpi")
        tdSql.execute("create database db_qpi")
        tdSql.execute("create table db_qpi.t (ts timestamp, v double)")
        tdSql.execute("create table db_qpi.vb (ts timestamp, v varbinary(20))")
        tdSql.execute("create stable db_qpi.stb (ts timestamp, v double) tags (id int)")
        conn.execute("use db_qpi")

        self._prepare_raises(conn, "import into ? values (?, ?)", ["insert", "expecting"])
        self._prepare_raises(conn, "insert foo into ? values (?, ?)", ["into", "expecting", "syntax"])
        self._prepare_raises(conn, "insert into db_qpi values (?, ?)", ["table", "exist", "."])
        stmt = conn.statement2("insert into db_qpi.t values (?, ?)")
        stmt.close()
        self._prepare_raises(conn, "insert into db_qpi . ? values (?, ?)", ["expecting", "syntax", "illegal", "table"])
        self._prepare_raises(conn, "insert into 1 values (?, ?)", ["table", "syntax", "name"])
        self._prepare_raises(conn, "insert into ? using db_qpi.no_such_stb tags(1) values (?, ?)", ["table", "exist", "name"])
        self._prepare_raises(conn, "insert into ? foo values (?, ?)", ["expecting", "(", "values"])
        self._prepare_raises(conn, "insert into ? (ts, v) using db_qpi.no_such_stb tags(1) values (?, ?)", ["table", "exist", "name"])
        self._prepare_raises(conn, "insert into ? (ts, v) file 'x.csv'", ["expecting", "values"])
        self._prepare_raises(conn, "insert into ? values (?, - 9.25)", ["expecting", "integer", "float"])
        self._prepare_raises(conn, "insert into ? values (now(x), ?)", ["expecting", ")"])
        self._prepare_raises(conn, "insert into ? values (now(7), ?)", ["invalid parameter", "now"])
        self._prepare_raises(conn, "insert into ? values (now(12), ?)", ["invalid parameter", "now"])
        self._prepare_raises(conn, "insert into ? values (now(3 4), ?)", ["expecting", ")"])
        self._prepare_raises(conn, "insert into ? values (now, ?)", None)
        self._prepare_raises(conn, "insert into ? values (now(), ?)", None)
        self._prepare_raises(conn, "insert into ? values (now(0), ?)", None)
        self._prepare_raises(conn, "insert into ? values (now(3), ?)", None)
        self._prepare_raises(conn, "insert into ? values (now(6), ?)", None)
        self._prepare_raises(conn, "insert into db_qpi.? values (now(1), ?)", None)
        self._prepare_raises(conn, "insert into ? values (today, ?)", None)
        self._prepare_raises(conn, "insert into ? values (today(), ?)", None)
        self._prepare_raises(conn, "insert into ? (ts, v) values (now(3), ?)", None)

        tdSql.execute("insert into db_qpi.t values ('2024-01-01 00:00:00.000', -2.25)")
        tdSql.execute("insert into db_qpi.t values ('2024-01-01 00:00:01.000', -3.5)")
        tdSql.execute("insert into db_qpi.t values ('2024-01-01 00:00:02.000', -4.5)")
        tdSql.execute("insert into db_qpi.t values ('2024-01-01 00:00:03.000', -5.5)")
        tdSql.execute("insert into db_qpi.t values ('2024-01-01 00:00:04.000', -6.5)")
        stmt = conn.statement2("insert into db_qpi.vb values (?, ?)")
        stmt.bind_param(None, None, [[["2024-01-01 00:00:00.000"], [b"xyz"]]])
        stmt.execute()
        stmt.close()
        stmt = conn.statement2("insert into ? using db_qpi.stb tags(1) values (?, ?)")
        stmt.bind_param(["ct1"], None, [[["2024-01-01 00:00:01.000"], [-7.5]]])
        stmt.execute()
        stmt.close()
        stmt = conn.statement2("insert into ? using db_qpi.stb tags(1) values (now(3), ?)")
        stmt.close()
        stmt = conn.statement2("insert into ? using db_qpi.stb tags(1) values (today(), ?)")
        stmt.close()

        tdSql.query("select v from db_qpi.t order by v")
        tdSql.checkRows(5)
        got = [float(tdSql.queryResult[i][0]) for i in range(tdSql.queryRows)]
        assert any(abs(x + 2.25) < 1e-6 for x in got)
        assert any(abs(x + 3.5) < 1e-6 for x in got)
        assert any(abs(x + 4.5) < 1e-6 for x in got)
        assert any(abs(x + 5.5) < 1e-6 for x in got)
        assert any(abs(x + 6.5) < 1e-6 for x in got)
        tdSql.query("select v from db_qpi.vb")
        tdSql.checkRows(1)
        tdSql.query("select v from db_qpi.ct1")
        tdSql.checkRows(1)
        assert abs(float(tdSql.queryResult[0][0]) + 7.5) < 1e-6
        conn.close()

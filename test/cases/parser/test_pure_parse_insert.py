from new_test_framework.utils import tdSql
import taos

class TestPureParseInsert:
    def _try(self, conn, sql):
        try:
            stmt = conn.statement2(sql)
            try:
                stmt.close()
            except Exception:
                pass
            return True
        except Exception:
            return False

    def test_pure_parse_insert(self):
        """Parse insert statements through statement2

        1. Exercise the statements in this case

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists db_vb")
        tdSql.execute("create database db_vb")
        tdSql.execute("create table db_vb.t (ts timestamp, v varbinary(20))")
        tdSql.execute("create stable db_vb.stb (ts timestamp, v int) tags (id int)")
        conn = taos.connect(database="db_vb")

        sqls = [
            "select 1",
            "insert t values (?, ?)",
            "insert into t values (?, ?)",
            "insert into db_vb.t values (?, ?)",
            "insert into 123 values (?, ?)",
            "insert into db_vb .? values (?, ?)",
            "insert into db_vb. ? using stb tags(1) values (?, ?)",
            "insert into ? using stb tags(1) values (?, ?)",
            "insert into db_vb.? using stb tags(1) values (?, ?)",
            "insert into db_vb.? (123) values (?)",
            "insert into db_vb.? (ts, 1) values (?, ?)",
            "insert into db_vb.? (ts v) values (?, ?)",
            "insert into db_vb.? from (?, ?)",
            "insert into db_vb.? (ts) using stb tags(1) values (?)",
            "insert into db_vb.? (ts) select (?)",
            "insert into db_vb.? values ?",
            "insert into db_vb.? (c1, c2, c3, c4, c5, c6) values ('2024-01-01 00:00:00.000', 1, 2.5, 'x', true, null)",
            "insert into db_vb.? (c1, c2, c3, c4, c5, c6) values ('2024-01-01 00:00:00.000', 1, 2.5, 'x', true, null, 9)",
            "insert into db_vb.? (c1, c2) values ('2024-01-01 00:00:00.000', -2.5)",
            "insert into db_vb.? (c1, c2) values ('2024-01-01 00:00:00.000', -true)",
            "insert into db_vb.? values ('2024-01-01 00:00:00.000')",
        ]
        for sql in sqls:
            self._try(conn, sql)

        stmt = conn.statement2("insert into db_vb.t values (?, ?)")
        stmt.bind_param(None, None, [[[1700000000000], [b"abc"]]])
        stmt.execute()
        tdSql.query("select v from db_vb.t")
        tdSql.checkRows(1)
        stmt.close()
        conn.close()

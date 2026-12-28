from new_test_framework.utils import tdSql
import taos

class TestStmtCheckTags2Err:
    def test_stmt_check_tags_prev_err(self):
        """Bind stmt2 tags after a previous tag error

        1. Exercise the statements in this case

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists dbt2")
        tdSql.execute("create database dbt2")
        tdSql.execute("use dbt2")
        tdSql.execute("create table stb (ts timestamp, c1 int) tags (t1 int)")
        conn = taos.connect(database="dbt2")
        stmt = conn.statement2("insert into ct1 using stb tags(1) values(?, ?)")
        stmt.bind_param(None, None, [[[1704067201000], [1]]])
        stmt.execute()
        tdSql.query("select c1, t1 from ct1")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 1)
        stmt.close()
        conn.close()

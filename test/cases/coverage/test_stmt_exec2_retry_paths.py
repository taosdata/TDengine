from new_test_framework.utils import tdSql
import taos


class TestStmtExec2RetryPaths:
    def test_stmt_exec2_retry_paths(self):
        """Retry stmt2 execute on recoverable paths

        1. Exercise the statements in this case

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists stmt_exec2_db")
        tdSql.execute("create database stmt_exec2_db")
        tdSql.execute("use stmt_exec2_db")
        tdSql.execute("create table stb (ts timestamp, v int) tags (tg int)")
        tdSql.execute("create table ct using stb tags (1)")
        tdSql.execute("insert into ct values ('2024-01-01 00:00:00.000', 3)")

        conn = taos.connect()
        conn.execute("use stmt_exec2_db")
        stmt = conn.statement2("insert into ct values (?, ?)")
        stmt.bind_param(None, None, [[[1704067201000], [5]]])
        stmt.execute()

        tdSql.query("select v from ct order by v")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 3)
        tdSql.checkData(1, 0, 5)

        stmt.bind_param(None, None, [[[1704067202000], [9]]])
        tdSql.execute("drop table if exists ct")
        tdSql.execute("create table ct using stb tags (2)")
        stmt.execute()

        tdSql.query("select v from ct order by v")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 9)

        stmt.bind_param(None, None, [[[1704067203000], [8]]])
        tdSql.execute("drop table if exists ct")
        failed = False
        err = ""
        try:
            stmt.execute()
        except Exception as exc:
            failed = True
            err = str(exc)
        assert failed
        assert len(err) > 0

        conn.close()
        tdSql.execute("drop database if exists stmt_exec2_db")

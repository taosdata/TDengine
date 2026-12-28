from new_test_framework.utils import tdSql
import taos

class TestBindStmtTagsValue2:
    def test_bind_stmt_tags_value2(self):
        """Bind stmt2 tag values for a child table

        1. Exercise the statements in this case

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists db_bst2")
        tdSql.execute("create database db_bst2")
        tdSql.execute("use db_bst2")
        tdSql.execute("create table stb (ts timestamp, v int) tags (name varchar(8), gid int)")
        tdSql.execute("create table jtb (ts timestamp, v int) tags (info json)")
        conn = taos.connect(database="db_bst2")

        stmt = conn.statement2("insert into ? using stb tags(?, ?) values(?, ?)")
        stmt.bind_param(["t_ok"], [["hello", 7]], [[[1704067201000], [10]]])
        stmt.execute()
        stmt.bind_param(["t_null"], [[None, 8]], [[[1704067202000], [11]]])
        stmt.execute()

        too_long = False
        try:
            stmt.bind_param(["t_long"], [["this-is-too-long", 1]], [[[1704067203000], [12]]])
            stmt.execute()
        except Exception as err:
            too_long = True
            msg = str(err).lower()
            assert "too big" in msg or "invalid" in msg or "tag" in msg
        assert too_long

        mixed = conn.statement2("insert into ? using stb tags('fixed', ?) values(?, ?)")
        mixed.bind_param(["t_mix"], [[9]], [[[1704067204000], [13]]])
        mixed.execute()

        literal = conn.statement2("insert into ? using stb tags('ab', 3) values(?, ?)")
        literal.bind_param(["t_lit"], None, [[[1704067205000], [16]]])
        literal.execute()

        plain = conn.statement2("insert into t_ok values(?, ?)")
        plain.bind_param(None, None, [[[1704067206000], [17]]])
        plain.execute()

        tdSql.query("select name, gid, v from stb where name is not null order by v")
        tdSql.checkRows(4)
        tdSql.checkData(0, 0, "hello")
        tdSql.checkData(0, 1, 7)
        tdSql.checkData(0, 2, 10)
        tdSql.checkData(1, 0, "fixed")
        tdSql.checkData(1, 1, 9)
        tdSql.checkData(1, 2, 13)
        tdSql.checkData(2, 0, "ab")
        tdSql.checkData(2, 1, 3)
        tdSql.checkData(2, 2, 16)
        tdSql.checkData(3, 0, "hello")
        tdSql.checkData(3, 1, 7)
        tdSql.checkData(3, 2, 17)

        tdSql.query("select gid, v from stb where name is null")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 8)
        tdSql.checkData(0, 1, 11)

        js = conn.statement2("insert into ? using jtb tags(?) values(?, ?)")
        js.bind_param(["j1"], [['{"a":1}']], [[[1704067207000], [14]]])
        js.execute()
        tdSql.query("select v from jtb order by v")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 14)

        json_long = False
        try:
            js.bind_param(["j2"], [["x" * 1200]], [[[1704067208000], [15]]])
            js.execute()
        except Exception as err:
            json_long = True
            msg = str(err).lower()
            assert "json" in msg or "too long" in msg or "too big" in msg or "invalid" in msg
        assert json_long
        tdSql.query("select v from jtb")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 14)

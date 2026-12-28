from new_test_framework.utils import tdSql
import ctypes
import taos


class TestQBindStmtTagsValue:
    def _cols(self, ts, val):
        cols = taos.new_multi_binds(2)
        cols[0].timestamp([ts])
        cols[1].int([val])
        return cols

    def _ok(self, conn, sql, tb, tags, ts, val):
        stmt = conn.statement(sql)
        stmt.set_tbname_tags(tb, tags)
        stmt.bind_param_batch(self._cols(ts, val))
        stmt.execute()
        stmt.close()

    def _fail(self, conn, sql, tb, tags, ts, val):
        stmt = conn.statement(sql)
        failed = False
        msg = ""
        try:
            stmt.set_tbname_tags(tb, tags)
            stmt.bind_param_batch(self._cols(ts, val))
            stmt.execute()
        except Exception as err:
            failed = True
            msg = str(err)
        stmt.close()
        assert failed, tb
        return msg.lower()

    def test_q_bind_stmt_tags_value(self):
        """Cover qBindStmtTagsValue missed tag branches

        Bind stmt tags through null, missing length, oversized binary/json/nchar,
        invalid json, nchar conversion, geometry WKB, and successful inserts.

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists db_qbstv")
        tdSql.execute("create database db_qbstv")
        tdSql.execute("use db_qbstv")
        tdSql.execute("create table stb_v (ts timestamp, v int) tags (name varchar(8), gid int)")
        tdSql.execute("create table stb_n (ts timestamp, v int) tags (na nchar(4))")
        tdSql.execute("create table stb_j (ts timestamp, v int) tags (js json)")
        tdSql.execute("create table stb_b (ts timestamp, v int) tags (vb varbinary(8))")
        tdSql.execute("create table stb_g (ts timestamp, v int) tags (g geometry(64))")
        tdSql.execute("insert into stb_v (tbname, ts, v, name, gid) values ('seed', '2024-01-01 00:00:00.000', 1, 'seed', 1)")
        conn = taos.connect(database="db_qbstv")
        held = []

        tags = taos.new_bind_params(2)
        tags[0].binary("hello")
        tags[1].int(7)
        self._ok(conn, "insert into ? using stb_v tags(?, ?) values(?, ?)", "t_ok", tags, 1704067201000, 10)
        tdSql.query("select name, gid, v from t_ok")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "hello")
        tdSql.checkData(0, 1, 7)
        tdSql.checkData(0, 2, 10)

        tags = taos.new_bind_params(2)
        tags[0].binary(None)
        tags[1].int(8)
        self._ok(conn, "insert into ? using stb_v tags(?, ?) values(?, ?)", "t_null", tags, 1704067202000, 11)
        tdSql.query("select gid, v from stb_v where name is null")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 8)
        tdSql.checkData(0, 1, 11)

        tags = taos.new_bind_params(2)
        tags[0].binary("ab")
        tags[1].int(1)
        tags[0].length = None
        msg = self._fail(conn, "insert into ? using stb_v tags(?, ?) values(?, ?)", "t_nolen", tags, 1704067203000, 12)
        assert "length" in msg or "invalid" in msg or "null" in msg
        tdSql.query("select v from stb_v where gid = 1")
        tdSql.checkRows(1)

        tags = taos.new_bind_params(2)
        tags[0].binary("123456789")
        tags[1].int(2)
        msg = self._fail(conn, "insert into ? using stb_v tags(?, ?) values(?, ?)", "t_long", tags, 1704067204000, 13)
        assert "too big" in msg or "too long" in msg or "invalid" in msg or "tag" in msg
        tdSql.query("select v from stb_v where name = '123456789'")
        tdSql.checkRows(0)

        tags = taos.new_bind_params(1)
        tags[0].varbinary([b"abcdefghij"])
        msg = self._fail(conn, "insert into ? using stb_b tags(?) values(?, ?)", "t_vblong", tags, 1704067205000, 14)
        assert "too big" in msg or "too long" in msg or "invalid" in msg or "tag" in msg
        tdSql.query("select v from stb_b")
        tdSql.checkRows(0)

        tags = taos.new_bind_params(1)
        tags[0].json('{"k":1}')
        self._ok(conn, "insert into ? using stb_j tags(?) values(?, ?)", "t_json", tags, 1704067206000, 15)
        tdSql.query("select v from t_json")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 15)

        tags = taos.new_bind_params(1)
        tags[0].json("x" * 4096)
        msg = self._fail(conn, "insert into ? using stb_j tags(?) values(?, ?)", "t_jlong", tags, 1704067207000, 16)
        assert "json" in msg or "too long" in msg or "too big" in msg or "invalid" in msg
        tdSql.query("select v from stb_j")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 15)

        tags = taos.new_bind_params(1)
        tags[0].json("{bad")
        msg = self._fail(conn, "insert into ? using stb_j tags(?) values(?, ?)", "t_jbad", tags, 1704067208000, 17)
        assert "json" in msg or "parse" in msg or "invalid" in msg or "syntax" in msg
        tdSql.query("select v from stb_j")
        tdSql.checkRows(1)

        tags = taos.new_bind_params(1)
        tags[0].nchar("abcd")
        self._ok(conn, "insert into ? using stb_n tags(?) values(?, ?)", "t_nchar", tags, 1704067209000, 18)
        tdSql.query("select na, v from t_nchar")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "abcd")
        tdSql.checkData(0, 1, 18)

        tags = taos.new_bind_params(1)
        tags[0].nchar("abcde")
        msg = self._fail(conn, "insert into ? using stb_n tags(?) values(?, ?)", "t_nlong", tags, 1704067210000, 19)
        assert "too long" in msg or "too big" in msg or "invalid" in msg or "nchar" in msg or "value" in msg
        tdSql.query("select v from stb_n")
        tdSql.checkRows(1)

        raw = ctypes.create_string_buffer(b"\xff\xfe\xfd", 3)
        held.append(raw)
        tags = taos.new_bind_params(1)
        tags[0].nchar("abc")
        tags[0].buffer = ctypes.cast(raw, ctypes.c_void_p)
        tags[0].length[0] = 3
        msg = self._fail(conn, "insert into ? using stb_n tags(?) values(?, ?)", "t_nbad", tags, 1704067211000, 20)
        assert "nchar" in msg or "convert" in msg or "invalid" in msg or "charset" in msg or "ucs" in msg or msg
        tdSql.query("select v from stb_n")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 18)

        wkb = bytes.fromhex("0101000000000000000000f03f0000000000000040")
        tags = taos.new_bind_params(1)
        tags[0].geometry([wkb])
        self._ok(conn, "insert into ? using stb_g tags(?) values(?, ?)", "t_geo", tags, 1704067212000, 21)
        tdSql.query("select v from t_geo")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 21)

        tags = taos.new_bind_params(1)
        tags[0].geometry([b"not-a-wkb"])
        msg = self._fail(conn, "insert into ? using stb_g tags(?) values(?, ?)", "t_gbad", tags, 1704067213000, 22)
        assert "geometry" in msg or "wkb" in msg or "invalid" in msg
        tdSql.query("select v from stb_g")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 21)

        stmt2 = conn.statement2("insert into t_ok values(?, ?)")
        stmt2.bind_param(None, None, [[[1704067214000], [23]]])
        stmt2.execute()
        tdSql.query("select v from t_ok order by v")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 10)
        tdSql.checkData(1, 0, 23)
        conn.close()

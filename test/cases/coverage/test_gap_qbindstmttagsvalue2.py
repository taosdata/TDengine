from new_test_framework.utils import tdSql
import taos

class TestQbindstmttagsvalue2:
    def _must_fail(self, fn, text):
        try:
            fn()
        except Exception as e:
            if text not in str(e):
                raise AssertionError("%s not in %s" % (text, e))
            return
        raise AssertionError("expected error " + text)

    def test_qbindstmttagsvalue2(self):
        """Bind stmt tag values and reject invalid tags

        1. Exercise the statements in this case

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists gbindtags")
        tdSql.execute("create database gbindtags")
        tdSql.execute("use gbindtags")
        tdSql.execute("create table stb_n (ts timestamp, v int) tags (na nchar(32))")
        tdSql.execute("create table stb_j (ts timestamp, v int) tags (js json)")
        tdSql.execute("create table stb_v (ts timestamp, v int) tags (vb varchar(16))")
        tdSql.execute("create table stb_b (ts timestamp, v int) tags (bi bool)")
        tdSql.execute("create table gst (ts timestamp, v int) tags (g geometry(128))")
        conn = taos.connect(database="gbindtags")
        wkb = bytes.fromhex("0101000000000000000000F03F0000000000000040")
        stmt = conn.statement2("insert into ? using stb_n tags(?) values(?, ?)")
        if hasattr(stmt, "get_fields"):
            stmt.get_fields()
        stmt.bind_param(["ctn"], [["n1"]], [[["2024-01-01 00:00:01.000"], [3]]])
        stmt.execute()
        tdSql.query("select v, na from gbindtags.ctn")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 3)
        tdSql.checkData(0, 1, "n1")
        stj = conn.statement2("insert into ? using stb_j tags(?) values(?, ?)")
        if hasattr(stj, "get_fields"):
            stj.get_fields()
        stj.bind_param(["ctj"], [["{\"a\":1}"]], [[["2024-01-01 00:00:02.000"], [4]]])
        stj.execute()
        tdSql.query("select v from gbindtags.ctj")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 4)
        stv = conn.statement2("insert into ? using stb_v tags(?) values(?, ?)")
        if hasattr(stv, "get_fields"):
            stv.get_fields()
        stv.bind_param(["ctv"], [["abc"]], [[["2024-01-01 00:00:03.000"], [5]]])
        stv.execute()
        tdSql.query("select v, vb from gbindtags.ctv")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 5)
        tdSql.checkData(0, 1, "abc")
        stb = conn.statement2("insert into ? using stb_b tags(?) values(?, ?)")
        if hasattr(stb, "get_fields"):
            stb.get_fields()
        stb.bind_param(["ctb"], [[1]], [[["2024-01-01 00:00:04.000"], [6]]])
        stb.execute()
        tdSql.query("select v from gbindtags.ctb")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 6)
        gst = conn.statement2("insert into ? using gst tags(?) values(?, ?)")
        if hasattr(gst, "get_fields"):
            gst.get_fields()
        gst.bind_param(["g1"], [[wkb]], [[["2024-01-01 00:00:05.000"], [7]]])
        gst.execute()
        tdSql.query("select v from gbindtags.g1")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 7)

        def empty_var():
            s = conn.statement2("insert into ? using stb_v tags(?) values(?, ?)")
            if hasattr(s, "get_fields"):
                s.get_fields()
            s.bind_param(["ct2"], [[""]], [[["2024-01-01 00:00:06.000"], [8]]])
            s.execute()

        empty_var_ok = False
        try:
            empty_var()
        except Exception as e:
            if "var tag length is null" not in str(e):
                raise AssertionError("var tag length is null not in %s" % (e,))
        else:
            empty_var_ok = True
            tdSql.query("select v, vb from gbindtags.ct2")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 8)
            tdSql.checkData(0, 1, "")
        tdSql.query("select v from gbindtags.stb_v")
        tdSql.checkRows(2 if empty_var_ok else 1)

        def long_json():
            s = conn.statement2("insert into ? using stb_j tags(?) values(?, ?)")
            if hasattr(s, "get_fields"):
                s.get_fields()
            js = "{\"k\":\"" + ("x" * 5000) + "\"}"
            s.bind_param(["ct3"], [[js]], [[["2024-01-01 00:00:07.000"], [9]]])
            s.execute()

        self._must_fail(long_json, "json string too long than 4095")
        tdSql.query("select v from gbindtags.stb_j")
        tdSql.checkRows(1)

        def bad_geo():
            s = conn.statement2("insert into ? using gst tags(?) values(?, ?)")
            if hasattr(s, "get_fields"):
                s.get_fields()
            s.bind_param(["gbad"], [["not-a-wkb"]], [[["2024-01-01 00:00:08.000"], [10]]])
            s.execute()

        try:
            bad_geo()
        except Exception as e:
            msg = str(e).lower()
            if "geometry" not in msg and "wkb" not in msg and "invalid" not in msg:
                raise AssertionError("geometry error not in %s" % (e,))
        else:
            raise AssertionError("expected invalid geometry tag")
        tdSql.query("select v from gbindtags.gst")
        tdSql.checkRows(1)

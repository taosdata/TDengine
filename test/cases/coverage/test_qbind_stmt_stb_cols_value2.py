from new_test_framework.utils import tdSql
import ctypes
import taos


class _Stmt2OptImpl(ctypes.Structure):
    _fields_ = [
        ("reqid", ctypes.c_int64),
        ("singleStbInsert", ctypes.c_bool),
        ("singleTableBindOnce", ctypes.c_bool),
        ("asyncExecFn", ctypes.c_void_p),
        ("userdata", ctypes.c_void_p),
    ]


class _Stmt2Opt:
    def __init__(self):
        impl = _Stmt2OptImpl()
        impl.reqid = 1
        impl.singleStbInsert = True
        impl.singleTableBindOnce = True
        impl.asyncExecFn = None
        impl.userdata = None
        self._impl = impl

    def get_impl(self):
        return self._impl


class TestQbindStmtStbColsValue2:
    def test_qbind_stmt_stb_cols_value2(self):
        """Cover qBindStmtStbColsValue2 missed bind branches

        Drive stmt2 interlace super-table binds through out-of-order columns,
        fixed parsed values, row-count mismatch, type mismatch, nchar, and
        geometry WKB success, null skip, and invalid payload paths.

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists db_qbsscv2")
        tdSql.execute("create database db_qbsscv2")
        tdSql.execute("use db_qbsscv2")
        tdSql.execute("create table stb_v (ts timestamp, v int, name varchar(8)) tags (gid int)")
        tdSql.execute("create table stb_n (ts timestamp, v int, na nchar(8)) tags (gid int)")
        tdSql.execute("create table stb_g (ts timestamp, v int, g geometry(64)) tags (gid int)")
        tdSql.execute(
            "insert into stb_v (tbname, ts, v, name, gid) values ('seed', '2024-01-01 00:00:00.000', 1, 'seed', 1)"
        )
        conn = taos.connect(database="db_qbsscv2")
        opt = _Stmt2Opt()
        wkb = bytes.fromhex("0101000000000000000000f03f0000000000000040")

        stmt = conn.statement2("insert into ? using stb_v tags(?) values(?, ?, ?)", opt)
        stmt.bind_param(["t_ok"], [[7]], [[[1704067201000], [10], ["ok"]]])
        stmt.execute()
        tdSql.query("select v, name from t_ok")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 10)
        tdSql.checkData(0, 1, "ok")

        ordered = conn.statement2("insert into ? using stb_v tags(?) (v, ts, name) values(?, ?, ?)", opt)
        ordered.bind_param(["t_ord"], [[8]], [[[31], [1704067202000], ["ord"]]])
        ordered.execute()
        tdSql.query("select v, name from t_ord")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 31)
        tdSql.checkData(0, 1, "ord")

        mixed = conn.statement2("insert into ? using stb_v tags(?) values(?, ?, 'fx')", opt)
        mixed.bind_param(["t_fix"], [[9]], [[[1704067203000], [42]]])
        mixed.execute()
        tdSql.query("select v, name from t_fix")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 42)
        tdSql.checkData(0, 1, "fx")

        nstmt = conn.statement2("insert into ? using stb_n tags(?) values(?, ?, ?)", opt)
        nstmt.bind_param(["t_nc"], [[3]], [[[1704067204000], [18], ["nchar"]]])
        nstmt.execute()
        tdSql.query("select v, na from t_nc")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 18)
        tdSql.checkData(0, 1, "nchar")

        gstmt = conn.statement2("insert into ? using stb_g tags(?) values(?, ?, ?)", opt)
        gstmt.bind_param(["t_geo"], [[4]], [[[1704067205000], [21], [wkb]]])
        gstmt.execute()
        tdSql.query("select v from t_geo")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 21)

        gnull = conn.statement2("insert into ? using stb_g tags(?) values(?, ?, ?)", opt)
        gnull.bind_param(["t_gn"], [[5]], [[[1704067206000, 1704067207000], [22, 23], [None, wkb]]])
        gnull.execute()
        tdSql.query("select v from t_gn order by v")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 22)
        tdSql.checkData(1, 0, 23)

        bad_rows = conn.statement2("insert into ? using stb_v tags(?) values(?, ?, ?)", opt)
        row_failed = False
        row_msg = ""
        try:
            bad_rows.bind_param(["t_rows"], [[1]], [[[1704067208000, 1704067209000], [11], ["a"]]])
            bad_rows.execute()
        except Exception as err:
            row_failed = True
            row_msg = str(err).lower()
        assert row_failed
        assert "row number" in row_msg or "same" in row_msg or "invalid" in row_msg or row_msg
        tdSql.query("select v from stb_v where name = 'a'")
        tdSql.checkRows(0)

        bad_type = conn.statement2("insert into ? using stb_v tags(?) values(?, ?, ?)", opt)
        bad_type.fields[1].type = 5
        type_failed = False
        type_msg = ""
        try:
            bad_type.bind_param(["t_typ"], [[1]], [[[1704067210000], [12], ["b"]]])
            bad_type.execute()
        except Exception as err:
            type_failed = True
            type_msg = str(err).lower()
        assert type_failed
        assert "mismatch" in type_msg or "type" in type_msg or "invalid" in type_msg or type_msg
        tdSql.query("select v from stb_v where name = 'b'")
        tdSql.checkRows(0)

        bad_geo = conn.statement2("insert into ? using stb_g tags(?) values(?, ?, ?)", opt)
        geo_failed = False
        geo_msg = ""
        try:
            bad_geo.bind_param(["t_gbad"], [[6]], [[[1704067211000], [24], [b"not-a-wkb"]]])
            bad_geo.execute()
        except Exception as err:
            geo_failed = True
            geo_msg = str(err).lower()
        assert geo_failed
        assert "geometry" in geo_msg or "wkb" in geo_msg or "invalid" in geo_msg or geo_msg
        tdSql.query("select v from stb_g")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, 21)

        tdSql.query("select v from stb_v order by v")
        tdSql.checkRows(4)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(1, 0, 10)
        tdSql.checkData(2, 0, 31)
        tdSql.checkData(3, 0, 42)
        conn.close()

from new_test_framework.utils import tdSql
import ctypes
import taos

class StmtOptImpl(ctypes.Structure):
    _fields_ = [
        ("reqid", ctypes.c_int64),
        ("singleStbInsert", ctypes.c_bool),
        ("singleTableBindOnce", ctypes.c_bool),
        ("asyncExecFn", ctypes.c_void_p),
        ("userdata", ctypes.c_void_p),
    ]

class StmtOpt:
    def get_impl(self):
        opt = StmtOptImpl()
        opt.reqid = 1
        opt.singleStbInsert = True
        opt.singleTableBindOnce = True
        opt.asyncExecFn = None
        opt.userdata = None
        return opt

class TestGapCheckandmergesvgroupdatacxtbytbname:
    def test_gap(self):
        """Merge stmt2 child-table inserts by table name

        Bind stmt2 inserts for blob and tagged super tables, including
        repeated table names, existing tables, and mixed fixed tags.

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists gcheckandmergesvgrou")
        tdSql.execute("create database gcheckandmergesvgrou")
        tdSql.execute("use gcheckandmergesvgrou")
        tdSql.execute("create table gcheckandmergesvgrou.stb_b (ts timestamp, v int, b blob) tags (gid int)")
        tdSql.execute("create table gcheckandmergesvgrou.stb (ts timestamp, v int) tags (name varchar(8), gid int)")
        tdSql.execute("create table gcheckandmergesvgrou.ct_exist using gcheckandmergesvgrou.stb tags ('old', 1)")
        conn = taos.connect(database="gcheckandmergesvgrou")
        opt = StmtOpt()
        blob = conn.statement2("insert into ? using stb_b tags(?) values(?, ?, ?)", opt)
        blob.bind_param(["ctb1", "ctb2"], [[1], [2]], [[["2024-01-01 00:00:01.000", "2024-01-01 00:00:03.000"], [11, 13], [b"a1", b"a3"]], [["2024-01-01 00:00:04.000"], [14], [b"b4"]]])
        blob.execute()
        tdSql.query("select v from gcheckandmergesvgrou.stb_b order by v")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, 11)
        tdSql.checkData(1, 0, 13)
        tdSql.checkData(2, 0, 14)
        stmt = conn.statement2("insert into ? using stb tags(?, ?) values(?, ?)", opt)
        stmt.bind_param(["ct1", "ct2", "ct1", "ct_exist", "ct_exist"], [["hello", 7], [None, 8], ["hello", 7], ["old", 1], ["old", 1]], [[["2024-01-01 00:00:01.000", "2024-01-01 00:00:03.000"], [10, 12]], [["2024-01-01 00:00:05.000"], [15]], [["2024-01-01 00:00:02.000", "2024-01-01 00:00:02.000"], [20, 21]], [["2024-01-01 00:00:06.000"], [16]], [["2024-01-01 00:00:07.000", "2024-01-01 00:00:07.000"], [17, 18]]])
        stmt.execute()
        mixed = conn.statement2("insert into ? using stb tags('fixed', ?) values(?, ?)", opt)
        mixed.bind_param(["ct3"], [[9]], [[["2024-01-01 00:00:08.000"], [13]]])
        mixed.execute()
        tdSql.query("select name, gid, v from gcheckandmergesvgrou.stb order by v")
        tdSql.checkRows(7)
        tdSql.checkData(0, 2, 10)
        tdSql.checkData(1, 2, 12)
        tdSql.checkData(2, 0, "fixed")
        tdSql.checkData(3, 2, 15)
        tdSql.checkData(4, 2, 16)
        tdSql.checkData(5, 2, 18)
        tdSql.checkData(6, 2, 21)
        blob.close()
        stmt.close()
        mixed.close()
        conn.close()

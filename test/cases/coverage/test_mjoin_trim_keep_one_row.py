from new_test_framework.utils import tdSql


class TestMjoinTrimKeepOneRow:
    def test_mjoin_trim_keep_one_row(self):
        """Keep one merge-join semi match after a partial ON filter.

        Use composite-key tables so one timestamp holds several rows.
        LEFT and RIGHT SEMI JOIN reject the first cartesian pair and keep
        a later pair. Cover varchar, nchar, binary, NULL and non-NULL
        integers, smallint, tinyint, bool, float, and timestamp columns.

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists cov_mjoin_trim")
        tdSql.execute(
            "create database cov_mjoin_trim vgroups 1 precision 'ms'"
        )
        tdSql.execute("use cov_mjoin_trim")

        cols = (
            "ts timestamp, ck int composite key, ts2 timestamp, "
            "vc varchar(16), nc nchar(16), bn binary(8), bi bigint, "
            "ubi bigint unsigned, dv double, iv int, ui int unsigned, "
            "fv float, si smallint, usi smallint unsigned, ti tinyint, "
            "uti tinyint unsigned, bv bool"
        )
        tdSql.execute(f"create table t_left ({cols})")
        tdSql.execute(f"create table t_right ({cols})")
        tdSql.execute(
            "insert into t_left values ("
            "'2024-01-01 00:00:00.000', 1, '2024-01-01 00:00:00.001', "
            "'left', 'ln', 'aa', 11, 12, 1.25, 10, 13, 1.5, 3, 4, 5, 6, "
            "true)"
        )
        tdSql.execute(
            "insert into t_right values ("
            "'2024-01-01 00:00:00.000', 1, '2024-01-01 00:00:00.002', "
            "'rf', 'rf', 'rf', 21, 22, 2.25, 1, 23, 2.5, 7, 8, 9, 10, "
            "false)"
        )
        tdSql.execute(
            "insert into t_right values ("
            "'2024-01-01 00:00:00.000', 2, NULL, NULL, NULL, NULL, "
            "NULL, NULL, NULL, 20, NULL, NULL, NULL, NULL, NULL, NULL, "
            "NULL)"
        )
        tdSql.execute(
            "insert into t_right values ("
            "'2024-01-01 00:00:00.000', 3, '2024-01-01 00:00:00.003', "
            "'rv', 'rv', 'rv', 31, 32, 3.25, 30, 33, 3.5, 17, 18, 19, 20, "
            "true)"
        )

        tdSql.query(
            "select /*+ MERGE_JOIN() */ "
            "length(a.vc), abs(a.bi), a.si + 1, "
            "a.vc, b.vc, a.nc, b.nc, a.bn, b.bn, "
            "a.ts2, b.ts2, a.bi, b.bi, a.ubi, b.ubi, a.dv, b.dv, "
            "a.iv, b.iv, a.ui, b.ui, a.fv, b.fv, "
            "a.si, b.si, a.usi, b.usi, "
            "a.ti, b.ti, a.uti, b.uti, a.bv, b.bv "
            "from t_left a left semi join t_right b "
            "on a.ts = b.ts and b.iv > a.iv"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 3, "left")
        tdSql.checkData(0, 4, None)
        tdSql.checkData(0, 5, "ln")
        tdSql.checkData(0, 6, None)
        tdSql.checkData(0, 11, 11)
        tdSql.checkData(0, 12, None)
        tdSql.checkData(0, 17, 10)
        tdSql.checkData(0, 18, 20)
        tdSql.checkData(0, 23, 3)
        tdSql.checkData(0, 24, None)
        tdSql.checkData(0, 25, 4)
        tdSql.checkData(0, 26, None)
        tdSql.checkData(0, 27, 5)
        tdSql.checkData(0, 28, None)
        tdSql.checkData(0, 29, 6)
        tdSql.checkData(0, 30, None)
        assert tdSql.getData(0, 31) in (True, 1)
        tdSql.checkData(0, 32, None)

        tdSql.execute("drop table if exists t_rval")
        tdSql.execute(f"create table t_rval ({cols})")
        tdSql.execute(
            "insert into t_rval values ("
            "'2024-01-01 00:00:00.000', 1, '2024-01-01 00:00:00.004', "
            "'x1', 'x1', 'x1', 41, 42, 4.25, 1, 43, 4.5, 27, 28, 29, 30, "
            "false)"
        )
        tdSql.execute(
            "insert into t_rval values ("
            "'2024-01-01 00:00:00.000', 2, '2024-01-01 00:00:00.005', "
            "'keep', 'kp', 'bb', 51, 52, 5.25, 20, 53, 5.5, 37, 38, 39, "
            "40, true)"
        )
        tdSql.query(
            "select /*+ MERGE_JOIN() */ "
            "length(a.vc), abs(b.si), "
            "a.vc, b.vc, a.nc, b.nc, a.bn, b.bn, "
            "a.ts2, b.ts2, a.si, b.si, a.usi, b.usi, "
            "a.ti, b.ti, a.uti, b.uti, a.bv, b.bv, b.bi, b.iv "
            "from t_left a left semi join t_rval b "
            "on a.ts = b.ts and b.iv > a.iv"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 2, "left")
        tdSql.checkData(0, 3, "keep")
        tdSql.checkData(0, 10, 3)
        tdSql.checkData(0, 11, 37)
        tdSql.checkData(0, 12, 4)
        tdSql.checkData(0, 13, 38)
        tdSql.checkData(0, 14, 5)
        tdSql.checkData(0, 15, 39)
        tdSql.checkData(0, 16, 6)
        tdSql.checkData(0, 17, 40)
        assert tdSql.getData(0, 18) in (True, 1)
        assert tdSql.getData(0, 19) in (True, 1)
        tdSql.checkData(0, 20, 51)
        tdSql.checkData(0, 21, 20)

        tdSql.execute(f"create table t_ln ({cols})")
        tdSql.execute(f"create table t_rr ({cols})")
        tdSql.execute(
            "insert into t_ln values ("
            "'2024-01-01 00:00:00.000', 1, '2024-01-01 00:00:00.006', "
            "'lf', 'lf', 'lf', 61, 62, 6.25, 1, 63, 6.5, 47, 48, 49, 50, "
            "false)"
        )
        tdSql.execute(
            "insert into t_ln values ("
            "'2024-01-01 00:00:00.000', 2, NULL, NULL, NULL, NULL, "
            "NULL, NULL, NULL, 20, NULL, NULL, NULL, NULL, NULL, NULL, "
            "NULL)"
        )
        tdSql.execute(
            "insert into t_ln values ("
            "'2024-01-01 00:00:00.000', 3, '2024-01-01 00:00:00.007', "
            "'lv', 'lv', 'lv', 71, 72, 7.25, 30, 73, 7.5, 57, 58, 59, 60, "
            "true)"
        )
        tdSql.execute(
            "insert into t_rr values ("
            "'2024-01-01 00:00:00.000', 1, '2024-01-01 00:00:00.008', "
            "'rr', 'rr', 'rr', 81, 82, 8.25, 10, 83, 8.5, 67, 68, 69, 70, "
            "true)"
        )
        tdSql.query(
            "select /*+ MERGE_JOIN() */ "
            "length(b.vc), abs(a.ti), "
            "a.vc, b.vc, a.si, b.si, a.usi, b.usi, "
            "a.ti, b.ti, a.uti, b.uti, a.bv, b.bv, a.bi, a.ts2 "
            "from t_ln a right semi join t_rr b "
            "on a.ts = b.ts and a.iv > b.iv"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 2, None)
        tdSql.checkData(0, 3, "rr")
        tdSql.checkData(0, 4, None)
        tdSql.checkData(0, 5, 67)
        tdSql.checkData(0, 6, None)
        tdSql.checkData(0, 8, None)
        tdSql.checkData(0, 10, None)
        tdSql.checkData(0, 12, None)
        tdSql.checkData(0, 14, None)
        tdSql.checkData(0, 15, None)

        tdSql.execute(f"create table t_lv ({cols})")
        tdSql.execute(
            "insert into t_lv values ("
            "'2024-01-01 00:00:00.000', 1, '2024-01-01 00:00:00.009', "
            "'y1', 'y1', 'y1', 91, 92, 9.25, 1, 93, 9.5, 77, 78, 79, 80, "
            "false)"
        )
        tdSql.execute(
            "insert into t_lv values ("
            "'2024-01-01 00:00:00.000', 2, '2024-01-01 00:00:00.010', "
            "'keep', 'kp', 'bb', 101, 102, 10.25, 20, 103, 10.5, 87, 88, "
            "89, 90, true)"
        )
        tdSql.query(
            "select /*+ MERGE_JOIN() */ "
            "length(a.vc), abs(b.ti), "
            "a.vc, b.vc, a.si, b.si, a.ti, b.ti, a.bv, b.bv, a.bi "
            "from t_lv a right semi join t_rr b "
            "on a.ts = b.ts and a.iv > b.iv"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 2, "keep")
        tdSql.checkData(0, 3, "rr")
        tdSql.checkData(0, 4, 87)
        tdSql.checkData(0, 5, 67)
        tdSql.checkData(0, 6, 89)
        tdSql.checkData(0, 7, 69)
        assert tdSql.getData(0, 8) in (True, 1)
        assert tdSql.getData(0, 9) in (True, 1)
        tdSql.checkData(0, 10, 101)

        tdSql.execute("drop database if exists cov_mjoin_trim")

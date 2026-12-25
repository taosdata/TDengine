# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License
# for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

from new_test_framework.utils import tdLog, tdSql
from taos import new_bind_params


class TestFunScalarConv:
    """conv(N, from_base, to_base) MySQL 8.0-compatible coverage."""

    def setup_class(cls):
        cls.replicaVar = 1
        tdLog.debug(f"start to execute {__file__}")

    def _prepare(self, db):
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} keep 36500")
        tdSql.execute(f"use {db}")

    def _check_scalar(self, sql, expected):
        # Allow callers to pass either a bare function expression or a full query.
        if not sql.lstrip().lower().startswith("select"):
            sql = f"select {sql}"
        tdLog.debug(f"check scalar sql: {sql}, expected: {expected}")
        tdSql.query(sql)
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, expected)

    def test_conv_constants(self):
        """Scalar: conv constants and 64-bit two's complement semantics

        1. Cover basic conversions between bases 2, 8, 10, 16 and 18.
        2. Cover negative to_base values producing signed output.
        3. Cover negative from_base and unsigned 64-bit parsing.
        4. Cover 64-bit wraparound boundaries including INT64_MIN.
        5. Cover invalid bases, fractional bases, illegal characters and NULL.
        6. Verify the result metadata type is VARCHAR.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-23 Added CONV scalar coverage from FS/TS.

        """
        samples = (
            ("conv('a',16,2)", "1010"),
            ("conv('A',16,2)", "1010"),
            ("conv('1010',2,16)", "A"),
            ("conv(255,10,16)", "FF"),
            ("conv(10,10,2)", "1010"),
            ("conv('6E',18,8)", "172"),
        )
        for sql, expected in samples:
            self._check_scalar(sql, expected)

        # Negative to_base selects signed two's-complement formatting; the
        # magnitude is rendered in base abs(to_base) with a '-' prefix.
        self._check_scalar("conv(-17,10,-18)", "-H")
        self._check_scalar("conv(17,10,-18)", "H")

        # A negative from_base parses with abs(from_base); a leading '-' in the
        # string is applied using unsigned 64-bit wraparound.
        self._check_scalar("conv('-10',-10,16)", "FFFFFFFFFFFFFFF6")
        # MySQL's unsigned string parser (my_strntoull) also accepts a leading
        # '-' even when from_base is positive, so the negative value wraps and
        # positive to_base formats the unsigned 64-bit bit pattern.
        self._check_scalar("conv('-FF',16,10)", "18446744073709551361")
        self._check_scalar("conv('FFFFFFFFFFFFFFF6',16,10)", "18446744073709551606")

        # 64-bit wrap boundaries: positive rendering of negative signed values
        # uses their unsigned two's-complement bit pattern.
        self._check_scalar("conv(18446744073709551615,10,16)", "FFFFFFFFFFFFFFFF")
        self._check_scalar("conv(-1,10,16)", "FFFFFFFFFFFFFFFF")
        self._check_scalar("conv(-2,10,16)", "FFFFFFFFFFFFFFFE")
        self._check_scalar(
            "conv(cast(-9223372036854775808 as bigint),10,16)",
            "8000000000000000",
        )

        # Invalid bases in either base position degrade the row to NULL.
        for bad in (1, 0, 37, -1, -37):
            self._check_scalar(f"conv('10',{bad},10)", None)
            self._check_scalar(f"conv('10',10,{bad})", None)

        # Illegal characters truncate the input at the first invalid digit.
        self._check_scalar("conv('11Z1',16,10)", "17")
        self._check_scalar("conv('Z11',16,10)", "0")
        self._check_scalar("conv('  +10',10,10)", "10")
        self._check_scalar(f"conv('{'1' * 64}',2,16)", "FFFFFFFFFFFFFFFF")

        # Fractional bases are truncated toward zero before range validation.
        self._check_scalar("conv('10',16.9,2)", "10000")
        self._check_scalar("conv('10',10,-2.9)", "1010")
        self._check_scalar("conv('10',1.9,2)", None)
        self._check_scalar("conv('10',37.0,2)", None)
        # Out-of-range and non-finite floating bases are rejected as NULL.
        self._check_scalar("conv('10',1e308,2)", None)
        self._check_scalar("conv('10',-1e308,2)", None)

        # Any NULL argument propagates NULL to the result.
        self._check_scalar("conv(null,10,2)", None)
        self._check_scalar("conv('10',null,2)", None)
        self._check_scalar("conv('10',10,null)", None)

        # CONV always returns a VARCHAR result regardless of argument types.
        tdSql.query("select conv(255,10,16)")
        assert tdSql.checkDataType(0, 0, "VARCHAR")

    def test_conv_numeric_types(self):
        """Scalar: conv numeric, unsigned, string and bool column types

        1. Cover signed integer columns including negative wraparound.
        2. Cover unsigned integer columns across all widths.
        3. Cover VARCHAR and NCHAR columns with truncation cases.
        4. Cover BOOL TRUE/FALSE column and literal forms.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-23 Added CONV numeric type coverage from FS/TS.

        """
        self._prepare("conv_types")

        tdSql.execute(
            "create table t_signed (ts timestamp, ti tinyint, si smallint, i int, bi bigint)"
        )
        tdSql.execute(
            "insert into t_signed values (1000,-1,-1,-1,-1)(2000,10,10,10,10)"
        )
        tdSql.query("select conv(ti,10,16), conv(si,10,16), conv(i,10,16), conv(bi,10,16) from t_signed order by ts")
        tdSql.checkRows(2)
        for col in range(4):
            tdSql.checkData(0, col, "FFFFFFFFFFFFFFFF")
            tdSql.checkData(1, col, "A")

        tdSql.execute(
            "create table t_unsigned (ts timestamp, uti tinyint unsigned, "
            "usi smallint unsigned, ui int unsigned, ubi bigint unsigned)"
        )
        tdSql.execute(
            "insert into t_unsigned values "
            "(1000,255,65535,4294967295,18446744073709551615)"
        )
        tdSql.query("select conv(uti,10,16), conv(usi,10,16), conv(ui,10,16), conv(ubi,10,16) from t_unsigned")
        tdSql.checkRows(1)
        expected_unsigned = ("FF", "FFFF", "FFFFFFFF", "FFFFFFFFFFFFFFFF")
        for col, expected in enumerate(expected_unsigned):
            tdSql.checkData(0, col, expected)

        tdSql.execute(
            "create table t_str (ts timestamp, v varchar(32), n nchar(32))"
        )
        tdSql.execute(
            "insert into t_str values (1000,'ff','FF')(2000,'1010','1010')(3000,'11Z1','Z11')"
        )
        tdSql.query("select conv(v,16,10), conv(n,16,10) from t_str order by ts")
        tdSql.checkRows(3)
        expected_str = (("255", "255"), ("4112", "4112"), ("17", "0"))
        for row, (v_expected, n_expected) in enumerate(expected_str):
            tdSql.checkData(row, 0, v_expected)
            tdSql.checkData(row, 1, n_expected)

        tdSql.execute("create table t_bool (ts timestamp, b bool)")
        tdSql.execute("insert into t_bool values (1000,true)(2000,false)")
        tdSql.query("select conv(b,10,16) from t_bool order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, "1")
        tdSql.checkData(1, 0, "0")
        self._check_scalar("conv(true,10,16)", "1")
        self._check_scalar("conv(false,10,16)", "0")

    def test_conv_float_decimal_timestamp(self):
        """Scalar: conv float, double, decimal and timestamp numeric context

        1. Cover FLOAT rounding half away from zero.
        2. Cover negative DOUBLE rounding wrapped into unsigned 64-bit output.
        3. Cover DECIMAL rounding to the nearest integer.
        4. Cover TIMESTAMP rendered as YYYYMMDDHHMMSS in UTC.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-23 Added CONV float/decimal/timestamp coverage from FS/TS.

        """
        self._prepare("conv_float")
        tdSql.execute("set timezone 'UTC'")

        tdSql.execute(
            "create table t_fp (ts timestamp, f float, d double, dec1 decimal(20,4))"
        )
        tdSql.execute(
            "insert into t_fp values ('2024-01-02 03:04:05.678', 10.5, -2.5, 15.9000)"
        )
        tdSql.query(
            "select conv(f,10,16), conv(d,10,16), conv(dec1,10,16), conv(ts,10,10) from t_fp"
        )
        tdSql.checkRows(1)
        # 10.5 -> 11 -> B in base 16.
        tdSql.checkData(0, 0, "B")
        # -2.5 -> -3 -> 0xFFFFFFFFFFFFFFFD after 64-bit wraparound.
        tdSql.checkData(0, 1, "FFFFFFFFFFFFFFFD")
        # 15.9000 -> 16 -> 10 in base 16.
        tdSql.checkData(0, 2, "10")
        # .678 rounds up to the next second, giving 20240102030406.
        tdSql.checkData(0, 3, "20240102030406")

    def test_conv_nonfinite_bases(self):
        """Scalar: conv NULL result for NaN and infinite base columns

        1. Cover NaN and +/-Inf FLOAT base values returning NULL.
        2. Cover NaN and +/-Inf DOUBLE base values returning NULL.
        3. Cover a finite row to prove the NULLs come from the special values.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-23 Added CONV non-finite base coverage from FS/TS.

        """
        self._prepare("conv_nonfinite")

        tdSql.execute("create table t_bases (ts timestamp, f float, d double)")
        statement = self.conn.statement("insert into t_bases values (?, ?, ?)")
        try:
            rows = (
                (1000, float("inf"), float("nan")),
                (2000, float("-inf"), float("inf")),
                (3000, float("nan"), float("-inf")),
                (4000, 2.0, 16.0),
            )
            for ts, fv, dv in rows:
                params = new_bind_params(3)
                params[0].timestamp(ts)
                params[1].float(fv)
                params[2].double(dv)
                statement.bind_param(params)
                statement.execute()
        finally:
            statement.close()

        tdSql.query("select conv('10',f,10), conv('10',d,10) from t_bases order by ts")
        tdSql.checkRows(4)
        for row in range(3):
            tdSql.checkData(row, 0, None)
            tdSql.checkData(row, 1, None)
        # Row 4 has finite bases: base 2 yields "10" -> 2, base 16 yields 16.
        tdSql.checkData(3, 0, "2")
        tdSql.checkData(3, 1, "16")

    def test_conv_string_and_row_indexing(self):
        """Scalar: conv multi-row constant and column argument row indexing

        1. Cover constants mixed with column arguments across multiple rows.
        2. Cover constant N with a column to_base.
        3. Cover constant bases with a column N.
        4. Cover NULL rows in N, from_base and to_base positions.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-23 Added CONV row-indexing coverage from FS/TS.

        """
        self._prepare("conv_rows")

        tdSql.execute("create table t_rows (ts timestamp, v varchar(32), b int)")
        tdSql.execute(
            "insert into t_rows values (1000,'ff',16)(2000,null,10)(3000,'11Z1',null)"
        )
        tdSql.query(
            "select conv(v,16,10), conv(v,b,16), conv(255,10,b) from t_rows order by ts"
        )
        tdSql.checkRows(3)

        # Row 1: v='ff', b=16.
        tdSql.checkData(0, 0, "255")
        tdSql.checkData(0, 1, "FF")
        tdSql.checkData(0, 2, "FF")
        # Row 2: v is NULL, so the first two columns are NULL; constant N and
        # constant from_base still work with the row's b=10.
        tdSql.checkData(1, 0, None)
        tdSql.checkData(1, 1, None)
        tdSql.checkData(1, 2, "255")
        # Row 3: b is NULL as from_base and to_base, but constant bases work.
        tdSql.checkData(2, 0, "17")
        tdSql.checkData(2, 1, None)
        tdSql.checkData(2, 2, None)

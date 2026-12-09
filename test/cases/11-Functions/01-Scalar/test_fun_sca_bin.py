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

import math


MASK64 = 0xFFFFFFFFFFFFFFFF


def bin_str(value):
    """Expected BIN output: unsigned 64-bit pattern for negative values,
    no leading zeros for non-negative values."""
    if value < 0 or value > (1 << 63) - 1:
        return format(value & MASK64, "064b")
    return format(value, "b")


def round_half_away(value):
    if value >= 0:
        return math.floor(value + 0.5)
    return math.ceil(value - 0.5)


class TestFunScalarBin:
    """bin(expr) coverage."""

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def _prepare(self, db):
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} keep 36500")
        tdSql.execute(f"use {db}")

    def _check_scalar(self, sql, expected):
        if not sql.lstrip().lower().startswith("select"):
            sql = f"select {sql}"
        tdSql.query(sql)
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, expected)

    def test_bin_constants(self):
        """Scalar: bin constants, zero and 64-bit two's complement

        1. Cover zero, single-bit and multi-bit positive constants.
        2. Cover signed boundaries and 64-bit two's complement of negatives.
        3. Cover the unsigned BIGINT upper bound as 64 one bits.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        History:
            - 2026-12-07 AI assistant Added BIN constant coverage from FS/TS.

        """
        self._prepare("bin_const")

        samples = (
            ("bin(0)", "0"),
            ("bin(1)", "1"),
            ("bin(12)", "1100"),
            ("bin(255)", "11111111"),
            ("bin(9223372036854775807)", bin_str(9223372036854775807)),
            ("bin(-1)", "1" * 64),
            ("bin(-2)", "1" * 63 + "0"),
            ("bin(cast(-2147483648 as int))", bin_str(-2147483648)),
            ("bin(cast(18446744073709551615 as bigint unsigned))", "1" * 64),
        )
        for sql, expected in samples:
            self._check_scalar(sql, expected)

    def test_bin_numeric_types(self):
        """Scalar: bin integer, bool, float, double and decimal conversions

        1. Cover integer columns of every width with negative and zero values.
        2. Cover BOOL TRUE and FALSE as 1 and 0.
        3. Cover FLOAT/DOUBLE rounding half away from zero.
        4. Cover DECIMAL rounding and values outside the BIGINT range returning NULL.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        History:
            - 2026-12-07 AI assistant Added BIN numeric coverage from FS/TS.

        """
        self._prepare("bin_types")

        tdSql.execute("create table t_signed (ts timestamp, ti tinyint, si smallint, i int, bi bigint)")
        tdSql.execute("insert into t_signed values (1000,-1,-1,-1,-1)(2000,0,0,0,0)(3000,7,7,7,7)")
        tdSql.query("select bin(ti), bin(si), bin(i), bin(bi) from t_signed order by ts")
        tdSql.checkRows(3)
        for col in range(4):
            tdSql.checkData(0, col, "1" * 64)
            tdSql.checkData(1, col, "0")
            tdSql.checkData(2, col, "111")

        tdSql.execute("create table t_bool (ts timestamp, b bool)")
        tdSql.execute("insert into t_bool values (1000,true)(2000,false)")
        self._check_scalar("select bin(true)", "1")
        self._check_scalar("select bin(false)", "0")
        tdSql.query("select bin(b) from t_bool order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, "1")
        tdSql.checkData(1, 0, "0")

        float_samples = (12.6, 2.5, -2.5, 0.4, -0.4)
        for value in float_samples:
            expected = bin_str(round_half_away(value))
            self._check_scalar(f"select bin(cast({value} as float))", expected)
            self._check_scalar(f"select bin(cast({value} as double))", expected)

        for sql in (
            "select bin(1e308)",
            "select bin(-1e308)",
            "select bin(cast(1e308 as float))",
            "select bin(cast(-1e308 as float))",
        ):
            self._check_scalar(sql, None)

        for value in (2.9, -2.9, 2.5, 0.4):
            expected = bin_str(round_half_away(value))
            self._check_scalar(f"select bin(cast({value} as decimal(5,1)))", expected)
        self._check_scalar("select bin(cast('9223372036854775808' as decimal(38,0)))", None)

    def test_bin_text_timestamp_null(self):
        """Scalar: bin VARCHAR/NCHAR/TIMESTAMP conversions and NULL propagation

        1. Cover decimal-prefix parsing, unparsable text and saturation on overflow.
        2. Cover TIMESTAMP as the MySQL +0 YYYYMMDDHHMMSS numeric context.
        3. Cover NULL constants and nullable columns row by row.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        History:
            - 2026-12-07 AI assistant Added BIN text and NULL coverage from FS/TS.

        """
        self._prepare("bin_text")

        tdSql.execute("set timezone 'UTC'")
        tdSql.execute("create table t_str (ts timestamp, vc varchar(64), nc nchar(64))")
        samples = (
            ("12", "1100"),
            (" 12 ", "1100"),
            ("12abc", "1100"),
            ("2.9", "10"),
            ("abc", "0"),
            ("", "0"),
            ("-1", "1" * 64),
            ("18446744073709551615", bin_str(9223372036854775807)),
            ("中文", "0"),
        )
        values = "".join(f"({1000 + idx},'{text}','{text}')" for idx, (text, _) in enumerate(samples))
        tdSql.execute("insert into t_str values " + values)
        tdSql.query("select bin(vc), bin(nc) from t_str order by ts")
        tdSql.checkRows(len(samples))
        for row, (_, expected) in enumerate(samples):
            tdSql.checkData(row, 0, expected)
            tdSql.checkData(row, 1, expected)

        self._check_scalar("select bin(cast('1970-01-01 00:00:00' as timestamp))", bin_str(19700101000000))
        tdSql.query("select bin(ts) from t_str limit 1")
        tdSql.checkRows(1)
        # TIMESTAMP uses the MySQL +0 context: ts=1000 (ms) is 19700101000001 UTC.
        tdSql.checkData(0, 0, bin_str(19700101000001))

        self._check_scalar("select bin(null)", None)
        self._check_scalar("select bin(cast(null as bigint))", None)
        tdSql.execute("create table t_nulls (ts timestamp, v int)")
        tdSql.execute("insert into t_nulls values (1000,12)(2000,NULL)(3000,0)(4000,-1)")
        tdSql.query("select bin(v) from t_nulls order by ts")
        tdSql.checkRows(4)
        for row, expected in enumerate(("1100", None, "0", "1" * 64)):
            tdSql.checkData(row, 0, expected)

    def test_bin_query_context_and_errors(self):
        """Scalar: bin in query clauses and translation-time validation

        1. Cover SELECT projection, WHERE filtering, ORDER BY and subqueries.
        2. Reject wrong parameter counts with 0x80002801.
        3. Reject JSON and VARBINARY arguments with 0x80002802.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        History:
            - 2026-12-07 AI assistant Added BIN query-context and error coverage from FS/TS.

        """
        self._prepare("bin_ctx")

        tdSql.execute("create table t (ts timestamp, v int)")
        tdSql.execute("insert into t values (1000,12)(2000,7)(3000,-1)")
        tdSql.query("select v, bin(v) from t order by ts")
        tdSql.checkRows(3)
        tdSql.checkData(0, 1, "1100")
        tdSql.checkData(1, 1, "111")
        tdSql.checkData(2, 1, "1" * 64)

        tdSql.query("select v from t where bin(v) = '1100'")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 12)

        tdSql.query("select bin(v) from t order by bin(v) limit 1")
        tdSql.checkRows(1)

        tdSql.query("select bin(v) from (select v from t where v > 0)")
        tdSql.checkRows(2)

        num_message = "Invalid number of parameters : bin"
        type_message = "Invalid parameter data type : bin"
        tdSql.error("select bin()", expectedErrno=0x80002801, expectErrInfo=num_message, fullMatched=False)
        tdSql.error("select bin(1, 2)", expectedErrno=0x80002801, expectErrInfo=num_message, fullMatched=False)
        tdSql.error("select bin(to_json('{}'))", expectedErrno=0x80002802, expectErrInfo=type_message, fullMatched=False)
        tdSql.error("select bin(cast('ABCD' as varbinary))", expectedErrno=0x80002802,
                    expectErrInfo=type_message, fullMatched=False)

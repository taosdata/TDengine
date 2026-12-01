# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

from new_test_framework.utils import tdLog, tdSql


# TSDB_CODE_DECIMAL_OVERFLOW is the existing arithmetic overflow error.
DIV_OVERFLOW_ERRNO = 0x013D


class TestIntegerDivide:
    def test_integer_divide_null_invalid_string(self):
        """Integer division skips string conversion for NULL rows.

        Verify NULL propagation with invalid strings and mixed column operands.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-25 Cover NULL with invalid string operands
        """
        tdSql.query("select NULL div 'invalid', 'invalid' div NULL")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(0, 1, None)
        tdSql.execute("create database if not exists div_null_string_test keep 36500")
        tdSql.execute("use div_null_string_test")
        tdSql.execute("create table vals (ts timestamp, n bigint, s varchar(20))")
        tdSql.execute("insert into vals values (1577836800000, NULL, 'invalid') "
                      "(1577836800001, 6, '2') (1577836800002, 8, NULL)")
        tdSql.query("select NULL div s, s div NULL from vals order by ts")
        for row in range(3):
            for col in range(2):
                tdSql.checkData(row, col, None)
        tdSql.query("select n div 'invalid', 'invalid' div n from vals where n is null")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(0, 1, None)
        tdSql.query("select n div s, s div n from vals where n is null or s is null order by ts")
        for row in range(2):
            for col in range(2):
                tdSql.checkData(row, col, None)
        tdSql.query("select n div s, s div n from vals order by ts")
        for row, values in enumerate(((None, None), (3, 0), (None, None))):
            for col, expected in enumerate(values):
                tdSql.checkData(row, col, expected)
        # Invalid string operands follow the existing arithmetic rules: they are
        # converted to 0, so a valid numerator divided by zero yields NULL.
        tdSql.query("select n div 'invalid' from vals where n = 6")
        tdSql.checkData(0, 0, None)
        tdSql.execute("drop database div_null_string_test")

    def test_integer_divide_zero_numerator(self):
        """Integer division with zero numerators

        Verify constant and column operands across integer, floating-point,
        decimal, mixed types, broadcasting, NULL, and zero divisors.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-25 TDengine Cover zero numerators
        """
        tdSql.query("select 0 div 2, cast(0 as double) div cast(2 as double), "
                    "cast(0 as decimal(10,1)) div cast(2 as decimal(10,1)), "
                    "cast(0 as decimal(10,1)) div cast(2 as double), "
                    "cast(0 as double) div cast(2 as decimal(10,1)), 0 div 0")
        for col, expected in enumerate((0, 0, 0, 0, 0, None)):
            tdSql.checkData(0, col, expected)
            assert tdSql.checkDataType(0, col, "BIGINT")

        tdSql.execute("create database if not exists div_zero_numerator_test keep 36500")
        tdSql.execute("use div_zero_numerator_test")
        tdSql.execute("create table vals (ts timestamp, i bigint, f double, d decimal(10,1))")
        tdSql.execute("insert into vals values (1577836800000, 0, 0, 0) "
                      "(1577836800001, NULL, NULL, NULL) (1577836800002, 2, 2, 2)")
        tdSql.query("select i div 2, f div cast(2 as double), d div cast(2 as decimal(10,1)), "
                    "d div cast(2 as double), f div cast(2 as decimal(10,1)), "
                    "0 div i, cast(0 as double) div f, cast(0 as decimal(10,1)) div d "
                    "from vals order by ts")
        for row, values in enumerate(((0, 0, 0, 0, 0, None, None, None),
                                      (None, None, None, None, None, None, None, None),
                                      (1, 1, 1, 1, 1, 0, 0, 0))):
            for col, expected in enumerate(values):
                tdSql.checkData(row, col, expected)
        tdSql.execute("drop database div_zero_numerator_test")

    def test_integer_divide(self):
        """Integer division operator

        Verify truncation, NULL propagation, precedence, column broadcasting,
        and overflow for the MySQL-compatible DIV operator.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-21 Add integer division coverage
        """
        tdLog.info("Checking constant integer division and precedence")
        # Unary minus has lower precedence than DIV in the SQL grammar, so a bare
        # "-5 div 2" is parsed as "-(5 div 2)" and gets the DOUBLE type of the
        # unary minus. Parenthesize negative literals so DIV itself receives a
        # negative operand and produces the documented BIGINT result type.
        tdSql.query("select 5 div 2, (-5) div 2, 5 div (-2), (-5) div (-2), 5.5 div 2, "
                    "7 div 2 * 2, 7 div (2 * 2), 5 div 0, NULL div 2, 2 div NULL")
        for col, expected in enumerate((2, -2, -2, 2, 2, 6, 1, None, None, None)):
            tdSql.checkData(0, col, expected)
            # "7 div 2 * 2" is parsed as "(7 div 2) * 2". The trailing
            # multiplication follows the existing arithmetic result-type rule
            # and returns DOUBLE; only the DIV sub-expression itself is BIGINT.
            expected_type = "DOUBLE" if col == 5 else "BIGINT"
            assert tdSql.checkDataType(0, col, expected_type)

        tdLog.info("Checking mixed arithmetic precedence and left associativity")
        tdSql.query("select 20 div 3 div 2, 7 div 2 + 1, 7 + 5 div 2, "
                    "7 div 2 % 2, 8 / 2 div 2, 8 div 2 / 2")
        for col, expected in enumerate((3, 4, 9, 1, 2, 2)):
            tdSql.checkData(0, col, expected)

        tdLog.info("Checking decimal and floating-point operands without pre-rounding")
        tdSql.query("select cast(5.9 as decimal(10, 1)) div cast(0.5 as double), "
                    "cast(-5.9 as decimal(10, 1)) div cast(0.4 as double), "
                    "cast(5.9 as double) div cast(0.5 as decimal(10, 1)), "
                    "cast(0.5 as double) div cast(0.1 as decimal(10, 1)), "
                    "cast(1 as decimal(10, 1)) div cast(0.4 as double), "
                    "cast(0.3 as double) div cast(0.1 as decimal(10, 1))")
        for col, expected in enumerate((11, -14, 11, 5, 2, 2)):
            tdSql.checkData(0, col, expected)
            assert tdSql.checkDataType(0, col, "BIGINT")

        tdLog.info("Checking case-insensitive keyword and existing division")
        tdSql.query("select 7 DiV 2, 5 / 2, 5 % 2, NULL div NULL")
        for col, expected in enumerate((3, 2.5, 1, None)):
            tdSql.checkData(0, col, expected)

        tdLog.info("Checking column inputs and broadcasting")
        tdSql.execute("create database if not exists div_test keep 36500")
        tdSql.execute("use div_test")
        tdSql.execute("create table div (ts timestamp, n bigint, d double)")
        tdSql.execute("insert into div values (1577836800000, 5, 2) (1577836800001, -5, 2) "
                      "(1577836800002, NULL, 0) (1577836800003, 5, NULL) "
                      "(1577836800004, NULL, 2)")
        tdSql.query("select n div d, n div 2, 10 div d from div order by ts")
        for row, values in enumerate(((2, 2, 5), (-2, -2, 5), (None, None, None),
                                      (None, 2, None), (None, None, 5))):
            for col, expected in enumerate(values):
                tdSql.checkData(row, col, expected)
        tdSql.error("select cast(-9223372036854775807 - 1 as bigint) div -1", expectedErrno=DIV_OVERFLOW_ERRNO)
        tdSql.execute("drop database div_test")

    def test_integer_divide_boundaries(self):
        """Integer division numeric boundaries

        Exercise exact decimal and integer values, floating-point boundaries,
        NULL propagation, and supertable column evaluation.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-21 Add numeric boundary coverage
        """
        tdLog.info("Checking integer and floating-point boundaries")
        tdSql.query("select cast(9223372036854775807 as bigint) div 1, "
                    "cast(-9223372036854775807 - 1 as bigint) div 1, "
                    "cast(9007199254740993 as bigint) div 1, "
                    "cast(1.9999999999999998 as double) div 1, "
                    "cast(-1.9999999999999998 as double) div 1, 1 div -0.0")
        for col, expected in enumerate((9223372036854775807, -9223372036854775808,
                                        9007199254740993, 1, -1, None)):
            tdSql.checkData(0, col, expected)
            assert tdSql.checkDataType(0, col, "BIGINT")

        tdLog.info("Checking mixed integer and floating-point precision and decimal zero")
        tdSql.query("select cast(9007199254740993 as bigint) div cast(1 as double), "
                    "cast(-9007199254740993 as bigint) div cast(1 as double), "
                    "cast(9007199254740992 as double) div cast(9007199254740993 as bigint), "
                    "cast(1e100 as double) div cast(0 as decimal(10, 1))")
        for col, expected in enumerate((9007199254740993, -9007199254740993, 0, None)):
            tdSql.checkData(0, col, expected)
            assert tdSql.checkDataType(0, col, "BIGINT")

        tdLog.info("Checking decimal precision and supertable column execution")
        tdSql.execute("create database if not exists div_boundary_test vgroups 2 keep 36500")
        tdSql.execute("use div_boundary_test")
        tdSql.execute("create stable samples (ts timestamp, n decimal(30, 1), "
                      "d decimal(10, 1), f double) tags (site int)")
        tdSql.execute("create table sample1 using samples tags (1)")
        tdSql.execute("create table sample2 using samples tags (2)")
        tdSql.execute("insert into sample1 values (1577836800000, 5.9, 0.5, 2) "
                      "(1577836800001, -5.9, 0.5, 0)")
        tdSql.execute("insert into sample2 values (1577836800002, 9007199254740993.0, 1.0, NULL) "
                      "(1577836800003, NULL, 0.0, 1)")
        tdSql.query("select n div d, n div cast(f as double), n div 1, 10 div f from samples order by ts")
        for row, values in enumerate(((11, 2, 5, 5), (-11, None, -5, None),
                                      (9007199254740993, None, 9007199254740993, None),
                                      (None, None, None, 10))):
            for col, expected in enumerate(values):
                tdSql.checkData(row, col, expected)
                assert tdSql.checkDataType(row, col, "BIGINT")

        tdLog.info("Checking overflow for floating-point and decimal operands")
        tdSql.error("select cast(9223372036854775808.0 as double) div 1", expectedErrno=DIV_OVERFLOW_ERRNO)
        tdSql.execute("insert into sample1 values (1577836800004, 9223372036854775808.0, 1.0, 1)")
        tdSql.error("select n div d from sample1 where ts = 1577836800004", expectedErrno=DIV_OVERFLOW_ERRNO)
        tdSql.execute("drop database div_boundary_test")

    def test_integer_divide_float_string_regression(self):
        """Integer division with floating-point and string operands

        Verify exact binary operands and existing string conversion with decimals.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-25 Cover floating-point and string division
        """
        tdSql.query("select cast(1 as double) div cast(0.1 as double), "
                    "cast(-1 as double) div cast(0.1 as double), "
                    "cast(1 as decimal(10,1)) div '0.1', "
                    "'1' div cast(0.5 as decimal(10,1)), "
                    "cast(1 as decimal(10,1)) div '0', "
                    "cast(9223372036854774784 as double) div cast(1 as double), "
                    "cast(9223372036854775808 as double) div cast(1.0000000000000002 as double)")
        for col, expected in enumerate((9, -9, 9, 2, None, 9223372036854774784, 9223372036854773760)):
            tdSql.checkData(0, col, expected)

        tdSql.execute("create database if not exists div_string_test keep 36500")
        tdSql.execute("use div_string_test")
        tdSql.execute("create table vals (ts timestamp, d decimal(10,1), s varchar(20), f double)")
        tdSql.execute("insert into vals values (1577836800000, 1, '0.1', 0.1) "
                      "(1577836800001, 1, '0', 0) (1577836800002, NULL, '1', NULL)")
        tdSql.query("select d div s, cast(1 as double) div f from vals order by ts")
        for row, values in enumerate(((9, 9), (None, None), (None, None))):
            for col, expected in enumerate(values):
                tdSql.checkData(row, col, expected)
        # Invalid string operands are converted to 0 under the existing
        # arithmetic rules, so every DECIMAL/non-NULL division by it returns NULL.
        tdSql.query("select d div 'invalid' from vals")
        for row in range(3):
            tdSql.checkData(row, 0, None)
        tdSql.execute("drop database div_string_test")

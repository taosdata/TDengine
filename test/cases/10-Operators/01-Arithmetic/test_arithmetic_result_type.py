# Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import datetime
from decimal import Decimal

from new_test_framework.utils import tdLog, tdSql


class TestArithmeticResultType:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def prepare_data(self, dbname, with_max=False):
        tdSql.prepare(dbname, drop=True, vgroups=1)
        tdSql.execute(f"use {dbname}")
        tdSql.execute(
            f"create table {dbname}.t_arith (ts timestamp, a bigint, u bigint unsigned, "
            f"b double, s varchar(8), tu tinyint unsigned, tsu smallint unsigned, "
            f"ui int unsigned, dec decimal(10,2), nb bigint)"
        )
        tdSql.execute(
            f"insert into {dbname}.t_arith values ('2023-11-26 10:30:45.123', "
            f"9007199254740993, 18446744073709551614, 1.5, '3', 200, 60000, 4000000000, 1.25, NULL)"
        )
        if with_max:
            tdSql.execute(
                f"create table {dbname}.t_max (ts timestamp, a bigint, u bigint unsigned, amin bigint)"
            )
            tdSql.execute(
                f"insert into {dbname}.t_max values (now(), 9223372036854775807, "
                f"18446744073709551615, -9223372036854775807)"
            )

    def test_arithmetic_result_type(self):
        """Arithmetic result type

        1. Integer +, -, *, % return BIGINT, or BIGINT UNSIGNED when an operand is unsigned
        2. Integer / keeps returning DOUBLE, character operands convert to DOUBLE
        3. Unary minus of an integer returns BIGINT
        4. Integer arithmetic keeps 64-bit precision
        5. Integer arithmetic reports an error on 64-bit overflow
        6. Modulo sign follows the dividend, modulo by zero returns NULL
        7. Arithmetic on a TIMESTAMP column is unchanged
        8. Bit operator results combine with arithmetic as ordinary 64-bit integers

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-26 Bomin Zhang Created
        """

        dbname = "arith_type_db"
        self.prepare_data(dbname)

        # 1. integer arithmetic returns a 64-bit integer
        tdSql.query("select 1+1, 1*2, 10-3, 7%3")
        for col in range(4):
            tdSql.checkDataType(0, col, "BIGINT")
        tdSql.checkData(0, 0, 2)
        tdSql.checkData(0, 1, 2)
        tdSql.checkData(0, 2, 7)
        tdSql.checkData(0, 3, 1)

        # an unsigned operand makes the result unsigned
        tdSql.query("select cast(1 as int unsigned)+1, cast(1 as tinyint unsigned)*2")
        tdSql.checkDataType(0, 0, "BIGINT UNSIGNED")
        tdSql.checkDataType(0, 1, "BIGINT UNSIGNED")
        tdSql.checkData(0, 0, 2)
        tdSql.checkData(0, 1, 2)

        # BOOL counts as an integer operand
        tdSql.query("select true+1, false*5")
        tdSql.checkDataType(0, 0, "BIGINT")
        tdSql.checkData(0, 0, 2)
        tdSql.checkData(0, 1, 0)

        # 2. integer division and character operands stay on DOUBLE
        tdSql.query("select 5/2, 7/2")
        tdSql.checkDataType(0, 0, "DOUBLE")
        tdSql.checkData(0, 0, 2.5)
        tdSql.checkData(0, 1, 3.5)

        tdSql.query("select '1'+1, '1.5'*2, 1.5+1, cast(1 as float)+1")
        for col in range(4):
            tdSql.checkDataType(0, col, "DOUBLE")
        tdSql.checkData(0, 0, 2.0)
        tdSql.checkData(0, 1, 3.0)
        tdSql.checkData(0, 2, 2.5)
        tdSql.checkData(0, 3, 2.0)

        # 3. unary minus of an integer returns BIGINT
        tdSql.query("select -cast(1 as tinyint), -cast(1 as bigint), -cast(1 as bigint unsigned)")
        for col in range(3):
            tdSql.checkDataType(0, col, "BIGINT")
        tdSql.checkData(0, 0, -1)
        tdSql.checkData(0, 1, -1)
        tdSql.checkData(0, 2, -1)

        # 4. 64-bit precision is preserved instead of rounding through DOUBLE
        tdSql.query(f"select a+0, a*1, (a+0)&1 from {dbname}.t_arith")
        tdSql.checkData(0, 0, 9007199254740993)
        tdSql.checkData(0, 1, 9007199254740993)
        tdSql.checkData(0, 2, 1)
        tdSql.query(f"select u+1 from {dbname}.t_arith")
        tdSql.checkDataType(0, 0, "BIGINT UNSIGNED")
        tdSql.checkData(0, 0, 18446744073709551615)

        # 5. 64-bit overflow reports an error instead of wrapping
        tdSql.error("select 9223372036854775807+1")
        tdSql.error("select 9223372036854775807*2")
        tdSql.error("select cast(1 as int unsigned)-2")
        tdSql.error("select cast(0 as bigint unsigned)-1")
        tdSql.error("select -cast(-9223372036854775808 as bigint)")

        # 6. modulo sign follows the dividend, modulo by zero returns NULL
        tdSql.query("select (-7)%3, 7%(-3), (-7)%(-3)")
        tdSql.checkData(0, 0, -1)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(0, 2, -1)

        tdSql.query("select 7%0")
        tdSql.checkData(0, 0, None)

        # 7. TIMESTAMP arithmetic is unchanged
        tdSql.query(f"select ts, ts+1, ts+1h, ts-1h from {dbname}.t_arith")
        tdSql.checkDataType(0, 1, "TIMESTAMP")
        tdSql.checkDataType(0, 2, "TIMESTAMP")
        ts0 = datetime.datetime(2023, 11, 26, 10, 30, 45, 123000)
        tdSql.checkData(0, 1, ts0 + datetime.timedelta(milliseconds=1))
        tdSql.checkData(0, 2, ts0 + datetime.timedelta(hours=1))
        tdSql.checkData(0, 3, ts0 - datetime.timedelta(hours=1))

        # 8. bit operator results combine with arithmetic as 64-bit integers
        tdSql.query("select ~0, (~0+0)&1, (~0-1)&1, (~0+0)>>63, ~1+1")
        tdSql.checkDataType(0, 0, "BIGINT UNSIGNED")
        tdSql.checkData(0, 0, 18446744073709551615)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(0, 2, 0)
        tdSql.checkData(0, 3, 1)
        tdSql.checkDataType(0, 4, "BIGINT UNSIGNED")
        tdSql.checkData(0, 4, 18446744073709551615)

        # column types drive the result type as well
        tdSql.query(f"select a+1, u+1, b+1, s+1 from {dbname}.t_arith")
        tdSql.checkDataType(0, 0, "BIGINT")
        tdSql.checkDataType(0, 1, "BIGINT UNSIGNED")
        tdSql.checkDataType(0, 2, "DOUBLE")
        tdSql.checkDataType(0, 3, "DOUBLE")
        tdSql.checkData(0, 2, 2.5)
        tdSql.checkData(0, 3, 4.0)

        # narrower unsigned columns are widened to BIGINT UNSIGNED as well
        tdSql.query(f"select tu+1, tsu+1, ui+1, tu+tu from {dbname}.t_arith")
        for col in range(4):
            tdSql.checkDataType(0, col, "BIGINT UNSIGNED")
        tdSql.checkData(0, 0, 201)
        tdSql.checkData(0, 1, 60001)
        tdSql.checkData(0, 2, 4000000001)
        tdSql.checkData(0, 3, 400)

        # an integer expression nested in another integer expression stays 64-bit
        tdSql.query("select cast(1 as tinyint)+1, (cast(1 as tinyint)+1)*2")
        tdSql.checkDataType(0, 0, "BIGINT")
        tdSql.checkDataType(0, 1, "BIGINT")
        tdSql.checkData(0, 0, 2)
        tdSql.checkData(0, 1, 4)

        # an explicit CAST still controls the type of the final expression
        tdSql.query("select cast(cast(1 as tinyint)+1 as double)")
        tdSql.checkDataType(0, 0, "DOUBLE")
        tdSql.checkData(0, 0, 2.0)

        # DECIMAL and FLOAT arithmetic keeps its previous type and precision
        tdSql.query(f"select dec+dec, dec*2, b+1, b*b, s*2 from {dbname}.t_arith")
        tdSql.checkData(0, 0, Decimal("2.50"))
        tdSql.checkData(0, 1, Decimal("2.50"))
        tdSql.checkDataType(0, 2, "DOUBLE")
        tdSql.checkData(0, 2, 2.5)
        tdSql.checkData(0, 3, 2.25)
        tdSql.checkData(0, 4, 6.0)

    def test_integer_arithmetic_overflow(self):
        """Integer arithmetic overflow

        1. Signed +, -, * report out of range on 64-bit overflow
        2. Unsigned +, -, * report out of range on wrap around
        3. A mixed signed / unsigned operand reports out of range when the exact result is negative
        4. Unary minus reports out of range when the negated value does not fit in a signed 64-bit integer
        5. Column values go through the same checks as constants

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-26 Bomin Zhang Created
        """

        dbname = "arith_ovf_db"
        self.prepare_data(dbname, with_max=True)

        # 1. signed overflow, both directions and every operator
        tdSql.error("select 9223372036854775807+1")
        tdSql.error("select (-9223372036854775807-1)-1")
        tdSql.error("select 9223372036854775807-(-1)")
        tdSql.error("select 9223372036854775807*2")
        tdSql.error("select (-9223372036854775807-1)*2")
        tdSql.error("select 9223372036854775807*9223372036854775807")
        # every sign quadrant of a multiplication overflow
        tdSql.error("select 9223372036854775807*(-2)")
        tdSql.error("select (-9223372036854775807)*2")
        tdSql.error("select (-4611686018427387904)*(-2)")
        tdSql.error("select 4611686018427387904*2")

        # 2. unsigned wrap around is an error instead of a silent wrap
        tdSql.error("select cast(18446744073709551615 as bigint unsigned)+1")
        tdSql.error("select cast(18446744073709551615 as bigint unsigned)*2")
        tdSql.error("select cast(0 as bigint unsigned)-1")
        tdSql.error("select cast(1 as bigint unsigned)-2")
        tdSql.error("select cast(1 as int unsigned)-2")

        # 3. the exact result of a mixed signed / unsigned operation must be
        # representable as an unsigned 64-bit integer
        tdSql.error("select cast(-5 as bigint)+cast(3 as bigint unsigned)")
        tdSql.error("select cast(-5 as bigint)-cast(3 as bigint unsigned)")
        tdSql.error("select cast(-2 as bigint)*cast(1 as bigint unsigned)")
        tdSql.error("select cast(-2 as bigint)-cast(18446744073709551614 as bigint unsigned)")

        # 4. unary minus must be applied to the mathematical value
        tdSql.error("select -cast(-9223372036854775808 as bigint)")
        tdSql.error("select -cast(18446744073709551614 as bigint unsigned)")

        # 5. column values are checked too
        tdSql.error(f"select a+1 from {dbname}.t_max")
        tdSql.error(f"select u+1 from {dbname}.t_max")
        tdSql.error(f"select a*a from {dbname}.t_max")
        tdSql.error(f"select a-(-1) from {dbname}.t_max")
        tdSql.error(f"select amin-2 from {dbname}.t_max")

    def test_integer_arithmetic_boundary(self):
        """Integer arithmetic boundary values

        1. Values exactly on the 64-bit boundary are not reported as overflow
        2. Unsigned boundary values are preserved
        3. A mixed signed / unsigned result of exactly zero is not an error
        4. INT64_MIN % -1 yields zero

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-26 Bomin Zhang Created
        """

        dbname = "arith_bound_db"
        self.prepare_data(dbname, with_max=True)

        # 1. signed boundaries
        tdSql.query("select 9223372036854775807+0, (-9223372036854775807-1)+0, 9223372036854775807*1")
        for col in range(3):
            tdSql.checkDataType(0, col, "BIGINT")
        tdSql.checkData(0, 0, 9223372036854775807)
        tdSql.checkData(0, 1, -9223372036854775808)
        tdSql.checkData(0, 2, 9223372036854775807)

        tdSql.query(f"select amin-1 from {dbname}.t_max")
        tdSql.checkDataType(0, 0, "BIGINT")
        tdSql.checkData(0, 0, -9223372036854775808)

        # both operands negative stays signed and on the boundary
        tdSql.query("select (-3)+(-4), (-3)-(-4), (-9223372036854775807-1)-(-1)")
        for col in range(3):
            tdSql.checkDataType(0, col, "BIGINT")
        tdSql.checkData(0, 0, -7)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(0, 2, -9223372036854775807)

        # 2. unsigned boundaries
        tdSql.query("select cast(18446744073709551615 as bigint unsigned)+0")
        tdSql.checkDataType(0, 0, "BIGINT UNSIGNED")
        tdSql.checkData(0, 0, 18446744073709551615)

        tdSql.query("select cast(9223372036854775808 as bigint unsigned)+0")
        tdSql.checkDataType(0, 0, "BIGINT UNSIGNED")
        tdSql.checkData(0, 0, 9223372036854775808)

        # 3. mixed signed / unsigned combinations that still fit
        tdSql.query("select cast(-1 as bigint)+cast(1 as bigint unsigned)")
        tdSql.checkDataType(0, 0, "BIGINT UNSIGNED")
        tdSql.checkData(0, 0, 0)

        tdSql.query("select cast(-1 as bigint)+cast(18446744073709551615 as bigint unsigned)")
        tdSql.checkDataType(0, 0, "BIGINT UNSIGNED")
        tdSql.checkData(0, 0, 18446744073709551614)

        tdSql.query("select cast(5 as bigint)-cast(3 as bigint unsigned)")
        tdSql.checkDataType(0, 0, "BIGINT UNSIGNED")
        tdSql.checkData(0, 0, 2)

        tdSql.query("select cast(-1 as bigint)*cast(0 as bigint unsigned)")
        tdSql.checkDataType(0, 0, "BIGINT UNSIGNED")
        tdSql.checkData(0, 0, 0)

        # 4. INT64_MIN % -1 is the only signed remainder that overflows
        tdSql.query("select (-9223372036854775808)%(-1)")
        tdSql.checkDataType(0, 0, "BIGINT")
        tdSql.checkData(0, 0, 0)

    def test_integer_arithmetic_null_and_zero_divisor(self):
        """Integer arithmetic NULL and zero divisor

        1. A zero divisor yields NULL for %, never a division by zero fault
        2. Integer division by zero yields NULL
        3. A NULL operand yields NULL and keeps the operand type
        4. % result type and sign follow the dividend

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-26 Bomin Zhang Created
        """

        dbname = "arith_null_db"
        self.prepare_data(dbname)

        # 1. a zero divisor yields NULL for signed and unsigned remainders
        tdSql.query(
            "select 7%0, cast(7 as bigint unsigned)%cast(0 as bigint unsigned), "
            "cast(7 as tinyint unsigned)%cast(0 as tinyint unsigned)"
        )
        tdSql.checkDataType(0, 0, "BIGINT")
        tdSql.checkDataType(0, 1, "BIGINT UNSIGNED")
        tdSql.checkDataType(0, 2, "BIGINT UNSIGNED")
        for col in range(3):
            tdSql.checkData(0, col, None)

        # 2. integer division by zero yields NULL as well
        tdSql.query("select 1/0, cast(0 as bigint unsigned)/cast(0 as bigint unsigned)")
        for col in range(2):
            tdSql.checkDataType(0, col, "DOUBLE")
            tdSql.checkData(0, col, None)

        # 3. a NULL constant keeps the previous DOUBLE result type
        tdSql.query("select null+1, 1+null, null*2, null%2")
        for col in range(4):
            tdSql.checkDataType(0, col, "DOUBLE")
            tdSql.checkData(0, col, None)

        # a NULL column value keeps the integer result type
        tdSql.query(f"select nb+1, nb*2, nb%2, -nb from {dbname}.t_arith")
        for col in range(4):
            tdSql.checkDataType(0, col, "BIGINT")
            tdSql.checkData(0, col, None)

        # 4. % keeps the sign of the dividend even with an unsigned divisor
        tdSql.query(
            "select cast(-5 as bigint)%cast(3 as bigint unsigned), "
            "cast(5 as bigint)%cast(3 as bigint unsigned)"
        )
        tdSql.checkDataType(0, 0, "BIGINT")
        tdSql.checkDataType(0, 1, "BIGINT")
        tdSql.checkData(0, 0, -2)
        tdSql.checkData(0, 1, 2)

        tdSql.query(
            "select cast(5 as bigint unsigned)%cast(-3 as bigint), "
            "cast(18446744073709551615 as bigint unsigned)%cast(-3 as bigint)"
        )
        tdSql.checkDataType(0, 0, "BIGINT UNSIGNED")
        tdSql.checkDataType(0, 1, "BIGINT UNSIGNED")
        tdSql.checkData(0, 0, 2)
        tdSql.checkData(0, 1, 0)

    def test_integer_arithmetic_clauses(self):
        """Integer arithmetic in query clauses

        1. Arithmetic expressions work in WHERE, GROUP BY, HAVING and ORDER BY
        2. Aggregate expressions keep the integer result type
        3. An expression result is usable as a sort key in both directions

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-26 Bomin Zhang Created
        """

        dbname = "arith_clause_db"
        self.prepare_data(dbname)
        tdSql.execute(f"create table {dbname}.t_rows (ts timestamp, a bigint, u bigint unsigned, f double)")
        for i in range(5):
            tdSql.execute(f"insert into {dbname}.t_rows values (now()+{i}s, {i}, {i}, {i}.5)")

        # 2. aggregate expressions keep the integer result type
        tdSql.query(f"select count(*)+1, sum(a)/2, min(a)+1, max(a)-1 from {dbname}.t_rows")
        tdSql.checkDataType(0, 0, "BIGINT")
        tdSql.checkDataType(0, 1, "DOUBLE")
        tdSql.checkDataType(0, 2, "BIGINT")
        tdSql.checkDataType(0, 3, "BIGINT")
        tdSql.checkData(0, 0, 6)
        tdSql.checkData(0, 1, 5.0)
        tdSql.checkData(0, 2, 1)
        tdSql.checkData(0, 3, 3)

        # 1. WHERE
        tdSql.query(f"select a+1 from {dbname}.t_rows where a+1 > 2 order by a+1 desc")
        tdSql.checkRows(3)
        tdSql.checkDataType(0, 0, "BIGINT")
        tdSql.checkData(0, 0, 5)
        tdSql.checkData(2, 0, 3)

        # 1. GROUP BY with the same expression in the select list
        tdSql.query(f"select a+1 as k, count(*) from {dbname}.t_rows group by a+1 order by k")
        tdSql.checkRows(5)
        tdSql.checkDataType(0, 0, "BIGINT")
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(4, 0, 5)

        # 1. HAVING with an integer expression
        tdSql.query(
            f"select a+1 as k, count(*) from {dbname}.t_rows group by a+1 "
            f"having count(*)+1 > 1 order by k"
        )
        tdSql.checkRows(5)

        # 3. an expression result works as a sort key in both directions
        tdSql.query(f"select f*2 from {dbname}.t_rows order by ts desc")
        tdSql.checkDataType(0, 0, "DOUBLE")
        tdSql.checkData(0, 0, 9.0)
        tdSql.checkData(4, 0, 1.0)

        tdSql.query(f"select u+0 from {dbname}.t_rows order by u+0")
        tdSql.checkDataType(0, 0, "BIGINT UNSIGNED")
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(4, 0, 4)

    def test_integer_arithmetic_columns(self):
        """Integer arithmetic over mixed column types

        1. Signed and unsigned columns combine into BIGINT UNSIGNED
        2. A negative signed column with an unsigned column reports overflow
        3. Unsigned column subtraction is checked against underflow

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-26 Bomin Zhang Created
        """

        dbname = "arith_col_db"
        self.prepare_data(dbname)
        tdSql.execute(
            f"create table {dbname}.t_mix (ts timestamp, s bigint, u int unsigned, amin bigint)"
        )
        tdSql.execute(f"insert into {dbname}.t_mix values (now(), -3, 1, -1)")
        tdSql.execute(f"insert into {dbname}.t_mix values (now()+1s, 3, 4000000000, 1)")

        # 1. a signed column and an unsigned column make the result unsigned
        tdSql.query(f"select u+0, u+s, u-s from {dbname}.t_mix where s > 0")
        for col in range(3):
            tdSql.checkDataType(0, col, "BIGINT UNSIGNED")
        tdSql.checkData(0, 0, 4000000000)
        tdSql.checkData(0, 1, 4000000003)
        tdSql.checkData(0, 2, 3999999997)

        # 2. a negative signed column makes the exact result negative, which cannot
        # be represented by the unsigned result type
        tdSql.error(f"select u+s from {dbname}.t_mix where s < 0")
        tdSql.error(f"select s+u from {dbname}.t_mix where s < 0")
        tdSql.error(f"select s*u from {dbname}.t_mix where s < 0")

        # 3. unsigned underflow on a column is reported, not wrapped
        tdSql.query(f"select u-4000000000 from {dbname}.t_mix where s > 0")
        tdSql.checkDataType(0, 0, "BIGINT UNSIGNED")
        tdSql.checkData(0, 0, 0)
        tdSql.error(f"select u-4000000001 from {dbname}.t_mix where s > 0")


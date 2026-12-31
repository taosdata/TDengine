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
# FITNESS FOR A PARTICULAR PURPOSE.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import os
import platform
import tempfile

import pytest

from new_test_framework.utils import tdLog, tdSql


class TestBitwiseOperators:
    """MySQL style bit operators: &, |, ^, <<, >> and ~.

    Numeric operands are evaluated as unsigned 64-bit values and the result type
    is BIGINT UNSIGNED; VARBINARY/BLOB operands are evaluated byte by byte and
    the result type is VARBINARY.
    """

    UINT64_MAX = 18446744073709551615

    def setup_class(cls):
        cls.replicaVar = 1
        tdLog.debug(f"start to execute {__file__}")

    def checkScalar(self, sql, expected, tolerance=0.0):
        tdSql.query(sql)
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, expected, tolerance=tolerance)

    # ------------------------------------------------------------------ >>
    def test_bitwise_right_shift(self):
        """Right shift operator >>

        1. Logical right shift on unsigned 64-bit values
        2. Shift count 0, 62, 63, 64, 65, 1000 and negative counts
        3. Negative operand is reinterpreted as two's complement

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-24 Bomin Zhang Created

        """
        cases = [
            ("select 4 >> 2", 1),
            ("select 127 >> 3", 15),
            ("select 7 >> 0", 7),
            ("select 1 >> 62", 0),
            ("select 1 >> 63", 0),
            ("select 18446744073709551615 >> 63", 1),
            ("select 18446744073709551615 >> 32", 4294967295),
            ("select 1 >> 64", 0),
            ("select 1 >> 65", 0),
            ("select 1 >> 1000", 0),
            ("select 8 >> -1", 0),
            ("select 8 >> -64", 0),
            ("select -1 >> 1", 9223372036854775807),
            ("select -8 >> 2", 4611686018427387902),
        ]
        for sql, expected in cases:
            self.checkScalar(sql, expected)

    # ------------------------------------------------------------------ <<
    def test_bitwise_left_shift(self):
        """Left shift operator <<

        1. Bits shifted out of bit 63 are dropped silently
        2. Shift count equal to or larger than 64 and negative counts return 0
        3. 1 << 63 is interpreted as an unsigned value

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-24 Bomin Zhang Created

        """
        cases = [
            ("select 1 << 2", 4),
            ("select 128 << 2", 512),
            ("select 7 << 0", 7),
            ("select 1 << 62", 4611686018427387904),
            ("select 1 << 63", 9223372036854775808),
            ("select 1 << 64", 0),
            ("select 2 << 63", 0),
            ("select 18446744073709551615 << 1", 18446744073709551614),
            ("select 1 << -1", 0),
            ("select 1 << -64", 0),
            ("select -1 << 1", 18446744073709551614),
            ("select -2 << 2", 18446744073709551608),
        ]
        for sql, expected in cases:
            self.checkScalar(sql, expected)

    # ------------------------------------------------------------------- ~
    def test_bitwise_not(self):
        """Bitwise NOT operator ~

        1. Unary prefix operator, equals 2^64-1-a on the unsigned bit pattern
        2. Nested forms ~~a and ~~~a
        3. Mixing with binary bit operators

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-24 Bomin Zhang Created

        """
        cases = [
            ("select ~0", self.UINT64_MAX),
            ("select ~5", 18446744073709551610),
            ("select ~-1", 0),
            ("select ~-2", 1),
            ("select ~~5", 5),
            ("select ~~~5", 18446744073709551610),
            ("select ~1 & 15", 14),
            ("select 5 & ~1", 4),
            ("select ~1 << 1", 18446744073709551612),
            ("select ~(1 << 1)", 18446744073709551613),
            ("select ~1 ^ 2", 18446744073709551612),
            ("select ~1 & 1", 0),
        ]
        for sql, expected in cases:
            self.checkScalar(sql, expected)

    # ------------------------------------------------------------------- ^
    def test_bitwise_xor(self):
        """Bitwise XOR operator ^

        1. Same bits give 0, different bits give 1
        2. Negative operands follow the two's complement bit pattern
        3. Left associativity

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-24 Bomin Zhang Created

        """
        cases = [
            ("select 1 ^ 1", 0),
            ("select 1 ^ 0", 1),
            ("select 11 ^ 3", 8),
            ("select -1 ^ 0", self.UINT64_MAX),
            ("select -1 ^ -1", 0),
            ("select 18446744073709551615 ^ 1", 18446744073709551614),
            ("select 1 ^ 2 ^ 3", 0),
        ]
        for sql, expected in cases:
            self.checkScalar(sql, expected)

    # ------------------------------------------------------------- precedence
    def test_bitwise_precedence(self):
        """Operator precedence and associativity

        1. ~ / unary - bind tighter than ^, ^ binds tighter than * /
        2. << and >> bind lower than + - and higher than &
        3. & binds higher than |
        4. Comparison and logic operators bind lower than all bit operators

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-24 Bomin Zhang Created

        """
        cases = [
            ("select 2 ^ 3 * 2", 2),
            ("select 2 ^ 6", 4),
            ("select 2 ^ (3 * 2)", 4),
            ("select ~2 & 3", 1),
            ("select ~(2 & 3)", 18446744073709551613),
            ("select 1 << 2 + 1", 8),
            ("select 1 << 3 - 1", 4),
            ("select 1 << 2 & 12", 4),
            ("select 1 | 2 & 4", 1),
            ("select 1 ^ 3 & 2", 2),
            ("select 1 ^ (3 & 2)", 3),
            ("select (1 | 2) & 4", 0),
            ("select (1 ^ 3) & 2", 2),
            ("select 1 >> 1 >> 1", 0),
            ("select -1 ^ 1", 18446744073709551614),
            ("select -1 ^ 2", 18446744073709551613),
            ("select -2 ^ 1", 18446744073709551615),
        ]
        for sql, expected in cases:
            self.checkScalar(sql, expected)

        # comparison binds lower than bit operators
        self.checkScalar("select 1 & 1 = 1", True)
        self.checkScalar("select 11 ^ 3 = 8", True)
        self.checkScalar("select ~0 = 18446744073709551615", True)
        # regression: in earlier versions & and | bound looser than comparison
        self.checkScalar("select 5 & 3 = 1", True)
        self.checkScalar("select 5 & 2 = 2", False)
        self.checkScalar("select 1 | 2 = 3", True)
        self.checkScalar("select 1 = 1 & 1", True)
        self.checkScalar("select case when 11 ^ 3 = 8 then 'eq' else 'ne' end", "eq")
        self.checkScalar("select concat(cast(1 << 2 as varchar(8)), '-', cast(5 & ~1 as varchar(8)))", "4-4")

    # ------------------------------------------------------------- conversion
    def test_bitwise_implicit_conversion(self):
        """Implicit type conversion

        1. Signed/unsigned integers, BOOL, TIMESTAMP and float operands
        2. VARCHAR/NCHAR values are parsed as numbers
        3. Non numeric strings are converted to 0 without warning

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-24 Bomin Zhang Created

        """
        cases = [
            ("select cast(-1 as tinyint) >> 1", 9223372036854775807),
            ("select cast(18446744073709551615 as bigint unsigned) >> 1", 9223372036854775807),
            ("select true << 1", 2),
            ("select false | 5", 5),
            ("select ~false", self.UINT64_MAX),
            ("select 1.9 << 1", 4),
            ("select -1.9 >> 1", 9223372036854775807),
            ("select ~1.9", 18446744073709551613),
            ("select ~-1.9", 1),
            ("select 1.5 << 0", 2),
            ("select 2.5 << 0", 3),
            ("select -2.5 >> 1", 9223372036854775806),
            ("select 0.5 << 0", 1),
            ("select 1e30 << 0", 9223372036854775807),
            ("select 1e30 << 1", 18446744073709551614),
            ("select cast('nan' as double) << 1", 0),
            ("select cast(1.9 as decimal(10,1)) << 0", 2),
            ("select cast(2.5 as decimal(10,1)) << 0", 3),
            ("select cast(-1.5 as decimal(10,1)) >> 1", 9223372036854775807),
            ("select cast(128.7 as decimal(10,2)) << 2", 516),
            ("select cast(1.9 as decimal(10,1)) ^ cast(2.1 as decimal(10,1))", 0),
            ("select 8 >> cast(1.9 as decimal(10,1))", 2),
            ("select 1 << cast(2.5 as decimal(10,1))", 8),
            ("select 8 >> cast(64.4 as decimal(10,1))", 0),
            ("select '128' << 2", 512),
            ("select '128abc' << 2", 512),
            ("select '1.9' << 1", 2),
            ("select '1e3' ^ 0", 1),
            ("select '18446744073709551615' ^ 0", self.UINT64_MAX),
            ("select '9223372036854775808' >> 0", 9223372036854775808),
            ("select '-1' >> 1", 9223372036854775807),
            ("select 'abc' ^ 1", 1),
            ("select '' | 0", 0),
            ("select cast('64' as nchar(4)) >> 1", 32),
            ("select ~'128'", 18446744073709551487),
            ("select ~'128abc'", 18446744073709551487),
            ("select ~'abc'", self.UINT64_MAX),
            ("select ~''", self.UINT64_MAX),
        ]
        for sql, expected in cases:
            self.checkScalar(sql, expected)

        # All bit operators return BIGINT UNSIGNED, including the legacy & and |.
        tdSql.query("select 1 & 1, 1 | 1, 1 ^ 0, ~1, 1 << 1, 1 >> 1")
        tdSql.checkRows(1)
        for col in range(6):
            tdSql.checkDataType(0, col, "BIGINT UNSIGNED")

    # ------------------------------------------------------------------ NULL
    def test_bitwise_null(self):
        """NULL propagation

        1. Any NULL operand makes the result NULL
        2. NULL is not treated as 0

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-24 Bomin Zhang Created

        """
        cases = [
            "select null >> 4",
            "select 4 << null",
            "select null ^ null",
            "select ~null",
            "select 1 >> null",
            "select 1 << null",
            "select 1 ^ null",
        ]
        for sql in cases:
            self.checkScalar(sql, None)

    # ---------------------------------------------------------------- tables
    def test_bitwise_timestamp(self):
        """TIMESTAMP operands follow the MySQL conversion

        1. TIMESTAMP becomes YYYYMMDDHHMMSS in the connection time zone
        2. The sub-second part is dropped for ms/us/ns databases
        3. CAST(ts AS BIGINT) still returns the epoch value

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-26 Bomin Zhang Created

        """
        # The expectation is derived from to_iso8601(), which prints the same
        # local calendar fields, so the checks hold in any connection time zone.
        def expected_ymdhms(iso):
            assert len(iso) > 19 and iso[4] == "-" and iso[10] == "T", iso
            return int(iso[0:4] + iso[5:7] + iso[8:10] + iso[11:13] + iso[14:16] + iso[17:19])

        for precision in ("ms", "us", "ns"):
            db = f"bit_op_ts_{precision}"
            tdSql.execute(f"drop database if exists {db}")
            tdSql.execute(f"create database {db} precision '{precision}'")
            tdSql.execute(f"use {db}")
            tdSql.execute("create table t_ts (ts timestamp, v int)")
            tdSql.execute(
                "insert into t_ts values "
                "('2023-11-26 10:30:45.123', 1) "
                "('2023-11-26 10:30:45.999', 2) "
                "('2023-11-27 10:30:45.123', 3)"
            )

            tdSql.query(
                "select to_iso8601(ts), ts >> 0, cast(ts as bigint), ts & 255 "
                "from t_ts order by ts"
            )
            tdSql.checkRows(3)

            for row in range(3):
                iso = tdSql.queryResult[row][0]
                got = tdSql.queryResult[row][1]
                epoch = tdSql.queryResult[row][2]
                low = tdSql.queryResult[row][3]
                expected = expected_ymdhms(iso)

                assert got == expected, f"{precision} row {row}: {got} != {expected} (iso: {iso})"
                assert epoch != got, "CAST(ts AS BIGINT) must stay the epoch value"
                # The lowest 8 bits come from the YYYYMMDDHHMMSS integer.
                assert low == expected & 255, f"{precision} row {row}: {low} != {expected & 255}"

            # Rows 1 and 2 share the same second, so the sub-second part is
            # dropped and both produce the same integer.
            assert tdSql.queryResult[0][1] == tdSql.queryResult[1][1], "sub-second must be dropped"
            # One day later adds exactly 10^6 to YYYYMMDDHHMMSS.
            assert tdSql.queryResult[2][1] - tdSql.queryResult[0][1] == 1000000

    def test_bitwise_column(self):
        """Bit operators on columns and in SQL clauses

        1. Constant folding and column evaluation agree
        2. Projection, WHERE, GROUP BY, ORDER BY and CASE WHEN
        3. BIGINT UNSIGNED result value is kept as unsigned

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-24 Bomin Zhang Created

        """
        db = "bit_op_db"
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db}")
        tdSql.execute(f"use {db}")
        tdSql.execute(
            "create table t_bit (ts timestamp, a bigint, u bigint unsigned, f double, s varchar(32))"
        )
        tdSql.execute(
            "insert into t_bit values "
            "(now,              0, 0,                    0.0,  '0')      "
            "(now + 1s,         1, 1,                    1.9,  '128')    "
            "(now + 2s,        -1, 9223372036854775807,  10.9, '128abc') "
            "(now + 3s, 9223372036854775807, 18446744073709551615, 2.5, 'abc')"
        )
        tdSql.execute(
            "create table t_shift (ts timestamp, a bigint, n bigint)"
        )
        tdSql.execute(
            "insert into t_shift values "
            "(now,               8,   0) "
            "(now + 1s,         8,  63) "
            "(now + 2s,         8,  64) "
            "(now + 3s,         8,  -1) "
            "(now + 4s,        -1,   1) "
            "(now + 5s,        -1,  63) "
            "(now + 6s,         1,   1) "
            "(now + 7s,         1,  63) "
            "(now + 8s,         1,  64)"
        )

        tdSql.query("select a >> 1 from t_bit order by ts")
        tdSql.checkRows(4)
        for row, expected in enumerate([0, 0, 9223372036854775807, 4611686018427387903]):
            tdSql.checkData(row, 0, expected)

        tdSql.query("select u >> 1 from t_bit order by ts")
        tdSql.checkRows(4)
        for row, expected in enumerate([0, 0, 4611686018427387903, 9223372036854775807]):
            tdSql.checkData(row, 0, expected)

        tdSql.query("select a >> 63 from t_bit order by ts")
        tdSql.checkRows(4)
        for row, expected in enumerate([0, 0, 1, 0]):
            tdSql.checkData(row, 0, expected)

        tdSql.query("select ~a from t_bit order by ts")
        tdSql.checkRows(4)
        for row, expected in enumerate(
            [self.UINT64_MAX, 18446744073709551614, 0, 9223372036854775808]
        ):
            tdSql.checkData(row, 0, expected)

        tdSql.query("select ~u from t_bit order by ts")
        tdSql.checkRows(4)
        for row, expected in enumerate(
            [self.UINT64_MAX, 18446744073709551614, 9223372036854775808, 0]
        ):
            tdSql.checkData(row, 0, expected)

        tdSql.query("select a << 1 from t_bit order by ts")
        tdSql.checkRows(4)
        for row, expected in enumerate(
            [0, 2, 18446744073709551614, 18446744073709551614]
        ):
            tdSql.checkData(row, 0, expected)

        # left shift on (a, n) pairs
        tdSql.query("select a << n from t_shift order by ts")
        tdSql.checkRows(9)
        for row, expected in enumerate(
            [8, 0, 0, 0, 18446744073709551614, 9223372036854775808, 2,
             9223372036854775808, 0]
        ):
            tdSql.checkData(row, 0, expected)

        # right shift on (a, n) pairs, n < 0 or n >= 64 gives 0
        tdSql.query("select a >> n from t_shift order by ts")
        tdSql.checkRows(9)
        for row, expected in enumerate([8, 0, 0, 0, 9223372036854775807, 1, 0, 0, 0]):
            tdSql.checkData(row, 0, expected)

        # constant folding gives the same value as the column expression
        tdSql.query("select a ^ 1 from t_bit where a = 1")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 0)

        # float column follows the same conversion as & and |
        tdSql.query("select f >> 1, (f & -1) >> 1 from t_bit order by ts")
        tdSql.checkRows(4)
        for row in range(4):
            tdSql.checkData(row, 0, tdSql.queryResult[row][1])

        # projection alias, WHERE, GROUP BY, ORDER BY and CASE WHEN
        tdSql.query("select u >> 4 as h, count(*) from t_bit group by h order by h")
        tdSql.checkRows(3)

        tdSql.query("select count(*) from t_bit where (a & 1) = 1")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 3)

        tdSql.query("select count(*) from t_bit where a >> 1 = 0")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 2)

        tdSql.query(
            "select case when (u >> 62) > 0 then 'high' else 'low' end from t_bit order by ts"
        )
        tdSql.checkRows(4)

        tdSql.query("select (u >> 1) ^ (a & 255) from t_bit where u = 18446744073709551615")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 9223372036854775552)

    # ---------------------------------------------------------------- errors
    def test_bitwise_syntax_error(self):
        """Syntax errors

        1. Missing operand at EOF gives TSDB_CODE_PAR_INCOMPLETE_SQL (0x2601)
        2. Missing operand in the middle or before ';' gives 0x2600
        3. Split '< <' and '> >' are not shift operators

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-24 Bomin Zhang Created

        """
        for sql in ["select 1 >>", "select ~", "select 1 ^", "select 1 <<"]:
            tdSql.error(sql, expectedErrno=0x2601)

        for sql in [
            "select 1 >>;",
            "select ~;",
            "select 1 ^;",
            "select << 1",
            "select >> 1",
            "select 1 ~ 2",
            "select 1 < < 2",
            "select 1 > > 2",
        ]:
            tdSql.error(sql, expectedErrno=0x2600)

        # the session is still usable after the errors
        self.checkScalar("select 1 >> 1", 0)

    # ------------------------------------------------------------ type errors
    def test_bitwise_invalid_type(self):
        """Type errors and unsupported operand types

        1. DECIMAL operands are converted with rounding, like MySQL
        2. GEOMETRY operands are rejected with 0x0200
        3. A binary string mixed with a non-binary operand is rejected with 0x0200
        4. JSON scalar is converted, JSON object is rejected

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-24 Bomin Zhang Created
            - 2026-11-26 Bomin Zhang DECIMAL operands follow the MySQL conversion

        """
        db = "bit_op_type_db"
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db}")
        tdSql.execute(f"use {db}")
        tdSql.execute(
            "create table t_bit (ts timestamp, a bigint, d decimal(10,2), vb varbinary(16), b blob)"
        )
        tdSql.execute("insert into t_bit values (now, 5, 5.5, 'abc', 'abc')")
        tdSql.execute("create table t_geo (ts timestamp, g geometry(64))")
        tdSql.execute("insert into t_geo values (now, 'POINT(1.0 2.0)')")
        # JSON is only allowed for tags, so the JSON cases use a super table.
        tdSql.execute("create stable st_json (ts timestamp, v int) tags (j json)")
        tdSql.execute('create table ct_json using st_json tags (\'{"a":5}\')')
        tdSql.execute("insert into ct_json values (now, 1)")

        # DECIMAL is converted with rounding, like MySQL: 5.5 becomes 6
        self.checkScalar("select d ^ 1 from t_bit", 7)
        self.checkScalar("select d << 1 from t_bit", 12)
        self.checkScalar("select d >> 1 from t_bit", 3)
        self.checkScalar("select ~d from t_bit", 18446744073709551609)

        # GEOMETRY is not supported by any bit operator.
        tdSql.error("select g >> 1 from t_geo", expectedErrno=0x0200)
        tdSql.error("select g ^ 1 from t_geo", expectedErrno=0x0200)
        tdSql.error("select g & 1 from t_geo", expectedErrno=0x0200)
        tdSql.error("select ~g from t_geo", expectedErrno=0x0200)

        # For &, | and ^ a binary string cannot be mixed with a non-binary operand.
        tdSql.error("select vb ^ 1 from t_bit", expectedErrno=0x0200)
        tdSql.error("select vb & 1 from t_bit", expectedErrno=0x0200)
        tdSql.error("select b & 1 from t_bit", expectedErrno=0x0200)

        # JSON scalar (j->'a') participates in the operation
        self.checkScalar("select (j->'a') ^ 0 from st_json", 5)
        self.checkScalar("select (j->'a') >> 0 from st_json", 5)
        self.checkScalar("select (j->'a') ^ 1 from st_json", 4)
        self.checkScalar("select ~(j->'a') from st_json", 18446744073709551610)

        # JSON object is rejected
        tdSql.error("select j ^ 1 from st_json", expectedErrno=0x072D)
        tdSql.error("select ~j from st_json", expectedErrno=0x072D)

    # --------------------------------------------------------- binary strings
    def test_bitwise_binary_strings(self):
        """VARBINARY and BLOB operands

        1. Two binary operands are evaluated byte by byte and return a binary string
        2. Binary operands of &, | and ^ must have the same length
        3. ~ and shifts keep the length of the binary operand
        4. A BLOB operand yields a BLOB result so values above the VARBINARY limit
           are not truncated
        5. MEDIUMBLOB is a binary string as well
        6. A BLOB cannot be combined with a numeric or character operand

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-24 Bomin Zhang Created

        """
        db = "bit_op_bin_db"
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db}")
        tdSql.execute(f"use {db}")
        tdSql.execute("create table t_var (ts timestamp, v1 varbinary(8), v2 varbinary(8))")
        tdSql.execute(
            "insert into t_var values "
            "(now,      '\\x0F0F', '\\xF0F0') "
            "(now + 1s, '\\x0102', '\\x0304') "
            "(now + 2s, '\\x01',   '\\x01')   "
            "(now + 3s, NULL,      '\\x01')"
        )
        tdSql.execute("create table t_bad (ts timestamp, v1 varbinary(8), v2 varbinary(8))")
        tdSql.execute("insert into t_bad values (now, '\\x0F0F', '\\xF0')")
        tdSql.execute("create table t_blob (ts timestamp, b blob)")
        tdSql.execute("insert into t_blob values (now, '\\x0F0F')")
        tdSql.execute("create table t_mix (ts timestamp, b blob, v varbinary(8))")
        tdSql.execute("insert into t_mix values (now, '\\x0F0F', '\\xF0F0')")

        def check_binary(sql, expected):
            tdSql.query(sql)
            value = tdSql.queryResult[0][0]
            if isinstance(value, str):
                value = value.encode("latin-1")
            elif value is not None:
                value = bytes(value)
            assert value == expected, f"{sql}: {value!r} != {expected!r}"

        # & | ^ on equal-length operands
        for sql, expected in [
            ("select v1 & v2 from t_var order by ts", [b"\x00\x00", b"\x01\x00", b"\x01", None]),
            ("select v1 | v2 from t_var order by ts", [b"\xff\xff", b"\x03\x06", b"\x01", None]),
            ("select v1 ^ v2 from t_var order by ts", [b"\xff\xff", b"\x02\x06", b"\x00", None]),
        ]:
            tdSql.query(sql)
            tdSql.checkRows(len(expected))
            for row, exp in enumerate(expected):
                value = tdSql.queryResult[row][0]
                if isinstance(value, str):
                    value = value.encode("latin-1")
                elif value is not None:
                    value = bytes(value)
                assert value == exp, f"{sql} row {row}: {value!r} != {exp!r}"

        # ~ and shifts keep the operand length
        for sql, expected in [
            ("select ~v1 from t_var order by ts", [b"\xf0\xf0", b"\xfe\xfd", b"\xfe", None]),
            ("select v1 << 8 from t_var order by ts", [b"\x0f\x00", b"\x02\x00", b"\x00", None]),
            ("select v1 >> 8 from t_var order by ts", [b"\x00\x0f", b"\x00\x01", b"\x00", None]),
        ]:
            tdSql.query(sql)
            tdSql.checkRows(len(expected))
            for row, exp in enumerate(expected):
                value = tdSql.queryResult[row][0]
                if isinstance(value, str):
                    value = value.encode("latin-1")
                elif value is not None:
                    value = bytes(value)
                assert value == exp, f"{sql} row {row}: {value!r} != {exp!r}"

        # result type of a binary evaluation
        tdSql.query("select v1 & v2 from t_var")
        tdSql.checkDataType(0, 0, "VARBINARY")

        # unequal lengths are rejected
        tdSql.error("select v1 & v2 from t_bad", expectedErrno=0x0200)
        tdSql.error("select v1 | v2 from t_bad", expectedErrno=0x0200)
        tdSql.error("select v1 ^ v2 from t_bad", expectedErrno=0x0200)

        # BLOB operands are evaluated byte by byte like VARBINARY ones
        check_binary("select b & b from t_blob", b"\x0f\x0f")
        check_binary("select b | b from t_blob", b"\x0f\x0f")
        check_binary("select b ^ b from t_blob", b"\x00\x00")
        check_binary("select ~b from t_blob", b"\xf0\xf0")
        check_binary("select b << 8 from t_blob", b"\x0f\x00")
        check_binary("select b >> 8 from t_blob", b"\x00\x0f")
        check_binary("select b >> 1 from t_blob", b"\x07\x87")
        check_binary("select b << 1 from t_blob", b"\x1e\x1e")

        # a BLOB operand yields a BLOB result, whichever operator is used: BLOB
        # holds up to 16MB while VARBINARY stops at 64KB, so a VARBINARY result
        # would truncate a larger value through its 2-byte length header
        for sql in [
            "select b & b from t_blob",
            "select b | b from t_blob",
            "select b ^ b from t_blob",
            "select ~b from t_blob",
            "select b << 8 from t_blob",
            "select b >> 8 from t_blob",
        ]:
            tdSql.query(sql)
            tdSql.checkDataType(0, 0, "BLOB")

        # a VARBINARY operand keeps the VARBINARY result type
        tdSql.query("select v1 & v2 from t_var")
        tdSql.checkDataType(0, 0, "VARBINARY")
        for sql in [
            "select ~v1 from t_var",
            "select v1 << 8 from t_var",
            "select v1 >> 8 from t_var",
        ]:
            tdSql.query(sql)
            tdSql.checkDataType(0, 0, "VARBINARY")

        # mixing BLOB and VARBINARY follows BLOB, so no value can be truncated
        # b = 0x0F0F, v = 0xF0F0
        check_binary("select b & v from t_mix", b"\x00\x00")
        check_binary("select b | v from t_mix", b"\xff\xff")
        check_binary("select b ^ v from t_mix", b"\xff\xff")
        tdSql.query("select b & v from t_mix")
        tdSql.checkDataType(0, 0, "BLOB")

        # MEDIUMBLOB is a binary string as well
        tdSql.execute("create table t_mblob (ts timestamp, mb mediumblob)")
        tdSql.execute("insert into t_mblob values (now, '\\x0F0F')")
        check_binary("select mb & mb from t_mblob", b"\x0f\x0f")
        check_binary("select ~mb from t_mblob", b"\xf0\xf0")
        tdSql.query("select mb & mb from t_mblob")
        tdSql.checkDataType(0, 0, "BLOB")

        # a BLOB cannot be combined with a numeric operand or a character constant
        tdSql.error("select b & 1 from t_blob", expectedErrno=0x0200)
        tdSql.error("select b | 0 from t_blob", expectedErrno=0x0200)
        tdSql.error("select b ^ 1 from t_blob", expectedErrno=0x0200)
        tdSql.error("select b & '\\x01' from t_blob", expectedErrno=0x0200)

        # BLOB operands of different lengths are rejected like VARBINARY ones
        tdSql.execute("create table t_blob_bad (ts timestamp, b blob)")
        tdSql.execute("insert into t_blob_bad values (now, '\\x0F')")
        tdSql.error("select t_blob.b & t_blob_bad.b from t_blob, t_blob_bad", expectedErrno=0x0200)
        tdSql.error("select t_blob.b | t_blob_bad.b from t_blob, t_blob_bad", expectedErrno=0x0200)
        tdSql.error("select t_blob.b ^ t_blob_bad.b from t_blob, t_blob_bad", expectedErrno=0x0200)

        # a BLOB keeps its full length through every operator, including values
        # above the 65519-byte VARBINARY limit that a VARBINARY result would
        # silently truncate to (length % 65536)
        tdSql.execute("create table t_blob_len (ts timestamp, b blob)")
        sizes = (8, 2000, 65519, 65520, 100000, 300000)
        for size in sizes:
            tdSql.execute(
                "insert into t_blob_len values (%d, '\\x%s')" % (1700000000000 + size, "0F" * size)
            )
        tdSql.query(
            "select length(b), length(b & b), length(b | b), length(b ^ b), "
            "length(~b), length(b >> 8), length(b << 8) from t_blob_len order by ts"
        )
        tdSql.checkRows(len(sizes))
        for row, size in enumerate(sizes):
            for col in range(7):
                tdSql.checkData(row, col, size)

        # the payload stays intact as well, not only the length. Values above 64KB
        # are excluded here because the client result path already truncates a
        # plain BLOB column of that size, independently of the operator.
        for size, expect in ((2000, b"\xf0"), (65520, b"\xf0")):
            tdSql.query("select ~b from t_blob_len where ts = %d" % (1700000000000 + size))
            value = tdSql.queryResult[0][0]
            if isinstance(value, str):
                value = value.encode("latin-1")
            assert bytes(value) == expect * size, "~b of a %d-byte BLOB is corrupted" % size

    # ----------------------------------------------------------------- shell
    def test_bitwise_shell_redirect(self):
        """>> stays the shell export operator at the end of a statement

        1. A trailing file name is exported even when its stem is a table name
        2. Right shift operands are sent to the server instead of being
           mistaken for file names
        3. Quoted names and paths are still exported

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-24 Bomin Zhang Created

        """
        if platform.system().lower() == "windows":
            pytest.skip("Windows shell redirection does not strip quotes from output file names")

        db = "bit_shell_db"
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db}")
        tdSql.execute(f"use {db}")
        tdSql.execute("create table t_shell (ts timestamp, a bigint, b bigint)")
        tdSql.execute("insert into t_shell values (now, 1024, 8)")

        # The stem of the file equals the table name, as in the existing
        # `select * from db.d0>>d0.csv` export cases, and must still redirect.
        out = "bit_shell_out.csv"
        self.deleteFile(out)
        self.taos(f'-s "select * from {db}.t_shell>>{out}"')
        self.checkListString(self.readFileToList(out), "1024")
        self.deleteFile(out)

        # Trailing operands of the SQL right shift are not file names.
        cases = [
            ("select 1024 >> abs(-2)", "256"),
            ("select 1024 >> '3'", "128"),
            (f"select a >> b/2 from {db}.t_shell", "64"),
            (f"select (a >> b) from {db}.t_shell", "4"),
        ]
        for sql, expected in cases:
            self.checkListString(self.taos(f'-s "{sql}"'), expected)

        # Quoted names and explicit paths still export to a file.
        plain = "bit_shell_plain"
        self.deleteFile(plain)
        self.taos(f"-s \"select 1024 >> '{plain}'\"")
        self.checkListString(self.readFileToList(plain), "1024")
        self.deleteFile(plain)

        with tempfile.TemporaryDirectory() as tmpdir:
            quoted = os.path.join(tmpdir, "quoted.csv")
            self.taos(f"-s \"select 1024 >> '{quoted}'\"")
            self.checkListString(self.readFileToList(quoted), "1024")

            path = os.path.join(tmpdir, "plain")
            self.taos(f'-s "select 1024 >> {path}"')
            self.checkListString(self.readFileToList(path), "1024")

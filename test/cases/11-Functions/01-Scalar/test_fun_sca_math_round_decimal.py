# Copyright (c) 2022 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later

from decimal import Decimal, ROUND_HALF_UP

from new_test_framework.utils import tdLog, tdSql
from taos.constants import FieldType

DBNAME = "db_round_decimal"


class TestFunScaMathRoundDecimal:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def setup_method(self):
        tdSql.execute(f"drop database if exists {DBNAME}")
        tdSql.execute(f"create database {DBNAME}")
        tdSql.execute(f"use {DBNAME}")
        tdSql.execute(
            "create table t_dec (ts timestamp, d64 decimal(18,2), d128 decimal(38,3))"
        )
        tdSql.execute(
            "insert into t_dec values "
            "(now, 2.50, 2.500), "
            "(now+1s, -2.50, -2.500), "
            "(now+2s, 1.004, 1.004), "
            "(now+3s, 99.99, 99.999), "
            "(now+4s, NULL, NULL)"
        )
        # A non-constant D keeps the input type attributes, so rounding 9.99
        # to tens needs DECIMAL(4,2) and overflows the declared DECIMAL(3,2).
        tdSql.execute("create table t_overflow (ts timestamp, v decimal(3,2), d int)")
        tdSql.execute("insert into t_overflow values (now, 9.99, -1)")

    @staticmethod
    def expected(value, d):
        # MySQL rounds half away from zero for exact values; ROUND_HALF_UP
        # in Python's decimal module applies the same rule for both signs.
        quantum = Decimal(1).scaleb(-d)
        return Decimal(value).quantize(quantum, rounding=ROUND_HALF_UP)

    def test_round_without_d(self):
        """Verify ROUND(X) on DECIMAL64 and DECIMAL128 without D.

        1. Round positive and negative half values away from zero.
        2. Verify carry propagation from 99.999 to 100.
        3. Verify that NULL input propagates as NULL.

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        tdSql.query(f"select round(d64), round(d128) from {DBNAME}.t_dec")
        expected = ["3", "-3", "1", "100"]
        for i, value in enumerate(expected):
            tdSql.checkData(i, 0, Decimal(value))
            tdSql.checkData(i, 1, Decimal(value))
        tdSql.checkData(4, 0, None)
        tdSql.checkData(4, 1, None)

    def test_round_with_d(self):
        """Verify ROUND(X, D) for DECIMAL with positive, negative and large D.

        1. D=2 rounds 2.500 to 2.50 and 99.999 to 100.00.
        2. D=-1 rounds to tens and produces an integral value.
        3. D=5 is greater than the input scale and keeps the value unchanged.
        4. Verify the declared scale through the string representation.

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        tdSql.query(
            f"select round(d128, 2), round(d128, -1), round(d128, 5) from {DBNAME}.t_dec"
        )
        tdSql.checkData(0, 0, self.expected("2.500", 2))   # 2.50
        tdSql.checkData(0, 1, self.expected("2.500", -1))  # 0
        tdSql.checkData(0, 2, self.expected("2.500", 5))   # 2.500, D > scale
        tdSql.checkData(3, 0, self.expected("99.999", 2))  # 100.00
        tdSql.checkData(3, 1, self.expected("99.999", -1))  # 100
        # Decimal equality ignores scale, so check the string to verify the
        # declared scale of the returned DECIMAL value.
        assert str(tdSql.getData(3, 0)) == "100.00"
        assert str(tdSql.getData(0, 2)) == "2.500"

    def test_null_and_overflow(self):
        """Verify NULL propagation and overflow handling for DECIMAL ROUND.

        1. NULL X and NULL D both produce NULL.
        2. A non-constant D that needs a wider result than the declared
           precision returns NULL instead of a truncated value.

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        tdSql.query(
            "select round(NULL), round(cast('99.999' as decimal(5,3)), NULL)"
        )
        tdSql.checkData(0, 0, None)
        tdSql.checkData(0, 1, None)
        tdSql.query(f"select round(v, d) from {DBNAME}.t_overflow")
        tdSql.checkData(0, 0, None)

    def test_return_type_precision_scale(self):
        """Verify MySQL-compatible precision and scale derivation.

        1. D=2 on DECIMAL(5,3) derives precision 5 and scale 2.
        2. D=-1 on DECIMAL(5,3) derives precision 3 and scale 0.
        3. Both results stay within 18 digits, so the connector reports
           DECIMAL64 rather than DECIMAL.
        4. Verify the declared scale through the string representation.

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        tdSql.query(
            "select round(cast('99.999' as decimal(5,3)), 2), "
            "round(cast('99.999' as decimal(5,3)), -1)"
        )
        # checkDataType() returns a bool, so assert on the connector field type.
        # round(decimal(5,3), 2) derives precision (5-3)+1+2 = 5, and
        # round(decimal(5,3), -1) derives precision (5-3)+1 = 3. Both stay
        # within 18 digits, so the connector reports DECIMAL64 (not DECIMAL128).
        assert tdSql.cursor.description[0][1] == FieldType.C_DECIMAL64
        assert tdSql.cursor.description[1][1] == FieldType.C_DECIMAL64
        tdSql.checkData(0, 0, Decimal("100.00"))
        tdSql.checkData(0, 1, Decimal("100"))
        assert str(tdSql.getData(0, 0)) == "100.00"
        assert str(tdSql.getData(0, 1)) == "100"

    def test_decimal64_promotion(self):
        """Verify DECIMAL64 to DECIMAL128 promotion when precision exceeds 18.

        1. DECIMAL(18,2) with D=-3 derives precision 19.
        2. The connector reports DECIMAL for the promoted result.
        3. Verify the integral value and its scale through the string form.

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        tdSql.query("select round(cast('9999999999999999.99' as decimal(18,2)), -3)")
        # Derived precision is (18-2)+3 = 19 > 18, so the result is DECIMAL128.
        assert tdSql.cursor.description[0][1] == FieldType.C_DECIMAL
        tdSql.checkData(0, 0, Decimal("10000000000000000"))
        assert str(tdSql.getData(0, 0)) == "10000000000000000"

    def test_float_comparison(self):
        """Compare DECIMAL and DOUBLE ROUND behaviour for 2.5.

        1. Exact DECIMAL 2.5 rounds half away from zero to 3.
        2. The floating-point path follows C round() and also returns 3.
        3. Use Decimal for exact-value assertions to avoid binary float error.

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        tdSql.query(
            "select round(cast(2.5 as decimal(2,1))), round(cast(2.5 as double))"
        )
        tdSql.checkData(0, 0, Decimal("3"))
        # The floating-point path keeps C round() semantics, which also rounds
        # halves away from zero here. Exact DECIMAL values are compared against
        # Python Decimal results to avoid binary floating-point representation
        # errors for long values.
        tdSql.checkData(0, 1, 3.0)

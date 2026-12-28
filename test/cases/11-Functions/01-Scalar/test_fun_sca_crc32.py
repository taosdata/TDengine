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

import zlib

from new_test_framework.utils import tdLog, tdSql


class TestFunScaCrc32:
    """MySQL CRC32 (cyclic redundancy check) function coverage."""

    def setup_class(cls):
        cls.replicaVar = 1
        tdLog.debug(f"start to execute {__file__}")

    def _prepare(self, db):
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} keep 36500")
        tdSql.execute(f"use {db}")

    def _check(self, sql, *expected):
        """Run a select statement and check a single row column by column."""
        if not sql.lstrip().lower().startswith("select"):
            sql = f"select {sql}"
        tdSql.query(sql)
        tdSql.checkRows(1)
        for col, exp in enumerate(expected):
            tdSql.checkData(0, col, exp)

    def test_crc32_string_constants(self):
        """Scalar: CRC32 of VARCHAR constants matches MySQL

        1. Check the MySQL manual examples CRC32('MySQL') and CRC32('mysql').
        2. Check ASCII strings, empty string and the NULL argument.
        3. Check multi-byte UTF-8 strings and trailing spaces.
        4. Check the result type is unsigned INT and values above 2^31 are positive.
        5. Check the function name is case-insensitive.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: 7172696627

        History:
            - 2026-12-04 Created for MySQL CRC32 acceptance

        """
        self._prepare("db_crc32_str")

        self._check("crc32('MySQL')", 3259397556)
        self._check("crc32('mysql')", 2501908538)
        self._check("crc32('hello')", 907060870)
        self._check("crc32('hello world')", 222957957)
        self._check("crc32('hello world!')", 62177901)
        self._check("crc32('This is a string')", 141976383)
        self._check("crc32('')", 0)
        self._check("crc32(NULL)", None)
        self._check("crc32(cast(NULL as varchar(10)))", None)

        # multi-byte characters are hashed as UTF-8 bytes, same as MySQL utf8mb4
        self._check("crc32('中文abc')", 2248968072)
        self._check("crc32('😀')", 88978756)
        self._check("crc32('北京涛思数据科技有限公司')", 1935136661)
        self._check("crc32('abc  ')", 388294523)
        self._check("crc32(cast('中文abc' as varchar(20)))", 2248968072)

        self._check("crc32('abc'), CRC32('abc'), Crc32('abc')", 891568578, 891568578, 891568578)

        # CRC32('MySQL') is above INT32_MAX; a signed result would be negative.
        tdSql.query("select crc32('MySQL')")
        tdSql.checkRows(1)
        assert tdSql.checkDataType(0, 0, "INT UNSIGNED"), "crc32 result is not INT UNSIGNED"
        assert tdSql.getData(0, 0) == 3259397556

    def test_crc32_numeric_as_string(self):
        """Scalar: CRC32 hashes numeric values as strings

        1. Check numeric literals and explicit floating-point values.
        2. Check DECIMAL64 and DECIMAL128 values, including zero and scale.
        3. Check maximum precision values are not truncated.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: 7172696627

        History:
            - 2026-12-04 Created for MySQL CRC32 acceptance
        """
        self._prepare("db_crc32_num")

        self._check("crc32(123)", 2286445522)
        self._check("crc32(-1234)", 1171530519)
        self._check("crc32(123.456)", 844093190)
        self._check("crc32(18446744073709551615)", 3221115162)
        self._check("crc32(-9223372036854775808)", 2871333643)
        self._check("crc32(true), crc32(false)", 2212294583, 4108050209)
        self._check("crc32(1.0) = crc32(cast(1.0 as double))", True)
        self._check("crc32(1.00) = crc32('1')", True)
        self._check("crc32(cast(1.5 as float)) = crc32('1.5')", True)
        self._check("crc32(1e20) = crc32(cast(1e20 as varchar))", True)

        cases = (
            ("123.45", 10, 2),
            ("-0.01", 10, 2),
            ("1.20", 10, 2),
            ("0.00", 10, 2),
            ("0.00", 38, 2),
            ("-0.000000000000000001", 38, 18),
            ("0.000000000000000000", 38, 18),
            ("0.123456789012345678901234567890", 38, 30),
            ("12345678901234567890123456789012345678", 38, 0),
            ("-12345678901234567890123456789012345678", 38, 0),
            ("0.12345678901234567890123456789012345678", 38, 38),
            ("0.00000000000000000000000000000000000000", 38, 38),
        )
        for value, precision, scale in cases:
            self._check(
                f"crc32(cast('{value}' as decimal({precision},{scale})))",
                zlib.crc32(value.encode("ascii")),
            )

    def test_crc32_constant_expression(self):
        """Scalar: CRC32 uses the ordinary constant expression result

        1. Compare direct expressions with results computed in a subquery.
        2. Check overflow and NULL follow ordinary expression evaluation.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: 7172696627

        History:
            - 2026-12-04 Created for MySQL CRC32 acceptance
        """
        self._prepare("db_crc32_dexpr")
        tdSql.execute("create table t_expr (ts timestamp, v int)")
        tdSql.execute("insert into t_expr values (1704067200000, 1)")

        for expr in (
            "1.00",
            "1.0 / 3",
            "1.00 + 0.00",
            "1 / 2",
            "-1.0",
            "1.25 * 1.25",
            "cast('1.20' as decimal(10,2)) + cast('0.00' as decimal(10,2))",
        ):
            tdSql.query(f"select crc32({expr}), crc32(x) from (select {expr} as x from t_expr)")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, tdSql.getData(0, 1))

        self._check("crc32(1.00 + 0.00) = crc32('1')", True)
        self._check("crc32(1 / 2) = crc32('0.5')", True)
        self._check("crc32(1.00 + NULL)", None)
        tdSql.error("select 18446744073709551615 + 1")
        tdSql.error("select crc32(18446744073709551615 + 1)", expectedErrno=tdSql.errno)

    def test_crc32_nchar(self):
        """Scalar: CRC32 hashes the original NCHAR bytes

        1. Compare NCHAR and VARCHAR results against their respective encodings.
        2. Check ASCII, multibyte text, empty strings, NULL and cast expressions.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: 7172696627

        History:
            - 2026-12-04 Created for MySQL CRC32 acceptance
        """
        self._prepare("db_crc32_nchar")
        tdSql.execute("create table t_nchar (ts timestamp, vc varchar(64), nc nchar(64))")
        values = ("abc", "中文abc", "😀", "北京涛思数据科技有限公司", "", None)
        rows = " ".join(
            f"({1704067200000 + i * 1000}, "
            + ("NULL, NULL)" if text is None else f"'{text}', '{text}')")
            for i, text in enumerate(values)
        )
        tdSql.execute(f"insert into t_nchar values {rows}")

        tdSql.query("select crc32(vc), crc32(nc) from t_nchar order by ts")
        tdSql.checkRows(len(values))
        for index, text in enumerate(values):
            expected_vc = None if text is None else zlib.crc32(text.encode("utf-8"))
            expected_nc = None if text is None else zlib.crc32(text.encode("utf-32le"))
            tdSql.checkData(index, 0, expected_vc)
            tdSql.checkData(index, 1, expected_nc)

        self._check("crc32(cast('中文abc' as nchar(20)))", zlib.crc32("中文abc".encode("utf-32le")))
        self._check("crc32(cast('' as nchar(10)))", 0)
        self._check("crc32(cast(NULL as nchar(10)))", None)

    def test_crc32_columns_and_timestamp(self):
        """Scalar: CRC32 on table columns, multiple rows and TIMESTAMP

        1. Check a constant broadcast over multiple rows.
        2. Check CRC32 over integer, DECIMAL and VARCHAR columns including NULL.
        3. Check TIMESTAMP is formatted as 'YYYY-MM-DD HH:MM:SS' before hashing.
        4. Check wrong parameter counts are rejected.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: 7172696627

        History:
            - 2026-12-04 Created for MySQL CRC32 acceptance

        """
        self._prepare("db_crc32_col")

        tdSql.execute(
            "create table t_col (ts timestamp, i int, d decimal(10,2), s varchar(32), d128 decimal(38,18))"
        )
        tdSql.execute(
            "insert into t_col values "
            "(1704067200000, 123, 123.45, 'hello', -0.000000000000000001) "
            "(1704067201000, -1234, 0.00, '中文abc', 0.000000000000000000) "
            "(1704067202000, NULL, NULL, NULL, NULL)"
        )

        tdSql.query("select crc32(i), crc32(d), crc32(s), crc32(d128) from t_col order by ts")
        tdSql.checkRows(3)
        expected_rows = (
            (2286445522, 2563872060, 907060870, 1165339300),
            (1171530519, 438520328, 2248968072, 1136291775),
            (None, None, None, None),
        )
        for row, expected in enumerate(expected_rows):
            for col, exp in enumerate(expected):
                tdSql.checkData(row, col, exp)

        tdSql.query("select crc32('hello') from t_col")
        tdSql.checkRows(3)
        for row in range(3):
            tdSql.checkData(row, 0, 907060870)

        # TIMESTAMP round-trips through the MySQL text form.
        self._check("crc32(cast('2020-06-15 12:34:56' as timestamp))", 3780968016)
        self._check("crc32(cast('2020-06-15 12:34:56' as timestamp)) = crc32('2020-06-15 12:34:56')", True)

        tdSql.error("select crc32()")
        tdSql.error("select crc32('a', 'b')")

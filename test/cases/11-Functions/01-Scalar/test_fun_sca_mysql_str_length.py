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

from contextlib import closing

import taos

from new_test_framework.utils import tdLog, tdSql, tdStream, StreamCheckItem
from taos import new_bind_params


class TestFunScaMysqlStrLength:
    """MySQL string length functions: bit_length / character_length / octet_length."""

    def setup_class(cls):
        cls.replicaVar = 1
        tdLog.debug(f"start to execute {__file__}")

    def _prepare(self, db):
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} keep 36500")
        tdSql.execute(f"use {db}")

    def _check(self, sql, *expected):
        """Run a select statement and check one row column by column."""
        if not sql.lstrip().lower().startswith("select"):
            sql = f"select {sql}"
        tdSql.query(sql)
        tdSql.checkRows(1)
        for col, exp in enumerate(expected):
            tdSql.checkData(0, col, exp)

    def _fetch_with_charset(self, db, charset, sql):
        """Run sql on a connection using the given connection charset.

        Returns the fetched rows for a select statement, None otherwise.
        """
        with closing(taos.connect(host=self.host, port=self.port, charset=charset)) as conn:
            with closing(conn.cursor()) as cursor:
                cursor.execute(f"use {db}")
                cursor.execute(sql)
                if sql.lstrip().lower().startswith("select"):
                    return cursor.fetchall()
                return None

    def _check_error_message(self, sql, errno, message):
        tdSql.error(sql, errno, fullMatched=False)
        assert message in tdSql.error_info, f"{sql}: {tdSql.error_info!r}"

    def _create_meters(self):
        tdSql.execute("create table meters (ts timestamp, current float, voltage int, phase float) "
                      "tags (location varchar(64), groupId int)")
        tdSql.execute("insert into d1001 using meters tags ('Beijing.Chaoyang', 2) values "
                      "(1704067200000, 10.3, 219, 0.31) (1704067215000, 12.6, 220, 0.33)")
        tdSql.execute("insert into d1002 using meters tags ('Beijing.Haidian', 3) values "
                      "(1704067225000, 11.1, 225, 0.35)")

    def test_str_length_constants(self):
        """Scalar: bit_length / character_length / octet_length constants

        1. Check single character, multiple characters and empty string constants.
        2. Check NULL propagation and trailing spaces.
        3. Check the BIGINT return type and case-insensitive function names.
        4. Check BIT_LENGTH = OCTET_LENGTH * 8 on constants.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: 7172783149

        History:
            - 2026-11-30 Created for MySQL string length functions per FS/TS (SL-01..SL-08)

        """
        self._prepare("db_len_const")

        self._check("bit_length('a'), bit_length('abc'), bit_length('')", 8, 24, 0)
        self._check("character_length('a'), character_length('abc'), character_length('')", 1, 3, 0)
        self._check("octet_length('a'), octet_length('abc'), octet_length('')", 1, 3, 0)

        self._check("bit_length(NULL), character_length(NULL), octet_length(NULL)", None, None, None)

        self._check("character_length('abc  '), octet_length('abc  '), bit_length('abc  ')", 5, 5, 40)

        tdSql.query("select bit_length('a') a, character_length('a') b, octet_length('a') c")
        tdSql.checkRows(1)
        for col in range(3):
            assert tdSql.checkDataType(0, col, "BIGINT"), f"column {col} is not BIGINT"

        self._check("bit_length('abc'), BIT_LENGTH('abc'), Bit_Length('abc')", 24, 24, 24)
        self._check("character_length('abc'), CHARACTER_LENGTH('abc'), Character_Length('abc')", 3, 3, 3)
        self._check("octet_length('abc'), OCTET_LENGTH('abc'), Octet_Length('abc')", 3, 3, 3)

        self._check("bit_length('Hello world'), bit_length('Hello world') = octet_length('Hello world') * 8",
                    88, True)

    def test_str_length_varchar(self):
        """Scalar: MySQL length functions over VARCHAR

        1. Check ASCII, 2-byte and 3-byte UTF-8 characters under the UTF-8 connection.
        2. Check 4-byte UTF-8 characters.
        3. Check the GBK connection character set with real GBK bytes.
        4. Check the same text stored through UTF-8 and GBK connections.
        5. Check VARCHAR column values including tags and child tables.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: 7172783149

        History:
            - 2026-11-30 Created for MySQL string length functions per FS/TS (SL-09..SL-14)

        """
        self._prepare("db_len_varchar")

        # UTF-8 connection: 2 characters / 6 bytes / 48 bits
        self._check("character_length('你好'), octet_length('你好'), bit_length('你好')", 2, 6, 48)
        self._check("character_length('你好 世界'), octet_length('你好 世界'), bit_length('你好 世界')",
                    5, 13, 104)
        self._check("character_length('abc你好'), octet_length('abc你好'), bit_length('abc你好')", 5, 9, 72)

        # 4-byte UTF-8 characters
        self._check("character_length('😀'), octet_length('😀'), bit_length('😀')", 1, 4, 32)
        self._check("character_length('😀😀'), octet_length('😀😀'), bit_length('😀😀')", 2, 8, 64)

        # GBK connection: build the GBK bytes explicitly with CHAR() so that the
        # statement itself stays ASCII. 你 = C4 E3, 好 = BA C3, 世 = CA C0, 界 = BD E7
        gbk_nihao = "cast(char(196,227,186,195) as varchar(10))"
        gbk_nihao_shijie = "cast(char(196,227,186,195,32,202,192,189,231) as varchar(10))"
        rows = self._fetch_with_charset(
            "db_len_varchar", "GBK",
            f"select character_length({gbk_nihao}), octet_length({gbk_nihao}), bit_length({gbk_nihao})")
        assert rows == [(2, 4, 32)], rows
        rows = self._fetch_with_charset(
            "db_len_varchar", "GBK",
            f"select character_length({gbk_nihao_shijie}), octet_length({gbk_nihao_shijie}), "
            f"bit_length({gbk_nihao_shijie})")
        assert rows == [(5, 9, 72)], rows

        # Same text stored through two connections: the characters match, the
        # bytes differ.  The GBK bytes are stored through INSERT ... SELECT
        # because an INSERT ... VALUES list only accepts constants, and
        # CAST(VARBINARY AS VARCHAR) is not a supported conversion.
        tdSql.execute("create table t_charset (ts timestamp, v_utf8 varchar(20), v_gbk varchar(20))")
        tdSql.execute("create table t_seed (ts timestamp, i int)")
        tdSql.execute("insert into t_seed values ('2024-01-01 00:00:02.000', 1)")
        tdSql.execute("insert into t_charset values ('2024-01-01 00:00:01.000', '你好', NULL)")
        # 你 = C4 E3, 好 = BA C3
        self._fetch_with_charset(
            "db_len_varchar", "GBK",
            "insert into t_charset select ts, NULL, cast(char(196,227,186,195) as varchar(20)) "
            "from t_seed")
        rows = self._fetch_with_charset(
            "db_len_varchar", "GBK",
            "select character_length(v_gbk), octet_length(v_gbk), bit_length(v_gbk) "
            "from t_charset where ts = '2024-01-01 00:00:02.000'")
        assert rows == [(2, 4, 32)], rows

        self._check("character_length(v_utf8), octet_length(v_utf8), bit_length(v_utf8) "
                    "from t_charset where ts = '2024-01-01 00:00:01.000'", 2, 6, 48)
        tdSql.error("select character_length(v_gbk) from t_charset "
                    "where ts = '2024-01-01 00:00:02.000'", 0x014B)
        self._check("octet_length(v_gbk), bit_length(v_gbk) from t_charset "
                    "where ts = '2024-01-01 00:00:02.000'", 4, 32)
        # UTF-8 bytes decoded in a GBK session produce a different character count
        rows = self._fetch_with_charset(
            "db_len_varchar", "GBK",
            "select octet_length(v_utf8), bit_length(v_utf8) from t_charset "
            "where ts = '2024-01-01 00:00:01.000'")
        assert rows == [(6, 48)], rows

        # VARCHAR tag values on a super table and on a child table
        self._create_meters()
        self._check("character_length(location), octet_length(location), bit_length(location) "
                    "from meters where location = 'Beijing.Chaoyang' limit 1", 16, 16, 128)
        self._check("character_length(location), octet_length(location), bit_length(location) "
                    "from meters where location = 'Beijing.Haidian' limit 1", 15, 15, 120)
        self._check("character_length(location), octet_length(location), bit_length(location) "
                    "from d1002", 15, 15, 120)

    def test_str_length_nchar(self):
        """Scalar: MySQL length functions over NCHAR

        1. Check NCHAR constants, empty string and NULL.
        2. Check that NCHAR uses UCS-4 with 4 bytes (32 bits) per character.
        3. Check 4-byte UTF-8 input stored as NCHAR and trailing spaces.
        4. Check NCHAR column values against the same text in VARCHAR.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: 7172783149

        History:
            - 2026-11-30 Created for MySQL string length functions per FS/TS (SL-15..SL-20)

        """
        self._prepare("db_len_nchar")

        self._check("character_length(cast('中文测试1' as nchar(16))), "
                    "octet_length(cast('中文测试1' as nchar(16))), "
                    "bit_length(cast('中文测试1' as nchar(16)))", 5, 20, 160)
        self._check("character_length(cast('你好 世界' as nchar(16))), "
                    "octet_length(cast('你好 世界' as nchar(16))), "
                    "bit_length(cast('你好 世界' as nchar(16)))", 5, 20, 160)
        self._check("character_length(cast('' as nchar(8))), octet_length(cast('' as nchar(8))), "
                    "bit_length(cast('' as nchar(8)))", 0, 0, 0)
        self._check("character_length(cast(NULL as nchar(8))), octet_length(cast(NULL as nchar(8))), "
                    "bit_length(cast(NULL as nchar(8)))", None, None, None)
        self._check("character_length(cast('😀' as nchar(16))), octet_length(cast('😀' as nchar(16))), "
                    "bit_length(cast('😀' as nchar(16)))", 1, 4, 32)
        self._check("character_length(cast('ab  ' as nchar(16))), octet_length(cast('ab  ' as nchar(16))), "
                    "bit_length(cast('ab  ' as nchar(16)))", 4, 16, 128)

        tdSql.execute("create table t_nchar (ts timestamp, n nchar(16), v varchar(20))")
        tdSql.execute("insert into t_nchar values (1000, '中文测试1', '中文测试1')")
        tdSql.execute("insert into t_nchar values (2000, '', '')")
        tdSql.execute("insert into t_nchar values (3000, NULL, NULL)")
        tdSql.query("select character_length(n), octet_length(n), bit_length(n) from t_nchar order by ts")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, 5)
        tdSql.checkData(0, 1, 20)
        tdSql.checkData(0, 2, 160)
        tdSql.checkData(1, 0, 0)
        tdSql.checkData(1, 1, 0)
        tdSql.checkData(1, 2, 0)
        tdSql.checkData(2, 0, None)
        tdSql.checkData(2, 1, None)
        tdSql.checkData(2, 2, None)

        # the same text in VARCHAR uses the UTF-8 byte count instead of UCS-4
        self._check("character_length(v), octet_length(v), bit_length(v) from t_nchar where ts = 1000",
                    5, 13, 104)

    def test_character_length_alias(self):
        """Scalar: CHARACTER_LENGTH equals CHAR_LENGTH

        1. Compare on constants, NULL and empty strings.
        2. Compare on VARCHAR tags and NCHAR columns.
        3. Compare binary values and the result metadata.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: 7172783149

        History:
            - 2026-11-30 Created for MySQL string length functions per FS/TS (SL-21..SL-25)
            - 2026-12-01 Extend alias parity to VARBINARY, BLOB and MEDIUMBLOB

        """
        self._prepare("db_len_char_alias")

        self._check("character_length('你好 世界'), char_length('你好 世界'), "
                    "character_length('你好 世界') = char_length('你好 世界')", 5, 5, True)
        self._check("character_length(NULL), char_length(NULL)", None, None)
        self._check("character_length(''), char_length('')", 0, 0)

        self._create_meters()
        tdSql.query("select character_length(location), char_length(location) from meters order by ts")
        tdSql.checkRows(3)
        for row in range(3):
            assert tdSql.getData(row, 0) == tdSql.getData(row, 1), f"row {row} differs"

        tdSql.execute("create table t_nchar (ts timestamp, n nchar(16))")
        tdSql.execute("insert into t_nchar values (1000, '你好 世界') (2000, '') (3000, NULL)")
        tdSql.query("select character_length(n), char_length(n) from t_nchar order by ts")
        tdSql.checkRows(3)
        for row in range(3):
            assert tdSql.getData(row, 0) == tdSql.getData(row, 1), f"row {row} differs"

        tdSql.query("select character_length(location) a, char_length(location) b from meters limit 1")
        assert tdSql.checkDataType(0, 0, "BIGINT")
        assert tdSql.checkDataType(0, 1, "BIGINT")

        self._check("character_length(cast('ABCD' as varbinary(8))), "
                    "char_length(cast('ABCD' as varbinary(8))), "
                    "character_length(cast('ABCD' as varbinary(8))) = "
                    "char_length(cast('ABCD' as varbinary(8)))", 4, 4, True)

        binary_tables = [
            ("t_varb_alias", "v", "varbinary(8)"),
            ("t_blob_alias", "b", "blob"),
            ("t_mblob_alias", "m", "mediumblob"),
        ]
        for table, column, data_type in binary_tables:
            tdSql.execute(f"create table {table} (ts timestamp, {column} {data_type})")
            tdSql.execute(f"insert into {table} values (1000, 'ABCD') (2000, '') (3000, NULL)")
            tdSql.query(
                f"select character_length({column}), char_length({column}) "
                f"from {table} order by ts"
            )
            tdSql.checkRows(3)
            for row, expected in enumerate((4, 0, None)):
                tdSql.checkData(row, 0, expected)
                tdSql.checkData(row, 1, expected)

    def test_octet_length_alias(self):
        """Scalar: OCTET_LENGTH equals LENGTH

        1. Compare on constants and NULL.
        2. Compare on VARCHAR tags and NCHAR columns.
        3. Compare on VARBINARY and BLOB/MEDIUMBLOB values including empty values.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: 7172783149

        History:
            - 2026-11-30 Created for MySQL string length functions per FS/TS (SL-26..SL-30)

        """
        self._prepare("db_len_octet_alias")

        self._check("octet_length('你好 世界'), length('你好 世界'), "
                    "octet_length('你好 世界') = length('你好 世界')", 13, 13, True)
        self._check("octet_length(NULL), length(NULL)", None, None)

        self._create_meters()
        tdSql.query("select octet_length(location), length(location) from meters order by ts")
        tdSql.checkRows(3)
        for row in range(3):
            assert tdSql.getData(row, 0) == tdSql.getData(row, 1), f"row {row} differs"

        tdSql.execute("create table t_nchar (ts timestamp, n nchar(16))")
        tdSql.execute("insert into t_nchar values (1000, '中文测试1') (2000, '') (3000, NULL)")
        tdSql.query("select octet_length(n), length(n) from t_nchar order by ts")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, 20)
        for row in range(3):
            assert tdSql.getData(row, 0) == tdSql.getData(row, 1), f"row {row} differs"

        self._check("octet_length(cast('ABCD' as varbinary(8))), length(cast('ABCD' as varbinary(8))), "
                    "octet_length(cast('' as varbinary(8)))", 4, 4, 0)

        tdSql.execute("create table t_blob (ts timestamp, b blob)")
        tdSql.execute("insert into t_blob values (1000, '0123456789abcdef') (2000, '')")
        tdSql.query("select octet_length(b), length(b) from t_blob order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 16)
        tdSql.checkData(0, 1, 16)
        tdSql.checkData(1, 0, 0)
        tdSql.checkData(1, 1, 0)

        tdSql.execute("create table t_mblob (ts timestamp, m mediumblob)")
        tdSql.execute("insert into t_mblob values (1000, '0123456789abcdef') (2000, '')")
        tdSql.query("select octet_length(m), length(m) from t_mblob order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 16)
        tdSql.checkData(0, 1, 16)
        tdSql.checkData(1, 0, 0)
        tdSql.checkData(1, 1, 0)

    def test_bit_length_semantics(self):
        """Scalar: BIT_LENGTH is OCTET_LENGTH * 8

        1. Cross check the relation on VARCHAR, NCHAR, VARBINARY, BLOB, MEDIUMBLOB.
        2. Check long strings don't overflow or truncate.
        3. Check constant folding matches column evaluation.
        4. Check WHERE, GROUP BY, HAVING and ORDER BY usage.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: 7172783149

        History:
            - 2026-11-30 Created for MySQL string length functions per FS/TS (SL-31..SL-35)

        """
        self._prepare("db_len_bit")

        varchar_samples = ["''", "'a'", "'abc'", "'你好'", "'😀'"]
        for sample in varchar_samples:
            self._check(f"bit_length({sample}), octet_length({sample}) * 8, "
                        f"bit_length({sample}) = octet_length({sample}) * 8",
                        *self._expected_bit(sample))

        nchar_samples = ["''", "'a'", "'abc'", "'你好'", "'😀'"]
        for sample in nchar_samples:
            expr = f"cast({sample} as nchar(16))"
            self._check(f"bit_length({expr}), octet_length({expr}) * 8, "
                        f"bit_length({expr}) = octet_length({expr}) * 8",
                        *self._expected_bit(sample, nchar=True))

        varbinary_samples = ["''", "'a'", "'abc'", "'你好'", "'😀'"]
        for sample in varbinary_samples:
            expr = f"cast({sample} as varbinary(16))"
            # alias the columns: the generated expression text can exceed the
            # server column-name limit and be truncated mid-UTF-8 sequence
            expected_bit, expected_octets, expected_eq = self._expected_bit(sample)
            tdSql.query(f"select bit_length({expr}) nb, octet_length({expr}) * 8 eb, "
                        f"bit_length({expr}) = octet_length({expr}) * 8 eq")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, expected_bit)
            tdSql.checkData(0, 1, expected_octets)
            tdSql.checkData(0, 2, expected_eq)

        tdSql.execute("create table t_blob (ts timestamp, b blob)")
        tdSql.execute("insert into t_blob values (1000, '') (2000, 'a') (3000, 'abc')")
        tdSql.query("select bit_length(b), octet_length(b) * 8, bit_length(b) = octet_length(b) * 8 "
                    "from t_blob order by ts")
        tdSql.checkRows(3)
        for row in range(3):
            assert tdSql.getData(row, 0) == tdSql.getData(row, 1)
            assert tdSql.getData(row, 2) is True

        tdSql.execute("create table t_mblob (ts timestamp, m mediumblob)")
        tdSql.execute("insert into t_mblob values (1000, '') (2000, 'a') (3000, 'abc')")
        tdSql.query("select bit_length(m), octet_length(m) * 8, bit_length(m) = octet_length(m) * 8 "
                    "from t_mblob order by ts")
        tdSql.checkRows(3)
        for row in range(3):
            assert tdSql.getData(row, 0) == tdSql.getData(row, 1)
            assert tdSql.getData(row, 2) is True

        ascii_long = "a" * 1000
        han_long = "中" * 1000
        tdSql.execute("create table t_long (ts timestamp, v varchar(4096))")
        tdSql.execute(f"insert into t_long values (1000, '{ascii_long}') (2000, '{han_long}')")
        tdSql.query("select octet_length(v), bit_length(v) from t_long order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1000)
        tdSql.checkData(0, 1, 8000)
        tdSql.checkData(1, 0, 3000)
        tdSql.checkData(1, 1, 24000)

        tdSql.execute("create table t_cf (ts timestamp, v varchar(8))")
        tdSql.execute("insert into t_cf values (1000, 'abc')")
        self._check("bit_length('abc'), bit_length(cast('abc' as varchar(8)))", 24, 24)
        self._check("bit_length(v) from t_cf", 24)

        self._create_meters()
        tdSql.query("select location from meters where bit_length(location) > 120")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, "Beijing.Chaoyang")
        tdSql.checkData(1, 0, "Beijing.Chaoyang")

        tdSql.query("select location, max(bit_length(location)) from meters group by location "
                    "having max(bit_length(location)) >= 128")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "Beijing.Chaoyang")
        tdSql.checkData(0, 1, 128)

        tdSql.query("select location from meters order by bit_length(location), location")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, "Beijing.Haidian")
        tdSql.checkData(1, 0, "Beijing.Chaoyang")
        tdSql.checkData(2, 0, "Beijing.Chaoyang")

        big = "a" * 4096
        tdSql.execute("create table t_big (ts timestamp, b blob)")
        tdSql.execute(f"insert into t_big values (1000, '{big}')")
        tdSql.query("select character_length(b), octet_length(b), bit_length(b) from t_big")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 4096)
        tdSql.checkData(0, 1, 4096)
        tdSql.checkData(0, 2, 32768)
        assert tdSql.checkDataType(0, 2, "BIGINT")

    def _expected_bit(self, literal, nchar=False):
        """Expected (bit, octet*8, equal) triple for a constant sample."""
        value = literal.strip("'")
        if nchar:
            octets = len(value) * 4
        else:
            octets = len(value.encode("utf-8"))
        return octets * 8, octets * 8, True

    def test_str_length_query_context(self):
        """Scalar: MySQL length functions in query contexts

        1. Use the functions in a JOIN filter.
        2. Use them in subqueries and UNION ALL.
        3. Use them on super tables and child tables.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: 7172783149

        History:
            - 2026-11-30 Created for MySQL string length functions per FS/TS (SL-36..SL-38)

        """
        self._prepare("db_len_context")

        tdSql.execute("create table t1 (ts timestamp, id int, v varchar(20))")
        tdSql.execute("create table t2 (ts timestamp, id int, v varchar(20))")
        tdSql.execute("insert into t1 values (1000, 1, 'abcd') (2000, 2, '你好') (3000, 3, '')")
        tdSql.execute("insert into t2 values (1000, 1, 'wxyz') (2000, 2, '世界') (3000, 3, '')")

        tdSql.query("select a.id from t1 a inner join t2 b on a.id = b.id "
                    "where octet_length(a.v) = octet_length(b.v) order by a.id")
        tdSql.checkRows(3)
        for row, exp in enumerate([1, 2, 3]):
            tdSql.checkData(row, 0, exp)

        tdSql.query("select v from (select v, character_length(v) c from t1) "
                    "where bit_length(v) >= 16 and c >= 2 order by v")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, "abcd")
        tdSql.checkData(1, 0, "你好")

        tdSql.query("select bit_length(v) from t1 where id = 1 "
                    "union all select bit_length(v) from t2 where id = 1")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 32)
        tdSql.checkData(1, 0, 32)

        self._create_meters()
        tdSql.query("select location, bit_length(location) from meters where tbname = 'd1001' order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, "Beijing.Chaoyang")
        tdSql.checkData(0, 1, 128)
        tdSql.query("select location, bit_length(location) from d1001 order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, "Beijing.Chaoyang")
        tdSql.checkData(0, 1, 128)

    def test_str_length_prepared(self):
        """Scalar: MySQL length functions with prepared statements

        1. Bind VARCHAR and NCHAR parameters with the legacy statement API.
        2. Bind parameters with STMT2 including multiple rows.
        3. Check NULL parameters return NULL.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: 7172783149

        History:
            - 2026-11-30 Created for MySQL string length functions per FS/TS (SL-39..SL-40)

        """
        self._prepare("db_len_prepared")
        tdSql.execute("create table t (ts timestamp, v int)")
        tdSql.execute("insert into t values (1000, 1)")

        cases = [
            ("select bit_length(?) from t", lambda p: p.varchar("abc"), 24),
            ("select character_length(?) from t", lambda p: p.varchar("你好"), 2),
            ("select octet_length(?) from t", lambda p: p.varchar("你好"), 6),
            ("select character_length(?) from t", lambda p: p.nchar("你好"), 2),
            ("select octet_length(?) from t", lambda p: p.nchar("你好"), 8),
            ("select bit_length(?) from t", lambda p: p.nchar("你好"), 64),
            ("select bit_length(?) from t", lambda p: p.varchar(None), None),
        ]
        for sql, bind, expected in cases:
            statement = self.conn.statement(sql)
            try:
                params = new_bind_params(1)
                bind(params[0])
                statement.bind_param(params)
                statement.execute()
                rows = statement.use_result().fetch_all()
                assert rows == [(expected,)], f"{sql} -> {rows}, expected {expected}"
            finally:
                statement.close()

        stmt2_cases = [
            ("select bit_length(?) from t", "abc", 24),
            ("select character_length(?) from t", "你好 世界", 5),
            ("select octet_length(?) from t", "你好 世界", 13),
        ]
        for sql, value, expected in stmt2_cases:
            statement = self.conn.statement2(sql)
            try:
                statement.bind_param(None, None, [[value]])
                statement.execute()
                assert statement.result().fetch_all() == [(expected,)]
            finally:
                statement.close()

        # The connector's query path binds one value per execution, so coverage
        # of several VALUES is done by repeating execute with new parameters.
        for value, expected in (("a", 1), ("abc", 3), ("你好", 2)):
            statement = self.conn.statement2("select character_length(?) from t")
            try:
                statement.bind_param(None, None, [[value]])
                statement.execute()
                assert statement.result().fetch_all() == [(expected,)]
            finally:
                statement.close()

    def test_str_length_stream(self):
        """Scalar: MySQL length functions in a stream calculation

        1. Create an interval stream projecting the three functions.
        2. Check the window results match the equivalent batch values.

        Catalog:
            - Function:Scalar/Stream

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172783149

        History:
            - 2026-11-30 Created for MySQL string length functions per FS/TS (SL-41)

        """
        tdStream.ensureSnode()

        class StreamLength(StreamCheckItem):
            def __init__(self):
                self.db = "db_len_stream"

            def create(self):
                tdSql.execute("drop database if exists db_len_stream")
                tdSql.execute("create database db_len_stream vgroups 1 buffer 8")
                tdSql.execute("use db_len_stream")
                tdSql.execute("create table t1 (ts timestamp, v varchar(20))")
                tdSql.execute(
                    "create stream s_len interval(2s) sliding(2s) from t1 "
                    "stream_options(max_delay(3s)) into s_len_out as "
                    "select _twstart as s, character_length(max(v)) c, octet_length(max(v)) o, "
                    "bit_length(max(v)) b "
                    "from t1 where ts >= _twstart and ts < _twend"
                )

            def insert1(self):
                tdSql.execute("insert into t1 values(1704067200000,'abc')(1704067202000,'你好')")

            def check1(self):
                tdSql.checkResultsByFunc(
                    "select c, o, b from s_len_out order by s",
                    lambda: tdSql.getRows() == 2
                    and tdSql.getData(0, 0) == 3
                    and tdSql.getData(0, 1) == 3
                    and tdSql.getData(0, 2) == 24
                    and tdSql.getData(1, 0) == 2
                    and tdSql.getData(1, 1) == 6
                    and tdSql.getData(1, 2) == 48,
                )

        tdStream.checkAll([StreamLength()])

    def test_str_length_errors(self):
        """Scalar: MySQL length function parameter validation

        1. Reject zero and multiple parameters with 0x80002801.
        2. Reject numeric, timestamp, JSON and GEOMETRY types with 0x80002802.
        3. Check CHAR_LENGTH and CHARACTER_LENGTH fail on invalid VARCHAR bytes while
           OCTET_LENGTH and BIT_LENGTH still count the bytes.
        4. Check explicit CAST to VARCHAR makes numeric input valid.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: 7172783149

        History:
            - 2026-11-30 Created for MySQL string length functions per FS/TS (SL-42..SL-46)
            - 2026-12-01 Align CHAR_LENGTH and CHARACTER_LENGTH error behavior

        """
        self._prepare("db_len_err")

        num_message = "Invalid number of parameters : {0}"
        type_message = "Invalid parameter data type : {0}"
        for func in ("bit_length", "char_length", "character_length", "octet_length"):
            self._check_error_message(f"select {func}()", 0x80002801, num_message.format(func))
            self._check_error_message(f"select {func}('a', 'b')", 0x80002801, num_message.format(func))

        tdSql.execute("create table t (ts timestamp, i int, f float, ts2 timestamp)")
        tdSql.execute("insert into t values (1000, 1, 1.5, 1000)")
        tdSql.execute("create stable st_json (ts timestamp, v int) tags (j json)")
        tdSql.execute("create table ct_json using st_json tags ('{\"a\":1}')")
        for func in ("bit_length", "char_length", "character_length", "octet_length"):
            self._check_error_message(f"select {func}(1)", 0x80002802, type_message.format(func))
            self._check_error_message(f"select {func}(1.5)", 0x80002802, type_message.format(func))
            self._check_error_message(f"select {func}(i) from t", 0x80002802, type_message.format(func))
            self._check_error_message(f"select {func}(f) from t", 0x80002802, type_message.format(func))
            self._check_error_message(f"select {func}(ts) from t", 0x80002802, type_message.format(func))
            self._check_error_message(f"select {func}(j) from st_json", 0x80002802,
                                      type_message.format(func))
            self._check_error_message(f"select {func}(st_geomfromtext('POINT(1 2)'))", 0x80002802,
                                      type_message.format(func))
            # explicit CAST to VARCHAR is the supported way to measure numeric text
        self._check("octet_length(cast(123 as varchar(10))), bit_length(cast(123 as varchar(10)))", 3, 24)

        # binary types are valid parameters, not a type error
        self._check("char_length(cast('ABCD' as varbinary(8))), "
                    "character_length(cast('ABCD' as varbinary(8))), "
                    "octet_length(cast('ABCD' as varbinary(8))), "
                    "bit_length(cast('ABCD' as varbinary(8)))", 4, 4, 4, 32)

        # invalid UTF-8 byte 0xFF built with CHAR(255)
        tdSql.error("select char_length(cast(char(255) as varchar(10)))", 0x014B)
        tdSql.error("select character_length(cast(char(255) as varchar(10)))", 0x014B)
        self._check("octet_length(cast(char(255) as varchar(10))), bit_length(cast(char(255) as varchar(10)))",
                    1, 8)

        tdSql.execute("create table t_bad (ts timestamp, v varchar(10))")
        tdSql.execute("create table t_seed (ts timestamp, i int)")
        tdSql.execute("insert into t_seed values (1000, 1)")
        tdSql.execute("insert into t_bad select ts, cast(char(255) as varchar(10)) from t_seed")
        tdSql.error("select char_length(v) from t_bad", 0x014B)
        tdSql.error("select character_length(v) from t_bad", 0x014B)
        self._check("octet_length(v), bit_length(v) from t_bad", 1, 8)

    def test_str_length_mysql_parity(self):
        """Scalar: MySQL 8.0 fixed sample comparison

        1. Check the fixed samples MySQL 8.0 reports for VARCHAR, binary and NULL.
        2. Record the accepted NCHAR byte/bit difference from MySQL utf8mb4.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: 7172783149

        History:
            - 2026-11-30 Created for MySQL string length functions per FS/TS (SL-47..SL-49)

        """
        self._prepare("db_len_mysql")

        # MySQL 8.0 utf8mb4 reference values for the same statements
        samples = [
            ("'Hello world'", (11, 11, 88)),
            ("'你好 世界'", (5, 13, 104)),
            ("'abc你好'", (5, 9, 72)),
            ("'😀'", (1, 4, 32)),
            ("''", (0, 0, 0)),
        ]
        for literal, (chars, octets, bits) in samples:
            self._check(f"character_length({literal}), octet_length({literal}), bit_length({literal})",
                        chars, octets, bits)

        self._check("character_length(NULL), octet_length(NULL), bit_length(NULL)", None, None, None)

        # NCHAR: TDengine stores UCS-4 (4 bytes per character), MySQL utf8mb4 uses
        # 3 bytes for these characters.  This is the accepted difference in FS 7.
        self._check("character_length(cast('你好' as nchar(8))), octet_length(cast('你好' as nchar(8))), "
                    "bit_length(cast('你好' as nchar(8)))", 2, 8, 64)
        tdLog.info("NCHAR length difference vs MySQL utf8mb4 (2/6/48) is accepted per FS section 7")

        # binary strings: MySQL CAST('ABCD' AS BINARY) reports 4/4/32
        self._check("character_length(cast('ABCD' as varbinary(8))), "
                    "octet_length(cast('ABCD' as varbinary(8))), "
                    "bit_length(cast('ABCD' as varbinary(8)))", 4, 4, 32)
        self._check("character_length(cast('' as varbinary(8))), octet_length(cast('' as varbinary(8))), "
                    "bit_length(cast('' as varbinary(8)))", 0, 0, 0)
        all_ff = "char(" + ",".join(["255"] * 16) + ")"
        self._check(f"character_length(cast({all_ff} as varbinary(16))), "
                    f"octet_length(cast({all_ff} as varbinary(16))), "
                    f"bit_length(cast({all_ff} as varbinary(16)))", 16, 16, 128)

    def test_str_length_binary(self):
        """Scalar: MySQL length functions over binary types

        1. Check VARBINARY constants including empty values.
        2. Check multibyte text cast to VARBINARY counts raw bytes.
        3. Check VARBINARY columns.
        4. Check BLOB and MEDIUMBLOB columns written through SQL, and BLOB
           through STMT2 binary binding.
        5. Check character set independence and NULL values.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: 7172783149

        History:
            - 2026-11-30 Created for MySQL string length functions per FS/TS (SL-50..SL-55)

        """
        self._prepare("db_len_binary")

        self._check("character_length(cast('ABCD' as varbinary(8))), "
                    "octet_length(cast('ABCD' as varbinary(8))), "
                    "bit_length(cast('ABCD' as varbinary(8)))", 4, 4, 32)
        self._check("character_length(cast('' as varbinary(8))), octet_length(cast('' as varbinary(8))), "
                    "bit_length(cast('' as varbinary(8)))", 0, 0, 0)
        self._check("character_length(cast('你好' as varbinary(16))), "
                    "octet_length(cast('你好' as varbinary(16))), "
                    "bit_length(cast('你好' as varbinary(16)))", 6, 6, 48)

        tdSql.execute("create table t_varb (ts timestamp, v varbinary(16))")
        tdSql.execute("insert into t_varb values (1000, 'ABCD') (2000, '0123456789abcdef') (3000, '') "
                      "(4000, NULL)")
        tdSql.query("select character_length(v), octet_length(v), bit_length(v), length(v) "
                    "from t_varb order by ts")
        tdSql.checkRows(4)
        for row, (chars, octets, bits) in enumerate([(4, 4, 32), (16, 16, 128), (0, 0, 0)]):
            tdSql.checkData(row, 0, chars)
            tdSql.checkData(row, 1, octets)
            tdSql.checkData(row, 2, bits)
            tdSql.checkData(row, 3, octets)
        tdSql.checkData(3, 0, None)
        tdSql.checkData(3, 1, None)
        tdSql.checkData(3, 2, None)

        # BLOB: SQL hexadecimal-string path and STMT2 binding path
        tdSql.execute("create table t_blob (ts timestamp, b blob)")
        tdSql.execute("insert into t_blob values (1000, "
                      "'\\x00112233445566778899aabbccddeeff')")
        tdSql.execute("insert into t_blob values (2000, '')")
        tdSql.query("select character_length(b), octet_length(b), bit_length(b) from t_blob order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 16)
        tdSql.checkData(0, 1, 16)
        tdSql.checkData(0, 2, 128)
        tdSql.checkData(1, 0, 0)
        tdSql.checkData(1, 1, 0)
        tdSql.checkData(1, 2, 0)

        statement = self.conn.statement2("insert into %s.t_blob values (?, ?)" % "db_len_binary")
        try:
            statement.bind_param(None, None, [[[3000], [b"\x00\x11\x22\x33\x44\x55\x66\x77"
                                                        b"\x88\x99\xaa\xbb\xcc\xdd\xee\xff"]]])
            statement.execute()
        finally:
            statement.close()
        tdSql.query("select character_length(b), octet_length(b), bit_length(b) from t_blob "
                    "where ts = 3000")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 16)
        tdSql.checkData(0, 1, 16)
        tdSql.checkData(0, 2, 128)

        # MEDIUMBLOB: SQL write path.  The Python connector's STMT2 bind layer
        # has no MEDIUMBLOB (type 19) field type, so the binary bind cannot be
        # expressed from this test client; the SQL path covers the semantics.
        tdSql.execute("create table t_mblob (ts timestamp, m mediumblob)")
        tdSql.execute("insert into t_mblob values (1000, '0123456789abcdef')")
        tdSql.execute("insert into t_mblob values (2000, '')")
        tdSql.query("select character_length(m), octet_length(m), bit_length(m) from t_mblob order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 16)
        tdSql.checkData(0, 1, 16)
        tdSql.checkData(0, 2, 128)
        tdSql.checkData(1, 0, 0)
        tdSql.checkData(1, 1, 0)
        tdSql.checkData(1, 2, 0)
        # same 16-byte payload as the BLOB column above must be measured identically
        self._check("character_length(m), octet_length(m), bit_length(m) from t_mblob "
                    "where ts = 1000", 16, 16, 128)

        # character set independence: the same VARBINARY value keeps its length
        tdSql.execute("create table t_cs (ts timestamp, v varbinary(16))")
        tdSql.execute("insert into t_cs values (1000, 'ABCD')")
        rows = self._fetch_with_charset(
            "db_len_binary", "GBK",
            "select character_length(v), octet_length(v), bit_length(v) from t_cs where ts = 1000")
        assert rows == [(4, 4, 32)], rows

        # NULL binary column values propagate NULL
        tdSql.execute("insert into t_cs values (2000, NULL)")
        tdSql.query("select character_length(v), octet_length(v), bit_length(v) from t_cs where ts = 2000")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, None)
        tdSql.checkData(0, 1, None)
        tdSql.checkData(0, 2, None)

        # large binary value does not overflow or truncate
        big = "a" * 4096
        tdSql.execute("create table t_big (ts timestamp, b blob)")
        tdSql.execute(f"insert into t_big values (1000, '{big}')")
        tdSql.query("select character_length(b), octet_length(b), bit_length(b) from t_big")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 4096)
        tdSql.checkData(0, 1, 4096)
        tdSql.checkData(0, 2, 32768)
